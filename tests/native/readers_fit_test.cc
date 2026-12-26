// SPDX-License-Identifier: MIT
// With little memory, only as many contexts read a Parquet file at once as there is room for.
#include "array_fixture.h"
#include "check.h"
#include "parquet/file.h"
#include "query.h"
#include "quixote/parquet.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kGroups = 4, kGroupRows = 20'000;
constexpr uint64_t kLimit = 4 << 20;

// Four contexts of one query that take their turns on one thread. `step` says what the context does now.
struct Reader {
  Reader(const std::string& path, uint64_t end_row, const std::function<InvokeResult(Reader&, QueryState&, size_t)>& step)
      : runtime(MakeTestRuntime({1, 1, 2 * kLimit})), session(runtime, kLimit),
        plan(parquet_scan::MakeScan(parquet_scan::OpenFile(path), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, kGroupRows)) {
    RuntimeAccess::Start(session, [&](QueryState& query, size_t index) {
      if (!scan) scan = plan->Open(query.budget(), {.outputs = {0}, .end_row = end_row}, 4, {});
      return step(*this, query, index);
    }, kLimit, {}, 4)->Wait();
  }
  ScanResult Next(QueryState& query, size_t index) {
    ScanWork work;
    const auto result = scan->Next(query, index, 8'000, work);
    if (result.status == ScanStatus::Ready) rows += result.rows;
    return result;
  }
  // Takes memory that the query then does not have for its readers.
  void Fill(QueryState& query, uint64_t rest) {
    filled = MutableBuffer::Allocate(query.budget(), query.budget()->state()->Available() - rest).Freeze();
  }
  std::shared_ptr<Runtime> runtime;
  Session session;
  std::shared_ptr<ScanPlan> plan;
  std::unique_ptr<ScanState> scan;
  std::optional<Buffer> filled;
  uint64_t rows = 0;
  size_t finished = 0;
};

InvokeResult Finish(Reader& reader) {
  if (++reader.finished == 4) reader.scan.reset(), reader.filled.reset();
  return InvokeResult::Finished;
}

// One reads and the others rest. When it takes the last part, they find out that nothing is left. This is also so if the
// query needs only the rows before `end_row`.
void OneAlwaysReads(const std::string& path, uint64_t end_row, uint64_t rows) {
  size_t rested = 0;
  std::optional<size_t> reads;
  Reader reader(path, end_row, [&](Reader& self, QueryState& query, size_t index) {
    if (!self.filled) self.Fill(query, 600 << 10);
    if (self.scan->HasToRest(query, index)) return InvokeResult::Waiting;
    const auto result = self.Next(query, index);
    if (result.status == ScanStatus::Finished) return Finish(self);
    if (result.status == ScanStatus::Waiting) {
      rested += self.scan->HasToRest(query, index);  // or it reads
      return InvokeResult::Waiting;
    }
    if (!reads) reads = index;
    CHECK(reads == index);
    return InvokeResult::Ready;
  });
  CHECK(reader.rows == rows && rested >= 3);
}

// Memory that something else in the query gives back counts at the next batch, and not only at the next part.
void RoomCountsAtTheNextBatch(const std::string& path) {
  std::optional<size_t> first;
  std::vector<size_t> resting;
  bool freed = false, went_on = false;
  Reader reader(path, UINT64_MAX, [&](Reader& self, QueryState& query, size_t index) {
    if (!self.filled && !freed) self.Fill(query, 600 << 10);
    if (self.scan->HasToRest(query, index)) return InvokeResult::Waiting;
    const auto result = self.Next(query, index);
    if (result.status == ScanStatus::Finished) return Finish(self);
    if (result.status == ScanStatus::Waiting) {
      if (self.scan->HasToRest(query, index)) resting.push_back(index);
      return InvokeResult::Waiting;
    }
    if (!first) first = index;
    if (index != first || resting.size() < 3) return InvokeResult::Ready;
    const auto rests = [&](size_t other) { return self.scan->HasToRest(query, other); };
    if (!freed) {
      CHECK(self.rows < kGroupRows && std::ranges::all_of(resting, rests));
      self.filled.reset();
      freed = true;
    } else if (!went_on) {
      CHECK(self.rows < kGroupRows && std::ranges::none_of(resting, rests));
      went_on = true;
    }
    return InvokeResult::Ready;
  });
  CHECK(reader.rows == kGroups * kGroupRows && went_on);
}

// A context without a part to read has no state of a reader either.
void NoReadersWithoutAPart(const std::string& path) {
  auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, kGroupRows);
  RuntimeAccess::Start(session, [&](QueryState& query, size_t) {
    const auto taken = [&](size_t contexts) {
      const auto before = query.budget()->state()->Available();
      const auto scan = plan->Open(query.budget(), {.outputs = {0}}, contexts, {});
      return before - query.budget()->state()->Available();
    };
    CHECK(taken(64) == taken(kGroups) && taken(kGroups) > taken(1));
    const auto scan = plan->Open(query.budget(), {.outputs = {0}}, 64, {});
    ScanWork work;
    CHECK(scan->Next(query, kGroups, 100, work).status == ScanStatus::Finished);
    CHECK(scan->NextOrdinal(63) == ScanState::no_more_rows && scan->NextOrdinal(0) == 0);
    return InvokeResult::Finished;
  }, kLimit, {}, 1)->Wait();
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-readers-fit");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  const auto path = (dir / "data.parquet").string();
  {
    std::vector<Cell> values;
    for (int64_t i = 0; i < kGroups * kGroupRows; ++i) values.push_back(i * 7919 % 100'003);
    auto runtime = MakeTestRuntime({1, 1, 64 << 20});
    Session session(runtime, 64 << 20);
    const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
    WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})})), path,
                 {.compression = ParquetCompression::Uncompressed, .row_group_rows = kGroupRows});
  }
  OneAlwaysReads(path, UINT64_MAX, kGroups * kGroupRows);
  OneAlwaysReads(path, kGroupRows + 1, 2 * kGroupRows);
  RoomCountsAtTheNextBatch(path);
  NoReadersWithoutAPart(path);
}
