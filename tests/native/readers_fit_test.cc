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
#include <atomic>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kGroups = 4, kGroupRows = 20'000;
constexpr uint64_t kLimit = 4 << 20;

// Four contexts of one query that take their turns on one thread. `step` says what the context does now.
struct Reader {
  Reader(std::shared_ptr<parquet_scan::File> file, uint64_t end_row,
         const std::function<InvokeResult(Reader&, QueryState&, size_t)>& step, size_t usual = 4)
      : runtime(MakeTestRuntime({1, 1, 2 * kLimit})), session(runtime, kLimit),
        plan(parquet_scan::MakeScan(std::move(file), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, kGroupRows)) {
    RuntimeAccess::Start(RuntimeAccess::Bind(session), [&](QueryState& query, size_t index) {
      if (!scan) {
        scan = plan->Open(query.budget(), {.outputs = {0}, .end_row = end_row}, 4, {});
        scan->SetOwner(owner);
      }
      return step(*this, query, index);
    }, kLimit, {}, 4, {}, false, {}, usual)->Wait();
  }
  ScanResult Next(QueryState& query, size_t index) {
    ScanWork work;
    const auto result = scan->Next(query, index, 8'000, work);
    if (result.status == ScanStatus::Ready) {
      rows += result.rows;
      if (!first) first = index;
    }
    if (result.status == ScanStatus::Waiting && scan->HasToRest(query, index)) {
      CHECK(index != first);
      if (std::ranges::find(resting, index) == resting.end()) resting.push_back(index);
      if (resting.size() == 3) query.Wake();
    }
    return result;
  }
  // If the file is in the cache, no read has to wait, and the only thread could go through all of it with one context. So
  // the first one that has a batch stops there until the others have asked for a part and rest.
  bool OthersHaveToCome(size_t index) const { return index == first && resting.size() < 3; }
  // Takes memory that the query then does not have for its readers.
  void Fill(QueryState& query, uint64_t rest) {
    filled = MutableBuffer::Allocate(query.budget(), query.budget()->state()->Available() - rest).Freeze();
  }
  struct Owner final : ScanOwner {
    std::shared_ptr<const void> Keep() const override { return {}; }
  } owner;
  std::shared_ptr<Runtime> runtime;
  Session session;
  std::shared_ptr<ScanPlan> plan;
  std::unique_ptr<ScanState> scan;
  std::optional<Buffer> filled;
  std::optional<size_t> first;
  std::vector<size_t> resting;  // All that have ever done so.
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
  Reader reader(parquet_scan::OpenFile(path), end_row, [&](Reader& self, QueryState& query, size_t index) {
    if (!self.filled) self.Fill(query, 600 << 10);
    if (self.scan->HasToRest(query, index) || self.OthersHaveToCome(index)) return InvokeResult::Waiting;
    const auto result = self.Next(query, index);
    if (result.status == ScanStatus::Finished) return Finish(self);
    if (result.status == ScanStatus::Waiting) return InvokeResult::Waiting;
    CHECK(self.first == index);
    return InvokeResult::Ready;
  });
  CHECK(reader.rows == rows);
}

// Memory that something else in the query gives back counts at the next batch, and not only at the next part.
void RoomCountsAtTheNextBatch(const std::string& path) {
  bool freed = false, went_on = false;
  Reader reader(parquet_scan::OpenFile(path), UINT64_MAX, [&](Reader& self, QueryState& query, size_t index) {
    if (!self.filled && !freed) self.Fill(query, 600 << 10);
    if (self.scan->HasToRest(query, index) || self.OthersHaveToCome(index)) return InvokeResult::Waiting;
    const auto rests = [&](size_t other) { return self.scan->HasToRest(query, other); };
    const bool frees = index == self.first && !freed;
    if (frees) {
      CHECK(self.rows < kGroupRows && std::ranges::all_of(self.resting, rests));
      self.filled.reset();
      freed = true;
    }
    const auto result = self.Next(query, index);
    if (frees) {
      // The rest of the page is in memory.
      CHECK(result.status == ScanStatus::Ready && self.rows < kGroupRows && std::ranges::none_of(self.resting, rests));
      went_on = true;
    }
    if (result.status == ScanStatus::Finished) return Finish(self);
    return result.status == ScanStatus::Waiting ? InvokeResult::Waiting : InvokeResult::Ready;
  });
  CHECK(reader.rows == kGroups * kGroupRows && went_on);
}

// The application reads this file. The query has one thread, so the contexts behind the first are only worth it while
// requests take long. Here one of these reads, and the others wait for room. Then requests get fast. It ends its part and
// has to let another one go on, although there is no more room than before.
void OneThatIsTooManyGivesWay(const std::string& path) {
  struct InMemory final : RandomAccessFile {
    explicit InMemory(const std::string& path) {
      std::ifstream file(path, std::ios::binary);
      bytes.assign(std::istreambuf_iterator<char>(file), {});
    }
    uint64_t size() const override { return bytes.size(); }
    size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken&) override {
      std::memcpy(to.data(), bytes.data() + offset, to.size());
      return to.size();
    }
    std::string bytes;
  };
  // Every request counts as a long one, or none does, whatever the clock says.
  struct LongWait {
    std::atomic<int64_t>& limit = parquet_scan::HostReadAhead().long_wait;
    const int64_t before = limit.exchange(0);
    ~LongWait() { limit = before; }
  } wait;
  constexpr size_t kExtra = 2;
  bool gave_way = false;
  Reader reader(std::make_shared<parquet_scan::HostFile>(std::make_shared<InMemory>(path), CancelToken{}), UINT64_MAX,
                [&](Reader& self, QueryState& query, size_t index) {
    if (!self.filled) self.Fill(query, 600 << 10);
    if (self.scan->IsReading(index) || self.scan->HasToRest(query, index)) return InvokeResult::Waiting;
    if (!self.first && index != kExtra) return InvokeResult::Waiting;
    if (self.OthersHaveToCome(index)) return InvokeResult::Waiting;
    if (index == kExtra && self.first) wait.limit = INT64_MAX;
    ScanWork work;
    const bool first = !self.first;
    const auto result = index == kExtra && !first ? self.scan->Next(query, index, 8'000, work) : self.Next(query, index);
    if (index == kExtra && !first && result.status == ScanStatus::Ready) self.rows += result.rows;
    if (first && self.first) query.Wake();
    if (result.status == ScanStatus::Finished) return Finish(self);
    if (result.status != ScanStatus::Waiting) return InvokeResult::Ready;
    if (index == kExtra && !first && !self.scan->IsReading(index) && !std::exchange(gave_way, true)) {
      CHECK(self.rows == kGroupRows && self.scan->HasToRest(query, index) && !self.scan->HasToRest(query, 0));
    }
    return InvokeResult::Waiting;
  }, 1);
  CHECK(gave_way && reader.rows == kGroups * kGroupRows);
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
  OneThatIsTooManyGivesWay(path);
  NoReadersWithoutAPart(path);
}
