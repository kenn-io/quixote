// SPDX-License-Identifier: MIT
// An ordered scan splits row groups that are too large for one context to read ahead, but only while no other
// query works. Where there are fewer row groups than contexts, it always splits them.
#include "array_fixture.h"
#include "check.h"
#include "parquet/file.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <memory>
#include <optional>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kGroups = 6, kGroupRows = 100;
constexpr uint64_t kGroupBytes = kGroupRows * 8;
constexpr uint64_t kLimit = 64 << 20;

struct Outcome {
  std::vector<Cell> values;
  int64_t parts;  // The profile lists the parts of split row groups only.
};

// What another query does during the read.
enum class Other {
  None,
  Waits,        // It always has work that waits for a thread.
  HoldsThread,  // It keeps one thread, and nothing of it waits.
};

// Reads the file in order with four contexts that may each read `ahead` bytes ahead.
Outcome Read(const std::string& path, uint64_t ahead, unsigned threads, Other kind) {
  ReadAheadSettings().ahead_bytes = ahead;
  std::atomic<bool> started{false}, done{false};  // Outlive the session, which waits for the other query.
  auto runtime = MakeTestRuntime({threads, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  std::shared_ptr<QueryState> other;
  struct Release {
    std::atomic<bool>& done;
    ~Release() { done = true; done.notify_all(); }
  };
  std::optional<Release> release(std::in_place, done);  // Also if the read fails.
  if (kind == Other::Waits) other = RuntimeAccess::Start(session, [&](QueryState&, size_t) {
    return done ? InvokeResult::Finished : InvokeResult::Ready;
  }, 1 << 20, {}, 3);
  if (kind == Other::HoldsThread) {
    other = RuntimeAccess::Start(session, [&](QueryState&, size_t) {
      started = true;
      started.notify_one();
      done.wait(false);
      return InvokeResult::Finished;
    }, 1 << 20, {}, 1);
    started.wait(false);
  }
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path),
      RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 10);
  const auto result = QueryAccess::Make(session, std::make_shared<Input>(plan)).Collect({.max_contexts = 4, .profile = true});
  release.reset();
  if (other) other->Wait();
  const auto profile = result.profile();
  return {Values(result), std::ranges::count(profile->spans, "ParquetScan.RowRange", &TraceSpan::name)};
}

// One query asks the scan for ranges, and where the next one would begin. All of it runs on one thread, so the
// second query waits whenever it has work.
void EachRangeAsksAnew(const std::string& path) {
  auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  enum { Quiet, Busy, Over, Gone } state = Quiet;
  auto other = RuntimeAccess::Start(session, [&](QueryState&, size_t) {
    if (state == Quiet) return InvokeResult::Waiting;
    if (state == Busy) return InvokeResult::Ready;
    state = Gone;
    return InvokeResult::Finished;
  }, 1 << 20);
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path),
      RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 10);
  std::unique_ptr<ScanState> scan;
  std::vector<uint64_t> next, rows(3);
  size_t turn = 0;
  auto query = RuntimeAccess::Start(session, [&](QueryState& self, size_t index) {
    if (!scan) scan = plan->Open(self.budget(), {.outputs = {0}, .part_bytes = kGroupBytes / 5}, 4, {});
    if (index != turn) return InvokeResult::Ready;
    if (index == 2 && state != Gone) return InvokeResult::Ready;
    if (index < 3) {
      do {
        ScanWork work;
        const auto result = scan->Next(self, index, kGroupRows, work);
        if (next.size() == index) next.push_back(*scan->NextOrdinal(3));  // where the range of this context ends
        if (result.status == ScanStatus::Waiting) return InvokeResult::Waiting;
        rows[index] += result.rows;
      } while (*scan->NextOrdinal(index) < next[index]);
      if (index < 2) {
        state = index ? Over : Busy;
        other->Wake();
      }
    } else {
      scan.reset();
    }
    ++turn;
    return InvokeResult::Finished;
  }, kLimit / 2, {}, 4);
  query->Wait();
  other->Wait();
  // A part of 20 rows, then the rest of that row group, then a part of the second one.
  CHECK(next == (std::vector<uint64_t>{20, 100, 120}));
  CHECK(rows == (std::vector<uint64_t>{20, 80, 20}));
}

// Contexts that looked for their next rows at the same moment all go on to take some. None may get rows
// that begin behind the last one that a limit takes.
void NobodyTakesRowsBehindALimit(const std::string& path) {
  auto runtime = MakeTestRuntime({1, 1, kLimit});
  Session session(runtime, kLimit);
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path),
      RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 100);
  std::unique_ptr<ScanState> scan;
  uint64_t rows = 0;
  size_t finished = 0;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (!scan) scan = plan->Open(state.budget(), {.outputs = {0}, .end_row = 2 * kGroupRows + 1}, 5, {});
    ScanWork work;
    const auto result = scan->Next(state, index, kGroupRows, work);
    if (result.status == ScanStatus::Waiting) return InvokeResult::Waiting;
    if (result.status == ScanStatus::Ready) rows += result.rows;
    if (result.status != ScanStatus::Finished) return InvokeResult::Ready;
    if (++finished == 5) scan.reset();
    return InvokeResult::Finished;
  }, 1 << 20, {}, 5);
  query->Wait();
  CHECK(rows == 3 * kGroupRows);
}
}

int main() {
  const auto dir = MakeTestDirectory("quixote-row-group-parts");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  const auto path = (dir / "data.parquet").string(), one_page = (dir / "one_page.parquet").string(),
             one_group = (dir / "one_group.parquet").string();
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  std::vector<Cell> values;
  for (int64_t i = 0; i < kGroups * kGroupRows; ++i) values.push_back(i * 7919 % 100'003);
  {
    auto runtime = MakeTestRuntime({1, 1, kLimit});
    Session session(runtime, kLimit);
    struct File { std::string path; uint32_t group_rows, page_rows; };
    for (const auto& [name, group_rows, page_rows] :
         {File{path, kGroupRows, 1}, File{one_page, kGroupRows, kGroupRows}, File{one_group, kGroups * kGroupRows, 1}})
      WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})})), name,
                   {.row_group_rows = group_rows, .page_rows = page_rows});
  }
  ReadAheadSettings().query_bytes = 1 << 20;
  struct Case { uint64_t ahead; unsigned threads; Other other; int64_t parts; std::string file; };
  for (const auto& [ahead, threads, other, parts, file] : {
           Case{kGroupBytes, 1, Other::None, 0, path},  // One context can hold a row group.
           Case{kGroupBytes - 1, 1, Other::None, 2 * kGroups, path},
           Case{kGroupBytes / 5, 1, Other::None, 5 * kGroups, path},
           Case{1, 1, Other::None, 10 * kGroups, path},  // Not below 10 rows.
           Case{1, 1, Other::None, 0, one_page},         // Each part would read all of it.
           Case{kGroupBytes / 5, 1, Other::Waits, 0, path},
           Case{kGroupBytes / 5, 2, Other::HoldsThread, 0, path},
           // The four contexts share a single row group in any case. Else three of them would have no work.
           Case{kGroups * kGroupBytes, 1, Other::None, 4, one_group},
           Case{kGroups * kGroupBytes, 1, Other::Waits, 4, one_group}}) {
    const auto [read, found] = Read(file, ahead, threads, other);
    CHECK(read == values);
    CHECK(found == parts);
  }
  EachRangeAsksAnew(path);
  NobodyTakesRowsBehindALimit(path);
}
