// SPDX-License-Identifier: MIT
// With little memory, only as many contexts read a Parquet file at once as there is room for.
#include "array_fixture.h"
#include "check.h"
#include "parquet/file.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <latch>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <tuple>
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
         const std::function<InvokeResult(Reader&, QueryState&, size_t)>& step, size_t usual = 4, uint64_t limit = kLimit,
         uint32_t range_rows = kGroupRows, std::vector<uint64_t> positions = {})
      : runtime(MakeTestRuntime({1, 1, 2 * limit})), session(runtime, limit),
        plan(parquet_scan::MakeScan(std::move(file), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, range_rows)) {
    if (!positions.empty()) plan = plan->FetchPositions(std::make_shared<std::pmr::vector<uint64_t>>(positions.begin(), positions.end()));
    RuntimeAccess::Start(RuntimeAccess::Bind(session), [&](QueryState& query, size_t index) {
      if (!scan) {
        scan = plan->Open(query.budget(), {.outputs = {0}, .end_row = end_row}, 4, {});
        scan->SetOwner(owner);
      }
      return step(*this, query, index);
    }, limit, {}, 4, {}, false, {}, usual)->Wait();
  }
  ScanStatus Next(QueryState& query, size_t index) {
    ScanWork work;
    const auto result = scan->Next(query, index, 8'000, work);
    if (result.status == ScanStatus::Ready) rows += result.rows, ++batches[index];
    return result.status;
  }
  bool Rests(QueryState& query, size_t index) const { return scan->HasToRest(query, index); }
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
  std::array<size_t, 4> batches{};  // That each context has got.
  uint64_t rows = 0;
  size_t finished = 0;
};

InvokeResult Finish(Reader& reader) {
  if (++reader.finished == 4) reader.scan.reset(), reader.filled.reset();
  return InvokeResult::Finished;
}
InvokeResult Go(Reader& reader, ScanStatus status) {
  if (status == ScanStatus::Finished) return Finish(reader);
  return status == ScanStatus::Waiting ? InvokeResult::Waiting : InvokeResult::Ready;
}

// Without room for a second one, the first context reads all, and the others rest. When it takes the last part, they find out that
// nothing is left. This is also so if the query needs only the rows before `end_row`.
void OneAlwaysReads(const std::string& path, uint64_t end_row, uint64_t rows) {
  size_t rested = 0;
  Reader reader(parquet_scan::OpenFile(path), end_row, [&](Reader& self, QueryState& query, size_t index) {
    if (!self.filled) self.Fill(query, 600 << 10);
    if (self.Rests(query, index)) return ++rested, InvokeResult::Waiting;
    // The others come first, and find out for themselves.
    if (!index && !self.batches[0] && rested < 3) return InvokeResult::Ready;
    const auto status = self.Next(query, index);
    if (status == ScanStatus::Waiting && self.Rests(query, index)) ++rested;
    return Go(self, status);
  });
  CHECK(reader.rows == rows && rested >= 3 && !reader.batches[1] && !reader.batches[2] && !reader.batches[3]);
}

// Only one can read at first. Then the query gives memory back, and the others get parts too. The next part may be larger.
void RoomComesBack(const std::string& path) {
  size_t rested = 0;
  Reader reader(parquet_scan::OpenFile(path), UINT64_MAX, [&](Reader& self, QueryState& query, size_t index) {
    const auto others = self.batches[1] + self.batches[2] + self.batches[3];
    if (!self.filled && !self.batches[0]) self.Fill(query, 600 << 10);
    if (self.Rests(query, index)) return ++rested, InvokeResult::Waiting;
    if (!index && !self.batches[0] && rested < 3) return InvokeResult::Ready;
    if (!index && self.batches[0] && !others && self.finished < 3 && !self.Rests(query, 1)) return InvokeResult::Ready;
    const auto status = self.Next(query, index);
    if (status == ScanStatus::Waiting && self.Rests(query, index)) ++rested;
    if (self.batches[0]) self.filled.reset();
    return Go(self, status);
  }, 4, 4 * kLimit);
  CHECK(reader.rows == kGroups * kGroupRows && rested >= 3 && reader.batches[1] + reader.batches[2] + reader.batches[3] > 0);
}

// By the estimate, there is room for two. One that has come back twice does not speak for the other. Once both have come back
// after their first rows, the scan knows that more fit, and wakes them.
void MoreReadOnceMeasured(const std::string& path) {
  constexpr size_t kPart = 3;  // Batches.
  bool grew = false;
  Reader reader(parquet_scan::OpenFile(path), UINT64_MAX, [&](Reader& self, QueryState& query, size_t index) {
    auto& batches = self.batches;
    if (self.Rests(query, index)) return InvokeResult::Waiting;
    if (index > 1 || grew) {
      // One of the others gets the last part.
      if (index < 2 && !batches[2] && !batches[3]) return InvokeResult::Ready;
      return Go(self, self.Next(query, index));
    }
    if (index ? batches[1] && batches[0] <= kPart : (batches[0] && !batches[1]) || batches[0] > kPart) return InvokeResult::Ready;
    // Both together have as much then as one may have.
    if (batches[1] && !self.filled) self.Fill(query, 1500 << 10);
    const bool both = index && batches[1];
    const auto status = self.Next(query, index);
    if (!both) CHECK(self.Rests(query, 2) && self.Rests(query, 3));
    else CHECK(!self.Rests(query, 2));
    grew = both;
    return Go(self, status);
  }, 4, 2400 << 10);
  CHECK(grew && reader.rows == kGroups * kGroupRows && reader.batches[2] + reader.batches[3] > 0);
}

// The first part is small, and all may read. The second one is larger, so only two may, and what the first one took says nothing
// about that. When the second one has given rows, a third one gets its turn.
void OldPartsDoNotCount(const std::string& path) {
  size_t came_back = 0;
  Reader reader(parquet_scan::OpenFile(path), UINT64_MAX, [&](Reader& self, QueryState& query, size_t index) {
    const auto& batches = self.batches;
    if (self.Rests(query, index)) return InvokeResult::Waiting;
    // In this order: both begin, the first one comes back, the second one comes back.
    const size_t next = !batches[0] ? 0 : !batches[1] ? 1 : came_back;
    if (came_back < 2 && index != next) return InvokeResult::Ready;
    const bool back = batches[index] && came_back < 2;
    const auto status = self.Next(query, index);
    if (back && ++came_back == 1) CHECK(self.Rests(query, 2) && self.Rests(query, 3));
    else if (back) CHECK(!self.Rests(query, 2));
    return Go(self, status);
  }, 4, kLimit / 2 * 3);
  CHECK(came_back == 2 && reader.rows == kGroups * kGroupRows);
}

// With so little memory, only one could read whole parts. But a fetch wants one row of each, so all four begin at once.
// If it wants a single row, the last one may read it too, though there is room for only one such reader.
void AFetchCountsOnlyItsRows(const std::string& path) {
  for (const auto& [positions, free] : {std::pair{std::vector<uint64_t>{5, 20'005, 40'005, 60'005}, 1250u << 10}, {{70'000}, 300u << 10}}) {
    size_t rested = 0;
    Reader reader(parquet_scan::OpenFile(path), UINT64_MAX, [&](Reader& self, QueryState& query, size_t index) {
      if (!self.filled) self.Fill(query, free);
      if (self.Rests(query, index)) return ++rested, InvokeResult::Waiting;
      // Each one gets a part before any gets a second one, and the single one goes to the last context.
      if (positions.size() == 4 ? self.batches[index] && std::ranges::count(self.batches, size_t{0}) : index < 3 && !self.batches[3]) return InvokeResult::Ready;
      return Go(self, self.Next(query, index));
    }, 4, kLimit, kGroupRows, positions);
    CHECK(!rested && std::accumulate(reader.batches.begin(), reader.batches.end(), size_t{0}) == positions.size());
  }
}

// By the estimate there is room for one reader. The first one takes less than that, but where its row lies decides about it, so the
// next one can take more. The others wait on.
void AFetchBelievesItsEstimate(const std::string& path) {
  bool came_back = false;
  Reader reader(parquet_scan::OpenFile(path), UINT64_MAX, [&](Reader& self, QueryState& query, size_t index) {
    if (self.Rests(query, index)) return InvokeResult::Waiting;
    if (!came_back && index) return InvokeResult::Ready;
    const bool back = !came_back && self.batches[0];
    const auto status = self.Next(query, index);
    came_back |= back;
    if (back) CHECK(self.Rests(query, 1));
    return Go(self, status);
  }, 4, 400 << 10, kGroupRows, {5, 20'005, 40'005, 60'005});
  CHECK(came_back);
}

// A file of the application.
struct InMemory : RandomAccessFile {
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
};

// What all contexts read ahead takes at most a quarter of the memory. Here three of them ask while requests take long.
// Then requests get fast, and one more asks when only one may read from then on. The first three still count.
void WindowsShareAQuarter(const std::string& path, uint64_t rows) {
  constexpr uint64_t kMemory = 24 << 20;  // Enough for all four to begin.
  struct Held final : InMemory {
    using InMemory::InMemory;
    size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken& cancel) override {
      if (planned) {
        asked += to.size();
        ++calls;
        go.wait();
      }
      return InMemory::ReadAt(offset, to, cancel);
    }
    std::atomic<bool> planned{false};
    std::atomic<int> calls{0};
    std::atomic<uint64_t> asked{0};
    std::latch go{1};
  };
  LongWait wait;
  const auto file = std::make_shared<Held>(path);
  std::array<bool, 4> begun{};
  uint64_t at_once = 0;
  Reader reader(std::make_shared<parquet_scan::HostFile>(file, CancelToken{}), UINT64_MAX,
                [&](Reader& self, QueryState& query, size_t index) {
    if (self.scan->IsReading(index) || self.scan->HasToRest(query, index)) return InvokeResult::Waiting;
    const auto others = std::count(begun.begin() + 1, begun.end(), true);
    if (!index && others < 3) return InvokeResult::Waiting;
    file->planned = true;
    const bool first = !std::exchange(begun[index], true);
    ScanWork work;
    const auto result = self.scan->Next(query, index, 8'000, work);
    if (result.status == ScanStatus::Ready) self.rows += result.rows;
    if (first) {
      // A query ends only after its reads. So a failure must not leave them waiting.
      if (result.status != ScanStatus::Waiting || !self.scan->IsReading(index)) file->go.count_down();
      CHECK(result.status == ScanStatus::Waiting && self.scan->IsReading(index));
      if (index && others == 2) {
        wait.limit = INT64_MAX;
        query.Wake();
      }
      if (!index) {
        while (file->calls < 4) std::this_thread::yield();
        at_once = file->asked;
        file->go.count_down();
      }
    }
    if (result.status == ScanStatus::Finished) return Finish(self);
    return result.status == ScanStatus::Waiting ? InvokeResult::Waiting : InvokeResult::Ready;
  }, 1, kMemory, UINT32_MAX);  // Each row group is one part.
  CHECK(at_once > kMemory / 8 && at_once <= kMemory / 4);
  CHECK(reader.rows == rows);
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

// --- Whole queries. ---

// 16 row groups each. `grows` has texts that get a hundred times longer half way. `waves` has 48 smaller ones: 8 with long texts, 16
// with short ones, and so on.
void MakeFiles(const std::filesystem::path& dir) {
  Session session(MakeTestRuntime({4, 1, 256 << 20}), 256 << 20);
  const std::string rows = " FROM range(131072) AS q(i)";
  for (const auto& [name, codec] : {std::pair{"many", ParquetCompression::Zstd}, {"plain", ParquetCompression::Uncompressed}})
    WriteParquet(session.Sql("SELECT i, i * 7919 % 1000 AS k, 'text ' || i * 13 % 5000 AS s, [i, i + 1] AS l" + rows), (dir / name).string(), {.compression = codec, .row_group_rows = 8192});
  for (const auto& [name, is_long, group] : {std::tuple{"grows", "i >= 65536", 8192u}, {"waves", "i // 16384 % 3 = 0", 2048u}})
    WriteParquet(session.Sql(std::string("SELECT i, CASE WHEN ") + is_long + " THEN repeat('y', 300) || i ELSE 'x' END AS s" + rows), (dir / name).string(), {.row_group_rows = group, .page_rows = group});
}

// Many threads need no more than about twice as much as one, and no limit above that fails.
void ThreadsShareASmallLimit(const std::filesystem::path& dir) {
  struct Case { std::string query; std::vector<uint64_t> kib; int runs = 1; size_t threads = 16; };
  for (const auto& [query, limits, runs, many] : {
           Case{"SELECT max(i) AS i, max(k) AS k, max(s) AS s, max(l[1]) AS l FROM many", {1300}}, Case{"SELECT i, k FROM many WHERE k < 10", {600, 1800}}, Case{"SELECT sum(i) AS a, sum(k) AS b FROM many", {600, 1800}},
           Case{"SELECT k, count(*) AS n, max(i) AS m FROM many GROUP BY k ORDER BY k", {900, 2700, 4950}}, Case{"SELECT i FROM many LIMIT 20000", {600, 1800}},
           // The next stage takes as much again as the scan while it works on the first batch.
           Case{"SELECT i, s FROM many ORDER BY i LIMIT 20", {1200, 2400}, 3}, Case{"SELECT i, s FROM many ORDER BY k, i LIMIT 20", {1200, 2400}, 3},
           // A reader takes most of its memory before it gives rows.
           Case{"SELECT i, s FROM many WHERE k < 3", {1560}, 3, 4},
           // More threads read than fit once the next stage has its rows. Some have to give way.
           Case{"SELECT i, s FROM plain ORDER BY k, i LIMIT 20", {830}, 3},
           // What the first parts take says nothing about the last ones.
           Case{"SELECT max(octet_length(s)) AS s, count(*) AS n FROM grows", {6000, 20000}, 3},
           // More threads read the short texts, and the next long ones are too many for so many threads. That can
           // fail by chance: here once in 4,000 runs on a busy machine with many cores, with 2,500 or 6,000 KiB once in 200.
           Case{"SELECT max(octet_length(s)) AS s, count(*) AS n FROM waves", {4000, 8000}, 3}}) {
    std::optional<RowSums> expected;
    for (const size_t threads : {size_t{1}, many}) {
      Session session(MakeTestRuntime({.cpu_threads = threads, .io_threads = 2}));
      for (const std::string name : {"many", "plain", "grows", "waves"}) RegisterParquet(session, name, (dir / name).string());
      const auto check = [&](std::optional<uint64_t> limit) {
        RowSums got;
        try {
          auto stream = session.Sql(query).Stream({.memory_limit = limit});
          while (const auto batch = stream.Next()) got.Add(*batch);
        } catch (const EngineError& error) {
          std::fprintf(stderr, "%s, %zu threads, %llu bytes: %s\n", query.c_str(), threads, static_cast<unsigned long long>(limit.value_or(0)), error.what());
          CHECK(false);
        }
        if (!expected) expected = got;
        CHECK(got.rows == expected->rows && got.ordered == expected->ordered);
      };
      if (threads == 1) check({});
      for (const auto kib : limits)
        for (int run = 0; run < (threads == 1 ? 1 : runs); ++run) check(kib << 10);
    }
  }
}

// The join goes to disk with the first limit and just stays in memory with the second one, where the readers of the probe side need
// room too. A join on disk changes threads often, and that is slow on a machine with few cores. So there are only these two.
void ALargerLimitNeverMakesAJoinFail(const std::filesystem::path& dir) {
  Session session(MakeTestRuntime({.cpu_threads = 4, .io_threads = 2, .spill_directory = dir}));
  RegisterParquet(session, "many", (dir / "many").string());
  session.RegisterTable("build", session.Sql("SELECT i AS k, i AS v FROM range(20000) AS q(i)").Collect());
  const auto query = session.Sql("SELECT count(*) AS n, CAST(sum(b.v) AS BIGINT) AS s, CAST(sum(t.k) AS BIGINT) AS k FROM many AS t LEFT JOIN build AS b ON t.i = b.k");
  const auto answer = [&](std::optional<uint64_t> limit) {
    const auto table = query.Collect({.memory_limit = limit});
    return ShowRow(table.batches()[0], 0);
  };
  const auto expected = answer({});
  for (const uint64_t kib : {2500, 3300}) CHECK(answer(kib << 10) == expected);
}
}  // namespace

// `limits` runs the whole queries, which take longer.
int main(int argc, char** argv) {
  const auto dir = MakeTestDirectory("quixote-readers-fit");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  if (argc > 1) {
    CHECK(argv[1] == std::string("limits"));
    MakeFiles(dir);
    RUN(ThreadsShareASmallLimit(dir));
    RUN(ALargerLimitNeverMakesAJoinFail(dir));
    return 0;
  }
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
  RUN(OneAlwaysReads(path, UINT64_MAX, kGroups * kGroupRows));
  RUN(OneAlwaysReads(path, kGroupRows + 1, 2 * kGroupRows));
  RUN(MoreReadOnceMeasured(path));
  const auto uneven = (dir / "uneven.parquet").string();
  WriteParquet(Session(MakeTestRuntime({1, 1, 64 << 20}), 64 << 20).Sql("SELECT CASE WHEN i < 20000 THEN 'x' ELSE repeat('y', 40) || i END AS x FROM range(80000) t(i)"),
               uneven, {.compression = ParquetCompression::Uncompressed, .row_group_rows = kGroupRows});
  RUN(RoomComesBack(path));
  RUN(RoomComesBack(uneven));
  RUN(OldPartsDoNotCount(uneven));
  RUN(AFetchCountsOnlyItsRows(path));
  RUN(AFetchBelievesItsEstimate(path));
  // Numbers that need all of their 64 bits. So each row group has about a twelfth of the memory in that test.
  constexpr uint64_t kLargeRows = 4 * 250'000;
  const auto large = (dir / "large.parquet").string();
  WriteParquet(Session(MakeTestRuntime({1, 1, 64 << 20}), 64 << 20).Sql("SELECT CAST(sin(i) * 9e18 AS BIGINT) AS x FROM range(" + std::to_string(kLargeRows) + ") t(i)"),
               large, {.compression = ParquetCompression::Uncompressed, .row_group_rows = kLargeRows / 4});
  RUN(WindowsShareAQuarter(large, kLargeRows));
  RUN(NoReadersWithoutAPart(path));
}
