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
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <latch>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <thread>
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
         uint32_t range_rows = kGroupRows)
      : runtime(MakeTestRuntime({1, 1, 2 * limit})), session(runtime, limit),
        plan(parquet_scan::MakeScan(std::move(file), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, range_rows)) {
    RuntimeAccess::Start(RuntimeAccess::Bind(session), [&](QueryState& query, size_t index) {
      if (!scan) {
        scan = plan->Open(query.budget(), {.outputs = {0}, .end_row = end_row}, 4, {});
        scan->SetOwner(owner);
      }
      return step(*this, query, index);
    }, limit, {}, 4, {}, false, {}, usual)->Wait();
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

// With its first batch, a reader has only about half of what it takes. The other half still counts for those that ask then. With its
// second batch it has all, and then there is room for another one, but not if that also needs a decoder for ZSTD.
void AReaderCountsUntilItsSecondBatch(const std::string& path, bool zstd) {
  bool went_on = false;
  Reader reader(parquet_scan::OpenFile(path), UINT64_MAX, [&](Reader& self, QueryState& query, size_t index) {
    if ((!self.first && index) || self.scan->HasToRest(query, index) || self.OthersHaveToCome(index)) return InvokeResult::Waiting;
    const bool begins = !self.first;
    const auto rests = [&](size_t other) { return self.scan->HasToRest(query, other); };
    const auto result = self.Next(query, index);
    if (begins && self.first) {
      // A reader takes about 363 KB, or 415 KB with a decoder, as far as the free eighth does not cover that. One that comes needs
      // twice as much. With the second batch, the first one gives 62 KB back, and seven eighths are then 868 KB or 780 KB.
      self.Fill(query, zstd ? 830'000 : 930'000);
      query.Wake();
    } else if (!begins && !went_on && index != self.first) {
      CHECK(result.status == ScanStatus::Waiting && rests(index));
    } else if (!begins && !went_on && result.status == ScanStatus::Ready) {
      CHECK(self.rows < kGroupRows && std::ranges::count_if(self.resting, rests) == (zstd ? 3 : 0));
      self.filled.reset();
      went_on = true;
    }
    if (result.status == ScanStatus::Finished) return Finish(self);
    return result.status == ScanStatus::Waiting ? InvokeResult::Waiting : InvokeResult::Ready;
  });
  CHECK(reader.rows == kGroups * kGroupRows && went_on);
}

// Those that have read a part keep their decoder, and need no room for another one when they wait. Here all four contexts read a part.
// Then there is little memory, and only one goes on. When there is room for a reader that needs no new decoder, the others wake up, and one of them reads.
void ReadersKeepTheirDecoder(const std::string& path) {
  std::array<uint64_t, 4> rows{};
  size_t begun = 0, resting = 0;
  std::optional<size_t> one;
  bool woken = false, two_read = false;
  Reader reader(parquet_scan::OpenFile(path), UINT64_MAX, [&](Reader& self, QueryState& query, size_t index) {
    if (self.scan->HasToRest(query, index) || (begun < 4 && rows[index] == kGroupRows) || (woken && !two_read && index == one)) return InvokeResult::Waiting;
    ScanWork work;
    const auto result = self.scan->Next(query, index, 8'000, work);
    if (result.status == ScanStatus::Finished) return Finish(self);
    if (result.status != ScanStatus::Ready) {
      if (begun == 4 && self.scan->HasToRest(query, index)) {
        ++resting;
        // There is room for one of the three that wake up.
        CHECK(!woken || two_read || resting < 3);
      }
      return result.status == ScanStatus::Waiting ? InvokeResult::Waiting : InvokeResult::Ready;
    }
    self.rows += result.rows, rows[index] += result.rows;
    if (begun < 4) {
      if (rows[index] == kGroupRows && ++begun == 4) self.Fill(query, 700'000), query.Wake();
    } else if (!one) {
      CHECK(resting == 3);
      one = index;
      self.filled.reset();
      self.Fill(query, 830'000);  // As above: too little for two readers of 415 KB, and enough for two of 363 KB.
    } else if (!woken) {
      for (size_t other = 0; other < 4; ++other) CHECK(!self.scan->HasToRest(query, other));
      woken = true;
      resting = 0;
      return InvokeResult::Waiting;
    } else if (!two_read) {
      two_read = true;
      self.filled.reset();
      query.Wake();
    }
    return InvokeResult::Ready;
  });
  CHECK(reader.rows == 2 * kGroups * kGroupRows && two_read);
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

// The application reads this file. The query has one thread, so the contexts behind the first are only worth it while
// requests take long. Here one of these reads, and the others wait for room. Then requests get fast. It ends its part and
// has to let another one go on, although there is no more room than before.
void OneThatIsTooManyGivesWay(const std::string& path) {
  LongWait wait;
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
    // It has given out all rows of its part and does not begin another one.
    if (index == kExtra && self.rows == kGroupRows && !std::exchange(gave_way, true))
      CHECK(!self.scan->IsReading(index) && self.scan->HasToRest(query, index) && !self.scan->HasToRest(query, 0));
    return InvokeResult::Waiting;
  }, 1);
  CHECK(gave_way && reader.rows == kGroups * kGroupRows);
}

// What all contexts read ahead takes at most a quarter of the memory. Here three of them ask while requests take long.
// Then requests get fast, and one more asks when only one may read from then on. The first three still count.
void WindowsShareAQuarter(const std::string& path, uint64_t rows) {
  constexpr uint64_t kMemory = 32 << 20;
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
// --- Whole queries, over a file with 16 row groups and one with a single row group for all threads. ---

void MakeFiles(const std::filesystem::path& dir) {
  Session session(MakeTestRuntime({1, 1, 256 << 20}), 256 << 20);
  const std::string rows = " FROM range(131072) AS q(i)";
  WriteParquet(session.Sql("SELECT i, i * 7919 % 1000 AS k, 'text ' || i * 13 % 5000 AS s, [i, i + 1] AS l" + rows), (dir / "many.parquet").string(), {.row_group_rows = 8192});
  WriteParquet(session.Sql("SELECT i, i * 7919 % 1000 AS k" + rows), (dir / "one.parquet").string(), {.row_group_rows = 131072});
}
void Register(Session& session, const std::filesystem::path& dir) {
  for (const std::string name : {"many", "one"}) RegisterParquet(session, name, (dir / (name + ".parquet")).string());
}

// About twice what a single thread needs is enough for any number of them. All 16 at once would need several times as much.
void ThreadsShareASmallLimit(const std::filesystem::path& dir) {
  struct Case { std::string query; uint64_t kib; };
  for (const auto& [query, kib] : {
           Case{"SELECT i, k, s, l FROM many", 1300}, Case{"SELECT i, k FROM many WHERE k < 10", 600}, Case{"SELECT i, s FROM many WHERE s LIKE '%99%'", 600}, Case{"SELECT sum(i) AS a, sum(k) AS b FROM many", 600},
           Case{"SELECT k, count(*) AS n, max(i) AS m FROM many GROUP BY k ORDER BY k", 900}, Case{"SELECT i, s FROM many ORDER BY k, i LIMIT 20", 1800}, Case{"SELECT i FROM many LIMIT 20000", 600},
           Case{"SELECT i, k FROM one", 3500}}) {
    std::optional<RowSums> expected;
    for (const size_t threads : {1, 16}) {
      Session session(MakeTestRuntime({.cpu_threads = threads, .io_threads = 2}));
      Register(session, dir);
      for (const uint64_t limit : {uint64_t{0}, kib, 3 * kib}) {
        if (!limit && expected) continue;
        RowSums got;
        try {
          auto stream = session.Sql(query).Stream({.memory_limit = limit ? std::optional(limit << 10) : std::nullopt});
          while (const auto batch = stream.Next()) got.Add(*batch);
        } catch (const EngineError& error) {
          std::fprintf(stderr, "%s, %zu threads, %llu KiB: %s\n", query.c_str(), threads, static_cast<unsigned long long>(limit), error.what());
          CHECK(false);
        }
        if (!expected) expected = got;
        CHECK(got.rows == expected->rows && got.ordered == expected->ordered);
      }
    }
  }
}

// The join goes to disk with the smaller limits and stays in memory with the larger ones. Between these, the readers of the probe side
// need room too.
void ALargerLimitNeverMakesAJoinFail(const std::filesystem::path& dir) {
  for (const size_t threads : {1, 32}) {
    Session session(MakeTestRuntime({.cpu_threads = threads, .io_threads = 2, .spill_directory = dir}));
    Register(session, dir);
    session.RegisterTable("build", session.Sql("SELECT i AS k, i AS v FROM range(40000) AS q(i)").Collect());
    const auto query = session.Sql("SELECT count(*) AS n, CAST(sum(b.v) AS BIGINT) AS s, CAST(sum(t.k) AS BIGINT) AS k FROM many AS t LEFT JOIN build AS b ON t.i = b.k");
    const auto answer = [&](std::optional<uint64_t> limit) {
      const auto table = query.Collect({.memory_limit = limit});
      return ShowRow(table.batches()[0], 0);
    };
    const auto expected = answer({});
    for (uint64_t kib = 2500; kib < 9000; kib += 1000) CHECK(answer(kib << 10) == expected);
  }
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-readers-fit");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  const auto path = (dir / "data.parquet").string(), zstd = (dir / "zstd.parquet").string(), twice = (dir / "twice.parquet").string();
  {
    std::vector<Cell> values;
    for (int64_t i = 0; i < kGroups * kGroupRows; ++i) values.push_back(i * 7919 % 100'003);
    auto runtime = MakeTestRuntime({1, 1, 64 << 20});
    Session session(runtime, 64 << 20);
    const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
    const auto rows = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})}));
    WriteParquet(rows, path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = kGroupRows});
    WriteParquet(rows, zstd, {.compression = ParquetCompression::Zstd, .row_group_rows = kGroupRows});
    WriteParquet(rows.UnionAll(rows), twice, {.compression = ParquetCompression::Zstd, .row_group_rows = kGroupRows});
  }
  RUN(OneAlwaysReads(path, UINT64_MAX, kGroups * kGroupRows));
  RUN(OneAlwaysReads(path, kGroupRows + 1, 2 * kGroupRows));
  RUN(RoomCountsAtTheNextBatch(path));
  RUN(AReaderCountsUntilItsSecondBatch(path, false));
  RUN(AReaderCountsUntilItsSecondBatch(zstd, true));
  RUN(ReadersKeepTheirDecoder(twice));
  RUN(OneThatIsTooManyGivesWay(path));
  // Numbers that need all of their 64 bits. So each row group has about an eighth of the memory in that test.
  constexpr uint64_t kLargeRows = 4 * 500'000;
  const auto large = (dir / "large.parquet").string();
  WriteParquet(Session(MakeTestRuntime({1, 1, 64 << 20}), 64 << 20).Sql("SELECT CAST(sin(i) * 9e18 AS BIGINT) AS x FROM range(" + std::to_string(kLargeRows) + ") t(i)"),
               large, {.compression = ParquetCompression::Uncompressed, .row_group_rows = kLargeRows / 4});
  RUN(WindowsShareAQuarter(large, kLargeRows));
  RUN(NoReadersWithoutAPart(path));
  MakeFiles(dir);
  RUN(ThreadsShareASmallLimit(dir));
  RUN(ALargerLimitNeverMakesAJoinFail(dir));
}
