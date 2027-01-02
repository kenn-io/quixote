// SPDX-License-Identifier: MIT
// Parquet files that the application reads. A read can fail or take for ever, wherever a scan makes one.
// A test that fails here can also hang, until its time limit.
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <climits>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <future>
#include <condition_variable>
#include <functional>
#include <initializer_list>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "check.h"
#include "chosen_order.h"
#include "controlled_source.h"
#include "executor.h"
#include "failing_new.h"
#include "iterate.h"
#include "parquet/file.h"
#include "parquet_field_ids.h"
#include "parquet_files.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::test;

namespace {
using Look = Remote::Look;
using Strings = std::vector<std::string>;
constexpr uint64_t MiB = 1 << 20;

struct StoreError : std::runtime_error {
  explicit StoreError(int request) : std::runtime_error("no answer"), request(request) {}
  const int request;
};

// Two files of 3,000 rows with small pages.
std::vector<std::shared_ptr<const Bytes>> MakeFiles(uint32_t row_group_rows) {
  const auto dir = MakeTestDirectory("quixote-parquet-host");
  Session session(MakeTestRuntime({2, 2, 256 * MiB}), 64 * MiB);
  std::vector<std::shared_ptr<const Bytes>> bytes;
  for (int f = 0; f < 2; ++f) {
    const auto path = (dir / ("part" + std::to_string(f) + ".parquet")).string();
    const auto first = std::to_string(f * 3000), last = std::to_string((f + 1) * 3000);
    WriteParquet(session.Sql("SELECT range AS id, range * 7919 % 1000 AS k, 'tag' || CAST(range % 13 AS VARCHAR) AS s,"
                             " 'text' || CAST(range * 31 AS VARCHAR) AS w FROM range(" + first + ", " + last + ")"),
                 path, {.row_group_rows = row_group_rows, .page_rows = 300});
    bytes.push_back(Load(path));
  }
  std::error_code ignored;
  std::filesystem::remove_all(dir, ignored);
  return bytes;
}
const std::vector<std::shared_ptr<const Bytes>>& Files() {
  static const auto files = MakeFiles(1500);
  return files;
}
// Here the first row group of the scan is all of the first file, and the second one all of the second file.
const std::vector<std::shared_ptr<const Bytes>>& FilesOfOneGroup() {
  static const auto files = MakeFiles(3000);
  return files;
}

// All pages, a filter with late columns, a range that the page index finds, a fetch by position, a join whose keys
// filter the other side, and the rounds of a recursion.
const char* const kQueries[] = {
    "SELECT id, k, s, w FROM t ORDER BY id",
    "SELECT id, w FROM t WHERE s = 'tag5' AND k < 500",
    "SELECT id, w FROM t WHERE id BETWEEN 1700 AND 1720",
    "SELECT id, k, s, w FROM t ORDER BY k, id LIMIT 1",
    "SELECT a.id, b.w FROM t a JOIN t b ON a.id = b.id WHERE a.k < 10 ORDER BY a.id",
    "WITH RECURSIVE r AS (SELECT 0::BIGINT AS n UNION ALL SELECT t.id FROM t JOIN r ON t.id = r.n + 1500) SELECT n FROM r ORDER BY n",
};

// Statistics do not tell that only the first one has odd numbers. The second one has 16 pages without any.
const std::pair<std::shared_ptr<const Bytes>, std::shared_ptr<const Bytes>>& FilesForOddNumbers() {
  static const auto files = [] {
    const auto dir = MakeTestDirectory("quixote-parquet-host");
    Session session(MakeTestRuntime({1, 1, 64 * MiB}), 32 * MiB);
    const auto file = [&](const std::string& name, const std::string& sql) {
      const auto path = (dir / name).string();
      WriteParquet(session.Sql(sql), path, {.page_rows = 1024});
      return Load(path);
    };
    const std::pair both{file("small", "SELECT range AS id FROM range(1024)"), file("even", "SELECT 2 * range AS id FROM range(16384)")};
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
    return both;
  }();
  return files;
}

// Does something at one of the reads of all files that share it, counted from 0.
struct AtRead {
  std::atomic<int> left{INT_MAX};
  Look then = [](const CancelToken&) {};
  bool Reached() const { return left < 0; }
  static Look Of(const std::shared_ptr<AtRead>& at) {
    return [at](const CancelToken& cancel) { if (at->left.fetch_sub(1) == 0) at->then(cancel); };
  }
};

std::vector<ParquetFile> Remotes(const Look& look) {
  std::vector<ParquetFile> files;
  for (const auto& bytes : Files()) files.push_back({.file = std::make_shared<Remote>(bytes, look)});
  return files;
}

void UntilCancelled(const CancelToken& cancel) {
  std::latch told(1);
  const auto callback = cancel.OnCancel([&] { told.count_down(); });
  told.wait();
}

// How a scan reads such a file: all that it needs of a small row group at once, what the page index has left of a larger
// one, both with short requests, or without memory for that one page after the other.
enum class Way { Groups, Index, Short, Pages };
class Reads {
 public:
  explicit Reads(Way way) {
    if (way == Way::Index) limits_.cheap = 100;
    if (way == Way::Short) limits_.cheap = 100, limits_.request = 5000;
    if (way == Way::Pages) limits_.window = 0;
  }
  ~Reads() {
    limits_.window = window_;
    limits_.request = request_;
    limits_.cheap = cheap_;
  }
  Reads(const Reads&) = delete;
  Reads& operator=(const Reads&) = delete;

 private:
  detail::parquet_scan::ReadAhead& limits_ = detail::parquet_scan::HostReadAhead();
  const int64_t window_ = limits_.window, request_ = limits_.request, cheap_ = limits_.cheap;
};

// Page after page there are many requests, and with each one threads take turns. That is slow on a machine with few cores.
std::array<size_t, 2> ThreadsFor(Way way) { return {1, way == Way::Pages ? size_t{2} : size_t{4}}; }

// Every request counts as one that takes long, or none does, whatever the clock says.
class Long {
 public:
  explicit Long(bool all) { Set(all); }
  ~Long() { limit_ = before_; }
  void Set(bool all) { limit_ = all ? 0 : INT64_MAX; }
  Long(const Long&) = delete;
  Long& operator=(const Long&) = delete;

 private:
  std::atomic<int64_t>& limit_ = detail::parquet_scan::HostReadAhead().long_wait;
  const int64_t before_ = limit_;
};

void CheckIdle(Runtime& runtime) {
  const auto stats = runtime.stats();
  CHECK(stats.active_reserved_bytes == 0 && stats.working_live_bytes == 0 && stats.held_bytes == 0);
}

int CountReads(const Session& session, AtRead& at, const char* sql) {
  at.left = INT_MAX;
  (void)session.Sql(sql).Collect();
  return INT_MAX - at.left;
}

// What the application throws reaches the caller as it is, from any read. For the index of a page or a dictionary
// too, which a scan could do without if it did not fit into memory.
void EachReadCanFail(Way way) {
  const Reads reads_by(way);
  for (const size_t threads : ThreadsFor(way)) {
    const auto runtime = MakeTestRuntime({threads, 1, 256 * MiB});
    Session session(runtime, 64 * MiB);
    const auto at = std::make_shared<AtRead>();
    session.RegisterQuery("t", ScanParquet(session, Remotes(AtRead::Of(at))));
    for (const auto* sql : kQueries) {
      const int reads = CountReads(session, *at, sql);
      CHECK(reads >= (way == Way::Pages ? 4 : way == Way::Groups ? 1 : 2));
      for (int i = 0; i < reads; ++i) {
        bool failed = false;
        at->then = [i](const CancelToken&) { throw StoreError(i); };
        at->left = i;
        try { (void)session.Sql(sql).Collect(); }
        catch (const StoreError& error) { failed = error.request == i; }
        CHECK(failed || !at->Reached());

        failed = false;
        at->then = [](const CancelToken&) { throw EngineError(ErrorCode::ResourceLimit, "too many requests"); };
        at->left = i;
        try { (void)session.Sql(sql).Collect(); }
        catch (const EngineError& error) { failed = error.what() == std::string_view("too many requests"); }
        CHECK(failed || !at->Reached());
      }
    }
    CheckIdle(*runtime);
  }
}

// Gives one byte too few in the read that `at` says.
class Short final : public Remote {
 public:
  Short(std::shared_ptr<const Bytes> bytes, std::shared_ptr<AtRead> at, std::string name)
      : Remote(std::move(bytes), [](const CancelToken&) {}, std::move(name)), at_(std::move(at)) {}
  std::size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken& cancel) override {
    return Remote::ReadAt(offset, to, cancel) - (at_->left.fetch_sub(1) == 0);
  }

 private:
  const std::shared_ptr<AtRead> at_;
};

void AShortReadIsAnError() {
  Session session(MakeTestRuntime({2, 1, 256 * MiB}), 64 * MiB);
  for (const std::string name : {"", "bucket/7"}) {
    const auto at = std::make_shared<AtRead>();
    const auto scan = [&] { return ScanParquet(session, {{.file = std::make_shared<Short>(Files()[0], at, name)}}); };
    session.RegisterQuery("t", scan());
    const int reads = CountReads(session, *at, kQueries[1]);
    const auto expected = (name.empty() ? "a file" : "file '" + name + "'") + " of the application gave ";
    for (int i = 0; i < reads; ++i) {
      at->left = i;
      const auto error = Fails(ErrorCode::IO, [&] { (void)session.Sql(kQueries[1]).Collect(); });
      CHECK(error.starts_with(expected) && error.find(" bytes instead of ") != std::string::npos);
    }
    at->left = 0;  // Of the footer.
    CHECK(Fails(ErrorCode::IO, [&] { (void)scan(); }).starts_with(expected));
  }
}

// Every way to end a query interrupts a read that waits. What the application does then counts for nothing.
void EachReadCanBeInterrupted(Way way) {
  const Reads reads_by(way);
  enum class End { Cancel, Close, Drop };
  for (const size_t threads : ThreadsFor(way)) {
    const auto runtime = MakeTestRuntime({threads, 1, 256 * MiB});
    for (const auto* sql : kQueries) {
      const auto at = std::make_shared<AtRead>();
      int reads;
      {
        Session session(runtime, 64 * MiB);
        session.RegisterQuery("t", ScanParquet(session, Remotes(AtRead::Of(at))));
        reads = CountReads(session, *at, sql);
      }
      for (const auto end : {End::Cancel, End::Close, End::Drop}) {
        for (int i = static_cast<int>(end); i < reads; i += 3) {
          Session session(runtime, 64 * MiB);
          at->left = INT_MAX;
          session.RegisterQuery("t", ScanParquet(session, Remotes(AtRead::Of(at))));
          at->then = [i](const CancelToken& cancel) {
            UntilCancelled(cancel);
            if (i % 2) throw StoreError(i);
          };
          at->left = i;
          std::optional<ResultStream> stream = session.Sql(sql).Stream();
          // Takes the rows that come before this read, or the query could wait for that.
          bool more = true;
          while (more && !at->Reached())
            if (stream->WaitFor(std::chrono::milliseconds(1))) more = stream->Next().has_value();
          if (end == End::Cancel) session.Cancel();
          if (end == End::Close) session.Close();
          if (more && end != End::Drop)
            Fails(ErrorCode::Cancelled, [&] { while (stream->Next()) {} });
          stream.reset();
        }
      }
    }
    CheckIdle(*runtime);
  }
}

// The read hangs until nobody needs it. Everything else goes on with one thread for queries and one for files.
void AReadThatHangsStopsNoOtherQuery() {
  const auto directory = MakeTestDirectory("quixote-parquet-host-spill");
  const auto runtime = MakeTestRuntime({1, 1, 64 * MiB, directory, 1ULL << 30});
  Session waits(runtime, 16 * MiB), other(runtime, MiB);
  ControlledCall call;
  const auto at = std::make_shared<AtRead>();
  auto scan = ScanParquet(waits, Remotes(AtRead::Of(at)));
  at->then = [&](const CancelToken& cancel) { call.entered.count_down(); UntilCancelled(cancel); };
  at->left = 0;
  auto stream = scan.Stream();
  call.entered.wait();
  const auto groups = other.Sql("SELECT count(*), sum(n) FROM (SELECT range AS a, count(*) AS n FROM range(60000) GROUP BY a)").Collect();
  CHECK(Rows(groups) == Strings{"60000|60000"} && runtime->stats().total_spilled_bytes > 0);
  CHECK(!stream.WaitFor(std::chrono::milliseconds(0)));
  waits.Cancel();
  Fails(ErrorCode::Cancelled, [&] { (void)stream.Next(); });
  std::filesystem::remove_all(directory);
}

// Two files, which two contexts read at the same time: the first file answers when the second one is asked. What that
// one does then is up to the test.
struct Together {
  std::latch second_asked{1};
  std::atomic<bool> planned{false}, asked{false};
  std::vector<ParquetFile> Files(const Look& second) {
    const auto& files = FilesOfOneGroup();
    return {{.file = std::make_shared<Remote>(files[0], [this](const CancelToken&) { if (planned) second_asked.wait(); })},
            {.file = std::make_shared<Remote>(files[1], [this, second](const CancelToken& cancel) {
              if (!planned) return;
              if (!asked.exchange(true) && !second_asked.try_wait()) second_asked.count_down();
              second(cancel);
            })}};
  }
};

// The first file has all rows that are needed. The reads of the second one hang until somebody says so. If the rows of
// the limit are the first ones of the scan, nobody asks for it at all. Else the first file waits until somebody has.
void ALimitEndsTheReads() {
  auto& rows_per_context = detail::RoundRowsPerContext();
  const auto before = rows_per_context.exchange(1);
  struct Case { const char* sql; Strings rows; bool asks; };
  const Case queries[] = {
      {"SELECT id FROM t LIMIT 3", {"0", "1", "2"}, false},
      {"SELECT id FROM t WHERE k >= 0 LIMIT 3", {"0", "1", "2"}, false},  // The footers say that all rows pass.
      {"SELECT sum(id) FROM (SELECT id FROM t LIMIT 3)", {"3"}, false},
      {"(SELECT id FROM t LIMIT 2) UNION ALL SELECT -1", {"0", "1", "-1"}, false},
      {"SELECT id FROM (SELECT id FROM t UNION ALL SELECT id FROM t) LIMIT 3", {"0", "1", "2"}, true},
      {"WITH RECURSIVE r AS (SELECT 0::BIGINT AS n UNION ALL SELECT n + 1 + id FROM r, (SELECT id FROM t LIMIT 1) AS one WHERE n < 3)"
       " SELECT n FROM r", {"0", "1", "2", "3"}, false},
      {"WITH RECURSIVE r AS (SELECT 0::BIGINT AS n UNION ALL (SELECT t.id + 1 AS n FROM t JOIN r ON t.k = r.n LIMIT 1)) SELECT n FROM r LIMIT 2",
       {"0", "1"}, true},
  };
  for (const size_t threads : {1, 4}) {
    const auto runtime = MakeTestRuntime({threads, 1, 256 * MiB});
    for (const auto& [sql, rows, asks] : queries) {
      Session session(runtime, 64 * MiB);
      Together files;
      session.RegisterQuery("t", ScanParquet(session, files.Files([](const CancelToken& cancel) {
        UntilCancelled(cancel);
        throw StoreError(1);
      })));
      files.planned = true;
      if (!asks) files.second_asked.count_down();
      CHECK(Rows(session.Sql(sql).Collect({.max_contexts = 2})) == rows);
      CHECK(files.asked == asks);
    }
    CheckIdle(*runtime);
  }
  rows_per_context = before;
}

// The application does not have to look at the token. Then its read can outlast the part of the query that it is for:
// a branch of a UNION ALL that has its rows, or a round of a recursion.
void AReadOutlastsItsStage() {
  auto& rows_per_context = detail::RoundRowsPerContext();
  const auto before = rows_per_context.exchange(1);
  for (const size_t threads : {1, 4}) {
    const auto runtime = MakeTestRuntime({threads, 1, 256 * MiB});
    for (const std::string sql : {
             "(SELECT t.id FROM t JOIN few ON t.k = few.x WHERE t.id >= 0 LIMIT 1) UNION ALL SELECT -1",
             "WITH RECURSIVE r AS (SELECT 0::BIGINT AS n UNION ALL (SELECT (t.id + 1) % 1000 AS n FROM t JOIN r ON t.k = r.n LIMIT 1))"
             " SELECT n FROM r LIMIT 4"}) {
      Session session(runtime, 64 * MiB);
      session.RegisterTable("few", session.Sql("SELECT range * 100 AS x FROM range(3)").Collect());
      session.RegisterQuery("t", ScanParquet(session, {InMemory(FilesOfOneGroup()[0]), InMemory(FilesOfOneGroup()[1])}));
      const auto expected = Rows(session.Sql(sql).Collect());
      std::latch go(1);
      std::atomic<int> returned{0};
      Together files;
      session.RegisterQuery("t", ScanParquet(session, files.Files([&](const CancelToken&) {
        go.wait();
        ++returned;
      })));
      files.planned = true;
      auto stream = session.Sql(sql).Stream({.max_contexts = 2});
      Strings rows;
      while (rows.size() < expected.size())
        for (auto& row : Rows(Table::FromBatches(stream.schema(), {*stream.Next()}))) rows.push_back(std::move(row));
      CHECK(returned == 0);
      go.count_down();
      CHECK(!stream.Next() && rows == expected && returned > 0);
    }
    CheckIdle(*runtime);
  }
  rows_per_context = before;
}

// First learns where the pages end that a query reads. Then calls `hold` in each read of the last one.
class HoldsEnd final : public Remote {
 public:
  using Remote::Remote;
  std::size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken& cancel) override {
    const auto last = offset + to.size();
    if (!hold) {
      for (auto seen = end.load(); seen < last && !end.compare_exchange_weak(seen, last);) {}
    } else if (offset < end && last >= end) {
      hold(cancel);
    }
    return Remote::ReadAt(offset, to, cancel);
  }
  std::atomic<uint64_t> end = 0;
  Look hold;
};

// The last page can come much later than the others of its row group. The rows before it come out.
void RowsDoNotWaitForTheNextRead(Way way) {
  const Reads reads_by(way);
  // A bit more than a page, so the last request also has the end of the page before.
  if (way != Way::Pages) detail::parquet_scan::HostReadAhead().request = 100'000;
  const auto dir = MakeTestDirectory("quixote-parquet-host-pages");
  const auto path = (dir / "pages.parquet").string();
  for (const size_t threads : {1, 4}) {
    Session session(MakeTestRuntime({threads, 1, 256 * MiB}), 64 * MiB);
    WriteParquet(session.Sql("SELECT range AS id, range * 7919 % 1000003 AS k FROM range(100000)"), path,
                 {.compression = ParquetCompression::Uncompressed, .row_group_rows = 100000, .page_rows = 10000, .overwrite = true});
    const auto file = std::make_shared<HoldsEnd>(Load(path));
    session.RegisterQuery("t", ScanParquet(session, {{.file = file}}));
    file->end = 0;
    // Reads no index, which would come after the pages.
    (void)session.Sql("SELECT k FROM t").Collect({.max_contexts = 1});
    const uint64_t end = file->end;
    for (const auto* sql : {"SELECT k FROM t", "SELECT k FROM t WHERE k % 500 = 0", "SELECT id, k FROM t WHERE k % 500 = 0"}) {
      file->hold = nullptr;
      const auto expected = Rows(session.Sql(sql).Collect());
      std::latch go(1);
      file->end = end;
      file->hold = [&](const CancelToken&) { go.wait(); };
      auto stream = session.Sql(sql).Stream();
      Strings rows;
      const auto take = [&](const Batch& batch) {
        for (auto& row : Rows(Table::FromBatches(batch.schema(), {batch}))) rows.push_back(std::move(row));
      };
      while (rows.size() < expected.size() / 5 * (way == Way::Pages ? 4 : 3)) take(*stream.Next());
      go.count_down();
      while (const auto batch = stream.Next()) take(*batch);
      CHECK(rows == expected);
    }
  }
  std::filesystem::remove_all(dir);
}

// A runtime that can say when it rests, although requests to the application still wait.
struct Watched {
  static inline detail::Executor* cpu;
  // Calls so far, and those that run now. Never reset, because a thread can count down after its query is over.
  static inline std::atomic<int> begun, active;
  struct Calls final : detail::Executor {
    bool Submit(std::function<void()> task) override {
      ++begun, ++active;
      return threads->Submit([task = std::move(task)]() mutable { task(); task = {}; --active; });
    }
    size_t capacity() const noexcept override { return threads->capacity(); }
    size_t metadata_bytes() const noexcept override { return threads->metadata_bytes(); }
    bool IsWorker() const noexcept override { return threads->IsWorker(); }
    void Drain() override { threads->Drain(); }
    void Close() override { threads->Close(); }
    std::unique_ptr<detail::Executor> threads = detail::MakeWaitingThreads();
  };
  static std::shared_ptr<Runtime> Make(const RuntimeOptions& options) {
    return detail::RuntimeAccess::Make(options, [](size_t threads) {
      auto pool = MakeTestExecutor(threads);
      cpu = pool.get();
      return pool;
    }, []() -> std::unique_ptr<detail::Executor> { return std::make_unique<Calls>(); });
  }
  // Returns when nothing runs but the calls that `waiting` counts, and nothing has begun meanwhile.
  static void Rest(const std::function<int()>& waiting) {
    for (int before = -1; before != begun || active != waiting();) {
      while (active != waiting()) std::this_thread::yield();
      before = begun;
      cpu->Drain();
    }
  }
};

// The first read waits, and the others get as far ahead as they can. From then on nothing runs until the read is over.
void NobodyWorksWhileAReadWaits() {
  struct HoldsFirst final : Remote {
    using Remote::Remote;
    size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken& cancel) override {
      if (offset < 5000 && hold.exchange(false)) call();
      return Remote::ReadAt(offset, to, cancel);
    }
    std::atomic<bool> hold{false};
    ControlledCall call;
  };
  const auto dir = MakeTestDirectory("quixote-parquet-host-pages");
  const auto path = (dir / "groups.parquet").string();
  for (const auto* sql : {"SELECT id, z FROM t JOIN u ON k = u.n WHERE k < 20", "SELECT id, z FROM t JOIN u ON k = u.n",
                          "SELECT id, w FROM t WHERE k < 500"}) {
    auto runtime = Watched::Make({1, 1, 256 * MiB});
    Session session(runtime, 64 * MiB);
    WriteParquet(session.Sql("SELECT range AS id, range * 7919 % 1000 AS k, 'text' || CAST(range * 31 AS VARCHAR) AS w FROM range(40000)"),
                 path, {.row_group_rows = 1000, .page_rows = 200, .overwrite = true});
    const auto file = std::make_shared<HoldsFirst>(Load(path));
    session.RegisterQuery("t", ScanParquet(session, {{.file = file}}));
    session.RegisterQuery("u", session.Sql("SELECT range AS n, range * 2 AS z FROM range(1000)"));
    const auto rows = session.Sql(sql).Collect({.max_contexts = 8}).num_rows();
    file->hold = true;
    auto stream = session.Sql(sql).Stream({.max_contexts = 8});
    file->call.entered.wait();
    Watched::Rest([] { return 1; });
    file->call.release.count_down();
    uint64_t streamed = 0;
    while (const auto batch = stream.Next()) streamed += batch->num_rows();
    CHECK(streamed == rows);
  }
  std::filesystem::remove_all(dir);
}

// The rows before the last page are all that the query needs, but only a later part of it knows that. Several parts can
// hold back small batches to combine them. If one did it here, the last read would never end.
void RowsEndTheReadThatWaits(Way way) {
  const Reads reads_by(way);
  if (way != Way::Pages) detail::parquet_scan::HostReadAhead().request = 75'000;  // Pages of 55,000 bytes, each read with the next header.
  const auto dir = MakeTestDirectory("quixote-parquet-host-pages");
  const auto path = (dir / "pages.parquet").string();
  Session session(MakeTestRuntime({1, 1, 512 * MiB}), 256 * MiB);
  // Three pages, whose rows with k % 5000 = 0 are 2, 2 and 2. The first one is k = 0.
  WriteParquet(session.Sql("SELECT (range * range % 999983) * 10000000 + range % 5000 AS k FROM range(30000)"), path,
               {.compression = ParquetCompression::Uncompressed, .row_group_rows = 30000, .page_rows = 10000});
  const auto file = std::make_shared<HoldsEnd>(Load(path));
  std::filesystem::remove_all(dir);
  session.RegisterQuery("t", ScanParquet(session, {{.file = file}}));
  session.RegisterTable("one", session.Sql("SELECT 1 AS n").Collect());
  file->end = 0;
  (void)session.Sql("SELECT k FROM t").Collect({.max_contexts = 1});
  file->hold = UntilCancelled;
  const std::pair<const char*, uint64_t> queries[] = {
      {"SELECT DISTINCT k FROM t, one WHERE k % 5000 = 0 AND k >= 5000 LIMIT 2", 2},
      {"SELECT k FROM (SELECT k FROM t WHERE k % 5000 = 0 UNION ALL SELECT -1) LIMIT 4", 4}};
  for (const auto& [sql, rows] : queries)
    for (const uint64_t limit : {8 * MiB, 200 * MiB})
      CHECK(session.Sql(sql).Collect({.memory_limit = limit, .max_contexts = 2}).num_rows() == rows);
}

// A profile counts what the application reads as it counts local reads.
void AProfileCountsTheReads() {
  Session session(MakeTestRuntime({2, 1, 256 * MiB}), 64 * MiB);
  const auto at = std::make_shared<AtRead>();
  session.RegisterQuery("t", ScanParquet(session, Remotes(AtRead::Of(at))));
  // For other tests: the fourth query still reads the other columns of its best row by their position.
  const auto top = *session.Sql(kQueries[3]).Collect({.profile = true}).profile();
  CHECK(std::ranges::any_of(top.operators, [](const auto& op) { return op.name == "Fetch"; }));
  at->left = INT_MAX;
  const auto profile = *session.Sql(kQueries[1]).Collect({.profile = true}).profile();
  uint64_t reads = 0, bytes = 0;
  for (const auto& op : profile.operators) reads += op.io_reads, bytes += op.io_bytes;
  CHECK(reads == uint64_t(INT_MAX - at->left) && bytes > 1000);
}

// Each execution has a token of its own, and nothing keeps the files after the last one.
void OnePlanRunsTwiceAtOnce() {
  const auto runtime = MakeTestRuntime({1, 1, 256 * MiB});
  Session session(runtime, 64 * MiB);
  struct Execution {
    std::latch reads{1}, go{1};
    CancelToken token;
  } executions[2];
  std::atomic<int> next{-1};
  auto files = Remotes([&](const CancelToken& cancel) {
    if (next < 0) return;
    const int i = next++;
    if (i >= 2) return;
    executions[i].token = cancel;
    const auto callback = cancel.OnCancel([&] { executions[i].go.count_down(); });
    executions[i].reads.count_down();
    executions[i].go.wait();
  });
  const std::weak_ptr<RandomAccessFile> file = files[1].file;
  std::optional<Query> scan = ScanParquet(session, std::move(files), std::vector<std::string>{"id"});
  const auto expected = Rows(scan->Collect());
  CHECK(expected.size() == 6000);
  next = 0;
  std::optional<ResultStream> first = scan->Stream({.max_contexts = 1}), second;
  executions[0].reads.wait();
  second = scan->Stream({.max_contexts = 1});
  executions[1].reads.wait();
  scan.reset();
  first.reset();
  CHECK(executions[0].token.cancelled() && !executions[1].token.cancelled());
  executions[1].go.count_down();
  Strings rows;
  while (const auto batch = second->Next())
    for (auto& row : Rows(Table::FromBatches(batch->schema(), {*batch}))) rows.push_back(std::move(row));
  CHECK(rows == expected);
  second.reset();
  CHECK(file.expired());
}

// The footers are read while a query is planned, with SQL or without it.
class Lake final : public Catalog {
 public:
  explicit Lake(Look look) : look_(std::move(look)) {}
  std::optional<Query> ResolveTable(const BindContext& context, const TableName&) override {
    return ScanParquet(context.session(), Remotes(look_));
  }

 private:
  const Look look_;
};

void PlanningCanFailOrBeInterrupted() {
  const auto runtime = MakeTestRuntime({1, 1, 256 * MiB});
  const auto at = std::make_shared<AtRead>();
  Session session(runtime, 64 * MiB);
  session.RegisterCatalog("lake", std::make_shared<Lake>(AtRead::Of(at)));
  (void)ScanParquet(session, Remotes(AtRead::Of(at)));
  const int reads = INT_MAX - at->left;
  CHECK(reads == 2);  // One for the end of each file.
  for (const bool sql : {false, true}) {
    const auto plan = [&](Session& from) {
      if (sql) (void)from.Sql("SELECT id FROM lake.main.t");
      else (void)ScanParquet(from, Remotes(AtRead::Of(at)));
    };
    for (int i = 0; i < reads; ++i) {
      at->then = [i](const CancelToken&) { throw StoreError(i); };
      at->left = i;
      bool failed = false;
      try { plan(session); }
      catch (const StoreError& error) { failed = error.request == i; }
      CHECK(failed);

      for (const bool close : {false, true}) {
        Session interrupted(runtime, 64 * MiB);
        interrupted.RegisterCatalog("lake", std::make_shared<Lake>(AtRead::Of(at)));
        std::latch reached(1);
        at->then = [&](const CancelToken& cancel) {
          reached.count_down();
          UntilCancelled(cancel);
          if (i % 2) throw StoreError(i);
        };
        at->left = i;
        std::exception_ptr wrong;
        std::thread planner([&] {
          try { Fails(ErrorCode::Cancelled, [&] { plan(interrupted); }); }
          catch (...) { wrong = std::current_exception(); }
        });
        reached.wait();
        if (close) interrupted.Close();
        else interrupted.Cancel();
        planner.join();
        if (wrong) std::rethrow_exception(wrong);
      }
    }
  }
}

struct Huge final : Remote {
  Huge() : Remote(Files()[0]) {}
  uint64_t size() const override { return UINT64_MAX; }
};
struct Gone final : Remote {
  Gone() : Remote(Files()[0]) {}
  uint64_t size() const override { throw StoreError(0); }
};

using Ranges = std::vector<std::pair<uint64_t, uint64_t>>;  // From the first byte to the one behind the last.

// Writes down what a scan asks for.
class Recorded final : public Remote {
 public:
  using Remote::Remote;
  std::size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken& cancel) override {
    {
      std::lock_guard lock(mutex_);
      ranges_.push_back({offset, offset + to.size()});
    }
    return Remote::ReadAt(offset, to, cancel);
  }
  Ranges Take() {
    std::lock_guard lock(mutex_);
    std::ranges::sort(ranges_);
    return std::exchange(ranges_, {});
  }

 private:
  std::mutex mutex_;
  Ranges ranges_;
};

void RangesShareRequests() {
  using detail::parquet_scan::FileRange;
  const auto plan = [](std::vector<FileRange> wanted) {
    Ranges requests;
    for (const auto& request : detail::parquet_scan::PlanRequests(std::move(wanted), 3, 10, 100)) requests.push_back({request.begin, request.end});
    return requests;
  };
  CHECK(plan({}).empty() && plan({{5, 5}}).empty());
  CHECK((plan({{50, 60}, {0, 40}}) == Ranges{{0, 60}}));                    // In any order, with a gap of 10.
  CHECK((plan({{0, 40}, {51, 60}}) == Ranges{{0, 40}, {51, 60}}));          // 11 is too much.
  CHECK((plan({{0, 40}, {20, 30}, {30, 50}, {0, 5}}) == Ranges{{0, 50}}));  // Nothing twice.
  CHECK((plan({{0, 60}, {60, 101}}) == Ranges{{0, 60}, {60, 101}}));        // Not longer than 100, unless a range is.
  CHECK((plan({{7, 230}, {225, 240}}) == Ranges{{7, 107}, {107, 207}, {207, 240}}));
  // Never more for nothing than what is wanted, over all gaps of a request.
  CHECK((plan({{0, 4}, {12, 16}}) == Ranges{{0, 16}}) && (plan({{0, 4}, {13, 17}}) == Ranges{{0, 4}, {13, 17}}));
  CHECK((plan({{0, 4}, {10, 14}, {21, 24}}) == Ranges{{0, 14}, {21, 24}}));
  CHECK((plan({{0, 1}, {4, 5}, {8, 9}}) == Ranges{{0, 5}, {8, 9}}));  // 3 is small, 6 is not.
}

// A row group takes one request, and a small one takes no second one for the columns that wait for a filter.
void OneRequestForARowGroup() {
  const auto file = std::make_shared<Recorded>(FilesOfOneGroup()[0]);
  Session session(MakeTestRuntime({1, 1, 512 * MiB}), 256 * MiB);
  session.RegisterQuery("t", ScanParquet(session, {{.file = file}}));
  const auto size = file->size();
  CHECK((file->Take() == Ranges{{0, size}}));  // Shorter than 64 KiB, so all of it is the end.
  CHECK(session.Sql("SELECT * FROM t").Collect().num_rows() == 3000 && file->Take().size() == 1);
  // Nor for the page index, or for rows that are fetched by their position.
  for (const auto& [sql, rows] : {std::pair{"SELECT * FROM t WHERE k < 500", 1500}, {"SELECT * FROM t WHERE id >= 2990", 10}})
    CHECK(session.Sql(sql).Collect().num_rows() == uint64_t(rows) && file->Take().size() == 1);
  CHECK(session.Sql("SELECT * FROM t ORDER BY k, id LIMIT 1").Collect().num_rows() == 1 && file->Take().size() == 2);
  // If the file does not say how long its texts are, a page can be far longer in memory. The index may keep it away.
  const auto unknown = std::make_shared<Recorded>(WithFooter(*FilesOfOneGroup()[0], [](auto& meta) {
    for (auto& column : meta.row_groups[0].columns) column.meta_data.__isset.size_statistics = false;
  }));
  session.RegisterQuery("u", ScanParquet(session, {{.file = unknown}}));
  unknown->Take();
  CHECK(session.Sql("SELECT * FROM u WHERE id >= 2990").Collect().num_rows() == 10 && unknown->Take().size() > 1);
  const Reads reads_by(Way::Pages);
  CHECK(session.Sql("SELECT * FROM t").Collect().num_rows() == 3000);
  const auto pages = file->Take();
  CHECK(pages.size() >= 4);  // At least one for each column.
  for (size_t i = 1; i < pages.size(); ++i) CHECK(pages[i - 1].second <= pages[i].first);
}

// Footers of many files come side by side. The first of them that fails ends the others.
void FootersComeTogether() {
  Session session(MakeTestRuntime({1, 1, 256 * MiB}), 64 * MiB);
  std::atomic<int> running{0}, most{0};
  std::latch sixteen(16);
  std::vector<ParquetFile> files;
  for (int i = 0; i < 40; ++i)
    files.push_back({.file = std::make_shared<Remote>(Files()[0], [&, i](const CancelToken&) {
      const auto now = ++running;
      for (auto seen = most.load(); seen < now && !most.compare_exchange_weak(seen, now);) {}
      if (i < 16) sixteen.arrive_and_wait();
      --running;
    })});
  CHECK(ScanParquet(session, files).Select({CountRows()}).Collect().num_rows() == 1 && most == 16);

  // The first file only ends when it is told, and that is because of the second one.
  bool failed = false;
  try {
    (void)ScanParquet(session, {{.file = std::make_shared<Remote>(Files()[0], UntilCancelled)},
                                {.file = std::make_shared<Remote>(Files()[1], [](const CancelToken&) { throw StoreError(9); })}});
  } catch (const StoreError& error) { failed = error.request == 9; }
  CHECK(failed);

  // A footer that is longer than one request brings takes a second one.
  std::string wide = "SELECT range AS c0";
  for (int c = 1; c < 1500; ++c) wide += ", range + " + std::to_string(c) + " AS c" + std::to_string(c);
  const auto dir = MakeTestDirectory("quixote-parquet-host-wide");
  WriteParquet(session.Sql(wide + " FROM range(2)"), (dir / "wide.parquet").string());
  const auto file = std::make_shared<Recorded>(Load(dir / "wide.parquet"));
  std::filesystem::remove_all(dir);
  const auto scan = ScanParquet(session, {{.file = file}});
  const auto size = file->size();
  const auto reads = file->Take();
  CHECK(reads.size() == 2 && reads[0].second == reads[1].first && reads[1] == (std::pair{size - (64 << 10), size}));
  CHECK(Rows(scan.Select({Col("c0"), Col("c1499")}).Collect()) == (Strings{"0|1499", "1|1500"}));
}

// Writes one file.
std::shared_ptr<const Bytes> Pages(const std::string& sql, uint32_t rows, uint32_t page_rows,
                                   ParquetCompression compression = ParquetCompression::Uncompressed) {
  const auto dir = MakeTestDirectory("quixote-parquet-host-ahead");
  Session session(MakeTestRuntime({2, 1, 512 * MiB}), 256 * MiB);
  const auto path = (dir / "pages.parquet").string();
  WriteParquet(session.Sql(sql), path, {.compression = compression, .row_group_rows = rows, .page_rows = page_rows});
  auto bytes = Load(path);
  std::filesystem::remove_all(dir);
  return bytes;
}

// What a scan has read ahead is memory that the query can take back. So it needs no more than a scan page by page.
void ReadingAheadNeedsNoMoreMemory() {
  struct Case {
    std::shared_ptr<const Bytes> bytes;
    const char* sql;
    std::vector<ParquetColumn> columns = {};
  };
  const Case cases[] = {
      {Pages("SELECT CAST(range AS DOUBLE) AS d FROM range(150000)", 150'000, 150'000), "SELECT d FROM t"},
      {Pages("SELECT range * 7919 % 1000003 AS a, CAST(range AS DOUBLE) AS b, range * 533 % 1000003 AS c FROM range(100000)", 100'000, 4096),
       "SELECT a, c FROM t"},
      {Pages("SELECT struct_pack(x := range, y := CAST(range AS DOUBLE)) AS s, range AS n FROM range(60000)", 60'000, 4096), "SELECT n, s.y FROM t WHERE n % 3 = 0"},
      // The index keeps the first page away, which is short in the file and long in memory.
      {Pages("SELECT CAST(range AS DOUBLE) AS d FROM range(250001)", 250'001, 250'000, ParquetCompression::Zstd), "SELECT d FROM t WHERE d = 250000.0"},
      // The same with numbers of four bytes that take hardly any in the file, and eight in the table.
      {Pages("SELECT CAST(range AS INTEGER) AS n FROM range(250001)", 250'001, 250'000), "SELECT n FROM t WHERE n = 250000",
       {{.name = "n", .type = Type::Int64}}},
      // And with texts, which need offsets even if they are empty.
      {Pages("SELECT CASE WHEN range < 250000 THEN '' ELSE 'x' END AS s FROM range(250001)", 250'001, 250'000), "SELECT s FROM t WHERE s = 'x'"},
  };
  for (const auto& [bytes, sql, columns] : cases) {
    Session session(MakeTestRuntime({1, 1, 256 * MiB}), 64 * MiB);
    session.RegisterQuery("t", ScanParquet(session, {{.file = std::make_shared<Remote>(bytes)}}, ParquetScanOptions{.columns = columns}));
    const auto fits = [&](Way way, uint64_t limit, int64_t window = 0) {
      const Reads reads_by(way);
      if (window) detail::parquet_scan::HostReadAhead().window = window;
      try { return session.Sql(sql).Collect({.memory_limit = limit}).num_rows() > 0; }
      catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::ResourceLimit);
        return false;
      }
    };
    uint64_t least = 128 << 10;
    while (!fits(Way::Pages, least)) least += least / 16;
    CHECK(least < 32 * MiB);
    // A little more, because batches that wait for the caller count too, and their number varies.
    for (uint64_t limit = least + least / 8; limit < std::max(8 * least, 8 * MiB); limit += limit / 5)
      CHECK(fits(Way::Groups, limit) && fits(Way::Groups, limit, 300'000));  // With a short window, a small limit is plenty.
  }
}

// The leaves of a nested column are read one after the other, and each byte once.
void NestedColumnsAreReadOnce() {
  const auto file = std::make_shared<Recorded>(Pages(
      "SELECT struct_pack(x := range, y := 'text' || CAST(range * 7919 AS VARCHAR)) AS s, range * 3 AS n FROM range(60000)", 60'000, 4096));
  Session session(MakeTestRuntime({1, 1, 512 * MiB}), 256 * MiB);
  session.RegisterQuery("t", ScanParquet(session, {{.file = file}}));
  const auto ask = [&] { return Rows(session.Sql("SELECT sum(s.x), max(s.y), sum(n) FROM t").Collect()); };
  file->Take();
  const auto expected = ask();
  CHECK(expected.size() == 1 && file->Take().size() == 1);
  for (const auto way : {Way::Groups, Way::Index, Way::Pages}) {
    const Reads reads_by(way);
    detail::parquet_scan::HostReadAhead().request = 200'000;
    CHECK(ask() == expected);
    uint64_t bytes = 0;
    for (const auto& [begin, end] : file->Take()) bytes += end - begin;
    CHECK(bytes <= file->size() + file->size() / 50);
  }
}

// A nested column comes in pieces. So its first rows need a small part of the file, as those of other columns do, and one row does not need what
// comes after it.
void FewRowsOfANestedColumnNeedFewBytes() {
  const auto file = std::make_shared<Recorded>(Pages(
      "SELECT range AS i, [range * 7919 % 1000003, range * 104729 % 1000003] AS l,"
      " struct_pack(x := range * 7919 % 1000003, y := [range * 104729 % 1000003]) AS s FROM range(60000)", 60'000, 1000));
  Session session(MakeTestRuntime({1, 1, 512 * MiB}), 256 * MiB);
  session.RegisterQuery("t", ScanParquet(session, {{.file = file}}));
  const Reads reads_by(Way::Pages);
  const auto bytes_of = [&](const std::string& sql, const Strings& expected) {
    file->Take();
    CHECK(Rows(session.Sql(sql).Collect()) == expected);
    uint64_t bytes = 0;
    for (const auto& [begin, end] : file->Take()) bytes += end - begin;
    return bytes;
  };
  CHECK(bytes_of("SELECT l[2] + s.y[1] FROM (SELECT l, s FROM t LIMIT 3) q", {"0", "209458", "418916"}) < file->size() / 10);
  CHECK(bytes_of("SELECT l[1] - s.x, s.y[1] FROM (SELECT l, s FROM t WHERE i = 2) q", {"0|209458"}) < file->size() / 4);
}

// Every piece of a struct needs a page of each of its fields. A store gets few requests for them all the same, and none for a byte that it has sent
// already: also if the fields differ in length, if there is little memory, and if only one row is needed.
void StructsNeedFewRequests() {
  constexpr int kFields = 7;
  const auto file = std::make_shared<Recorded>(Pages(
      "SELECT range AS i, struct_pack(a := range * 7919 % 1000003, b := range * 104729 % 1000003, c := range * 533 % 1000003, d := CAST(range AS DOUBLE), e := range % 97 * range,"
      " t := repeat(CAST(range * 7919 AS VARCHAR), 9), l := [range, range * 3]) AS s FROM range(40000)", 40'000, 1000));
  const Reads reads_by(Way::Groups);
  auto& ahead = detail::parquet_scan::HostReadAhead();
  ahead.request = 400'000, ahead.window = 800'000, ahead.cheap = 50'000;
  const auto ask = [&](const char* sql, const Strings& expected, uint64_t limit) {
    Session session(MakeTestRuntime({2, 1, 512 * MiB}), limit);
    session.RegisterQuery("t", ScanParquet(session, {{.file = file}}));
    file->Take();
    CHECK(Rows(session.Sql(sql).Collect()) == expected);
    auto reads = file->Take();
    std::ranges::sort(reads);
    for (size_t i = 1; i < reads.size(); ++i) CHECK(reads[i].first >= reads[i - 1].second);
    return reads.size();
  };
  const auto whole = static_cast<size_t>(file->size()) / 400'000 + 1;
  const char* const all = "SELECT count(*), max(length(s.t)), max(s.l[2]) FROM (SELECT s FROM t WHERE s IS NOT NULL) q";
  CHECK(ask(all, {"40000|81|119997"}, 256 * MiB) <= whole + kFields);
  CHECK(ask(all, {"40000|81|119997"}, 2 * MiB) <= 4 * whole);
  CHECK(ask("SELECT s.a, s.l[2] FROM (SELECT s FROM t WHERE i = 30000) q", {"569289|90000"}, 256 * MiB) <= whole + 2 * kFields + 1);
}

// Without a NULL in it, a column that is only counted costs no request. It lies between two that are read.
void CountedColumnsAreNotRead() {
  const auto file = std::make_shared<Recorded>(Pages(
      "SELECT range AS a, 'text' || CAST(range * 7919 AS VARCHAR) AS s, range * 3 AS b,"
      " CASE WHEN range <> 7000 THEN 'text' || CAST(range * 7919 AS VARCHAR) END AS n FROM range(9000)", 3000, 300));
  Session session(MakeTestRuntime({1, 1, 512 * MiB}), 256 * MiB);
  session.RegisterQuery("t", ScanParquet(session, {{.file = file}}));
  const auto bytes_of = [&](const std::string& sql, const Strings& expected) {
    file->Take();
    CHECK(Rows(session.Sql(sql).Collect()) == expected);
    uint64_t bytes = 0;
    for (const auto& [begin, end] : file->Take()) bytes += end - begin;
    return bytes;
  };
  for (const auto way : {Way::Groups, Way::Index, Way::Short, Way::Pages}) {
    const Reads reads_by(way);
    detail::parquet_scan::HostReadAhead().cheap = 100;  // Not even a small column comes along for free.
    const auto sums = bytes_of("SELECT sum(a), sum(b) FROM t", {"40495500|121486500"});
    CHECK(bytes_of("SELECT sum(a), count(s), sum(b) FROM t", {"40495500|9000|121486500"}) == sums);
    // One of the three row groups has a NULL. There the scan reads the column, a third of its bytes.
    const auto all = bytes_of("SELECT sum(a), max(length(n)), sum(b) FROM t", {"40495500|12|121486500"}) - sums;
    const auto third = bytes_of("SELECT sum(a), count(n), sum(b) FROM t", {"40495500|8999|121486500"}) - sums;
    CHECK(third > all / 4 && third < all / 2);
    bytes_of("SELECT sum(b), count(s), count(n) FROM t WHERE a BETWEEN 6900 AND 7099", {"4199700|200|199"});
    bytes_of("SELECT a % 2, count(s), count(n) FROM t WHERE a % 100 < 2 GROUP BY 1 ORDER BY 1", {"0|90|89", "1|90|90"});
  }
}

// The footer knows the extremes of `k`, but not those of `d`, which has a NaN. The filter cuts the first of three row groups, and
// only there somebody needs `k`, although it is small and lies beside `d`.
void KnownColumnsAreNotRead() {
  const auto file = std::make_shared<Recorded>(Pages(
      "SELECT range AS a, CASE WHEN range % 1000 = 1 THEN 'nan'::DOUBLE ELSE range * 0.5 END AS d, range * 7919 % 10007 AS k FROM range(9000)", 3000, 300));
  Session session(MakeTestRuntime({1, 1, 512 * MiB}), 256 * MiB);
  session.RegisterQuery("t", ScanParquet(session, {{.file = file}}));
  const auto bytes_of = [&](const std::string& values, const std::string& expected) {
    file->Take();
    CHECK(Rows(session.Sql("SELECT " + values + " FROM t WHERE a >= 10").Collect()) == Strings{expected});
    uint64_t bytes = 0;
    for (const auto& [begin, end] : file->Take()) bytes += end - begin;
    return bytes;
  };
  for (const auto way : {Way::Groups, Way::Index, Way::Short, Way::Pages}) {
    const Reads reads_by(way);
    const auto without = bytes_of("min(d)", "5.000000"), read = bytes_of("min(d), max(k), sum(k)", "5.000000|10006|44988184") - without;
    const auto known = bytes_of("min(d), max(k)", "5.000000|10006") - without;
    if (known > read / 2) throw std::runtime_error(std::to_string(known) + " bytes of a known column, and " + std::to_string(read) + " of one that is read");
  }
}

// The index of the filter column leaves no row. So nobody needs to know where the pages of the other columns are.
void NoRowsNeedNoOtherIndex() {
  const auto file = std::make_shared<Recorded>(Pages("SELECT CAST(range AS DOUBLE) AS d, range AS y, range * 2 AS z FROM range(20000)", 20'000, 1));
  Session session(MakeTestRuntime({1, 1, 512 * MiB}), 256 * MiB);
  session.RegisterQuery("t", ScanParquet(session, {{.file = file}}));
  const Reads reads_by(Way::Index);
  file->Take();
  CHECK(session.Sql("SELECT z FROM t WHERE d = 0.5").Collect().num_rows() == 0);
  const auto none = file->Take();
  CHECK(Rows(session.Sql("SELECT z FROM t WHERE d = 7.0").Collect()) == Strings{"14"});
  const auto one = file->Take();
  // The two blocks of a column lie side by side. For one row, the scan also needs those of `z`, far away, and two pages.
  CHECK(none.size() == 1 && one.size() == 4);
}

// Nobody asks for more than the first rows need. A later request could fail, or never end.
void OneRowNeedsNoLaterRequest() {
  const Reads reads_by(Way::Groups);
  detail::parquet_scan::HostReadAhead().request = 100'000;
  Session session(MakeTestRuntime({1, 1, 512 * MiB}), 256 * MiB);
  const auto at = std::make_shared<AtRead>();
  session.RegisterQuery("t", ScanParquet(session, {{.file = std::make_shared<Remote>(
      Pages("SELECT range * 7919 % 1000003 AS a FROM range(100000)", 100'000, 4096), AtRead::Of(at))}}));
  at->then = [](const CancelToken&) { throw StoreError(1); };
  at->left = 1;
  CHECK(session.Sql("SELECT a FROM t LIMIT 1").Collect().num_rows() == 1 && at->left == 0);
}

// The application can keep the token and its callback after a read. Then both must agree on whether there was a cancel.
void ATokenAgreesWithItsCallback() {
  Session session(MakeTestRuntime({1, 1, 512 * MiB}), 256 * MiB);
  std::mutex mutex;
  std::optional<CancelToken> token;
  CancelCallback callback;
  std::atomic<int> told{0}, reads{0};
  std::atomic<bool> planned{false};
  // Two columns that are far apart, so that two requests run together.
  session.RegisterQuery("t", ScanParquet(session, {{.file = std::make_shared<Remote>(
      Pages("SELECT range AS a, range * 7919 % 1000003 AS b, range * 3 AS c FROM range(100000)", 50'000, 4096), [&](const CancelToken& cancel) {
        if (!planned) return;
        ++reads;
        std::lock_guard lock(mutex);
        if (token) return;
        token = cancel;
        callback = cancel.OnCancel([&] { ++told; });
      })}}));
  planned = true;
  const Reads reads_by(Way::Index);
  CHECK(session.Sql("SELECT a, c FROM t LIMIT 1").Collect().num_rows() == 1 && reads >= 2);
  CHECK(token->cancelled() == (told > 0));
}

// Closing the runtime waits until no helper is being asked for. They have no query that would keep it open.
class SlowToSubmit final : public detail::Executor {
 public:
  static inline ControlledCall* hold = nullptr;
  static inline std::atomic<bool> submitting{false}, closed_too_early{false};
  bool Submit(std::function<void()> task) override {
    submitting = true;
    if (hold) (*std::exchange(hold, nullptr))();
    const bool taken = threads_->Submit(std::move(task));
    submitting = false;
    return taken;
  }
  std::size_t capacity() const noexcept override { return threads_->capacity(); }
  std::size_t metadata_bytes() const noexcept override { return threads_->metadata_bytes(); }
  bool IsWorker() const noexcept override { return threads_->IsWorker(); }
  void Drain() override { threads_->Drain(); }
  void Close() override {
    if (submitting) closed_too_early = true;
    threads_->Close();
  }

 private:
  std::unique_ptr<detail::Executor> threads_ = detail::MakeWaitingThreads();
};
void ClosingWaitsForTheHelpers() {
  ControlledCall submit;
  SlowToSubmit::hold = &submit;
  const auto runtime = detail::RuntimeAccess::Make({1, 1, 256 * MiB}, MakeTestExecutor,
                                                   []() -> std::unique_ptr<detail::Executor> { return std::make_unique<SlowToSubmit>(); });
  Session session(runtime, 64 * MiB);
  std::thread planner([&] {
    try { (void)ScanParquet(session, Remotes([](const CancelToken&) {})); }
    catch (const EngineError&) {}  // Cancelled, if the close came first.
  });
  submit.entered.wait();
  std::thread closer([&] { runtime->Close(); });
  // Until the runtime takes no more sessions. Then it closes its threads, unless it waits.
  for (bool open = true; open;) {
    try { Session probe(runtime, MiB); }
    catch (const EngineError&) { open = false; }
  }
  for (int i = 0; i < 1000; ++i) std::this_thread::yield();
  submit.release.count_down();
  planner.join();
  closer.join();
  CHECK(!SlowToSubmit::closed_too_early);
}

// A runtime can be closed after planning has failed at any allocation.
void ClosingFollowsAFailedPlan() {
  const auto files = Remotes([](const CancelToken&) {});
  bool failed = true;
  for (int n = 0; failed; ++n) {
    const auto runtime = MakeTestRuntime({1, 1, 256 * MiB});
    Session session(runtime, 64 * MiB);
    const int before = FailedNewCount();
    FailOneNewAfter(n);
    try { (void)ScanParquet(session, files); }
    catch (const std::bad_alloc&) {}
    catch (const EngineError&) {}
    FailNewAfter(-1);
    failed = FailedNewCount() > before;
    runtime->Close();
  }
}

// A query can wait for more row groups than it has threads, also one that writes a file.
void MoreReadsThanThreads() {
  const Long all(true);
  constexpr int kFiles = 40;
  const auto runtime = MakeTestRuntime({1, 1, 4096 * MiB});
  Session session(runtime, 2048 * MiB);
  struct Requests {
    std::atomic<bool> planned{false};
    std::atomic<int> running{0}, most{0}, all{0};
    std::latch* together = nullptr;  // The first `first` ones wait for each other.
    int first = 0;
    void operator()() {
      if (!planned) return;
      const auto now = ++running;
      for (auto seen = most.load(); seen < now && !most.compare_exchange_weak(seen, now);) {}
      if (++all <= first) together->arrive_and_wait();
      --running;
    }
  } requests;
  std::vector<ParquetFile> files;
  for (int i = 0; i < kFiles; ++i)
    files.push_back({.file = std::make_shared<Remote>(FilesOfOneGroup()[i % 2], [&](const CancelToken&) { requests(); })});
  session.RegisterQuery("t", ScanParquet(session, files));
  requests.planned = true;
  const auto most = [&](const char* sql, const ExecutionOptions& options = {}) {
    requests.most = requests.all = 0;
    (void)session.Sql(sql).Collect(options);
    return requests.most.load();
  };
  const auto together = [&](int count) {
    std::latch latch(count);
    requests.together = &latch;
    requests.first = count;
    const auto seen = most("SELECT sum(id), count(*) FROM t");
    requests.first = 0;
    return seen;
  };
  CHECK(together(32) == 32);
  {
    // With 15 other queries that wait too, each may keep 16 threads waiting.
    const auto at = std::make_shared<AtRead>();
    const auto hangs = ScanParquet(session, {{.file = std::make_shared<Remote>(Files()[0], AtRead::Of(at))}});
    at->then = UntilCancelled;
    std::vector<ResultStream> others;
    for (int i = 0; i < 15; ++i) {
      at->left = 0;
      others.push_back(hangs.Stream({.memory_limit = 64 * MiB, .max_contexts = 1}));
      while (!at->Reached()) std::this_thread::yield();
    }
    CHECK(together(16) == 16);
  }
  // What the caller says counts, and so does the memory limit: 32 MiB for each.
  CHECK(most("SELECT sum(id) FROM t", {.max_contexts = 1}) == 1);
  CHECK(most("SELECT sum(id) FROM t", {.memory_limit = 100 * MiB}) <= 3);
  // A LIMIT needs few rows, wherever it is.
  for (const auto* sql : {"SELECT id FROM t LIMIT 3", "SELECT sum(id) FROM (SELECT id FROM t LIMIT 3)",
                          "SELECT id FROM t WHERE k < 5 LIMIT 3", "(SELECT id FROM t LIMIT 2) UNION ALL SELECT -1"})
    CHECK(most(sql) == 1);

  const auto dir = MakeTestDirectory("quixote-parquet-host-written");
  const auto written = (dir / "copy.parquet").string();
  WriteParquet(session.Sql("SELECT id, w FROM t"), written);
  CHECK(Rows(ScanParquet(session, written).Collect()) == Rows(session.Sql("SELECT id, w FROM t").Collect()));
  std::filesystem::remove_all(dir);

  // Only row groups of such files count, and only those that the statistics leave.
  const auto reads = [&](const Query& query) { return detail::HostReads(detail::QueryAccess::Data(query), 32); };
  session.RegisterQuery("two", ScanParquet(session, {{.file = files[0].file}, {.file = files[1].file}, InMemory(FilesOfOneGroup()[0])}));
  session.RegisterQuery("hidden", ScanParquet(session, std::vector<ParquetFile>{{.file = files[0].file, .hidden = {{0, 3000}}}}));
  session.RegisterQuery("memory", ScanParquet(session, std::vector<ParquetFile>(50, InMemory(FilesOfOneGroup()[0]))));
  for (const auto& [sql, count] : std::initializer_list<std::pair<const char*, size_t>>{
           {"SELECT id FROM t", 32}, {"SELECT id FROM t ORDER BY k LIMIT 3", 32}, {"SELECT id FROM t WHERE id < 0", 0},
           {"SELECT id FROM two", 2}, {"SELECT id FROM two WHERE id < 3000", 1}, {"SELECT sum(id) FROM two WHERE id >= 3000 AND k > 5", 1},
           {"SELECT id FROM memory", 0}, {"SELECT id FROM hidden", 0}, {"SELECT id FROM two ORDER BY [id], id LIMIT 0", 0}, {"SELECT count(*) FROM memory JOIN two ON memory.id = two.id", 2},
           {"SELECT id FROM two UNION ALL SELECT id FROM t WHERE id < 3000", 22},
           {"SELECT id FROM two WHERE id < 3000 UNION ALL SELECT id FROM two", 3}, {"SELECT id FROM two UNION ALL SELECT id FROM two WHERE id < 0", 2},
           {"WITH RECURSIVE r AS (SELECT 0::BIGINT AS n UNION ALL SELECT id FROM two JOIN r ON id = n + 1500) SELECT n FROM r", 2},
           {"WITH RECURSIVE r AS (SELECT id AS n FROM two UNION ALL (SELECT id FROM two JOIN r ON id = n + 1500 LIMIT 1)) SELECT n FROM r", 0}, {"SELECT id FROM two UNION ALL (SELECT id FROM memory LIMIT 1)", 0}})
    if (reads(session.Sql(sql)) != count) throw std::runtime_error(std::string(sql) + ": " + std::to_string(reads(session.Sql(sql))));
}

// Files of one row group each. The test says from which file on requests stop, and lets them go on.
struct Stops {
  std::mutex mutex;
  std::condition_variable changed;
  int asked = 0, passes = INT_MAX;
  std::multiset<int> waiting;
  bool planned = false;
  void Ask(int file) {
    std::unique_lock lock(mutex);
    if (!planned) return;
    ++asked;
    const auto here = waiting.insert(file);
    changed.wait(lock, [&] { return file < passes; });
    waiting.erase(here);
  }
  void LetPass(int files) {
    std::lock_guard lock(mutex);
    passes = files;
    changed.notify_all();
  }
  // How many are stopped once nothing else goes on. One that may pass now can still be on its way.
  int AtRest() {
    int now = 0;
    Watched::Rest([&] {
      std::lock_guard lock(mutex);
      return now = static_cast<int>(std::distance(waiting.lower_bound(passes), waiting.end()));
    });
    return now;
  }
  std::vector<ParquetFile> Files(int count) {
    std::vector<ParquetFile> files;
    for (int i = 0; i < count; ++i)
      files.push_back({.file = std::make_shared<Remote>(FilesOfOneGroup()[i % 2], [this, i](const CancelToken&) { Ask(i); })});
    return files;
  }
  Query Scan(const Session& session, int count) {
    auto scan = ScanParquet(session, Files(count));
    planned = true;
    return scan;
  }
};

// Before a failed check destroys a query that still waits.
struct LetsGo {
  Stops& stops;
  ~LetsGo() { stops.LetPass(INT_MAX); }
};

// On a busy machine a request can stand in line for a core for long, although it needs nothing but memory.
void OneLongRequestDoesNotCount() {
  constexpr int64_t kShort = 5'000, kLong = 50'000'000;
  detail::parquet_scan::RequestTimes times;
  CHECK(!times.AreLong());
  // The footer of the first file already tells how fast the others are.
  times.Note(kLong);
  CHECK(times.AreLong());
  const auto until = [&](int64_t waited, bool are) {
    int notes = 0;
    while (times.AreLong() != are) times.Note(waited), ++notes;
    return notes;
  };
  CHECK(until(kShort, false) <= 50);
  for (int i = 0; i < 50; ++i) times.Note(kShort);
  CHECK(until(kLong, true) > 1);
}

// Two threads. With requests that take long, more contexts than that are worth it, and with others not.
void RequestsDecideHowManyWait() {
  constexpr int kFiles = 80;
  // The second one holds small batches back to combine them, and the window needs them in their order. The last three
  // take the rows of a scan in any order.
  const std::pair<std::string, bool> queries[] = {
      {"SELECT sum(id) AS s, count(*) AS n FROM t", true},
      {"SELECT sum(id) AS s, max(n) AS n FROM (SELECT id, row_number() OVER () AS n FROM t WHERE k < 5)", true},
      {"SELECT id AS s, k AS n FROM t ORDER BY k, id LIMIT 5", false},
      {"SELECT sum(id) AS s, max(n) AS n FROM (SELECT id, row_number() OVER (ORDER BY w, id) AS n FROM t)", true},
      {"SELECT sum(id) AS s, max(v.n) AS n FROM t JOIN (VALUES (0, 1), (1, 2), (2, 3)) AS v(k, n) USING (k)", false}};
  for (const auto& [sql, each_once] : queries) {
    Session reference(MakeTestRuntime({2, 1, 256 * MiB}), 64 * MiB);
    std::vector<ParquetFile> in_memory;
    for (int i = 0; i < kFiles; ++i) in_memory.push_back(InMemory(FilesOfOneGroup()[i % 2]));
    reference.RegisterQuery("t", ScanParquet(reference, in_memory));
    const auto expected = Rows(reference.Sql(sql).Collect());
    for (const bool first : {false, true}) {
      for (const bool then : {false, true}) {
        Long are(first);
        Stops stops;
        // Enough for 32 contexts to read each file with one request.
        const auto runtime = Watched::Make({2, 1, 8192 * MiB});
        Session session(runtime, 4096 * MiB);
        session.RegisterQuery("t", stops.Scan(session, kFiles));
        stops.passes = 5;
        auto running = detail::QueryAccess::StartCollect(session.Sql(sql));
        const LetsGo at_the_end{stops};
        const int before = stops.AtRest();
        CHECK(before == (first ? 32 : 2));
        // From now on it is the other way round. Those that are more than two finish what they have begun.
        are.Set(then);
        stops.LetPass(40);
        const int after = stops.AtRest();
        if (after != (then ? 32 : 2)) throw std::runtime_error(sql + ": " + std::to_string(before) + ", then " + std::to_string(after));
        stops.LetPass(INT_MAX);
        CHECK(Rows(running.Finish()) == expected);
        // The others can skip files, or ask a second time for the columns behind a filter.
        CHECK(!each_once || stops.asked == kFiles);
      }
    }
  }
}

// A caller of a stream may want only the first rows. So more contexts than threads read only as it takes more of them.
void AStreamBeginsWithFewRequests() {
  const Long all(true);
  Stops stops;
  const auto runtime = Watched::Make({2, 1, 4096 * MiB});
  Session session(runtime, 2048 * MiB);
  const auto scan = stops.Scan(session, 40).Select({Col("id")});
  stops.passes = 8;
  auto stream = scan.Stream();
  const LetsGo at_the_end{stops};
  CHECK(stops.AtRest() == 2);
  uint64_t rows = stream.Next()->num_rows();
  for (const int reads : {2, 4, 8, 16, 32, 32}) {
    CHECK(stops.AtRest() == reads);
    rows += stream.Next()->num_rows();
  }
  stops.LetPass(INT_MAX);
  while (const auto batch = stream.Next()) rows += batch->num_rows();
  CHECK(rows == 40 * 3000);
}

// A filter leaves so few rows of each page that a context holds them back, to combine them with the next ones. When it
// rests, no next ones come. The caller has to get all rows of the files that are read, although two requests still wait.
// Without files of the application, a query of one thread or over a small table has one context. Such a stream reads
// nothing that its caller may not want, however small the files are and however many contexts could wait for them.
void AStreamOfOneContextReadsNothingAhead() {
  const Long all(true);
  // With less memory for each context, a scan has no window to read ahead in.
  for (const auto limit : {2048 * MiB, 512 * MiB}) {
    Stops stops;
    const auto runtime = Watched::Make({1, 1, 2 * limit});
    Session session(runtime, limit);
    const auto scan = stops.Scan(session, 40).Select({Col("id")});
    const auto asked = [&](const ExecutionOptions& options) {
      stops.asked = 0;
      auto stream = scan.Stream(options);
      CHECK(stops.AtRest() == 0);
      return std::exchange(stops.asked, 0);
    };
    const auto one = asked({.max_contexts = 1});
    CHECK(one <= 2 && asked({}) == one);
    {
      // Also if only the first file has rows for the caller, who has them now. Then it asks for more, and there are none.
      std::vector<ParquetFile> others;
      for (int i = 0; i < 40; ++i)
        others.push_back({.file = std::make_shared<Remote>(i ? FilesForOddNumbers().second : FilesForOddNumbers().first,
                                                           [&, i](const CancelToken&) { stops.Ask(i); })});
      stops.planned = false;
      session.RegisterQuery("t", ScanParquet(session, others));
      stops.planned = true;
      stops.asked = 0;
      const auto query = session.Sql("SELECT id FROM t WHERE id % 2 = 1");
      auto stream = query.Stream();
      CHECK(stops.AtRest() == 0 && stops.asked <= 2);
      CHECK(stream.Next()->num_rows() == 512);
      CHECK(stops.AtRest() == 0 && stops.asked <= 5);
      CHECK(!stream.Next() && stops.asked >= 40);
      // A caller who has asked and got no answer yet wants no more than others once there is one.
      stops.asked = 0;
      stops.passes = 0;
      auto polled = query.Stream();
      const LetsGo at_the_end{stops};
      CHECK(stops.AtRest() == 1 && !polled.WaitFor(std::chrono::milliseconds(0)));
      stops.LetPass(1);
      CHECK(stops.AtRest() <= 1 && polled.WaitFor(std::chrono::milliseconds(0)));
      stops.LetPass(INT_MAX);
      CHECK(stops.AtRest() == 0);
      if (stops.asked > 4) throw std::runtime_error(std::to_string(stops.asked) + " requests although there is an answer");
      CHECK(polled.Next()->num_rows() == 512 && !polled.Next());
    }
    // More of them read as soon as the caller has taken some batches and waits for the next.
    stops.passes = 8;
    auto stream = scan.Stream();
    const LetsGo at_the_end{stops};
    uint64_t rows = 0;
    for (int i = 0; i < 8; ++i) rows += stream.Next()->num_rows();
    CHECK(stops.AtRest() > 4);
    stops.LetPass(INT_MAX);
    while (const auto batch = stream.Next()) rows += batch->num_rows();
    CHECK(rows == 40 * 3000);
  }
}

// The first two files answer after the others, the second one before the first. Until then, those behind them get as far as
// they may, and their rows wait. All go on in the end, also if the first file has no rows that the query wants. Then the
// turn passes to the next file without a batch, and whoever has that one may be the only one that can go on.
void TheFirstFileAnswersLast() {
  const Long all(true);
  const auto& [small, even] = FilesForOddNumbers();
  for (const size_t threads : {1, 2, 3}) for (const auto limit : {512 * MiB, 2048 * MiB}) for (const bool has_rows : {true, false}) {
    const auto runtime = Watched::Make({threads, 1, 2 * limit});
    Session session(runtime, limit);
    std::latch go[2]{std::latch(1), std::latch(1)};
    std::atomic<bool> planned{false};
    std::atomic<int> waiting{0};
    std::vector<ParquetFile> files;
    for (int i = 0; i < 20; ++i)
      files.push_back({.file = std::make_shared<Remote>(i || has_rows ? small : even, [&, i](const CancelToken&) {
        if (i > 1 || !planned || go[i].try_wait()) return;
        ++waiting;
        go[i].wait();
        --waiting;
      })});
    session.RegisterQuery("t", ScanParquet(session, files));
    planned = true;
    auto stream = session.Sql("SELECT id FROM t WHERE id % 2 = 1").Stream();
    Watched::Rest([&] { return waiting.load(); });
    CHECK(waiting == (threads > 1 ? 2 : 1));
    // The second file is done with before the first one goes on, however long its thread takes to wake up.
    go[1].count_down();
    Watched::Rest([] { return 1; });
    go[0].count_down();
    Watched::Rest([] { return 0; });
    int64_t rows = 0;
    while (const auto batch = stream.Next()) rows += batch->num_rows();
    CHECK(rows == (has_rows ? 20 : 19) * 512);
  }
}

void RowsOfAContextThatRestsGoOn() {
  Long are(true);
  Stops stops;
  const auto runtime = Watched::Make({2, 1, 4096 * MiB});
  Session session(runtime, 2048 * MiB);
  session.RegisterQuery("t", stops.Scan(session, 80));
  stops.passes = 20;
  // A stage behind the scan, which hands on its rows in their order.
  auto stream = session.Sql("SELECT id, name FROM t JOIN (VALUES (0, 'a'), (1, 'b'), (2, 'c'), (3, 'd'), (4, 'e')) AS v(k, name)"
                            " USING (k) WHERE t.k < 5").Stream();
  const LetsGo at_the_end{stops};
  uint64_t rows = 0;
  while (stops.AtRest() < 32) rows += stream.Next()->num_rows();
  are.Set(false);
  stops.LetPass(60);
  CHECK(stops.AtRest() <= 2);  // The others wait for the caller.
  // Would wait forever for rows that somebody keeps.
  while (rows < 60 * 15) rows += stream.Next()->num_rows();
  CHECK(rows == 60 * 15);
  stops.LetPass(INT_MAX);
  while (const auto batch = stream.Next()) rows += batch->num_rows();
  CHECK(rows == 80 * 15);
}

// The first row of these needs the whole input, or that of one side. So the caller cannot stop it early.
void AStreamThatNeedsAllRowsBeginsWithMany() {
  const Long all(true);
  for (const auto& [sql, reads] : {std::pair{"SELECT id FROM t ORDER BY w, id", 32}, {"SELECT k, count(*) FROM t GROUP BY k", 32},
                                   {"SELECT r.range FROM range(1000000) AS r JOIN t ON r.range = t.id", 32},
                                   {"SELECT n FROM (VALUES (0, 1), (1, 2)) AS v(k, n) WHERE NOT EXISTS (SELECT 1 FROM t WHERE t.k = v.k)", 32},
                                   {"SELECT id, count(*) OVER () AS n FROM t", 32}, {"SELECT id, row_number() OVER () AS n FROM t", 2},
                                   {"SELECT t.id FROM t LEFT JOIN (VALUES (0, 1), (1, 2)) AS v(k, n) USING (k)", 2},
                                   {"SELECT id FROM t WHERE k < 5 UNION ALL SELECT -1", 2}}) {
    Stops stops;
    const auto runtime = Watched::Make({2, 1, 4096 * MiB});
    Session session(runtime, 2048 * MiB);
    session.RegisterQuery("t", stops.Scan(session, 40));
    stops.passes = 0;
    auto stream = session.Sql(sql).Stream();
    const LetsGo at_the_end{stops};
    const int seen = stops.AtRest();
    if (seen != reads) throw std::runtime_error(std::string(sql) + ": " + std::to_string(seen));
  }
}

// No request is left that could wake a context that rests, when the last files are in memory.
void ThoseThatRestFinishWithoutARequest() {
  const Long none(false);
  Stops stops;
  const auto runtime = Watched::Make({2, 1, 4096 * MiB});
  Session session(runtime, 2048 * MiB);
  auto files = stops.Files(8);
  for (int i = 0; i < 20; ++i) files.push_back(InMemory(FilesOfOneGroup()[0]));
  session.RegisterQuery("t", ScanParquet(session, std::move(files)));
  stops.planned = true;
  stops.passes = 0;
  auto running = detail::QueryAccess::StartCollect(session.Sql("SELECT CAST(sum(id) AS BIGINT) AS n FROM t"));
  const LetsGo at_the_end{stops};
  CHECK(stops.AtRest() == 2);
  stops.LetPass(INT_MAX);
  CHECK(Rows(running.Finish()) == Rows(session.Sql("SELECT 161958000::BIGINT AS n").Collect()));
}

// The scan ends only when all contexts have seen that no file is left. Two of them read, and the others sleep until then. In each
// order of the steps, whoever takes the last file has to wake them.
void ThoseThatNeverReadSeeTheEnd() {
  for (uint64_t seed = 0; seed < 5; ++seed) {
    const auto [runtime, order] = ChosenOrder::Make({2, 1, 256 * MiB}, ChosenOrder::Calls::AreSteps);
    order->Seed(seed);
    Session session(runtime, 128 * MiB);
    std::vector<ParquetFile> files;
    for (int i = 0; i < 30; ++i) files.push_back({.file = std::make_shared<Remote>(FilesOfOneGroup()[0])});
    session.RegisterQuery("t", ScanParquet(session, std::move(files)));
    auto stream = session.Sql("SELECT count(s) AS n FROM t").Stream();
    CHECK(order->waiting() > 2);
    CHECK(order->TakeAll(stream) == 1);
  }
}

void SizesAreChecked() {
  Session session(MakeTestRuntime());
  Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(session, {{.file = std::make_shared<Huge>()}}); });
  Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(session, {{.file = std::make_shared<Remote>(std::make_shared<Bytes>())}}); });
  bool failed = false;
  try { (void)ScanParquet(session, {{.file = std::make_shared<Gone>()}}); }
  catch (const StoreError&) { failed = true; }
  CHECK(failed);
}

void ASmallLimitIsAnErrorOrEnough() {
  for (const size_t threads : {1, 2}) {
    const auto runtime = MakeTestRuntime({threads, 1, 256 * MiB});
    Session session(runtime, 64 * MiB);
    session.RegisterQuery("t", ScanParquet(session, Remotes([](const CancelToken&) {})));
    for (const auto* sql : kQueries) {
      const auto expected = Rows(session.Sql(sql).Collect());
      bool enough = false;
      for (uint64_t limit = 16 << 10; limit <= 64 * MiB; limit += limit / 4) {
        std::optional<Table> table;
        try { table = session.Sql(sql).Collect({.memory_limit = limit}); }
        catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
        CHECK(!table || Rows(*table) == expected);
        enough = table.has_value();
      }
      CHECK(enough);
    }
    CheckIdle(*runtime);
  }
}
}  // namespace

// Runs all tests, or those that are named.
int main(int count, char** names) {
  const std::pair<const char*, void (*)()> tests[]{
      {"failures", [] { EachReadCanFail(Way::Groups); }},
      {"failures with an index", [] { EachReadCanFail(Way::Index); }},
      {"failures of short requests", [] { EachReadCanFail(Way::Short); }},
      {"failures of pages", [] { EachReadCanFail(Way::Pages); }},
      {"short reads", AShortReadIsAnError},
      {"interrupted reads", [] { EachReadCanBeInterrupted(Way::Groups); }},
      {"interrupted reads with an index", [] { EachReadCanBeInterrupted(Way::Index); }},
      {"interrupted short requests", [] { EachReadCanBeInterrupted(Way::Short); }},
      {"interrupted reads of pages", [] { EachReadCanBeInterrupted(Way::Pages); }},
      {"a read that hangs", AReadThatHangsStopsNoOtherQuery},
      {"limits", ALimitEndsTheReads},
      {"a long read", AReadOutlastsItsStage},
      {"rows that end a read", [] { RowsEndTheReadThatWaits(Way::Groups); }},
      {"rows that end the read of a page", [] { RowsEndTheReadThatWaits(Way::Pages); }},
      {"rest during a read", NobodyWorksWhileAReadWaits},
      {"profile", AProfileCountsTheReads},
      {"rows before a read", [] { RowsDoNotWaitForTheNextRead(Way::Groups); }},
      {"rows before the read of a page", [] { RowsDoNotWaitForTheNextRead(Way::Pages); }},
      {"two executions", OnePlanRunsTwiceAtOnce},
      {"planning", PlanningCanFailOrBeInterrupted},
      {"sizes", SizesAreChecked},
      {"requests", RangesShareRequests},
      {"row groups", OneRequestForARowGroup},
      {"footers", FootersComeTogether},
      {"more reads than threads", MoreReadsThanThreads},
      {"one long request", OneLongRequestDoesNotCount},
      {"requests decide", RequestsDecideHowManyWait},
      {"few requests for a stream", AStreamBeginsWithFewRequests},
      {"a stream of one context", AStreamOfOneContextReadsNothingAhead},
      {"the first file answers last", TheFirstFileAnswersLast},
      {"rows of a context that rests", RowsOfAContextThatRestsGoOn},
      {"many requests for a stream", AStreamThatNeedsAllRowsBeginsWithMany},
      {"rest and finish", ThoseThatRestFinishWithoutARequest},
      {"never read and finish", ThoseThatNeverReadSeeTheEnd},
      {"memory ahead", ReadingAheadNeedsNoMoreMemory},
      {"nested", NestedColumnsAreReadOnce},
      {"few rows of nested columns", FewRowsOfANestedColumnNeedFewBytes},
      {"requests for structs", StructsNeedFewRequests},
      {"counted", CountedColumnsAreNotRead},
      {"known", KnownColumnsAreNotRead},
      {"no rows", NoRowsNeedNoOtherIndex},
      {"one row", OneRowNeedsNoLaterRequest},
      {"token", ATokenAgreesWithItsCallback},
      {"closing", ClosingWaitsForTheHelpers},
      {"closing after a failure", ClosingFollowsAFailedPlan},
      {"small limits", ASmallLimitIsAnErrorOrEnough},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    if (count > 1 && std::find(names + 1, names + count, std::string_view(name)) == names + count) continue;
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
