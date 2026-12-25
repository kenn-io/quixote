// SPDX-License-Identifier: MIT
// Parquet files that the application reads. A read can fail or take for ever, wherever a scan makes one.
// A test that fails here can also hang, until its time limit.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <climits>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "check.h"
#include "controlled_source.h"
#include "iterate.h"
#include "parquet/file.h"
#include "parquet_files.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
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
    "SELECT id, k, s, w FROM t ORDER BY k, id LIMIT 7",
    "SELECT a.id, b.w FROM t a JOIN t b ON a.id = b.id WHERE a.k < 10 ORDER BY a.id",
    "WITH RECURSIVE r AS (SELECT 0::BIGINT AS n UNION ALL SELECT t.id FROM t JOIN r ON t.id = r.n + 1500) SELECT n FROM r ORDER BY n",
};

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

// A scan reads ahead of a file, all that it needs of a row group if there is memory. Without that, it reads page by page.
class PageByPage {
 public:
  explicit PageByPage(bool set = true) { if (set) detail::parquet_scan::MostReadAhead() = 0; }
  ~PageByPage() { detail::parquet_scan::MostReadAhead() = before_; }
  PageByPage(const PageByPage&) = delete;
  PageByPage& operator=(const PageByPage&) = delete;

 private:
  const int64_t before_ = detail::parquet_scan::MostReadAhead();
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
void EachReadCanFail(bool pages) {
  const PageByPage limit(pages);
  for (const size_t threads : {1, 4}) {
    const auto runtime = MakeTestRuntime({threads, 1, 256 * MiB});
    Session session(runtime, 64 * MiB);
    const auto at = std::make_shared<AtRead>();
    session.RegisterQuery("t", ScanParquet(session, Remotes(AtRead::Of(at))));
    for (const auto* sql : kQueries) {
      const int reads = CountReads(session, *at, sql);
      CHECK(reads >= (pages ? 4 : 2));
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
void EachReadCanBeInterrupted(bool pages) {
  const PageByPage limit(pages);
  enum class End { Cancel, Close, Drop };
  for (const size_t threads : {1, 4}) {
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
              if (!asked.exchange(true)) second_asked.count_down();
              second(cancel);
            })}};
  }
};

// The first file has all rows that are needed. The reads of the second one hang until somebody says so.
void ALimitEndsTheReads() {
  auto& rows_per_context = detail::RoundRowsPerContext();
  const auto before = rows_per_context.exchange(1);
  const std::pair<const char*, Strings> queries[] = {
      {"SELECT id FROM t LIMIT 3", {"0", "1", "2"}},
      {"SELECT id FROM t WHERE k >= 0 LIMIT 3", {"0", "1", "2"}},
      {"SELECT sum(id) FROM (SELECT id FROM t LIMIT 3)", {"3"}},
      {"(SELECT id FROM t LIMIT 2) UNION ALL SELECT -1", {"0", "1", "-1"}},
      {"SELECT id FROM (SELECT id FROM t UNION ALL SELECT id FROM t) LIMIT 3", {"0", "1", "2"}},
      {"WITH RECURSIVE r AS (SELECT 0::BIGINT AS n UNION ALL SELECT n + 1 + id FROM r, (SELECT id FROM t LIMIT 1) AS one WHERE n < 3)"
       " SELECT n FROM r", {"0", "1", "2", "3"}},
      {"WITH RECURSIVE r AS (SELECT 0::BIGINT AS n UNION ALL (SELECT t.id + 1 AS n FROM t JOIN r ON t.k = r.n LIMIT 1)) SELECT n FROM r LIMIT 2",
       {"0", "1"}},
  };
  for (const size_t threads : {1, 4}) {
    const auto runtime = MakeTestRuntime({threads, 1, 256 * MiB});
    for (const auto& [sql, rows] : queries) {
      Session session(runtime, 64 * MiB);
      Together files;
      session.RegisterQuery("t", ScanParquet(session, files.Files([](const CancelToken& cancel) {
        UntilCancelled(cancel);
        throw StoreError(1);
      })));
      files.planned = true;
      CHECK(Rows(session.Sql(sql).Collect({.max_contexts = 2})) == rows);
      CHECK(files.asked);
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
void RowsDoNotWaitForTheNextRead() {
  const PageByPage limit;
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
      while (rows.size() < expected.size() / 5 * 4) take(*stream.Next());
      go.count_down();
      while (const auto batch = stream.Next()) take(*batch);
      CHECK(rows == expected);
    }
  }
  std::filesystem::remove_all(dir);
}

// The rows before the last page are all that the query needs, but only a later part of it knows that. Several parts can
// hold back small batches to combine them. If one did it here, the last read would never end.
void RowsEndTheReadThatWaits() {
  const PageByPage limit;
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
  std::optional<ResultStream> first = scan->Stream(), second;
  executions[0].reads.wait();
  second = scan->Stream();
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
  std::optional<Query> ResolveTable(const BindContext& context, std::string_view, std::string_view) override {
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
    for (const auto& request : detail::parquet_scan::PlanRequests(std::move(wanted), 10, 100)) requests.push_back({request.begin, request.end});
    return requests;
  };
  CHECK(plan({}).empty() && plan({{5, 5}}).empty());
  CHECK((plan({{50, 60}, {0, 40}}) == Ranges{{0, 60}}));                       // In any order, with a gap of 10.
  CHECK((plan({{0, 40}, {51, 60}}) == Ranges{{0, 40}, {51, 60}}));             // 11 is too much.
  CHECK((plan({{0, 40}, {20, 30}, {30, 50}, {0, 5}}) == Ranges{{0, 50}}));     // Nothing twice.
  CHECK((plan({{0, 60}, {60, 101}}) == Ranges{{0, 60}, {60, 101}}));           // Not longer than 100,
  CHECK((plan({{7, 230}, {225, 240}}) == Ranges{{7, 107}, {107, 207}, {207, 240}}));  // unless a range is.
}

// A row group takes one request, and a small one takes no second one for the columns that wait for a filter.
void OneRequestForARowGroup() {
  const auto file = std::make_shared<Recorded>(FilesOfOneGroup()[0]);
  Session session(MakeTestRuntime({1, 1, 512 * MiB}), 256 * MiB);
  session.RegisterQuery("t", ScanParquet(session, {{.file = file}}));
  const auto size = file->size();
  CHECK((file->Take() == Ranges{{0, size}}));  // Shorter than 64 KiB, so all of it is the end.
  CHECK(session.Sql("SELECT * FROM t").Collect().num_rows() == 3000 && file->Take().size() == 1);
  CHECK(session.Sql("SELECT * FROM t WHERE k + 0 < 500").Collect().num_rows() == 1500 && file->Take().size() == 1);
  // The page index can rule out pages here, and is another request.
  CHECK(session.Sql("SELECT * FROM t WHERE id >= 2990").Collect().num_rows() == 10 && file->Take().size() <= 3);
  const PageByPage limit;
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
  for (const size_t threads : {1, 4}) {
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
      {"failures", [] { EachReadCanFail(false); }},
      {"failures of pages", [] { EachReadCanFail(true); }},
      {"short reads", AShortReadIsAnError},
      {"interrupted reads", [] { EachReadCanBeInterrupted(false); }},
      {"interrupted reads of pages", [] { EachReadCanBeInterrupted(true); }},
      {"a read that hangs", AReadThatHangsStopsNoOtherQuery},
      {"limits", ALimitEndsTheReads},
      {"a long read", AReadOutlastsItsStage},
      {"rows that end a read", RowsEndTheReadThatWaits},
      {"profile", AProfileCountsTheReads},
      {"rows before a read", RowsDoNotWaitForTheNextRead},
      {"two executions", OnePlanRunsTwiceAtOnce},
      {"planning", PlanningCanFailOrBeInterrupted},
      {"sizes", SizesAreChecked},
      {"requests", RangesShareRequests},
      {"row groups", OneRequestForARowGroup},
      {"footers", FootersComeTogether},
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
