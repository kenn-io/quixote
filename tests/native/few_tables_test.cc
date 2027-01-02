// SPDX-License-Identifier: MIT
// With little memory not all contexts of a grouping begin a table of their own. The others wait until it shows that there is room for more
// tables, or until no input is left. None of them may be forgotten.
#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

#include "batches_source.h"
#include "check.h"
#include "chosen_order.h"
#include "array_fixture.h"
#include "grouping.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"
#ifdef QUIXOTE_TEST_PARQUET
#include "parquet/file.h"
#include "quixote/parquet.h"
#endif

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kRows = 24'000, kBatchRows = 400;

// A step takes one batch.
struct Small {
  ~Small() { ReadAheadSettings().step_rows = step_rows; }
  const uint64_t step_rows = ReadAheadSettings().step_rows.exchange(kBatchRows);
};

// The keys of `many` come in no order. If they came in turn, a step would tell less about them than one with the usual number of rows does.
const Table& Rows() {
  static const Table rows = [] {
    Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
    return InBatchesOf(kBatchRows, maker.Sql("SELECT i, many, i % 5 AS few, i * 7919 % 24001 AS once, i / 4.0 AS f, 'name ' || many AS name FROM (SELECT range AS i, (range * range + 7 * range) * 7919 % 1000003 % 2003 AS many FROM range(" + std::to_string(kRows) + ")) AS q").Collect());
  }();
  return rows;
}

const std::string kMany = "SELECT count(*) AS n, sum(s)::BIGINT AS s FROM (SELECT many, sum(f) AS s FROM rows GROUP BY many) AS q";
const std::string kNames = "SELECT count(*) AS n, sum(c)::BIGINT AS s FROM (SELECT name, count(*) AS c FROM rows GROUP BY name) AS q";
const std::string kFew = "SELECT count(*) AS n, sum(s)::BIGINT AS s FROM (SELECT few, sum(f) AS s FROM rows GROUP BY few) AS q";

std::string First(const Table& table) { return ShowRow(table.batches().front(), 0); }

// A table, or a source that gives one batch after the other. A file with many row groups, of which each context has to hear the end. One
// with three, so that most contexts have nothing to read. And the first file again, which the application reads.
enum class From { Table, Source, File, ThreeGroups, Application };
#ifdef QUIXOTE_TEST_PARQUET
constexpr std::array kAll{From::Table, From::Source, From::File, From::ThreeGroups, From::Application};
struct InMemory : RandomAccessFile {
  explicit InMemory(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    bytes.assign(std::istreambuf_iterator<char>(in), {});
  }
  uint64_t size() const override { return bytes.size(); }
  size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken&) override {
    std::memcpy(to.data(), bytes.data() + offset, to.size());
    return to.size();
  }
  std::string bytes;
};
#else
constexpr std::array kAll{From::Table, From::Source};
#endif
std::string file, three_groups;
void Register(Session& session, From from) {
  if (from == From::Source) return session.RegisterQuery("rows", session.FromSource(std::make_shared<BatchesSource>(Rows())));
  if (from == From::Table) return session.RegisterTable("rows", Rows());
#ifdef QUIXOTE_TEST_PARQUET
  if (from == From::Application) return session.RegisterQuery("rows", ScanParquet(session, std::vector<ParquetFile>{{.file = std::make_shared<InMemory>(file)}}));
  RegisterParquet(session, "rows", from == From::File ? file : three_groups);
#endif
}

struct Outcome { bool fits; size_t tables; };
Outcome Run(const std::string& sql, size_t contexts, uint64_t limit, uint64_t seed, From from = From::Table, const std::string& directory = {}) {
  const auto [runtime, order] = ChosenOrder::Make(directory.empty() ? RuntimeOptions{contexts, 1, uint64_t{1} << 30} : RuntimeOptions{contexts, 1, uint64_t{1} << 30, directory}, ChosenOrder::Calls::AreSteps);
  order->Seed(seed);
  if (seed % 2) order->LetSomeWait(10);
  Session session(runtime, limit);
  Register(session, from);
  PrepareMergeHooks().tables = 0;
  auto query = QueryAccess::StartCollect(session.Sql(sql), {});
  order->RunAll();
  bool fits = true;
  try {
    const auto first = First(query.Finish());
    if (first != (sql == kFew ? "5 | 71997000" : sql == kMany ? "2003 | 71997000" : "2003 | 24000")) throw std::runtime_error(first + ": " + sql);
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::ResourceLimit);
    fits = false;
  }
  order->RunAll();
  return {fits, PrepareMergeHooks().tables};
}

// What is enough for one context is enough for more of them. They need some more for themselves, but no table.
void MoreContextsNeedLittleMore() {
  const Small small;
  for (const auto& sql : {kMany, kNames})
    for (const auto from : kAll) {
      uint64_t least = 64 << 10;
      while (!Run(sql, 1, least, 0, from).fits) least += least / 8;
      for (const size_t contexts : {2, 4, 16})
        for (uint64_t limit = least + least / 2 + contexts * (4 << 10); limit < 12 * least; limit += limit / 3)
          for (uint64_t seed = 0; seed < 4; ++seed)
            if (!Run(sql, contexts, limit, seed, from).fits)
              throw std::runtime_error(std::to_string(contexts) + " contexts need more than " + std::to_string(limit >> 10) + " KiB, and one needs " + std::to_string(least >> 10) + ": " + sql);
    }
}

// If there are few groups, all contexts group after the first step. If there are many, as many as have room. Not from a file: how many
// contexts read a small one depends on the system. On a Mac it can be one, whatever the limit.
void AllOfThemGroupIfTheTablesAreSmall() {
  const Small small;
  for (const auto from : {From::Table, From::Source}) {
    const auto most = [&](const std::string& sql, uint64_t limit, size_t contexts = 4) {
      size_t tables = 0;
      for (uint64_t seed = 0; seed < 6; seed += 2) {
        const auto run = Run(sql, contexts, limit, seed, from);
        CHECK(run.fits && run.tables);
        tables = std::max(tables, run.tables);
      }
      return tables;
    };
    const auto few = most(kFew, 1400 << 10, 10);
    if (few < 8) throw std::runtime_error(std::to_string(few) + " tables for few groups, from " + std::to_string(int(from)));
    const auto little = most(kMany, 400 << 10), much = most(kMany, 4 << 20);
    if (little > 2 || much < 3) throw std::runtime_error(std::to_string(little) + " tables with little memory and " + std::to_string(much) + " with more, from " + std::to_string(int(from)));
  }
}

// The groupings in the middle of a query, and at its end.
const std::vector<std::string> kQueries{kMany, kFew, "SELECT many, count(*) AS n FROM rows GROUP BY many", "SELECT name, count(*) AS n FROM rows WHERE i % 3 > 0 GROUP BY name ORDER BY n, name LIMIT 5",
                                        "SELECT few, count(*) AS n FROM (SELECT many, few FROM rows GROUP BY many, few) AS q GROUP BY few", "SELECT a.many, n FROM rows AS a JOIN (SELECT many, count(*) AS n FROM rows GROUP BY many) AS b ON a.many = b.many WHERE a.i < 50",
                                        "SELECT many, count(*) AS n FROM rows GROUP BY many LIMIT 7",
                                        // Both groupings read rows that the query has stored.
                                        "WITH q AS MATERIALIZED (SELECT many, name, i FROM rows WHERE i % 3 > 0) SELECT a.many, n, s FROM (SELECT many, count(*) AS n FROM q GROUP BY many) AS a JOIN (SELECT many, sum(i) AS s FROM q GROUP BY many) AS b ON a.many = b.many"};

// Whenever all threads sleep, one more wake must find nothing to do. With a directory, rows that the query stores can go to disk.
void NobodyIsForgotten(const std::string& directory) {
  const Small small;
  for (const auto& sql : kQueries)
    for (const auto from : kAll)
      for (const uint64_t limit : {600 << 10, 1500 << 10})
        for (uint64_t seed = 0; seed < 6; ++seed) {
          const auto [runtime, order] = ChosenOrder::Make(directory.empty() ? RuntimeOptions{5, 1, uint64_t{1} << 30} : RuntimeOptions{5, 1, uint64_t{1} << 30, directory}, ChosenOrder::Calls::AreSteps);
          order->Seed(seed);
          if (seed % 2) order->LetSomeWait(10);
          Session session(runtime, limit);
          Register(session, from);
          try { order->RunForASlowCaller(session, session.Sql(sql), limit); } catch (const EngineError& error) {
            if (error.code() != ErrorCode::ResourceLimit) throw;
          } catch (const std::exception& error) {
            throw std::runtime_error(std::string(error.what()) + ", " + std::to_string(limit >> 10) + " KiB, seed " + std::to_string(seed) + ", from " + std::to_string(int(from)) + ": " + sql);
          }
        }
}

#ifdef QUIXOTE_TEST_PARQUET
// If the application reads the file, there are more contexts than usual, and those from `usual` on only read while requests take long.
// Here they come first. None of them may keep the place of one that reads, neither if they never do (0) nor if requests get fast later.
void OneThatMayNotReadTakesNoPlace() {
  const Small small;
  auto& limit = parquet_scan::HostReadAhead().long_wait;
  const auto before = limit.load();
  size_t stopped = 0;
  for (const auto& sql : {kMany, kFew})
    for (size_t long_steps = 0; long_steps < 40; long_steps += long_steps ? 4 : 1)
      for (uint64_t seed = 0; seed < 4; ++seed) {
        constexpr size_t kUsual = 2, kContexts = 6;
        constexpr uint64_t kLimit = 1 << 20;
        const auto [runtime, order] = ChosenOrder::Make({kUsual, 1, 64 << 20}, ChosenOrder::Calls::AreSteps);
        order->Seed(seed);
        limit = long_steps ? 0 : INT64_MAX;
        Session session(runtime, kLimit);
        Register(session, From::Application);
        const auto query = session.Sql(sql);
        const auto output = std::make_shared<OutputState>();
        const auto plan = PrepareQuery(QueryAccess::Data(query), output, true, kContexts, kLimit);
        size_t steps = 0;
        bool extra = false;
        const auto running = RuntimeAccess::Start(QueryAccess::Data(query).binding, [&, invoke = plan.invoke](QueryState& state, size_t index) mutable {
          if (output->table) return InvokeResult::Finished;
          if (index < kUsual && !extra) return InvokeResult::Waiting;
          if (index >= kUsual && !std::exchange(extra, true)) state.Wake();
          if (++steps == long_steps) limit = INT64_MAX;
          const auto result = invoke(state, index);
          if (output->table) state.Wake();
          return output->table ? InvokeResult::Finished : result;
        }, kLimit, [output] { output->Fail(); }, kContexts, {}, false, {}, kUsual);
        order->RunToEnd(*running);  // Throws if all of them sleep.
        CHECK(First(*output->table) == (sql == kFew ? "5 | 71997000" : "2003 | 71997000"));
        output->table.reset();
        stopped += long_steps && steps > long_steps;
      }
  limit = before;
  CHECK(stopped > 40);
}
#endif

// If all keys differ, one table is all that fits. That is so, too, after its groups went to disk and it has as many new ones. Partitions
// would have room for more contexts, so there are none here.
void NewKeysAfterTheDiskAreNoRepeats() {
  const Small small;
  PartitionedGroupingActivationGroups() = SIZE_MAX / 4;
  const auto path = MakeTestDirectory("quixote-few-tables");
  for (const auto from : kAll) {
    if (from == From::Source) continue;  // Nobody knows how many rows come from there, and so how many keys.
    for (uint64_t seed = 0; seed < 4; ++seed) {
      const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30, path.string()}, ChosenOrder::Calls::AreSteps);
      order->Seed(seed);
      Session session(runtime, 400 << 10);
      Register(session, from);
      auto query = QueryAccess::StartCollect(session.Sql("SELECT count(*) AS n, sum(s)::BIGINT AS s FROM (SELECT once, sum(f) AS s FROM rows GROUP BY once) AS q"), {});
      order->RunAll();
      CHECK(First(query.Finish()) == "24000 | 71997000");
      order->RunAll();
      if (PrepareMergeHooks().places != 1 || !runtime->stats().total_spilled_bytes) throw std::runtime_error(std::to_string(PrepareMergeHooks().places) + " contexts could group at the same time");
    }
  }
  PartitionedGroupingActivationGroups() = 0;
  CHECK(std::filesystem::remove(path));
}

// A source gives a few rows at a time and does not say how many there are. Its first rows repeat no key, or by luck one in each batch. So
// the tables become much larger than it seems. What one table takes has to be enough for sixteen contexts.
void FewRepeatsSayNothing() {
  const Small small;
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  for (const auto& [size, lucky] : {std::pair<int64_t, int64_t>{20, 0}, {20, 800}, {64, 0}, {100, 0}}) {
    const auto rows = InBatchesOf(size, maker.Sql("SELECT CASE WHEN range < " + std::to_string(lucky) + " THEN range - (range % 20 = 19)::BIGINT ELSE (range * range + 7 * range) * 7919 % 1000003 % 5003 END * 1000003 AS k, range AS v FROM range(24000)").Collect());
    const auto fits = [&](size_t contexts, uint64_t limit, uint64_t seed) {
      const auto [runtime, order] = ChosenOrder::Make({contexts, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(seed);
      Session session(runtime, limit);
      session.RegisterQuery("rows", session.FromSource(std::make_shared<BatchesSource>(rows)));
      auto query = QueryAccess::StartCollect(session.Sql("SELECT count(*) AS n, sum(s)::BIGINT AS s FROM (SELECT k, sum(v) AS s FROM rows GROUP BY k) AS q"), {});
      order->RunAll();
      bool fits = true;
      try { CHECK(First(query.Finish()) == "4964 | 287988000"); } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); fits = false; }
      order->RunAll();
      return fits;
    };
    uint64_t least = 64 << 10;
    while (!fits(1, least, 0)) least += least / 8;
    for (const double more : {1.5, 2.0, 3.0})
      for (uint64_t seed = 0; seed < 8; ++seed)
        if (const auto limit = static_cast<uint64_t>(more * static_cast<double>(least)) + (64 << 10); !fits(16, limit, seed))
          throw std::runtime_error("batches of " + std::to_string(size) + ": 16 contexts need more than " + std::to_string(limit >> 10) + " KiB, and one needs " + std::to_string(least >> 10));
  }
}

// What one context needs for its table has to be enough for sixteen of them.
void SixteenFitLikeOne(const std::string& name, const Table& rows, bool source, const std::string& expected) {
  const auto fits = [&](size_t contexts, uint64_t limit, uint64_t seed) {
    const auto [runtime, order] = ChosenOrder::Make({contexts, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
    order->Seed(seed);
    Session session(runtime, limit);
    if (source) session.RegisterQuery("rows", session.FromSource(std::make_shared<BatchesSource>(rows)));
    else session.RegisterTable("rows", rows);
    auto query = QueryAccess::StartCollect(session.Sql("SELECT count(*) AS n, sum(s)::BIGINT AS s FROM (SELECT k, sum(v) AS s FROM rows GROUP BY k) AS q"), {});
    order->RunAll();
    bool fits = true;
    try {
      if (const auto first = First(query.Finish()); first != expected) throw std::runtime_error(name + ": " + first);
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      fits = false;
    }
    order->RunAll();
    return fits;
  };
  uint64_t least = 64 << 10;
  while (!fits(1, least, 0)) least += least / 8;
  for (const double more : {1.5, 2.0, 3.0})
    for (uint64_t seed = 0; seed < 4; ++seed)
      if (const auto limit = static_cast<uint64_t>(more * static_cast<double>(least)) + (128 << 10); !fits(16, limit, seed))
        throw std::runtime_error(name + ": 16 contexts need more than " + std::to_string(limit >> 10) + " KiB, and one needs " + std::to_string(least >> 10));
}

// Nine of ten rows have the same key, as if it was missing there. So most rows have a group already after a few steps, but of the other
// keys most are still to come.
void AFrequentKeyHidesTheOthers() {
  const auto usual = ReadAheadSettings().step_rows.exchange(2000);
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  // `first` is the key of the first rows, which come in batches of another size.
  const auto make = [&](int64_t rows, const std::string& first, int64_t first_rows, int64_t first_batch, int64_t batch, int64_t others = 1201) {
    maker.Execute("CREATE OR REPLACE TABLE made AS SELECT CASE WHEN v < " + std::to_string(first_rows) + " THEN " + first + " WHEN x % 10 > 0 THEN 0 ELSE x // 10 % " + std::to_string(others) + " END * 1000003 AS k, v FROM "
                  "(SELECT (range * range + 7 * range) * 7919 % 1000003 AS x, range AS v FROM range(" + std::to_string(rows) + ")) AS q");
    const auto part = [&](const std::string& where, int64_t size) { return InBatchesOf(size, maker.Sql("SELECT * FROM made WHERE v " + where + " ORDER BY v").Collect()); };
    const auto later = part(">= " + std::to_string(first_rows), batch);
    std::vector<Batch> batches;
    if (first_rows) {
      const auto begin = part("< " + std::to_string(first_rows), first_batch);
      batches.assign(begin.batches().begin(), begin.batches().end());
    }
    batches.insert(batches.end(), later.batches().begin(), later.batches().end());
    return Table::FromBatches(later.schema(), std::move(batches));
  };
  SixteenFitLikeOne("a table", make(160'000, "0", 0, 0, 2000), false, "1201 | 12799920000");
  // Nobody knows how many rows come from a source. A single row first foretells nothing.
  SixteenFitLikeOne("a source that begins with one row", make(160'000, "0", 1, 1, 2000), true, "1201 | 12799920000");
  // Five keys up to row 800, and then the others come. At row 1,024 it is too early to go by the first ones.
  SixteenFitLikeOne("a source whose later rows are different", make(40'000, "v % 5", 800, 100, 100), true, "1156 | 799980000");
  // The first rows repeat little and foretell far more groups than the next ones make.
  SixteenFitLikeOne("a source whose first rows differ", make(80'000, "-1 - v * 7 % 970", 1000, 1000, 250, 4001), true, "4454 | 3199960000");
  ReadAheadSettings().step_rows = usual;
}

// There is room for two or three tables, and each has all groups soon. Partitions would take several times as long. One that has just begun
// must not start them, although most of its first rows start a group. The rows are as many as a step usually takes.
void TheFirstRowsOfAContextStartNoPartitions() {
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  const auto rows = InBatchesOf(32768, maker.Sql("SELECT range * 48271 % 20011 * 1000003 AS k, range AS v FROM range(400000)").Collect());
  for (uint64_t seed = 0; seed < 4; ++seed) {
    const auto [runtime, order] = ChosenOrder::Make({8, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
    order->Seed(seed);
    Session session(runtime, 24 << 20);
    session.RegisterTable("rows", rows);
    auto query = QueryAccess::StartCollect(session.Sql("SELECT k, sum(v) AS s FROM rows GROUP BY k"), {.profile = true});
    order->RunAll();
    const auto result = query.Finish();
    order->RunAll();
    CHECK(result.num_rows() == 20011 && PrepareMergeHooks().places > 1);
    if (std::ranges::any_of(result.profile()->spans, [](const TraceSpan& span) { return span.name == "GroupBy.RadixBuild"; })) throw std::runtime_error("partitions, seed " + std::to_string(seed));
  }
}

// With enough groups all contexts merge the tables together. Each divides its own first, so those without one have to come as well. Here
// some still wait when the last rows have been read.
void AllComeToTheMerge() {
  const auto usual = ReadAheadSettings().step_rows.exchange(2000);
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  const auto rows = InBatchesOf(2000, maker.Sql("SELECT (range * range + 7 * range) * 7919 % 1000003 % 2003 AS k, range AS v FROM range(40000)").Collect());
  size_t some = 0;
  for (uint64_t limit = 2 << 20; limit < 6 << 20; limit += 256 << 10)
    for (uint64_t seed = 0; seed < 4; ++seed) {
      const auto [runtime, order] = ChosenOrder::Make({24, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(seed);
      Session session(runtime, limit);
      session.RegisterTable("rows", rows);
      PrepareMergeHooks().empty_sources = 0;
      CHECK(order->RunForASlowCaller(session, session.Sql("SELECT k, sum(v) AS s FROM rows GROUP BY k"), limit) == 2003);
      const auto tables = PrepareMergeHooks().tables.load(), without = PrepareMergeHooks().empty_sources.load();
      if (without && tables + without != 24) throw std::runtime_error(std::to_string(tables) + " contexts with a table and " + std::to_string(without) + " without one came to the merge");
      some += tables > 5 && without > 8;
    }
  ReadAheadSettings().step_rows = usual;
  if (!some) throw std::runtime_error("all contexts had a table, or hardly any");
}

// A query can be cancelled, fail or go to disk while some contexts still wait for their turn.
void AnEndWhileSomeWait() {
  const Small small;
  const std::string fails = "SELECT many, sum(CASE WHEN i = 9000 THEN 1000 ELSE few END::TINYINT) AS s FROM rows GROUP BY many";
  for (const auto from : kAll) {
    for (uint64_t steps = 0; steps < 90; steps += 3) {
      const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(steps);
      {
        Session session(runtime, 400 << 10);
        Register(session, from);
        auto stream = session.Sql(steps % 2 ? kMany : fails).Stream();
        order->RunSteps(steps);
        QueryAccess::CancelHandle(stream)();
        order->RunAll();
        CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
      }
      order->RunAll();
      CHECK(!runtime->stats().working_live_bytes);
    }
    for (uint64_t seed = 0; seed < 10; ++seed) {
      const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(seed);
      Session session(runtime, 400 << 10);
      Register(session, from);
      auto query = QueryAccess::StartCollect(session.Sql(fails), {});
      order->RunAll();
      bool failed = false;
      try { query.Finish(); } catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
      CHECK(failed);
      order->RunAll();
    }
  }
  const auto path = MakeTestDirectory("quixote-few-tables");
  for (const auto& sql : {kMany, kNames})
    for (const auto from : kAll)
      for (const uint64_t limit : {200 << 10, 400 << 10, 1 << 20})
        for (uint64_t seed = 0; seed < 4; ++seed) CHECK(Run(sql, 4, limit, seed, from, path.string()).fits);
  CHECK(std::filesystem::remove(path));
}
}  // namespace

int main() try {
#ifdef QUIXOTE_TEST_PARQUET
  const auto folder = MakeTestDirectory("quixote-few-tables-file");
  file = (folder / "rows.parquet").string();
  three_groups = (folder / "three.parquet").string();
  {
    Session session(Runtime::Make({.cpu_threads = 1}));
    WriteParquet(session.FromTable(Rows()), file, {.row_group_rows = 1200, .page_rows = kBatchRows});
    WriteParquet(session.FromTable(Rows()), three_groups, {.row_group_rows = kRows / 3, .page_rows = kBatchRows});
  }
#endif
  RUN(MoreContextsNeedLittleMore());
  RUN(AllOfThemGroupIfTheTablesAreSmall());
  RUN(NobodyIsForgotten({}));
  const auto disk = MakeTestDirectory("quixote-few-tables-disk");
  RUN(NobodyIsForgotten(disk.string()));
  CHECK(std::filesystem::remove(disk));
#ifdef QUIXOTE_TEST_PARQUET
  RUN(OneThatMayNotReadTakesNoPlace());
#endif
  RUN(NewKeysAfterTheDiskAreNoRepeats());
  RUN(FewRepeatsSayNothing());
  RUN(AFrequentKeyHidesTheOthers());
  RUN(TheFirstRowsOfAContextStartNoPartitions());
  RUN(AllComeToTheMerge());
  RUN(AnEndWhileSomeWait());
#ifdef QUIXOTE_TEST_PARQUET
  CHECK(std::filesystem::remove(file) && std::filesystem::remove(three_groups) && std::filesystem::remove(folder));
#endif
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
