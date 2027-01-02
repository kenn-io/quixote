// SPDX-License-Identifier: MIT
// With little memory not all contexts of a grouping begin a table of their own. The others wait until it shows that there is room for more
// tables, or until no input is left. None of them may be forgotten.
#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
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
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"
#ifdef QUIXOTE_TEST_PARQUET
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
    return InBatchesOf(kBatchRows, maker.Sql("SELECT i, many, i % 5 AS few, i / 4.0 AS f, 'name ' || many AS name FROM (SELECT range AS i, (range * range + 7 * range) * 7919 % 1000003 % 2003 AS many FROM range(" + std::to_string(kRows) + ")) AS q").Collect());
  }();
  return rows;
}

const std::string kMany = "SELECT count(*) AS n, sum(s)::BIGINT AS s FROM (SELECT many, sum(f) AS s FROM rows GROUP BY many) AS q";
const std::string kNames = "SELECT count(*) AS n, sum(c)::BIGINT AS s FROM (SELECT name, count(*) AS c FROM rows GROUP BY name) AS q";
const std::string kFew = "SELECT count(*) AS n, sum(s)::BIGINT AS s FROM (SELECT few, sum(f) AS s FROM rows GROUP BY few) AS q";

std::string First(const Table& table) { return ShowRow(table.batches().front(), 0); }

// A table, a source that gives one batch after the other, or a file with many row groups, of which each context has to hear the end.
enum class From { Table, Source, File };
#ifdef QUIXOTE_TEST_PARQUET
constexpr std::array kAll{From::Table, From::Source, From::File};
#else
constexpr std::array kAll{From::Table, From::Source};
#endif
std::string file;
void Register(Session& session, From from) {
  if (from == From::Source) return session.RegisterQuery("rows", session.FromSource(std::make_shared<BatchesSource>(Rows())));
  if (from == From::Table) return session.RegisterTable("rows", Rows());
#ifdef QUIXOTE_TEST_PARQUET
  RegisterParquet(session, "rows", file);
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
      for (uint64_t seed = 0; seed < 6; seed += 2) tables = std::max(tables, Run(sql, contexts, limit, seed, from).tables);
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
                                        "SELECT many, count(*) AS n FROM rows GROUP BY many LIMIT 7"};

// Whenever all threads sleep, one more wake must find nothing to do.
void NobodyIsForgotten() {
  const Small small;
  for (const auto& sql : kQueries)
    for (const auto from : kAll)
      for (const uint64_t limit : {600 << 10, 1500 << 10})
        for (uint64_t seed = 0; seed < 6; ++seed) {
          const auto [runtime, order] = ChosenOrder::Make({5, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
          order->Seed(seed);
          if (seed % 2) order->LetSomeWait(10);
          Session session(runtime, limit);
          Register(session, from);
          try { order->RunForASlowCaller(session, session.Sql(sql), limit); } catch (const EngineError& error) {
            if (error.code() != ErrorCode::ResourceLimit) throw;
          } catch (const std::exception& error) {
            throw std::runtime_error(std::string(error.what()) + ", " + std::to_string(limit >> 10) + " KiB, seed " + std::to_string(seed) + (from == From::File ? ", file: " : from == From::Source ? ", source: " : ", table: ") + sql);
          }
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
      CHECK(order->RunForASlowCaller(session, session.Sql("SELECT k, sum(v) AS s FROM rows GROUP BY k"), limit) == 2003);
      const auto tables = PrepareMergeHooks().tables.load();
      some += tables > 5 && tables < 16;
    }
  ReadAheadSettings().step_rows = usual;
  if (!some) throw std::runtime_error("all contexts had a table, or hardly any");
}

// A query can be cancelled, fail or go to disk while some contexts still wait for their turn.
void AnEndWhileSomeWait() {
  const Small small;
  const std::string fails = "SELECT many, sum(CASE WHEN i = 9000 THEN 1 / (i - 9000) ELSE i END::TINYINT) AS s FROM rows GROUP BY many";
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
  {
    Session session(Runtime::Make({.cpu_threads = 1}));
    WriteParquet(session.FromTable(Rows()), file, {.row_group_rows = 1200, .page_rows = kBatchRows});
  }
#endif
  RUN(MoreContextsNeedLittleMore());
  RUN(AllOfThemGroupIfTheTablesAreSmall());
  RUN(NobodyIsForgotten());
  RUN(AllComeToTheMerge());
  RUN(AnEndWhileSomeWait());
#ifdef QUIXOTE_TEST_PARQUET
  CHECK(std::filesystem::remove(file) && std::filesystem::remove(folder));
#endif
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
