// SPDX-License-Identifier: MIT
// Whoever wakes the other contexts in the middle of a step can find that they are done with everything when it goes on. So here it
// stands still at some of its wakes until the others have gone as far as they can. The answers have to be the same then, for all
// stages that share out their work, in memory and on disk.
//
//   stands_at_wakes_test            a few seeds for each query
//   stands_at_wakes_test FROM TO    those with these seeds
//   stands_at_wakes_test FROM TO N  only the query with this number
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <random>
#include <string>
#include <vector>

#include "check.h"
#include "chosen_order.h"
#include "nobody_asks.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "show_row.h"
#include "sort.h"
#include "stands_at_wakes.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-stands-at-wakes");
};

// The tables have few rows, so all sizes are small.
struct SmallSteps {
  SmallSteps() { sort_step_rows = {.order = 700, .output = 300, .sample = 512, .free = 1 << 10, .piece = 2 << 10, .divided = 0}; }
  ~SmallSteps() { sort_step_rows = {}; }
};

// The rows of `t`, in batches of 500: i counts, and a has the same numbers in another order.
const Table& Rows() {
  static const Table rows = [] {
    sort_step_rows.output = 500;
    Session session(Runtime::Make({1, 1, 256 << 20}), 128 << 20);
    auto table = session.Sql("SELECT i, i * 7919 % 20011 AS a FROM range(20000) AS q(i) ORDER BY i").Collect();
    sort_step_rows = {};
    return table;
  }();
  return rows;
}

struct Case {
  const char* sql;  // Or what the query does, if it has no SQL.
  // The least and the most memory that a run has, in KiB. With the least, most of the queries go to disk or need more.
  uint64_t least, most;
  enum class To { Table, Stream, File } to = To::Table;
  bool ordered = false;
  Query (*make)(const Session&) = nullptr;
};
constexpr auto kStream = Case::To::Stream, kFile = Case::To::File;
const Case kCases[] = {
    // Sorts.
    {"SELECT i, a FROM (SELECT i + 0 AS i, a + 0 AS a FROM t) AS s ORDER BY a", 333, 2000, Case::To::Table, true},
    {"SELECT i, a FROM (SELECT i + 0 AS i, a + 0 AS a FROM t) AS s ORDER BY a", 333, 2000, kStream, true},
    {"SELECT i, a FROM t ORDER BY a % 100, i LIMIT 7000", 100, 1000, Case::To::Table, true},
    // Windows.
    {"SELECT i, a, lag(i) OVER (ORDER BY a) AS b FROM (SELECT i + 0 AS i, a + 0 AS a FROM t) AS s", 333, 2000, kStream},
    {"SELECT i, sum(a) OVER (PARTITION BY a % 50 ORDER BY i) AS s, rank() OVER (ORDER BY a // 3) AS r FROM t", 333, 4000},
    // Groupings.
    {"SELECT a % 7 AS k, sum(i) AS s, count(*) AS n FROM t GROUP BY k", 60, 666},
    {"SELECT a // 2 AS k, sum(i) AS s, min(a) AS m FROM t GROUP BY k", 100, 2000},
    {"SELECT a // 2 AS k, sum(i) AS s, min(a) AS m FROM t GROUP BY k", 100, 2000, kStream},
    {"SELECT a % 300 AS k, count(DISTINCT i % 1000) AS n, list(DISTINCT i % 5 ORDER BY i % 5) AS l FROM t GROUP BY k", 100, 2000},
    {"SELECT (a // 4)::VARCHAR AS k, max(i) AS m FROM t GROUP BY k", 166, 2666},
    // Joins.
    {"SELECT x.i, y.a FROM t AS x JOIN t AS y ON x.i = y.a", 166, 2666},
    {"SELECT x.i, y.a FROM t AS x FULL JOIN (SELECT a + 15000 AS a FROM t) AS y ON x.i = y.a", 166, 2666, kStream},
    {"SELECT x.i, y.i AS j FROM t AS x LEFT JOIN t AS y ON x.i = y.a AND y.i % 3 = 0", 166, 2666},
    {"SELECT i FROM t WHERE a IN (SELECT i FROM t WHERE i % 3 = 1) AND NOT EXISTS (SELECT 1 FROM t AS z WHERE z.a = t.i + 1)", 166, 2666},
    // With gaps between the keys, several contexts build the table of a part.
    {"SELECT x.i, y.i AS j FROM t AS x JOIN (SELECT i, a * 3 AS a FROM t) AS y ON x.i = y.a", 166, 2666},
    {"the last row before each one", 166, 2666, Case::To::Table, false, [](const Session& session) {
      return session.Sql("SELECT i, a FROM t").AsofJoin(session.Sql("SELECT i AS j, a AS b FROM t WHERE i % 5 = 0"), {}, {}, "a", "b");
    }},
    {"the sum of the rows around each one", 166, 2666, kStream, false, [](const Session& session) {
      return session.Sql("SELECT i % 10 AS k, a FROM t").WindowJoin(session.Sql("SELECT i % 10 AS l, a AS b, i AS j FROM t"), {"k"}, {"l"}, "a", "b", {Col("j").Sum().Alias("s")}, {-50, 50});
    }},
    // A result that several parts of a query read.
    {"WITH s AS MATERIALIZED (SELECT a // 3 AS k, sum(i) AS s FROM t GROUP BY k) SELECT x.k, x.s, y.s AS above FROM s AS x JOIN s AS y ON x.k = y.k + 1", 166, 3000},
    {"WITH s AS MATERIALIZED (SELECT i, sum(a) OVER (ORDER BY i) AS a FROM t) SELECT s.i, s.a, b.most FROM s CROSS JOIN (SELECT max(a) AS most FROM s) AS b", 200, 2000, kStream},
    // Rounds.
    {"WITH RECURSIVE r(i, n) AS (SELECT i, 0 FROM t WHERE i < 500 UNION ALL SELECT t.a % 20000, n + 1 FROM r JOIN t ON t.i = r.i WHERE n < 6) SELECT i, n FROM r", 100, 2000},
    // Files.
    {"SELECT i, a, (a % 1000)::VARCHAR AS s FROM t", 166, 2666, kFile},
    {"SELECT i, a FROM t ORDER BY a", 333, 2666, kFile, true},
};

struct TestSession : Session {
  explicit TestSession(std::shared_ptr<Runtime> runtime) : Session(std::move(runtime), 128 << 20) {
    RegisterTable("t", Rows());
    EnableParquetSql(*this);
  }
};

RowSums Sums(const Table& table) {
  RowSums rows;
  for (const auto& batch : table.batches()) rows.Add(batch);
  return rows;
}

Query Ask(const Session& session, const Case& test) { return test.make ? test.make(session) : session.Sql(test.sql); }

RowSums Plainly(const Case& test) {
  const TestSession session(Runtime::Make({1, 1, 256 << 20}));
  return Sums(Ask(session, test).Collect());
}

struct Counts {
  uint64_t answers = 0, written = 0, limited = 0, stood = 0;
  uint64_t choices = 0;  // Which steps came in which order.
  bool operator==(const Counts&) const = default;
};

// Runs the query with what the seed says: how much memory it has, in which order the steps come, and who stands still.
void Run(const Case& test, const RowSums& want, uint64_t seed, const std::filesystem::path& directory, Counts& counts) {
  std::mt19937_64 random(seed * 1000003);
  const auto pick = [&](std::initializer_list<uint64_t> of) { return of.begin()[random() % of.size()]; };
  const auto limit = (test.least + random() % (test.most - test.least)) << 10;
  const SmallSteps small;
  auto [runtime, order] = ChosenOrder::Make({pick({2, 3, 4}), 1, 256 << 20, directory});
  order->Seed(seed);
  if (random() % 3 == 0) order->LetSomeWait(8);
  order->StandAtWakes(pick({1, 2, 5, 30}));
  if (test.to != kStream) order->RunByItself(*runtime);
  const auto stood = StandsAtWakes::Times();
  const auto file = (directory / "rows.parquet").generic_string();
  RowSums rows;
  const auto count = [&, order = order] {
    if (test.to != kStream) order->Rest();
    counts.stood += StandsAtWakes::Times() - stood, counts.choices = counts.choices * 1000003 + order->choices();
  };
  try {
    const TestSession session(runtime);
    const auto query = Ask(session, test);
    const ExecutionOptions options{.memory_limit = limit};
    if (test.to == kFile) {
      WriteParquet(query, file, {}, options);
    } else if (test.to == kStream) {
      auto stream = query.Stream(options);
      order->RunAll();
      while (const auto batch = stream.Next()) rows.Add(*batch), order->RunAll();
    } else {
      auto table = QueryAccess::StartCollect(query, options);
      order->Rest();  // Otherwise this thread takes the table while the last steps still run, and they can differ.
      rows = Sums(table.Finish());
    }
    ++counts.answers;
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    ++counts.limited;
    return count();
  }
  count();
  if (test.to == kFile) {
    const auto sql = "SELECT * FROM read_parquet('" + file + "')";
    rows = Plainly({sql.c_str(), 0, 0});
    std::filesystem::remove(file);
  }
  CHECK(rows.SameRows(want) && (!test.ordered || rows.ordered == want.ordered));
  const auto stats = runtime->stats();
  CHECK(!stats.working_live_bytes && !stats.active_reserved_bytes && !stats.spilled_bytes && std::filesystem::is_empty(directory));
  counts.written += stats.total_spilled_bytes > 0;
}

void SameAnswers(const Case& test, uint64_t from, uint64_t to, const std::filesystem::path& directory) {
  const auto want = Plainly(test);
  CHECK(want.rows);
  Counts counts;
  for (auto seed = from; seed < to; ++seed) {
    try {
      Run(test, want, seed, directory, counts);
    } catch (const std::exception& error) {
      throw std::runtime_error("seed " + std::to_string(seed) + " of " + test.sql + ": " + error.what());
    }
  }
  std::cerr << "  " << counts.answers << " answers, " << counts.written << " through the disk, " << counts.limited << " without enough memory; "
            << counts.stood << " times one stood still\n";
  CHECK(counts.stood);
}

// Otherwise a seed that has failed would be of little use.
void TheSameSeedDoesTheSame(const std::filesystem::path& directory) {
  for (const auto& test : {kCases[0], kCases[1], kCases[4], kCases[9], kCases[12]}) {
    const auto want = Plainly(test);
    Counts first, second;
    for (uint64_t seed = 0; seed < 4; ++seed) Run(test, want, seed, directory, first);
    for (uint64_t seed = 0; seed < 4; ++seed) Run(test, want, seed, directory, second);
    CHECK(first == second);
  }
}
}  // namespace

int main(int argc, char** argv) {
  const NobodyAsksTheSystem quiet;
  if (!StandsAtWakes::kCanStand) return std::cerr << "nobody can stand still here\n", 0;
  const Directory directory;
  const uint64_t from = argc > 2 ? std::stoul(argv[1]) : 0, to = argc > 2 ? std::stoul(argv[2]) : 6;
  if (argc == 1) RUN(TheSameSeedDoesTheSame(directory.path));
  for (size_t i = 0; i < std::size(kCases); ++i) {
    if (argc > 3 && std::stoul(argv[3]) != i) continue;
    std::cerr << i << " ";
    RunTest(kCases[i].sql, [&] { SameAnswers(kCases[i], from, to, directory.path); });
  }
}
