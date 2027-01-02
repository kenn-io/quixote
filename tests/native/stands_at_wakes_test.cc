// SPDX-License-Identifier: MIT
// Whoever wakes the other contexts in the middle of a step can find that they are done with everything when it goes on. So here it
// stands still at some of its wakes until the others have gone as far as they can. The answers have to be the same then, for all
// stages that share out their work, in memory and on disk.
//
//   stands_at_wakes_test            a few seeds for each query
//   stands_at_wakes_test FROM TO    those with these seeds
//   stands_at_wakes_test FROM TO N  only the query with this number
#include <array>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <random>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "chosen_order.h"
#include "nobody_asks.h"
#include "join.h"
#include "query.h"
#include "quixote/aggregate_function.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "run_test.h"
#include "runtime.h"
#include "show_row.h"
#include "sort.h"
#include "sql/cardinality.h"
#include "stands_at_wakes.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-stands-at-wakes");
};

// The tables have few rows, so all sizes are small. With `parts`, groupings divide their groups among the contexts as for many of them,
// and joins on disk match some rows at a time on all contexts.
struct SmallSteps {
  explicit SmallSteps(bool parts) {
    sort_step_rows = {.order = 700, .output = 300, .sample = 512, .free = 1 << 10, .piece = 2 << 10, .divided = 0};
    sql::RowsWorthALook() = 1000;
    if (!parts) return;
    PartitionedGroupingActivationGroups() = 256;
    PartitionHooks().chunk_rows = 64, PartitionHooks().queue_bytes = 4 << 10;
    join_replay_steps = {.context_bytes = 0, .rows = 256};
  }
  ~SmallSteps() {
    sort_step_rows = {}, join_replay_steps = {};
    sql::RowsWorthALook() = look, PartitionedGroupingActivationGroups() = groups;
    PartitionHooks().chunk_rows = 0, PartitionHooks().queue_bytes = 0;
  }
  const uint64_t look = sql::RowsWorthALook();
  const size_t groups = PartitionedGroupingActivationGroups();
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

Query InOrderOfTheLeft(const Session& session, const std::string& right, JoinType type) {
  return QueryAccess::KeepOrder(session.Sql("SELECT i, a FROM t").Join(session.Sql(right), {"i"}, {"b"}, type));
}
const Case kCases[] = {
    // Sorts.
    // This one just misses its memory. So it writes only the last rows to disk, and puts out the others from memory.
    {"SELECT i, a FROM (SELECT i + 0 AS i, a + 0 AS a FROM t) AS s ORDER BY a", 540, 960, Case::To::Table, true},
    {"SELECT i, a FROM (SELECT i + 0 AS i, a + 0 AS a FROM t) AS s ORDER BY a", 333, 2000, Case::To::Table, true},
    {"SELECT i, a FROM (SELECT i + 0 AS i, a + 0 AS a FROM t) AS s ORDER BY a", 333, 2000, kStream, true},
    {"SELECT i, a FROM t ORDER BY a % 100, i LIMIT 7000", 100, 1000, Case::To::Table, true},
    // Windows.
    {"SELECT i, a, lag(i) OVER (ORDER BY a) AS b FROM (SELECT i + 0 AS i, a + 0 AS a FROM t) AS s", 333, 2000, kStream},
    {"SELECT i, sum(a) OVER (PARTITION BY a % 50 ORDER BY i) AS s, rank() OVER (ORDER BY a // 3) AS r FROM t", 333, 4000},
    {"SELECT i, sum(a) OVER (PARTITION BY a % 50) AS s, max(i) OVER (PARTITION BY a % 50) AS m FROM t", 333, 4000},
    // Groupings.
    {"SELECT a % 7 AS k, sum(i) AS s, count(*) AS n FROM t GROUP BY k", 60, 666},
    {"SELECT a // 2 AS k, sum(i) AS s, min(a) AS m FROM t GROUP BY k", 100, 2000},
    {"SELECT a // 2 AS k, sum(i) AS s, min(a) AS m FROM t GROUP BY k", 100, 2000, kStream},
    {"SELECT a % 300 AS k, count(DISTINCT i % 1000) AS n, list(DISTINCT i % 5 ORDER BY i % 5) AS l FROM t GROUP BY k", 100, 2000},
    {"SELECT (a // 4)::VARCHAR AS k, max(i) AS m FROM t GROUP BY k", 166, 2666},
    // Nobody knows the range of these keys. Then the contexts divide the groups among them early.
    {"SELECT a // 2 * 1.5 AS k, sum(i) AS s, min(a) AS m, count(*) AS n FROM t GROUP BY k", 200, 6000},
    {"SELECT a // 2 * 1.5 AS k, i % 3 AS g, sum(i) AS s FROM t GROUP BY k, g", 200, 6000, kStream},
    {"SELECT a // 2 * 1.5 AS k, sum(i) AS s FROM t GROUP BY k ORDER BY s DESC, k LIMIT 50", 200, 6000, Case::To::Table, true},
    // Filters.
    {"SELECT i, a FROM t WHERE a % 3 = 0", 60, 1000},
    // Joins.
    {"SELECT x.i, y.a FROM t AS x JOIN t AS y ON x.i = y.a", 166, 2666},
    {"SELECT x.i, y.a FROM t AS x FULL JOIN (SELECT a + 15000 AS a FROM t) AS y ON x.i = y.a", 166, 2666, kStream},
    {"SELECT x.i, y.i AS j FROM t AS x LEFT JOIN t AS y ON x.i = y.a AND y.i % 3 = 0", 166, 2666},
    {"SELECT i FROM t WHERE a IN (SELECT i FROM t WHERE i % 3 = 1) AND NOT EXISTS (SELECT 1 FROM t AS z WHERE z.a = t.i + 1)", 166, 2666},
    // With such gaps between the keys, several contexts build the table of a part.
    {"SELECT x.i, y.i AS j FROM t AS x JOIN (SELECT i, a * 5 AS a FROM t) AS y ON x.i = y.a", 166, 2666},
    {"the last row before each one", 166, 2666, Case::To::Table, false, [](const Session& session) {
      return session.Sql("SELECT i, a FROM t").AsofJoin(session.Sql("SELECT i AS j, a AS b FROM t WHERE i % 5 = 0"), {}, {}, "a", "b");
    }},
    {"the last row of the same series before each one", 166, 2666, kStream, false, [](const Session& session) {
      return session.Sql("SELECT i % 10 AS k, a FROM t").AsofJoin(session.Sql("SELECT i % 10 AS l, i AS j, a AS b FROM t WHERE i % 7 = 0"), {"k"}, {"l"}, "a", "b");
    }},
    {"the sum of the rows around each one", 166, 2666, kStream, false, [](const Session& session) {
      return session.Sql("SELECT i % 10 AS k, a FROM t").WindowJoin(session.Sql("SELECT i % 10 AS l, a AS b, i AS j FROM t"), {"k"}, {"l"}, "a", "b", {Col("j").Sum().Alias("s")}, {-50, 50});
    }},
    // A result that several parts of a query read.
    {"WITH s AS MATERIALIZED (SELECT a // 3 AS k, sum(i) AS s FROM t GROUP BY k) SELECT x.k, x.s, y.s AS above FROM s AS x JOIN s AS y ON x.k = y.k + 1", 166, 3000},
    {"WITH s AS MATERIALIZED (SELECT i, sum(a) OVER (ORDER BY i) AS a FROM t) SELECT s.i, s.a, b.most FROM s CROSS JOIN (SELECT max(a) AS most FROM s) AS b", 200, 2000, kStream},
    {"WITH s AS MATERIALIZED (SELECT * FROM source) SELECT s.i, s.a, b.most FROM s CROSS JOIN (SELECT max(a) AS most FROM s) AS b", 200, 2000},
    {"SELECT count(*) AS n, sum(a) AS s FROM source GROUP BY i % 100", 100, 1000, kStream},
    // Rounds.
    {"WITH RECURSIVE r(i, n) AS (SELECT a + 1, 0 FROM t UNION ALL SELECT i + 1, n + 1 FROM r WHERE n < 2 AND i % 2 = 0) SELECT i, n FROM r", 200, 3000, kStream},
    {"WITH RECURSIVE r(i, n) AS (SELECT i, 0 FROM t WHERE i < 500 UNION ALL SELECT t.a % 20000, n + 1 FROM r JOIN t ON t.i = r.i WHERE n < 6) SELECT i, n FROM r", 100, 2000},
    // Results that are in the order of the left rows, also if the join goes to disk.
    {"left rows with their matches, in order", 166, 2666, Case::To::Table, true, [](const Session& session) {
      return InOrderOfTheLeft(session, "SELECT i AS j, a AS b FROM t", JoinType::Left);
    }},
    {"left rows with four matches each, in order", 300, 4000, kStream, true, [](const Session& session) {
      return InOrderOfTheLeft(session, "SELECT i AS j, a % 5000 AS b FROM t", JoinType::Inner);
    }},
    // Functions of the application.
    {"SELECT own_same(i) AS i, own_same(a + 1) AS a FROM t", 300, 2666},
    {"SELECT x, count(*) AS n FROM (SELECT own_same(a // 3) AS x FROM t) AS s GROUP BY x", 300, 2666, kStream},
    {"SELECT a % 7 AS k, own_sum(i) AS s FROM t GROUP BY k", 300, 2666},
    {"SELECT a // 2 AS k, own_sum(i) AS s, count(*) AS n FROM t GROUP BY k", 1000, 6000, kStream},
    // Files.
    {"SELECT i, s FROM f WHERE a % 3 = 0", 400, 4000},
    {"SELECT i, s, l FROM f WHERE s LIKE '%7' AND a > 500", 400, 4000, kStream},
    {"SELECT i, s, a FROM f ORDER BY a LIMIT 200", 400, 4000, Case::To::Table, true},
    {"SELECT i, s, l FROM f WHERE a % 2 = 0 ORDER BY a DESC LIMIT 150 OFFSET 100", 400, 4000, kStream, true},
    {"SELECT s, count(*) AS n, sum(i) AS i FROM f GROUP BY s", 400, 4000},
    {"SELECT count(DISTINCT s) AS s, count(DISTINCT a) AS a FROM f", 400, 4000},
    {"SELECT f.i, g.s FROM f JOIN f AS g ON f.i = g.i WHERE f.a % 50 < 9", 400, 4000},
    {"SELECT f.i, g.s FROM f JOIN (SELECT * FROM f WHERE a < 900) AS g ON f.a = g.a", 400, 4000, kStream},
    {"SELECT i, unnest(l) AS e FROM f WHERE a > 3000", 400, 4000},
    {"SELECT i, a, (a % 1000)::VARCHAR AS s FROM t", 166, 2666, kFile},
    {"SELECT i, a FROM t ORDER BY a", 333, 2666, kFile, true},
};

struct Same : FunctionEvaluator {
  Batch Evaluate(const Batch& arguments) override { return arguments; }
  void RequestCancel() noexcept override {}
};
Aggregate<int64_t> Sum() {
  return {.arguments = {Type::Int64}, .result = Type::Int64, .create = [](const AggregateRequest&) { return int64_t{0}; },
          .update = [](const Batch& rows, AggregateStates<int64_t> sums) {
            const auto values = Values(Table::FromBatches(rows.schema(), {rows}));
            for (size_t i = 0; i < sums.size(); ++i) sums[i] += *values[i];
          },
          .merge = [](AggregateStates<int64_t> from, AggregateStates<int64_t> into) { for (size_t i = 0; i < from.size(); ++i) into[i] += from[i]; },
          .finish = [](AggregateStates<const int64_t> sums) {
            std::vector<Cell> values;
            for (size_t i = 0; i < sums.size(); ++i) values.push_back(sums[i]);
            return FixtureBatch({{{"s", Type::Int64, true, {}}}, {}}, {std::move(values)});
          }};
}

// `t` is in memory, and `source` gives the same rows, once. The file `f` has the same rows with texts and lists, in small groups and pages.
struct TestSession : Session {
  explicit TestSession(std::shared_ptr<Runtime> runtime) : Session(std::move(runtime), 128 << 20) {
    static const Directory files;
    static const auto file = (files.path / "f.parquet").generic_string();
    RegisterTable("t", Rows());
    RegisterQuery("source", FromSource(std::make_shared<BatchesSource>(Rows())));
    EnableParquetSql(*this);
    RegisterFunction("own_same", {{Type::Int64}, Type::Int64, [](const CallRequest&) { return std::make_shared<Same>(); }});
    RegisterAggregate("own_sum", Sum());
    static const bool written = [&] {
      Session session(Runtime::Make({1, 1, 256 << 20}), 128 << 20);
      session.RegisterTable("t", Rows());
      WriteParquet(session.Sql("SELECT i, a, 'text ' || a % 300 AS s, [a, i] AS l FROM t"), file, {.row_group_rows = 2500, .page_rows = 500});
      return true;
    }();
    if (written) RegisterQuery("f", ScanParquet(*this, file));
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
  const SmallSteps small(seed / 2 % 2);
  auto [runtime, order] = ChosenOrder::Make({pick({2, 3, 4}), 1, 256 << 20, directory}, ChosenOrder::Calls::AreSteps);
  order->Seed(seed);
  if (random() % 3 == 0) order->LetSomeWait(8);
  order->StandAtWakes(std::array{1, 2, 5, 30}[seed % 4]);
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
