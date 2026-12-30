// SPDX-License-Identifier: MIT
// A recursion: a seed, then a step that runs in rounds over the rows which the round before added.
#include <algorithm>
#include <atomic>
#include <functional>
#include <iostream>
#include <latch>
#include <map>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "batches_source.h"
#include "end_if_stuck.h"
#include "iterate.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/profile.h"
#include "quixote/query.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;
using detail::QueryAccess;

namespace {
using Rows = std::vector<std::vector<Cell>>;

// The memory that the runtime of each test keeps, so that a round gets blocks that others have used.
uint64_t kept_memory = 0;

struct Engine {
  explicit Engine(std::size_t workers, uint64_t memory_limit = 64 << 20)
      : runtime(MakeTestRuntime({.cpu_threads = workers, .io_threads = 2, .memory_limit = 256 << 20,
                                 .kept_memory_limit = kept_memory})),
        session(runtime, memory_limit) {}

  Table Ints(const std::vector<std::string>& names, const Rows& rows) const {
    Schema schema;
    std::vector<std::vector<Cell>> columns(names.size());
    for (const auto& name : names) schema.fields.push_back({name, Type::Int64, true, {}});
    for (const auto& row : rows)
      for (std::size_t c = 0; c < names.size(); ++c) columns[c].push_back(row[c]);
    return Table::FromBatches(schema, {FixtureBatch(schema, columns)});
  }
  void Add(const std::string& name, const std::vector<std::string>& columns, const Rows& rows) {
    tables.insert_or_assign(name, session.FromTable(Ints(columns, rows)));
  }
  Query Sql(const std::string& text) const { return session.Sql(text, tables); }

  using Step = std::function<Query(const Query&)>;
  // The step as SQL, which reads the rows of the round before as `w`.
  Step Reading(const std::string& text) const {
    return [this, text](const Query& working) {
      auto all = tables;
      all.insert_or_assign("w", working);
      return session.Sql(text, all);
    };
  }
  Query Union(const std::string& seed, const std::string& step) const {
    return QueryAccess::Iterate(Sql(seed), Reading(step), true);
  }
  Query UnionAll(const std::string& seed, const std::string& step) const {
    return QueryAccess::Iterate(Sql(seed), Reading(step), false);
  }

  // Every query has given its memory and its files back.
  void CheckIdle() const {
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
  }

  std::shared_ptr<Runtime> runtime;
  Session session;
  std::map<std::string, Query> tables;
};

Rows ToRows(const Table& table) {
  Rows rows(table.num_rows());
  for (std::size_t c = 0; c < table.schema().fields.size(); ++c) {
    const auto values = Values(table, c);
    for (std::size_t r = 0; r < rows.size(); ++r) rows[r].push_back(values[r]);
  }
  return rows;
}
Rows Sorted(Rows rows) {
  std::ranges::sort(rows);
  return rows;
}
// Collected and streamed, the query gives the same rows.
Rows Run(const Query& query) {
  auto rows = ToRows(query.Collect());
  auto stream = query.Stream();
  std::vector<Batch> batches;
  while (auto batch = stream.Next()) batches.push_back(*batch);
  CHECK(Sorted(ToRows(Table::FromBatches(stream.schema(), batches))) == Sorted(rows));
  return rows;
}
void Throws(ErrorCode code, const std::string& text, const std::function<void()>& body) {
  try {
    body();
  } catch (const EngineError& error) {
    if (error.code() != code || std::string(error.what()).find(text) == std::string::npos)
      throw std::runtime_error("unexpected error: " + std::string(error.what()));
    return;
  }
  throw std::runtime_error("no error, expected: " + text);
}

const Rows kReports{{{}, 1}, {1, 2}, {1, 3}, {2, 4}, {2, 5}, {4, 6}, {9, 10}};

void TestHierarchy(std::size_t workers) {
  Engine engine(workers);
  engine.Add("reports", {"manager", "id"}, kReports);
  const std::string step = "SELECT r.id, w.depth + 1 AS d FROM reports r JOIN w ON r.manager = w.id";
  const Rows expected{{1, 0}, {2, 1}, {3, 1}, {4, 2}, {5, 2}, {6, 3}};
  for (const bool distinct : {false, true}) {
    const auto seed = "SELECT id, 0::BIGINT AS depth FROM reports WHERE manager IS NULL";
    const auto query = distinct ? engine.Union(seed, step) : engine.UnionAll(seed, step);
    CHECK(query.schema().fields[1].name == "depth");
    const auto rows = Run(query);
    CHECK(Sorted(rows) == expected);
    // A round's rows follow those of the round before.
    CHECK(std::ranges::is_sorted(rows, {}, [](const auto& row) { return *row[1]; }));
  }
  engine.CheckIdle();
}

void TestUnionEndsOnCycles(std::size_t workers) {
  Engine engine(workers);
  engine.Add("edges", {"a", "b"}, {{1, 2}, {2, 3}, {3, 1}, {3, 4}, {4, 4}, {7, 8}});
  const auto reach = engine.Union("SELECT 1::BIGINT AS node", "SELECT b FROM edges JOIN w ON a = node");
  CHECK(Sorted(Run(reach)) == Rows({{1}, {2}, {3}, {4}}));
  engine.CheckIdle();
}

void TestUnionComparesWholeRows(std::size_t workers) {
  Engine engine(workers);
  // NULL equals NULL. A row repeats within the seed, within a round and across rounds.
  engine.Add("s", {"x", "y"}, {{1, {}}, {1, {}}, {{}, {}}, {1, 0}});
  const auto query = engine.Union("SELECT x, y FROM s",
      "SELECT x, y FROM w UNION ALL SELECT x + 1, y FROM w WHERE x < 3 UNION ALL SELECT x + 1, y FROM w WHERE x < 3");
  CHECK(Sorted(Run(query)) == Rows({{{}, {}}, {1, {}}, {1, 0}, {2, {}}, {2, 0}, {3, {}}, {3, 0}}));
  const auto all = engine.UnionAll("SELECT x, y FROM s", "SELECT x + 1, y FROM w WHERE x < 2");
  CHECK(Sorted(Run(all)) == Rows({{{}, {}}, {1, {}}, {1, {}}, {1, 0}, {2, {}}, {2, {}}, {2, 0}}));
  engine.CheckIdle();
}

void TestStringKeys(std::size_t workers) {
  Engine engine(workers);
  const auto query = engine.Union("SELECT 'a' AS s, 1.50::DECIMAL(30, 2) AS d",
                                  "SELECT CASE WHEN length(s) < 40 THEN s || 'a' ELSE s END, d FROM w");
  Rows expected;
  for (int64_t i = 1; i <= 40; ++i) expected.push_back({i});
  CHECK(Run(engine.session.Sql("SELECT length(s)::BIGINT FROM r WHERE d = 1.5", {{"r", query}})) == expected);
  engine.CheckIdle();
}

// UNION compares values of every type, and the rows of a round keep them.
void TestTypes(std::size_t workers) {
  Engine engine(workers);
  const auto count = [&](const std::string& values, const std::string& step, const std::string& outer) {
    return Run(engine.session.Sql(outer, {{"r", engine.Union("SELECT v FROM (VALUES " + values + ") x(v)", step)}}));
  };
  CHECK(count("(0.0::DOUBLE), (-0.0::DOUBLE), ('nan'::DOUBLE), (NULL)", "SELECT CASE WHEN v = 0 THEN -v ELSE v END FROM w",
              "SELECT count(*), count(v) FROM r") == Rows({{3, 2}}));
  CHECK(count("(true)", "SELECT NOT v FROM w", "SELECT count(*), count(v) FROM r") == Rows({{2, 2}}));
  CHECK(count("(DATE '2024-02-28')", "SELECT CAST(v + INTERVAL 1 DAY AS DATE) FROM w WHERE v < DATE '2024-03-02'",
              "SELECT count(*), day(max(v))::BIGINT FROM r") == Rows({{4, 2}}));
  CHECK(count("(CAST('12345678901234567890.25' AS DECIMAL(30, 2))), (NULL)",
              "SELECT CAST(v + 1 AS DECIMAL(30, 2)) FROM w WHERE v < CAST('12345678901234567892' AS DECIMAL(30, 2))",
              "SELECT count(*), count(v) FROM r") == Rows({{4, 3}}));
  engine.Add("one", {"n"}, {{1}});
  const auto nested = engine.UnionAll("SELECT struct_pack(f := n) AS s FROM one",
                                      "SELECT struct_pack(f := s.f + 1) FROM w WHERE s.f < 4");
  CHECK(Run(engine.session.Sql("SELECT s.f FROM r", {{"r", nested}})) == Rows({{1}, {2}, {3}, {4}}));
  engine.CheckIdle();
}

void TestEmptySeedRunsTheStepOnce(std::size_t workers) {
  Engine engine(workers);
  for (const bool distinct : {false, true}) {
    const auto seed = "SELECT 1::BIGINT AS n WHERE false";
    const auto counted = "SELECT count(*) AS n FROM w HAVING count(*) = 0";
    CHECK(Run(distinct ? engine.Union(seed, counted) : engine.UnionAll(seed, counted)) == Rows({{0}}));
    const auto plain = "SELECT n + 1 FROM w";
    CHECK(Run(distinct ? engine.Union(seed, plain) : engine.UnionAll(seed, plain)).empty());
  }
  engine.CheckIdle();
}

void TestStepsThatReadTheRoundTwice(std::size_t workers) {
  Engine engine(workers);
  // Pairs of the round before: 1, then 1 + 1, then 2 + 2.
  CHECK(Run(engine.UnionAll("SELECT 1::BIGINT AS n",
                            "SELECT a.n + b.n FROM w a JOIN w b ON a.n = b.n WHERE a.n < 100")) ==
        Rows({{1}, {2}, {4}, {8}, {16}, {32}, {64}, {128}}));
  // An outer join, and an aggregate over the whole round.
  engine.Add("next", {"a", "b"}, {{1, 2}, {1, 3}, {3, 5}});
  CHECK(Sorted(Run(engine.UnionAll("SELECT 1::BIGINT AS n",
                                   "SELECT b FROM w LEFT JOIN next ON a = n WHERE n IS NOT NULL"))) ==
        Rows({{{}}, {{}}, {1}, {2}, {3}, {5}}));
  CHECK(Run(engine.UnionAll("SELECT x AS n FROM (VALUES (1::BIGINT), (2), (3)) v(x)",
                            "SELECT sum(n)::BIGINT FROM w HAVING count(*) > 1")) == Rows({{1}, {2}, {3}, {6}}));
  engine.CheckIdle();
}

// Both readers of s get the rows of one run in each round: LIMIT could give each its own.
void TestPartOfAStepThatIsReadTwice(std::size_t workers) {
  Engine engine(workers);
  CHECK(Run(engine.UnionAll("SELECT 1::BIGINT AS n",
      "WITH s AS (SELECT n FROM w LIMIT 1) SELECT a.n + b.n FROM s a JOIN s b ON a.n = b.n WHERE a.n < 100")) ==
        Rows({{1}, {2}, {4}, {8}, {16}, {32}, {64}, {128}}));
  CHECK(Sorted(Run(engine.Union("SELECT 1::BIGINT AS n",
      "WITH s AS (SELECT count(*) AS c, max(n) AS m FROM w) SELECT a.c + b.m FROM s a JOIN s b ON a.c = b.c WHERE a.m < 9 "
      "UNION ALL SELECT m FROM s"))) == Rows({{1}, {2}, {3}, {4}, {5}, {6}, {7}, {8}, {9}}));
  engine.CheckIdle();
}

// Rounds of several batches, compared with the same walk done here.
void TestLargeRounds(std::size_t workers) {
  Engine engine(workers);
  constexpr int64_t nodes = 50000;
  const auto next = [](int64_t n, int64_t k) { return (n * 7 + k * 13 + 1) % nodes; };
  std::vector<bool> seen(nodes);
  std::vector<int64_t> round{0};
  seen[0] = true;
  int64_t expected = 1, sum = 0;
  while (!round.empty()) {
    std::vector<int64_t> added;
    for (const auto n : round)
      for (int64_t k = 0; k < 4; ++k)
        if (const auto to = next(n, k); !seen[to]) {
          seen[to] = true;
          added.push_back(to);
          sum += to;
          ++expected;
        }
    round = std::move(added);
  }
  const auto reach = engine.Union("SELECT 0::BIGINT AS n",
      "SELECT (n * 7 + k * 13 + 1) % 50000 FROM w CROSS JOIN (VALUES (0::BIGINT), (1), (2), (3)) v(k)");
  CHECK(Run(engine.session.Sql("SELECT count(*), sum(n)::BIGINT, count(DISTINCT n) FROM r", {{"r", reach}})) ==
        Rows({{expected, sum, expected}}));
  const auto doubled = engine.UnionAll("SELECT 0::BIGINT AS n",
                                       "SELECT n * 2 + k FROM w CROSS JOIN (VALUES (1::BIGINT), (2)) v(k) WHERE n < 65535");
  CHECK(Run(engine.session.Sql("SELECT count(*), sum(n)::BIGINT FROM r", {{"r", doubled}})) ==
        Rows({{131071, int64_t{131070} * 131071 / 2}}));
  engine.CheckIdle();
}

const char* const kOne = "SELECT 1::BIGINT AS n";
const char* const kCount = "SELECT n + 1 FROM w";

void TestLimitEndsAnEndlessRecursion(std::size_t workers) {
  Engine engine(workers);
  const auto endless = engine.UnionAll(kOne, kCount);
  CHECK(Run(endless.Limit(4, 2)) == Rows({{3}, {4}, {5}, {6}}));
  CHECK(Run(endless.Limit(0)).empty());
  CHECK(Run(engine.Union(kOne, kCount).Limit(3)) == Rows({{1}, {2}, {3}}));
  // The limit is above a filter, and in one input of a join.
  CHECK(Run(engine.session.Sql("SELECT a.n FROM (SELECT n FROM r WHERE n % 3 = 0 LIMIT 3) a JOIN "
                               "(VALUES (6::BIGINT), (7)) v(x) ON a.n = v.x", {{"r", endless}})) == Rows({{6}}));
  // No round runs for rows that the limit does not need: the third would fail.
  const auto failing = engine.UnionAll(kOne, "SELECT n + CAST(CASE WHEN n < 3 THEN '1' ELSE 'x' END AS BIGINT) FROM w");
  CHECK(Run(failing.Limit(3)) == Rows({{1}, {2}, {3}}));
  CHECK(Run(failing.Select({Col("n").Multiply(Lit(int64_t{10}))}).Limit(3)) == Rows({{10}, {20}, {30}}));
  engine.CheckIdle();
}

void TestCancellation(std::size_t workers) {
  Engine engine(workers);
  // Rounds without end that give no row to the reader.
  const auto silent = engine.session.Sql("SELECT n FROM r WHERE n < 0", {{"r", engine.UnionAll(kOne, kCount)}});
  auto stream = QueryAccess::StartStream(silent);
  auto cancel = QueryAccess::CancelHandle(stream);
  std::thread other([&] { cancel(); });
  Throws(ErrorCode::Cancelled, "", [&] { stream.Next(); });
  other.join();
  // Dropping a stream drains it.
  { auto dropped = QueryAccess::StartStream(silent); }
  CHECK(engine.Sql(kOne).Collect().num_rows() == 1);
  engine.CheckIdle();
}

// The first step would take hours, or what it keeps for the later ones. It has begun when the query holds
// more memory than its seed needs.
void TestCancellationInsideAStep(std::size_t workers, bool in_kept_part) {
  Engine engine(workers);
  Rows many;
  for (int64_t i = 0; i < 20000; ++i) many.push_back({i});
  engine.Add("t", {"g"}, many);
  const std::string grouped = "(SELECT g, count(*) AS c FROM t GROUP BY g)";
  const std::string joined = grouped + " a CROSS JOIN " + grouped + " b CROSS JOIN t c WHERE a.g * b.g + c.g + a.c + b.c < ";
  const auto query = in_kept_part
      ? engine.UnionAll(kOne, "SELECT n + c FROM w CROSS JOIN (SELECT count(*) AS c FROM " + joined + "1) k")
      : engine.UnionAll(kOne, "SELECT count(*) FROM w CROSS JOIN " + joined + "w.n");
  const auto in_step = [&] {
    while (engine.runtime->stats().working_live_bytes < (512 << 10)) std::this_thread::yield();
  };
  {
    auto stream = QueryAccess::StartStream(query);
    CHECK(stream.Next()->num_rows() == 1);
    in_step();
    QueryAccess::CancelHandle(stream)();
    Throws(ErrorCode::Cancelled, "", [&] { stream.Next(); });
  }
  engine.CheckIdle();
  {
    auto collection = QueryAccess::StartCollect(query);
    in_step();
    collection.Cancel();
    Throws(ErrorCode::Cancelled, "", [&] { collection.Finish(); });
  }
  engine.CheckIdle();
  {
    auto stream = QueryAccess::StartStream(query);
    CHECK(stream.Next()->num_rows() == 1);  // a stream that nobody reads pauses the query
    in_step();
    stream.Close();
  }
  engine.CheckIdle();
}

// Gives its batch `reads` times. The next read blocks until it is asked to stop.
class BlockingSource final : public BatchSource {
 public:
  explicit BlockingSource(Batch batch, int reads = 1) : batch_(std::move(batch)), reads_(reads) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override {
    if (read_++ < reads_) return batch_;
    entered.count_down();
    stop_.wait();
    throw EngineError(ErrorCode::Cancelled, "stopped");
  }
  void RequestCancel() noexcept override {
    if (!cancels++) stop_.count_down();
  }
  std::latch entered{1};
  std::atomic<int> cancels{0};
 private:
  Batch batch_;
  std::latch stop_{1};
  int read_ = 0;
  const int reads_;
};

void TestStopReachesTheSeedsSource(std::size_t workers) {
  Engine engine(workers);
  const auto table = engine.Ints({"n"}, {{1}, {2}});
  const auto recursion = [&](const std::shared_ptr<BatchSource>& source) {
    return QueryAccess::Iterate(engine.session.FromSource(source), engine.Reading(kCount), false);
  };
  {
    auto source = std::make_shared<BlockingSource>(table.batches()[0]);
    auto stream = QueryAccess::StartStream(recursion(source));
    source->entered.wait();
    stream.Close();
    CHECK(source->cancels > 0);
  }
  // The first input of the union meets the limit, often after the second one, the recursion, has begun
  // to read its seed. That read does not end by itself. The join keeps the union from counting the rows.
  for (int run = 0; run < 30; ++run) {
    auto source = std::make_shared<BlockingSource>(table.batches()[0], 0);
    auto seed = engine.session.FromSource(source);
    if (run % 2) seed = seed.Sort({{"n"}}).Filter(Col("n").Greater(Lit(int64_t{0})));
    const auto first = std::make_shared<BatchesSource>(Table::FromBatches(table.schema(),
        {FirstBatch(engine.Ints({"n"}, {{1}})), FirstBatch(engine.Ints({"n"}, {{2}}))}));
    auto stream = engine.session.Sql(
        "SELECT u.n FROM (SELECT n FROM f UNION ALL SELECT n FROM r) u JOIN k ON u.n = k.n LIMIT 2",
        {{"r", QueryAccess::Iterate(seed, engine.Reading(kCount), false)}, {"f", engine.session.FromSource(first)},
         {"k", engine.session.FromTable(table)}}).Stream();
    uint64_t rows = 0;
    while (auto batch = stream.Next()) rows += batch->num_rows();
    CHECK(rows == 2);
  }
  engine.CheckIdle();
}

void TestMemory(std::size_t workers) {
  constexpr uint64_t limit = 8 << 20;
  Engine engine(workers, limit);
  Rows thousand;
  for (int64_t i = 0; i < 1000; ++i) thousand.push_back({i});
  engine.Add("s", {"n"}, thousand);
  const auto endless = engine.UnionAll("SELECT n FROM s", "SELECT n + 1000 FROM w");
  Throws(ErrorCode::ResourceLimit, "", [&] { endless.Collect(); });
  // The set of a UNION counts as well, although the rows themselves go nowhere.
  const auto set = engine.Union("SELECT n FROM s", "SELECT n + 1000 FROM w");
  Throws(ErrorCode::ResourceLimit, "", [&] {
    engine.session.Sql("SELECT count(*) FROM r", {{"r", set}}).Collect();
  });
  // A caller that drops the batches can read more than fits the budget.
  auto stream = endless.Stream();
  uint64_t rows = 0;
  while (rows * sizeof(int64_t) < 2 * limit) rows += stream.Next()->num_rows();
  stream.Close();
  // The caller drops the first of three batches, and its memory is free, although the next round has yet to
  // read those rows.
  const auto batch = FirstBatch(engine.Ints({"n"}, {{1}, {2}}));
  const auto three = engine.session.FromTable(Table::FromBatches(batch.schema(), {batch, batch, batch}));
  auto paused = QueryAccess::Iterate(three, engine.Reading(kCount), false).Stream();
  CHECK(paused.Next()->num_rows() == 2);
  while (engine.runtime->stats().held_bytes) std::this_thread::yield();
  paused.Close();
  CHECK(engine.Sql(kOne).Collect().num_rows() == 1);
  engine.CheckIdle();
}

// Nothing here depends on one run, so each reader stops its own.
void TestEndlessRecursionReadTwice(std::size_t workers) {
  Engine engine(workers, 4 << 20);
  const auto endless = engine.UnionAll(kOne, kCount);
  CHECK(Run(endless.UnionAll(endless).Limit(3)) == Rows({{1}, {2}, {3}}));
  engine.CheckIdle();
}

// Two readers see one run of the recursion, whose seed can be read only once.
void TestReadTwice(std::size_t workers) {
  Engine engine(workers);
  const auto table = engine.Ints({"n"}, {{1}, {2}});
  const auto once = [&] {
    return QueryAccess::Iterate(engine.session.FromSource(std::make_shared<BatchesSource>(table)),
                                engine.Reading("SELECT n + 1 FROM w WHERE n < 4"), false);
  };
  CHECK(ToRows(engine.session.Sql("SELECT count(*) FROM r a JOIN r b ON a.n = b.n", {{"r", once()}}).Collect()) ==
        Rows({{1 + 4 + 4 + 4}}));
  CHECK(Sorted(ToRows(engine.session.Sql("SELECT n FROM r UNION ALL SELECT n FROM r WHERE n = 4",
                                         {{"r", once()}}).Collect())) ==
        Rows({{1}, {2}, {2}, {3}, {3}, {4}, {4}, {4}, {4}}));
  // The seed and another part of the query read the same stream.
  const auto stream = engine.session.FromSource(std::make_shared<BatchesSource>(table));
  const auto recursion = QueryAccess::Iterate(stream, engine.Reading("SELECT n + 1 FROM w WHERE n < 4"), false);
  CHECK(ToRows(engine.session.Sql("SELECT count(*) FROM r JOIN s ON r.n = s.n", {{"r", recursion}, {"s", stream}}).Collect()) ==
        Rows({{1 + 2}}));
  engine.CheckIdle();
}

void TestSeveralRecursions(std::size_t workers) {
  Engine engine(workers);
  const auto to_five = engine.UnionAll(kOne, "SELECT n + 1 FROM w WHERE n < 5");
  const auto evens = engine.Union("SELECT 2::BIGINT AS n", "SELECT n + 2 FROM w WHERE n < 10");
  CHECK(Sorted(Run(engine.session.Sql("SELECT a.n FROM a JOIN b ON a.n = b.n", {{"a", to_five}, {"b", evens}}))) ==
        Rows({{2}, {4}}));
  CHECK(Run(engine.session.Sql("SELECT sum(n)::BIGINT FROM (SELECT n FROM a UNION ALL SELECT n FROM b) u",
                               {{"a", to_five}, {"b", evens}})) == Rows({{15 + 30}}));
  // One recursion seeds another.
  const auto chained = QueryAccess::Iterate(to_five, engine.Reading("SELECT n + 5 FROM w WHERE n < 6"), false);
  CHECK(Run(engine.session.Sql("SELECT count(*), max(n) FROM r", {{"r", chained}})) == Rows({{10, 10}}));
  engine.CheckIdle();
}

// Each round of the outer recursion runs a whole inner one, which reads the outer round's rows.
void TestNestedRecursion(std::size_t workers) {
  Engine engine(workers);
  const auto outer = QueryAccess::Iterate(engine.Sql(kOne), [&](const Query& working) {
    const auto inner = QueryAccess::Iterate(
        engine.session.Sql("SELECT n * 10 AS m, 0::BIGINT AS i FROM o", {{"o", working}}),
        [&](const Query& own) {
          return engine.session.Sql("SELECT w.m + o.n, i + 1 FROM w CROSS JOIN o WHERE i < 2",
                                    {{"w", own}, {"o", working}});
        }, false);
    return engine.session.Sql("SELECT max(m) FROM r HAVING max(m) < 10000", {{"r", inner}});
  }, false);
  // 1, then 10 + 1 + 1, then 120 + 12 + 12, then 1440 + 144 + 144.
  CHECK(Run(outer) == Rows({{1}, {12}, {144}, {1728}}));
  engine.CheckIdle();
}

void TestStepsWithOwnState(std::size_t workers) {
  Engine engine(workers);
  Rows many;
  for (int64_t i = 0; i < 5000; ++i) many.push_back({i % 50, i});
  engine.Add("t", {"g", "v"}, many);
  // A sort with a limit, a window, a grouping and a set operation, all built again in each round.
  CHECK(Run(engine.UnionAll("SELECT 0::BIGINT AS g, 0::BIGINT AS v",
      "SELECT t.g, t.v FROM t JOIN w ON t.v > w.v ORDER BY t.v, t.g LIMIT 1").Limit(5)) ==
        Rows({{0, 0}, {1, 1}, {2, 2}, {3, 3}, {4, 4}}));
  CHECK(Run(engine.UnionAll("SELECT 0::BIGINT AS g, 0::BIGINT AS v",
      "SELECT g, m FROM (SELECT t.g, max(t.v) AS m, row_number() OVER (ORDER BY t.g) AS k FROM t JOIN w "
      "ON t.g = w.g + 1 GROUP BY t.g) x WHERE k = 1 AND g < 4")) ==
        Rows({{0, 0}, {1, 4951}, {2, 4952}, {3, 4953}}));
  CHECK(Sorted(Run(engine.UnionAll("SELECT 0::BIGINT AS v",
      "SELECT v FROM (SELECT v + 1 AS v FROM w UNION ALL SELECT v + 2 FROM w) x EXCEPT "
      "SELECT v FROM t WHERE v % 2 = 0 OR v > 5"))) == Rows({{0}, {1}, {3}, {5}}));
  engine.CheckIdle();
}

void TestErrors() {
  Engine engine(2);
  engine.Add("s", {"n"}, {{1}});
  Throws(ErrorCode::Invalid, "recursive query column type mismatch at n",
         [&] { engine.UnionAll(kOne, "SELECT n::DOUBLE FROM w"); });
  Throws(ErrorCode::Invalid, "same column count", [&] { engine.UnionAll(kOne, "SELECT n, n FROM w"); });
  Throws(ErrorCode::Type, "nested distinct keys are unsupported",
         [&] { engine.Union("SELECT list(n) AS l FROM s", "SELECT l FROM w"); });
  CHECK(engine.UnionAll("SELECT list(n) AS l FROM s", "SELECT l FROM w").Limit(3).Collect().num_rows() == 3);
  Engine another(1);
  Throws(ErrorCode::Invalid, "same session", [&] {
    QueryAccess::Iterate(engine.Sql(kOne), [&](const Query&) { return another.Sql(kOne); }, false);
  });
  std::optional<Query> escaped;
  QueryAccess::Iterate(engine.Sql(kOne), [&](const Query& working) { escaped = working; return working; }, false);
  Throws(ErrorCode::Internal, "outside its step", [&] { escaped->Collect(); });
  // An error in a later round reaches the caller, and the session stays usable.
  Throws(ErrorCode::Invalid, "", [&] {
    engine.UnionAll(kOne, "SELECT CAST(CASE WHEN n < 4 THEN '5' ELSE 'x' END AS BIGINT) FROM w").Collect();
  });
  CHECK(Run(engine.Sql(kOne)) == Rows({{1}}));
  engine.CheckIdle();
}

// Counts how often a host's table is opened, and notes the columns that were asked for and the last source.
struct HostTable {
  HostTable(const Engine& engine, Table rows) {
    query.emplace(engine.session.FromSource(rows.schema(), [this, rows](const ScanRequest& request) {
      ++opened;
      columns = request.columns;
      Schema schema;
      for (const auto c : request.columns) schema.fields.push_back(rows.schema().fields[c]);
      std::vector<std::vector<Cell>> values;
      for (const auto c : request.columns) values.push_back(Values(rows, c));
      auto source = std::make_shared<BatchesSource>(Table::FromBatches(schema, {FixtureBatch(schema, values)}));
      last = source;
      return source;
    }));
  }
  std::optional<Query> query;
  std::weak_ptr<BatchSource> last;
  std::atomic<int> opened{0};
  std::vector<std::size_t> columns;
};

const Rows kEdges{{1, 2, 70}, {2, 3, 71}, {3, 4, 72}, {4, 5, 73}, {2, 6, 74}};

// What does not change from round to round runs once, so a step can read what can be read only once.
void TestStepsThatReadStreams(std::size_t workers) {
  Engine engine(workers);
  const auto table = engine.Ints({"a", "b", "c"}, kEdges);
  const auto walk = [&](const Query& edges, const std::string& step, bool distinct) {
    return QueryAccess::Iterate(engine.Sql(kOne), [&](const Query& working) {
      return engine.session.Sql(step, {{"e", edges}, {"w", working}});
    }, distinct);
  };
  const Rows reached{{1}, {2}, {3}, {4}, {5}, {6}};
  for (const bool distinct : {false, true}) {
    const auto stream = engine.session.FromSource(std::make_shared<BatchesSource>(table));
    CHECK(Sorted(ToRows(walk(stream, "SELECT b FROM e JOIN w ON a = n", distinct).Collect())) == reached);
  }
  // Twice in the step, once under a grouping: one read.
  const auto twice = engine.session.FromSource(std::make_shared<BatchesSource>(table));
  CHECK(Sorted(ToRows(walk(twice, "SELECT e.b FROM e JOIN w ON a = n JOIN (SELECT a, max(b) AS m FROM e GROUP BY a) g "
                                  "ON g.a = e.a AND g.m = e.b", false).Collect())) == Rows({{1}, {2}, {6}}));
  // A host's table is opened once for each execution, for the columns that the step needs.
  HostTable host(engine, table);
  const auto hosted = walk(*host.query, "SELECT b FROM e JOIN w ON a = n WHERE b < 6", true);
  CHECK(Sorted(ToRows(hosted.Collect())) == Rows({{1}, {2}, {3}, {4}, {5}}));
  CHECK(host.opened == 1 && host.columns == std::vector<std::size_t>({0, 1}));
  CHECK(hosted.Collect().num_rows() == 5 && host.opened == 2);
  // The step needs the last two columns, also through a grouping that the query around it reads as well.
  HostTable last(engine, table);
  CHECK(ToRows(walk(*last.query, "SELECT c - 68 FROM e JOIN w ON b = n + 1", false).Collect()) == reached);
  CHECK(last.opened == 1 && last.columns == std::vector<std::size_t>({1, 2}));
  HostTable grouped(engine, table);
  const auto groups = engine.session.Sql("SELECT min(a) AS a, b, max(c) AS c FROM e GROUP BY b", {{"e", *grouped.query}});
  const auto by_group = walk(groups, "SELECT c - 68 FROM e JOIN w ON b = n + 1", false);
  CHECK(ToRows(by_group.Collect()) == reached);
  CHECK(grouped.opened == 1 && grouped.columns == std::vector<std::size_t>({1, 2}));
  CHECK(Sorted(ToRows(engine.session.Sql("SELECT r.n, g.a FROM r JOIN g ON r.n = g.b", {{"r", by_group}, {"g", groups}})
                          .Collect())) == Rows({{2, 1}, {3, 2}, {4, 3}, {5, 4}, {6, 2}}));
  CHECK(grouped.opened == 2 && grouped.columns == std::vector<std::size_t>({0, 1, 2}));
  // One stream in the seed, the step and the query around them.
  HostTable all(engine, table);
  const auto recursion = QueryAccess::Iterate(
      engine.session.Sql("SELECT min(a) AS n FROM e", {{"e", *all.query}}),
      [&](const Query& working) {
        return engine.session.Sql("SELECT b FROM e JOIN w ON a = n", {{"e", *all.query}, {"w", working}});
      }, false);
  CHECK(ToRows(engine.session.Sql("SELECT sum(c)::BIGINT FROM e JOIN r ON e.b = r.n",
                                  {{"e", *all.query}, {"r", recursion}}).Collect()) == Rows({{70 + 71 + 72 + 73 + 74}}));
  CHECK(all.opened == 1);
  engine.CheckIdle();
}

// The inner recursion starts again for each round of the outer one. What changes with neither runs once.
void TestNestedRecursionsThatReadStreams(std::size_t workers) {
  Engine engine(workers);
  HostTable host(engine, engine.Ints({"a", "b", "c"}, kEdges));
  const auto outer = QueryAccess::Iterate(engine.Sql(kOne), [&](const Query& working) {
    const auto inner = QueryAccess::Iterate(engine.session.Sql("SELECT n AS m FROM o WHERE n > 0", {{"o", working}}),
        [&](const Query& own) {
          return engine.session.Sql("SELECT e.b FROM e JOIN w ON e.a = w.m JOIN (SELECT max(n) AS t FROM o) x ON e.b <= x.t + 1",
                                    {{"e", *host.query}, {"w", own}, {"o", working}});
        }, true);
    return engine.session.Sql("SELECT max(m) FROM r HAVING max(m) > (SELECT max(n) FROM o)", {{"r", inner}, {"o", working}});
  }, false);
  CHECK(ToRows(outer.Collect()) == Rows({{1}, {2}, {3}, {4}, {5}}));
  CHECK(host.opened == 1);
  engine.CheckIdle();
}

// Two recursions in each round of another one, which both read the same stream.
void TestTwoRecursionsInARound(std::size_t workers) {
  Engine engine(workers);
  HostTable host(engine, engine.Ints({"a", "b", "c"}, kEdges));
  const auto outer = QueryAccess::Iterate(engine.Sql(kOne), [&](const Query& working) {
    const auto walk = [&](const std::string& step) {
      return QueryAccess::Iterate(engine.session.Sql("SELECT n FROM o", {{"o", working}}), [&](const Query& own) {
        return engine.session.Sql(step, {{"e", *host.query}, {"w", own}});
      }, true);
    };
    return engine.session.Sql("SELECT max(x.n) FROM x JOIN y ON x.n = y.n HAVING max(x.n) > (SELECT max(n) FROM o)",
                              {{"x", walk("SELECT b FROM e JOIN w ON a = n")},
                               {"y", walk("SELECT b FROM e JOIN w ON a = n WHERE b < 6 AND b < n + 2")}, {"o", working}});
  }, false);
  CHECK(ToRows(outer.Collect()) == Rows({{1}, {5}}));
  CHECK(host.opened == 1);
  engine.CheckIdle();
}

// A part that could give other rows when it runs again gives the same ones in each round.
void TestPartsThatDependOnTheOrderOfTheirRows(std::size_t workers) {
  Engine engine(workers);
  std::vector<Batch> batches;
  for (int64_t b = 0; b < 200; ++b) batches.push_back(FirstBatch(engine.Ints({"v"}, {{b}, {b + 1000}})));
  engine.tables.insert_or_assign("t", engine.session.FromTable(Table::FromBatches(batches[0].schema(), batches)));
  for (const std::string part : {"SELECT v FROM t WHERE v % 7 = 3 LIMIT 1", "SELECT any_value(v) AS v FROM t WHERE v % 7 = 3"})
    for (const std::string limit : {"", " LIMIT 1"}) {  // a limit in the step itself, which leaves other parts unkept
      const auto rows = ToRows(engine.UnionAll("SELECT 0::BIGINT AS n, NULL::BIGINT AS v",
          "SELECT n + 1, p.v FROM w CROSS JOIN (" + part + ") p WHERE n < 40" + limit).Collect());
      CHECK(rows.size() == 41);
      for (std::size_t i = 1; i < rows.size(); ++i) CHECK(rows[i][1] && rows[i][1] == rows[1][1]);
    }
  engine.CheckIdle();
}

// Gives its batch once and then fails.
class FailingSource final : public BatchSource {
 public:
  explicit FailingSource(Batch batch) : batch_(std::move(batch)) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override {
    if (std::exchange(read, true)) throw EngineError(ErrorCode::IO, "source failed");
    return batch_;
  }
  void RequestCancel() noexcept override {}
  bool read = false;
 private:
  Batch batch_;
};

// A stream that a recursion keeps is closed with the query, whether a round got to read it or not.
void TestKeptStreamsAreClosed(std::size_t workers) {
  Engine engine(workers);
  const auto table = engine.Ints({"a", "b", "c"}, kEdges);
  HostTable host(engine, table);
  engine.Add("k", {"n"}, {{1}, {2}});
  for (const std::string edges : {"e", "(SELECT a, max(b) AS b FROM e GROUP BY a) g"}) {
    const auto walk = [&](const std::string& seed, const Query& stream) {
      return QueryAccess::Iterate(engine.Sql(seed), [&](const Query& working) {
        return engine.session.Sql("SELECT b FROM " + edges + " JOIN w ON a = n", {{"e", stream}, {"w", working}});
      }, false);
    };
    // The seed meets the limit, so no round runs and the table is not even opened.
    const auto limited = walk(kOne, *host.query).Limit(1);
    int opened = host.opened;
    CHECK(Run(limited) == Rows({{1}}) && host.opened == opened);
    // An empty seed does not end the recursion. One round runs over no rows, and may not need the stream.
    CHECK(walk("SELECT 1::BIGINT AS n WHERE false", *host.query).Collect().num_rows() == 0);
    CHECK(host.opened <= opened + 1 && host.last.expired());
    opened = host.opened;
    CHECK(walk(kOne, *host.query).Collect().num_rows() > 1 && host.opened == opened + 1 && host.last.expired());
    // Here the limit is met further up, before the first round, in it or after it.
    for (int run = 0; run < 20; ++run) {
      CHECK(engine.session.Sql("SELECT r.n FROM r JOIN k ON r.n = k.n LIMIT 1",
                               {{"r", walk(kOne, *host.query)}, {"k", engine.tables.at("k")}}).Collect().num_rows() == 1);
      CHECK(host.last.expired());
      // The same for a stream that exists only once.
      auto source = std::make_shared<BatchesSource>(table);
      const std::weak_ptr<BatchSource> closed = source;
      CHECK(walk(kOne, engine.session.FromSource(std::move(source))).Limit(1).Collect().num_rows() == 1);
      CHECK(closed.expired());
    }
  }
  engine.CheckIdle();
}

// The part that fails is kept, and the query around the recursion needs it as well. It fails while the
// recursion gives out the rows of its seed.
void TestKeptPartFailsBesideTheSeed(std::size_t workers) {
  Engine engine(workers), tight(workers, 4 << 20);
  Rows many;
  for (int64_t i = 0; i < 100000; ++i) many.push_back({i, i + 1});
  engine.Add("many", {"a", "b"}, many);
  tight.Add("many", {"a", "b"}, many);
  const auto edges = FirstBatch(engine.Ints({"a", "b", "c"}, kEdges));
  const std::string seed = "SELECT a AS n FROM many WHERE a < 60000";
  const auto query = [&](const Engine& in, const Query& part) {
    const auto walk = QueryAccess::Iterate(in.Sql(seed), [&](const Query& working) {
      return in.session.Sql("SELECT g.b FROM g JOIN w ON a = n", {{"g", part}, {"w", working}});
    }, false);
    return in.session.Sql("SELECT r.n FROM r JOIN g ON r.n = g.a", {{"r", walk}, {"g", part}});
  };
  const auto fails = [&](ErrorCode code, const std::string& text, const std::function<Query()>& make) {
    Throws(code, text, [&] { make().Collect(); });
    engine.CheckIdle();
    Throws(code, text, [&] { for (auto stream = make().Stream(); stream.Next();) {} });
    engine.CheckIdle();
    tight.CheckIdle();
  };
  for (int run = 0; run < 5; ++run) {
    fails(ErrorCode::IO, "source failed", [&] {
      return query(engine, engine.session.Sql("SELECT a, max(b) AS b FROM e GROUP BY a",
                                              {{"e", engine.session.FromSource(std::make_shared<FailingSource>(edges))}}));
    });
    fails(ErrorCode::Invalid, "division by zero", [&] {
      return query(engine, engine.Sql("SELECT a, max(b // (a - 70000)) AS b FROM many GROUP BY a"));
    });
    fails(ErrorCode::ResourceLimit, "", [&] {
      return query(tight, tight.Sql("SELECT a, max(b) AS b FROM many GROUP BY a"));
    });
  }
  // If the seed fails, that is the error. Nothing asks for the part yet, which would fail in another way.
  const auto source = std::make_shared<FailingSource>(edges);
  const auto stream = engine.session.FromSource(source);
  Throws(ErrorCode::Invalid, "division by zero", [&] {
    QueryAccess::Iterate(engine.Sql("SELECT 7 // (a - 50000) AS n FROM many"), [&](const Query& working) {
      return engine.session.Sql("SELECT e.b FROM e JOIN w ON a = n", {{"e", stream}, {"w", working}});
    }, false).Collect();
  });
  CHECK(!source->read);
  engine.CheckIdle();
}

void TestErrorsInKeptParts(std::size_t workers) {
  Engine engine(workers);
  engine.Add("t", {"a", "b", "c"}, kEdges);
  const auto query = [&](const std::string& edges) {
    const auto source = engine.session.FromSource(
        std::make_shared<FailingSource>(FirstBatch(engine.Ints({"a", "b", "c"}, kEdges))));
    return QueryAccess::Iterate(engine.Sql(kOne), [&](const Query& working) {
      return engine.session.Sql("SELECT g.b FROM (" + edges + ") g JOIN w ON a = n",
                                {{"e", source}, {"t", engine.tables.at("t")}, {"w", working}});
    }, false);
  };
  const std::string text = "SELECT a, max(CAST(CASE WHEN c < 73 THEN '2' ELSE 'x' END AS BIGINT)) AS b FROM t GROUP BY a";
  for (const std::string edges : {"SELECT * FROM e", "SELECT a, max(b) AS b FROM e GROUP BY a"}) {
    Throws(ErrorCode::IO, "source failed", [&] { query(edges).Collect(); });
    Throws(ErrorCode::IO, "source failed", [&] {
      auto stream = query(edges).Stream();
      while (stream.Next()) {}
    });
    // A query that needs only the seed does not fail.
    CHECK(ToRows(query(edges).Limit(1).Collect()) == Rows({{1}}));
  }
  Throws(ErrorCode::Invalid, "", [&] { query(text).Collect(); });
  CHECK(Run(query(text).Limit(1)) == Rows({{1}}));
  CHECK(Run(engine.Sql(kOne)) == Rows({{1}}));
  engine.CheckIdle();
}

// Uses that do not share the recursion run it on their own, each with its own rows for what it keeps.
void TestRecursionWithKeptPartsReadTwice(std::size_t workers) {
  Engine engine(workers);
  engine.Add("t", {"a", "b", "c"}, kEdges);
  const std::string step = "SELECT m FROM w JOIN (SELECT a, max(b) AS m FROM t GROUP BY a) g ON a = n";
  const auto walk = engine.UnionAll(kOne, step);  // 1, 2, 6
  CHECK(Sorted(Run(walk.UnionAll(walk))) == Rows({{1}, {1}, {2}, {2}, {6}, {6}}));
  CHECK(Sorted(Run(walk.Limit(1).UnionAll(walk))) == Rows({{1}, {1}, {2}, {6}}));
  CHECK(Run(engine.session.Sql("SELECT x.n FROM (SELECT n FROM r LIMIT 1) x JOIN r y ON x.n = y.n", {{"r", walk}})) ==
        Rows({{1}}));
  const auto stream = [&] {
    return QueryAccess::Iterate(engine.Sql(kOne), [&, edges = engine.session.FromSource(std::make_shared<BatchesSource>(
        engine.Ints({"a", "b", "c"}, kEdges)))](const Query& working) {
      return engine.session.Sql(step, {{"t", edges}, {"w", working}});
    }, false);
  };
  const auto once = stream(), again = stream(), third = stream();
  CHECK(Sorted(ToRows(once.UnionAll(once).Collect())) == Rows({{1}, {1}, {2}, {2}, {6}, {6}}));
  CHECK(Sorted(ToRows(again.Limit(1).UnionAll(again).Collect())) == Rows({{1}, {1}, {2}, {6}}));
  CHECK(ToRows(engine.session.Sql("SELECT x.n FROM (SELECT n FROM r LIMIT 1) x JOIN r y ON x.n = y.n", {{"r", third}})
                   .Collect()) == Rows({{1}}));
  // The same inside the step of another one.
  const auto outer = QueryAccess::Iterate(engine.Sql(kOne), [&](const Query& working) {
    const auto inner = QueryAccess::Iterate(engine.session.Sql("SELECT n FROM o", {{"o", working}}), engine.Reading(step), false);
    return engine.session.Sql("SELECT max(n) + 0 FROM (SELECT n FROM (SELECT n FROM i LIMIT 1) x UNION ALL SELECT n FROM i) u "
                              "HAVING max(n) > (SELECT max(n) FROM o)", {{"i", inner}, {"o", working}});
  }, false);
  CHECK(Run(outer) == Rows({{1}, {6}}));
  engine.CheckIdle();
}

// What a recursion keeps is free when it ends, not only when the query does.
void TestKeptRowsAreReleased(std::size_t workers) {
  constexpr uint64_t limit = 8 << 20;
  Engine engine(workers, limit);
  Rows many;
  for (int64_t i = 0; i < 60000; ++i) many.push_back({i, i + 30000});
  engine.Add("t", {"a", "b"}, many);
  const auto keeping = [&] {  // more than half of the budget
    return engine.UnionAll("SELECT 5::BIGINT AS n", "SELECT b FROM w JOIN (SELECT a, b, a * 2 AS c, a * 3 AS d, a * 4 AS e FROM t "
                                                    "WHERE a >= 0) g ON a = n AND c + d + e >= 0");
  };
  CHECK(Run(keeping()).size() == 3);
  CHECK(Run(keeping().UnionAll(keeping()).UnionAll(keeping())).size() == 9);
  engine.CheckIdle();
}

// A LIMIT in the step ends a round before it reaches a part that fails.
void TestPartsThatARoundDoesNotReach(std::size_t workers) {
  Engine engine(workers);
  engine.Add("t", {"a", "b", "c"}, kEdges);
  CHECK(Run(engine.UnionAll(kOne, "SELECT n FROM (SELECT w.n FROM w JOIN (SELECT CAST('x' AS BIGINT) AS a FROM t) bad "
                                  "ON w.n = bad.a LIMIT 0) s")) == Rows({{1}}));
  CHECK(Run(engine.UnionAll(kOne, "SELECT n FROM (SELECT n + 1 AS n FROM w WHERE n < 3 UNION ALL "
                                  "SELECT CAST('x' AS BIGINT) FROM t WHERE a > 0) u LIMIT 1").Limit(3)) ==
        Rows({{1}, {2}, {3}}));
  engine.CheckIdle();
}

// The seed meets a limit after a round has begun to read a stream, which would block forever. The step reads
// it twice.
void TestLimitWhileASharedStreamBlocks(std::size_t workers) {
  if (workers == 1) return;  // the caller does not take its row, so this context never begins the round
  Engine engine(workers);
  const auto batch = FirstBatch(engine.Ints({"n"}, {{1}}));
  // Each batch waits in a stage of its own while the caller has only the first one.
  const auto seed = engine.session.FromTable(Table::FromBatches(batch.schema(), {batch, batch, batch}));
  for (int run = 0; run < 20; ++run) {
    const auto source = std::make_shared<BlockingSource>(batch, 0);
    const auto recursion = QueryAccess::Iterate(seed, [&](const Query& working) {
      return engine.session.Sql("SELECT e.n FROM e JOIN w ON e.n = w.n JOIN (SELECT max(n) AS m FROM e) g ON e.n = g.m",
                                {{"e", engine.session.FromSource(source)}, {"w", working}});
    }, false);
    // The join keeps the recursion from knowing the limit.
    auto stream = engine.session.Sql("SELECT r.n FROM r JOIN k ON r.n = k.n LIMIT 3",
                                     {{"r", recursion}, {"k", engine.session.FromTable(engine.Ints({"n"}, {{1}, {2}}))}}).Stream();
    CHECK(stream.Next()->num_rows() == 1);
    source->entered.wait();
    uint64_t rows = 1;
    while (auto more = stream.Next()) rows += more->num_rows();
    CHECK(rows == 3 && source->cancels > 0);
  }
  engine.CheckIdle();
}

// The rows of the seed meet the limit while the recursion waits for a stream that its step needs.
void TestLimitWhileTheStepWaitsForAStream(std::size_t workers) {
  Engine engine(workers);
  const auto table = engine.Ints({"n"}, {{1}, {2}});
  for (int run = 0; run < 20; ++run) {
    const auto source = std::make_shared<BlockingSource>(table.batches()[0], 0);
    const auto recursion = QueryAccess::Iterate(engine.session.FromTable(table), [&](const Query& working) {
      return working.Join(engine.session.FromSource(source), {"n"}, {"n"}, JoinType::LeftSemi);
    }, false);
    auto stream = engine.session.Sql("SELECT r.n FROM r JOIN k ON r.n = k.n LIMIT 2",
                                     {{"r", recursion}, {"k", engine.session.FromTable(table)}}).Stream();
    uint64_t rows = 0;
    while (auto batch = stream.Next()) rows += batch->num_rows();
    CHECK(rows == 2);
  }
  engine.CheckIdle();
}

// A round that ends before it reaches a kept part does not ask for it. This one would block.
void TestRoundsThatNeedNoKeptPart(std::size_t workers) {
  Engine engine(workers);
  const auto table = engine.Ints({"a", "b"}, {{1, 2}, {2, 3}});
  const auto walk = [&](const std::shared_ptr<BlockingSource>& source, const std::string& step) {
    return QueryAccess::Iterate(engine.Sql(kOne), [&](const Query& working) {
      return engine.session.Sql(step, {{"e", engine.session.FromSource(source)}, {"w", working}});
    }, false);
  };
  const auto source = std::make_shared<BlockingSource>(table.batches()[0], 0);
  CHECK(ToRows(walk(source, "SELECT b FROM (SELECT e.b FROM e JOIN w ON a = n LIMIT 0) s").Collect()) == Rows({{1}}));
  CHECK(!source->entered.try_wait());
  // The first part of the union meets the limit of the round, and the limit on the recursion ends that.
  CHECK(ToRows(walk(source, "SELECT n FROM (SELECT n + 1 AS n FROM w UNION ALL SELECT b FROM e JOIN w ON a = n) u LIMIT 1")
                   .Limit(4).Collect()) == Rows({{1}, {2}, {3}, {4}}));
  CHECK(!source->entered.try_wait());
  // Both parts start here. The round ends while the stream blocks, and the last round ends the recursion.
  for (int run = 0; run < 20; ++run) {
    const auto blocked = std::make_shared<BlockingSource>(table.batches()[0], 0);
    CHECK(ToRows(walk(blocked, "SELECT x.n FROM (SELECT w.n + 1 AS n FROM w WHERE n < 4 UNION ALL "
                               "SELECT w.n FROM w JOIN (SELECT b FROM e WHERE b > 0) e ON b < n WHERE n < 0) x LIMIT 1")
                     .Limit(3).Collect()) == Rows({{1}, {2}, {3}}));
  }
  engine.CheckIdle();
}

// The rows that a recursion keeps are free when it ends, although some rounds never read them. Each
// recursion here keeps more than half of the memory, and three of them run one after the other.
void TestRowsThatRoundsDidNotReadAreReleased(std::size_t workers) {
  constexpr uint64_t limit = 8 << 20;
  Engine engine(workers, limit);
  Rows many;
  for (int64_t i = 0; i < 60000; ++i) many.push_back({i, i + 30000});
  engine.Add("t", {"a", "b"}, many);
  const std::string part = "(SELECT a, b, a * 2 AS c, a * 3 AS d, a * 4 AS e FROM t WHERE a >= 0) g";
  // One part of the round gives its row for a while, and then the part that reads the kept rows runs.
  const auto skipping = [&] {
    std::vector<Batch> batches;
    const auto rows = engine.Sql("SELECT a, b, a * 2 AS c, a * 3 AS d, a * 4 AS e FROM t").Collect();
    const auto stream = engine.session.FromSource(std::make_shared<BatchesSource>(rows));
    return QueryAccess::Iterate(engine.Sql(kOne), [&, stream](const Query& working) {
      return engine.session.Sql("SELECT n FROM (SELECT n + 1 AS n FROM w WHERE n < 6 UNION ALL "
                                "SELECT b FROM w JOIN g ON a = n AND c + d + e >= 0 WHERE n >= 6) u LIMIT 1",
                                {{"g", stream}, {"w", working}});
    }, false);
  };
  CHECK(ToRows(skipping().UnionAll(skipping()).UnionAll(skipping()).Collect()).size() == 3 * 8);
  // The recursion inside each round is stopped above a join, before it has asked for the rows or read them.
  const auto stopping = [&] {
    return QueryAccess::Iterate(engine.Sql(kOne), [&](const Query& working) {
      const auto inner = QueryAccess::Iterate(engine.session.Sql("SELECT n FROM o", {{"o", working}}), [&](const Query& own) {
        auto all = engine.tables;
        all.insert_or_assign("w", own);
        return engine.session.Sql("SELECT b FROM w JOIN " + part + " ON a = n AND c + d + e >= 0", all);
      }, false);
      return engine.session.Sql("SELECT n + 1 FROM (SELECT i.n FROM i JOIN o ON i.n >= o.n LIMIT 1) s WHERE n < 40", {{"i", inner}, {"o", working}});
    }, false);
  };
  CHECK(Run(stopping()).size() == 40);
  CHECK(Run(stopping().UnionAll(stopping()).UnionAll(stopping())).size() == 120);
  engine.CheckIdle();
}

void TestExplainAndProfile(std::size_t workers) {
  Engine engine(workers);
  const auto query = engine.UnionAll(kOne, "SELECT n + 1 FROM w WHERE n < 4");
  const auto text = query.Explain();
  CHECK(text.find("recursive union all (") == 0);
  CHECK(text.find("working table") != std::string::npos);
  CHECK(engine.Union(kOne, kCount).Explain().find("recursive union (") == 0);
  const auto result = query.Collect({.profile = true});
  CHECK(result.num_rows() == 4);
  const auto profile = result.profile();
  CHECK(profile.has_value());
  const auto found = std::ranges::find(profile->operators, "RecursiveUnion", &OperatorProfile::name);
  CHECK(found != profile->operators.end());
  CHECK(found->rows_out == 4);
  engine.CheckIdle();
}
}  // namespace

int main() {
  const EndIfStuck watch(std::chrono::seconds(60));
  try {
    // One worker, several of which one runs the small rounds, several in every round, and a number that
    // changes from round to round. Then with memory that the runtime keeps.
    const uint64_t rows = detail::RoundRowsPerContext(), keep = 256 << 20;
    using Setup = std::tuple<std::size_t, uint64_t, uint64_t>;
    for (const auto& [workers, rows_per_context, kept] :
         {Setup{1, rows, 0}, Setup{4, rows, 0}, Setup{4, 1, 0}, Setup{4, 7, 0}, Setup{1, rows, keep}, Setup{4, 7, keep}}) {
      detail::RoundRowsPerContext() = rows_per_context;
      kept_memory = kept;
      RUN(TestHierarchy(workers));
      RUN(TestUnionEndsOnCycles(workers));
      RUN(TestUnionComparesWholeRows(workers));
      RUN(TestStringKeys(workers));
      RUN(TestTypes(workers));
      RUN(TestEmptySeedRunsTheStepOnce(workers));
      RUN(TestStepsThatReadTheRoundTwice(workers));
      RUN(TestPartOfAStepThatIsReadTwice(workers));
      RUN(TestLargeRounds(workers));
      RUN(TestLimitEndsAnEndlessRecursion(workers));
      RUN(TestCancellation(workers));
      RUN(TestCancellationInsideAStep(workers, false));
      RUN(TestCancellationInsideAStep(workers, true));
      RUN(TestStopReachesTheSeedsSource(workers));
      RUN(TestMemory(workers));
      RUN(TestEndlessRecursionReadTwice(workers));
      RUN(TestReadTwice(workers));
      RUN(TestSeveralRecursions(workers));
      RUN(TestNestedRecursion(workers));
      RUN(TestStepsWithOwnState(workers));
      RUN(TestStepsThatReadStreams(workers));
      RUN(TestNestedRecursionsThatReadStreams(workers));
      RUN(TestTwoRecursionsInARound(workers));
      RUN(TestPartsThatDependOnTheOrderOfTheirRows(workers));
      RUN(TestErrorsInKeptParts(workers));
      RUN(TestKeptStreamsAreClosed(workers));
      RUN(TestKeptPartFailsBesideTheSeed(workers));
      RUN(TestLimitWhileTheStepWaitsForAStream(workers));
      RUN(TestRecursionWithKeptPartsReadTwice(workers));
      RUN(TestKeptRowsAreReleased(workers));
      RUN(TestPartsThatARoundDoesNotReach(workers));
      RUN(TestLimitWhileASharedStreamBlocks(workers));
      RUN(TestRoundsThatNeedNoKeptPart(workers));
      RUN(TestRowsThatRoundsDidNotReadAreReleased(workers));
      RUN(TestExplainAndProfile(workers));
    }
    RUN(TestErrors());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
  return 0;
}
