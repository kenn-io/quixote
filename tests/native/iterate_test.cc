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
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "batches_source.h"
#include "iterate.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/profile.h"
#include "quixote/query.h"
#include "runtime_factory.h"

using namespace quixote;
using detail::QueryAccess;

namespace {
using Rows = std::vector<std::vector<Cell>>;

struct Engine {
  explicit Engine(std::size_t workers, uint64_t memory_limit = 64 << 20)
      : runtime(MakeTestRuntime({.cpu_threads = workers, .io_threads = 2, .memory_limit = 256 << 20})),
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

// The first step would take hours. It has begun when the query holds more memory than its seed needs.
void TestCancellationInsideAStep(std::size_t workers) {
  Engine engine(workers);
  Rows many;
  for (int64_t i = 0; i < 20000; ++i) many.push_back({i});
  engine.Add("t", {"g"}, many);
  const std::string grouped = "(SELECT g, count(*) AS c FROM t GROUP BY g)";
  const auto query = engine.UnionAll(kOne, "SELECT count(*) FROM w CROSS JOIN " + grouped + " a CROSS JOIN " + grouped +
                                               " b CROSS JOIN t c WHERE a.g * b.g + c.g + a.c + b.c < w.n");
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
        {engine.Ints({"n"}, {{1}}).batches()[0], engine.Ints({"n"}, {{2}}).batches()[0]}));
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
  const auto batch = engine.Ints({"n"}, {{1}, {2}}).batches()[0];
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
  const auto source = std::make_shared<BatchesSource>(engine.Ints({"n"}, {{1}}));
  Throws(ErrorCode::NotImplemented, "stream", [&] {
    QueryAccess::Iterate(engine.Sql(kOne), [&](const Query& working) {
      return working.Join(engine.session.FromSource(source), {"n"}, {"n"}, JoinType::LeftSemi);
    }, false);
  });
  const auto hosted = engine.session.FromSource(engine.tables.at("s").schema(), [&](const ScanRequest&) {
    return std::make_shared<BatchesSource>(engine.Ints({"n"}, {{1}}));
  });
  Throws(ErrorCode::NotImplemented, "stream", [&] {
    QueryAccess::Iterate(engine.Sql(kOne), [&](const Query& working) {
      return working.Join(hosted, {"n"}, {"n"}, JoinType::LeftSemi);
    }, false);
  });
  CHECK(Run(QueryAccess::Iterate(hosted, engine.Reading("SELECT n + 1 FROM w WHERE n < 3"), false)) ==
        Rows({{1}, {2}, {3}}));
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
  try {
    // One worker, several of which one runs the small rounds, several in every round, and a number that
    // changes from round to round.
    const uint64_t rows = detail::RoundRowsPerContext();
    using Setup = std::pair<std::size_t, uint64_t>;
    for (const auto& [workers, rows_per_context] : {Setup{1, rows}, Setup{4, rows}, Setup{4, 1}, Setup{4, 7}}) {
      detail::RoundRowsPerContext() = rows_per_context;
      TestHierarchy(workers);
      TestUnionEndsOnCycles(workers);
      TestUnionComparesWholeRows(workers);
      TestStringKeys(workers);
      TestTypes(workers);
      TestEmptySeedRunsTheStepOnce(workers);
      TestStepsThatReadTheRoundTwice(workers);
      TestPartOfAStepThatIsReadTwice(workers);
      TestLargeRounds(workers);
      TestLimitEndsAnEndlessRecursion(workers);
      TestCancellation(workers);
      TestCancellationInsideAStep(workers);
      TestStopReachesTheSeedsSource(workers);
      TestMemory(workers);
      TestEndlessRecursionReadTwice(workers);
      TestReadTwice(workers);
      TestSeveralRecursions(workers);
      TestNestedRecursion(workers);
      TestStepsWithOwnState(workers);
      TestExplainAndProfile(workers);
    }
    TestErrors();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
  return 0;
}
