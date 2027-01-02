// SPDX-License-Identifier: MIT
// Session::RegisterFunction: SQL calls a function that the host evaluates.
//
// The host function here does what the built-in abs() does. So a statement with `@(`
// for the function name can run both ways: an accepted one must give the same answer
// with either, and a refused one must be valid with abs(), or its error proves nothing.
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <semaphore>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "batches_source.h"
#include "host_function.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/interchange.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "runtime.h"
#include "sql/ast.h"
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#endif

using namespace quixote;

namespace {
using Cells = std::vector<Cell>;
using Rows = std::vector<Cells>;
using OpenEvaluator = std::function<std::shared_ptr<FunctionEvaluator>(const CallRequest&)>;

const Schema kInput{{{"id", Type::Int64, false, {}}, {"x", Type::Int64, true, {}}, {"g", Type::Int64, false, {}}}, {}};
const Schema kResult{{{"result", Type::Int64, true, {}}}, {}};
// What the host gets when it sees column x of every row of the table t, sorted.
const Cells kEveryX{{}, -5, -2, 0, 3, 3};
const Schema kStepInput{{{"x", Type::Int64, true, {}}}, {}};

// The host's side: what it was asked, over all executions.
struct Host {
  std::atomic<int> opens{0};
  std::mutex mutex;
  Cells seen;

  Cells TakeSeen() {
    std::lock_guard lock(mutex);
    std::ranges::sort(seen);
    return std::exchange(seen, {});
  }
};

// An evaluator that a test writes in place. `cancelled` opens when Quixote asks it to stop.
class Scripted : public FunctionEvaluator {
 public:
  using Body = std::function<Batch(const Batch&)>;
  explicit Scripted(Body body, std::latch* cancelled = nullptr) : body_(std::move(body)), cancelled_(cancelled) {}
  Batch Evaluate(const Batch& arguments) override { return body_(arguments); }
  void RequestCancel() noexcept override {
    if (cancelled_) cancelled_->count_down();
  }

 private:
  Body body_;
  std::latch* cancelled_;
};

Cells Argument(const Batch& arguments, std::size_t column = 0) {
  return Values(Table::FromBatches(arguments.schema(), {arguments}), column);
}
[[noreturn]] void Stop() { throw EngineError(ErrorCode::Cancelled, "stopped"); }

class AbsEvaluator : public FunctionEvaluator {
 public:
  explicit AbsEvaluator(Host& host) : host_(host) { ++host_.opens; }
  Batch Evaluate(const Batch& arguments) override {
    if (busy_.exchange(true)) throw std::runtime_error("two calls at once on one evaluator");
    if (arguments.num_rows() < 1 || arguments.num_rows() > 32768) throw std::runtime_error("bad batch size");
    if (arguments.schema().fields.size() != 1 || arguments.schema().fields[0].type != Type::Int64)
      throw std::runtime_error("bad arguments");
    auto values = Values(Table::FromBatches(arguments.schema(), {arguments}));
    {
      std::lock_guard lock(host_.mutex);
      host_.seen.insert(host_.seen.end(), values.begin(), values.end());
    }
    for (auto& value : values)
      if (value) value = std::abs(*value);
    busy_ = false;
    return FixtureBatch(kResult, {values});
  }
  void RequestCancel() noexcept override {}

 private:
  Host& host_;
  std::atomic<bool> busy_{false};
};

std::string With(std::string sql, const std::string& function) {
  for (std::size_t at; (at = sql.find("@(")) != std::string::npos;) sql.replace(at, 1, function);
  return sql;
}
std::string Builtin(const std::string& sql) { return With(sql, "abs"); }
std::string Hosted(const std::string& sql) { return With(sql, "acme_abs"); }

Rows Read(const Table& table, bool ordered) {
  Rows rows(table.num_rows());
  for (std::size_t c = 0; c < table.schema().fields.size(); ++c) {
    const auto& type = table.schema().fields[c].type;
    if (type != Type::Int64 && type != Type::Float64 && type != Type::Boolean && type.id() != TypeId::Decimal128)
      throw std::runtime_error("the fixture cannot read " + type.ToString());
    const auto values = Values(table, c);
    for (std::size_t r = 0; r < rows.size(); ++r) rows[r].push_back(values[r]);
  }
  if (!ordered) std::ranges::sort(rows);
  return rows;
}

// `t` is registered and spread over three batches, one of them empty. `m` is a stored
// copy, which statements can change and persistent views can read.
struct Fixture {
  Host host;
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({4, 2, 64 << 20});
  Session session{runtime, 16 << 20};
  Table rows = Table::FromBatches(kInput, {
      FixtureBatch(kInput, {{1, 2}, {-5, 3}, {1, 1}}), FixtureBatch(kInput, {{}, {}, {}}),
      FixtureBatch(kInput, {{3, 4, 5, 6}, {{}, -2, 3, 0}, {2, 2, 2, 1}})});
  Fixture() {
    session.RegisterTable("t", rows);
    session.Execute("CREATE TABLE m AS SELECT * FROM t");
    session.Execute("CREATE TABLE p AS SELECT id, struct_pack(x := x, g := g) AS s FROM t");
    session.RegisterFunction("acme_abs", {{Type::Int64}, Type::Int64, open()});
  }
  OpenEvaluator open() {
    return [this](const CallRequest&) { return std::make_shared<AbsEvaluator>(host); };
  }
  Rows Run(const std::string& sql, bool ordered = false) { return Read(session.Sql(sql).Collect(), ordered); }
};

template <class F>
EngineError Fails(F run) {
  try { run(); }
  catch (const EngineError& error) { return error; }
  throw std::runtime_error("expected an error");
}
bool Has(const std::string& text, std::string_view part) { return text.find(part) != std::string::npos; }

// Runs `check` for each case and names the statement that failed.
template <class Case, class Check>
void ForEach(const std::vector<Case>& cases, Check check) {
  std::string failures;
  for (const auto& c : cases) {
    try { check(c); }
    catch (const std::exception& error) { failures += "\n  " + std::string(c.sql) + "\n    " + error.what(); }
  }
  if (!failures.empty()) throw std::runtime_error(failures);
}

struct Accepted {
  const char* sql;
  Cells seen;  // The arguments of all calls, sorted.
  bool ordered = false;
};
const std::vector<Accepted> kAccepted{
    // The rows that pass FROM and WHERE of the same SELECT, each once.
    {"SELECT id, @(x) FROM t", kEveryX},
    {"SELECT @(x) FROM t WHERE id > 3", {-2, 0, 3}},
    {"SELECT a.id, @(b.x) FROM t a JOIN t b ON a.id < b.g", {{}, -2, 3}},
    {"SELECT * FROM (SELECT id, @(x) AS s FROM t) WHERE s > 2 AND id < 3", kEveryX},
    // A condition above an outer join moves to its tables, but not below the calls in one.
    {"SELECT a.s, b.id FROM (SELECT id, @(x) AS s FROM t) a LEFT JOIN t b ON a.id = b.id WHERE b.id > 2 AND a.s > 1", kEveryX},
    {"SELECT a.s, b.id FROM (SELECT id, @(x) AS s FROM t) a FULL JOIN t b ON a.id = b.g AND a.s > 1 WHERE a.id > 1", kEveryX},
    {"SELECT @(x) FROM t UNION ALL SELECT @(x) FROM t WHERE id = 1", {{}, -5, -5, -2, 0, 3, 3}},
    {"SELECT @(CAST(2 AS BIGINT)) FROM t WHERE id < 3", {2, 2}},
    // The part of a LATERAL subquery that reads nothing of the other row runs once, also if a condition above asks for the result.
    {"SELECT a.id, l.s FROM t a CROSS JOIN LATERAL (SELECT b.x AS s FROM t b WHERE b.id < a.id UNION ALL SELECT @(CAST(-1 AS BIGINT)) FROM t b WHERE b.id < 3) l WHERE l.s = 1", {-1, -1}},
    {"SELECT a.id, l.s FROM t a CROSS JOIN LATERAL (SELECT @(CAST(-1 AS BIGINT)) AS s FROM t b WHERE b.id < 3) l WHERE l.s = 1", {-1, -1}},
    {"SELECT @(CAST(-7 AS BIGINT))", {-7}},
    // Inside expressions, aggregates and window functions.
    {"SELECT id, @(x) + 1 > 3 OR id = 1 FROM t", kEveryX},
    {"SELECT sum(@(x)), count(@(x)) FROM t", kEveryX},
    // A column that is a bare NULL is a column all the same, and not a constant.
    {"SELECT sum(@(h)), count(*) FROM (SELECT NULL AS h UNION ALL SELECT NULL) q", {{}, {}}},
    {"SELECT sum(@(coalesce(h, id))), count(*) FROM (SELECT id, NULL AS h FROM t WHERE id < 3) q", {1, 2}},
    {"SELECT sum(@(CASE WHEN h IS NULL THEN CAST(-4 AS BIGINT) END)), count(*) FROM (SELECT NULL AS h) q", {-4}},
    {"SELECT g, avg(@(x)) FROM t GROUP BY g", kEveryX},
    {"SELECT sum(@(x)) + sum(x) FILTER (WHERE id > 3) FROM t", kEveryX},
    {"SELECT id, sum(@(x)) OVER (ORDER BY id) FROM t", kEveryX},
    // Fields of a struct, for the call and beside it, which come from below other steps.
    {"SELECT s.g, @(s.x) FROM p", kEveryX},
    {"SELECT id, s.g, n FROM (SELECT *, @(s.x) AS n FROM p) v WHERE n > 1 OR s.x IS NULL", kEveryX},
    {"SELECT v.s.g, @(v.s.x) + w.s.g FROM (SELECT * FROM p ORDER BY id LIMIT 6) v JOIN p w ON v.id = w.id", kEveryX},
    // A call inside a call sees the results of the inner one. Equal calls run once.
    {"SELECT @(@(x) - 4) FROM t", {{}, {}, -5, -4, -2, -2, -1, -1, 0, 1, 3, 3}},
    {"SELECT @(x) * @(x) - @(t.x) FROM t", kEveryX},
    {"SELECT @(x), @(-x) FROM t", {{}, {}, -5, -3, -3, -2, 0, 0, 2, 3, 3, 5}},
    // A call of an aggregate runs after the grouping, once for each group that HAVING leaves.
    {"SELECT g, @(sum(x)) FROM t GROUP BY g", {-2, 1}},
    {"SELECT @(min(x)) FROM t", {-5}},
    {"SELECT @(sum(x)) FROM t WHERE id > 9", {{}}},
    {"SELECT @(sum(x) - g) + g FROM t GROUP BY g", {-3, -1}},
    {"SELECT @(min(x)), @(min(x)) + 1 FROM t", {-5}},
    {"SELECT g, @(min(x)) AS s FROM t GROUP BY g HAVING min(x) < -3 ORDER BY s", {-5}, true},
    {"SELECT g, @(min(x)) FROM t GROUP BY g ORDER BY @(min(x))", {-5, -2}, true},
    {"SELECT @(count(*)), rank() OVER (ORDER BY g) FROM t GROUP BY g", {3, 3}},
    {"SELECT g, @(sum(x)) AS s FROM t GROUP BY g ORDER BY s + 1", {-2, 1}, true},
    {"SELECT g, @(sum(x + (SELECT 0))) AS s FROM t GROUP BY g ORDER BY s + 1", {-2, 1}, true},
    {"SELECT @(sum(x + (SELECT 0))) AS s, CASE WHEN g = 1 THEN s END FROM t GROUP BY g", {-2, 1}},
    {"SELECT (SELECT 1) AS n, @(max(n)) AS s, rank() OVER (PARTITION BY s ORDER BY CASE WHEN n = 1 THEN s END) FROM t GROUP BY n", {1}},
    // Aggregates and calls that differ only in the case of a field name are two.
    {"SELECT @(length(typeof({'a': max(x)}::STRUCT(a INT))) + CAST(typeof({'a': max(x)}::STRUCT(a INT)) = 'STRUCT(a INTEGER)' AS INTEGER)) AS lower, "
     "@(length(typeof({'a': max(x)}::STRUCT(A INT))) + CAST(typeof({'a': max(x)}::STRUCT(A INT)) = 'STRUCT(a INTEGER)' AS INTEGER)) AS upper FROM t", {17, 18}},
    {"SELECT (SELECT 1) AS n, @(count(*) FILTER (WHERE typeof({'a': n}::STRUCT(a INT)) = 'STRUCT(a INTEGER)')) AS lower, "
     "@(count(*) FILTER (WHERE typeof({'a': n}::STRUCT(A INT)) = 'STRUCT(a INTEGER)')) AS upper FROM t", {0, 6}},
    {"SELECT DISTINCT ON (s % 2) g, @(min(x)) AS s FROM t GROUP BY g ORDER BY s, g", {-5, -2}, true},
    {"SELECT g, @(sum(x)) AS s, row_number() OVER (ORDER BY s) AS n FROM t GROUP BY g QUALIFY n = 2", {-2, 1}},
    {"SELECT DISTINCT @(count(*)) FROM t GROUP BY g", {3, 3}},
    {"SELECT g % 2, id % 2, @(sum(x)) FROM t GROUP BY ROLLUP (g % 2, id % 2)", {-5, -2, -2, -1, 1, 3, 3}},
    {"SELECT @(@(min(x)) - 4) FROM t GROUP BY g", {-5, -2, -2, 1}},
    {"SELECT @(max(x)), (SELECT max(id) FROM t) FROM t GROUP BY g", {3, 3}},
    // The aggregate can take a call that runs for each row.
    {"SELECT @(sum(@(x))) FROM t", {{}, -5, -2, 0, 3, 3, 13}},
    // Other clauses reach the call through its alias or position, and the item can use
    // an earlier alias.
    {"SELECT @(x) AS s, count(*) FROM t GROUP BY s", kEveryX},
    {"SELECT @(x) AS s, count(*) FROM t GROUP BY 1", kEveryX},
    {"SELECT @(x) AS s, count(*) FROM t GROUP BY ALL", kEveryX},
    {"SELECT @(x) AS s, count(*) FROM t GROUP BY s HAVING s > 2", kEveryX},
    {"SELECT id, @(x) AS s FROM t ORDER BY s + id DESC, id", kEveryX, true},
    {"SELECT id, @(x) FROM t ORDER BY 2, id", kEveryX, true},
    // GROUP BY and ORDER BY can also repeat the whole item.
    {"SELECT @(x), count(*) FROM t GROUP BY @(x)", kEveryX},
    {"SELECT @(x) + 1, count(*) FROM t GROUP BY @(t.x) + 1", kEveryX},
    {"SELECT id, @(x) FROM t ORDER BY @(x), id", kEveryX, true},
    {"SELECT @(x), count(*) FROM t GROUP BY @(x) ORDER BY @(x) DESC", kEveryX, true},
    {"SELECT DISTINCT @(x) FROM t", kEveryX},
    {"SELECT DISTINCT ON (s) @(x) AS s, id FROM t ORDER BY s, id", kEveryX, true},
    {"SELECT id, @(x) AS s FROM t QUALIFY s > 2 AND row_number() OVER (ORDER BY id) < 3", kEveryX},
    {"SELECT x AS y, @(y) FROM t", kEveryX},
    {"SELECT @(x) AS s, s + 1 FROM t", kEveryX},
    {"SELECT @(x) AS s, @(s + 1) FROM t ORDER BY @(s + 1)", {{}, {}, -5, -2, 0, 1, 3, 3, 3, 4, 4, 6}, true},
    // OVER too, where a call of its own is refused.
    {"SELECT id, @(x) AS s, row_number() OVER (ORDER BY s, id) FROM t", kEveryX},
    {"SELECT id, @(x) AS s, sum(id) OVER (PARTITION BY s) FROM t", kEveryX},
    {"SELECT id, @(x) AS s, row_number() OVER w FROM t WINDOW w AS (ORDER BY s DESC, id)", kEveryX},
    // Conditional forms that need the call for every row.
    {"SELECT coalesce(@(x), id) FROM t", kEveryX},
    {"SELECT CASE WHEN @(x) > 2 THEN @(x) ELSE id END FROM t", kEveryX},
    {"SELECT CASE @(x) WHEN 3 THEN id ELSE g END FROM t", kEveryX},
    {"SELECT if(@(x) > 2, id, g) FROM t", kEveryX},
    {"SELECT nullif(id, @(x)) FROM t", kEveryX},
    {"SELECT count(*) FILTER (WHERE @(x) > 2) FROM t", kEveryX},
    {"SELECT CASE WHEN id > 3 THEN @(x) END, @(x) FROM t", kEveryX},
    {"SELECT CASE WHEN id > 3 THEN @(@(x)) END, @(@(x)) FROM t", {{}, {}, -5, -2, 0, 0, 2, 3, 3, 3, 3, 5}},
    // Subqueries that do not read the outer query. A plan that reads one several times
    // must not call the host again.
    {"SELECT id, (SELECT max(@(x)) FROM t) FROM t WHERE id < 3", kEveryX},
    {"SELECT id FROM t WHERE id IN (SELECT @(x) FROM t)", kEveryX},
    {"WITH c AS (SELECT id, @(x) AS s FROM t) SELECT a.s FROM c a JOIN c b ON a.id = b.id", kEveryX},
    {"WITH c AS (SELECT @(x) AS s FROM t) SELECT s FROM c UNION ALL SELECT s + 1 FROM c", kEveryX},
    {"SELECT g, id % 2, sum(@(x)) FROM t GROUP BY ROLLUP (g, id % 2)", kEveryX},
    {"SELECT g, sum(@(x)) FROM t GROUP BY GROUPING SETS ((g), ())", kEveryX},
    // ORDER BY with LIMIT needs a subquery to spare the other rows.
    {"SELECT @(x) FROM t ORDER BY id LIMIT 2", kEveryX, true},
    {"SELECT @(x) FROM (SELECT x FROM t ORDER BY id LIMIT 2)", {-5, 3}},
};
void AcceptedCallsSeeEachRowOnce() {
  ForEach(kAccepted, [](const Accepted& c) {
    Fixture f;
    const auto expected = f.Run(Builtin(c.sql), c.ordered);
    CHECK(f.host.opens == 0);
    CHECK(f.Run(Hosted(c.sql), c.ordered) == expected);
    CHECK(f.host.TakeSeen() == c.seen);
  });
}

void APlainLimitSendsOnlyItsRows() {
  Fixture f;
  CHECK(f.Run("SELECT acme_abs(x) FROM t LIMIT 2").size() == 2);
  CHECK(f.host.TakeSeen().size() == 2);
  CHECK(f.Run("SELECT id, acme_abs(x) + 1 FROM t WHERE id > 1 LIMIT 3").size() == 3);
  CHECK(f.host.TakeSeen().size() == 3);
  CHECK(f.Run("SELECT acme_abs(x) FROM t LIMIT 1").size() == 1);
  CHECK(f.host.TakeSeen().size() == 1);
  CHECK(f.Run("SELECT acme_abs(min(x)) FROM t GROUP BY g LIMIT 1").size() == 1);
  CHECK(f.host.TakeSeen().size() == 1);
  // Nothing runs with LIMIT 0, also no subquery that would fail or call the host.
  CHECK(f.Run("SELECT acme_abs(x), (SELECT id FROM t) FROM t LIMIT 0").empty());
  CHECK(f.Run("SELECT acme_abs(min(x)), (SELECT id FROM t) FROM t GROUP BY g LIMIT 0").empty());
  CHECK(f.Run("SELECT acme_abs(min(x)), (SELECT acme_abs(max(id)) FROM t) FROM t GROUP BY g LIMIT 0").empty());
  CHECK(f.host.TakeSeen().empty());
  CHECK(f.Run("SELECT acme_abs(x) FROM t LIMIT 2 OFFSET 1") == f.Run("SELECT abs(x) FROM t LIMIT 2 OFFSET 1"));
  // DISTINCT needs more input than it returns, so the LIMIT must stay above it.
  CHECK(f.Run("SELECT DISTINCT acme_abs(x) FROM t LIMIT 5").size() == 5);
  CHECK(f.Run("SELECT DISTINCT ON (g) g, acme_abs(x) FROM t LIMIT 2").size() == 2);
  // So does unnest, or it returns more than its input.
  CHECK(f.Run("SELECT acme_abs(x), unnest([1, 2, 3]) FROM t LIMIT 4").size() == 4);
  CHECK(f.Run("SELECT acme_abs(x), unnest(CASE WHEN id > 3 THEN [id] ELSE [] END) FROM t LIMIT 1").size() == 1);
  CHECK(f.Run("SELECT acme_abs(min(x)), unnest([1, 2, 3]) FROM t LIMIT 1").size() == 1);
  CHECK(f.Run("SELECT acme_abs(min(x)), unnest([1, 2, 3]) FROM t GROUP BY g LIMIT 4").size() == 4);
  CHECK(f.Run("SELECT count(acme_abs(x)) FROM t LIMIT 1") == Rows{{5}});
}

struct Statement { const char* sql; };
void NoRowsMeansNoCall() {
  const std::vector<Statement> statements{
      {"SELECT @(x) FROM t LIMIT 0"},
      {"SELECT * FROM (SELECT @(x) AS s FROM t) LIMIT 0"},
      {"SELECT * FROM (SELECT @(x) AS s FROM t) ORDER BY s LIMIT 0"},
      {"SELECT count(s) FROM (SELECT @(x) AS s FROM t LIMIT 0)"},
      {"SELECT @(x) FROM t WHERE false"},
      {"SELECT @(x) FROM t WHERE id > 100"},
      {"SELECT sum(@(x)) FROM t WHERE id > 100"},
      // Nobody reads the result.
      {"SELECT id FROM (SELECT id, @(x) AS s FROM t)"},
      {"SELECT count(*) FROM (SELECT @(x) AS s FROM t)"},
      {"WITH c AS (SELECT @(x) AS s FROM t) SELECT id FROM t"},
  };
  ForEach(statements, [](const Statement& c) {
    Fixture f;
    CHECK(f.Run(Hosted(c.sql)) == f.Run(Builtin(c.sql)));
    CHECK(f.host.opens == 0);
  });
}

void PlanningNeverCallsTheHost() {
  Fixture f;
  const auto query = f.session.Sql("SELECT acme_abs(x) FROM t");
  CHECK(Has(query.Explain(), "-> call acme_abs ->"));
  f.session.Execute("EXPLAIN SELECT acme_abs(x) FROM t");
  f.session.Execute("CREATE TEMP VIEW scored AS SELECT id, acme_abs(x) AS s FROM t");
  CHECK(f.session.Sql("DESCRIBE scored").Collect().num_rows() == 2);
  Fails([&] { f.session.Sql("SELECT acme_abs(x), missing FROM t"); });
  CHECK(f.host.opens == 0);
  // Each execution starts again with an evaluator of its own.
  query.Collect();
  CHECK(f.host.opens == 1 && f.host.TakeSeen() == kEveryX);
  query.Collect();
  CHECK(f.host.opens == 2 && f.host.TakeSeen() == kEveryX);
  // A view is planned again wherever it is read.
  CHECK(f.Run("SELECT a.s, b.s FROM scored a JOIN scored b ON a.id = b.id WHERE a.id = 1") == (Rows{{5, 5}}));
  CHECK(f.host.TakeSeen().size() == 12);
}

void AStatementCanHaveParameters() {
  Fixture f;
  const auto statement = sql::ParseStatement("SELECT acme_abs(?)");
  const auto types = sql::InferParameterTypes(f.session, statement);
  CHECK(types.size() == 1 && types[0] == Type::Int64);
  sql::BoundParam value{Type::Int64, false, -4};
  CHECK(Read(sql::PlanStatement(f.session, statement, {}, {value}).Collect(), true) == Rows{{4}});
}

void ArgumentsConvertAsElsewhereInSql() {
  Fixture f;
  std::vector<Cells> seen;
  const auto day = [](int64_t d) { return Cell(d); };
  f.session.RegisterFunction("acme_pick", {{Type::Date32, Type::Float64, Type::Decimal128(12, 2)}, Type::Int64, [&](const CallRequest&) {
    return std::make_shared<Scripted>([&](const Batch& arguments) {
      seen = {Argument(arguments, 0), Argument(arguments, 2)};
      return FixtureBatch(kResult, {Cells(arguments.num_rows(), 1)});
    });
  }});
  // A quoted date, an integer for a double, a narrower decimal, and a null.
  f.Run("SELECT acme_pick('1970-01-03', 2, 5.0)");
  CHECK((seen == std::vector<Cells>{{day(2)}, {500}}));
  f.Run("SELECT acme_pick(NULL, id, CAST(id AS DECIMAL(4, 1))) FROM t WHERE id = 2");
  CHECK((seen == std::vector<Cells>{{{}}, {200}}));
  const auto rejects = [&](const std::string& sql, std::string_view reason) {
    const std::string message = Fails([&] { f.session.Sql(sql); }).what();
    if (!Has(message, "acme_") || !Has(message, reason)) throw std::runtime_error(sql + ": got: " + message);
  };
  // A conversion that can lose something needs a CAST.
  rejects("SELECT acme_abs(1.5)", "takes int64 as argument 1");
  rejects("SELECT acme_abs('four')", "takes int64 as argument 1");
  rejects("SELECT acme_pick('1970-01-03', 2, CAST(1 AS DOUBLE))", "argument 3");
  rejects("SELECT acme_abs()", "requires 1 argument");
  rejects("SELECT acme_abs(1, 2)", "requires 1 argument");
  rejects("SELECT acme_abs(DISTINCT 1)", "plain arguments");
  rejects("SELECT acme_abs(1) FILTER (WHERE true)", "plain arguments");
  rejects("SELECT acme_abs(1 ORDER BY 1)", "which is not an aggregate");
  rejects("SELECT acme_abs(1) WITHIN GROUP (ORDER BY 1)", "WITHIN GROUP is not supported");
  rejects("SELECT acme_abs(1) OVER ()", "OVER");
}

// A batch in Arrow's C layout.
struct Exported {
  explicit Exported(const Batch& batch) { ExportArray(batch, &schema, &array); }
  ~Exported() {
    if (array.release) array.release(&array);
    if (schema.release) schema.release(&schema);
  }
  static bool IsNull(const ArrowArray& a, int64_t i) {
    const auto* valid = static_cast<const uint8_t*>(a.buffers[0]);
    return valid && !(valid[(a.offset + i) / 8] >> ((a.offset + i) % 8) & 1);
  }
  static const int32_t* Ends(const ArrowArray& a) { return static_cast<const int32_t*>(a.buffers[1]) + a.offset; }
  ArrowSchema schema{};
  ArrowArray array{};
};

// A list holds the values of a group, so a function of it is an aggregate that the host computes.
void ListsOfAGroupReachTheHost() {
  Fixture f;
  // Adds up the items of each list, as sum() does.
  f.session.RegisterFunction("acme_sum", {{Type::List(Type::Int64)}, Type::Int64, [](const CallRequest&) {
    return std::make_shared<Scripted>([](const Batch& arguments) {
      const Exported input(arguments);
      const auto& lists = *input.array.children[0];
      const auto& items = *lists.children[0];
      const auto* ends = Exported::Ends(lists);
      const auto* values = static_cast<const int64_t*>(items.buffers[1]) + items.offset;
      Cells out;
      for (int64_t i = 0; i < lists.length; ++i) {
        Cell sum;
        for (auto k = Exported::IsNull(lists, i) ? ends[i + 1] : ends[i]; k < ends[i + 1]; ++k)
          if (!Exported::IsNull(items, k)) sum = sum.value_or(0) + values[k];
        out.push_back(sum);
      }
      return FixtureBatch(kResult, {out});
    });
  }});
  detail::host_call_rows = 3;  // so that most calls get a part of a batch
  for (const std::string values : {"SELECT g, x FROM t", "SELECT g, x FROM t WHERE id > 9", "SELECT g, x FROM t WHERE id = 3",
                                   "SELECT i % 100 AS g, CASE WHEN i % 7 > 0 THEN i END AS x FROM range(5000) AS r(i)"}) {
    for (const std::string group : {" GROUP BY g", ""}) {
      const auto grouped = [&](const std::string& aggregate) {
        return "SELECT " + std::string(group.empty() ? "" : "g, ") + aggregate + " AS v FROM (" + values + ")" + group;
      };
      if (f.Run("SELECT " + std::string(group.empty() ? "" : "g, ") + "acme_sum(v) AS v FROM (" + grouped("list(x)") + ")") !=
          f.Run(grouped("sum(x)")))
        throw std::runtime_error("differs: " + values + group);
    }
  }

  // Joins binary values, zeros and high bytes included, as string_agg() does.
  struct Joined {
    std::vector<uint8_t> valid;
    std::vector<int32_t> ends{0};
    std::string bytes;
    const void* buffers[3]{};
    const void* root[1]{};
    ArrowArray column{};
    ArrowArray* columns[1]{};
  };
  f.session.RegisterFunction("acme_join", {{Type::List(Type::Binary())}, Type::Binary(), [](const CallRequest&) {
    return std::make_shared<Scripted>([](const Batch& arguments) {
      const Exported input(arguments);
      const auto& lists = *input.array.children[0];
      const auto& items = *lists.children[0];
      auto out = std::make_unique<Joined>();
      out->valid.resize((lists.length + 7) / 8);
      for (int64_t i = 0; i < lists.length; ++i) {
        const auto *ends = Exported::Ends(lists), *bytes = Exported::Ends(items);
        for (auto k = Exported::IsNull(lists, i) ? ends[i + 1] : ends[i]; k < ends[i + 1]; ++k) {
          if (Exported::IsNull(items, k)) continue;
          out->valid[i / 8] |= 1 << (i % 8);
          if (bytes[k + 1] > bytes[k]) out->bytes.append(static_cast<const char*>(items.buffers[2]) + bytes[k], bytes[k + 1] - bytes[k]);
        }
        out->ends.push_back(static_cast<int32_t>(out->bytes.size()));
      }
      out->buffers[0] = out->valid.data();
      out->buffers[1] = out->ends.data();
      out->buffers[2] = out->bytes.data();
      out->column = {lists.length, -1, 0, 3, 0, out->buffers, nullptr, nullptr, [](ArrowArray* a) { a->release = nullptr; }, nullptr};
      out->columns[0] = &out->column;
      ArrowSchema field{"z", "r", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
      ArrowSchema* fields[] = {&field};
      ArrowSchema schema{"+s", "", nullptr, 0, 1, fields, nullptr, [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
      ArrowArray array{lists.length, 0, 0, 1, 1, out->root, out->columns, nullptr, [](ArrowArray* a) {
                         delete static_cast<Joined*>(a->private_data);
                         a->release = nullptr;
                       }, out.get()};
      out.release();
      return ImportArray(&schema, &array);
    });
  }});
  f.session.Execute("CREATE TABLE b AS SELECT * FROM (VALUES (1, 1, x'00ff80'), (2, 1, x''), (3, 1, x'7f00'), (4, 2, NULL), "
                    "(5, 3, x''), (6, 4, x'01'), (7, 4, NULL)) AS v(id, g, b)");
  CHECK(f.Run("SELECT g, acme_join(l) IS NOT DISTINCT FROM s FROM (SELECT g, list(b ORDER BY id) AS l, "
              "string_agg(b, '' ORDER BY id) AS s FROM b GROUP BY g)") == (Rows{{1, 1}, {2, 1}, {3, 1}, {4, 1}}));
  detail::host_call_rows = 32768;

  const auto rows = Fails([&] { f.session.Sql("SELECT acme_sum([unnest([x])]) FROM t"); });
  CHECK(Has(rows.what(), "cannot contain unnest; compute it in a subquery in FROM"));
  // In one SELECT too.
  CHECK(f.Run("SELECT g, acme_sum(list(x)) FROM t GROUP BY g") == f.Run("SELECT g, sum(x) FROM t GROUP BY g"));
}

void BatchesStaySmall() {
  Fixture f;
  std::vector<uint64_t> sizes;
  f.session.RegisterFunction("acme_same", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
    return std::make_shared<Scripted>([&](const Batch& arguments) {
      sizes.push_back(arguments.num_rows());
      return arguments;  // The host may give back what it got.
    });
  }});
  detail::host_call_rows = 3;
  const auto rows = f.Run("SELECT id, x, acme_same(x), g FROM t ORDER BY id", true);
  detail::host_call_rows = 32768;
  // t has two batches with rows, of two and four.
  CHECK((sizes == std::vector<uint64_t>{2, 3, 1}));
  CHECK((rows == Rows{{1, -5, -5, 1}, {2, 3, 3, 1}, {3, {}, {}, 2}, {4, -2, -2, 2}, {5, 3, 3, 2}, {6, 0, 0, 1}}));
}

void ErrorsFromTheHostReachTheCaller() {
  Fixture f;
  struct Failure : std::runtime_error { using runtime_error::runtime_error; };
  const auto message = [&](OpenEvaluator open, ErrorCode code) {
    f.session.RegisterFunction("acme_bad", {{Type::Int64}, Type::Int64, std::move(open)});
    const auto error = Fails([&] { f.session.Sql("SELECT sum(acme_bad(x)) FROM t").Collect(); });
    CHECK(error.code() == code);
    CHECK(f.runtime->stats().active_reserved_bytes == 0);
    return std::string(error.what());
  };
  const auto returns = [](Scripted::Body body) {
    return [body](const CallRequest&) { return std::make_shared<Scripted>(body); };
  };
  // Its own exceptions arrive as they are, whatever their type.
  for (const bool opening : {true, false}) {
    f.session.RegisterFunction("acme_bad", {{Type::Int64}, Type::Int64, [opening](const CallRequest&) {
      if (opening) throw Failure("worker went away");
      return std::make_shared<Scripted>([](const Batch&) -> Batch { throw Failure("worker went away"); });
    }});
    try {
      f.session.Sql("SELECT acme_bad(x) FROM t").Collect();
      CHECK(!"the query succeeded");
    } catch (const Failure& error) {
      CHECK(std::string(error.what()) == "worker went away");
    }
  }
  // Also a cancel of its own that Quixote did not ask for.
  for (const auto code : {ErrorCode::IO, ErrorCode::Cancelled})
    CHECK(message(returns([code](const Batch&) -> Batch { throw EngineError(code, "quota used up"); }), code) ==
          "quota used up");
  // Quixote checks what the host returns.
  const auto rejected = [&](OpenEvaluator open, ErrorCode code,
                            std::string_view reason) {
    const auto got = message(std::move(open), code);
    if (!Has(got, "acme_bad") || !Has(got, reason)) throw std::runtime_error("got: " + got);
  };
  rejected([](const CallRequest&) { return std::shared_ptr<FunctionEvaluator>(); }, ErrorCode::Invalid, "no evaluator");
  rejected([shared = std::make_shared<Scripted>([](const Batch& b) { return b; })](const CallRequest&) {
             (void)detail::CallPlan::Claim(*shared);
             return shared;
           }, ErrorCode::Invalid, "already in use");
  rejected(returns([](const Batch&) { return FixtureBatch(kResult, {{1}}); }), ErrorCode::Invalid, "1 rows for 2");
  rejected(returns([](const Batch& b) {
             return FixtureBatch({{{"a", Type::Int64}, {"b", Type::Int64}}, {}},
                                 {Cells(b.num_rows(), 1), Cells(b.num_rows(), 1)});
           }), ErrorCode::Type, "2 columns");
  rejected(returns([](const Batch& b) {
             return FixtureBatch({{{"a", Type::Date32}}, {}}, {Cells(b.num_rows(), 1)});
           }), ErrorCode::Type, "date32 instead of int64");
}

void ACancelEndsTheCall() {
  for (const bool closing : {false, true}) {
    Fixture f;
    std::latch calling{1}, cancelled{1};
    auto alive = std::make_shared<int>(0);
    const std::weak_ptr<int> evaluator = alive;
    f.session.RegisterFunction("acme_wait", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
      return std::make_shared<Scripted>([&, kept = std::exchange(alive, nullptr)](const Batch&) -> Batch {
        calling.count_down();
        cancelled.wait();  // Hangs unless Quixote passes the request on.
        Stop();
      }, &cancelled);
    }});
    auto query = f.session.Sql("SELECT acme_wait(x) FROM t");
    if (closing) {
      auto stream = query.Stream();
      calling.wait();
      stream.Close();
    } else {
      std::optional<ErrorCode> code;
      std::thread reader([&] { code = Fails([&] { query.Collect(); }).code(); });
      calling.wait();
      f.session.Cancel();
      reader.join();
      CHECK(code == ErrorCode::Cancelled);
    }
    CHECK(evaluator.expired());
    CHECK(f.runtime->stats().active_reserved_bytes == 0 && f.runtime->stats().working_live_bytes == 0);
  }
}

void ACancelDuringOpenPreventsTheCall() {
  Fixture f;
  std::latch opening{1}, release{1};
  std::atomic<int> calls{0};
  f.session.RegisterFunction("acme_slow", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
    opening.count_down();
    release.wait();
    return std::make_shared<Scripted>([&](const Batch& arguments) {
      ++calls;
      return arguments;
    });
  }});
  auto query = f.session.Sql("SELECT acme_slow(x) FROM t");
  std::optional<ErrorCode> code;
  std::thread reader([&] { code = Fails([&] { query.Collect(); }).code(); });
  opening.wait();
  f.session.Cancel();
  release.count_down();
  reader.join();
  CHECK(code == ErrorCode::Cancelled && calls == 0);
}

// Gives one batch. What happens then and at a cancel is up to the test.
class OneBatchSource : public BatchSource {
 public:
  OneBatchSource(Batch batch, std::function<void()> at_end, std::function<void()> on_cancel)
      : schema_(batch.schema()), batch_(std::move(batch)), at_end_(std::move(at_end)), on_cancel_(std::move(on_cancel)) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    if (!batch_) at_end_();
    return std::exchange(batch_, std::nullopt);
  }
  void RequestCancel() noexcept override { on_cancel_(); }

 private:
  Schema schema_;
  std::optional<Batch> batch_;
  std::function<void()> at_end_, on_cancel_;
};

void ALateCancelPreventsTheCall() {
  // A cancel marks the query and then tells its sources and calls, one after the other. Here the
  // source holds it up until the open has ended.
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  std::latch opening{1}, release{1}, telling{1}, ended{1}, decided{1};
  std::atomic<int> calls{0};
  session.RegisterQuery("t", session.FromSource(std::make_shared<OneBatchSource>(
      FixtureBatch(kStepInput, {{1}}), [] {}, [&] { telling.count_down(); ended.wait(); })));
  session.RegisterFunction("acme_slow", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
    opening.count_down();
    release.wait();
    // Quixote drops the evaluator without a call, or makes the call.
    std::shared_ptr<void> dropped(nullptr, [&](void*) { if (!calls) decided.count_down(); });
    return std::make_shared<Scripted>([&, dropped = std::move(dropped)](const Batch& arguments) {
      if (!calls++) decided.count_down();
      return arguments;
    });
  }});
  auto query = session.Sql("SELECT acme_slow(x) FROM t");
  std::optional<ErrorCode> code;
  std::thread reader([&] { code = Fails([&] { query.Collect(); }).code(); });
  opening.wait();
  std::thread canceller([&] { session.Cancel(); });
  telling.wait();
  release.count_down();
  decided.wait();
  ended.count_down();
  canceller.join();
  reader.join();
  CHECK(code == ErrorCode::Cancelled && calls == 0);
}

void OneWorkerReadsNothingAheadOfACall() {
  // The first row is enough. A single worker does not read on while a call runs, because it can turn
  // out that nobody needs the read, and an Arrow stream that waits cannot be interrupted.
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  bool read_on = false;
  const auto open = [&](const ScanRequest&) {
    return std::make_unique<OneBatchSource>(FixtureBatch(kStepInput, {{1}}), [&] { read_on = true; }, [] {});
  };
  session.RegisterQuery("t", session.FromSource(kStepInput, open));
  session.RegisterQuery("u", session.FromSource(kStepInput, open));
  for (const char* name : {"acme_first", "acme_second"}) {
    session.RegisterFunction(name, {{Type::Int64}, Type::Int64, [](const CallRequest&) {
      return std::make_shared<Scripted>([](const Batch& arguments) { return arguments; });
    }});
  }
  for (const char* sql : {"SELECT y FROM (SELECT acme_second(acme_first(x)) AS y FROM t) WHERE y > 0 LIMIT 1",
                          "SELECT acme_second(acme_first(x)) FROM t UNION ALL SELECT x FROM u LIMIT 1"})
    CHECK(session.Sql(sql).Collect().num_rows() == 1);
  CHECK(!read_on);
}

// A cancel hook that waits for the next CPU task to end: another thread cancels two queries, and the hook of
// the first one keeps it busy. All workers must be busy too, or one of them runs the second hook at once.
// This takes the only I/O worker.
class HookInLine {
 public:
  HookInLine(const std::shared_ptr<Runtime>& runtime, std::function<void()> hook)
      : session_(runtime, 8 << 20), reading_(runtime, 1 << 20), hook_(std::move(hook)) {
    std::latch read{1};
    reader_ = detail::RuntimeAccess::Start(reading_, [&, this, started = false](
                                                         detail::QueryState& state, std::size_t context) mutable {
      if (std::exchange(started, true)) return detail::InvokeResult::Finished;
      state.StartIO(context, [&read, this] { read.count_down(); release_.wait(); });
      return detail::InvokeResult::Waiting;
    });
    read.wait();
    queries_.push_back(Start([this] { busy_.count_down(); release_.wait(); }));
    queries_.push_back(Start([this] {
      hook_();
      thread_ = std::this_thread::get_id();
      ran_.count_down();
    }));
  }
  // The read needs a CPU worker to end, so the test has to let one go before.
  ~HookInLine() { (void)Result(*reader_); }
  void Cancel() {
    canceller_ = std::thread([this] { session_.Cancel(); });
    busy_.wait();
  }
  // The thread that ran the hook.
  std::thread::id Finish() {
    ran_.wait();
    release_.count_down();
    canceller_.join();
    for (const auto& query : queries_) CHECK(Result(*query) == ErrorCode::Cancelled);
    return thread_;
  }
  static std::optional<ErrorCode> Result(detail::QueryState& query) {
    try { query.Wait(); }
    catch (const EngineError& error) { return error.code(); }
    return {};
  }

 private:
  std::shared_ptr<detail::QueryState> Start(std::function<void()> hook) {
    return detail::RuntimeAccess::Start(session_, [](detail::QueryState&, std::size_t) {
      return detail::InvokeResult::Waiting;
    }, {}, std::move(hook));
  }

  Session session_, reading_;
  std::function<void()> hook_;
  std::latch busy_{1}, ran_{1}, release_{1};
  std::shared_ptr<detail::QueryState> reader_;
  std::thread::id thread_;
  std::thread canceller_;
  std::vector<std::shared_ptr<detail::QueryState>> queries_;
};

// A step of its own, with a channel in front of it.
struct LoneStep {
  explicit LoneStep(std::function<Batch(const Batch&)> evaluate) {
    channel->internal_sink = output->internal_sink = true;
    const auto function = std::make_shared<const detail::HostFunction>(detail::HostFunction{
        {{Type::Int64}, Type::Int64,
         [this, evaluate = std::move(evaluate)](const CallRequest& request) {
           token = request.cancel;
           return std::make_shared<Scripted>(evaluate);
         }}, "acme_same"});
    const auto bound = detail::BindCall(detail::BindInput(kStepInput), function, {Col("x")}, "y");
    step = detail::MakeCallPipeline(std::make_shared<detail::Input>(kStepInput, channel), bound.upstream, output, 2, 8 << 20);
  }
  std::shared_ptr<detail::OutputState> channel = std::make_shared<detail::OutputState>(),
                                       output = std::make_shared<detail::OutputState>();
  detail::PreparedPipeline step;
  CancelToken token;  // Of its evaluator.
};

void AStepWakesOthersWithoutItsLocks() {
  // The end of the task that wakes a query can have to run the cancel hook of any query that is
  // ending, and the hook can lead to the step that woke. A wake itself runs no hook, so a lock held
  // there would not show. This checks that the hook runs after the step and that the queries end.
  for (const bool ended : {false, true}) {
    auto runtime = MakeTestRuntime({2, 1, 64 << 20});
    Session session(runtime, 8 << 20);
    // A step whose input has a batch and a producer that waits for room, or has come to its end.
    std::latch cancelled{1};
    LoneStep lone([&](const Batch&) -> Batch {
      cancelled.wait();
      throw EngineError(ErrorCode::Cancelled, "the call was cancelled");
    });
    if (ended) lone.channel->finished = true;
    else lone.channel->PushBatch(FixtureBatch(kStepInput, {{1}}));
    lone.channel->producer_blocked = !ended;
    HookInLine hook(runtime, [&] { lone.step.cancel_sources(); cancelled.count_down(); });

    std::latch parked{1}, stepping{1}, go{1}, occupied{1}, over{1};
    std::thread::id stepped;
    std::atomic<bool> done{false};
    auto query = detail::RuntimeAccess::Start(session, [&](detail::QueryState& state, std::size_t context) {
      if (done) return lone.step.invoke(state, context);
      if (context) {
        parked.count_down();
        return detail::InvokeResult::Waiting;
      }
      stepping.count_down();
      go.wait();
      stepped = std::this_thread::get_id();
      done = true;
      return lone.step.invoke(state, context);
    }, {}, {}, 2);
    parked.wait();
    // Takes the other worker. Then the context above is parked, and nobody else can meet the hook.
    auto other = detail::RuntimeAccess::Start(session, [&](detail::QueryState&, std::size_t) {
      occupied.count_down();
      over.wait();
      return detail::InvokeResult::Finished;
    });
    stepping.wait();
    occupied.wait();
    hook.Cancel();
    go.count_down();
    const auto hooked = hook.Finish();
    over.count_down();
    const auto result = HookInLine::Result(*query);
    CHECK(!HookInLine::Result(*other));
    CHECK(hooked == stepped);
    // The call itself is cancelled, if there was one to make.
    CHECK(result == (ended ? std::nullopt : std::optional(ErrorCode::Cancelled)));
  }
}

void AStepFreesBatchesWithoutItsLocks() {
  // Freeing memory that a query gave to its caller wakes the runtime too. A source can pass such
  // batches on, here one with rows for a call or one without any. As above, a lock held there would
  // not show. This checks that the hook runs after it, and that the step goes on after both batches.
  for (const bool empty : {false, true}) {
    auto runtime = MakeTestRuntime({2, 1, 64 << 20});
    Session session(runtime, 8 << 20);
    const auto input = session.FromTable(Table::FromBatches(kStepInput, {FixtureBatch(kStepInput, {{1, 2}})}));
    std::optional<Batch> given = FirstBatch(session.Sql("SELECT x + 1 AS x FROM t", {{"t", input}}).Collect());
    std::latch ready{1}, go{1}, over{1};
    std::counting_semaphore<2> occupied{0};
    std::thread::id freed;
    LoneStep lone([&](const Batch&) {
      ready.count_down();
      go.wait();
      freed = std::this_thread::get_id();
      return FixtureBatch(kStepInput, {{1, 2}});
    });
    HookInLine hook(runtime, [&] { lone.step.cancel_sources(); });
    bool done = false;
    auto query = detail::RuntimeAccess::Start(session, [&](detail::QueryState& state, std::size_t context) {
      if (std::exchange(done, true)) return detail::InvokeResult::Finished;
      lone.channel->PushBatch(empty ? detail::MakeBatch(state.budget(), kStepInput, 0, detail::Columns(*given)) : *given);
      given.reset();
      if (empty) {
        ready.count_down();
        go.wait();
        freed = std::this_thread::get_id();
      }
      return lone.step.invoke(state, context);
    });
    ready.wait();
    // Takes every worker that is not in the step. Then nobody else can meet the hook.
    auto others = detail::RuntimeAccess::Start(session, [&](detail::QueryState&, std::size_t) {
      occupied.release();
      over.wait();
      return detail::InvokeResult::Finished;
    }, {}, {}, 2);
    for (int i = empty ? 1 : 2; i-- > 0;) occupied.acquire();
    hook.Cancel();
    go.count_down();
    const auto hooked = hook.Finish();
    over.count_down();
    CHECK(!HookInLine::Result(*query) && !HookInLine::Result(*others));
    CHECK(hooked == freed);
  }
}

void AStoppedStepTellsItsToken() {
  // A LIMIT stops the step first and tells the host right after that. A call can return in between, and
  // then the evaluator is gone.
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 8 << 20);
  // The host watches the token while it computes.
  int told = 0;
  CancelCallback watch;
  LoneStep lone([&](const Batch& arguments) {
    watch = lone.token.OnCancel([&] { ++told; });
    lone.output->stopped = true;
    return arguments;
  });
  bool done = false;
  auto query = detail::RuntimeAccess::Start(session, [&](detail::QueryState& state, std::size_t context) {
    if (std::exchange(done, true)) return detail::InvokeResult::Finished;
    lone.channel->PushBatch(FixtureBatch(kStepInput, {{1}}));
    return lone.step.invoke(state, context);
  });
  query->Wait();
  CHECK(lone.token.cancelled() && told == 1);
  lone.step.cancel_sources();
  CHECK(told == 1);
}

void AStepLeavesItsContextFree() {
  // A call can take forever, and the context that starts it can hold rows for another stage. Here
  // the call even waits until the only context has had another turn.
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 8 << 20);
  std::latch another_turn{1};
  LoneStep lone([&](const Batch& arguments) {
    another_turn.wait();
    return arguments;
  });
  lone.channel->PushBatch(FixtureBatch(kStepInput, {{1}}));
  int turns = 0;
  auto query = detail::RuntimeAccess::Start(session, [&](detail::QueryState& state, std::size_t context) {
    if (++turns == 1) {
      (void)lone.step.invoke(state, context);
      return detail::InvokeResult::Ready;
    }
    if (turns == 2) another_turn.count_down();
    (void)lone.step.invoke(state, context);
    return lone.output->batch ? detail::InvokeResult::Finished : detail::InvokeResult::Waiting;
  });
  CHECK(!HookInLine::Result(*query));
  CHECK(lone.output->batch && lone.output->batch->num_rows() == 1);
}

// Its first call waits for Go(), the next ones return, and after `returned` calls one never does.
// A cancel ends each of these waits.
class SilentHost {
 public:
  explicit SilentHost(int returned) : left_(returned) {}
  Batch Call(const Batch& arguments) {
    std::unique_lock lock(mutex_);
    begun_ = true;
    changed_.wait(lock, [&] { return go_ || cancelled_; });
    if (!cancelled_ && left_-- > 0) return arguments;
    settled_ = true;
    changed_.notify_all();
    changed_.wait(lock, [&] { return cancelled_; });
    throw EngineError(ErrorCode::Cancelled, "stopped");
  }
  void Cancel() { Set(cancelled_); }
  void Go() { Set(go_); }
  bool begun() { std::lock_guard lock(mutex_); return begun_; }
  // Until a call that never returns has begun, or the query needs none any more.
  void WaitUntilSettled() {
    std::unique_lock lock(mutex_);
    changed_.wait(lock, [&] { return settled_ || cancelled_; });
  }

 private:
  void Set(bool& flag) {
    std::lock_guard lock(mutex_);
    flag = true;
    changed_.notify_all();
  }
  std::mutex mutex_;
  std::condition_variable changed_;
  int left_;
  bool begun_ = false, go_ = false, settled_ = false, cancelled_ = false;
};
class SilentEvaluator : public FunctionEvaluator {
 public:
  explicit SilentEvaluator(SilentHost& host) : host_(host) {}
  // An evaluator between two calls is given back without a cancel.
  ~SilentEvaluator() override { host_.Cancel(); }
  Batch Evaluate(const Batch& arguments) override { return host_.Call(arguments); }
  void RequestCancel() noexcept override { host_.Cancel(); }

 private:
  SilentHost& host_;
};

void RowsDoNotWaitForACall() {
  // The rows of the first input are all that the limit needs. The second input reads the calls
  // twice, so they run once, in front of the query, and one of them never returns. It must not keep
  // rows of the first input back. AStepLeavesItsContextFree checks the same in one step alone. Here
  // it depends on the worker that starts the call: without the rule, about every second run hung.
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  const Batch pair = FixtureBatch(schema, {{2, 3}});
  constexpr uint64_t kRows = 6 * 4096;  // six batches of the join, so that some wait for the reader
  auto runtime = MakeTestRuntime({2, 2, 128 << 20});
  Session session(runtime, 32 << 20);
  const auto table = [&](std::vector<Batch> batches) { return session.FromTable(Table::FromBatches(schema, std::move(batches))); };
  const auto many = table({FixtureBatch(schema, {std::vector<Cell>(kRows, Cell{2})})});
  session.RegisterQuery("calls", table(std::vector<Batch>(12, pair)));
  detail::host_call_rows = 2;
  for (int run = 0; run < 12; ++run) {
    SilentHost host(4 + run % 3);
    session.RegisterFunction("acme_wait", {{Type::Int64}, Type::Int64, [&](const CallRequest&) { return std::make_shared<SilentEvaluator>(host); }});
    const auto calls = session.Sql("WITH c AS (SELECT acme_wait(x) AS x FROM calls) SELECT x FROM c");
    const auto matching = [&](const Query& rows) { return rows.Join(calls, {"x"}, {"x"}, JoinType::LeftSemi); };
    auto stream = table({pair}).UnionAll(matching(matching(table({pair})))).Join(many, {"x"}, {"x"}, JoinType::Inner)
                      .Limit(kRows).Stream();
    // Leaves the rows alone from the first call to the one that never returns, so that the workers
    // have finished rows in hand when it begins.
    uint64_t rows = 0;
    std::optional<Batch> batch;
    while (!host.begun() && (batch = stream.Next())) rows += batch->num_rows();
    host.Go();
    if (host.begun()) host.WaitUntilSettled();
    while ((batch = stream.Next())) rows += batch->num_rows();
    CHECK(rows == kRows);
    session.UnregisterFunction("acme_wait");
  }
  detail::host_call_rows = 32768;
}

void ALimitStopsACallItDoesNotNeed() {
  // The host can throw then, or return whatever it has.
  for (const bool throwing : {true, false}) {
    Fixture f;
    std::latch second{1}, cancelled{1};
    std::atomic<int> calls{0};
    // Its first call gives the rows that satisfy the LIMIT. The second one only ends on request.
    f.session.RegisterFunction("acme_source", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
      return std::make_shared<Scripted>([&](const Batch& arguments) -> Batch {
        if (++calls == 1) return arguments;
        second.count_down();
        cancelled.wait();
        if (throwing) Stop();
        return FixtureBatch(kResult, {{}});
      }, &cancelled);
    }});
    // Holds back the first rows until that second call runs. A real function must not wait for
    // another call. Here it shows that a query goes on around a call that waits.
    f.session.RegisterFunction("acme_gate", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
      return std::make_shared<Scripted>([&](const Batch& arguments) {
        second.wait();
        return arguments;
      });
    }});
    f.session.RegisterQuery("stream", f.session.FromSource(std::make_shared<BatchesSource>(f.rows)));
    CHECK(f.Run("SELECT * FROM (SELECT acme_gate(s) AS s FROM (SELECT acme_source(id) AS s FROM stream)) "
                "WHERE s > 0 LIMIT 1") == Rows{{1}});
    CHECK(calls == 2);
  }
}

void AStoppedCallGivesItsEvaluatorBack() {
  // The query goes on after the LIMIT in one part of it: another branch, or the side of a join
  // that waits for this one. The last call there waits until the host has the evaluator back.
  // The test hangs if that comes only at the end of the query.
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  session.RegisterTable("t", Table::FromBatches(kInput, {FixtureBatch(kInput, {{1}, {1}, {1}}), FixtureBatch(kInput, {{2}, {2}, {1}}),
                                                         FixtureBatch(kInput, {{3}, {3}, {1}})}));
  std::optional<std::latch> returned;
  session.RegisterFunction("acme_first", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
    std::shared_ptr<void> gone(nullptr, [&](void*) { returned->count_down(); });
    return std::make_shared<Scripted>([gone = std::move(gone)](const Batch& arguments) { return arguments; });
  }});
  session.RegisterFunction("acme_second", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
    return std::make_shared<Scripted>([&](const Batch& arguments) {
      if (Values(Table::FromBatches(arguments.schema(), {arguments})) == Cells{3}) returned->wait();
      return arguments;
    });
  }});
  const std::string limited = "(SELECT * FROM (SELECT acme_first(id) AS s FROM t) WHERE s > 0 LIMIT 1)";
  for (const auto& sql : {"SELECT * FROM " + limited + " UNION ALL SELECT acme_second(id) FROM t",
                          "SELECT b.s FROM (SELECT acme_second(id) AS s FROM t) b LEFT JOIN " + limited + " a ON a.s = b.s"}) {
    returned.emplace(1);
    CHECK(session.Sql(sql).Collect().num_rows() >= 3);
  }
}

void ALimitSparesLaterBatches() {
  // One thread takes turns between the call and the LIMIT, so it cannot run far ahead.
  const auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  std::vector<Batch> batches;
  for (int64_t i = 0; i < 40; ++i) batches.push_back(FixtureBatch(kInput, {{i}, {-i}, {0}}));
  session.RegisterTable("t", Table::FromBatches(kInput, std::move(batches)));
  Host host;
  session.RegisterFunction("acme_abs", {{Type::Int64}, Type::Int64,
                           [&](const CallRequest&) { return std::make_shared<AbsEvaluator>(host); }});
  const auto result = session.Sql("SELECT * FROM (SELECT acme_abs(x) AS s FROM t) WHERE s >= 5 LIMIT 1").Collect();
  CHECK(Values(result) == Cells{5});
  const auto seen = host.TakeSeen().size();
  CHECK(seen >= 6 && seen < 20);
}

void QueriesCallAndSpillAtTheSameTime() {
  // The engine refuses a spill directory below a symbolic link, which macOS has here.
  const auto directory = std::filesystem::canonical(std::filesystem::temp_directory_path());
  const auto runtime = MakeTestRuntime({2, 1, 64 << 20, directory, 1ULL << 30});
  constexpr int64_t kRows = 2000;
  std::vector<Batch> batches;
  for (int64_t first = 0; first < kRows; first += 100) {
    Cells id, x;
    for (auto i = first; i < first + 100; ++i) {
      id.push_back(i);
      x.push_back(i * 7919 % kRows - kRows / 2);
    }
    batches.push_back(FixtureBatch(kInput, {id, x, Cells(100, 1)}));
  }
  const auto table = Table::FromBatches(kInput, std::move(batches));
  std::atomic<int> failures{0};
  std::vector<std::thread> threads;
  for (int i = 0; i < 6; ++i) {
    threads.emplace_back([&] {
      try {
        Session session(runtime, 192 << 10);
        session.RegisterTable("t", table);
        Host host;
        session.RegisterFunction("acme_abs", {{Type::Int64}, Type::Int64,
                                 [&](const CallRequest&) { return std::make_shared<AbsEvaluator>(host); }});
        const std::string sql = "SELECT sum(id * s) FROM (SELECT id, @(@(x) - 9) AS s FROM (SELECT id, x FROM t ORDER BY x LIMIT 5000) "
                                "ORDER BY s DESC, id LIMIT 5000)";
        for (int run = 0; run < 3; ++run) {
          const auto hosted = session.Sql(Hosted(sql)).Collect();
          if (Read(hosted, true) != Read(session.Sql(Builtin(sql)).Collect(), true)) ++failures;
        }
        if (host.TakeSeen().size() != 3 * 2 * kRows) ++failures;
      } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        ++failures;
      }
    });
  }
  for (auto& thread : threads) thread.join();
  CHECK(failures == 0);
  CHECK(runtime->stats().total_spilled_bytes > 0);
}

void TheSessionLetsGoOfAFunction() {
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  auto kept = std::make_shared<int>(0);
  const std::weak_ptr<int> captured = kept;
  Host host;
  Session session(runtime, 16 << 20);
  session.RegisterFunction("acme_abs", {{Type::Int64}, Type::Int64,
                           [&host, kept = std::move(kept)](const CallRequest&) { return std::make_shared<AbsEvaluator>(host); }});
  std::optional<Query> planned = session.Sql("SELECT acme_abs(CAST(-1 AS BIGINT))");
  session.Close();
  CHECK(Fails([&] {
    session.RegisterFunction("acme_two", {{Type::Int64}, Type::Int64, [](const CallRequest&) { return nullptr; }});
  }).code() == ErrorCode::Invalid);
  CHECK(!captured.expired());
  planned.reset();
  CHECK(captured.expired());
}

#ifdef QUIXOTE_TEST_PARQUET
void DecimalsFromParquetArriveWhole() {
  // A scan keeps decimals of few digits in 4 or 8 bytes. Arrow has 16.
  Fixture f;
  EnableParquetSql(f.session);
  const auto path = std::filesystem::temp_directory_path() /
                    ("quixote_scalar_function_" + std::to_string(std::random_device{}()) + ".parquet");
  const auto file = "'" + path.string() + "'";
  f.session.Execute("COPY (SELECT id, CAST(x AS DECIMAL(9, 2)) AS small, CAST(x AS DECIMAL(18, 1)) AS large FROM t) TO " +
                    file + " (FORMAT PARQUET)");
  f.session.RegisterFunction("acme_units", {{Type::Decimal128(9, 2), Type::Decimal128(18, 1)}, Type::Int64, [](const CallRequest&) {
    return std::make_shared<Scripted>([](const Batch& arguments) {
      const auto small = Argument(arguments, 0), large = Argument(arguments, 1);
      Cells out;
      for (std::size_t i = 0; i < small.size(); ++i)
        out.push_back(small[i] ? Cell(*small[i] * 10000 + *large[i]) : Cell());
      return FixtureBatch(kResult, {out});
    });
  }});
  const auto rows = f.Run("SELECT id, small, acme_units(small, large) FROM " + file + " WHERE id > 1 AND id < 5 ORDER BY id", true);
  std::filesystem::remove(path);
  CHECK((rows == Rows{{2, 300, 3000030}, {3, {}, {}}, {4, -200, -2000020}}));
}
#endif

void ARecursionCallsTheHostInItsSeedAlone() {
  Fixture f;
  const auto recursion = [&](const std::string& seed, const std::string& step) {
    return detail::QueryAccess::Iterate(f.session.Sql(seed), [&](const Query& rows) {
      return f.session.Sql(step, {{"working", rows}});
    }, true);
  };
  const auto counted = recursion("SELECT acme_abs(x) AS n FROM t WHERE id < 3", "SELECT n + 1 FROM working WHERE n < 6");
  CHECK((Read(counted.Collect(), false) == Rows{{3}, {4}, {5}, {6}}));
  CHECK((f.host.TakeSeen() == Cells{-5, 3}));
  // A step runs in rounds, and nothing could stop a call in one of them.
  for (const std::string step : {"SELECT acme_abs(n) FROM working", "SELECT n FROM (SELECT acme_abs(n) AS n FROM working) WHERE n < 3",
                                 "SELECT w.n FROM working w JOIN (SELECT acme_abs(x) AS n FROM t) c ON w.n = c.n"}) {
    const auto error = Fails([&] { recursion("SELECT 1::BIGINT AS n", step); });
    CHECK(error.code() == ErrorCode::NotImplemented);
    CHECK(Has(error.what(), "acme_abs") && Has(error.what(), "recursive"));
  }
  CHECK(f.host.TakeSeen().empty());
}

struct Write {
  const char* sql;
  Cells seen;
};
void StatementsCanStoreResults() {
  const std::vector<Write> writes{
      {"INSERT INTO m SELECT id + 10, @(x), g FROM t WHERE id > 3", {-2, 0, 3}},
      {"CREATE OR REPLACE TABLE m AS SELECT id, @(x) AS x FROM t", kEveryX},
      {"UPDATE m SET x = @(x)", kEveryX},
      {"UPDATE m SET x = @(x) WHERE id > 3", {-2, 0, 3}},
      // Each clause calls the function for its own rows only.
      {"MERGE INTO m USING t ON m.id = t.id AND t.id > 4 WHEN MATCHED THEN UPDATE SET x = @(t.x) "
       "WHEN NOT MATCHED AND t.id > 3 THEN INSERT VALUES (t.id + 10, @(t.x), 0)", {-2, 0, 3}},
  };
  ForEach(writes, [](const Write& c) {
    Fixture builtin, hosted;
    builtin.session.Execute(Builtin(c.sql));
    hosted.session.Execute(Hosted(c.sql));
    CHECK(hosted.Run("SELECT * FROM m") == builtin.Run("SELECT * FROM m"));
    CHECK(hosted.host.TakeSeen() == c.seen);
  });
}

struct Refused {
  const char* sql;
  const char* reason;  // A part of the message, beside the name of the function.
};
const std::vector<Refused> kRefused{
    // Clauses other than the SELECT list, also when an alias stands for the call. GROUP BY
    // and ORDER BY accept a whole item, but not a part of one or a call of their own.
    {"SELECT id FROM t WHERE @(x) > 2", "WHERE"},
    {"SELECT id, @(x) AS s FROM t WHERE s > 2", "WHERE"},
    {"SELECT a.id FROM t a JOIN t b ON @(a.x) = b.id", "ON"},
    {"SELECT a.id FROM t a LEFT JOIN t b ON a.id = b.id AND @(b.x) > 2", "ON"},
    {"SELECT count(*) FROM t GROUP BY @(x)", "GROUP BY"},
    {"SELECT count(*), max(@(x)) FROM t GROUP BY @(x) + 1", "GROUP BY"},
    {"SELECT g FROM t GROUP BY g HAVING max(@(x)) > 3", "HAVING"},
    {"SELECT g FROM t GROUP BY g HAVING @(max(x)) > 2", "HAVING"},
    {"SELECT @(max(x)) AS s FROM t GROUP BY g HAVING s > 2", "HAVING"},
    {"SELECT g FROM t GROUP BY g ORDER BY @(max(x))", "ORDER BY"},
    {"SELECT rank() OVER (ORDER BY @(max(x))) FROM t GROUP BY g", "OVER"},
    {"SELECT id FROM t QUALIFY row_number() OVER (ORDER BY id) = @(x)", "QUALIFY"},
    {"SELECT id FROM t ORDER BY @(x)", "ORDER BY"},
    {"SELECT id, @(x) FROM t ORDER BY @(x) + id, id", "ORDER BY"},
    {"SELECT DISTINCT ON (@(x)) id FROM t", "DISTINCT ON"},
    {"SELECT row_number() OVER (PARTITION BY @(x) ORDER BY id) FROM t", "OVER"},
    {"SELECT row_number() OVER (ORDER BY @(x), id) FROM t", "OVER"},
    {"SELECT row_number() OVER w FROM t WINDOW w AS (ORDER BY @(x), id)", "OVER"},
    {"SELECT id FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN @(1) PRECEDING AND CURRENT ROW)", "OVER"},
    {"SELECT id FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN @(1) PRECEDING AND CURRENT ROW) QUALIFY sum(x) OVER w > 0", "OVER"},
    {"SELECT 1 AS a LIMIT @(CAST(1 AS BIGINT))", "LIMIT"},
    {"VALUES (@(CAST(-1 AS BIGINT)))", "VALUES"},
    {"INSERT INTO m VALUES (7, @(CAST(-1 AS BIGINT)), 1)", "VALUES"},
    {"DELETE FROM m WHERE @(x) > 2", "WHERE"},
    {"UPDATE m SET g = 0 WHERE @(x) > 2", "WHERE"},
    {"MERGE INTO m USING t ON m.id = @(t.x) WHEN MATCHED THEN DO NOTHING", "ON"},
    {"MERGE INTO m USING (t JOIN t b ON t.id = @(b.x)) ON m.id = t.id WHEN MATCHED THEN DO NOTHING", "ON"},
    {"MERGE INTO m USING t ON m.id = t.id WHEN MATCHED AND @(t.x) > 2 THEN DELETE", "WHEN"},
    // Arguments that do not exist yet right after FROM and WHERE.
    {"SELECT @(max(x) + row_number() OVER (ORDER BY g)) FROM t GROUP BY g", "window"},
    {"SELECT @(row_number() OVER (ORDER BY id)) FROM t", "window"},
    {"SELECT @((SELECT max(x) FROM t))", "subquery"},
    {"SELECT id, @(x + (SELECT max(x) FROM t)) FROM t", "subquery"},
    // Subqueries that read the outer query.
    {"SELECT (SELECT @(b.x) FROM t b WHERE b.id = a.id) FROM t a", "correlated"},
    {"SELECT (SELECT max(@(b.x)) FROM t b WHERE b.id < a.id) FROM t a", "correlated"},
    {"SELECT (SELECT max(b.id + @(a.x)) FROM t b) FROM t a", "correlated"},
    {"SELECT id FROM t a WHERE id IN (SELECT @(b.x) FROM t b WHERE b.g = a.g)", "correlated"},
    {"SELECT a.id, l.s FROM t a CROSS JOIN LATERAL (SELECT @(b.x) AS s FROM t b WHERE b.id = a.id) l", "correlated"},
    // Also if the call reads no column, and a condition above asks for its result.
    {"SELECT a.id, l.s FROM t a CROSS JOIN LATERAL (SELECT @(CAST(-1 AS BIGINT)) AS s FROM t b WHERE b.id < a.id) l WHERE l.s = 1", "correlated"},
    {"SELECT a.id, l.s FROM t a LEFT JOIN LATERAL (SELECT @(CAST(-1 AS BIGINT)) AS s FROM t b WHERE b.id < a.id) l ON l.s = 2", "correlated"},
    // Clauses of such a subquery that Quixote checks but never evaluates.
    {"SELECT id FROM t a WHERE EXISTS (SELECT @(b.x) + (SELECT 1) FROM t b WHERE b.id = a.id)", "correlated"},
    {"SELECT (SELECT b.x AS s FROM t b WHERE b.id = a.id ORDER BY @(s)) FROM t a", "correlated"},
    // Forms that do not need the call for every row.
    {"SELECT CASE WHEN id > 3 THEN @(x) END FROM t", "every row"},
    {"SELECT CASE WHEN id > 3 THEN id ELSE @(x) END FROM t", "every row"},
    {"SELECT CASE WHEN id > 3 THEN id WHEN @(x) > 2 THEN g END FROM t", "every row"},
    {"SELECT CASE id WHEN 1 THEN @(x) END FROM t", "every row"},
    {"SELECT CASE id WHEN 1 THEN g WHEN @(x) THEN id END FROM t", "every row"},
    {"SELECT coalesce(x, @(id)) FROM t", "every row"},
    {"SELECT ifnull(x, @(id)) FROM t", "every row"},
    {"SELECT nvl(x, @(id)) FROM t", "every row"},
    {"SELECT if(id > 3, @(x), g) FROM t", "every row"},
    {"SELECT if(g > 1, @(max(x)), g) FROM t GROUP BY g", "every row"},
    {"SELECT iff(id > 3, g, @(x)) FROM t", "every row"},
    {"SELECT sum(@(x)) FILTER (WHERE id > 3) FROM t", "every row"},
    {"SELECT sum(@(x)) FILTER (WHERE id > 3) OVER (ORDER BY id) FROM t", "every row"},
    {"SELECT 1 + coalesce(x, @(id)) FROM t", "every row"},
    {"SELECT @(CASE WHEN id > 3 THEN @(x) END) FROM t", "every row"},
    // A SELECT that groups. The built-in is a function of the key, the call is not.
    {"SELECT @(x), count(*) FROM t GROUP BY x", "GROUP BY"},
    {"SELECT @(x) AS x, count(*) FROM t GROUP BY x", "GROUP BY"},
    {"SELECT @(CAST(-1 AS BIGINT)), count(*) FROM t", "constant"},
    {"SELECT @(CAST(-1 AS BIGINT)), count(*) FROM t GROUP BY ALL", "constant"},
    // It gets its arguments for each row, before there are elements.
    {"SELECT [@(e) FOR e IN [x, 1]] FROM t", "a function of the host inside of the lambda"},
    {"SELECT [e FOR e IN [x, 1] IF @(e + x) > 1] FROM t", "a function of the host inside of the lambda"},
    // A stored view would outlive the function.
    {"CREATE VIEW v AS SELECT @(x) AS s FROM m", "persistent view"},
    {"CREATE VIEW v AS SELECT id FROM m a WHERE EXISTS (SELECT @(b.x) + (SELECT 1) FROM m b WHERE b.id = a.id)", "persistent view"},
};
// Statements that are wrong with any function fail for the same reason with one of the host.
void MistakesAreNamed() {
  struct Mistake { const char *sql, *reason; };
  ForEach(std::vector<Mistake>{
              {"SELECT g, @(sum(x) + x) FROM t GROUP BY g", "x"},
              {"SELECT g AS x, @(min(x)) AS s FROM t GROUP BY g ORDER BY x + 1", "x"},
              {"SELECT @(sum(x)) AS s FROM t GROUP BY s", "GROUP BY"},
          }, [](const Mistake& c) {
    Fixture f;
    (void)Fails([&] { f.session.Execute(Builtin(c.sql)); });
    const std::string message = Fails([&] { f.session.Execute(Hosted(c.sql)); }).what();
    if (!Has(message, c.reason) || Has(message, "correlated")) throw std::runtime_error(message);
  });
}

void OtherUsesAreRefusedWhilePlanning() {
  ForEach(kRefused, [](const Refused& c) {
    Fixture f;
    f.session.Execute(Builtin(c.sql));
    const std::string message = Fails([&] { f.session.Execute(Hosted(c.sql)); }).what();
    if (!Has(message, "acme_abs") || !Has(message, c.reason)) throw std::runtime_error("got: " + message);
    // Names that the planner makes up mean nothing to the caller.
    if (Has(message, "__")) throw std::runtime_error("internal name in: " + message);
    CHECK(f.host.opens == 0);
  });
}

void NamesAreChecked() {
  Fixture f;
  // Also functions that stand in FROM.
  for (const std::string name : {"abs", "LOWER", "sum", "median", "row_number", "last", "coalesce", "if", "date_add",
                                 "sin", "atan2", "xor", "range", "Generate_Series", "read_parquet"}) {
    const auto error = Fails([&] { f.session.RegisterFunction(name, {{Type::Int64}, Type::Int64, f.open()}); });
    if (error.code() != ErrorCode::Invalid || !Has(error.what(), name) || !Has(error.what(), "built-in"))
      throw std::runtime_error(name + ": got: " + error.what());
  }
  // Names that no statement can call, or that the parser uses itself.
  for (const std::string name : {"", "1abs", "my abs", "a.b", "abs(1) --", "__list_literal"})
    CHECK(Fails([&] { f.session.RegisterFunction(name, {{Type::Int64}, Type::Int64, f.open()}); }).code() ==
          ErrorCode::Invalid);
  CHECK(Fails([&] { f.session.RegisterFunction("acme_now", {{}, Type::Int64, f.open()}); }).code() == ErrorCode::Invalid);
  CHECK(Fails([&] { f.session.RegisterFunction("acme_none", {{Type::Int64}, Type::Int64, {}}); }).code() ==
        ErrorCode::Invalid);
  // None of that changed what the session has.
  CHECK(f.Run("SELECT abs(x) FROM t WHERE id = 1") == Rows{{5}});
  CHECK(f.host.opens == 0);
  CHECK(f.Run("SELECT ACME_Abs(x) FROM t WHERE id = 1") == Rows{{5}});
  CHECK(f.host.opens == 1);
}

void FunctionsBelongToOneSession() {
  Fixture f;
  Host second;
  const auto planned = f.session.Sql("SELECT acme_abs(x) FROM t");
  f.session.RegisterFunction("ACME_ABS", {{Type::Int64}, Type::Int64,
                             [&](const CallRequest&) { return std::make_shared<AbsEvaluator>(second); }});
  CHECK(f.Run("SELECT acme_abs(x) FROM t WHERE id = 1") == Rows{{5}});
  CHECK(second.opens == 1 && f.host.opens == 0);
  CHECK(f.session.UnregisterFunction("Acme_Abs"));
  CHECK(!f.session.UnregisterFunction("acme_abs"));
  CHECK(Has(Fails([&] { f.session.Sql("SELECT acme_abs(x) FROM t"); }).what(), "unknown SQL function: acme_abs"));
  // The statement keeps the function it was planned with.
  planned.Collect();
  CHECK(f.host.opens == 1 && f.host.TakeSeen() == kEveryX);

  Session other(f.runtime, 16 << 20);
  f.session.RegisterFunction("acme_abs", {{Type::Int64}, Type::Int64, f.open()});
  CHECK(Has(Fails([&] { other.Sql("SELECT acme_abs(CAST(1 AS BIGINT))"); }).what(), "unknown SQL function: acme_abs"));
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"accepted calls", AcceptedCallsSeeEachRowOnce},   {"plain limit", APlainLimitSendsOnlyItsRows},
      {"no rows", NoRowsMeansNoCall},                    {"planning", PlanningNeverCallsTheHost},
      {"writes", StatementsCanStoreResults},             {"refused calls", OtherUsesAreRefusedWhilePlanning},
      {"mistakes", MistakesAreNamed},
      {"names", NamesAreChecked},                        {"sessions", FunctionsBelongToOneSession},
      {"parameters", AStatementCanHaveParameters},       {"conversions", ArgumentsConvertAsElsewhereInSql},
      {"lists", ListsOfAGroupReachTheHost},
      {"batches", BatchesStaySmall},                     {"errors", ErrorsFromTheHostReachTheCaller},
      {"cancel", ACancelEndsTheCall},                    {"cancel in open", ACancelDuringOpenPreventsTheCall},
      {"late cancel", ALateCancelPreventsTheCall},       {"waiting source", OneWorkerReadsNothingAheadOfACall},
      {"limit cancels", ALimitStopsACallItDoesNotNeed},  {"limit spares", ALimitSparesLaterBatches},
      {"calls and spills", QueriesCallAndSpillAtTheSameTime}, {"lifetime", TheSessionLetsGoOfAFunction},
      {"recursion", ARecursionCallsTheHostInItsSeedAlone}, {"evaluator back", AStoppedCallGivesItsEvaluatorBack},
      {"wake", AStepWakesOthersWithoutItsLocks},
      {"free", AStepFreesBatchesWithoutItsLocks},          {"stopped step", AStoppedStepTellsItsToken},
      {"context", AStepLeavesItsContextFree},          {"finished rows", RowsDoNotWaitForACall},
#ifdef QUIXOTE_TEST_PARQUET
      {"Parquet decimals", DecimalsFromParquetArriveWhole},
#endif
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
