// SPDX-License-Identifier: MIT
// Session::RegisterFunction: SQL calls a function that the host evaluates.
//
// The host function here does what the built-in abs() does. So a statement with `@(`
// for the function name can run both ways: an accepted one must give the same answer
// with either, and a refused one must be valid with abs(), or its error proves nothing.
#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

using namespace quixote;

namespace {
using Cells = std::vector<Cell>;
using Rows = std::vector<Cells>;

const Schema kInput{{{"id", Type::Int64, false, {}}, {"x", Type::Int64, true, {}}, {"g", Type::Int64, false, {}}}, {}};
const Schema kResult{{{"result", Type::Int64, true, {}}}, {}};
// What the host gets when it sees column x of every row of the table t, sorted.
const Cells kEveryX{{}, -5, -2, 0, 3, 3};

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
  Fixture() {
    session.RegisterTable("t", Table::FromBatches(kInput, {
        FixtureBatch(kInput, {{1, 2}, {-5, 3}, {1, 1}}), FixtureBatch(kInput, {{}, {}, {}}),
        FixtureBatch(kInput, {{3, 4, 5, 6}, {{}, -2, 3, 0}, {2, 2, 2, 1}})}));
    session.Execute("CREATE TABLE m AS SELECT * FROM t");
    session.RegisterFunction("acme_abs", {Type::Int64}, Type::Int64, open());
  }
  std::function<std::shared_ptr<FunctionEvaluator>()> open() {
    return [this] { return std::make_shared<AbsEvaluator>(host); };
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
    {"SELECT @(x) FROM t UNION ALL SELECT @(x) FROM t WHERE id = 1", {{}, -5, -5, -2, 0, 3, 3}},
    {"SELECT @(CAST(2 AS BIGINT)) FROM t WHERE id < 3", {2, 2}},
    {"SELECT @(CAST(-7 AS BIGINT))", {-7}},
    // Inside expressions, aggregates and window functions.
    {"SELECT id, @(x) + 1 > 3 OR id = 1 FROM t", kEveryX},
    {"SELECT sum(@(x)), count(@(x)) FROM t", kEveryX},
    {"SELECT g, avg(@(x)) FROM t GROUP BY g", kEveryX},
    {"SELECT sum(@(x)) + sum(x) FILTER (WHERE id > 3) FROM t", kEveryX},
    {"SELECT id, sum(@(x)) OVER (ORDER BY id) FROM t", kEveryX},
    // A call inside a call sees the results of the inner one. Equal calls run once.
    {"SELECT @(@(x) - 4) FROM t", {{}, {}, -5, -4, -2, -2, -1, -1, 0, 1, 3, 3}},
    {"SELECT @(x) * @(x) - @(t.x) FROM t", kEveryX},
    {"SELECT @(x), @(-x) FROM t", {{}, {}, -5, -3, -3, -2, 0, 0, 2, 3, 3, 5}},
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
    // Conditional forms that need the call for every row.
    {"SELECT coalesce(@(x), id) FROM t", kEveryX},
    {"SELECT CASE WHEN @(x) > 2 THEN @(x) ELSE id END FROM t", kEveryX},
    {"SELECT CASE @(x) WHEN 3 THEN id ELSE g END FROM t", kEveryX},
    {"SELECT if(@(x) > 2, id, g) FROM t", kEveryX},
    {"SELECT nullif(id, @(x)) FROM t", kEveryX},
    {"SELECT count(*) FILTER (WHERE @(x) > 2) FROM t", kEveryX},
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
  // DISTINCT needs more input than it returns, so the LIMIT must stay above it.
  CHECK(f.Run("SELECT DISTINCT acme_abs(x) FROM t LIMIT 5").size() == 5);
  CHECK(f.Run("SELECT DISTINCT ON (g) g, acme_abs(x) FROM t LIMIT 2").size() == 2);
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
  CHECK(f.Run("SELECT a.s FROM scored a JOIN scored b ON a.id = b.id WHERE a.id = 1") == Rows{{5}});
  CHECK(f.host.TakeSeen().size() == 12);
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
    {"SELECT id FROM t QUALIFY row_number() OVER (ORDER BY id) = @(x)", "QUALIFY"},
    {"SELECT id FROM t ORDER BY @(x)", "ORDER BY"},
    {"SELECT id, @(x) FROM t ORDER BY @(x) + id, id", "ORDER BY"},
    {"SELECT DISTINCT ON (@(x)) id FROM t", "DISTINCT ON"},
    {"SELECT row_number() OVER (PARTITION BY @(x) ORDER BY id) FROM t", "OVER"},
    {"SELECT row_number() OVER (ORDER BY @(x), id) FROM t", "OVER"},
    {"SELECT row_number() OVER w FROM t WINDOW w AS (ORDER BY @(x), id)", "OVER"},
    {"VALUES (@(CAST(-1 AS BIGINT)))", "VALUES"},
    {"INSERT INTO m VALUES (7, @(CAST(-1 AS BIGINT)), 1)", "VALUES"},
    {"DELETE FROM m WHERE @(x) > 2", "WHERE"},
    {"UPDATE m SET g = 0 WHERE @(x) > 2", "WHERE"},
    // Arguments that do not exist yet right after FROM and WHERE.
    {"SELECT @(max(x)) FROM t", "aggregate"},
    {"SELECT @(row_number() OVER (ORDER BY id)) FROM t", "window"},
    {"SELECT @((SELECT max(x) FROM t))", "subquery"},
    {"SELECT id, @(x + (SELECT max(x) FROM t)) FROM t", "subquery"},
    // Subqueries that read the outer query.
    {"SELECT (SELECT @(b.x) FROM t b WHERE b.id = a.id) FROM t a", "correlated"},
    {"SELECT (SELECT max(@(b.x)) FROM t b WHERE b.id < a.id) FROM t a", "correlated"},
    {"SELECT (SELECT max(b.id + @(a.x)) FROM t b) FROM t a", "correlated"},
    {"SELECT id FROM t a WHERE id IN (SELECT @(b.x) FROM t b WHERE b.g = a.g)", "correlated"},
    {"SELECT a.id, l.s FROM t a CROSS JOIN LATERAL (SELECT @(b.x) AS s FROM t b WHERE b.id = a.id) l", "correlated"},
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
    // A stored view would outlive the function.
    {"CREATE VIEW v AS SELECT @(x) AS s FROM m", "persistent view"},
};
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
  for (const std::string name : {"abs", "LOWER", "sum", "median", "row_number", "last", "coalesce", "if"}) {
    const auto error = Fails([&] { f.session.RegisterFunction(name, {Type::Int64}, Type::Int64, f.open()); });
    if (error.code() != ErrorCode::Invalid || !Has(error.what(), name) || !Has(error.what(), "built-in"))
      throw std::runtime_error(name + ": got: " + error.what());
  }
  // Names that no statement can call, or that the parser uses itself.
  for (const std::string name : {"", "1abs", "my abs", "a.b", "select", "abs(1) --", "__list_literal"})
    CHECK(Fails([&] { f.session.RegisterFunction(name, {Type::Int64}, Type::Int64, f.open()); }).code() ==
          ErrorCode::Invalid);
  CHECK(Fails([&] { f.session.RegisterFunction("acme_now", {}, Type::Int64, f.open()); }).code() == ErrorCode::Invalid);
  CHECK(Fails([&] { f.session.RegisterFunction("acme_none", {Type::Int64}, Type::Int64, {}); }).code() ==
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
  f.session.RegisterFunction("ACME_ABS", {Type::Int64}, Type::Int64,
                             [&] { return std::make_shared<AbsEvaluator>(second); });
  CHECK(f.Run("SELECT acme_abs(x) FROM t WHERE id = 1") == Rows{{5}});
  CHECK(second.opens == 1 && f.host.opens == 0);
  CHECK(f.session.UnregisterFunction("Acme_Abs"));
  CHECK(!f.session.UnregisterFunction("acme_abs"));
  CHECK(Has(Fails([&] { f.session.Sql("SELECT acme_abs(x) FROM t"); }).what(), "unknown SQL function: acme_abs"));
  // The statement keeps the function it was planned with.
  planned.Collect();
  CHECK(f.host.opens == 1 && f.host.TakeSeen() == kEveryX);

  Session other(f.runtime, 16 << 20);
  f.session.RegisterFunction("acme_abs", {Type::Int64}, Type::Int64, f.open());
  CHECK(Has(Fails([&] { other.Sql("SELECT acme_abs(CAST(1 AS BIGINT))"); }).what(), "unknown SQL function: acme_abs"));
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"accepted calls", AcceptedCallsSeeEachRowOnce},   {"plain limit", APlainLimitSendsOnlyItsRows},
      {"no rows", NoRowsMeansNoCall},                    {"planning", PlanningNeverCallsTheHost},
      {"writes", StatementsCanStoreResults},             {"refused calls", OtherUsesAreRefusedWhilePlanning},
      {"names", NamesAreChecked},                        {"sessions", FunctionsBelongToOneSession},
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
