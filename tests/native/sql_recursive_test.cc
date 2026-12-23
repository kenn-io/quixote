// SPDX-License-Identifier: MIT
// WITH RECURSIVE where the text of the statement or of a view is gone before the query runs. The rows
// themselves are compared with DuckDB in tests/python/test_sql_recursive.py.
#include <algorithm>
#include <iostream>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

using namespace quixote;

namespace {
// Plans a copy of the text and overwrites that copy before it returns.
Query Plan(const Session& session, const std::string& text) {
  std::string copy = text;
  auto query = session.Sql(copy);
  std::ranges::fill(copy, '#');
  return query;
}
void Execute(Session& session, const std::string& text) {
  std::string copy = text;
  session.Execute(copy);
  std::ranges::fill(copy, '#');
}
std::vector<Cell> Sorted(const Query& query, std::size_t column) {
  auto values = Values(query.Collect(), column);
  std::ranges::sort(values);
  return values;
}
std::vector<std::string> Names(const Query& query) {
  std::vector<std::string> names;
  for (const auto& field : query.schema().fields) names.push_back(field.name);
  return names;
}

// Columns without an alias are named after their text, in the first part, in the last and in a view.
void TestNamesAfterTheTextIsGone(std::size_t workers) {
  Session session(MakeTestRuntime({.cpu_threads = workers}));
  const std::string recursion = "WITH RECURSIVE r AS (SELECT 1 + 1, abs(-7) UNION ALL "
                                "SELECT \"1 + 1\" + 1, \"abs(-7)\" * 2 FROM r WHERE \"1 + 1\" + 0 < 4) ";
  const auto query = Plan(session, recursion + "SELECT * FROM r");
  CHECK(Names(query) == std::vector<std::string>({"1 + 1", "abs(-7)"}));
  CHECK(Sorted(query, 0) == std::vector<Cell>({2, 3, 4}) && Sorted(query, 1) == std::vector<Cell>({7, 14, 28}));

  Execute(session, "CREATE VIEW v AS " + recursion + "SELECT *, \"1 + 1\" * 10 FROM r");
  const auto twice = Plan(session, "SELECT x.*, y.\"abs(-7)\" - 1 FROM v x JOIN v y ON x.\"1 + 1\" = y.\"1 + 1\" + 1");
  CHECK(Names(twice) == std::vector<std::string>({"1 + 1", "abs(-7)", "\"1 + 1\" * 10", "y.\"abs(-7)\" - 1"}));
  CHECK(Sorted(twice, 0) == std::vector<Cell>({3, 4}) && Sorted(twice, 3) == std::vector<Cell>({6, 13}));
  // A recursion over a view that has one, which its first and its last part read.
  const auto both = Plan(session, "WITH RECURSIVE r(n) AS (SELECT min(\"1 + 1\") FROM v UNION "
                                  "SELECT v.\"1 + 1\" + 1 FROM v JOIN r ON v.\"1 + 1\" = n) SELECT n + 0 FROM r");
  CHECK(Names(both) == std::vector<std::string>({"n + 0"}) && Sorted(both, 0) == std::vector<Cell>({2, 3, 4, 5}));
}

// A subquery in the last part is planned with the names of the rounds.
void TestSubqueriesInTheLastPart(std::size_t workers) {
  Session session(MakeTestRuntime({.cpu_threads = workers}));
  Execute(session, "CREATE TABLE e AS SELECT * FROM (VALUES (1, 2), (2, 3), (3, 1), (2, 5), (8, 9)) v(a, b)");
  const auto query = Plan(session, "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT (SELECT max(b) - 0 FROM e WHERE a = r.n) "
                                   "FROM r WHERE EXISTS (SELECT a + b FROM e WHERE e.a >= r.n AND e.b > r.n)) SELECT * FROM r");
  CHECK(Sorted(query, 0) == std::vector<Cell>({{}, 1, 2, 5}));
}

// The planner plans the last part again until the columns that start as NULL have a type. Nothing of an
// earlier attempt may stay in the plan.
void TestColumnsThatStartAsNull(std::size_t workers) {
  Session session(MakeTestRuntime({.cpu_threads = workers}));
  Execute(session, "CREATE TABLE e AS SELECT * FROM (VALUES (1), (2), (NULL)) v(a)");
  const auto query = Plan(session, "SELECT a, (WITH RECURSIVE r(k, x, y) AS (SELECT 0, NULL, NULL UNION SELECT k + 1, y, x FROM r "
                                   "WHERE k < 3 AND (SELECT max(k) FROM r) < 3) SELECT count(*) FROM r WHERE x = e.a) FROM e");
  CHECK(Sorted(query, 1) == std::vector<Cell>({0, 0, 0}));
}
}  // namespace

int main() {
  try {
    for (const std::size_t workers : {1, 4}) {
      TestNamesAfterTheTextIsGone(workers);
      TestSubqueriesInTheLastPart(workers);
      TestColumnsThatStartAsNull(workers);
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
  return 0;
}
