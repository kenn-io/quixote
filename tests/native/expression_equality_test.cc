// SPDX-License-Identifier: MIT
// When the planner takes two expressions of a statement for the same. It then computes them once, and it finds a group key
// in the SELECT list. Too strict costs time or refuses a statement, and too loose gives wrong rows.
#include <iostream>
#include <set>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

#include "array_fixture.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "sql/ast.h"
#include "sql/planner_internal.h"

using namespace quixote;
using namespace quixote::sql;

namespace {
struct Pair {
  const char *a, *b;
  bool same;
};

const Pair kPairs[]{
    // Names have no case, and quotes do not matter. But "current_date" is a column, and current_date can be the day.
    {"x", "X", true}, {"x", "\"x\"", true}, {"\"x\"", "\"X\"", true}, {"t.x", "T.\"X\"", true}, {"x", "y", false}, {"t.x", "u.x", false},
    {"t.x", "x", false}, {"current_date", "CURRENT_DATE", true}, {"current_date", "\"current_date\"", false},
    {"current_timestamp", "\"current_timestamp\"", false}, {"\"current_date\"", "\"CURRENT_DATE\"", true},
    {"\"a:b\".c", "a.\"b:c\"", false}, {"max(\"a:b\".c)", "max(a.\"b:c\")", false},
    // Constants.
    {"1", "2", false}, {"1", "1.0", false}, {"1e5", "1E5", true}, {"'a'", "'a'", true}, {"'a'", "'A'", false}, {"'1'", "1", false},
    {"TRUE", "true", true}, {"TRUE", "FALSE", false}, {"NULL", "null", true}, {"DATE '2026-01-02'", "date '2026-01-02'", true},
    {"DATE '2026-01-02'", "DATE '2026-01-03'", false}, {"DATE '0001-01-01 (BC)'", "DATE '0001-01-01 (bc)'", false}, {"TIMESTAMP '2026-01-02 03:04:05'", "timestamp '2026-01-02 03:04:05'", true},
    {"TIMESTAMP '2026-01-02 03:04:05'", "TIMESTAMP '2026-01-02 03:04:06'", false}, {"DATE '2026-01-02'", "TIMESTAMP '2026-01-02 00:00:00'", false},
    {"x + INTERVAL 1 DAY", "x + interval 1 day", true}, {"x + INTERVAL 1 DAY", "x + INTERVAL 2 DAY", false},
    {"x + INTERVAL 1 DAY", "x + INTERVAL 1 HOUR", false}, {"DECIMAL '1.5'", "decimal '1.5'", true}, {"DECIMAL '1.5'", "DECIMAL '1.6'", false},
    {"$1", "$1", true}, {"$1", "$2", false},
    // Operators.
    {"-x", "- X", true}, {"-x", "x", false}, {"NOT x", "-x", false}, {"x + y", "X+Y", true}, {"x + y", "y + x", false}, {"x + y", "x - y", false},
    {"x AND y", "x and y", true}, {"x AND y", "x OR y", false}, {"x IS NULL", "x is null", true}, {"x IS NULL", "x IS NOT NULL", false},
    {"x IS TRUE", "x is true", true}, {"x IS TRUE", "x IS FALSE", false}, {"x IS TRUE", "x IS NOT TRUE", false},
    {"x BETWEEN 1 AND 2", "x between 1 and 2", true}, {"x BETWEEN 1 AND 2", "x NOT BETWEEN 1 AND 2", false},
    {"x BETWEEN 1 AND 2", "x BETWEEN SYMMETRIC 1 AND 2", false}, {"s LIKE 'a%'", "S like 'a%'", true}, {"s LIKE 'a%'", "s LIKE 'A%'", false},
    {"s LIKE 'a%'", "s ILIKE 'a%'", false}, {"s LIKE 'a%'", "s NOT LIKE 'a%'", false}, {"s LIKE 'a!%' ESCAPE '!'", "s LIKE 'a!%' ESCAPE '#'", false},
    {"x IN (1, 2)", "X in (1,2)", true}, {"x IN (1, 2)", "x IN (2, 1)", false}, {"x IN (1, 2)", "x NOT IN (1, 2)", false},
    {"(x, y) IN ((1, 2), (3, 4))", "(X, Y) IN ((1, 2), (3, 4))", true}, {"(x, y) IN ((1, 2), (3, 4))", "(y, x) IN ((1, 2), (3, 4))", false},
    {"CASE x WHEN 1 THEN 2 END", "case X when 1 then 2 end", true}, {"CASE x WHEN 1 THEN 2 END", "CASE x WHEN 1 THEN 2 ELSE 3 END", false},
    {"CASE x WHEN 1 THEN 2 END", "CASE WHEN x THEN 1 ELSE 2 END", false},
    // A type counts and not how it is written. The names of fields have a case, because typeof() and the result show it.
    {"x::INT", "x::int", true}, {"x::INT", "CAST(X AS INTEGER)", true}, {"x::INT", "x::int4", true}, {"x::INT", "x::BIGINT", false},
    {"x::INT", "y::INT", false}, {"x::INT", "TRY_CAST(x AS INT)", false}, {"x::VARCHAR", "x::TEXT", true}, {"x::DECIMAL(10, 2)", "x::numeric(10,2)", true},
    {"x::DECIMAL", "x::DECIMAL(18, 3)", true}, {"x::DECIMAL(10, 2)", "x::DECIMAL(10, 3)", false}, {"x::TIMESTAMP", "x::TIMESTAMP(6)", true},
    {"x::TIMESTAMP", "x::TIMESTAMP(3)", false}, {"x::TIMESTAMP(3)", "x::TIMESTAMP_MS", true}, {"x::TIMESTAMP", "x::TIMESTAMPTZ", false},
    {"x::INT[]", "x::integer[]", true}, {"x::INT[]", "x::INT", false}, {"x::INT[]", "x::INT[][]", false}, {"x::INT[]", "x::BIGINT[]", false},
    {"x::STRUCT(a INT)", "x::struct(a integer)", true}, {"x::STRUCT(a INT)", "x::STRUCT(\"a\" INT)", true}, {"x::STRUCT(a INT)", "x::STRUCT(A INT)", false},
    {"x::STRUCT(a INT)", "x::STRUCT(\"A\" INT)", false}, {"x::STRUCT(a INT)", "x::STRUCT(a BIGINT)", false},
    {"x::STRUCT(a INT, b INT)", "x::STRUCT(b INT, a INT)", false}, {"x::STRUCT(a INT, b INT)", "x::STRUCT(\"a: int32, b\" INT)", false}, {"x::STRUCT(a INT)[]", "x::STRUCT(A INT)[]", false},
    {"x::STRUCT(a STRUCT(b INT))", "x::STRUCT(a STRUCT(B INT))", false}, {"x::MAP(VARCHAR, INT)", "x::map(text, integer)", true},
    {"x::MAP(VARCHAR, INT)", "x::MAP(VARCHAR, BIGINT)", false}, {"x::MAP(INT, STRUCT(a INT))", "x::MAP(INT, STRUCT(A INT))", false},
    // Calls, with all that can stand beside the arguments.
    {"abs(x)", "ABS(X)", true}, {"abs(x)", "sqrt(x)", false}, {"abs(x)", "abs(y)", false}, {"count(*)", "COUNT(*)", true}, {"count(*)", "count(x)", false},
    {"count(DISTINCT x)", "count(distinct x)", true}, {"count(DISTINCT x)", "count(x)", false},
    {"sum(x) FILTER (WHERE y > 1)", "sum(x) filter (where y > 1)", true}, {"sum(x) FILTER (WHERE y > 1)", "sum(x) FILTER (WHERE y > 2)", false},
    {"sum(x) FILTER (WHERE y > 1)", "sum(x)", false}, {"list(x ORDER BY y)", "list(x order by y)", true}, {"list(x ORDER BY y)", "list(x ORDER BY y DESC)", false},
    {"list(x ORDER BY y)", "list(x ORDER BY y NULLS FIRST)", false}, {"list(x ORDER BY y)", "list(x, y)", false},
    {"struct_pack(a := x)", "struct_pack(a := X)", true}, {"struct_pack(a := x)", "struct_pack(A := x)", false},
    {"struct_pack('ab0:1:x')", "struct_pack(\"7:ab\" := x)", false},
    {"struct_pack('ab4:1:x')", "{'7:ab': 'x'}", false}, {"{'a': x}", "{'A': x}", false},
    {"rank() OVER (ORDER BY x)", "RANK() over (order by X)", true}, {"rank() OVER (ORDER BY x)", "rank() OVER (ORDER BY x DESC)", false},
    {"rank() OVER (ORDER BY x)", "rank() OVER (ORDER BY x NULLS FIRST)", false}, {"rank() OVER (ORDER BY x)", "rank() OVER (PARTITION BY y ORDER BY x)", false},
    {"rank() OVER w", "rank() OVER W", true}, {"rank() OVER w", "rank() OVER v", false},
    {"rank() OVER (ORDER BY x::STRUCT(a INT))", "rank() OVER (ORDER BY x::STRUCT(A INT))", false},
    {"sum(x) OVER (ORDER BY y ROWS 1 PRECEDING)", "sum(x) OVER (ORDER BY y rows 1 preceding)", true},
    {"sum(x) OVER (ORDER BY y ROWS 1 PRECEDING)", "sum(x) OVER (ORDER BY y ROWS 2 PRECEDING)", false},
    {"sum(x) OVER (ORDER BY y ROWS 1 PRECEDING)", "sum(x) OVER (ORDER BY y RANGE 1 PRECEDING)", false},
    {"sum(x) OVER (ORDER BY y ROWS 1 PRECEDING)", "sum(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)", false},
    {"sum(x) OVER (ORDER BY y ROWS 1 PRECEDING)", "sum(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES)", false},
    {"lag(x) OVER (ORDER BY y)", "lag(x IGNORE NULLS) OVER (ORDER BY y)", false},
    // Elements. The type of the value is not known, and the keys of a map have a case.
    {"l[1]", "L[1]", true}, {"l[1]", "l[2]", false}, {"l[1:2]", "l[1:2]", true}, {"l[1:2]", "l[1:3]", false}, {"m['a']", "m['A']", false},
    {"l[1].a", "l[1]['a']", true}, {"l[1].a", "l[1].A", false},
    // Each subquery is its own, because nobody looks inside.
    {"(SELECT 1)", "(SELECT 1)", false}, {"EXISTS (SELECT 1)", "EXISTS (SELECT 1)", false}, {"x IN (SELECT 1)", "x IN (SELECT 1)", false},
    {"x > ALL (SELECT 1)", "x > ALL (SELECT 1)", false},
};

std::vector<ExprAst> Parse(const std::string& sql) {
  const auto statement = ParseStatement(sql);
  std::vector<ExprAst> parsed;
  for (const auto& item : std::get<SelectAst>(std::get<QueryAst>(statement.body).body).items) parsed.push_back(item.expr);
  return parsed;
}

void Kinds(const ExprAst& ast, std::set<ExprKind>& seen) {
  seen.insert(ast.kind);
  for (const auto& arg : ast.args) Kinds(arg, seen);
}

int failed = 0;
void Expect(bool holds, const std::string& what) {
  if (holds) return;
  std::cerr << what << '\n';
  ++failed;
}

// Each of these computes several aggregates or windows, and some of them twice. If all signatures are the same, the
// comparison alone keeps them apart.
void ASignatureOnlyFindsCandidates() {
  const char* const queries[]{
      "SELECT g, sum(x) AS a, sum(y) AS b, sum(x) AS c, count(*) AS d, max(x + y) AS e, min(x) AS f FROM t GROUP BY g ORDER BY g",
      "SELECT sum(x) FILTER (WHERE y > 1) AS a, sum(x) FILTER (WHERE y > 2) AS b, count(DISTINCT g) AS c, count(g) AS d FROM t",
      "SELECT g, sum(x) AS a FROM t GROUP BY g HAVING max(y) > 1 AND sum(x) > 1 ORDER BY max(x) DESC, g",
      "SELECT (SELECT 1) AS n, max(x + n) AS a, max(y + n) AS b, max(x + n) + 1 AS c, min(x + (SELECT 5)) AS d FROM t",
      "SELECT g, max(x + (SELECT 1)) AS a, max(x + (SELECT 2)) AS b FROM t GROUP BY g ORDER BY a + b, g",
      "SELECT g, sum(x) AS a, rank() OVER (ORDER BY sum(x)) AS b, rank() OVER (ORDER BY sum(y) DESC) AS c, sum(sum(x)) OVER () AS d FROM t GROUP BY g ORDER BY g",
      "SELECT count(*) FILTER (WHERE typeof(NULL::STRUCT(a INT)) = 'STRUCT(a INTEGER)') AS a,"
      " count(*) FILTER (WHERE typeof(NULL::STRUCT(A INT)) = 'STRUCT(a INTEGER)') AS b FROM t",
      "SELECT max(\"a:b\".c) AS a, max(a.\"b:c\") AS b FROM (VALUES (1)) \"a:b\"(c), (VALUES (2)) a(\"b:c\")",
      "SELECT length(typeof(any_value(struct_pack('ab0:1:x')))) AS a, length(typeof(any_value(struct_pack(\"7:ab\" := x)))) AS b FROM t",
      "SELECT x::INT % 2 AS a, sum(y::BIGINT) AS b, sum(y::INT) AS c, max(y::DECIMAL(10, 2))::INT AS d FROM t GROUP BY x::INTEGER % 2 ORDER BY a",
      "SELECT DISTINCT max(l[1].a) AS a FROM (SELECT [{'a': x}] AS l FROM t) ORDER BY max(l[1]['a'])",
      "SELECT DISTINCT ON (g) g, max(y) AS a, min(y) AS b FROM t GROUP BY g, x ORDER BY g, max(y) + min(y) DESC",
  };
  Session session(MakeTestRuntime({2, 1, 64 << 20}), 16 << 20);
  session.Execute("CREATE TABLE t AS SELECT i % 3 AS g, i AS x, i * i % 7 AS y FROM range(20) r(i)");
  const auto run = [&](const std::string& sql) {
    const auto result = session.Sql(sql).Collect();
    std::vector<std::vector<Cell>> columns;
    // As numbers, whatever their type.
    session.RegisterTable("result", result);
    std::string names;
    for (const auto& field : result.schema().fields) names += (names.empty() ? "" : ", ") + ("CAST(\"" + field.name + "\" AS BIGINT) AS \"" + field.name + "\"");
    const auto numbers = session.Sql("SELECT " + names + " FROM result").Collect();
    for (size_t c = 0; c < numbers.schema().fields.size(); ++c) columns.push_back(Values(numbers, c));
    return columns;
  };
  for (const std::string sql : queries) {
    const auto expected = run(sql);
    signature_length = 0;
    const auto columns = run(sql);
    signature_length = SIZE_MAX;
    Expect(columns == expected, sql + ": another result if all signatures are the same");
  }
  // The pairs with one text, which gave the value of the first twice.
  Expect(run(queries[6]) == std::vector<std::vector<Cell>>{{20}, {0}}, "two casts to a struct");
  Expect(run(queries[7]) == std::vector<std::vector<Cell>>{{1}, {2}}, "two names with a colon");
  const auto packed = run(queries[8]);
  Expect(packed[0] != packed[1], "two kinds of struct_pack");
}
}  // namespace

int main() {
  ASignatureOnlyFindsCandidates();
  std::set<ExprKind> seen;
  for (const auto& pair : kPairs) {
    const std::string shown = std::string(pair.a) + " | " + pair.b;
    try {
      const auto parsed = Parse(std::string("SELECT ") + pair.a + ", " + pair.b);
      const auto &a = parsed.at(0), &b = parsed.at(1);
      Expect(AstStructurallyEqual(a, b) == pair.same && AstStructurallyEqual(b, a) == pair.same, shown + (pair.same ? ": not the same" : ": the same"));
      // Others can have the same signature too.
      Expect(!pair.same || AstSignature(a) == AstSignature(b), shown + ": the signatures differ");
      for (const auto& one : parsed) {
        const auto copy = one;  // what an alias makes
        Expect(AstStructurallyEqual(one, copy) && AstSignature(one) == AstSignature(copy), shown + ": a copy is not the same");
        Kinds(one, seen);
      }
    } catch (const std::exception& error) {
      Expect(false, shown + ": " + error.what());
    }
  }
  // Every kind that the parser makes has a pair above.
  for (int kind = 0; kind <= static_cast<int>(ExprKind::Tuple); ++kind)
    Expect(seen.contains(static_cast<ExprKind>(kind)) || static_cast<ExprKind>(kind) == ExprKind::Outer, "no pair has the kind " + std::to_string(kind));
  return failed != 0;
}
