"""Aliases of a SELECT in its later items and in other clauses, names that several outputs share, and ORDER BY ALL."""
import functools

SETUP = ["CREATE TABLE t (k BIGINT, v BIGINT)", "INSERT INTO t VALUES (1, 10), (1, 20), (2, 30), (2, NULL), (3, 50), (NULL, 60)",
         "CREATE TABLE u (k BIGINT, w BIGINT)", "INSERT INTO u VALUES (1, 100), (2, 200), (2, 201), (5, 500)",
         "CREATE TABLE r (g BIGINT, v BIGINT, s STRUCT(v BIGINT, \"Big\" BIGINT, n STRUCT(w BIGINT)))",
         "INSERT INTO r VALUES (1, 5, {'v': 3, 'Big': 4, 'n': {'w': 7}}), (1, 6, {'v': 3, 'Big': 4, 'n': {'w': 7}}), (2, 1, {'v': 3, 'Big': 4, 'n': {'w': 7}})"]

# An alias in a later item of SELECT.
EARLIER = [
    "SELECT k AS a, a + 1 AS b, b * 2 AS x2 FROM t WHERE v = 30",
    # An input column wins over an alias of the same name.
    "SELECT v + 1 AS k, k + 1 AS x1 FROM t WHERE v = 30",
    "SELECT k + 1 AS k, k AS z FROM t WHERE v = 30",
    'SELECT k AS "Mixed Name", "mixed name" + 1 AS x1 FROM t WHERE v = 30',
    "SELECT 1 AS a, a + 1 AS b, b + 1 AS x2",
    "SELECT k AS a, sum(a) AS x1 FROM t GROUP BY k ORDER BY 1",
    "SELECT k AS a, count(*) FILTER (WHERE a > 1) AS x1 FROM t GROUP BY ALL ORDER BY 1",
    "SELECT sum(v) AS total, total / 2 AS x1 FROM t",
    "SELECT k AS a, sum(v) AS total, total + a AS x2 FROM t GROUP BY a ORDER BY 1",
    "SELECT v AS a, row_number() OVER (ORDER BY a DESC) AS rn, rn + 1 AS x2 FROM t WHERE k = 1 ORDER BY 1",
    "SELECT k AS a, (sum(v) OVER w)::BIGINT AS x1 FROM t WHERE k < 3 WINDOW w AS (PARTITION BY a) ORDER BY v",
    "SELECT k AS a, a IN (SELECT k FROM u) AS x1 FROM t WHERE v > 20 ORDER BY v",
    "SELECT k AS a, CASE WHEN a > 1 THEN 'x' ELSE 'y' END AS x1 FROM t WHERE v < 40 ORDER BY v",
    "SELECT k AS current_date, current_date + 1 AS x1 FROM t WHERE v = 30",
]
HAVING = [
    "SELECT k, count(*) AS c FROM t GROUP BY k HAVING c > 1 ORDER BY k",
    "SELECT k, count(*) AS c FROM t GROUP BY k HAVING c > 1 AND k > 1",
    "SELECT count(*) AS c FROM t HAVING c > 1",
    # A grouped input column wins over an alias of the same name; an ungrouped one does not.
    "SELECT k + 1 AS k, count(*) AS x1 FROM t GROUP BY t.k HAVING k > 2",
    "SELECT k + 1 AS k, count(*) AS x1 FROM t GROUP BY 1 HAVING k > 2 ORDER BY 1",
    "SELECT k AS v, count(*) AS x1 FROM t GROUP BY k HAVING v > 1 ORDER BY 1",
    # Inside an aggregate the name is the input column.
    "SELECT k, sum(v) AS v FROM t GROUP BY k HAVING sum(v) > 30 ORDER BY 1",
    "SELECT k, max(v) AS v FROM t GROUP BY k HAVING max(v) > 20 AND v < 60 ORDER BY 1",
    "SELECT k % 2 AS a, max(v) AS mx FROM t GROUP BY a HAVING mx > 20 AND a = 1",
    "SELECT *, count(*) AS c FROM u GROUP BY ALL HAVING k = 1 AND c = 1",
    "SELECT k AS a, count(*) AS x1 FROM t GROUP BY ROLLUP (a) HAVING a > 1 ORDER BY 1",
    "SELECT k AS a, grouping(a) AS g FROM t GROUP BY ROLLUP (a) HAVING g = 1",
    "SELECT k, count(*) AS c FROM t GROUP BY k HAVING c = (SELECT max(w) - 499 FROM u) ORDER BY 1",
    "SELECT k AS a, count(*) AS x1 FROM t GROUP BY k HAVING a IN (SELECT k FROM u) ORDER BY 1",
]
WHERE = [
    "SELECT k + 1 AS a FROM t WHERE a > 2 ORDER BY a",
    "SELECT k + 1 AS k FROM t WHERE k > 2",
    "SELECT k AS a, a + 1 AS b FROM t WHERE b = 4",
    "SELECT k > 1 AND v > 20 AS ok FROM t WHERE ok",
    "SELECT t.k AS a, w FROM t JOIN u ON t.k = u.k WHERE a > 1 AND w < 201 AND v = 30",
    "SELECT t.k AS a, w FROM t LEFT JOIN u ON t.k = u.k WHERE a = 3",
    "SELECT k AS a FROM t WHERE a IN (SELECT k FROM u) AND v > 10 ORDER BY 1",
    "SELECT 1 AS a WHERE a = 1",
]
ORDER_BY = [
    "SELECT k AS a FROM t WHERE v < 60 ORDER BY a * -1, v LIMIT 2",
    "SELECT k AS a, count(*) AS x1 FROM t GROUP BY a ORDER BY -a",
    "SELECT k AS a, count(*) AS x1 FROM t GROUP BY k ORDER BY max(v) + a",
    # A bare name is the output column; inside an expression the input column wins.
    "SELECT -k AS k FROM t WHERE v < 40 ORDER BY k",
    "SELECT -k AS k FROM t WHERE v < 40 ORDER BY k + 0",
    "SELECT DISTINCT ON (a % 2) k AS a, v FROM t WHERE v < 60 ORDER BY v",
]
# Two outputs have the name, and they differ.
SHARED = [
    "SELECT k AS x, v AS X FROM t ORDER BY x",
    "SELECT *, v AS k FROM t ORDER BY k",
    "SELECT * FROM t JOIN u ON t.k = u.k ORDER BY k",
    "SELECT t.k, u.k FROM t LEFT JOIN u ON t.k = u.k ORDER BY k DESC",
    "SELECT sum(v) AS x, sum(k) AS x FROM t GROUP BY k ORDER BY x",
    "SELECT row_number() OVER (ORDER BY k) AS x, row_number() OVER (ORDER BY v) AS x FROM t ORDER BY x",
    "SELECT DISTINCT k AS x, v AS x FROM t ORDER BY x",
    "SELECT DISTINCT ON (x) k AS x, v AS x FROM t",
    "SELECT 1 AS x, 1.0 AS x ORDER BY x",
    # A set operation takes its names from the first query.
    "SELECT k AS x, v AS x FROM t UNION ALL SELECT 9, 8 ORDER BY x",
    "SELECT k AS x, v AS x FROM t UNION SELECT 9, 8 EXCEPT SELECT 3, 50 ORDER BY x",
    "(SELECT k AS x, v AS x FROM t ORDER BY 2 LIMIT 3) ORDER BY x",
    "(SELECT k AS x, v AS x FROM t UNION ALL SELECT 9, 8 LIMIT 3) ORDER BY x",
    "SELECT k AS x, k AS x FROM t UNION ALL SELECT 9, 8 ORDER BY x",
    "(SELECT k AS x, k AS x, v AS x FROM t LIMIT 3) ORDER BY x",
    # So do the clauses after a query in parentheses, even when the outputs are equal.
    "(SELECT k AS x, k AS x FROM t LIMIT 3) ORDER BY x",
    "(SELECT k AS x, k AS x FROM t LIMIT 3) UNION ALL SELECT 9, 8 ORDER BY x",
    "SELECT rank() OVER (ORDER BY k) AS x, rank() OVER (ORDER BY t.v) AS x FROM t ORDER BY x",
]
# Outputs that repeat one expression share its values, so the name is not ambiguous.
REPEATS = [
    "SELECT k AS x, k AS x FROM u ORDER BY x DESC LIMIT 2",
    "SELECT k, u.k FROM u ORDER BY k DESC LIMIT 1",
    "SELECT *, k FROM u ORDER BY k DESC LIMIT 1",
    "SELECT k + 1 AS x, u.K + 1 AS x FROM u ORDER BY x DESC LIMIT 1",
    "SELECT sum(v) AS x, sum(t.v) AS x FROM t GROUP BY k ORDER BY x LIMIT 1",
    "SELECT * FROM t JOIN u USING (k) ORDER BY k, v, w LIMIT 1",
    "SELECT DISTINCT ON (x) k AS x, k AS x FROM u ORDER BY x",
    "SELECT k AS x, k AS x FROM u ORDER BY -x LIMIT 1",
    "SELECT k AS x, k AS x, x + 1 AS x2 FROM u WHERE x > 2",
    "SELECT k AS x, k AS x, count(*) AS x2 FROM u GROUP BY x HAVING x > 1 ORDER BY x",
    "SELECT k + 1 AS x, u.k + 1 AS x, count(*) AS x2 FROM u GROUP BY x ORDER BY x",
    "SELECT u.k + 1 AS x0, count(*) AS x1 FROM u GROUP BY k + 1 ORDER BY 1 LIMIT 1",
    "SELECT count(*) FILTER (WHERE k > 1) AS x, count(*) FILTER (WHERE u.k > 1) AS x FROM u ORDER BY x",
    "SELECT rank() OVER (PARTITION BY k ORDER BY w) AS x, rank() OVER (PARTITION BY u.k ORDER BY u.w) AS x FROM u ORDER BY x DESC LIMIT 1",
]
# Other ways to order such a query.
BESIDE = [
    "SELECT k AS x, w AS x FROM u ORDER BY u.k DESC, 2 LIMIT 1",
    "SELECT k AS x, w AS x, -w AS y FROM u ORDER BY y LIMIT 1",
    "SELECT 9 AS x, 8 AS y UNION ALL SELECT k AS x, w AS x FROM u ORDER BY x LIMIT 1",
    "SELECT k AS x, w AS x, w AS z FROM u UNION ALL SELECT 9, 8, 7 ORDER BY z LIMIT 1",
    "(SELECT k AS x, w AS x FROM u ORDER BY 2 DESC LIMIT 2) ORDER BY 2",
    "(SELECT k AS x, k AS x FROM u ORDER BY w LIMIT 2) ORDER BY 1 DESC",
    # A derived table gives its columns different names before the outer query reads them.
    "SELECT * FROM (SELECT k AS x, -w AS x FROM u) z ORDER BY x LIMIT 1",
]
SUBQUERIES = [
    # A subquery's own alias wins over a column of the outer query. The outer v is never 1 or 2.
    "SELECT v FROM t WHERE EXISTS (SELECT u.k AS v FROM u WHERE u.k = t.k AND v = 2) ORDER BY v",
    "SELECT v FROM t WHERE NOT EXISTS (SELECT u.k AS v FROM u WHERE u.k = t.k AND v = 2) ORDER BY v",
    "SELECT v FROM t WHERE k IN (SELECT u.k AS v FROM u WHERE u.k = t.k AND v = 1) ORDER BY v",
    "SELECT v, (SELECT max(w) AS v FROM u WHERE u.k = t.k HAVING v > 150) AS x1 FROM t WHERE v < 40 ORDER BY v",
    "SELECT v FROM t WHERE EXISTS (SELECT u.k AS v, sum(w) OVER p FROM u WINDOW p AS (PARTITION BY v)) AND k = 3",
    "SELECT v FROM t WHERE EXISTS (SELECT u.k AS v FROM u WHERE v = 9)",
    "SELECT v FROM t WHERE k IN (SELECT u.k AS v FROM u WHERE v = 1) ORDER BY v",
    "SELECT v FROM t WHERE EXISTS (SELECT u.k AS a FROM u WHERE a = t.k) ORDER BY v",
    "SELECT v FROM t WHERE (SELECT count(*) AS v FROM u WHERE u.k = t.k HAVING v > 1) = 2 ORDER BY v",
    "SELECT max(b) AS x0 FROM (SELECT k AS a, a + 1 AS b FROM u) z",
    "SELECT v FROM t WHERE k IN (SELECT u.k AS v FROM u GROUP BY v) ORDER BY v",
    "SELECT v FROM t WHERE k IN (SELECT DISTINCT ON (v + 0) u.k AS v FROM u) ORDER BY v",
    "SELECT v FROM t WHERE EXISTS (SELECT DISTINCT ON (v % 2) u.k AS v FROM u) AND k = 3",
]
STRUCTS = [
    "SELECT k AS a, struct_pack(x := a, y := a + 1) AS x1 FROM t WHERE k = 3",
    # The same names through a group key, an aggregate, a subquery and a pattern with ESCAPE.
    "SELECT struct_pack(x := k, y := sum(v)::BIGINT) AS x0 FROM t WHERE k = 1 GROUP BY k",
    "SELECT struct_pack(x := (SELECT max(w) FROM u)) AS x0 FROM t WHERE k = 3",
    "SELECT 'a%' LIKE 'a!%' ESCAPE '!' AS a, struct_pack(x := a) AS x1",
    "SELECT struct_extract(struct_pack(x := k), 'x') AS x0 FROM t WHERE k = 1 GROUP BY k",
]
BY_ALL = [
    "SELECT k, v FROM t ORDER BY ALL",
    "SELECT k, v FROM t ORDER BY ALL DESC",
    "SELECT k, v FROM t ORDER BY ALL DESC NULLS FIRST LIMIT 3",
    "SELECT * FROM u ORDER BY ALL DESC LIMIT 1 OFFSET 1",
    "SELECT k, count(*) AS x1 FROM t GROUP BY ALL ORDER BY ALL",
    "SELECT DISTINCT k FROM u ORDER BY ALL",
    "SELECT 'x' AS x0, 2 AS x1, k FROM u ORDER BY ALL DESC LIMIT 1",
    "SELECT k, v FROM t WHERE k = 2 UNION ALL SELECT k, w FROM u WHERE k = 2 ORDER BY ALL DESC",
    "SELECT * FROM (VALUES (2, 'a'), (1, 'b'), (1, 'a') ORDER BY ALL LIMIT 2) z(a, b) ORDER BY b",
    "SELECT k FROM t WHERE EXISTS (SELECT w FROM u WHERE u.k = t.k ORDER BY ALL) AND v > 10 ORDER BY ALL",
]
QUALIFY = [
    "SELECT k AS a, row_number() OVER (ORDER BY v) AS rn FROM t QUALIFY rn + a = 5",
    "SELECT k AS a, v FROM t QUALIFY row_number() OVER (PARTITION BY a ORDER BY v DESC) = 1 AND a < 3 ORDER BY v",
    "SELECT k AS a, struct_pack(x := a) AS s, row_number() OVER () AS rn FROM t QUALIFY struct_extract(struct_pack(x := a), 'x') = 3 AND rn > 0",
]
ERRORS = {
    "unknown column: a": ["SELECT a + 1, k AS a FROM t", "SELECT k AS a FROM t JOIN u ON a = u.k", "SELECT k AS a, (SELECT max(w) FROM u WHERE u.k = a) FROM t"],
    "ambiguous alias: a": ["SELECT k AS a, v AS a, a + 1 FROM t", "SELECT k AS a, v AS a FROM t WHERE a > 1", "SELECT k AS a, v AS a, row_number() OVER () AS r FROM t QUALIFY a = r"],
    "ambiguous alias: c": ["SELECT k, count(*) AS c, sum(v) AS c FROM t GROUP BY k HAVING c > 1"],
    "ambiguous column reference: k": ["SELECT t.k AS k, k + 1 FROM t JOIN u ON t.k = u.k", "SELECT t.k AS k FROM t JOIN u ON t.k = u.k WHERE k > 1"],
    "aggregate function 'count' is not allowed here": ["SELECT count(*) AS c FROM t WHERE c > 1"],
    "nested aggregate functions are not allowed": ["SELECT sum(v) AS s, sum(s) FROM t"],
    "window function is not allowed in this clause": ["SELECT row_number() OVER () AS r FROM t WHERE r = 1", "SELECT k, row_number() OVER (ORDER BY k) AS r FROM t GROUP BY k HAVING r = 1", "SELECT row_number() OVER () AS r, sum(r) OVER () FROM t"],
    "ORDER BY ALL cannot be combined": ["SELECT k, v FROM t ORDER BY ALL, k", "SELECT k, v FROM t ORDER BY k, ALL"],
}
MORE = [
    # A path to a field is named after its last part.
    *(f"SELECT {path} FROM r" for path in ("r.s.v", "R.S.V", "r . s . v", "(r.s.v)", 'r.s."Big"', "s.n.w", "r.s.n.w", "(r.s).v", "(s.n).w", "r.s['v']")),
    "SELECT q.v FROM (SELECT r.s.v FROM r) q",
    # Without the name in the derived table, the outer v would be meant, and no maximum is larger than itself.
    "SELECT g FROM r GROUP BY g HAVING max(r.v) > (SELECT max(v) + 1 FROM (SELECT r.s.v FROM r LIMIT 1) q)",
    'SELECT * FROM (VALUES (1, 9), (2, 8)) z(a, "all") ORDER BY "all"',
    # QUALIFY takes the name that GROUP BY used.
    "SELECT k AS a, rank() OVER (ORDER BY k) AS r FROM t WHERE k < 3 GROUP BY a QUALIFY grouping(a) = 0 AND r = 2",
    # The planner makes up a column __one if there is no FROM.
    "SELECT 42 AS __one, __one + 1 AS b WHERE __one = 42",
    "SELECT (SELECT count(*) FROM (SELECT count(*) OVER () AS __one FROM t QUALIFY __one > 1) s) > 1 AS x",
    f"SELECT a50 FROM (SELECT 0 AS a0, {', '.join(f'a{i} + 1 AS a{i + 1}' for i in range(50))}) z",
    "SELECT * FROM (SELECT (SELECT max(w) FROM u) AS m) z",
]


def answers(queries, file):
    for statement in SETUP:
        file.statement(statement)
    for query in queries:
        file.query(query, whole="int64")


def refusals(file):
    for statement in SETUP:
        file.statement(statement)
    for query in SHARED:
        file.refused("Invalid", "ambiguous alias: " + ("k" if query.endswith("ORDER BY k") or query.endswith("ORDER BY k DESC") else "x"), query)
    for message, queries in ERRORS.items():
        file.refused("Invalid", message, *queries)
    # Each item doubles the one before it: 2^40 additions if it were written out.
    file.refused("Invalid", "too large", f"SELECT 1 AS a0, {', '.join(f'a{i} + a{i} AS a{i + 1}' for i in range(40))}",
                 f"SELECT (SELECT max(w) FROM u) AS m0, {', '.join(f'm{i} + m{i} AS m{i + 1}' for i in range(8))}")


FILES = {name: functools.partial(answers, queries) for name, queries in {
    "select": EARLIER + STRUCTS + MORE, "where_and_having": WHERE + HAVING + QUALIFY, "order_by": ORDER_BY + REPEATS + BESIDE + BY_ALL, "subqueries": SUBQUERIES}.items()}
FILES["refusals"] = refusals
