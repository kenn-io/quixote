"""unnest(list) in the SELECT list, in GROUP BY and in FROM. tests/sql/lists/unnest.test has names, UPDATE and MERGE."""
import functools

SETUP = ["CREATE TABLE t (id BIGINT, l BIGINT[], m VARCHAR[], p STRUCT(a BIGINT, b VARCHAR)[], n BIGINT)",
         "INSERT INTO t VALUES (1, [1, 2], ['x'], [{'a': 5, 'b': 'q'}], 7), (2, [], ['y', 'z'], [], 8), (3, NULL, NULL, NULL, 9), (4, [NULL, 7], [NULL], [NULL, {'a': 6, 'b': NULL}], 1), (5, [2], ['x', 'x', 'y'], [], 2)",
         "CREATE TABLE s (k BIGINT, v BIGINT)",
         "INSERT INTO s VALUES (1, 7), (1, 8), (2, NULL), (5, 3)",
         "CREATE TABLE s2 (id BIGINT, l BIGINT[])",
         "INSERT INTO s2 VALUES (1, [10, 20]), (2, []), (3, NULL), (5, [10])"]

ITEMS = [
    "SELECT unnest([1, 2, 3]) AS x0",
    "SELECT unnest([]) AS x0",
    "SELECT unnest(NULL) AS x0",
    "SELECT unnest(NULL::BIGINT[]) AS x0",
    "SELECT unnest([[1, 2], [3], NULL]) AS x0",
    "SELECT unnest([DATE '2024-01-01', NULL]) AS x0",
    "SELECT unlist(l) AS x0 FROM t",
    "SELECT id, unnest(l) AS x1 FROM t",
    "SELECT l, unnest(l) AS x1, unnest(p) AS x2 FROM t",
    "SELECT id, unnest(l) AS x1, unnest(m) AS x2, unnest(l) AS x3 FROM t",
    "SELECT unnest([1, 2]) AS x0, unnest([3, 4, 5]) AS x1, 9 AS x2",
    "SELECT unnest([id, n]) AS x0 FROM t",
    # Inside an expression, and under an alias that another item uses.
    "SELECT id, unnest(l) + 1 AS x1 FROM t",
    "SELECT unnest([1, 2]) + unnest([10, 20, 30]) AS x0",
    "SELECT coalesce(unnest(l), 0) AS x0, CASE WHEN id > 1 THEN unnest(m) END AS x1 FROM t",
    "SELECT unnest(l) AS x, x + 1 AS y FROM t",
    "SELECT unnest(l) IN (1, 7) AS x0, unnest(l) BETWEEN 1 AND 5 AS x1 FROM t",
    # After WHERE, windows, QUALIFY and grouping.
    "SELECT unnest(l) AS x0 FROM t WHERE id > 1",
    "SELECT unnest([1, 2]) AS x0 WHERE false",
    "SELECT id, row_number() OVER (ORDER BY id) AS x1, unnest(m) AS x2 FROM t",
    "SELECT unnest(m) AS x0 FROM t QUALIFY row_number() OVER (ORDER BY id DESC) = 1",
    "SELECT unnest(list(id)) AS x0 FROM t",
    "SELECT g, unnest(ids) AS x1 FROM (SELECT id % 2 AS g, list(id) AS ids FROM t GROUP BY g)",
    "SELECT id % 2 AS g, unnest(list(n)) AS x1 FROM t GROUP BY g",
    # Before the groups when it is a key.
    "SELECT unnest(l) AS x0, count(*) AS x1 FROM t GROUP BY 1",
    "SELECT unnest(m) AS tag, count(*) AS x1, sum(n) AS x2 FROM t GROUP BY tag",
    "SELECT unnest(l) + 1 AS v, count(*) AS x1 FROM t GROUP BY unnest(l) + 1 HAVING v > 2",
    "SELECT id, unnest(m) AS x1, sum(n) AS x2 FROM t GROUP BY id, 2",
    "SELECT unnest(m) AS tag, unnest(list(id ORDER BY id)) AS id FROM t GROUP BY tag",
    "SELECT unnest(m) AS x0, id FROM t GROUP BY GROUPING SETS ((1), (2), ())",
    # Before DISTINCT and set operations.
    "SELECT DISTINCT unnest(m) AS x0 FROM t",
    "SELECT DISTINCT ON (unnest(l)) unnest(l) AS x0 FROM t",
    "SELECT unnest(l) AS x0 FROM t UNION SELECT 5",
    "SELECT unnest(l) AS x0 FROM t EXCEPT SELECT unnest([1, 7])",
    "SELECT max(v) AS x0, count(*) AS x1 FROM (SELECT unnest(l) AS v FROM t)",
    "SELECT a.id, b.x FROM t a JOIN (SELECT id, unnest(l) AS x FROM t) b ON a.id = b.x",
]
ORDERED = [
    "SELECT id, unnest(m) AS v FROM t ORDER BY v, id",
    "SELECT id FROM t ORDER BY unnest(l) DESC, id",
    "SELECT unnest([id, n]) AS v, id FROM t ORDER BY v DESC, id LIMIT 3 OFFSET 1",
    "SELECT unnest(l) AS x0 FROM t ORDER BY id LIMIT 2",
    "SELECT unnest(m) AS tag, count(*) AS c FROM t GROUP BY tag ORDER BY c DESC, tag",
    "SELECT x FROM t, unnest(m) AS u(x) ORDER BY id DESC, x",
]
FROM = [
    "SELECT * FROM unnest([1, 2, 3])",
    "SELECT u, unnest, u.u FROM unnest([1, 2, 3]) AS u",
    "SELECT u.x FROM unnest([1, 2, 3]) AS u(x)",
    "SELECT * FROM unnest([1, 2]) WITH ORDINALITY",
    "SELECT * FROM unnest(['a', 'b']) WITH ORDINALITY AS u(x, n)",
    "SELECT x, ordinality FROM unnest(['a', 'b']) WITH ORDINALITY AS u(x)",
    "SELECT * FROM unnest([{'a': 1, 'b': 2}, {'a': 3, 'b': 4}])",
    "SELECT x FROM unnest((SELECT list(id) FROM t)) AS u(x)",
    "SELECT x FROM unnest([3, 1, 2]) AS u(x) WHERE x IN (SELECT id FROM t WHERE id < 3)",
    "SELECT x, y FROM unnest([1, 2]) AS a(x) FULL JOIN unnest([2, 3]) AS b(y) ON x = y",
    # It reads the tables to its left, with or without LATERAL.
    "SELECT id, x FROM t, unnest(l) AS u(x)",
    "SELECT id, x FROM t CROSS JOIN unnest(t.l) AS u(x)",
    "SELECT id, x FROM t CROSS JOIN LATERAL unnest(t.l) AS u(x)",
    "SELECT id, x FROM t JOIN unnest(l) AS u(x) ON x > 1 AND id < 5",
    "SELECT id, x, n FROM t LEFT JOIN unnest(l) AS u(x) ON true",
    "SELECT id, x, o FROM t LEFT JOIN unnest(l) WITH ORDINALITY AS u(x, o) ON true WHERE x IS NULL",
    "SELECT id, count(x) AS x1 FROM t LEFT JOIN unnest(l) AS u(x) ON true GROUP BY id",
    "SELECT id, x, y FROM t, unnest(l) AS u(x), unnest(m) AS v(y)",
    "SELECT id, x, y FROM t, unnest(l) AS u(x), unnest([x, 10]) AS v(y)",
    "SELECT count(*) AS x0 FROM t, unnest(p)",
    "SELECT id, x FROM t, unnest([id, (SELECT max(n) FROM t)]) AS u(x)",
    # With conditions on both sides, and other tables after it.
    "SELECT id, x FROM t, unnest(l) AS u(x) WHERE id < 5 AND x > 1",
    "SELECT id, x FROM t, unnest(l) AS u(x) WHERE id = 4 OR x = 2",
    "SELECT id, x FROM t LEFT JOIN unnest(l) AS u(x) ON true WHERE id > 1",
    "SELECT t.id, x, v.id FROM t, unnest(l) AS u(x), t v WHERE v.id = x",
    "SELECT id, x, s FROM t, unnest(l) AS u(x) JOIN (VALUES (2, 'two')) AS v(k, s) ON k = x",
    "SELECT id, x, s FROM t, unnest(l) AS u(x) JOIN (VALUES (2, 'two')) AS v(n, s) ON n = x",
    "SELECT id, x, s FROM t, unnest(l) AS u(x) LEFT JOIN (VALUES (2, 'two')) AS v(n, s) ON n = x",
    "SELECT x FROM t, unnest(l) AS u(x) WHERE EXISTS (SELECT 1 FROM t v WHERE v.id = x)",
    "SELECT id, sum(x) OVER (PARTITION BY id ORDER BY o) AS x1 FROM t, unnest(l) WITH ORDINALITY AS u(x, o)",
    "SELECT name, n FROM unnest(['a', 'b']) AS a(name) JOIN (VALUES ('a', 1)) AS b(name, n) USING (name)",
]
OUTER = [
    "SELECT id, (SELECT sum(x) FROM unnest(l) AS u(x)) AS x1 FROM t",
    "SELECT id, (SELECT (SELECT count(*) FROM unnest(l))) AS x1 FROM t",
    "SELECT id, (SELECT count(*) FROM unnest(t.l)) AS x1 FROM t",
    "SELECT id, (SELECT max(x) FROM unnest(l) AS u(x) WHERE x < n) AS x1 FROM t",
    "SELECT id, (SELECT sum(x) FROM unnest(l) AS u(x) WHERE x = id) AS x1 FROM t",
    "SELECT id, (SELECT x FROM unnest(l) AS u(x) ORDER BY x DESC LIMIT 1) AS x1 FROM t",
    "SELECT id, (SELECT list(x + n ORDER BY o) FROM unnest(l) WITH ORDINALITY AS u(x, o)) AS x1 FROM t",
    "SELECT id, (SELECT sum(x) FROM unnest([id, n]) AS u(x)) AS x1 FROM t",
    "SELECT id, (SELECT string_agg(upper(x), ',' ORDER BY x) FROM unnest(m) AS u(x)) AS x1 FROM t",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM unnest(l) AS u(x) WHERE x = 7)",
    "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM unnest(l) AS u(x) WHERE x = 7)",
    "SELECT id FROM t WHERE 7 IN (SELECT x FROM unnest(l) AS u(x))",
    "SELECT id FROM t WHERE 7 IN (SELECT unnest(l))",
    "SELECT id FROM t WHERE n NOT IN (SELECT x FROM unnest(l) AS u(x))",
    "SELECT id FROM t WHERE (SELECT count(*) FROM unnest(m)) = 2",
    # The alias of the elements can be the name of the list.
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM unnest(l) AS l WHERE l = 1)",
    # With other tables in the subquery, before it and after it.
    "SELECT id, (SELECT count(*) FROM t v, unnest(t.l) AS u(x) WHERE v.id = x) AS x1 FROM t",
    "SELECT id, (SELECT count(*) FROM t v, unnest(v.l) AS u(x) WHERE x = t.id) AS x1 FROM t",
    "SELECT id, (SELECT count(*) FROM unnest(t.l) AS u(x), t v WHERE v.id = x) AS x1 FROM t",
    "SELECT id, (SELECT count(v.id) FROM unnest(t.l) AS u(x) LEFT JOIN t v ON v.id = x) AS x1 FROM t",
    "SELECT id, (SELECT sum(x + y) FROM unnest(l) AS u(x), unnest([x, 10]) AS w(y)) AS x1 FROM t",
    # LATERAL, and LEFT JOIN with a condition.
    "SELECT id, x FROM t, LATERAL (SELECT x + n FROM unnest(l) AS u(x)) AS v(x)",
    "SELECT id, x, c FROM t, LATERAL (SELECT x, count(*) FROM unnest(m) AS u(x) GROUP BY x) AS v(x, c)",
    "SELECT id, x FROM t LEFT JOIN unnest(l) AS u(x) ON x > 1",
    "SELECT id, x FROM t LEFT JOIN unnest(l) AS u(x) ON id < 3 AND x > 1",
    "SELECT id, x, o FROM t LEFT JOIN unnest(l) WITH ORDINALITY AS u(x, o) ON o = 1 WHERE id > 1",
    "SELECT id, x, y FROM t LEFT JOIN unnest(l) AS u(x) ON x > 1 LEFT JOIN unnest(m) AS w(y) ON y = 'x'",
    "SELECT id, unnest FROM t LEFT JOIN unnest(l) AS u ON u > 1",
    "SELECT id, x FROM t LEFT JOIN unnest(l) AS u(x) ON 1 = 1",
    "SELECT id, x FROM t LEFT JOIN unnest((SELECT t.l)) AS u(x) ON x > 1",
    "SELECT id, count(x) AS x1 FROM t LEFT JOIN unnest(l) AS u(x) ON x = n GROUP BY id",
    # The name of a list can exist inside and outside of the subquery. The inner one counts.
    "SELECT t.id, (SELECT count(x) FROM s2 LEFT JOIN unnest(l) AS u(x) ON x > 15) AS x1 FROM t",
    "SELECT id, (SELECT count(x) FROM t LEFT JOIN unnest(t.l) AS u(x) ON x > 1) AS x1 FROM t",
    "SELECT id, (SELECT count(x) FROM t v LEFT JOIN unnest(t.l) AS u(x) ON x > 1) AS x1 FROM t",
    "SELECT t.id, (SELECT count(x) FROM s, s2 JOIN unnest(l) AS u(x) ON true) AS x1 FROM t",
    "SELECT t.id, (SELECT count(x) FROM s CROSS JOIN (s2 CROSS JOIN unnest(s2.l) AS u(x))) AS x1 FROM t",
    # Where the outer list stands behind other tables.
    "SELECT t.id, (SELECT count(x) FROM s JOIN s2 ON k = s2.id, unnest(t.l) AS u(x)) AS x1 FROM t",
    "SELECT t.id, (SELECT count(y) FROM s, unnest(t.l) AS u(x) CROSS JOIN unnest(t.m) AS w(y)) AS x1 FROM t",
    "SELECT t.id, (SELECT sum(v) FROM unnest(t.l) AS u(k) JOIN s USING (k)) AS x1 FROM t",
    "SELECT (SELECT count(*) FROM t a RIGHT JOIN t b ON a.id = b.id, unnest(t.l)) AS x0 FROM t",
    "SELECT (SELECT count(*) FROM s, s2 JOIN unnest(t.l) ON true) AS x0 FROM t",
    "SELECT (SELECT count(*) FROM s, unnest([1]) CROSS JOIN unnest(t.l)) AS x0 FROM t",
    "SELECT (SELECT count(*) FROM s LEFT JOIN (s2 CROSS JOIN unnest(t.l)) ON true) AS x0 FROM t",
    "SELECT id, (SELECT count(*) FROM s LEFT JOIN unnest(t.l) AS u(x) ON s.k = x) AS x1 FROM t",
    # In a derived table of the subquery, and in a set operation.
    "SELECT (SELECT count(*) FROM (SELECT unnest(l))) AS x0 FROM t",
    "SELECT id, (SELECT max(o) FROM (SELECT * FROM unnest(t.l) WITH ORDINALITY AS u(x, o)) q) AS x1 FROM t",
    "SELECT id, (SELECT count(*) FROM (SELECT x FROM unnest(t.l) AS u(x) UNION SELECT 1) q) AS x1 FROM t",
    "SELECT a.id, c FROM t a LEFT JOIN LATERAL (SELECT count(*) AS c FROM unnest(a.l) AS u(x) WHERE x > 1) q ON true",
    "SELECT k, (SELECT sum(x) FROM unnest(z.g) AS u(x)) AS x1 FROM (SELECT k, list(v) AS g FROM s GROUP BY k) z",
    # A table to its left hides the list of the outer query, also behind a derived table that reads the outer query.
    "SELECT id, (SELECT sum(x) FROM s2, unnest(l) AS u(x) WHERE s2.id = t.id) AS x1 FROM t",
    "SELECT id, (SELECT sum(x) FROM s2 AS t, unnest(t.l) AS u(x)) AS x1 FROM t",
    "SELECT id, (SELECT sum(x) FROM (SELECT t.n AS n) q, s2, unnest(l) AS u(x)) AS x1 FROM t",
    "SELECT id, (SELECT sum(x) FROM (SELECT t.n AS n) q, s2, unnest(t.l) AS u(x)) AS x1 FROM t",
    # Chains, where a list in between reads a table before it.
    "SELECT (SELECT count(*) FROM s2 v, unnest(v.l) CROSS JOIN unnest(t.l)) AS x0 FROM t",
    "SELECT id, (SELECT sum(x * 100 + y) FROM s2 v, unnest(v.l) AS a(x) CROSS JOIN unnest(t.l) AS b(y)) AS x1 FROM t",
    "SELECT id, (SELECT count(y) FROM s2 v, unnest(v.l) AS a(x) LEFT JOIN unnest(t.l) AS b(y) ON y < x CROSS JOIN unnest(t.m) AS c(z)) AS x1 FROM t",
    "SELECT id, (SELECT count(y) FROM s2 v CROSS JOIN unnest(l) AS a(x) CROSS JOIN unnest(t.l) AS b(y) CROSS JOIN unnest([x, y]) AS c(z)) AS x1 FROM t",
    "SELECT id, (SELECT count(y) FROM s2 v, LATERAL (SELECT v.id + 1 AS n) q LEFT JOIN unnest(t.l) AS b(y) ON y < q.n) AS x1 FROM t",
    # The names of its columns, of which one is that of a column in the plan.
    "SELECT id, (SELECT max(__list) FROM unnest(t.l) AS __list) AS x1, (SELECT max(__LIST.x) FROM unnest(t.l) AS __LIST(x)) AS x2 FROM t",
    "SELECT id, (SELECT max(u) FROM unnest(t.l) AS u) AS x1, (SELECT max(u.unnest) FROM unnest(t.l) AS u) AS x2 FROM t",
    "SELECT id, (SELECT max(unnest) FROM unnest(t.l)) AS x1, (SELECT max(ordinality) FROM unnest(t.l) WITH ORDINALITY) AS x2 FROM t",
    "SELECT id, (SELECT list(x) FROM unnest(t.l) AS u(x)) AS x1, (SELECT first(x) FROM unnest(t.m) AS u(x)) AS x2 FROM t",
]
ROWS = [
    # A subquery has as many rows as the elements say, and not one for each row or group.
    "SELECT id, (SELECT unnest(m)) AS x1 FROM t WHERE id IN (1, 3)",
    "SELECT id, (SELECT unnest(m) LIMIT 1) IS NULL AS x1 FROM t",
    "SELECT id, (SELECT unnest(list(v)) FROM s WHERE s.k = t.id) AS x1 FROM t WHERE id > 2",
    "SELECT id, (SELECT unnest(list(v)) FROM s WHERE false) AS x1 FROM t",
    "SELECT id, (SELECT unnest(list(v)) FROM s WHERE k = 5) AS x1 FROM t",
    "SELECT id FROM t WHERE EXISTS (SELECT unnest([]))",
    "SELECT id FROM t WHERE EXISTS (SELECT unnest(s2.l) FROM s2 WHERE s2.id = t.id)",
    "SELECT id FROM t WHERE EXISTS (SELECT unnest(s2.l) + (SELECT 1) FROM s2 WHERE s2.id = t.id)",
    "SELECT id FROM t WHERE NOT EXISTS (SELECT unnest(s2.l) FROM s2 WHERE s2.id = t.id)",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s2 WHERE s2.id = t.id ORDER BY unnest(s2.l))",
    "SELECT id FROM t WHERE EXISTS (SELECT unnest(list(v)) FROM s WHERE s.k = t.id)",
    "SELECT id, EXISTS (SELECT unnest(s2.l) FROM s2 WHERE s2.id = t.id) AS x1 FROM t",
    "SELECT id FROM t WHERE 10 IN (SELECT unnest(s2.l) FROM s2 WHERE s2.id = t.id)",
    "SELECT id FROM t WHERE 10 NOT IN (SELECT unnest(s2.l) FROM s2 WHERE s2.id = t.id)",
    "SELECT id FROM t WHERE 7 NOT IN (SELECT unnest(list(v)) FROM s WHERE s.k = t.id)",
    "SELECT id FROM t WHERE 7 > ALL (SELECT unnest(list(v)) FROM s WHERE s.k = t.id)",
]
GROUPED = [
    "SELECT (SELECT count(*) FROM t WHERE id = 5 GROUP BY unnest(l)) AS x",
    # Without a FROM of its own, such a subquery has one row, but not with these keys.
    "SELECT id, (SELECT t.id GROUP BY unnest([1, 1])) AS x FROM t ORDER BY id",
    "SELECT id, (SELECT t.id GROUP BY unnest([1, 2]) LIMIT 1) AS x FROM t ORDER BY id",
    "SELECT id, (SELECT count(*) FROM t u WHERE u.id = t.id AND u.id > 1 AND u.id <> 4 GROUP BY unnest(u.l)) AS x FROM t ORDER BY id",
    "SELECT id, (SELECT u.id FROM t u WHERE u.id = t.id AND u.id <> 1 AND u.id <> 4 GROUP BY u.id, unnest(u.l)) AS x FROM t ORDER BY id",
]
ERRORS = {
    ("Invalid", "not allowed here"): ["SELECT id FROM t WHERE unnest(l) = 1", "SELECT sum(unnest(l)) FROM t", "SELECT sum(1) OVER (ORDER BY unnest(l)) FROM t", "SELECT unnest(unnest([[1]]))"],
    ("Invalid", "expected nonnegative integer for LIMIT/OFFSET"): ["SELECT id FROM t LIMIT unnest([1])"],
    ("Type", "requires a list, got int64"): ["SELECT unnest(1)"],
    ("Type", "requires a list, got utf8"): ["SELECT unnest('abc')"],
    ("NotImplemented", "a struct is not supported; name its fields"): ["SELECT unnest({'a': 1})"],
    ("Invalid", "DISTINCT is only valid on aggregate functions"): ["SELECT unnest(DISTINCT l) FROM t"],
    ("Invalid", "takes one list"): ["SELECT unnest(l, l) FROM t", "SELECT unnest()", "SELECT * FROM unnest([1], [2])"],
    ("Invalid", "2 names, expected 1"): ["SELECT * FROM unnest([1]) AS u(x, y)"],
    ("NotImplemented", "only after unnest"): ["SELECT * FROM read_csv('no.csv') WITH ORDINALITY"],
    ("Invalid", "INNER or LEFT"): ["SELECT * FROM t RIGHT JOIN unnest(l) AS u ON true"],
    ("NotImplemented", "starts with unnest"): ["SELECT * FROM t LEFT JOIN (unnest(l) AS u(x) JOIN t v ON v.id = x) ON true"],
    ("Invalid", "unknown column: l"): ["SELECT * FROM unnest(l) AS u, t"],
    ("Invalid", "unknown column: zz"): ["SELECT (SELECT count(*) FROM unnest(zz)) FROM t"],
    ("Type", "unnest requires a list, got int64"): ["SELECT (SELECT count(*) FROM unnest(n)) FROM t"],
    ("NotImplemented", "the outer query and a table to its left at once"): ["SELECT (SELECT sum(x) FROM s2, unnest(CASE WHEN s2.id > 1 THEN t.l END) AS u(x)) FROM t"],
    ("NotImplemented", "'s.k' from a table before the comma"): ["SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s, s2 LEFT JOIN unnest(l) AS a(x) ON x = s.k)"],
    ("NotImplemented", "'l' from a table before the comma"): ["SELECT (SELECT max(v.id) FROM s2 v, s, unnest(v.l) AS a(x) CROSS JOIN unnest(l) AS b(y)) FROM t"],
    ("NotImplemented", "cannot read 't.id' in FROM"): ["SELECT (SELECT count(x) FROM t v LEFT JOIN unnest(v.l) AS u(x) ON x > t.id) FROM t"],
    ("NotImplemented", "from a table before the comma"): ["SELECT (SELECT count(*) FROM s2 v, s JOIN unnest(v.l) ON true) FROM t"],
    ("NotImplemented", "from a table before the comma; write CROSS JOIN"): ["SELECT * FROM t, unnest(l) AS u(x) JOIN s ON t.id = k"],
    ("Invalid", "unknown column: id"): ["SELECT * FROM t, unnest(l) AS u(x) JOIN s USING (id)"],
    ("NotImplemented", "unnest cannot be compared with a subquery"): ["SELECT unnest(l) IN (SELECT 1) FROM t", "SELECT id FROM t ORDER BY unnest(l) = ANY (SELECT 1)"],
    ("NotImplemented", "unknown table function: other.unnest"): ["SELECT * FROM t, other.unnest(l)"],
}
TOO_MANY = [
    "SELECT (SELECT t.id GROUP BY unnest([1, 2])) AS x FROM t",
    "SELECT id FROM t WHERE id = (SELECT t.id GROUP BY unnest([1, 2]))",
    "SELECT (SELECT t.id FROM unnest([1, 2])) AS x FROM t",
    "SELECT (SELECT count(*) FROM t GROUP BY unnest(l)) AS x",
    "SELECT id, (SELECT count(*) FROM t u WHERE u.id = t.id GROUP BY unnest(u.l)) AS x FROM t",
    "SELECT id FROM t WHERE id = (SELECT u.id FROM t u WHERE u.id = t.id GROUP BY u.id, unnest(u.l))",
]
MORE = [
    # Columns behind a comma.
    "SELECT * FROM t, unnest(l) AS u(k) JOIN s USING (k)", "SELECT * FROM t, unnest(l) AS u(k) NATURAL JOIN s", "SELECT u.k, id, v FROM t, unnest(l) AS u(k) JOIN s USING (k)",
    # Elements without a type take that of what they meet.
    "SELECT coalesce(unnest([NULL, NULL]), DATE '2024-01-01') AS x", "SELECT id, coalesce(unnest([NULL]), 'none') AS x, unnest(l) AS y FROM t",
    "SELECT coalesce(unnest([]), DATE '2024-01-01') AS x", "SELECT CASE WHEN n > 7 THEN unnest([NULL]) ELSE 2.5 END AS x FROM t",
    "SELECT unnest([NULL]) AS x, count(*) AS c FROM t GROUP BY unnest([NULL])"]

# `id` is a key of t, and not one of the rows behind unnest().
KEYED = [
    "SELECT id, x, (SELECT sum(v) FROM s WHERE s.k = t.id) AS v FROM t, unnest(m) AS u(x)", "SELECT v, x FROM t CROSS JOIN unnest(m) AS u(x) JOIN s ON s.k = t.id",
    "SELECT id, n, count(*) AS c FROM t, unnest(m) GROUP BY id, n", "SELECT k, count(*) AS c FROM (SELECT k, unnest(list(v)) FROM s GROUP BY k) GROUP BY k",
    "SELECT x, count(*) AS c FROM t, unnest(l) AS u(x) WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.id AND s.v > x) GROUP BY x",
    "SELECT id, n, count(*) AS c FROM t LEFT JOIN unnest(m) AS u(x) ON x <> 'a' GROUP BY id, n",
    "SELECT DISTINCT id, n FROM t LEFT JOIN unnest(m) AS u(x) ON x <> 'a'", "SELECT id, x, (SELECT sum(v) FROM s WHERE s.k = t.id) AS v FROM t LEFT JOIN unnest(m) AS u(x) ON x <> 'a'"]


def answers(queries, file):
    for statement in SETUP:
        file.statement(statement)
    for query in queries:
        file.query(query, whole="int64")
    # A declared key changes no answer. unnest() can repeat a row, and then the key is not unique any more.
    file.statement("ALTER TABLE t ADD PRIMARY KEY (id) NOT ENFORCED", duckdb=False)
    for query in queries:
        file.query(query, whole="int64")


def grouped(file):
    answers(ROWS + GROUPED + KEYED, file)
    # GROUP BY ALL groups by the elements. DuckDB refuses it.
    file.query("SELECT unnest([1, 2, 1]) AS x, count(*) AS c FROM t GROUP BY ALL ORDER BY x", ["x int64", "c int64"], [(1, 10), (2, 5)])


def refusals(file):
    for statement in SETUP:
        file.statement(statement)
    for (kind, message), queries in ERRORS.items():
        file.refused(kind, message, *queries)
    file.refused("NotImplemented", "table function 'unnest' takes its arguments by position only", "SELECT * FROM unnest([1, 2], recursive := true)")
    file.refused("Invalid", "more than one row", *TOO_MANY, "SELECT id, (SELECT unnest(m)) AS x FROM t", "SELECT id, (SELECT unnest(list(v)) FROM s WHERE s.k = t.id) AS x FROM t",
                 "SELECT id, (SELECT unnest(list(v)) FROM s) AS x FROM t", "SELECT id FROM t WHERE id = (SELECT unnest([1, 2]))")


FILES = {name: functools.partial(answers, queries) for name, queries in {
    "select": ITEMS + ORDERED + MORE, "from": FROM, "outer_lists": OUTER}.items()} | {"number_of_rows": grouped, "refusals": refusals}
