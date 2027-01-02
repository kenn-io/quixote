"""Subqueries that read an aggregate or a computed group key of the query around them. tests/sql/subqueries/outer_aggregates.test has
what is refused."""

SETUP = {
    "t": ({"id": "BIGINT", "g": "BIGINT", "h": "VARCHAR", "v": "BIGINT"},
          [(1, 1, "a", 5), (2, 1, "b", 7), (3, 2, "a", 1), (4, 2, "a", None), (5, 2, None, 9), (6, None, "b", 4), (7, 3, "b", None), (8, 3, "b", None), (9, None, "a", 12), (10, 4, "c", 3)]),
    "u": ({"g": "BIGINT", "h": "VARCHAR", "v": "BIGINT"}, [(0, "a", 3), (1, "a", 12), (1, "b", 5), (2, "b", 7), (2, None, 10), (None, "a", 4), (3, "c", 16), (5, "b", 0)])}

CONDITIONS = [
    "EXISTS (SELECT 1 FROM u WHERE u.v > sum(t.v))",
    "EXISTS (SELECT 1 FROM u WHERE u.g = count(t.v) AND u.v > 4)",
    "NOT EXISTS (SELECT 1 FROM u WHERE u.v = max(t.v) + 5)",
    "sum(t.v) IN (SELECT u.v FROM u WHERE u.g <= count(t.id))",
    "count(*) NOT IN (SELECT u.g FROM u WHERE u.v < min(t.v) AND u.g IS NOT NULL)",
    "count(*) < (SELECT count(*) FROM u WHERE u.v > avg(t.v))",
    "count(*) >= ALL (SELECT u.g FROM u WHERE u.v <= max(t.v))",
    # Both queries have an aggregate, or one aggregate has columns of both.
    "(SELECT max(u.v) FROM u WHERE u.v < sum(t.v)) > 5",
    "(SELECT sum(u.v + min(t.v)) FROM u) > 60",
    "EXISTS (SELECT u.h FROM u GROUP BY u.h HAVING count(*) > count(DISTINCT t.h))",
    "(SELECT max(u.v) FROM u WHERE u.v <> 3 HAVING count(*) > max(t.v)) IS NULL",
    # In a derived table and in a part of a set operation.
    "(SELECT count(*) FROM (SELECT u.v FROM u WHERE u.v > sum(t.v)) q) > 1",
    "(SELECT max(y) FROM (SELECT u.v AS y FROM u WHERE u.v < sum(t.v) UNION ALL SELECT count(t.v)) q) > 4",
    "count(*) IN (SELECT u.g FROM u UNION SELECT max(t.v) - 6)",
    "(SELECT count(*) FROM (SELECT u.v FROM u WHERE u.h = min(t.h) AND u.v > sum(t.v)) q) = 0",
    "count(*) < (SELECT max(n) FROM (SELECT u.h, count(*) AS n FROM u WHERE u.h = min(t.h) AND u.v <= sum(t.v) GROUP BY u.h) q)",
    # Names without a table: those of the subquery come first, also in its aggregates.
    "EXISTS (SELECT 1 FROM u WHERE v > 6 GROUP BY g HAVING sum(v) > sum(id))",
    "(SELECT sum(v) FROM u) > sum(t.v)",
    "sum(t.v) FILTER (WHERE t.h = 'a') = (SELECT min(u.v) FROM u WHERE u.v >= sum(t.v) FILTER (WHERE t.h = 'a'))",
    # In the FILTER of an aggregate of the subquery.
    "(SELECT count(*) FILTER (WHERE u.v < sum(t.v)) FROM u) > 3",
    "(SELECT max(u.g) FILTER (WHERE u.v < max(t.v)) FROM u WHERE u.g >= count(t.v)) > 1",
    # Without parentheses, the time looks like a column.
    "(SELECT count(*) FILTER (WHERE DATE '2020-01-01' + t.v::INTEGER < current_date)) > 1",
    "EXISTS (SELECT 1 FROM u WHERE u.g = max(CASE WHEN t.v < 8 AND CURRENT_TIMESTAMP > TIMESTAMP '2020-01-01' THEN 1 ELSE 5 END))",
    # A derived table has a column with a name that the outer query has too.
    "EXISTS (SELECT 1 FROM (SELECT sum(t.v) AS v, u.g FROM u) q WHERE v > 9 AND q.g = count(t.id))",
    "(SELECT max(v) FROM (SELECT sum(t.v) + u.g AS v FROM u UNION ALL SELECT 7) q) > 8",
]
# The key of the groups, and a condition that reads it.
KEYS = [
    ("t.g % 2", "EXISTS (SELECT 1 FROM u WHERE u.g = t.g % 2)"),
    ("t.g % 2", "EXISTS (SELECT 1 FROM u WHERE u.g > t.g % 2 AND u.v > sum(t.v))"),
    ("t.g % 2", "(SELECT max(u.v) FROM u WHERE u.g = g % 2) > 4"),
    ("upper(t.h)", "'A' IN (SELECT upper(u.h) FROM u WHERE upper(u.h) = upper(t.h))"),
    ("t.g + 1, t.h", "(SELECT count(*) FROM (SELECT u.v FROM u WHERE u.g = t.g + 1 AND u.h = t.h) q) = 0"),
    ("CASE WHEN t.v > 4 THEN 1 ELSE 0 END", "(SELECT sum(u.v) FROM u WHERE u.g > CASE WHEN t.v > 4 THEN 1 ELSE 0 END) > 40"),
    ("ROLLUP (t.g % 2, t.h)", "(SELECT count(*) FROM u WHERE u.g = t.g % 2 OR u.h = t.h) < 4"),
]
PLACES = [
    # The aggregate makes a group of all rows.
    "SELECT (SELECT count(*) FROM u WHERE u.v > sum(t.v) / 10) AS c FROM t",
    "SELECT (SELECT sum(t.v)) AS s FROM t",
    "SELECT (SELECT sum(t.v) FROM u WHERE u.v = 12) AS s, max(t.v) AS m FROM t",
    "SELECT EXISTS (SELECT 1 FROM u WHERE u.v = count(t.v)) AS e FROM none AS t",
    # A group key is still there after grouping, and the aggregate of it belongs to the outer query all the same. So the
    # subquery does not have the one row of an aggregate.
    "SELECT t.g FROM t GROUP BY t.g HAVING EXISTS (SELECT max(t.g) FROM u WHERE u.g = t.g AND u.v > 9)",
    "SELECT t.g FROM t GROUP BY t.g HAVING NOT EXISTS (SELECT count(t.g) FROM u WHERE u.g = t.g AND u.v > 9)",
    "SELECT t.g, EXISTS (SELECT 1 FROM u WHERE u.g = t.g AND u.v > 9 ORDER BY max(t.g)) AS e FROM t GROUP BY t.g",
    "SELECT t.g, EXISTS (SELECT max(t.g) + max(u.v) FROM u WHERE u.g = t.g AND u.v > 9) AS e FROM t GROUP BY t.g",
    "SELECT t.g FROM t GROUP BY t.g HAVING EXISTS (SELECT rank() OVER (ORDER BY max(t.g)) FROM u WHERE u.g = t.g AND u.v > 9)",
    "SELECT t.g FROM t GROUP BY t.g HAVING NOT EXISTS (SELECT sum(u.v) OVER (PARTITION BY u.h, sum(t.v)) FROM u WHERE u.g = t.g AND u.v > 9)",
    "SELECT t.g FROM t GROUP BY t.g HAVING EXISTS (SELECT rank() OVER (ORDER BY max(u.v)) FROM u WHERE u.g = t.g AND u.v > 9)",
    "SELECT t.g, EXISTS (SELECT u.v + 1 AS z, count(DISTINCT t.v) FROM u WHERE u.g = t.g ORDER BY z) AS e FROM t GROUP BY t.g",
    # Beside a column of the subquery that is compared with an aggregate.
    "SELECT t.g FROM t GROUP BY t.g HAVING sum(t.v) + 5 IN (SELECT u.v + count(t.v) FROM u WHERE u.g = t.g)",
    "SELECT t.g, sum(t.v) NOT IN (SELECT v + sum(id) FILTER (WHERE id > 3) FROM u WHERE u.g = t.g) AS n FROM t GROUP BY t.g",
    # An alias of the subquery with the name of an outer column.
    "SELECT t.id + 1 AS k FROM t GROUP BY t.id + 1 HAVING EXISTS (SELECT u.v AS id FROM u WHERE u.v < sum(t.v) + 5 GROUP BY u.v HAVING id + 1 = 4)",
    "SELECT t.g FROM t GROUP BY t.g HAVING (SELECT u.g AS id FROM u WHERE u.v < sum(t.v) + 5 GROUP BY u.g ORDER BY sum(id) DESC NULLS LAST, u.g LIMIT 1) > 1",
    "SELECT t.g, (SELECT max(m) FROM (SELECT u.v AS id, max(id) AS m FROM u WHERE u.v < sum(t.v) + 5 GROUP BY u.v) q) AS m FROM t GROUP BY t.g",
    "SELECT t.g % 2 AS k, (SELECT max(u.v) FROM u WHERE u.g = t.g % 2) AS m FROM t GROUP BY 1",
    "SELECT t.h, rank() OVER (ORDER BY sum(t.v)) AS r FROM t GROUP BY t.h QUALIFY r <= (SELECT count(*) FROM u WHERE u.v < sum(t.v))",
    # A grouped subquery is the outer query of the one inside it.
    "SELECT x.id FROM t x WHERE EXISTS (SELECT t.g FROM t WHERE t.h = x.h GROUP BY t.g HAVING EXISTS (SELECT 1 FROM u WHERE u.v = sum(t.v)))",
    "SELECT q.sum FROM (SELECT (SELECT sum(t.v)) AS sum FROM t GROUP BY t.h) q",
    # A derived table that reads a key and an aggregate.
    "SELECT t.g FROM t GROUP BY t.g HAVING min(t.v) <= (SELECT sum(x) FROM (SELECT u.v AS x FROM u WHERE u.g = t.g AND u.v < sum(t.v) UNION ALL SELECT 1) q)",
    "SELECT t.h FROM t GROUP BY t.h HAVING max(t.v) > (SELECT max(n) FROM (SELECT u.g, count(*) AS n FROM u WHERE u.h = t.h AND u.v <= sum(t.v) GROUP BY u.g) q)",
    "SELECT t.h FROM t GROUP BY t.h ORDER BY (SELECT count(*) FROM u WHERE u.v > sum(t.v)) DESC, t.h",
]
FIELDS = [
    # An output without an alias has the name of the field, but no clause can mean it by that name. The other a is the column.
    "SELECT s.a, a FROM f GROUP BY s.a, a HAVING EXISTS (SELECT s.a FROM u WHERE a = 10)",
    "SELECT s.a, a, (SELECT s.a FROM u WHERE a = 10 LIMIT 1) AS r FROM f GROUP BY s.a, a",
    "SELECT s.a, a, (SELECT s.a FROM u WHERE a > 1 ORDER BY a LIMIT 1) AS r FROM f GROUP BY s.a, a",
    "SELECT s.a, a, (SELECT max(a) FROM (SELECT s.a FROM u WHERE a = 10) q) AS r FROM f GROUP BY s.a, a",
    "SELECT s.a, a, (SELECT max(a) FROM (SELECT s.a FROM u WHERE a = 10 UNION ALL SELECT s.a + 5) q) AS r FROM f GROUP BY s.a, a",
    # One that the query gives can be meant.
    "SELECT s.a, a, (SELECT s.a AS b FROM u WHERE b = 10 LIMIT 1) AS r FROM f GROUP BY s.a, a",
    'SELECT (SELECT max("sum(t.v)") FROM (SELECT sum(t.v) FROM u) q) AS m FROM t',
    "SELECT s.a, (SELECT max(a) FROM (SELECT s.a FROM u) q) AS m FROM st GROUP BY s.a",
]


def write(file):
    for name, (columns, rows) in SETUP.items():
        file.table(name, columns, rows)
    file.statement("CREATE TABLE none AS SELECT * FROM t WHERE false")
    file.statement("CREATE TABLE st AS SELECT s, v FROM (VALUES ({'a': 1::BIGINT, 'b': 2::BIGINT}, 1::BIGINT), ({'a': 1, 'b': 9}, 2), ({'a': 2, 'b': 4}, 3), ({'a': 7, 'b': 5}, 4), (NULL, 5)) AS q(s, v)")
    file.statement("CREATE TABLE f AS SELECT s, a FROM (VALUES ({'a': 1::BIGINT}, 10::BIGINT), ({'a': 1}, 1), ({'a': 10}, 3)) AS q(s, a)")
    for condition in CONDITIONS:
        for keys in ("t.h", "t.g, t.h", "t.g % 2", "ROLLUP (t.h)"):
            file.query(f"SELECT count(*) AS n, sum(t.v) AS s, min(t.h) AS h FROM t GROUP BY {keys} HAVING {condition}")
            file.query(f"SELECT count(*) AS n, sum(t.v) AS s, {condition} AS c FROM t GROUP BY {keys}")
        for table in ("t", "none AS t"):
            file.query(f"SELECT count(*) AS n FROM {table} HAVING {condition}")
    for key, condition in KEYS:
        file.query(f"SELECT count(*) AS n, sum(t.v) AS s FROM t GROUP BY {key} HAVING {condition}")
        file.query(f"SELECT count(*) AS n, sum(t.v) AS s, {condition} AS c FROM t GROUP BY {key}")
    # With u, and with a table that has only one column, whose name is not the one of the field.
    for one in file.all(table=["u", "(SELECT g FROM u)", "(SELECT g, g + 1 AS a FROM u)"], key=["s.a", "st.s.a", "s.a % 2", "s"]):
        table, key = one["table"], one["key"]
        field = key if key != "s" else "s.a"
        file.query(f"SELECT {field} AS k, sum(v) AS n FROM st GROUP BY {key} HAVING EXISTS (SELECT 1 FROM {table} q WHERE q.g = {field})")
        file.query(f"SELECT {field} AS k, (SELECT count(*) FROM {table} q WHERE q.g < {field} AND q.g < sum(s.b)) AS n FROM st GROUP BY {key}")
    for query in [*PLACES, *FIELDS]:
        file.query(query)


FILES = {"places": write}
