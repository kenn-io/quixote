"""Subqueries that read the outer query in a derived table or in a part of a set operation. tests/sql/subqueries/derived_tables.test has
what is refused, and UPDATE and DELETE."""
import functools

SETUP = {
    "t": ({"id": "BIGINT", "k": "BIGINT", "v": "BIGINT", "s": "VARCHAR"},
          [(1, 1, 10, "a"), (2, 2, 25, "b"), (3, 2, 7, None), (4, 3, None, "a"), (5, None, 40, "c"), (6, 5, 3, "b"), (7, 1, 10, "a"), (8, None, 0, "a")]),
    "u": ({"k": "BIGINT", "w": "BIGINT", "s": "VARCHAR"},
          [(1, 5, "a"), (1, 15, "b"), (2, 15, "b"), (2, 30, "b"), (2, None, "c"), (4, 1, None), (None, 8, "a"), (5, 3, "a")]),
    "x": ({"k": "BIGINT", "m": "BIGINT"}, [(1, 100), (2, 7), (3, 30), (5, None)])}

TABLES = [
    "(SELECT u.w AS y, u.k AS t FROM u WHERE u.k = t.k) q",
    "(SELECT u.w AS y FROM u WHERE u.k = t.k) q",
    "(SELECT u.w AS y FROM u WHERE u.w < t.v) q",
    "(SELECT u.w + t.id AS y FROM u) q",
    "(SELECT t.v AS y) q",
    "(SELECT u.s, count(*) AS y FROM u WHERE u.k = t.k GROUP BY u.s) q",
    "(SELECT count(*) AS y FROM u WHERE u.k = t.k) q",
    "(SELECT count(*) + 1 AS y FROM none WHERE none.k = t.k HAVING count(*) < 5) q",
    "(SELECT DISTINCT u.k AS y FROM u WHERE u.w > t.v) q",
    "(SELECT u.w AS y FROM u WHERE u.k = t.k ORDER BY u.w DESC NULLS LAST, u.s LIMIT 1) q",
    "(SELECT u.w AS y FROM u WHERE u.k >= t.k ORDER BY u.w NULLS FIRST, u.s, u.k OFFSET 2) q",
    "(SELECT w FROM u WHERE u.k = t.k) q(y)",
    "(SELECT z + 1 AS y FROM (SELECT u.w AS z FROM u WHERE u.k = t.k) r) q",
    "(SELECT max(z) AS y FROM (SELECT u.w + t.v AS z FROM u WHERE u.k = t.k ORDER BY u.w LIMIT 2) r WHERE z > t.id) q",
    "(WITH c AS (SELECT * FROM u WHERE w > 3) SELECT c.w AS y FROM c WHERE c.k = t.k) q",
    # The subquery reads t itself in more places, and other tables.
    "(SELECT u.w AS y, u.k FROM u WHERE u.k = t.k) q JOIN x ON x.k = q.k",
    "x JOIN (SELECT u.w AS y, u.k FROM u WHERE u.w > t.v) q USING (k)",
    "x, (SELECT u.w AS y, u.k FROM u WHERE u.w > t.v) q",
    "(SELECT u.w AS y, u.k FROM u WHERE u.w > t.v) q LEFT JOIN x ON x.k = q.k AND x.m > 10",
    "x RIGHT JOIN (SELECT u.w AS y, u.k FROM u WHERE u.w > t.v) q ON x.k = q.k",
    "(SELECT u.w AS y, u.k FROM u WHERE u.w > t.v) q SEMI JOIN x ON x.k = q.k",
    "(SELECT u.w AS y, u.k FROM u WHERE u.w > t.v) q ANTI JOIN x ON x.k = q.k",
    # On the optional side of an outer join, a table keeps its rows without a partner for each row of t.
    "x LEFT JOIN (SELECT u.w AS y, u.k FROM u WHERE u.w > t.v) q ON x.k = q.k",
    "(SELECT u.w AS y, u.k FROM u WHERE u.w > t.v) q RIGHT JOIN x ON x.k = q.k AND x.m > 10",
    "(SELECT m AS y, k FROM x) p SEMI JOIN (SELECT u.k FROM u WHERE u.w > t.v) q ON p.k = q.k",
    "(SELECT m AS y, k FROM x) p ANTI JOIN (SELECT u.k FROM u WHERE u.w > t.v) q ON p.k = q.k",
    "(SELECT m AS y, k FROM x WHERE x.k >= t.k) p LEFT JOIN (SELECT u.k FROM u WHERE u.k >= t.k) q ON p.k = q.k",
    "(SELECT m AS y, k FROM x WHERE x.k >= t.k) p LEFT JOIN (SELECT u.k FROM u WHERE u.w > t.v) q ON p.k = q.k",
    "x LEFT JOIN ((SELECT u.w AS y, u.k FROM u WHERE u.w > t.v) q JOIN (SELECT u.k FROM u WHERE u.k > t.k) p ON p.k = q.k) ON x.k = q.k",
    "x LEFT JOIN (SELECT u.w AS y FROM u WHERE u.k = t.k) q ON true LEFT JOIN (SELECT u.w AS z FROM u WHERE u.k = t.k) p ON p.z = q.y",
    "(SELECT u.w AS y, u.s FROM u WHERE u.k = t.k) q JOIN (SELECT u.s, u.k FROM u WHERE u.s = t.s) p ON p.s = q.s",
    "(SELECT u.w AS y, u.s FROM u WHERE u.k = t.k) q NATURAL JOIN (SELECT DISTINCT u.s FROM u WHERE u.w > t.v) p",
    # Rows from lists.
    "(SELECT unnest([u.w, t.v]) AS y FROM u WHERE u.k = t.k) q",
    "(SELECT unnest([t.v, 9, NULL]) AS y) q",
    "(SELECT e + 1 AS y, count(*) FROM (SELECT unnest([u.k, u.w]) AS e FROM u WHERE u.k >= t.k) r GROUP BY e) q",
    "(SELECT unnest([u.k, u.w]) AS y, count(*) FROM u WHERE u.w > t.v GROUP BY unnest([u.k, u.w])) q",
    "(SELECT e AS y FROM u, unnest([u.k, u.w]) AS l(e) WHERE u.k = t.k) q",
    "(SELECT e AS y FROM u, unnest([t.v, t.k]) AS l(e) WHERE u.k = e) q",
    "(SELECT unnest([u.w, u.k]) AS y FROM u WHERE u.k = t.k UNION SELECT unnest([15, t.v])) q",
    # Set operations. A part that does not read t has its rows for each row of t.
    "(SELECT u.w AS y FROM u WHERE u.k = t.k UNION ALL SELECT 1) q",
    "(SELECT 1 AS y UNION ALL SELECT u.w FROM u WHERE u.k = t.k UNION ALL SELECT m FROM x) q",
    "(SELECT u.w AS y FROM u WHERE u.k = t.k UNION ALL SELECT x.m FROM x WHERE x.k = t.k) q",
    "(SELECT u.w AS y FROM u WHERE u.k = t.k UNION ALL SELECT x.m FROM x WHERE x.m > t.v) q",
    "(SELECT u.w AS y FROM u WHERE u.k = t.k UNION SELECT 15) q",
    "(SELECT u.w AS y FROM u WHERE u.k >= t.k INTERSECT SELECT u.w FROM u WHERE u.s = t.s) q",
    "(SELECT u.w AS y FROM u WHERE u.k >= t.k INTERSECT ALL SELECT w FROM u) q",
    "(SELECT w AS y FROM u EXCEPT SELECT u.w FROM u WHERE u.k = t.k) q",
    "(SELECT w AS y FROM u EXCEPT ALL SELECT u.w FROM u WHERE u.k = t.k) q",
    "((SELECT u.w AS y FROM u WHERE u.k = t.k UNION ALL SELECT m FROM x) ORDER BY y DESC NULLS LAST LIMIT 2) q",
    "(SELECT u.w AS y FROM u WHERE u.k = t.k UNION ALL SELECT m FROM x ORDER BY 1 NULLS FIRST LIMIT 1 OFFSET 1) q",
    "((SELECT u.w AS y FROM u WHERE u.k = t.k ORDER BY u.w LIMIT 1) UNION ALL (SELECT m FROM x ORDER BY m LIMIT 1)) q",
    "(SELECT u.w AS y, u.s FROM u WHERE u.k = t.k UNION ALL BY NAME SELECT s, 2 AS y, 3 AS more FROM u) q",
    "(SELECT count(*) AS y FROM none WHERE none.k = t.k UNION ALL SELECT max(w) FROM none) q",
    "(SELECT NULL AS y UNION ALL SELECT u.w FROM u WHERE u.k = t.k) q",
    "(SELECT u.w * 1.5 AS y FROM u WHERE u.k = t.k UNION ALL SELECT t.v) q",
    "(WITH c AS (SELECT k, w FROM u WHERE w > 3) SELECT c.w AS y FROM c WHERE c.k = t.k UNION ALL SELECT k FROM c) q",
    "(SELECT z AS y FROM (SELECT u.w AS z FROM u WHERE u.k = t.k UNION SELECT t.v) r WHERE z > 4 UNION ALL SELECT t.id) q",
]
IN_PLACES = [
    "SELECT id, (SELECT count(*) FROM {0}) AS c, (SELECT sum(y) FROM {0}) AS s FROM t",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM {0} WHERE y > 7)",
    "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM {0} WHERE y > t.v)",
    "SELECT id, 15 IN (SELECT y FROM {0}) AS i, t.v NOT IN (SELECT y FROM {0}) AS n FROM t",
    "SELECT id FROM t WHERE v >= ALL (SELECT y FROM {0} WHERE y IS NOT NULL)",
]

# The subquery is the set operation itself.
SETS = [
    "SELECT u.w FROM u WHERE u.k = t.k UNION ALL SELECT 25",
    "SELECT k FROM x GROUP BY k UNION ALL SELECT t.v + count(*) FROM u",
    "SELECT u.w FROM u WHERE u.k = t.k UNION SELECT x.m FROM x WHERE x.m > t.v",
    "SELECT w FROM u EXCEPT SELECT u.w FROM u WHERE u.k = t.k",
    "SELECT u.w FROM u WHERE u.w >= t.v INTERSECT SELECT w FROM u WHERE w < 30",
    "(SELECT u.w FROM u WHERE u.k = t.k UNION ALL SELECT m FROM x) ORDER BY 1 DESC NULLS LAST LIMIT 2",
    "WITH c AS (SELECT * FROM u WHERE w > 3) SELECT c.w FROM c WHERE c.k = t.k UNION ALL SELECT t.v",
]
OF_SETS = [
    "SELECT id FROM t WHERE v IN ({0})",
    "SELECT id FROM t WHERE v NOT IN ({0})",
    "SELECT id, EXISTS ({0}) AS e, v > ANY ({0}) AS a FROM t",
    "SELECT id, l.* FROM t, LATERAL ({0}) l(y)",
    "SELECT id, l.* FROM t LEFT JOIN LATERAL ({0}) l(y) ON l.y > 20",
]

PLACES = [
    "SELECT t.k, count(*) AS c FROM t GROUP BY t.k HAVING count(*) > (SELECT count(*) FROM (SELECT u.w FROM u WHERE u.k = t.k) q)",
    "SELECT t.id FROM t JOIN x ON x.k = t.k AND x.m > (SELECT min(y) FROM (SELECT u.w AS y FROM u WHERE u.k = t.k UNION ALL SELECT x.k) q)",
    "SELECT t.id, row_number() OVER (ORDER BY t.id) AS r FROM t QUALIFY r <= (SELECT max(y) FROM (SELECT t.k AS y UNION ALL SELECT 1) q)",
    "SELECT id, CASE WHEN v > 5 THEN (SELECT max(y) FROM (SELECT u.w AS y FROM u WHERE u.k = t.k) q) ELSE -1 END AS c FROM t",
    "SELECT id, (SELECT sum(y) FROM (SELECT u.w AS y FROM u WHERE u.s = o.s) q) AS c FROM (SELECT id, s FROM t WHERE v > 3) o",
    "SELECT id, (SELECT x.m FROM x WHERE x.k = t.k UNION ALL SELECT 1 WHERE t.k IS NULL) AS m FROM t",
    # As in PostgreSQL, a derived table without LATERAL does not see the tables beside it, so t.k is of the outer query. Its own names come first.
    "SELECT id, (SELECT count(*) FROM (SELECT v FROM t WHERE v > 9) q) AS c FROM t",
    "SELECT id, (SELECT count(*) FROM (SELECT k FROM u WHERE w > v) q) AS c FROM t",
]

# A common table expression can have the name of the table that it reads. It must not be planned within its own scope.
NAMES = [
    "SELECT id, (WITH u AS (SELECT w, k AS j FROM u) SELECT sum(y) FROM (SELECT u.w AS y FROM u WHERE u.j = t.k) q) AS r FROM t",
    "SELECT id, (SELECT sum(y) FROM (WITH u AS (SELECT w, k AS j FROM u) SELECT u.w AS y FROM u WHERE u.j = t.k) q) AS r FROM t",
    "SELECT id, (SELECT sum(y) FROM (WITH u AS (SELECT w, k AS j FROM u) SELECT z AS y FROM (SELECT u.w AS z FROM u WHERE u.j = t.k) p) q) AS r FROM t",
    "SELECT id, (WITH u AS (SELECT w, k AS j FROM u) SELECT u.w FROM u WHERE u.j = t.k AND u.w > 20 UNION ALL SELECT w FROM u WHERE w > 90) AS r FROM t",
    "SELECT id, l.y FROM t, LATERAL (WITH u AS (SELECT w, k AS j FROM u) SELECT y FROM (SELECT u.w AS y FROM u WHERE u.j = t.k) q) l",
    "SELECT id FROM t WHERE k IN (WITH u AS (SELECT w, k AS j FROM u) SELECT y FROM (SELECT u.j AS y FROM u WHERE u.w > t.v) q)",
]

# A LIMIT takes the rows of a derived table in their order, as it does without an outer value. DuckDB loses some of these orders, so each
# has a second form that says where the order counts.
ORDERS = [
    ("((SELECT b.w FROM b WHERE b.k = a.k ORDER BY b.w DESC) LIMIT 1)", "(SELECT max(b.w) FROM b WHERE b.k = a.k)"),
    ("((SELECT b.w FROM b WHERE b.k = a.k ORDER BY b.w DESC LIMIT 9 OFFSET 2) LIMIT 1 OFFSET 3)",
     "(SELECT b.w FROM b WHERE b.k = a.k ORDER BY b.w DESC LIMIT 1 OFFSET 5)"),
    ("((SELECT b.w FROM b WHERE b.k = a.k UNION ALL SELECT 5000 ORDER BY 1 DESC) LIMIT 1 OFFSET 1)", "(SELECT max(b.w) FROM b WHERE b.k = a.k)"),
    ("(SELECT count(*) FROM ((SELECT b.w FROM b WHERE b.k = a.k ORDER BY b.w LIMIT 5) LIMIT 9 OFFSET 3) q)", "2"),
    ("(SELECT count(*) FROM ((SELECT b.w FROM b WHERE b.k = a.k ORDER BY b.w LIMIT 5) LIMIT 9 OFFSET 7) q)", "0"),
    ("(SELECT y FROM (SELECT b.w AS y FROM b WHERE b.k = a.k ORDER BY b.w DESC) q LIMIT 1)", "(SELECT max(b.w) FROM b WHERE b.k = a.k)"),
    ("(SELECT y FROM (SELECT b.w AS y FROM b WHERE b.k = a.k ORDER BY b.s) q WHERE y > 100 LIMIT 1 OFFSET 2)",
     "(SELECT b.w FROM b WHERE b.k = a.k AND b.w > 100 ORDER BY b.s LIMIT 1 OFFSET 2)"),
    ("(SELECT y FROM (SELECT b.w AS y FROM b WHERE b.w > a.id * 10 ORDER BY b.w) q WHERE y % 7 = a.k LIMIT 1)",
     "(SELECT min(b.w) FROM b WHERE b.w > a.id * 10 AND b.w % 7 = a.k)"),
]


def nested():
    """Planning a level twice would double the work with each one."""
    query = "SELECT u.w AS y FROM u WHERE u.k = t.k"
    for level in range(24):
        query = (f"SELECT y + 1 AS y FROM ({query}) q{level}" + (" UNION ALL SELECT t.id" if level % 6 == 5 else "") +
                 (" WHERE y IN (WITH c AS (SELECT y FROM (SELECT 1 AS y) a) SELECT y FROM c)" if level == 20 else ""))
    return f"SELECT id, (SELECT count(*) FROM ({query}) q) AS c FROM t"


def write(queries, file):
    for name, (columns, rows) in SETUP.items():
        file.table(name, columns, rows)
    file.statement("CREATE TABLE none (k BIGINT, w BIGINT, s VARCHAR)")
    for query in queries:
        file.query(query)


def in_order(file):
    file.statement("CREATE TABLE a AS SELECT i AS id, i % 5 AS k FROM range(10) AS r(i)")
    file.statement("CREATE TABLE b AS SELECT i * 31 % 7 AS k, i * 79 % 141 AS w, 's' || i AS s FROM range(140) AS r(i)")
    for query, same in ORDERS:
        file.query(f"SELECT id, {query} IS NOT DISTINCT FROM {same} AS same FROM a ORDER BY id", ["id int64", "same boolean"], [(i, True) for i in range(10)])


FILES = {"derived_tables": functools.partial(write, [place.format(table) for table in TABLES for place in IN_PLACES]),
         "set_operations": functools.partial(write, [place.format(query) for query in SETS for place in OF_SETS]),
         "places": functools.partial(write, [*PLACES, *NAMES, nested()]), "orders": in_order}
