"""Subqueries that read the outer query in a derived table or in a part of a set operation, compared with DuckDB."""
import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

T = pa.table({"id": range(1, 9), "k": [1, 2, 2, 3, None, 5, 1, None], "v": [10, 25, 7, None, 40, 3, 10, 0],
              "s": ["a", "b", None, "a", "c", "b", "a", "a"]})
U = pa.table({"k": [1, 1, 2, 2, 2, 4, None, 5], "w": [5, 15, 15, 30, None, 1, 8, 3], "s": ["a", "b", "b", "b", "c", None, "a", "a"]})
X = pa.table({"k": [1, 2, 3, 5], "m": [100, 7, 30, None]})


@pytest.fixture(scope="module")
def connections():
    with qe.Session() as session, duckdb.connect() as duck:
        for connection in (session, duck):
            for name, table in (("t", T), ("u", U), ("x", X), ("none", U.slice(0, 0))):
                connection.register(name, table)
        yield session, duck


def compare(connections, sql):
    session, duck = connections
    expected = sorted(duck.execute(sql).fetchall(), key=repr)
    rows = pa.table(session.sql(sql).collect())
    assert sorted(zip(*rows.to_pydict().values()), key=repr) == expected


# Each stands in a SELECT over u or none for the rows of one row of t.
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


@pytest.mark.parametrize("table", TABLES)
def test_derived_table(connections, table):
    compare(connections, f"SELECT id, (SELECT count(*) FROM {table}) AS c, (SELECT sum(y) FROM {table}) AS s FROM t")
    compare(connections, f"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM {table} WHERE y > 7)")
    compare(connections, f"SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM {table} WHERE y > t.v)")
    compare(connections, f"SELECT id, 15 IN (SELECT y FROM {table}) AS i, t.v NOT IN (SELECT y FROM {table}) AS n FROM t")
    compare(connections, f"SELECT id FROM t WHERE v >= ALL (SELECT y FROM {table} WHERE y IS NOT NULL)")


# The subquery is the set operation itself.
@pytest.mark.parametrize("query", [
    "SELECT u.w FROM u WHERE u.k = t.k UNION ALL SELECT 25",
    "SELECT k FROM x GROUP BY k UNION ALL SELECT t.v + count(*) FROM u",
    "SELECT u.w FROM u WHERE u.k = t.k UNION SELECT x.m FROM x WHERE x.m > t.v",
    "SELECT w FROM u EXCEPT SELECT u.w FROM u WHERE u.k = t.k",
    "SELECT u.w FROM u WHERE u.w >= t.v INTERSECT SELECT w FROM u WHERE w < 30",
    "(SELECT u.w FROM u WHERE u.k = t.k UNION ALL SELECT m FROM x) ORDER BY 1 DESC NULLS LAST LIMIT 2",
    "WITH c AS (SELECT * FROM u WHERE w > 3) SELECT c.w FROM c WHERE c.k = t.k UNION ALL SELECT t.v",
])
def test_set_operation(connections, query):
    compare(connections, f"SELECT id FROM t WHERE v IN ({query})")
    compare(connections, f"SELECT id FROM t WHERE v NOT IN ({query})")
    compare(connections, f"SELECT id, EXISTS ({query}) AS e, v > ANY ({query}) AS a FROM t")
    compare(connections, f"SELECT id, l.* FROM t, LATERAL ({query}) l(y)")
    compare(connections, f"SELECT id, l.* FROM t LEFT JOIN LATERAL ({query}) l(y) ON l.y > 20")


def test_one_value_from_a_set_operation(connections):
    compare(connections, "SELECT id, (SELECT x.m FROM x WHERE x.k = t.k UNION ALL SELECT 1 WHERE t.k IS NULL) AS m FROM t")
    session, duck = connections
    query = "SELECT id, (SELECT u.w FROM u WHERE u.k = t.k UNION ALL SELECT 1) AS m FROM t"
    with pytest.raises(duckdb.Error, match="More than one row"):
        duck.execute(query).fetchall()
    with pytest.raises(ValueError, match="more than one row"):
        session.sql(query).collect()


@pytest.mark.parametrize("query", [
    "SELECT t.k, count(*) AS c FROM t GROUP BY t.k HAVING count(*) > (SELECT count(*) FROM (SELECT u.w FROM u WHERE u.k = t.k) q)",
    "SELECT t.id FROM t JOIN x ON x.k = t.k AND x.m > (SELECT min(y) FROM (SELECT u.w AS y FROM u WHERE u.k = t.k UNION ALL SELECT x.k) q)",
    "SELECT t.id, row_number() OVER (ORDER BY t.id) AS r FROM t QUALIFY r <= (SELECT max(y) FROM (SELECT t.k AS y UNION ALL SELECT 1) q)",
    "SELECT id, CASE WHEN v > 5 THEN (SELECT max(y) FROM (SELECT u.w AS y FROM u WHERE u.k = t.k) q) ELSE -1 END AS c FROM t",
    "SELECT id, (SELECT sum(y) FROM (SELECT u.w AS y FROM u WHERE u.s = o.s) q) AS c FROM (SELECT id, s FROM t WHERE v > 3) o",
])
def test_places_of_the_subquery(connections, query):
    compare(connections, query)


# A LIMIT takes the rows of a derived table in their order, as it does without an outer value. DuckDB loses some of these
# orders, so it gets a second form that says where the order counts.
@pytest.mark.parametrize("query, same", [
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
])
@pytest.mark.parametrize("threads", [1, 8])
def test_order_of_the_rows(query, same, threads):
    outer = pa.table({"id": range(10), "k": [i % 5 for i in range(10)]})
    inner = pa.table({"k": [i * 31 % 7 for i in range(140)], "w": [i * 79 % 141 for i in range(140)], "s": [f"s{i}" for i in range(140)]})
    with make_runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session, duckdb.connect() as duck:
        session.register("a", outer)
        session.register("b", pa.Table.from_batches(inner.to_batches(8)))
        duck.register("a", outer)
        duck.register("b", inner)
        rows = pa.table(session.sql(f"SELECT id, {query} AS r FROM a ORDER BY id").collect())["r"].to_pylist()
        assert rows == [row[1] for row in duck.execute(f"SELECT id, {same} AS r FROM a ORDER BY id").fetchall()]


# A common table expression can have the name of the table that it reads. It must not be planned within its own scope.
@pytest.mark.parametrize("query", [
    "SELECT id, (WITH u AS (SELECT w, k AS j FROM u) SELECT sum(y) FROM (SELECT u.w AS y FROM u WHERE u.j = t.k) q) AS r FROM t",
    "SELECT id, (SELECT sum(y) FROM (WITH u AS (SELECT w, k AS j FROM u) SELECT u.w AS y FROM u WHERE u.j = t.k) q) AS r FROM t",
    "SELECT id, (SELECT sum(y) FROM (WITH u AS (SELECT w, k AS j FROM u) SELECT z AS y FROM (SELECT u.w AS z FROM u WHERE u.j = t.k) p) q) AS r FROM t",
    "SELECT id, (WITH u AS (SELECT w, k AS j FROM u) SELECT u.w FROM u WHERE u.j = t.k AND u.w > 20 UNION ALL SELECT w FROM u WHERE w > 90) AS r FROM t",
    "SELECT id, l.y FROM t, LATERAL (WITH u AS (SELECT w, k AS j FROM u) SELECT y FROM (SELECT u.w AS y FROM u WHERE u.j = t.k) q) l",
    "SELECT id FROM t WHERE k IN (WITH u AS (SELECT w, k AS j FROM u) SELECT y FROM (SELECT u.j AS y FROM u WHERE u.w > t.v) q)",
])
def test_common_table_expression_with_the_name_of_its_table(connections, query):
    compare(connections, query)


def test_names(connections):
    # As in PostgreSQL, a derived table without LATERAL does not see the tables beside it. Here t.k is of the outer query.
    session, _ = connections
    rows = session.sql("SELECT id, (SELECT max(q.y) FROM t, (SELECT t.k AS y) q) AS y FROM t ORDER BY id").collect()
    assert pa.table(rows)["y"].to_pylist() == T["k"].to_pylist()
    # Its own names come first.
    compare(connections, "SELECT id, (SELECT count(*) FROM (SELECT v FROM t WHERE v > 9) q) AS c FROM t")
    compare(connections, "SELECT id, (SELECT count(*) FROM (SELECT k FROM u WHERE w > v) q) AS c FROM t")


def test_changed_rows():
    with qe.Session() as session:
        session.execute("CREATE TABLE a AS SELECT i AS k, 0 AS n FROM range(5) r(i)")
        session.execute("CREATE TABLE b AS SELECT i % 3 AS k, i AS w FROM range(10) r(i)")
        session.execute("UPDATE a SET n = (SELECT sum(y) FROM (SELECT b.w AS y FROM b WHERE b.k = a.k UNION ALL SELECT 100) q)")
        assert pa.table(session.sql("SELECT n FROM a ORDER BY k").collect())["n"].to_pylist() == [118, 112, 115, 100, 100]
        session.execute("DELETE FROM a WHERE EXISTS (SELECT 1 FROM (SELECT b.w FROM b WHERE b.k = a.k) q WHERE w > 7)")
        assert pa.table(session.sql("SELECT k FROM a ORDER BY k").collect())["k"].to_pylist() == [1, 3, 4]


@pytest.mark.parametrize("query, message", [
    ("SELECT (SELECT count(*) FROM (SELECT u.k FROM u WHERE u.w > t.v) q FULL JOIN x ON q.k = x.k) FROM t", "a FULL JOIN with a subquery"),
    ("SELECT (SELECT count(*) FROM x LEFT JOIN (SELECT u.k FROM u WHERE u.w > t.v) q USING (k)) FROM t", "USING or NATURAL .* use ON"),
    ("SELECT (SELECT count(*) FROM x NATURAL LEFT JOIN (SELECT u.k FROM u WHERE u.w > t.v) q) FROM t", "USING or NATURAL .* use ON"),
    ("SELECT (SELECT max(r) FROM (SELECT row_number() OVER (ORDER BY u.w) AS r FROM u WHERE u.k = t.k) q) FROM t", "a window function"),
    ("SELECT (SELECT count(*) FROM (SELECT u.k FROM u WHERE u.k = t.k GROUP BY ROLLUP (u.k)) q) FROM t", "GROUPING SETS"),
    ("SELECT (SELECT count(*) FROM (SELECT u.k FROM u WHERE u.w > (SELECT max(m) FROM x WHERE x.k = t.k)) q) FROM t", "'t.k' in FROM"),
    ("SELECT (SELECT count(*) FROM (VALUES (t.k)) q) FROM t", "'t.k' in FROM"),
    ("SELECT (SELECT count(*) FROM (SELECT 1 UNION ALL VALUES (t.k)) q) FROM t", "'t.k' in FROM"),
    ("SELECT (SELECT count(*) FROM u JOIN x ON x.m > t.v) FROM t", "'t.v' in FROM"),
    ("SELECT (SELECT count(*) FROM (SELECT e FROM u, unnest([t.v]) AS l(e)) q) FROM t", "'t.v' in FROM"),
    ("SELECT (SELECT count(*) FROM (SELECT unnest([t.v]) AS e, count(*) FROM u GROUP BY unnest([t.v])) q) FROM t", "in GROUP BY"),
    # Neither side reads t, although both have a column k as t does.
    ("SELECT (SELECT count(*) FROM (SELECT k FROM u UNION ALL SELECT k FROM x ORDER BY t.v) q) FROM t", "'t.v' in"),
    ("SELECT (SELECT count(*) FROM (SELECT k FROM u WHERE u.k = t.k UNION ALL SELECT k FROM x ORDER BY t.v) q) FROM t", "'t.v' in"),
])
def test_what_is_refused(connections, query, message):
    with pytest.raises(NotImplementedError, match=message):
        connections[0].sql(query)


# After GROUP BY, a subquery reads the groups of the outer query. The error says what it cannot read there.
@pytest.mark.parametrize("query, kind, message", [
    ("SELECT k % 3 FROM t GROUP BY k % 3 HAVING EXISTS (SELECT 1 FROM u WHERE u.k = t.k % 3)", NotImplementedError,
     "'t.k' .* computed group key .* subquery in FROM"),
    ("SELECT k % 3, (SELECT max(w) FROM u WHERE u.k = t.k % 3) FROM t GROUP BY 1", NotImplementedError, "'t.k' .* computed group key"),
    ("SELECT k FROM t GROUP BY k HAVING EXISTS (SELECT 1 FROM u WHERE u.w > sum(t.v))", NotImplementedError, "'v' here, belongs to the outer query"),
    ("SELECT k FROM t GROUP BY k HAVING EXISTS (SELECT u.s FROM u WHERE u.k = t.k GROUP BY u.s HAVING count(*) > max(t.v))", NotImplementedError,
     "'v' here, belongs to the outer query"),
    ("SELECT k FROM t GROUP BY k ORDER BY (SELECT count(*) FROM u WHERE u.w > sum(t.v))", NotImplementedError, "'v' here, belongs to the outer query"),
    # Not a matter of support.
    ("SELECT k FROM t GROUP BY k HAVING EXISTS (SELECT 1 FROM u WHERE u.w = t.v)", ValueError, "'t.v' must appear in the GROUP BY clause"),
    ("SELECT k FROM t GROUP BY k HAVING EXISTS (SELECT 1 FROM u WHERE sum(u.w) > 3)", ValueError, "aggregate function 'sum' is not allowed here"),
    ("SELECT k FROM t GROUP BY k HAVING EXISTS (SELECT 1 FROM u WHERE u.w = t.nothing)", ValueError, "unknown column: t.nothing"),
])
def test_what_a_subquery_cannot_read_of_groups(connections, query, kind, message):
    with pytest.raises(kind, match=message):
        connections[0].sql(query)


def test_deep_nesting_plans_each_level_once(connections):
    # Planning a level twice would double the work with each one.
    query = "SELECT u.w AS y FROM u WHERE u.k = t.k"
    for level in range(24):
        query = f"SELECT y + 1 AS y FROM ({query}) q{level}" + (" UNION ALL SELECT t.id" if level % 6 == 5 else "") + \
                (f" WHERE y IN (WITH c AS (SELECT y FROM (SELECT 1 AS y) a) SELECT y FROM c)" if level == 20 else "")
    compare(connections, f"SELECT id, (SELECT count(*) FROM ({query}) q) AS c FROM t")


def test_parameters():
    pytest.importorskip("adbc_driver_manager.dbapi")
    from quixote import adbc

    query = ("SELECT id, (SELECT count(*) FROM (SELECT u.w AS y FROM u WHERE u.k = t.k AND u.w > ? UNION ALL SELECT ?) q WHERE y < ?) AS c "
             "FROM t WHERE id < 5 ORDER BY id")
    with adbc.connect() as connection, connection.cursor() as cursor, duckdb.connect() as duck:
        for name, table in (("t", T), ("u", U)):
            cursor.adbc_ingest(name, table)
            duck.register(name, table)
        cursor.execute(query, (4, 3, 20))
        assert cursor.fetchall() == duck.execute(query, (4, 3, 20)).fetchall()
