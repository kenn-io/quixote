# SPDX-License-Identifier: MIT
"""An alias after a join in parentheses makes one table of it, as in DuckDB and PostgreSQL."""
import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for run in (session.execute, db.execute):
            run("CREATE TABLE t AS SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30)) v(k, a)")
            run("CREATE TABLE u AS SELECT * FROM (VALUES (1, 100), (2, 200), (4, 400)) v(k, b)")
            run("CREATE TABLE w AS SELECT * FROM (VALUES (1, 7), (2, 8)) v(z, c)")
        yield session, db


def rows(session, sql):
    table = pa.table(session.sql(sql).collect())
    return table.column_names, list(zip(*(column.to_pylist() for column in table.columns)))


@pytest.mark.parametrize("sql", [
    "SELECT * FROM (t JOIN w ON k = z) AS q ORDER BY 1", "SELECT q.c, a FROM (t JOIN w ON t.k = w.z) q WHERE q.a > 10",
    'SELECT "Q r".a FROM (t JOIN w ON k = z) AS "Q r" ORDER BY 1', "SELECT t.c FROM (t JOIN w ON t.k = w.z) AS t ORDER BY 1",
    # Both tables have a column k. The second one is k_1.
    "SELECT * FROM (t JOIN u ON t.k = u.k) AS q ORDER BY 1", "SELECT q.k_1, k, q.b FROM (t LEFT JOIN u ON t.k = u.k) AS q ORDER BY q.k",
    "SELECT * FROM (t AS x JOIN t AS y ON x.k = y.k) AS q ORDER BY 1",
    # USING and NATURAL give one column k, which has a value on each side of an outer join.
    "SELECT * FROM (t JOIN u USING (k)) AS q ORDER BY 1", "SELECT q.k, q.a, q.b FROM (t FULL JOIN u USING (k)) AS q ORDER BY k",
    "SELECT * FROM (t RIGHT JOIN u USING (k)) AS q ORDER BY k", "SELECT q.* FROM (t NATURAL JOIN u) AS q ORDER BY 1",
    "SELECT q.k, sum(q.b) AS s FROM (t LEFT JOIN u USING (k)) AS q GROUP BY q.k ORDER BY q.k", "SELECT max(q.a) AS m FROM (t SEMI JOIN u USING (k)) AS q",
    # A list of names for the columns.
    "SELECT * FROM (t JOIN w ON k = z) AS q(n, m, o, p) ORDER BY n", "SELECT q.o FROM (t JOIN u USING (k)) q(n, m, o) ORDER BY 1",
    "SELECT * FROM (t JOIN u ON t.k = u.k) AS q(n, m, o, p) ORDER BY n", "SELECT * FROM (t FULL JOIN u USING (k)) AS q(n, m, o) ORDER BY n",
    # It stands wherever a table does.
    "SELECT q.a, u.b FROM (t JOIN w ON k = z) AS q JOIN u USING (k) ORDER BY 1", "SELECT u.b, q.a FROM u LEFT JOIN (t JOIN w ON k = z) AS q ON q.k = u.k ORDER BY 1",
    "SELECT p.a, p.b FROM ((t JOIN w ON k = z) AS q JOIN u USING (k)) AS p ORDER BY 1",
    "SELECT q.a, r.c FROM (t JOIN w ON k = z) q JOIN (t JOIN w ON k = z) r ON q.k = r.k ORDER BY 1",
    "SELECT q.a, s FROM (t JOIN w ON k = z) AS q, LATERAL (SELECT q.a + q.c AS s) l ORDER BY 1",
    "SELECT q.a FROM (t JOIN w ON k = z) AS q WHERE EXISTS (SELECT 1 FROM u WHERE u.k = q.k AND u.b > 100)",
    "SELECT q.c FROM ((SELECT 1 AS x) r JOIN w ON r.x = w.z) AS q", "SELECT q.c FROM (range(2) r JOIN w ON r.range = w.z) AS q",
    "SELECT q.la FROM (t JOIN LATERAL (SELECT t.a + 1 AS la) l ON true) AS q ORDER BY 1",
    # A word after the parentheses can begin the next join. Without an alias the tables keep their names.
    "SELECT * FROM (t JOIN w ON k = z) LEFT JOIN u USING (k) ORDER BY 1", "SELECT t.a, w.c FROM (t JOIN w ON k = z) ORDER BY 1",
])
def test_same_answers_as_duckdb(engines, sql):
    session, db = engines
    cursor = db.execute(sql)
    assert rows(session, sql) == ([column[0] for column in cursor.description], cursor.fetchall())


@pytest.mark.parametrize("sql, message", [
    ("SELECT t.a FROM (t JOIN w ON k = z) AS q", "unknown column: t.a"),
    ("SELECT q.k_1 FROM (t JOIN u USING (k)) AS q", "unknown column: q.k_1"),
    ("SELECT 1 FROM (t JOIN u USING (k)) AS q(n, m, o, p)", "column alias list has 4 names"),
    # Only a join becomes a table like this.
    ("SELECT * FROM (t) AS q", "unexpected trailing token: 'AS'"),
    ("SELECT * FROM (t AS r) AS q", "unexpected trailing token: 'AS'"),
    ("SELECT * FROM (t, w) AS q", "unexpected trailing token: 'AS'"),
    ("SELECT * FROM (t JOIN w ON k = z, u) AS q", "unexpected trailing token: 'AS'"),
])
def test_errors_as_in_duckdb(engines, sql, message):
    session, db = engines
    with pytest.raises(duckdb.Error):
        db.execute(sql)
    with pytest.raises(ValueError, match=message):
        session.sql(sql)


def test_tables_to_the_left_are_out_of_reach(engines):
    # As in a subquery without LATERAL, and as in PostgreSQL. DuckDB allows it.
    with pytest.raises(ValueError, match="unknown column: t.k"):
        engines[0].sql("SELECT * FROM t, (w JOIN u ON w.z = t.k) AS q")


def test_nesting_has_a_limit(engines):
    def nested(levels):
        joins = "".join(f" JOIN t AS t{i} ON t{i}.k = 1) AS q{i}" for i in range(levels))
        return "SELECT count(*) AS n FROM " + "(" * levels + "t" + joins

    assert rows(engines[0], nested(20)) == (["n"], [(3,)])
    with pytest.raises(ValueError, match="nesting depth"):
        engines[0].sql(nested(5000))
