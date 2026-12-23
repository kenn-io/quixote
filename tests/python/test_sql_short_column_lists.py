# SPDX-License-Identifier: MIT
"""A list of column names after an alias, a WITH query or a view can be shorter than the columns."""
import os

import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for run in (session.execute, db.execute):
            run("CREATE TABLE t AS SELECT * FROM (VALUES (1, 10, 5), (2, 20, 6), (3, 30, 7)) v(a, b, c)")
            run("CREATE TABLE u AS SELECT * FROM (VALUES (1, 10), (2, 21)) v(k, b)")
            run("CREATE VIEW two(x, y) AS SELECT * FROM t")
            run("CREATE TEMP VIEW one(x) AS SELECT * FROM two")
        yield session, db


def rows(session, sql):
    table = pa.table(session.sql(sql).collect())
    return table.column_names, list(zip(*(column.to_pylist() for column in table.columns)))


@pytest.mark.parametrize("sql", [
    "SELECT * FROM t AS q(x) ORDER BY x", "SELECT * FROM t q(x, y) ORDER BY x", "SELECT q.b, q.x FROM t AS q(x) ORDER BY b DESC",
    "SELECT sum(b) AS s FROM t AS q(x) GROUP BY x HAVING x > 1 ORDER BY s", "SELECT * EXCLUDE (x) FROM t AS q(x) ORDER BY b",
    # Subqueries and WITH queries.
    "SELECT * FROM (SELECT a, b + 1 AS n FROM t) AS q(x) ORDER BY x", "SELECT * FROM (SELECT a, b + 1, c FROM t) AS q(x, y) ORDER BY x",
    "SELECT x, y FROM (VALUES (1, 2, 3), (4, 5, 6)) AS q(x, y) ORDER BY x",
    "WITH w(x) AS (SELECT * FROM t) SELECT * FROM w ORDER BY x", "WITH w AS (SELECT * FROM t) SELECT * FROM w AS q(x) ORDER BY x",
    "WITH w(x, y) AS (SELECT * FROM t) SELECT * FROM w AS q(z) ORDER BY z", "WITH w(x) AS (SELECT * FROM t) SELECT * FROM w AS q(z, b2) ORDER BY z",
    # A view has names of its own, and a list after its alias goes on top of them.
    "SELECT * FROM two ORDER BY x", "SELECT * FROM one ORDER BY x", "SELECT * FROM two AS q(z) ORDER BY z", "SELECT * FROM one AS q(z, w) ORDER BY z",
    "SELECT * FROM one AS q(p, q, r) ORDER BY p",
    # Joins find a column by its new name, and by the old one if it has no new one.
    "SELECT * FROM t AS q(k) JOIN u AS r(k, z) USING (k) ORDER BY k", "SELECT q.b, r.b AS rb FROM t AS q(k) JOIN u AS r USING (k) ORDER BY k",
    "SELECT count(*) AS n FROM t AS q(k) JOIN u USING (b)", "SELECT count(*) AS n FROM t AS q(k) NATURAL JOIN u",
    "SELECT count(*) AS n FROM t AS q(z) NATURAL JOIN u", "SELECT count(*) AS n FROM t AS q(z, y) JOIN u AS r(z) USING (z)",
    "SELECT q.c, r.b FROM t AS q(x) LEFT JOIN u AS r(y) ON q.x = r.y AND r.b > 10 ORDER BY c",
    "SELECT x, s FROM t AS q(x), LATERAL (SELECT q.b + x AS s) l ORDER BY x",
    "SELECT x, m, n FROM t AS q(x), LATERAL (SELECT max(r.b) + x, count(*) AS n FROM u AS r(y) WHERE r.y <= x) l(m) ORDER BY x",
    "SELECT x FROM t AS q(x) WHERE EXISTS (SELECT 1 FROM u AS r(y) WHERE r.b = q.b)",
])
def test_same_answers_as_duckdb(engines, sql):
    session, db = engines
    cursor = db.execute(sql)
    assert rows(session, sql) == ([column[0] for column in cursor.description], cursor.fetchall())


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
def test_files(engines, tmp_path):
    pq = pytest.importorskip("pyarrow.parquet")
    path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"a": [1], "b": [2], "c": [3]}), path)
    for source in (f"'{path}'", f"read_parquet('{path}')"):
        assert rows(engines[0], f"SELECT * FROM {source} AS q(x, y)") == (["x", "y", "c"], [(1, 2, 3)])


def test_columns_that_differ_from_duckdb(engines):
    session, db = engines
    # The columns of VALUES are col1, col2 and so on here, and col0, col1 there.
    assert rows(session, "SELECT * FROM (VALUES (1, 2, 3)) AS q(x)") == (["x", "col2", "col3"], [(1, 2, 3)])
    # A new name can be the one that another column keeps. DuckDB reads the first of them.
    assert rows(session, "SELECT * FROM t AS q(b) WHERE c = 5") == (["b", "b_1", "c"], [(1, 10, 5)])
    assert db.execute("SELECT b FROM t AS q(b) WHERE c = 5").fetchall() == [(1,)]
    for sql in ("SELECT b FROM t AS q(b)", "SELECT 1 FROM t AS q(b) JOIN u USING (b)", "SELECT 1 FROM t AS q(b) NATURAL JOIN u"):
        with pytest.raises(ValueError, match="ambiguous column reference: b"):
            session.sql(sql)


@pytest.mark.parametrize("sql, message", [
    ("SELECT a FROM t AS q(x)", "unknown column: a"),
    ("SELECT 1 FROM t AS q(x) JOIN u ON q.a = k", "unknown column: q.a"),
    ("SELECT * FROM t AS q(x, y, z, w)", "column alias list has 4 names, but there are only 3 columns"),
    ("SELECT * FROM range(3) AS q(x, y)", "column alias list has 2 names, but there is only 1 column"),
    ("SELECT * FROM (VALUES (1), (2)) AS q(x, y)", "column alias list has 2 names, but there is only 1 column"),
    ("SELECT * FROM two AS q(x, y, z, w)", "column alias list has 4 names, but there are only 3 columns"),
    ("WITH w(x, y) AS (SELECT 1) SELECT * FROM w", "CTE 'w': column alias list has 2 names, but there is only 1 column"),
    ("WITH w(x) AS (SELECT 1) SELECT * FROM w AS q(x, y)", "column alias list has 2 names, but there is only 1 column"),
    ("SELECT 1 FROM t, LATERAL (SELECT count(*) FROM u WHERE k < t.a) l(x, y)", "column alias list has 2 names, but there is only 1 column"),
    ("CREATE VIEW v(x, y) AS SELECT 1 AS a", "view 'v': column alias list has 2 names, but there is only 1 column"),
])
def test_errors(engines, sql, message):
    with pytest.raises(ValueError, match=message):
        engines[0].execute(sql)


def test_a_view_describes_its_names(engines):
    assert [row[0] for row in rows(engines[0], "DESCRIBE two")[1]] == ["x", "y", "c"]
    assert [row[0] for row in rows(engines[0], "DESCRIBE one")[1]] == ["x", "y", "c"]
