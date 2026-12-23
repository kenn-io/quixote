# SPDX-License-Identifier: MIT
"""A name with parentheses in FROM is a call of a function, with a schema or without, as in DuckDB."""
import os
import re

import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({"a": pa.array([1, 2], pa.int64()), "b": pa.array([10, 20], pa.int64())})


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for run in (session.execute, db.execute):
            run("CREATE TABLE t AS SELECT * FROM (VALUES (1, 10), (2, 20)) v(a, b)")
            run("CREATE TABLE range AS SELECT 5 AS a, 6 AS b")  # a table with the name of a function
            run("CREATE TEMP TABLE kept AS SELECT 7 AS a, 8 AS b")
        yield session, db


def rows(session, sql):
    table = pa.table(session.sql(sql).collect())
    return table.column_names, list(zip(*(column.to_pylist() for column in table.columns)))


@pytest.mark.parametrize("sql", [
    "SELECT * FROM main.range(3)", 'SELECT * FROM MAIN."Range"(3)', "SELECT * FROM main.range (3) AS r", "SELECT * FROM main.generate_series(1, 5, 2) AS g(i)",
    "SELECT * FROM t JOIN main.range(2) r ON r.range = t.a", "SELECT * FROM t, main.range(2) ORDER BY ALL",
    "SELECT * FROM (SELECT max(range) AS m FROM main.range(4))", "WITH c AS (SELECT * FROM main.range(2)) SELECT count(*) AS n FROM c",
    # Without parentheses it is the table.
    "SELECT * FROM range", "SELECT * FROM main.range", "SELECT * FROM main.range AS r(x, y)", "SELECT r.x FROM main.range r(x, y), main.range(2)",
    "SELECT x FROM main.t AS q(x, y)", "SELECT x, y FROM temp.kept AS kept(x, y)",
])
def test_same_answers_as_duckdb(engines, sql):
    session, db = engines
    cursor = db.execute(sql)
    assert rows(session, sql) == ([column[0] for column in cursor.description], cursor.fetchall())


def test_the_own_catalog(engines):
    # DuckDB has its functions in a catalog called system.
    assert rows(engines[0], "SELECT * FROM quixote.main.range(2)") == (["range"], [(0,), (1,)])


@pytest.mark.parametrize("call", ["t(1)", "main.t(1)", "main.t()", "main.nosuch(3)", "nosuch(3)", "temp.range(3)", "temp.kept(1)", "nosuch.range(3)",
                                  "nosuch.main.range(3)", "t, nosuch.range(3)", "main.t(a.x)", "main.t(x + 1)"])
def test_unknown_functions(engines, call):
    session, db = engines
    with pytest.raises(duckdb.Error):
        db.execute(f"SELECT * FROM {call}")
    with pytest.raises(NotImplementedError, match=r"unknown table function: [a-z.]+$"):
        session.sql(f"SELECT * FROM {call}")


@pytest.mark.parametrize("columns", ["x, y", "X, Y", "date, value", "order, by", "left, count", '"a b", "A""q"'])
@pytest.mark.parametrize("table", ["t", "main.t", "quixote.main.t", "temp.kept"])
def test_the_error_shows_how_to_name_columns(engines, table, columns):
    # Up to 0.5.1 a list of names after a table with a schema named its columns.
    session, db = engines
    with pytest.raises(duckdb.Error):
        db.execute(f"SELECT * FROM {table.removeprefix('quixote.')}({columns})")
    with pytest.raises(NotImplementedError, match="unknown table function") as failure:
        session.sql(f"SELECT * FROM {table}({columns})")
    name = table.split(".")[-1]
    assert str(failure.value).endswith(f"to name the columns of a table, write {table} AS {name}({columns})")
    suggested = re.search(r"write (.*)$", str(failure.value)).group(1)
    names, values = rows(session, f"SELECT * FROM {suggested}")
    assert names == [c.strip('"').replace('""', '"') for c in columns.split(", ")]
    assert values == rows(session, f"SELECT * FROM {table}")[1]


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
def test_files(tmp_path):
    pq = pytest.importorskip("pyarrow.parquet")
    path = tmp_path / "data.parquet"
    pq.write_table(T, path)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("range", str(path))  # a file with the name of a function
        assert rows(session, "SELECT a FROM main.range") == (["a"], [(1,), (2,)])
        assert rows(session, "SELECT * FROM main.range(1)") == (["range"], [(0,)])
        assert rows(session, f"SELECT b FROM main.read_parquet('{path}')") == (["b"], [(10,), (20,)])
        with pytest.raises(NotImplementedError, match=r"unknown table function: other.read_parquet$"):
            session.sql(f"SELECT b FROM other.read_parquet('{path}')")


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
def test_parameters_beside_a_file_that_is_not_known():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        joined = cursor.adbc_prepare("SELECT count(*) FROM main.read_parquet(?) p JOIN main.range(?) r ON TRUE")
        assert joined.types == [pa.string(), pa.int64()]
