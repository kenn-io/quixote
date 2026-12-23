"""The table functions range and generate_series, checked against DuckDB."""
import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({"k": [1, 2, 3, 9]})


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        session.register("t", T)
        db.register("t", T)
        yield session, db


def rows(session, sql):
    table = pa.table(session.sql(sql).collect())
    return table.column_names, list(zip(*(column.to_pylist() for column in table.columns)))


@pytest.mark.parametrize("sql", [
    "SELECT * FROM range(3)", "SELECT * FROM range(-3)", "SELECT * FROM range(0)", "SELECT * FROM range(2, 5)",
    "SELECT * FROM range(1, 10, 3)", "SELECT * FROM range(1, 11, 3)", "SELECT * FROM range(5, 1, -2)",
    "SELECT * FROM range(1, 5, -1)", "SELECT * FROM range(1 + 1, 2 * 4)", "SELECT * FROM range('3')",
    "SELECT * FROM generate_series(3)", "SELECT * FROM generate_series(1, 3)", "SELECT * FROM generate_series(1, 10, 3)",
    "SELECT * FROM generate_series(5, 1, -2)", "SELECT * FROM generate_series(2, 1)", "SELECT * FROM generate_series(-1)",
    "SELECT * FROM range(NULL)", "SELECT * FROM range(1, NULL)", "SELECT * FROM generate_series(1, 3, NULL)", "SELECT * FROM range(1, NULL, 0)",
    # The ends of the type.
    "SELECT * FROM generate_series(9223372036854775806, 9223372036854775807)",
    "SELECT * FROM range(9223372036854775806, 9223372036854775807)",
    "SELECT * FROM generate_series(-9223372036854775807, 9223372036854775807, 9223372036854775807)",
    "SELECT * FROM range(9223372036854775800, 9223372036854775807, 3)", "SELECT * FROM range(9223372036854775807, 9223372036854775800, -3)",
    "SELECT * FROM generate_series(-9223372036854775800, -9223372036854775807, -5)",
    "SELECT count(*) AS c, min(n) AS a, max(n) AS b FROM generate_series(9223372036854475807, 9223372036854775807) n",
    # Names: an alias names the column too, and the name of the function still finds it.
    "SELECT * FROM range(2) r", "SELECT r AS a, range AS b, r.r AS c, r.range AS d FROM range(2) r", "SELECT range.range FROM range(2)",
    "SELECT r.* FROM range(2) r", "SELECT r.* FROM range(2) r WHERE r >= 0", "SELECT r.*, q.* FROM range(3) r JOIN range(2) q ON r.range = q.q",
    "SELECT * FROM (SELECT r.* FROM range(2) r) t",
    "SELECT * FROM range(2) r JOIN range(3) q USING (range) ORDER BY 1", "SELECT * FROM range(2) JOIN range(3) q USING (range) ORDER BY 1",
    "SELECT range, r, r.range AS x, q.* FROM range(2) r JOIN range(3) q USING (range) ORDER BY 1",
    "SELECT count(*) AS n FROM range(2) r JOIN range(3) q USING (range) JOIN range(1) p USING (range)",
    "SELECT * FROM range(3) t(x) WHERE t.x > 0", "SELECT generate_series FROM generate_series(1, 2) AS g",
    # With the rest of a query.
    "SELECT * FROM range(5) ORDER BY range DESC LIMIT 2", "SELECT * FROM range(1000000000000) LIMIT 3",
    "SELECT * FROM range(300000) LIMIT 2 OFFSET 262143", "SELECT * FROM range(3) a, range(2) b ORDER BY a, b",
    "SELECT k, r.range FROM t LEFT JOIN range(3) r ON t.k = r.range ORDER BY k",
    "SELECT * FROM range(3) r JOIN range(1, 5) q ON r.r = q.q ORDER BY r",
    "SELECT k FROM t WHERE k IN (SELECT range FROM range(3)) ORDER BY k",
    "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM range(3) r WHERE r = t.k) ORDER BY k",
    "SELECT r % 3 AS m, count(*) AS n FROM range(200000) r GROUP BY m ORDER BY m",
    "WITH a AS (SELECT * FROM range(4) i) SELECT x.i, y.i AS j FROM a x JOIN a y ON x.i = y.i + 1 ORDER BY 1",
    "SELECT count(*) AS n, sum(i) AS s, min(i) AS a, max(i) AS b FROM generate_series(1, 1000000) t(i) WHERE i % 7 = 3",
    "SELECT count(*) AS n FROM range(1000) a, range(1000) b", "SELECT 5 AS x FROM range(3)",
])
def test_same_rows_and_names_as_duckdb(engines, sql):
    session, db = engines
    cursor = db.execute(sql)
    assert rows(session, sql) == ([column[0] for column in cursor.description], cursor.fetchall())


def test_rows_keep_their_order(engines):
    assert rows(engines[0], "SELECT * FROM range(0, 1500000, 3)") == (["range"], [(i,) for i in range(0, 1500000, 3)])


def test_the_column_is_a_bigint_without_nulls(engines):
    schema = pa.table(engines[0].sql("SELECT * FROM range(3)").collect()).schema
    assert schema == pa.schema([pa.field("range", pa.int64(), nullable=False)])


@pytest.mark.parametrize("sql, error, message", [
    ("SELECT * FROM range(1, 5, 0)", ValueError, "a step other than zero"),
    ("SELECT * FROM range()", ValueError, "range requires a stop"),
    ("SELECT * FROM range(1, 2, 3, 4)", ValueError, "range requires a stop"),
    ("SELECT * FROM range(2.6)", TypeError, "requires integers"),
    ("SELECT * FROM range(TRUE)", TypeError, "requires integers"),
    ("SELECT * FROM range('a')", ValueError, "line 1, column 21: range: invalid cast"),
    ("SELECT * FROM t, range(t.k) r", NotImplementedError, "constant arguments"),
    ("SELECT * FROM range((SELECT 2))", NotImplementedError, "constant arguments"),
    ("SELECT * FROM generate_series(-9223372036854775807, 9223372036854775807)", ValueError, "too many rows"),
    ("SELECT range FROM range(3) t(x)", ValueError, "unknown column: range"),
    # As in DuckDB, the two names of a column are two names: another table can have one of them, and a
    # GROUP BY has to use the name that the query selects.
    ("SELECT * FROM range(3) r NATURAL JOIN range(3) q", ValueError, "no column name in common"),
    ("SELECT range FROM range(3) r, (SELECT 7 AS range) t", ValueError, "ambiguous column reference: range"),
    ("SELECT 1 FROM range(3) r JOIN (SELECT 7 AS range, 1 AS k) t ON range = k", ValueError, "ambiguous column reference: range"),
    ("SELECT r, count(*) FROM range(3) r GROUP BY range", ValueError, "'r' must appear in the GROUP BY clause"),
    ("SELECT range, count(*) FROM range(3) r GROUP BY r", ValueError, "'range' must appear in the GROUP BY clause"),
    ("SELECT * FROM ranges(3)", NotImplementedError, "unknown table function"),
])
def test_errors(engines, sql, error, message):
    with pytest.raises(error, match=message):
        engines[0].sql(sql).collect()


def test_a_table_may_have_the_name():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("range", T)
        assert rows(session, "SELECT max(k) AS m FROM range") == (["m"], [(9,)])


def test_parameters():
    dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT * FROM generate_series(?, ? + 1, ?)", (1, 6, 3))
        assert cursor.fetchall() == [(1,), (4,), (7,)]
        assert cursor.adbc_prepare("SELECT range + ? AS x FROM range(?)").types == [pa.int64(), pa.int64()]
        # The types are known before the values, so nothing can be wrong with the values yet.
        assert cursor.adbc_prepare("SELECT * FROM range(-9223372036854775808, ?)").types == [pa.int64()]
        assert cursor.adbc_prepare("SELECT * FROM range(1, ?, 0)").types == [pa.int64()]
        cursor.execute("SELECT * FROM range(-9223372036854775808, ?)", (-9223372036854775806,))
        assert cursor.fetchall() == [(-9223372036854775808,), (-9223372036854775807,)]
        with pytest.raises(dbapi.Error, match="too many rows"):
            cursor.execute("SELECT * FROM range(-9223372036854775808, ?)", (1,))
        cursor.execute("SELECT * FROM range(1, ?, 0)", (None,))
        assert cursor.fetchall() == []
        cursor.execute("SELECT * FROM range(?)", (None,))
        assert cursor.fetchall() == []
