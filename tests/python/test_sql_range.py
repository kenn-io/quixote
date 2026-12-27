"""The table functions range and generate_series, checked against DuckDB."""
import datetime
import os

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
        db.execute("SET TimeZone = 'UTC'")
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


@pytest.mark.parametrize("arguments", [
    "DATE '2024-02-27', DATE '2024-03-02', INTERVAL 1 DAY", "DATE '2024-03-02', DATE '2024-02-27', INTERVAL '-2 days'",
    "TIMESTAMP '2024-01-01 10:00', TIMESTAMP '2024-01-01 12:15', INTERVAL 45 MINUTE", "DATE '2024-01-01', TIMESTAMP '2024-01-02 12:00', '6 hours'",
    "DATE '2024-01-01', DATE '2024-01-10', INTERVAL '1 day 12 hours'", "DATE '2024-01-01', DATE '2024-02-01', INTERVAL 1 WEEK",
    # A step of months starts from the value before it, so the 31st does not come back.
    "DATE '2024-01-31', DATE '2024-06-30', INTERVAL 1 MONTH", "DATE '2024-01-31', DATE '2024-05-31', INTERVAL '1 month'",
    "DATE '2024-05-31', DATE '2024-01-01', INTERVAL '-1 month'", "DATE '2024-05-31', DATE '2024-01-31', -INTERVAL 1 MONTH",
    "DATE '2024-02-29', DATE '2029-02-28', INTERVAL 1 YEAR", "DATE '2023-10-31', DATE '2025-01-01', INTERVAL 1 QUARTER",
    "DATE '2023-01-29', DATE '2024-04-01', INTERVAL '1 month 1 day'", "TIMESTAMP '2024-01-30 23:00', DATE '2024-04-30', INTERVAL '1 month 24 hours'",
    "TIMESTAMP '2024-03-31 05:00', DATE '2023-10-01', INTERVAL '-1 month -1 day -2 hours'",
    # No rows.
    "DATE '2024-01-03', DATE '2024-01-01', INTERVAL 1 DAY", "DATE '2024-01-03', DATE '2024-01-01', INTERVAL 1 MONTH",
    "DATE '2024-01-01', DATE '2024-02-01', INTERVAL '-1 month'", "DATE '2024-01-01', NULL, INTERVAL 1 DAY", "NULL, DATE '2024-01-01', INTERVAL 1 DAY",
    "NULL, DATE '2024-01-01', '1 day'", "DATE '2024-01-01', DATE '2024-01-01', NULL",
    "DATE '2024-01-01', DATE '2024-01-01', coalesce(NULL, NULL)", "DATE '2024-01-01', NULL, INTERVAL 0 DAY",
    # Years before 1 and the last day that a timestamp can hold.
    "DATE '0001-03-01', DATE '0002-01-01 (BC)', INTERVAL '-1 month'", "TIMESTAMP '294246-12-10', TIMESTAMP '294247-01-10 04:00:54.775806', INTERVAL 1 MONTH",
    "TIMESTAMP '294247-01-09', TIMESTAMP '294247-01-10 04:00:54.775806', INTERVAL 1 DAY",
    "TIMESTAMP '290308-03-01 (BC)', TIMESTAMP '290308-01-01 (BC)', INTERVAL '-1 month'",
    "TIMESTAMPTZ '2024-01-31 10:00+02', TIMESTAMPTZ '2024-04-30 10:00+00', INTERVAL 1 MONTH", "CAST('2024-01-01' AS TIMESTAMP(0)), CAST('2024-01-02' AS TIMESTAMP(0)), INTERVAL 7 HOUR",
])
@pytest.mark.parametrize("function", ["range", "generate_series"])
def test_series_of_dates(engines, function, arguments):
    session, db = engines
    ours = pa.table(session.sql(f"SELECT * FROM {function}({arguments})").collect())
    theirs = db.sql(f"SELECT * FROM {function}({arguments})").to_arrow_table()
    assert ours.column_names == [function]
    assert ours.column(0).cast(pa.int64()).to_pylist() == theirs.column(0).cast(pa.int64()).to_pylist()
    zone = "UTC" if "TIMESTAMPTZ" in arguments else None
    assert ours.schema.types == [pa.timestamp("us", zone)]


def test_a_long_series_of_months(engines):
    # 359,988 months, which threads compute in parts. The sum depends on every one of them.
    sql = ("SELECT count(*) AS n, min(d) AS a, max(d) AS b, sum(epoch_ms(d) // 1000) AS s, sum(day(d)) AS days "
           "FROM generate_series(TIMESTAMP '0001-01-31 01:00', DATE '29999-12-31', INTERVAL '1 month') t(d)")
    session, db = engines
    expected = db.execute(sql.replace("min(d)", "epoch_us(min(d))").replace("max(d)", "epoch_us(max(d))")).fetchone()
    table = pa.table(session.sql(sql).collect())
    assert tuple(int(column.cast(pa.int64())[0].as_py()) for column in table.columns) == tuple(map(int, expected))


def test_a_calendar_for_a_report(engines):
    session, db = engines
    sql = ("SELECT d.d, count(t.k) AS n FROM generate_series(DATE '2024-01-01', DATE '2024-01-10', INTERVAL 1 DAY) d "
           "LEFT JOIN t ON DATE '2024-01-01' + CAST(t.k AS INTEGER) = d.d GROUP BY d.d ORDER BY d.d")
    assert rows(session, sql)[1] == db.execute(sql).fetchall()


@pytest.mark.parametrize("sql", [
    "SELECT count(*) AS n, max(d) = CURRENT_DATE AS today FROM generate_series(CURRENT_DATE - 3, current_date, INTERVAL 1 DAY) t(d)",
    "SELECT count(*) AS n, max(d) = now() AS now FROM generate_series(CURRENT_TIMESTAMP - INTERVAL 3 HOURS, current_timestamp, INTERVAL 1 HOUR) t(d)",
    "SELECT count(*) AS n FROM range(year(CURRENT_DATE), year(CURRENT_DATE) + 5)",
    # A column of that name in another table does not count.
    "SELECT count(*) AS n, min(d) > DATE '2021-01-01' AS b FROM (SELECT DATE '2020-01-01' AS current_date) t, "
    "range(CURRENT_DATE - 2, CURRENT_DATE, INTERVAL 1 DAY) r(d)",
])
def test_a_series_up_to_now(engines, sql):
    session, db = engines  # which see different times, so no statement shows its own
    assert rows(session, sql)[1] == db.execute(sql).fetchall()


def test_rows_keep_their_order(engines):
    assert rows(engines[0], "SELECT * FROM range(0, 1500000, 3)") == (["range"], [(i,) for i in range(0, 1500000, 3)])


def test_the_column_is_a_bigint_without_nulls(engines):
    schema = pa.table(engines[0].sql("SELECT * FROM range(3)").collect()).schema
    assert schema == pa.schema([pa.field("range", pa.int64(), nullable=False)])


@pytest.mark.parametrize("sql, error, message", [
    ("SELECT * FROM range(1, 5, 0)", ValueError, "a step other than zero"),
    ("SELECT * FROM range()", ValueError, "range requires a stop"),
    ("SELECT * FROM range(1, 2, 3, 4)", ValueError, "range requires a stop"),
    # Read by position, the first one would count from 3 to 1.
    ("SELECT * FROM range(stop => 3, start => 1)", NotImplementedError, "takes its arguments by position only"),
    ("SELECT * FROM generate_series(1, stop := 3)", NotImplementedError, "takes its arguments by position only"),
    ("SELECT * FROM range(stop => 3, 4)", ValueError, "an argument without a name cannot follow one with a name"),
    ("SELECT abs(x => 3)", ValueError, "only a table function takes arguments by name"),
    ("SELECT * FROM range(2.6)", TypeError, "requires integers"),
    ("SELECT * FROM range(TRUE)", TypeError, "requires integers"),
    ("SELECT * FROM range('a')", ValueError, "line 1, column 21: 'a' cannot be converted to int64"),
    ("SELECT * FROM range(k)", ValueError, "unknown column: k"),
    ("SELECT * FROM range(\"current_date\", CURRENT_DATE, INTERVAL 1 DAY)", ValueError, "unknown column: current_date"),
    ("SELECT * FROM t, range(t.current_date, CURRENT_DATE, INTERVAL 1 DAY)", ValueError, "unknown column: t.current_date"),
    ("SELECT * FROM t, range(1, t.k, t.k - 2) r", ValueError, "range requires a step other than zero"),
    ("SELECT k, (SELECT count(*) FROM generate_series(1, t.k, t.k - 2)) AS c FROM t", ValueError, "generate_series requires a step other than zero"),
    ("SELECT k FROM t WHERE EXISTS (SELECT 1 FROM range(t.k, 5, 0))", ValueError, "range requires a step other than zero"),
    ("SELECT * FROM t, generate_series(CURRENT_DATE, CURRENT_DATE, INTERVAL 0 DAY) r, range(r, r, INTERVAL 0 DAY)", ValueError, "requires a step other than zero"),
    ("SELECT * FROM t, range(t.k) r(i, j)", ValueError, "column alias list has 2 names, expected 1"),
    ("SELECT * FROM t, range(-9223372036854775807 - t.k // t.k, 9223372036854775807 - t.k) r", ValueError, "range has too many rows"),
    ("SELECT * FROM generate_series(-9223372036854775807, 9223372036854775807)", ValueError, "too many rows"),
    ("SELECT range FROM range(3) t(x)", ValueError, "unknown column: range"),
    ("SELECT * FROM range(DATE '2024-01-01', DATE '2024-02-01')", ValueError, "of dates requires a start, a stop and a step"),
    ("SELECT * FROM range(DATE '2024-01-01', DATE '2024-02-01', 1)", NotImplementedError, "requires a constant INTERVAL"),
    ("SELECT * FROM range(1, 5, INTERVAL 1 DAY)", TypeError, "requires dates or timestamps"),
    ("SELECT * FROM range(DATE '2024-01-01', DATE '2024-02-01', INTERVAL 0 DAY)", ValueError, "a step other than zero"),
    ("SELECT * FROM range(DATE '2024-01-01', DATE '2024-02-01', INTERVAL '1 month -1 day')", NotImplementedError, "both forward and back"),
    ("SELECT * FROM range(DATE '2024-01-01', DATE '2024-02-01', INTERVAL '99999999999 months')", ValueError, "out of range"),
    ("SELECT * FROM range(DATE '5881580-07-08', DATE '2024-02-01', INTERVAL 1 DAY)", ValueError, "does not fit"),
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
        dates = "SELECT CAST(d AS DATE) FROM generate_series(?, ?, INTERVAL 1 DAY) t(d)"
        assert cursor.adbc_prepare(dates).types == [pa.timestamp("us")] * 2
        cursor.execute(dates, (datetime.datetime(2024, 2, 28), datetime.datetime(2024, 3, 1)))
        assert cursor.fetchall() == [(datetime.date(2024, 2, 28),), (datetime.date(2024, 2, 29),), (datetime.date(2024, 3, 1),)]
        by_text = "SELECT count(*) FROM generate_series(DATE '2024-01-31', DATE '2024-04-30', ?)"
        assert cursor.adbc_prepare(by_text).types == [pa.string()]
        for step, count in (("1 month", 4), ("30 days", 4), ("-1 day", 0), (None, 0)):
            cursor.execute(by_text, (step,))
            assert cursor.fetchall() == [(count,)], step
        with pytest.raises(dbapi.Error, match="requires a step other than zero"):
            cursor.execute(by_text, ("0 days",))
        # The types are known before the values, so nothing can be wrong with the values yet.
        assert cursor.adbc_prepare("SELECT * FROM range(-9223372036854775808, ?)").types == [pa.int64()]
        assert cursor.adbc_prepare("SELECT * FROM range(1, ?, 0)").types == [pa.int64()]
        # A parameter inside an argument is an integer as well.
        for args in ("-?", "abs(?)", "0, -?, -1", "coalesce(?, 3)"):
            assert cursor.adbc_prepare(f"SELECT * FROM range({args})").types == [pa.int64()], args
        cursor.execute("SELECT * FROM range(-?)", (-3,))
        assert cursor.fetchall() == [(0,), (1,), (2,)]
        cursor.execute("SELECT * FROM range(-9223372036854775808, ?)", (-9223372036854775806,))
        assert cursor.fetchall() == [(-9223372036854775808,), (-9223372036854775807,)]
        with pytest.raises(dbapi.Error, match="too many rows"):
            cursor.execute("SELECT * FROM range(-9223372036854775808, ?)", (1,))
        cursor.execute("SELECT * FROM range(1, ?, 0)", (None,))
        assert cursor.fetchall() == []
        cursor.execute("SELECT * FROM range(?)", (None,))
        assert cursor.fetchall() == []


def test_a_name_with_many_underscores(engines):
    # The planner gives range another name in FROM, with two of them in front.
    for count in (1, 3, 4, 400_000):
        with pytest.raises(NotImplementedError, match="unknown SQL function"):
            engines[0].sql(f"SELECT {'_' * count}range(3)").collect()


def test_parameters_of_lists():
    dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        assert cursor.adbc_prepare("SELECT len(range(?, ? + 1, ?)) AS x").types == [pa.int64()] * 3
        cursor.execute("SELECT len(generate_series(?, ? + 1, ?)) AS x", (1, 6, 3))
        assert cursor.fetchall() == [(3,)]
        dates = "SELECT len(range(?, ?, INTERVAL 1 DAY)) AS x"
        assert cursor.adbc_prepare(dates).types == [pa.timestamp("us")] * 2
        cursor.execute(dates, (datetime.datetime(2024, 2, 28), datetime.datetime(2024, 3, 1)))
        assert cursor.fetchall() == [(2,)]
        by_text = "SELECT len(generate_series(DATE '2024-01-31', DATE '2024-04-30', ?)) AS x"
        assert cursor.adbc_prepare(by_text).types == [pa.string()]
        for step, count in (("1 month", 4), ("-1 day", 0), ("0 days", 0), (None, None)):
            cursor.execute(by_text, (step,))
            assert cursor.fetchall() == [(count,)], step
        cursor.execute("SELECT len(range(?)) AS x", (None,))
        assert cursor.fetchall() == [(None,)]
        with pytest.raises(dbapi.Error, match="at most 2147483647"):
            cursor.execute("SELECT len(range(?)) AS x", (2**40,)).fetchall()


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("series, types", [
    ("generate_series(DATE '2024-01-31', DATE '2024-04-30', ?)", [pa.string()]),
    ("generate_series(?, ?, INTERVAL 1 DAY)", [pa.timestamp("us")] * 2), ("range(?, 9, ?)", [pa.int64()] * 2),
])
def test_parameters_beside_a_file_that_is_not_known(series, types):
    # The path of the file is a parameter too, so no plan exists, and each part gives its own types.
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        # Planning stops at the file, so it only reaches a series that comes before it.
        before = cursor.adbc_prepare(f"SELECT count(*) FROM {series} s JOIN read_parquet(?) p ON TRUE")
        assert before.types == [*types, pa.string()]
        after = cursor.adbc_prepare(f"SELECT count(*) FROM read_parquet(?) p JOIN {series} s ON TRUE")
        assert after.types == [pa.string(), *types]
