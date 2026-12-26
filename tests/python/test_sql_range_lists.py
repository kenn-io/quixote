# SPDX-License-Identifier: MIT
"""range and generate_series as functions that make a list, checked against DuckDB."""

import datetime as dt

import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

TOP = 2**63 - 1
DAY = dt.date(2024, 1, 31)
T = pa.table({
    "id": pa.array(range(12), pa.int64()),
    "a": pa.array([None if i == 5 else i - 4 for i in range(12)], pa.int64()),
    "b": pa.array([None if i == 7 else 9 - 2 * i for i in range(12)], pa.int32()),
    "c": pa.array([None if i == 2 else i % 5 - 2 for i in range(12)], pa.int8()),
    "low": pa.array([-TOP - 1 + i for i in range(12)], pa.int64()),
    "high": pa.array([TOP - i for i in range(12)], pa.int64()),
    "d": pa.array([None if i == 4 else DAY + dt.timedelta(days=9 * i) for i in range(12)], pa.date32()),
    "s": pa.array([dt.datetime(2024, 5, 31, i, 30) for i in range(12)], pa.timestamp("ms")),
})


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        # Batches that do not begin at a full byte of a bitmap.
        session.register("t", pa.concat_tables([T.slice(0, 3), T.slice(3)]))
        db.register("t", T)
        db.execute("SET TimeZone = 'UTC'")
        yield session, db


def rows(session, sql):
    table = pa.table(session.sql(sql).collect())
    table.validate(full=True)
    return [tuple(row.values()) for row in table.to_pylist()]


def same(engines, sql):
    ours = rows(engines[0], sql)
    assert ours == engines[1].sql(sql).fetchall()
    return ours


@pytest.mark.parametrize("function", ["range", "generate_series"])
@pytest.mark.parametrize("arguments", [
    "3", "0", "-3", "NULL", "'3'", "2, 5", "5, 2", "4, 4", "1, 10, 3", "10, 1, -4", "1, 4, 0", "4, 4, 0", "1, NULL", "NULL, 4, 0", "1, 4, NULL",
    "a", "b", "a, b", "a, b, c", "b, a, -2", "id, id + 2", "low, -9223372036854775800", "high, 9223372036854775807", "low, high, 4611686018427387904",
    "high, low, -9223372036854775807", "9223372036854775806, 9223372036854775807, 9223372036854775807", "9223372036854775807, 9223372036854775807",
])
def test_lists_of_integers(engines, function, arguments):
    result = same(engines, f"SELECT {function}({arguments}) AS x FROM t ORDER BY id")
    assert result[0][0] is None or all(isinstance(value, int) for value in result[0][0])
    same(engines, f"SELECT id, {function}({arguments}) AS x FROM t WHERE id % 3 = 1 ORDER BY id")
    same(engines, f"SELECT id, len({function}({arguments})) AS n FROM t ORDER BY id")


@pytest.mark.parametrize("function", ["range", "generate_series"])
@pytest.mark.parametrize("arguments", [
    "d, DATE '2024-05-31', INTERVAL 1 MONTH", "d, s, INTERVAL 10 DAY", "s, d, INTERVAL '-1 month'", "s, d, -INTERVAL 2 WEEKS", "d, d + 1, INTERVAL 5 HOURS",
    "d, d, INTERVAL 1 DAY", "d, s, INTERVAL 0 DAY", "d, NULL, INTERVAL 1 DAY", "d, s, NULL", "d, '2024-04-01', '1 month 2 days'",
    "TIMESTAMPTZ '2024-01-31 10:00+02', TIMESTAMPTZ '2024-04-30 10:00+00', INTERVAL 1 MONTH",
])
def test_lists_of_dates(engines, function, arguments):
    sql = f"SELECT {function}({arguments}) AS x FROM t ORDER BY id"
    zone = "UTC" if "TIMESTAMPTZ" in arguments else None
    ours = pa.table(engines[0].sql(sql).collect())
    if arguments != "d, s, NULL":  # This is a BIGINT[] in DuckDB, where nothing says that the step is an interval.
        assert ours.schema.types == [pa.list_(pa.timestamp("us", zone))]
    lists = [x and [int(value.timestamp()) for value in x] for x in ours.column(0).to_pylist()]
    theirs = [x and [int(value.timestamp()) for value in x] for (x,) in engines[1].sql(sql).fetchall()]
    assert lists == theirs


@pytest.mark.parametrize("sql", [
    "SELECT id, unnest(range(a, b)) AS x FROM t ORDER BY id, x",
    "SELECT t.id, u.x FROM t LEFT JOIN unnest(generate_series(1, t.a)) AS u(x) ON true ORDER BY t.id, u.x NULLS LAST",
    "SELECT sum(x) AS s FROM unnest(range(1000)) AS u(x)",
    "SELECT id FROM t WHERE id IN range(3, 6) ORDER BY id", "SELECT id FROM t WHERE list_contains(generate_series(0, 20, 5), id) ORDER BY id",
    "SELECT range(c) AS r, count(*) AS n FROM t GROUP BY range(c) ORDER BY n, r", "SELECT max(range(a)) AS m, min(range(1, a + 5)) AS n FROM t",
    "SELECT range(min(id), max(id), 4) AS r FROM t", "SELECT range(count(*)) AS r FROM t",
    "SELECT id, range(5)[id] AS e, range(5)[2:3] AS s, range(a) || range(b) AS j FROM t ORDER BY id",
    "SELECT id, CASE WHEN id > 5 THEN range(10 // (id - 5)) ELSE [7] END AS x FROM t ORDER BY id",
    "SELECT id, {'r': range(a), 'l': [range(b), [1]]} AS x FROM t ORDER BY id",
    "SELECT range(row_number() OVER (ORDER BY id DESC)) AS r FROM t ORDER BY id",
    "SELECT range(range) AS r FROM range(4) ORDER BY range",
])
def test_with_other_expressions(engines, sql):
    assert same(engines, sql)


@pytest.mark.parametrize(("arguments", "error", "message"), [
    ("", ValueError, "requires a stop, or a start"), ("1, 2, 3, 4", ValueError, "requires a stop, or a start"),
    ("2.6", TypeError, "requires integers, got decimal"), ("1::DOUBLE", TypeError, "requires integers, got float64"),
    ("true", TypeError, "requires integers"), ("[1]", TypeError, "requires integers"), ("s::VARCHAR", TypeError, "requires integers, got utf8"),
    ("'a'", ValueError, "'a' cannot be converted to int64"), ("d", ValueError, "of dates requires a start, a stop and a step"),
    ("d, s, 1", NotImplementedError, "requires a constant INTERVAL"), ("d, s, c", NotImplementedError, "requires a constant INTERVAL"),
    ("1, 5, INTERVAL 1 DAY", TypeError, "requires dates or timestamps with an INTERVAL, got int64"),
    ("d, s, INTERVAL '1 month -1 day'", NotImplementedError, "both forward and back"),
    ("d, s, INTERVAL '99999999999 months'", ValueError, "out of range"),
])
def test_errors(engines, arguments, error, message):
    with pytest.raises(error, match=message):
        engines[0].sql(f"SELECT range({arguments}) FROM t").collect()


def test_a_name_with_many_underscores(engines):
    # The planner gives range another name in FROM, with two of them in front.
    for count in (1, 3, 4, 400_000):
        with pytest.raises(NotImplementedError, match="unknown SQL function"):
            engines[0].sql(f"SELECT {'_' * count}range(3)").collect()


def test_a_value_that_fails(engines):
    assert rows(engines[0], "SELECT range(TRY_CAST('x' AS BIGINT)) AS r") == [(None,)]
    with pytest.raises(ValueError, match="a string cannot be converted to int64"):
        engines[0].sql("SELECT range(CAST(CASE WHEN id = 3 THEN 'x' ELSE '1' END AS BIGINT)) FROM t").collect()


def test_lists_that_are_too_long():
    limit = 64 << 20
    with make_runtime(cpu_threads=2, memory_limit=2 * limit) as runtime, qe.Session(runtime, query_memory_limit=limit) as session:
        session.register("t", T)
        # One row has more than the query may use, and so do many rows together.
        for expression in ("range(1000000000)", "len(range(1000000000))", "range(id, id + 1000000000)", "generate_series(1, 9000000 + id)",
                           "generate_series(DATE '0001-01-01' + id::INTEGER, DATE '290000-01-01', INTERVAL 1 MONTH)"):
            with pytest.raises(qe.ResourceLimitError, match="memory limit"):
                session.sql(f"SELECT {expression} FROM t").collect()
        # No memory would do for these, as a list counts its elements with 32 bits.
        for expression in ("range(2147483648)", "generate_series(-9223372036854775808, 9223372036854775807)", "range(low, high)"):
            with pytest.raises(qe.ResourceLimitError, match="a list can have at most 2147483647"):
                session.sql(f"SELECT {expression} FROM t").collect()
        # The rows of a constant share one list, and the session goes on.
        assert rows(session, "SELECT sum(len(range(1000000))) AS n FROM t") == [(12_000_000,)]


def test_a_condition_protects_rows_with_long_lists():
    # One row in a hundred would need more than there is, or more than a list can have.
    n = [2**40 if i % 100 == 7 else 10**9 if i % 100 == 8 else None if i % 100 == 9 else i % 5 for i in range(1000)]
    lists = [None if v is None or v > 100 else list(range(v)) for v in n]
    with make_runtime(cpu_threads=2, memory_limit=128 << 20) as runtime, qe.Session(runtime, query_memory_limit=64 << 20) as session:
        session.register("t", pa.table({"id": range(1000), "n": pa.array(n, pa.int64()), "l": pa.array([[1] if v is None or v > 100 else None for v in n], pa.list_(pa.int64()))}))

        def column(expression, where=""):
            return [x for (x,) in rows(session, f"SELECT {expression} FROM t {where} ORDER BY id")]

        assert column("CASE WHEN n < 100 THEN range(n) END") == lists
        assert column("CASE WHEN n > 100 OR n IS NULL THEN [7] ELSE range(n) END") == [[7] if x is None else x for x in lists]
        assert column("CASE WHEN n > 100 THEN NULL WHEN n = 3 THEN [3] WHEN n = 2 THEN range(n, 9) ELSE range(n) END") == [
            [3] if v == 3 else list(range(2, 9)) if v == 2 else x for v, x in zip(n, lists)]
        assert column("CASE n WHEN 3 THEN range(n) WHEN 2 THEN generate_series(1, n) END") == [{3: [0, 1, 2], 2: [1, 2]}.get(v) for v in n]
        assert column("coalesce(l, range(n))") == [[1] if x is None else x for x in lists]
        assert column("CASE WHEN n < 100 THEN {'r': [range(n)]} END") == [None if x is None else {"r": [x]} for x in lists]
        assert column("[CASE WHEN n < 100 THEN range(n) END, [0]]") == [[x, [0]] for x in lists]
        # The same list twice, below functions that give no list.
        sizes = [None if x is None else len(x) for x in lists]
        assert column("CASE WHEN n < 100 THEN len(range(n)) END") == sizes
        assert column("[CASE WHEN n < 100 THEN len(range(n)) END, CASE WHEN n < 100 THEN len(range(n)) + 1 END]") == [[s, None if s is None else s + 1] for s in sizes]
        assert column("CASE n WHEN 3 THEN len(range(n)) WHEN 2 THEN 7 ELSE 0 END") == [{3: 3, 2: 7}.get(v, 0) for v in n]
        assert column("range(n)", "WHERE n < 100") == [x for x in lists if x is not None]
        assert column("n", "WHERE n < 100 AND len(range(n)) > 2") == [v for v in n if v is not None and 2 < v < 100]
        assert column("n < 100 AND len(range(n)) > 2") == [None if v is None else 2 < v < 100 for v in n]
        assert column("n > 100 OR len(range(n)) > 2") == [None if v is None else v > 2 for v in n]
        for expression in ("range(n)", "CASE WHEN n > 1 THEN range(n) END", "coalesce(l, range(n), range(5))[1] + len(range(n))"):
            with pytest.raises(qe.ResourceLimitError):
                column(expression)


def test_parameters():
    dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        assert cursor.adbc_prepare("SELECT len(range(?, ? + 1, ?)) AS x").types == [pa.int64()] * 3
        cursor.execute("SELECT len(generate_series(?, ? + 1, ?)) AS x", (1, 6, 3))
        assert cursor.fetchall() == [(3,)]
        dates = "SELECT len(range(?, ?, INTERVAL 1 DAY)) AS x"
        assert cursor.adbc_prepare(dates).types == [pa.timestamp("us")] * 2
        cursor.execute(dates, (dt.datetime(2024, 2, 28), dt.datetime(2024, 3, 1)))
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
