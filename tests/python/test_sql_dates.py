"""Dates and times from Python: time zones with a name, dates in milliseconds, the clock, parameters, and the expression API. tests/sql_templates/dates.py has the rest."""
import datetime as dt

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

NEW_YORK = pa.timestamp("us", tz="America/New_York")


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session:
        yield session


def test_a_named_time_zone_stays_and_counts_in_utc(session):
    # The last one is a Monday in UTC and still a Sunday in New York, on the day when the clocks change there.
    times = pa.array([0, 1709296496789000, None, 1710124200000000], pa.timestamp("us")).cast(pa.int64()).cast(NEW_YORK)
    session.register("t", pa.table({"ts": times, "d": pa.array([dt.date(1970, 1, 1), dt.date(2024, 3, 1), None, dt.date(2024, 3, 11)])}))
    out = pa.table(session.sql("SELECT d = ts AS eq, coalesce(d, ts) AS both, CAST(ts AS DATE) AS d, CAST(ts AS VARCHAR) AS s, dayofweek(ts) AS dow, date_trunc('week', ts) AS week, ts + INTERVAL '1 day' AS later, "
                               "date_diff('hour', ts, '2024-03-10 08:30:00+02:00') AS hours FROM t").collect())
    assert out["eq"].to_pylist() == [True, False, None, False]
    assert out["d"].to_pylist() == [dt.date(1970, 1, 1), dt.date(2024, 3, 1), None, dt.date(2024, 3, 11)]
    assert out["s"].to_pylist() == ["1970-01-01 00:00:00+00", "2024-03-01 12:34:56.789+00", None, "2024-03-11 02:30:00+00"]
    assert out["dow"].to_pylist() == [4, 5, None, 1]
    assert out["hours"].to_pylist() == [475014, 210, None, -20]
    assert [out[name].type for name in ("both", "week", "later")] == [NEW_YORK] * 3
    day = 86_400 * 10**6
    assert out["week"].cast(pa.int64()).to_pylist() == [-3 * day, 19779 * day, None, 19793 * day]
    assert out["later"].cast(pa.int64()).to_pylist() == [day, 1709296496789000 + day, None, 1710124200000000 + day]


def test_dates_in_milliseconds_with_a_part_of_a_day(session):
    # Arrow only allows whole days there, but not all writers keep to that.
    session.register("t", pa.table({"d": pa.array([1500, -1, 19723 * 86400000 + 500, None], pa.date64()), "s": pa.array([1, 0, 0, None], pa.timestamp("s"))}))
    out = pa.table(session.sql("SELECT d > s AS gt, coalesce(d, s) AS both, epoch(d) AS e, date_trunc('week', d) AS week FROM t").collect())
    assert out["gt"].to_pylist() == [True, False, True, None]
    assert out["both"].to_pylist()[0] == dt.datetime(1970, 1, 1, 0, 0, 1, 500000)
    assert out["e"].to_pylist() == [1.5, -0.001, 19723 * 86400 + 0.5, None]
    assert out["week"].type == pa.date64() and out["week"].cast(pa.int64()).to_pylist() == [-3 * 86400000, -3 * 86400000, 19723 * 86400000, None]


def test_the_time_is_that_of_the_clock_and_of_the_statement(session):
    before = dt.datetime.now(dt.timezone.utc)
    query = session.sql("SELECT now() AS ts, current_date AS d")
    first, second = (pa.table(query.collect()).to_pylist()[0] for _ in range(2))
    assert first == second and first["d"] == first["ts"].date()
    # The clock of the engine can be a little coarser.
    assert before - dt.timedelta(seconds=1) <= first["ts"] <= dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=1)
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    # All rows of an executemany have one time.
    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE log (id INTEGER, ts TIMESTAMPTZ)")
        cursor.executemany("INSERT INTO log VALUES (?, now())", [(i,) for i in range(50)])
        cursor.execute("SELECT count(DISTINCT ts) AS n, count(*) AS c FROM log")
        assert cursor.fetchall() == [(1, 50)]


def test_a_parameter_beside_a_time_is_one():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.adbc_ingest("t", pa.table({"tm": pa.array([3600_000_000], pa.time64("us"))}), mode="create")
        for arguments in ("tm, ?", "?, tm"):
            assert cursor.adbc_prepare(f"SELECT date_diff('hour', {arguments}) FROM t").field(0).type == pa.time64("us")
        cursor.execute("SELECT date_diff('hour', tm, ?) AS d FROM t", parameters=(dt.time(4, 0, 0),))
        assert cursor.fetchall() == [(3,)]


def test_the_expression_api(session):
    table = pa.table({
        "d": pa.array([dt.date(2024, 1, 31), dt.date(1969, 12, 31), None]), "later": pa.array([dt.date(2024, 3, 1), dt.date(1970, 1, 1), None]),
        "ts": pa.array([dt.datetime(2024, 1, 31, 12, 30, 45, 500000), dt.datetime(1969, 12, 31, 23, 59, 59, 999999), None], pa.timestamp("us")), "tm": pa.array([0, 3661500000, None], pa.time64("us")),
        "text": ["2024-03-01", " 1970-01-01 ", None]})
    d, ts, kinds = qe.col("d"), qe.col("ts"), qe.Type
    columns = {
        "ts_to_d": (ts.cast(kinds.date32), pa.date32(), [dt.date(2024, 1, 31), dt.date(1969, 12, 31)]), "d_to_s": (d.cast(kinds.timestamp("s")), pa.timestamp("s"), [dt.datetime(2024, 1, 31), dt.datetime(1969, 12, 31)]),
        "d_to_tz": (d.cast(kinds.timestamp("us", tz="UTC")).cast(kinds.utf8), pa.string(), ["2024-01-31 00:00:00+00", "1969-12-31 00:00:00+00"]), "ts_to_tm": (ts.cast(kinds.time("s")), pa.time32("s"), [dt.time(12, 30, 45), dt.time(23, 59, 59)]),
        "d_to_text": (d.cast(kinds.large_utf8()), pa.large_string(), ["2024-01-31", "1969-12-31"]), "tm_to_text": (qe.col("tm").cast(kinds.utf8), pa.string(), ["00:00:00", "01:01:01.5"]),
        "text_to_d": (qe.col("text").cast(kinds.large_utf8()).cast(kinds.date32), pa.date32(), [dt.date(2024, 3, 1), dt.date(1970, 1, 1)]),
        "dow": (d.day_of_week(), pa.int64(), [3, 3]), "isodow": (d.iso_day_of_week(), pa.int64(), [3, 3]), "doy": (d.day_of_year(), pa.int64(), [31, 365]), "week": (d.week(), pa.int64(), [5, 1]),
        "quarter": (d.quarter(), pa.int64(), [1, 4]), "epoch": (ts.epoch(), pa.float64(), [1706704245.5, -0.000001]), "trunc": (d.date_trunc("week"), pa.date32(), [dt.date(2024, 1, 29), dt.date(1969, 12, 29)]),
        "month": (d.date_add_interval("month", 1), pa.date32(), [dt.date(2024, 2, 29), dt.date(1970, 1, 31)]), "minutes": (d.date_add_interval("minute", 90), pa.timestamp("us"), [dt.datetime(2024, 1, 31, 1, 30), dt.datetime(1969, 12, 31, 1, 30)]),
        "months": (qe.col("later").date_diff("month", d), pa.int64(), [2, 1])}
    out = pa.table(session.from_arrow(table).select(*(expression.alias(name) for name, (expression, _, _) in columns.items())).collect())
    for name, (_, kind, values) in columns.items():
        assert out[name].type == kind, name
        assert out[name].to_pylist() == [*values, None], name
