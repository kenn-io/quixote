"""SQL date functions and compound intervals compared with DuckDB."""
import datetime as dt
import itertools

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({
    "d": pa.array([dt.date(2024, 1, 31), dt.date(2024, 2, 29), dt.date(1969, 12, 28), None], pa.date32()),
    "ts": pa.array([dt.datetime(2024, 1, 31, 1, 2, 3, 456789), dt.datetime(2024, 2, 29, 23, 59, 59),
                    dt.datetime(1969, 12, 28, 13, 0, 0, 5), None], pa.timestamp("us")),
    "s": pa.array(["2024-03-05 7:08", "1969-1-2 23:59", "2024-02-29 00:00", None]),
    "n": pa.array([1, 0, -1, None], pa.int64()),
    "ns": pa.array([1709622489123456789, 0, -1, None], pa.timestamp("ns")),
})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        yield opened


@pytest.fixture(scope="module")
def duck():
    import duckdb

    with duckdb.connect() as con:
        con.execute("SET TimeZone = 'UTC'")
        con.register("t", T)
        yield con


def rows(session, sql):
    table = pa.table(session.sql(sql).collect())
    return list(zip(*(column.to_pylist() for column in table.columns), strict=True))


DATES = {
    "column": "d", "date": "DATE '2024-01-31'", "timestamp": "TIMESTAMP '2024-01-31 05:00:00'", "quoted": "'2024-01-31'",
    "computed": "'2024' || '-01-31'", "NULL": "NULL", "typed NULL": "CAST(NULL AS DATE)",
    "NULL of a CASE": "CASE WHEN d IS NULL THEN NULL END",
}
FORMATS = {"literal": "'%Y'", "computed": "upper('%y')", "NULL": "NULL", "typed NULL": "CAST(NULL AS VARCHAR)"}
DATE_PARAMETERS = {"date": dt.date(2024, 1, 31), "timestamp": dt.datetime(2024, 1, 31, 5), "text": "2024-01-31", "NULL": None}
FORMAT_PARAMETERS = {"text": "%Y", "NULL": None}


def test_sql_strftime_takes_every_date_and_format_in_either_order(session, duck):
    """Literals, computed constants, typed values, NULLs and parameters. DuckDB refuses some for being ambiguous."""
    pytest.importorskip("adbc_driver_manager.dbapi")
    import duckdb
    import quixote.adbc

    dates = [(sql, "NULL" in name, ()) for name, sql in DATES.items()]
    dates += [("?", value is None, (value,)) for value in DATE_PARAMETERS.values()]
    formats = [(sql, "NULL" in name, ()) for name, sql in FORMATS.items()]
    formats += [("?", value is None, (value,)) for value in FORMAT_PARAMETERS.values()]
    accepted = 0
    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.adbc_ingest("one", pa.table({"d": pa.array([dt.date(2024, 1, 31)])}), mode="create")
        for (date, no_date, x), (spec, no_spec, y) in itertools.product(dates, formats):
            want = None if no_date or no_spec else "2024"
            for sql, values in ((f"strftime({date}, {spec})", x + y), (f"strftime({spec}, {date})", y + x)):
                cur.execute(f"SELECT {sql} FROM one", values)
                assert cur.fetchone() == (want,), (sql, values)
                try:
                    row = duck.execute(f"SELECT {sql} FROM (SELECT DATE '2024-01-31' AS d)", values).fetchone()
                except duckdb.Error:
                    continue
                accepted += 1
                assert row == (want,), (sql, values)
    assert accepted > 70


def test_sql_dates_at_the_ends_of_their_type(session):
    """A result that fits is given, also when a step on the way to it would not."""
    lowest, highest = -(2**31), 2**31 - 1  # 23 June 5877642 BC and 11 July 5881580
    days = [lowest, lowest + 7, highest - 11, highest - 41]
    session.register("ends", pa.table({"d": pa.array(days, pa.date32())}))
    got = pa.table(session.sql("SELECT last_day(d) AS last FROM ends").collect())["last"].cast(pa.int32()).to_pylist()
    assert got == [lowest + 7, lowest + 7, highest - 11, highest - 41]
    # Buckets of less than a day, for dates outside of what a TIMESTAMP can hold.
    session.register("ends", pa.table({"d": pa.array(days[1:], pa.date32())}))
    day, monday = 86_400_000, 10959  # in milliseconds; 3 January 2000
    for width, size in (("15 minutes", 900_000), ("1 hour 500 milliseconds", 3_600_500), ("36 hours", 129_600_000)):
        got = pa.table(session.sql(f"SELECT time_bucket(INTERVAL '{width}', d) AS b FROM ends").collect())["b"]
        assert got.type == pa.date32()
        assert got.cast(pa.int32()).to_pylist() == [(d * day - (d - monday) * day % size) // day for d in days[1:]], width
    session.register("ends", pa.table({"d": pa.array([lowest + 400, highest], pa.date32())}))
    got = pa.table(session.sql("SELECT time_bucket(INTERVAL 2 MONTH, d) AS b FROM ends").collect())["b"].cast(pa.int32()).to_pylist()
    assert [lowest <= start <= d for start, d in zip(got, (lowest + 400, highest))] == [True, True] and highest - got[1] < 62
    session.register("ends", pa.table({"d": pa.array([lowest], pa.date32())}))
    with pytest.raises(ValueError, match="overflow"):
        rows(session, "SELECT time_bucket(INTERVAL 2 YEAR, d) FROM ends")
    session.register("ends", pa.table({"d": pa.array([highest - 10], pa.date32())}))  # 1 July
    with pytest.raises(ValueError, match="overflow"):
        rows(session, "SELECT last_day(d) FROM ends")
    for text, micros in (("-290308, 12, 21, 20, 0, 0", -9223372036800000000), ("294247, 1, 10, 4, 0, 54.775807", 2**63 - 1)):
        got = pa.table(session.sql(f"SELECT make_timestamp({text}) AS t").collect())["t"]
        assert got.type == pa.timestamp("us") and got.cast(pa.int64()).to_pylist() == [micros]
    with pytest.raises(ValueError):
        rows(session, "SELECT make_timestamp(-290308, 12, 21, 19, 0, 0)")


def test_sql_time_bucket_at_the_ends_of_the_type(session, duck):
    """Every bucket whose start fits the type, and an error for the others."""
    def bucket(engine, width, micros):
        text = f"SELECT time_bucket(INTERVAL '{width}', TIMESTAMP '1970-01-01' + INTERVAL '{micros} microseconds') AS b"
        result = engine.sql(text)
        return pa.table(result.collect() if engine is session else result.to_arrow_table())["b"].cast(pa.int64()).to_pylist()

    for width, micros in (("2 seconds", -9223372036850000000), ("3 seconds", 2**63 - 2), ("7 days", 2**63 - 2),
                          ("11 hours", 2**63 - 2)):
        assert bucket(session, width, micros) == bucket(duck, width, micros), width
    # DuckDB fails here, although the bucket starts at the value itself.
    assert bucket(session, "5 days", -9223372022400000000) == [-9223372022400000000]
    with pytest.raises(ValueError, match="overflow"):
        bucket(session, "2 seconds", -(2**63) + 2)


WIDTHS = {  # in microseconds
    "7 microseconds": 7, "250 milliseconds": 250_000, "1 second": 10**6, "7 seconds": 7 * 10**6, "15 minutes": 900 * 10**6,
    "1 hour": 3600 * 10**6, "7 hours": 25_200 * 10**6, "36 hours": 129_600 * 10**6, "1 day": 86_400 * 10**6,
    "5 days": 432_000 * 10**6, "1 week": 604_800 * 10**6,
    "107000 days": 107_000 * 86_400 * 10**6, "200000 days": 200_000 * 86_400 * 10**6,  # more nanoseconds than 64 bits hold
}


def test_sql_time_bucket_of_every_type_and_unit(session, subtests):
    """Against exact integers, from the first value of the type to the last. A bucket that does not fit is an error."""
    for kind in (pa.date32(), *map(pa.timestamp, ("s", "ms", "us", "ns"))):
        with subtests.test(kind=str(kind)):
            day, bits = 86_400 * 10**6, 32 if kind == pa.date32() else 64
            scale, over = {"date32[day]": (day, 1), "timestamp[s]": (10**6, 1), "timestamp[ms]": (1000, 1),
                           "timestamp[us]": (1, 1), "timestamp[ns]": (1, 1000)}[str(kind)]
            lowest, highest = -(2 ** (bits - 1)), 2 ** (bits - 1) - 1
            values = [lowest, lowest + 1, lowest // 2, -1, 0, 10_959, 19_753, highest // 2, highest - 1, highest]
            for width, size in WIDTHS.items():
                for value in values:
                    micros = value * scale // over
                    start = micros - (micros - 10_959 * day) % size
                    session.register("one", pa.table({"v": pa.array([value], kind)}))
                    query = f"SELECT time_bucket(INTERVAL '{width}', v) AS b FROM one"
                    finer = size % scale and kind != pa.date32()  # comes back in microseconds
                    want = start if finer else start * over // scale
                    fits = -(2**63) <= want < 2**63 if finer else lowest <= want <= highest
                    if kind == pa.date32() and size % 1000:
                        fits = -(2**63) <= micros < 2**63  # counts in microseconds, which end in the year 294247
                    if not fits:
                        with pytest.raises(ValueError, match="overflow|not fit|out of"):
                            session.sql(query).collect()
                        continue
                    got = pa.table(session.sql(query).collect())["b"]
                    assert got.type == (pa.timestamp("us") if finer else kind), (width, value)
                    assert got.cast(pa.int32() if kind == pa.date32() else pa.int64()).to_pylist() == [want], (width, value)


def test_sql_time_bucket_counts_in_the_unit_of_the_timestamp(session):
    # Most of these lie far outside of what microseconds can hold.
    monday = 946_857_600  # 3 January 2000 in seconds
    for unit, size in (("s", 1), ("ms", 1000)):
        values = [10**13 * size, 10**13 * size + 1, -(10**13) * size - 1, monday * size, monday * size - 1, 0, None]
        session.register("coarse", pa.table({"u": pa.array(values, pa.timestamp(unit))}))
        for seconds in (2, 7, 86400 * 5):
            got = pa.table(session.sql(f"SELECT time_bucket(INTERVAL '{seconds} seconds', u) AS b FROM coarse").collect())["b"]
            assert got.type == pa.timestamp(unit)
            width, origin = seconds * size, monday * size
            assert got.cast(pa.int64()).to_pylist() == [
                None if v is None else v - (v - origin) % width for v in values], (unit, seconds)
    low = -(2**63) + 3000
    session.register("fine", pa.table({"u": pa.array([low], pa.timestamp("ns"))}))
    got = pa.table(session.sql("SELECT time_bucket(INTERVAL '2 microseconds', u) AS b FROM fine").collect())["b"].cast(pa.int64())
    assert got.to_pylist() == [low // 2000 * 2000]


def test_sql_buckets_of_a_column(session, subtests):
    """Rows of a slice with nulls, all of them, some of them, and with a start that does not fit but is not needed."""
    for kind in [pa.date32(), pa.timestamp("ns", "UTC")]:
        with subtests.test(kind=str(kind)):
            day = 1 if kind == pa.date32() else 86_400 * {"s": 1, "ms": 10**3, "us": 10**6, "ns": 10**9}[kind.unit]
            lowest = -(2**31) if kind == pa.date32() else -(2**63)
            # Below a null lies the first value of the type, whose bucket starts before it.
            known = [i % 7 != 0 for i in range(3000)]
            numbers = [(i * 7919 % 40_000 - 20_000) * day + i * 104_729 % day if ok else lowest for i, ok in enumerate(known)]
            data = pa.array(numbers, pa.int32() if kind == pa.date32() else pa.int64()).buffers()[1]
            column = pa.Array.from_buffers(kind, 2990, [pa.array(known).buffers()[1], data], offset=5)
            numbers, known = numbers[5:2995], known[5:2995]
            session.register("some", pa.table({"i": range(2990), "v": column}))
            widths = {"time_bucket(INTERVAL '5 days', v)": 5 * day, "time_bucket(INTERVAL '107000 days', v)": 107_000 * day, "time_bucket(INTERVAL '1 week', v)": 7 * day, "date_trunc('week', v)": 7 * day}
            if kind != pa.date32():
                widths |= {"time_bucket(INTERVAL '7 minutes', v)": day * 7 // 1440, "date_trunc('day', v)": day,
                           "date_trunc('hour', v)": day // 24, "date_trunc('minute', v)": day // 1440, "date_trunc('second', v)": day // 86_400}
            plain = pa.int32() if kind == pa.date32() else pa.int64()
            for call, width in widths.items():
                want = [v - (v - 10_959 * day) % width if ok else None for v, ok in zip(numbers, known)]
                got = pa.table(session.sql(f"SELECT {call} AS b FROM some ORDER BY i").collect())["b"]
                assert got.type == kind and got.cast(plain).to_pylist() == want, call
                got = pa.table(session.sql(f"SELECT {call} AS b FROM some WHERE i % 5 = 1 ORDER BY i").collect())["b"]
                assert got.cast(plain).to_pylist() == want[1::5], call
                # The first value of the type has no bucket in it, unless one starts right there. Computed values can be
                # wider in memory than a column, so there are both.
                if (lowest - 10_959 * day) % width:
                    session.register("full", pa.table({"i": range(2990), "v": pa.array(numbers, plain).cast(kind)}))
                    for source in ("full", "(SELECT i, CASE WHEN i >= 0 THEN v END AS v FROM full) q"):
                        got = pa.table(session.sql(f"SELECT CASE WHEN i % 7 <> 2 THEN {call} END AS b FROM {source} ORDER BY i").collect())["b"]
                        assert got.cast(plain).to_pylist() == want, (call, source)
                        with pytest.raises(ValueError):
                            session.sql(f"SELECT {call} AS b FROM {source}").collect()


def test_sql_compound_interval_keeps_a_date_without_a_time_unit(session):
    got = pa.table(session.sql("SELECT d + INTERVAL '1 year 2 months' a, d + INTERVAL '1 day 0 hours' b FROM t").collect())
    assert got.schema.types == [pa.date32(), pa.timestamp("us")]
    # A comparison with a constant still reaches the scan as one.
    folded = session.sql("SELECT d FROM t WHERE d < DATE '2025-03-31' - INTERVAL '1 year 2 months'").explain()
    assert folded == session.sql("SELECT d FROM t WHERE d < DATE '2024-01-31'").explain()


def test_time_buckets_keep_the_zone_of_their_column():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    instant = dt.datetime(2024, 7, 1, 2, tzinfo=dt.UTC)
    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn, conn.cursor() as cur:
        for kind in (pa.timestamp("us", "Asia/Tokyo"), pa.timestamp("ms", "America/New_York"), pa.timestamp("us", "UTC")):
            cur.adbc_ingest("zoned", pa.table({"ts": pa.array([instant], kind)}), mode="replace")
            for width, start in (("1 DAY", dt.datetime(2024, 6, 30, 4, tzinfo=dt.UTC)), ("1 MONTH", dt.datetime(2024, 6, 1, 4, tzinfo=dt.UTC)),
                                 ("45 MINUTE", dt.datetime(2024, 7, 1, 2, tzinfo=dt.UTC))):
                bucket = f"time_bucket(INTERVAL {width}, ts, 'America/New_York')"
                for sql in (f"SELECT {bucket} AS b FROM zoned", f"SELECT coalesce({bucket}, ts) AS b FROM zoned", f"SELECT CASE WHEN ts > now() THEN ts ELSE {bucket} END AS b FROM zoned",
                            f"SELECT {bucket} AS b FROM zoned UNION SELECT {bucket} FROM zoned"):
                    cur.execute(sql)
                    table = cur.fetch_arrow_table()
                    assert table.schema.field("b").type == kind, sql
                    assert table["b"].cast(pa.timestamp("us", "UTC")).to_pylist() == [start], sql


def test_sql_date_functions_take_parameters():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", T, mode="create")
        cur.execute("SELECT strftime(d, ?), make_date(?, 1, 2) FROM t WHERE n = ?", ("%Y", 2020, 1))
        assert cur.fetchall() == [("2024", dt.date(2020, 1, 2))]
        cur.execute("SELECT strptime(?, '%Y-%m-%d'), to_timestamp(?)", ("2024-05-06", 1.5))
        assert cur.fetchall() == [(dt.datetime(2024, 5, 6), dt.datetime(1970, 1, 1, 0, 0, 1, 500000, tzinfo=dt.UTC))]
        cur.execute("SELECT TIMESTAMP '2024-07-01 12:00' AT TIME ZONE ?", ("Asia/Tokyo",))
        assert cur.fetchall() == [(dt.datetime(2024, 7, 1, 3, tzinfo=dt.UTC),)]
        # An origin that is not known yet has the type of the value. Only a TIMESTAMPTZ can have the name of a zone there.
        for value, kind in (("DATE '2024-01-31'", pa.date32()), ("TIMESTAMP '2024-01-31'", pa.timestamp("us")), ("TIMESTAMPTZ '2024-01-31 00:00Z'", pa.string())):
            assert cur.adbc_prepare(f"SELECT time_bucket(INTERVAL 7 DAY, {value}, ?)").types == [kind], value
        # A Date64 can hold a time of day, which does not count.
        for time in (0, 21_600_000, 86_399_999):
            origin = pa.Array.from_buffers(pa.date64(), 1, pa.array([86_400_000 + time], pa.int64()).buffers())
            cur.execute("SELECT time_bucket(INTERVAL 7 DAY, TIMESTAMP '1970-01-20 05:00', ?)", pa.record_batch([origin], ["origin"]))
            assert cur.fetchall() == [(dt.datetime(1970, 1, 16),)], time
        # The format can come first, and either part can be the parameter.
        for sql, value in (("SELECT strftime(?, DATE '2024-01-31')", "%Y-%m"), ("SELECT strftime('2024-01-31', ?)", "%Y-%m"),
                           ("SELECT strftime('%Y-%m', ?)", dt.date(2024, 1, 31))):
            cur.execute(sql, (value,))
            assert cur.fetchall() == [("2024-01",)], sql
        assert cur.adbc_prepare("SELECT strftime(d, ? || '-%m') FROM t").types == [pa.string()]
        for call in ("strftime(upper('%y'), ?)", "strftime(?, upper('%y'))", "strftime('%Y', ?)", "strftime(?, '%Y')"):
            assert cur.adbc_prepare(f"SELECT {call}").types == [pa.date32()], call
            for value, want in ((dt.date(2024, 1, 31), "2024"), (dt.datetime(2023, 1, 31, 5), "2023"), (None, None)):
                cur.execute(f"SELECT {call}", (value,))
                assert cur.fetchall() == [(want,)], (call, value)
        assert cur.adbc_prepare("SELECT strftime(upper(?), ?)").types == [pa.string(), pa.date32()]


def test_a_date_at_a_time_of_the_day_takes_only_the_day():
    """A Date64 from outside can have a time of the day itself."""
    stored = pa.array([64_800_000, 86_400_000, -21_600_000, None], pa.int64())
    with qe.Session() as session:
        session.register("dates", pa.table({"d": pa.Array.from_buffers(pa.date64(), 4, stored.buffers())}))
        at = pa.table(session.sql("""SELECT d + TIME '12:00:00' AS a, TIME '12:00:00' + d AS b, d + '12:00:00.000000001'::TIME(9) AS c, d::TIMESTAMP AS whole
                                     FROM dates""").collect()).cast(pa.schema([(name, pa.int64()) for name in ("a", "b", "c", "whole")])).to_pydict()
    noon = [43_200_000_000, 129_600_000_000, -43_200_000_000, None]
    assert at["a"] == at["b"] == noon
    assert at["c"] == [None if n is None else n * 1000 + 1 for n in noon]
    assert at["whole"] == [64_800_000_000, 86_400_000_000, -21_600_000_000, None]  # As before.
