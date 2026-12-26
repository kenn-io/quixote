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


def same(session, duck, expression, source="t"):
    """The expression has DuckDB's values, over a column's rows and in the same order."""
    sql = f"SELECT {expression} AS x FROM {source}"
    want = [tuple(row.values()) for row in duck.sql(sql).to_arrow_table().to_pylist()]
    got = rows(session, sql)

    def plain(value):  # DuckDB returns DATE plus an interval as a TIMESTAMP; Quixote keeps the DATE.
        if isinstance(value, dt.date) and not isinstance(value, dt.datetime):
            return dt.datetime.combine(value, dt.time())
        return value.replace(tzinfo=None) if isinstance(value, dt.datetime) else value

    assert [tuple(map(plain, r)) for r in got] == [tuple(map(plain, r)) for r in want], expression
    return [r[0] for r in got]


@pytest.mark.parametrize("spec", [
    "%a", "%A", "%w", "%u", "%d", "%-d", "%b", "%h", "%B", "%m", "%-m", "%y", "%-y", "%Y", "%H", "%-H", "%I", "%-I",
    "%p", "%M", "%-M", "%S", "%-S", "%f", "%n", "%g", "%j", "%-j", "%U", "%W", "%V", "%G", "%%", "%x", "%X", "%T",
    "%c", "%z", "%Z",
])
def test_sql_strftime_specifier(session, duck, spec):
    same(session, duck, f"strftime(ts, '{spec}')")
    same(session, duck, f"strftime(d, '[{spec}] é')")


def test_sql_strftime_forms(session, duck):
    assert same(session, duck, "strftime(ts, '%Y-%m-%d %H:%M:%S.%f')")[0] == "2024-01-31 01:02:03.456789"
    assert same(session, duck, "strftime('%Y/%m', d)") == ["2024/01", "2024/02", "1969/12", None]
    assert same(session, duck, "strftime(d, '%Y' || '-%m')")[0] == "2024-01"
    assert same(session, duck, "strftime(d, NULL)") == [None] * 4
    # Week numbers around New Year, years outside four digits, and every hour's AM or PM.
    same(session, duck, "strftime(DATE '2018-12-25' + CAST(i AS INTEGER) * 1, '%Y %G %V %U %W %j %u %w')",
         "(VALUES (0),(6),(7),(12),(13),(371),(372),(378),(737),(738),(739),(1102),(1103),(1833),(1834)) v(i)")
    same(session, duck, "strftime(make_timestamp(2024, 1, 1, i, 30, 0), '%I %-I %p')",
         "(VALUES " + ", ".join(f"({hour})" for hour in range(24)) + ") v(i)")
    for day in ("0044-03-15", "0044-03-15 (BC)", "12024-03-15"):
        same(session, duck, f"strftime(DATE '{day}', '%Y|%y|%G|%j')", "(VALUES (1)) v(i)")
    assert same(session, duck, "strftime(ns, '%S %f %n %g')")[0] == "09 123456 123456789 123"
    same(session, duck, "strftime(TIMESTAMPTZ '2024-01-01 01:02:03+02', '%c %z %Z')", "(VALUES (1)) v(i)")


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


def test_sql_strftime_without_a_percent_sign_or_without_a_date(session, duck):
    for call in ("strftime('%Y' || '-%m', d)", "strftime(d, '%Y' || '-%m')", "strftime(lower('X'), d)", "strftime(d, lower('X'))",
                 "strftime('Year', d)", "strftime(d, 'Year')"):
        same(session, duck, call)
    for call in ("strftime('%d', '%Y')", "strftime(upper('%d'), '%Y')", "strftime(s, '%Y')", "strftime('%Y', s)",
                 "strftime('no date', '%Y')", "strftime('%Y', 5)"):
        with pytest.raises((ValueError, TypeError)):
            rows(session, f"SELECT {call} FROM t")
    with pytest.raises(ValueError, match="division by zero"):
        rows(session, "SELECT strftime(DATE '2024-01-31', CASE WHEN 1 % 0 = 1 THEN NULL END)")


@pytest.mark.parametrize("text, spec", [
    ("2024-01-01", "%Y-%m-%d"), ("2024-1-5", "%Y-%m-%d"), ("20240105", "%Y%m%d"), ("240105", "%y%m%d"),
    ("12:30", "%H:%M"), ("5", "%d"), ("2024", "%Y"), ("123", "%Y"), ("2024 60", "%Y %j"), ("2024 60 5", "%Y %j %m"),
    ("12 AM", "%I %p"), ("12 pm", "%I %p"), ("01:00 PM", "%H:%M %p"), ("5 PM 3", "%I %p %H"), ("12", "%I"),
    ("1.5", "%S.%f"), ("1.12", "%S.%g"), ("68", "%y"), ("69", "%y"), ("JAN 5 2024", "%b %d %Y"),
    ("march 5 2024", "%B %d %Y"), ("Mon 2024-03-05", "%a %Y-%m-%d"), ("Tuesday", "%A"), ("2024%", "%Y%%"),
    ("2024-01-01T05:06:07", "%Y-%m-%dT%H:%M:%S"), ("é2024", "é%Y"), ("2024-1-1 1:2:3", "%c"), ("07:08:09", "%X"),
    ("  2024-01-01  ", "%Y-%m-%d"), ("2024  01", "%Y %m"), ("2024 01", "%Y  %m"), ("2024 1", "%Y %-m"),
    ("PM", "%p"), ("AM", "%p"), ("00:30 AM", "%H:%M %p"), ("00:30 PM", "%H:%M %p"), ("13:30 PM", "%H:%M %p"), ("00 PM", "%I %p"),
    ("2024-01-01 00:00 +0530", "%Y-%m-%d %H:%M %z"), ("2024-01-01 00:00 -05:30", "%Y-%m-%d %H:%M %z"),
    ("2024-01-01 00:00 +05", "%Y-%m-%d %H:%M %z"),
    # Not a match.
    ("2024-13-01", "%Y-%m-%d"), ("2024-02-30", "%Y-%m-%d"), ("2023 366", "%Y %j"), ("2024 0", "%Y %j"),
    ("24:00", "%H:%M"), ("60", "%S"), ("13 PM", "%I %p"), ("0 PM", "%I %p"), ("13:00 PM", "%H:%M %p"),
    ("12345", "%Y"), ("-2024", "%Y"), ("", "%Y"), ("2024-01-01x", "%Y-%m-%d"), ("202401", "%Y %m"),
    ("2024 01", "%Y%m"), ("2024", "%Y "), ("2024X", "%Yx"), ("Janu 5", "%b %d"), ("99", "%m"), ("0", "%d"),
    ("1.1234567", "%S.%f"), ("1.", "%S.%f"), ("2024-01-01 +5", "%Y-%m-%d %z"), ("2024-01-01 05", "%Y-%m-%d %z"),
    ("2024-01-01Z", "%Y-%m-%d%z"),
])
def test_sql_strptime(session, duck, text, spec):
    import duckdb

    source = f"(VALUES ('{text}'), (NULL)) v(s)"
    try:
        want = duck.execute(f"SELECT strptime(s, '{spec}') FROM {source}").fetchall()
    except duckdb.Error:
        with pytest.raises(ValueError, match="strptime"):
            session.sql(f"SELECT strptime(s, '{spec}') FROM {source}").collect()
        assert rows(session, f"SELECT try_strptime(s, '{spec}') FROM {source}") == [(None,), (None,)]
        return
    assert want[0] != (None,)
    for function in ("strptime", "try_strptime"):
        same(session, duck, f"{function}(s, '{spec}')", source)


def test_sql_strptime_types_and_formats(session, duck):
    got = pa.table(session.sql(
        "SELECT strptime(s, '%Y-%m-%d %H:%M') AS a, strptime('1 +00', '%d %z') AS b, strptime('1.5', '%S.%n') AS c FROM t"
    ).collect())
    assert got.schema.types == [pa.timestamp("us"), pa.timestamp("us", tz="UTC"), pa.timestamp("ns")]
    same(session, duck, "strptime(s, '%Y-%m-%d %H:%M')")
    assert rows(session, "SELECT strftime(strptime('1.123456789', '%S.%n'), '%n')") == [("123456789",)]
    for bad in ("%Q", "%", "", "%-f"):
        with pytest.raises(ValueError, match="format"):
            session.sql(f"SELECT strptime(s, '{bad}') FROM t")
        with pytest.raises(ValueError, match="format"):
            session.sql(f"SELECT strftime(d, '{bad}') FROM t")
    # A week number does not say which day, and a zone name needs a time zone database.
    for unsupported in ("%Y %U", "%Y %W", "%G %V", "%H %Z"):
        with pytest.raises(NotImplementedError, match="strptime"):
            session.sql(f"SELECT strptime(s, '{unsupported}') FROM t")
    with pytest.raises(NotImplementedError, match="constant"):
        session.sql("SELECT strftime(d, s) FROM t")


@pytest.mark.parametrize("expression", [
    "dayname(d)", "monthname(d)", "dayname(ts)", "monthname(ts)", "last_day(d)", "last_day(ts)",
    "dayname(NULL)", "last_day(NULL)", "last_day(DATE '2023-02-01')", "last_day(DATE '1900-02-01')",
    "make_date(2020 + n, 2, 27 + n)", "make_date(NULL, 1, n)", "make_date(2000, 2, 29)", "CAST(make_date(0, 1, 1) AS VARCHAR) IS NOT NULL", "make_date(0, 1, 1) - make_date(2000, 1, 1)",
    "make_time(n + 1, 2, 3.5)", "make_time(1, 2, 3.1234567)", "make_time(0, 0, 0.0000005)", "make_time(0, 0, 0.0000025)", "make_time(1, 2, 60.5)",
    "make_timestamp(2024, 1, 2, 3, 4, 5.678901)", "make_timestamp(2024, 12, 31, 23, 59, 60.0)",
    "make_timestamp(2024, 1, 1, 24, 0, 0)", "make_timestamp(2024, 1, 1, 0, 0, 59.9999999)",
    "make_timestamp(2024, 1, n + 2, 3, 4, n + 1.25)",
    "date_add(d, INTERVAL 1 DAY)", "date_add(ts, INTERVAL '1 month')", "date_add(d, 5)",
    "epoch_ms(d)", "epoch_ms(n)", "epoch_ms(1700000000123)", "epoch_ms(NULL)",
    "to_timestamp(n)", "to_timestamp(1.5)", "to_timestamp(-1.5)", "to_timestamp(0.0000005)", "to_timestamp(0.0000015)",
    "to_timestamp(n + 0.25)", "to_timestamp(NULL)", "datepart('year', d)", "datepart('dow', ts)",
])
def test_sql_date_function(session, duck, expression):
    same(session, duck, expression)


def test_sql_date_function_types(session):
    got = pa.table(session.sql(
        "SELECT make_date(2024, 1, 2) a, make_time(1, 2, 3) b, make_timestamp(2024, 1, 2, 3, 4, 5) c, last_day(ts) d, "
        "epoch_ms(ts) e, epoch_ms(n) f, to_timestamp(n) g, dayname(d) h FROM t").collect())
    assert got.schema.types == [pa.date32(), pa.time64("us"), pa.timestamp("us"), pa.date32(), pa.int64(),
                                pa.timestamp("us"), pa.timestamp("us", tz="UTC"), pa.string()]


def test_sql_epoch_ms_floors_as_other_conversions_do(session, duck):
    # DuckDB rounds a timestamp to the nearest millisecond, which can be the next one.
    for stamp, floor, nearest in (("1969-12-31 23:59:59.999999", -1, 0), ("1970-01-01 00:00:00.0015", 1, 2),
                                  ("1970-01-01 00:00:00.001499", 1, 1)):
        sql = f"SELECT epoch_ms(TIMESTAMP '{stamp}')"
        assert duck.execute(sql).fetchall() == [(nearest,)]
        assert rows(session, sql) == [(floor,)]


@pytest.mark.parametrize("expression", [
    "make_date(2024, 2, 30)", "make_date(2024, 13, 1)", "make_date(2024, 1, 0)", "make_date(2023, 2, 29)",
    "make_date(5881580, 7, 12)", "make_date(9999999999, 1, 1)", "make_time(24, 0, 1)", "make_time(1, 60, 0)",
    "make_time(1, 2, 61)", "make_time(1, 2, -1)", "make_time(1, 2, CAST('nan' AS DOUBLE))",
    "make_timestamp(2024, 1, 1, 25, 0, 0)", "make_timestamp(2024, 2, 30, 0, 0, 0)", "make_timestamp(2024, 1, 1, 24, 0, 1)",
    "to_timestamp(CAST('inf' AS DOUBLE))", "to_timestamp(1e20)",
])
def test_sql_date_function_out_of_range(session, duck, expression):
    import duckdb

    with pytest.raises(duckdb.Error):
        duck.execute(f"SELECT {expression}").fetchall()
    with pytest.raises(ValueError):
        session.sql(f"SELECT {expression}").collect()
    # Only a row that is read can fail.
    assert rows(session, f"SELECT {expression} FROM t WHERE n > 5") == []


@pytest.mark.parametrize("sql", [
    "SELECT make_date(2024.6, 1, 1)", "SELECT make_date(2024, 1)", "SELECT dayname(5)", "SELECT strftime(TIME '01:02:03', '%H')",
    "SELECT last_day('x')", "SELECT time_bucket(INTERVAL '1 day', 5)", "SELECT to_timestamp(DATE '2024-01-01')",
    "SELECT strftime(d, CAST(NULL AS INTEGER)) FROM t",
])
def test_sql_date_function_rejects_other_types(session, sql):
    with pytest.raises((ValueError, TypeError)):
        session.sql(sql)  # when it is planned, not on the first row


@pytest.mark.parametrize("expression", [
    "ts + INTERVAL '1h30m' IS NOT NULL", "ts + INTERVAL '2' IS NOT NULL", "ts + INTERVAL '02:03:04' IN (ts)",
    "ts + INTERVAL '1d' BETWEEN TIMESTAMP '2024-01-01' AND TIMESTAMP '2024-12-31'", "ts + INTERVAL '1h30m' NOT IN (ts)",
    "ts + INTERVAL '1' DECADE", "ts - INTERVAL 2 CENTURY",
    "ts + INTERVAL '1 day ago \n'", "date_add(INTERVAL '1 month 1 day', ts)", "INTERVAL '1 month 1 day' + ts",
])
def test_sql_interval_in_its_place(session, duck, expression):
    same(session, duck, expression)


def test_sql_alias_after_an_interval(session, duck):
    for interval in ("1h30m", "1\nday", "1 day"):
        sql = f"SELECT ts + INTERVAL '{interval}' later FROM t"
        assert rows(session, sql) == duck.execute(sql).fetchall()
        assert pa.table(session.sql(sql).collect()).column_names == ["later"]


def test_sql_two_intervals_are_not_added(session):
    with pytest.raises(NotImplementedError, match="write them as one"):
        session.sql("SELECT INTERVAL '1 day' + INTERVAL '1 month' + ts FROM t")


@pytest.mark.parametrize("width", [
    "1 day", "1 week", "1 month", "1 quarter", "1 year", "1 hour", "1 minute", "1 second", "1 millisecond",
    "15 minutes", "6 hours", "36 hours", "5 days", "2 weeks", "3 months", "5 months", "5 years", "1 day 12 hours",
    "1 year 6 months", "250 milliseconds",
])
def test_sql_time_bucket(session, duck, width):
    same(session, duck, f"time_bucket(INTERVAL '{width}', ts)")
    same(session, duck, f"time_bucket(INTERVAL '{width}', d)")
    same(session, duck, f"time_bucket(INTERVAL '{width}', TIMESTAMP '1999-12-30 05:00:00.123456')")
    got = pa.table(session.sql(f"SELECT time_bucket(INTERVAL '{width}', d) a, time_bucket('{width}', ts) b FROM t").collect())
    assert got.schema.types == [pa.date32(), pa.timestamp("us")]


def test_sql_arguments_are_planned_once(session):
    # This would not end if one of them doubled the work with every level.
    sql = f"SELECT {'epoch_ms(' * 40}TIMESTAMP '2024-01-02 03:04:05'{')' * 40} AS a, {'time_bucket(INTERVAL 6 MONTH, ' * 30}DATE '2024-08-09'{')' * 30} AS b, epoch({'to_timestamp(epoch(' * 20}to_timestamp(5){'))' * 20}) AS c"
    assert rows(session, sql) == [(dt.datetime(2024, 1, 2, 3, 4, 5), dt.date(2024, 7, 1), 5.0)]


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


@pytest.mark.parametrize("kind", [pa.date32(), *map(pa.timestamp, ("s", "ms", "us", "ns"))], ids=str)
def test_sql_time_bucket_of_every_type_and_unit(session, kind):
    """Against exact integers, from the first value of the type to the last. A bucket that does not fit is an error."""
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


@pytest.mark.parametrize("kind", [pa.date32(), *map(pa.timestamp, ("s", "ms", "us", "ns")), pa.timestamp("ns", "UTC")], ids=str)
def test_sql_buckets_of_a_column(session, kind):
    """Rows of a slice with nulls, all of them, some of them, and with a start that does not fit but is not needed."""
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


def test_sql_time_bucket_finer_than_the_timestamp(session, duck):
    # Buckets of 1.5 s cannot be told apart in whole seconds.
    seconds = [dt.datetime(1970, 1, 1, 0, 0, s) for s in range(4)] + [None]
    for unit in ("s", "ms"):
        table = pa.table({"u": pa.array(seconds, pa.timestamp(unit))})
        session.register("coarse", table)
        duck.register("coarse", table)
        for width in ("1500 milliseconds", "700 microseconds", "2 seconds"):
            sql = f"SELECT time_bucket(INTERVAL '{width}', u) FROM coarse"
            got = pa.table(session.sql(sql).collect())[0]
            assert got.to_pylist() == [row[0] for row in duck.execute(sql).fetchall()], (unit, width)
        assert got.type == pa.timestamp(unit)  # whole seconds stay as they are


@pytest.mark.parametrize("width", ["0 days", "-1 day", "1 month 1 day"])
def test_sql_time_bucket_rejects_a_width(session, width):
    with pytest.raises((ValueError, NotImplementedError), match="time_bucket"):
        session.sql(f"SELECT time_bucket(INTERVAL '{width}', ts) FROM t")


@pytest.mark.parametrize("interval", [
    "1 year 2 months", "1 month 1 day", "1 month -1 day", "1 month 1 day 2 hours", "1 year -2 months", "1 day 1 day",
    "1 month 40 days", "1 day 02:03:04", "1 day 02:03:04.5", "1 day -02:03:04", "1 day 02:03", "02:03:04", "-02:03:04",
    "1 DAY 2 Hours", "1h30m", "1d", "1 hr 5 mins 6 secs", "2 mons 3 w", "1 y 1 mon 1 d 1 h 1 m 1 s 1 ms 1 us",
    "1 decade", "2 centuries 1 decade", "1 millennium", "1.5 days", "1.3 weeks", "2.5 hours", "1.23456789 seconds",
    "1 year 2 months ago", "-1 day ago", "90 seconds 90 minutes", "2", "1.5", "  1   day  2   hours ",
])
def test_sql_compound_interval(session, duck, interval):
    for expression in (f"ts + INTERVAL '{interval}'", f"ts - INTERVAL '{interval}'", f"INTERVAL '{interval}' + ts",
                       f"d + INTERVAL '{interval}'", f"d - INTERVAL '{interval}'",
                       f"DATE '2024-01-31' + INTERVAL '{interval}'", f"date_add(ts, INTERVAL '{interval}')",
                       f"TIMESTAMP '2024-03-31 12:00:00' - INTERVAL '{interval}'"):
        same(session, duck, expression)


def test_sql_compound_interval_keeps_a_date_without_a_time_unit(session):
    got = pa.table(session.sql("SELECT d + INTERVAL '1 year 2 months' a, d + INTERVAL '1 day 0 hours' b FROM t").collect())
    assert got.schema.types == [pa.date32(), pa.timestamp("us")]
    # A comparison with a constant still reaches the scan as one.
    folded = session.sql("SELECT d FROM t WHERE d < DATE '2025-03-31' - INTERVAL '1 year 2 months'").explain()
    assert folded == session.sql("SELECT d FROM t WHERE d < DATE '2024-01-31'").explain()


@pytest.mark.parametrize("interval", [
    "", "day", "1 foo", "1 year, 2 months", "1 year 2", "1 day 1:2:3 4 hours", "1.5 months", "1e2 days", "- 1 day",
    "99999999999999999999 days 1 hour", "02:03.5", "9223372036854775807 years 1 day", "1 day ago 2 days",
])
def test_sql_invalid_interval(session, interval):
    with pytest.raises((ValueError, NotImplementedError), match="(?i)interval"):
        session.sql(f"SELECT ts + INTERVAL '{interval}' FROM t")


def test_sql_interval_with_an_unknown_unit(session):
    # Not two seconds in a column named fortnight.
    with pytest.raises(ValueError, match="unknown unit 'fortnight'"):
        session.sql("SELECT ts + INTERVAL '2' fortnight FROM t")


def test_sql_date_function_names_remain_column_names(session):
    names = ["strftime", "make_date", "last_day", "dayname", "date_add", "epoch_ms", "time_bucket", "datepart"]
    session.register("cols", pa.table({name: pa.array([i], pa.int64()) for i, name in enumerate(names)}))
    assert rows(session, f"SELECT {', '.join(names)} FROM cols") == [tuple(range(len(names)))]


def test_sql_date_functions_take_parameters():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", T, mode="create")
        cur.execute("SELECT strftime(d, ?), make_date(?, 1, 2) FROM t WHERE n = ?", ("%Y", 2020, 1))
        assert cur.fetchall() == [("2024", dt.date(2020, 1, 2))]
        cur.execute("SELECT strptime(?, '%Y-%m-%d'), to_timestamp(?)", ("2024-05-06", 1.5))
        assert cur.fetchall() == [(dt.datetime(2024, 5, 6), dt.datetime(1970, 1, 1, 0, 0, 1, 500000, tzinfo=dt.UTC))]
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
