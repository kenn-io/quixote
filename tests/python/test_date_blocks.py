"""Functions of dates and timestamps over blocks of rows, checked against the calendar of Python."""
import calendar
import datetime
import os
import random

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

N = 1300  # Five blocks and a part of one.
RANDOM = random.Random(5)
DAY = {"d": 1, "e": 86400 * 10**3, "s": 86400, "ms": 86400 * 10**3, "us": 86400 * 10**6, "ns": 86400 * 10**9}
TYPES = {"d": pa.date32(), "e": pa.date64()} | {unit: pa.timestamp(unit) for unit in ("s", "ms", "us", "ns")}
MONTHS = {"year": 12, "quarter": 3, "month": 1}
SECONDS = {"week": 7 * 86400, "day": 86400, "hour": 3600, "minute": 60, "second": 1}
date = datetime.date
EPOCH = date(1970, 1, 1)
# Around the ends of a month, a year, a leap year, and of the two centuries with a shorter way.
EDGES = [date(1900, 1, 1), date(2099, 12, 31), date(1900, 2, 28), date(1900, 3, 1), date(2000, 2, 29), date(2000, 12, 31), date(2004, 12, 31), date(2021, 1, 3), date(2024, 1, 31), date(1970, 1, 1), date(1969, 12, 31), date(1999, 12, 31)]
OUTSIDE = [date(1899, 12, 31), date(2100, 1, 1), date(2100, 2, 28), date(2100, 12, 31), date(2101, 1, 1), date(1700, 3, 1), date(2250, 6, 30)]


def day(k):
    if k < len(EDGES):
        return EDGES[k]
    # The second half has blocks with other centuries.
    if k > N // 2 and k % 97 < len(OUTSIDE):
        return OUTSIDE[k % 97]
    return date(RANDOM.randrange(1900, 2100), RANDOM.randrange(1, 13), RANDOM.randrange(1, 29)) + datetime.timedelta(RANDOM.randrange(4))


def column(name, null=0):
    width = DAY[name]
    # Whole days, their last moments, and others.
    ticks = [(day(k) - EPOCH).days * width + (0 if name in "de" else [0, width - 1, RANDOM.randrange(width)][k % 3]) for k in range(N)]
    ticks = [min(tick, (date(2100, 1, 1) - EPOCH).days * width - 1) if k < N // 2 else tick for k, tick in enumerate(ticks)]
    return pa.array([None if null and k % null == 3 else tick for k, tick in enumerate(ticks)], pa.int32() if name == "d" else pa.int64()).cast(TYPES[name])


T = pa.table({"k": range(N)} | {name: column(name) for name in DAY} | {name + "n": column(name, 5) for name in DAY} | {"m": pa.array([RANDOM.randrange(-40, 41) if k % 11 else None for k in range(N)], pa.int32())})
STORED = ["k", "d", "dn", "us", "usn", "m"]  # Parquet files keep no other of these types.


@pytest.fixture(scope="module", params=["table"] + (["parquet"] if os.environ.get("QUIXOTE_TEST_PARQUET") else []))
def query(request, tmp_path_factory):
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        if request.param == "parquet":
            path = tmp_path_factory.mktemp("dates") / "t.parquet"
            pq.write_table(T.select(STORED), path, row_group_size=500)
            session.register("t", str(path))
        else:
            session.register("t", pa.Table.from_batches(T.to_batches(max_chunksize=301)))
        yield session.sql("SELECT * FROM t")


def ticks(array):
    array = array.combine_chunks()
    return array.to_pylist() if pa.types.is_integer(array.type) or pa.types.is_floating(array.type) else array.view(pa.int32() if array.type == pa.date32() else pa.int64()).to_pylist()


def check(query, expression, expected, *names):
    """Compares all rows, and those that a filter leaves, with a function of the ticks in the columns."""
    values = list(zip(*(ticks(T[name]) for name in names)))
    for divisor in (1, 3, 50):
        got = pa.table(query.filter(qe.col("k") % divisor == 0).select("k", expression.alias("x")).collect()).sort_by("k")["x"]
        want = [None if None in row else expected(*row) for row in values[::divisor]]
        assert ticks(got) == want, (names, divisor)


def columns(query):
    stored = query.schema.names
    return [name for name in T.column_names if name in stored and name.rstrip("n") in DAY]


def test_parts(query):
    fields = {"year": lambda d: d.year, "quarter": lambda d: (d.month + 2) // 3, "month": lambda d: d.month, "day": lambda d: d.day, "week": lambda d: d.isocalendar().week,
              "day_of_year": lambda d: d.timetuple().tm_yday, "day_of_week": lambda d: d.isoweekday() % 7, "iso_day_of_week": lambda d: d.isoweekday()}
    for name in columns(query):
        width = DAY[name.rstrip("n") or "ns"]
        for field, part in fields.items():
            check(query, getattr(qe.col(name), field)(), lambda x: part(EPOCH + datetime.timedelta(x // width)), name)
        if width % 86400 == 0 and name[0] != "e":
            for field, seconds, turn in (("hour", 3600, 24), ("minute", 60, 60), ("second", 1, 60)):
                check(query, getattr(qe.col(name), field)(), lambda x: x // (width // 86400 * seconds) % turn, name)
        check(query, qe.col(name).epoch(), lambda x: x * 86400.0 if width == 1 else float(x) / (width // 86400), name)


def first_of(months):
    return (date(months // 12, months % 12 + 1, 1) - EPOCH).days


def months_of(days):
    d = EPOCH + datetime.timedelta(days)
    return d.year * 12 + d.month - 1


def later(x, width, months):
    """A shorter month ends on its last day."""
    days, rest = divmod(x, width)
    total = months_of(days) + months
    length = calendar.monthrange(total // 12, total % 12 + 1)[1]
    return (first_of(total) + min((EPOCH + datetime.timedelta(days)).day, length) - 1) * width + rest


def test_starts_of_months_and_later_ones(query):
    for name in columns(query):
        width = DAY[name.rstrip("n") or "ns"]
        for unit, length in MONTHS.items():
            check(query, qe.col(name).date_trunc(unit), lambda x: first_of(months_of(x // width) // length * length) * width, name)
            # The year 2262 is the last one with nanoseconds, and 1677 the first.
            check(query, qe.col(name).date_add_interval(unit, 11 // length), lambda x: later(x, width, 11 // length * length), name)
            check(query, qe.col(name).date_add_interval(unit, qe.col("m") % 7), lambda x, m: later(x, width, (abs(m) % 7 * (1 if m > 0 else -1)) * length), name, "m")
        if width != 86400 * 10**9:
            check(query, qe.col(name).date_add_interval("month", 2399), lambda x: later(x, width, 2399), name)


def test_buckets_of_months():
    # Some begin before 1900, and one can be longer than the two centuries with a shorter way.
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(T.to_batches(max_chunksize=301)))
        for name in (name for name in T.column_names if name[0] not in "kme"):
            width = DAY[name.rstrip("n") or "ns"]
            for months in (2, 5, 6, 24) if width == DAY["ns"] else (2, 5, 6, 24, 1199, 2400, 2401):
                for divisor in (1, 50):
                    got = pa.table(session.sql(f"SELECT time_bucket(INTERVAL '{months} months', \"{name}\") AS x FROM t WHERE k % {divisor} = 0 ORDER BY k").collect())["x"]
                    start = lambda x: first_of((months_of(x // width) - 24000) // months * months + 24000) * width
                    assert ticks(got) == [None if x is None else start(x) for x in ticks(T[name])[::divisor]], (name, months)


def test_a_few_dates_far_away_between_recent_ones():
    """A date for "no end" and a number without meaning under a NULL, in blocks of recent dates."""
    days = [date(2020, 1, 31) + datetime.timedelta(k % 900) for k in range(600)]
    for k in (0, 31, 32, 255, 300, 301, 599):
        days[k] = date(9999, 12, 31) if k % 2 else date(1, 1, 1)
    numbers = pa.array([2**31 - 1 if k % 100 == 50 else (day - EPOCH).days for k, day in enumerate(days)], pa.int32())
    shown = pa.array([k % 100 != 50 for k in range(600)])
    table = pa.table({"k": range(600), "d": pa.Array.from_buffers(pa.date32(), 600, [shown.buffers()[1], numbers.buffers()[1]])})
    days = [None if k % 100 == 50 else day for k, day in enumerate(days)]
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        rows = pa.table(session.sql("""SELECT year(d) AS y, month(d) AS m, day(d) AS day, dayofyear(d) AS n, d::VARCHAR AS s, strftime(d, '%d.%m.%Y') AS f, strftime(d::TIMESTAMP, '%Y %H') AS h,
                                       d - INTERVAL 1 MONTH AS b, date_diff('month', DATE '2020-01-01', d) AS c, date_trunc('month', d) AS t FROM t WHERE d <> DATE '0001-01-01' OR d IS NULL ORDER BY k""").collect()).to_pylist()
    days = [day for day in days if day != date(1, 1, 1)]
    def before(day):
        year, month = (day.year, day.month - 1) if day.month > 1 else (day.year - 1, 12)
        return date(year, month, min(day.day, calendar.monthrange(year, month)[1]))
    for row, day in zip(rows, days, strict=True):
        assert [str(x)[:10] if isinstance(x, datetime.date) else x for x in row.values()] == ([None] * 10 if day is None else [
            day.year, day.month, day.day, day.timetuple().tm_yday, day.isoformat(), f"{day.day:02}.{day.month:02}.{day.year:04}", f"{day.year:04} 00",
            before(day).isoformat(), 12 * (day.year - 2020) + day.month - 1, day.replace(day=1).isoformat()])


def test_last_days_of_months():
    def last(x, width):
        months = months_of(x // width)
        return first_of(months) + calendar.monthrange(months // 12, months % 12 + 1)[1] - 1

    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(T.to_batches(max_chunksize=301)))
        for name in ("d", "dn", "e", "s", "usn"):
            for divisor in (1, 3, 50):
                got = pa.table(session.sql(f"SELECT k, last_day({name}) AS x FROM t WHERE k % {divisor} = 0").collect()).sort_by("k")["x"]
                assert got.type == pa.date32()
                assert ticks(got) == [None if x is None else last(x, DAY[name.rstrip("n")]) for x in ticks(T[name])[::divisor]], (name, divisor)


def test_intervals_of_a_fixed_length(query):
    for name in columns(query):
        width = DAY[name.rstrip("n") or "ns"]
        for unit, seconds in SECONDS.items():
            # The time of day makes a timestamp of a date.
            result = 86400 * 10**6 if name[0] in "de" and seconds < 86400 else width
            check(query, qe.col(name).date_add_interval(unit, qe.col("m")), lambda x, m: x * result // width + m * seconds * (result // 86400) if result > 1 else x + m * (seconds // 86400), name, "m")
        result = max(width, 86400 * 10**6) if name[0] in "de" or width < 86400 * 10**6 else width
        check(query, qe.col(name).date_add_interval("microsecond", 5), lambda x: x * (result // width) + 5 * (result // (86400 * 10**6)), name)


def test_differences(query):
    names = columns(query)
    for name in names:
        for other in names[::2]:
            a, b = (DAY[x.rstrip("n") or "ns"] for x in (name, other))
            for unit, length in MONTHS.items():
                check(query, qe.col(name).date_diff(unit, qe.col(other)), lambda x, y: months_of(x // a) // length - months_of(y // b) // length, name, other)
            check(query, qe.col(name).date_diff("day", qe.col(other)), lambda x, y: x // a - y // b, name, other)
            # Whole weeks between the days, not the starts of weeks.
            check(query, qe.col(name).date_diff("week", qe.col(other)), lambda x, y: int((x // a - y // b) / 7), name, other)
            for unit, units in (("hour", 24), ("second", 86400), ("microsecond", 86400 * 10**6)):
                check(query, qe.col(name).date_diff(unit, qe.col(other)), lambda x, y: x * units // a - y * units // b, name, other)


@pytest.mark.parametrize("typ,ticks_of", [(pa.date32(), 2**31 - 5), (pa.date64(), 106751991167 * 86400000), (pa.timestamp("us"), 2**63 - 5), (pa.timestamp("ns"), 2**63 - 5)])
def test_results_out_of_range(typ, ticks_of):
    """Only the rows that count can fail, with other rows of their block and with a value under a null."""
    storage = pa.int32() if typ == pa.date32() else pa.int64()
    x = pa.array([0, 1, ticks_of, 3] * 100, storage)
    masked = pa.Array.from_buffers(storage, 400, [pa.py_buffer(bytes([0b10111011] * 50)), x.buffers()[1]])
    table = pa.table({"k": pa.array([0, 1, 2, 3] * 100), "x": x.cast(typ) if typ != pa.date64() else x.view(typ), "n": masked.view(typ)})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        query = session.sql("SELECT * FROM t")
        for unit in ("year", "quarter", "month", "week", "day"):
            later = lambda name: qe.col(name).date_add_interval(unit, 20).alias("x")
            with pytest.raises(ValueError, match="overflow"):
                query.select(later("x")).collect()
            assert pa.table(query.filter(qe.col("k") != 2).select(later("x")).collect())["x"].null_count == 0
            assert pc.is_null(pa.table(query.select(later("n")).collect())["x"]).to_pylist() == [False, False, True, False] * 100
        with pytest.raises(ValueError, match="overflow"):
            query.select(qe.col("x").date_add_interval("month", 2**62)).collect()


def test_times_of_day():
    values = [0, 1, 3599, 3600, 45296, 86399, None]
    table = pa.table({"s": pa.array(values, pa.time32("s")), "ns": pa.array([None if v is None else v * 10**9 + 999999999 for v in reversed(values)], pa.time64("ns"))})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        got = pa.table(session.sql("SELECT * FROM t").select(*(qe.col("s").date_diff(unit, qe.col("ns")).alias(unit) for unit in ("hour", "minute", "second", "microsecond"))).collect())
    pairs = [(a, b) for a, b in zip(values, reversed(values))]
    for unit, seconds in (("hour", 3600), ("minute", 60), ("second", 1)):
        assert got[unit].to_pylist() == [None if None in pair else pair[0] // seconds - pair[1] // seconds for pair in pairs]
    assert got["microsecond"].to_pylist() == [None if None in pair else pair[0] * 10**6 - pair[1] * 10**6 - 999999 for pair in pairs]
