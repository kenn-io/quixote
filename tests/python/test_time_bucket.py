"""time_bucket in Python. tests/python/test_sql_date_functions.py compares the same steps in SQL with DuckDB."""
from datetime import date, datetime, timedelta

import pyarrow as pa
import pytest

import quixote as qe

MONDAY = 10_959  # 3 January 2000, in days since 1970
DAY = 86_400 * 10**6  # in microseconds


def buckets(column, width):
    return qe.Session().from_arrow(pa.table({"t": column})).select(qe.col("t").time_bucket(width).alias("b")).to_arrow()["b"].combine_chunks()


def test_bars_of_fifteen_minutes():
    nine = datetime(2026, 3, 2, 9)
    trades = pa.table({"ts": [nine + timedelta(minutes=m, seconds=s) for m, s in ((0, 0), (14, 59), (15, 0), (59, 1))], "size": [1, 2, 4, 8]})
    bars = qe.Session().from_arrow(trades).group_by([qe.col("ts").time_bucket(timedelta(minutes=15)).alias("bar")],
                                                    [qe.col("size").sum().alias("volume")]).sort("bar")
    assert bars.to_arrow().to_pylist() == [
        {"bar": nine, "volume": 3}, {"bar": nine + timedelta(minutes=15), "volume": 4}, {"bar": nine + timedelta(minutes=45), "volume": 8}]


def test_timestamps_of_every_unit(subtests):
    for zone in [None, "America/New_York"]:
        for unit in ["s", "ms", "us", "ns"]:
            for width, size in [
                (timedelta(minutes=7), 7 * 60 * 10**6), ((2, "week"), 14 * DAY), (timedelta(days=5), 5 * DAY), ((36, "hour"), DAY * 3 // 2),
                (timedelta(seconds=1.5), 1_500_000), ((250, "millisecond"), 250_000), ((3, "microsecond"), 3)]:
                with subtests.test(zone=str(zone), unit=str(unit), width=str(width), size=str(size)):
                    one, ticks = {"s": (10**6, 1), "ms": (1000, 1), "us": (1, 1), "ns": (1, 1000)}[unit]  # in microseconds, or in one
                    values = [-(10**12) - 1, -1, 0, 1, 10_959 * DAY * ticks // one, 1_772_442_000 * 10**6 * ticks // one + 12_345]
                    got = buckets(pa.array([*values, None], pa.timestamp(unit, zone)), width)
                    finer = size % one != 0  # The unit cannot hold the starts, so they come in microseconds.
                    assert got.type == pa.timestamp("us" if finer else unit, zone)
                    starts = []
                    for value in values:
                        micros = value * one // ticks
                        start = micros - (micros - MONDAY * DAY) % size
                        starts.append(start if finer else start * ticks // one)
                    assert got.cast(pa.int64()).to_pylist() == [*starts, None]


def test_dates(subtests):
    for kind in [pa.date32(), pa.date64()]:
        with subtests.test(kind=str(kind)):
            days = pa.array([date(2024, 2, 29), date(1999, 12, 31), None], kind)
            for width, starts in {(1, "week"): [date(2024, 2, 26), date(1999, 12, 27)], (2, "month"): [date(2024, 1, 1), date(1999, 11, 1)],
                                  (1, "quarter"): [date(2024, 1, 1), date(1999, 10, 1)], (5, "year"): [date(2020, 1, 1), date(1995, 1, 1)],
                                  (6, "hour"): [date(2024, 2, 29), date(1999, 12, 31)], (10, "day"): [date(2024, 2, 26), date(1999, 12, 24)]}.items():
                got = buckets(days, width)
                assert got.type == kind and got.to_pylist() == [*starts, None], width


def test_a_bucket_that_starts_at_noon_is_the_date_of_that_day(subtests):
    for kind, midnight in [(pa.date32(), 10_960), (pa.date64(), 10_960 * 86_400_000)]:
        with subtests.test(kind=str(kind), midnight=str(midnight)):
            # Buckets of 36 hours start on 3 January 2000, on the 4th at noon, and on the 6th.
            got = buckets(pa.array([date(2000, 1, 5)], kind), (36, "hour"))
            assert got.type == kind and got.cast(pa.int32() if kind == pa.date32() else pa.int64()).to_pylist() == [midnight]


def bucket_of_months(day, months):
    """The first day of the bucket of so many months that a day lies in, counted from January 2000."""
    at = date(1970, 1, 1) + timedelta(days=day)
    first = (at.year - 2000) * 12 + at.month - 1
    first -= first % months
    return (date(2000 + first // 12, first % 12 + 1, 1) - date(1970, 1, 1)).days


def bucket_of_minutes(day, minutes):
    """The day on which the bucket starts that midnight of a day lies in, counted from Monday, 3 January 2000."""
    return (day * 1440 - (day - MONDAY) * 1440 % minutes) // 1440


def test_a_date_with_a_time_of_day_is_its_day(subtests):
    """A Date64 holds milliseconds and can have a time of day in it. In SQL, in Python and as a Date32 only the day counts."""
    for width, bucket, size in [
        ((90, "minute"), bucket_of_minutes, 90), ((6, "hour"), bucket_of_minutes, 6 * 60), ((1, "day"), bucket_of_minutes, 1440),
        ((7, "hour"), bucket_of_minutes, 7 * 60), ((36, "hour"), bucket_of_minutes, 36 * 60), ((10, "day"), bucket_of_minutes, 14_400),
        ((1, "week"), bucket_of_minutes, 7 * 1440), ((1, "month"), bucket_of_months, 1), ((5, "month"), bucket_of_months, 5), ((1, "year"), bucket_of_months, 12)]:
        with subtests.test(width=str(width), bucket=str(bucket), size=str(size)):
            per_day = 86_400_000
            days = [-10_958, -366, -3, -2, -1, 0, 1, 2, 3, 10_958, 10_959, 10_960, 10_961, 10_962, 19_782]
            raw = [day * per_day + time for day in days for time in (0, 1, per_day * 3 // 4, per_day - 1)]
            want = [bucket(value // per_day, size) for value in raw]
            dates = pa.Array.from_buffers(pa.date64(), len(raw), pa.array(raw, pa.int64()).buffers())
            assert dates.cast(pa.int64()).to_pylist() == raw  # with the times of day
            session = qe.Session()
            session.register("t", pa.table({"i": range(len(raw)), "d": dates}))
            source, d = session.sql("SELECT * FROM t"), qe.col("d")
            for given in (d, d.cast(qe.Type.date32)):
                got = source.select("i", given.time_bucket(width).alias("b")).sort("i").to_arrow()["b"]
                per_unit = per_day if given is d else 1
                assert got.type == (pa.date64() if given is d else pa.date32())
                assert got.cast(pa.int64() if given is d else pa.int32()).to_pylist() == [day * per_unit for day in want]
            in_sql = session.sql(f"SELECT time_bucket(INTERVAL '{width[0]} {width[1]}s', d) AS b FROM t ORDER BY i").to_arrow()["b"]
            assert in_sql.type == pa.date32() and in_sql.cast(pa.int32()).to_pylist() == want
            for third in ("INTERVAL 5 HOUR", "INTERVAL '-1 day'", "DATE '2024-01-02'", "TIMESTAMP '2024-01-02 06:00'"):
                both = session.sql(f"SELECT time_bucket(INTERVAL '{width[0]} {width[1]}s', d, {third}) AS a, time_bucket(INTERVAL '{width[0]} {width[1]}s', d::DATE, {third}) AS b FROM t").to_arrow()
                assert both["a"].equals(both["b"])


def test_a_bucket_of_a_bucket_is_bound_once():
    # This would not end if every level bound its input twice.
    bucket = qe.col("t")
    for _ in range(60):
        bucket = bucket.time_bucket((1, "month")).time_bucket(timedelta(seconds=1.5))
    table = qe.Session().from_arrow(pa.table({"t": pa.array([datetime(2024, 5, 17)], pa.timestamp("s"))}))
    assert table.select(bucket.alias("b")).to_arrow().to_pylist() == [{"b": datetime(2024, 5, 1)}]


def test_refusals():
    t = qe.col("t")
    for width in (timedelta(0), (-1, "day"), (0, "month")):
        with pytest.raises(ValueError, match="positive"):
            t.time_bucket(width)
    for width, text in (((1, "fortnight"), "invalid time_bucket unit"), ((2**62, "year"), "out of range"), ((2**62, "microsecond"), "out of range")):
        with pytest.raises(ValueError, match=text):
            t.time_bucket(width)
    for width in (60, "1 hour", (1, "day", 2)):
        with pytest.raises(TypeError, match="timedelta or a"):
            t.time_bucket(width)
    with pytest.raises(TypeError, match="Date32, Date64 or Timestamp"):
        buckets(pa.array([1]), (1, "day"))
