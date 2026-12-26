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


@pytest.mark.parametrize("width, size", [
    (timedelta(minutes=7), 7 * 60 * 10**6), ((2, "week"), 14 * DAY), (timedelta(days=5), 5 * DAY), ((36, "hour"), DAY * 3 // 2),
    (timedelta(seconds=1.5), 1_500_000), ((250, "millisecond"), 250_000), ((3, "microsecond"), 3)])
@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
@pytest.mark.parametrize("zone", [None, "America/New_York"])
def test_timestamps_of_every_unit(width, size, unit, zone):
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


@pytest.mark.parametrize("kind", [pa.date32(), pa.date64()], ids=str)
def test_dates(kind):
    days = pa.array([date(2024, 2, 29), date(1999, 12, 31), None], kind)
    for width, starts in {(1, "week"): [date(2024, 2, 26), date(1999, 12, 27)], (2, "month"): [date(2024, 1, 1), date(1999, 11, 1)],
                          (1, "quarter"): [date(2024, 1, 1), date(1999, 10, 1)], (5, "year"): [date(2020, 1, 1), date(1995, 1, 1)],
                          (6, "hour"): [date(2024, 2, 29), date(1999, 12, 31)], (10, "day"): [date(2024, 2, 26), date(1999, 12, 24)]}.items():
        got = buckets(days, width)
        assert got.type == kind and got.to_pylist() == [*starts, None], width


@pytest.mark.parametrize("kind, midnight", [(pa.date32(), 10_960), (pa.date64(), 10_960 * 86_400_000)], ids=str)
def test_a_bucket_that_starts_at_noon_is_the_date_of_that_day(kind, midnight):
    # Buckets of 36 hours start on 3 January 2000, on the 4th at noon, and on the 6th.
    got = buckets(pa.array([date(2000, 1, 5)], kind), (36, "hour"))
    assert got.type == kind and got.cast(pa.int32() if kind == pa.date32() else pa.int64()).to_pylist() == [midnight]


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
