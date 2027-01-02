# SPDX-License-Identifier: MIT
"""A Timedelta of pandas is a `timedelta` that has nanoseconds besides. As a distance it counts them, as (1500, "nanosecond") does."""
from datetime import timedelta

import pytest

import quixote as qe
from quixote import col

pa = pytest.importorskip("pyarrow")


def length(nanos):
    """Like a Timedelta: its other parts are rounded down, so that -1500 ns are 2 microseconds back and 500 ns forward."""
    class Precise(timedelta):
        nanoseconds = nanos % 1000

    return Precise(microseconds=nanos // 1000)


@pytest.fixture
def tables():
    times = lambda ticks: pa.array(ticks, pa.int64()).cast(pa.timestamp("ns"))  # noqa: E731
    with qe.Session(qe.Runtime(cpu_threads=2)) as session:
        yield (session.from_arrow(pa.table({"t": times([10_000, 20_000]), "i": [1, 2]})),
               session.from_arrow(pa.table({"t": times([8_600, 18_400, 19_999]), "v": [1, 2, 4]})))


def values(query, name="v"):
    return pa.table(query.collect())[name].to_pylist()


@pytest.mark.parametrize(("within", "found"), [(1400, [1, 4]), (1399, [None, 4]), (1, [None, 4]), (1500, [1, 4])])
def test_asof_join(tables, within, found):
    left, right = tables
    assert values(left.asof_join(right, on="t", within=length(within)).sort("i")) == found


@pytest.mark.parametrize(("start", "end", "sums"), [(-1600, 0, [1, 6]), (-1599, 0, [1, 4]), (-1600, -1599, [None, 2]), (-1400, -1, [1, 4]), (-1399, -2, [None, None])])
def test_window_join(tables, start, end, sums):
    left, right = tables
    assert values(left.window_join(right, col("v").sum().alias("v"), start=length(start), end=length(end), on="t").sort("i")) == sums


@pytest.mark.parametrize(("start", "sums"), [(-1599, [1, 2, 6]), (-1598, [1, 2, 4])])
def test_frame(tables, start, sums):
    frame = qe.range_between(length(start), timedelta(0))
    assert values(tables[1].window(col("v").sum().alias("s"), order_by="t", frame=frame).sort("t"), "s") == sums


def test_half_life(tables):
    def mean(half_life):
        return values(tables[1].window(col("v").ewm_mean(half_life=half_life).alias("e"), order_by="t").sort("t"), "e")

    assert mean(length(1599)) == mean((1599, "nanosecond")) != mean(timedelta(microseconds=1))


def test_fill_gaps(tables):
    filled = tables[0].fill_gaps("t", every=length(2500)).sort("t")
    assert values(filled.select(col("t").cast(qe.Type.int64).alias("t")), "t") == [10_000, 12_500, 15_000, 17_500, 20_000]


@pytest.mark.parametrize("width", [length(1500), (1500, "nanosecond")])
def test_buckets_have_whole_microseconds(tables, width):
    with pytest.raises(ValueError, match="whole microseconds"):
        tables[0].select(col("t").time_bucket(width))
    whole = tables[1].select(col("t").time_bucket((2000, "nanosecond")).cast(qe.Type.int64).alias("b"))
    assert sorted(values(whole, "b")) == [8_000, 18_000, 18_000]


def test_too_long(tables):
    with pytest.raises(ValueError, match="292,000 years"):
        tables[0].asof_join(tables[1], on="t", within=timedelta.max)
