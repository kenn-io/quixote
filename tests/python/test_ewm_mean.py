"""The exponentially weighted mean, compared with its definition: a weighted mean over all rows so far."""
import math
import random
from datetime import datetime, timedelta

import pyarrow as pa
import pytest

import quixote as qe

START = datetime(2026, 3, 2, 9, 30)


def weighted(values, weight):
    """For each row the mean of the values up to it, where `weight(i, j)` is that of row j beside row i."""
    result = []
    for i in range(len(values)):
        pairs = [(weight(i, j), values[j]) for j in range(i + 1) if values[j] is not None]
        total = sum(w for w, _ in pairs)
        result.append(sum(w * v for w, v in pairs) / total if pairs else None)
    return result


def run(table, mean, partition=None, order="t"):
    query = qe.Session().from_arrow(table).window(mean.alias("mean"), partition_by=partition, order_by=order)
    return query.sort("n").collect().to_arrow()["mean"].to_pylist()


def close(actual, expected):
    assert [v is None for v in actual] == [v is None for v in expected]
    assert [v for v in actual if v is not None] == pytest.approx([v for v in expected if v is not None], rel=1e-12)


VALUES = [None, 4.0, None, None, 10.0, -3.0, 7.0, None]
TABLE = pa.table({"n": range(8), "t": range(8), "x": pa.array(VALUES, pa.float64())})


@pytest.mark.parametrize("arguments, alpha", [({"alpha": 0.3}, 0.3), ({"span": 4}, 0.4), ({"half_life": 2}, 1 - 0.5**0.5)])
def test_weights_by_rows(arguments, alpha):
    close(run(TABLE, qe.col("x").ewm_mean(**arguments)), weighted(VALUES, lambda i, j: (1 - alpha) ** (i - j)))


def test_all_weight_on_the_last_value():
    close(run(TABLE, qe.col("x").ewm_mean(alpha=1)), [None, 4.0, 4.0, 4.0, 10.0, -3.0, 7.0, 7.0])


def test_known_values():
    """By hand, with alpha 1/2: (1*4 + 2*8)/3 and (1*4 + 2*8 + 4*1)/7. Unadjusted: (4 + 8)/2 and (6 + 1)/2."""
    table = pa.table({"n": [0, 1, 2], "t": [0, 1, 2], "x": [4, 8, 1]})
    close(run(table, qe.col("x").ewm_mean(alpha=0.5)), [4.0, 20 / 3, 24 / 7])
    close(run(table, qe.col("x").ewm_mean(alpha=0.5, adjust=False)), [4.0, 6.0, 3.5])


def test_values_of_very_different_size():
    """The new value replaces a mean without weight, whatever it was, and no step on the way is too large for a double."""
    x = qe.col("x")
    table = pa.table({"n": [0, 1, 2], "t": [0, 10**7, 10**7 + 1], "x": [1e16, 1.0, 3.0]})
    assert run(table, x.ewm_mean(alpha=1)) == [1e16, 1.0, 3.0]
    assert run(table, x.ewm_mean(half_life=(1, ""))) == [1e16, 1.0, (0.5 * 1 + 3) / 1.5]
    table = pa.table({"n": [0, 1, 2], "t": [0, 1, 2], "x": [1.5e308, -1.5e308, 1.5e308]})
    close(run(table, x.ewm_mean(alpha=0.5, adjust=False)), [1.5e308, 0.0, 0.75e308])
    assert set(run(pa.table({"n": range(50), "t": range(50), "x": [0.1] * 50}), x.ewm_mean(alpha=0.3))) == {0.1}


def test_unadjusted_mean_counts_the_rows_of_nulls():
    """After one null the weight of the mean is 1/4 beside 1/2 for the new value."""
    table = pa.table({"n": [0, 1, 2], "t": [0, 1, 2], "x": pa.array([4.0, None, 10.0])})
    close(run(table, qe.col("x").ewm_mean(alpha=0.5, adjust=False)), [4.0, 4.0, (0.25 * 4 + 0.5 * 10) / 0.75])


@pytest.mark.parametrize("unit", ["s", "us", "ns"])
def test_weights_by_time(unit):
    """Irregular times with ties, a null time, and nanoseconds that a double cannot tell apart."""
    seconds = [0, 10, 10, 25, 4000, 4001, None]
    values = [1.0, 5.0, 9.0, None, 2.0, 8.0, 3.0]
    table = pa.table({"n": range(7), "x": values,
                      "t": pa.array([None if s is None else START + timedelta(seconds=s) for s in seconds], pa.timestamp(unit))})
    expected = weighted(values[:6], lambda i, j: 0.5 ** ((seconds[i] - seconds[j]) / 20)) + [None]
    close(run(table, qe.col("x").ewm_mean(half_life=timedelta(seconds=20))), expected)
    close(run(table, qe.col("x").ewm_mean(half_life=(20, "second"))), expected)


@pytest.mark.parametrize("time", [pa.timestamp("s"), pa.timestamp("ms"), pa.timestamp("ns"), pa.time32("s"), pa.date32()])
def test_half_life_between_two_units_of_the_time(time):
    """A row that lies two thirds of a half-life back."""
    day = time == pa.date32()
    seconds = pa.array([0, 1], pa.int32() if day or pa.types.is_time(time) else pa.timestamp("s"))
    table = pa.table({"n": [0, 1], "t": seconds.cast(time), "x": [0.0, 1.0]})
    half_life = timedelta(days=1.5) if day else timedelta(seconds=1.5)
    close(run(table, qe.col("x").ewm_mean(half_life=half_life)), [0.0, 1 / (1 + 0.5 ** (2 / 3))])


def test_times_without_a_distance():
    """Equal times lie together, also infinite ones and NaNs, which come last. Every other time is endlessly far from these."""
    times = [-math.inf, -math.inf, 0.0, 1.0, math.inf, math.inf, math.nan, math.nan]
    table = pa.table({"n": range(8), "t": times, "x": [1.0, 3.0, 5.0, 8.0, 20.0, 30.0, 6.0, 7.0]})
    close(run(table, qe.col("x").ewm_mean(half_life=(1, ""))), [1.0, 2.0, 5.0, (2.5 + 8) / 1.5, 20.0, 25.0, 6.0, 6.5])


def test_nanoseconds_are_subtracted_exactly():
    base = 1_800_000_000_000_000_000
    table = pa.table({"n": [0, 1], "t": [base, base + 100], "x": [0.0, 1.0]})
    session = qe.Session()
    mean = qe.col("x").ewm_mean(half_life=(100, ""))
    result = session.from_arrow(table).window(mean.alias("mean"), order_by="t").select("mean").collect().to_arrow()
    close(result["mean"].to_pylist(), [0.0, 1 / 1.5])


@pytest.mark.parametrize("nulls_from", [0, 15_000, 30_000])
@pytest.mark.parametrize("threads", [1, 8])
def test_many_series_beside_other_functions(threads, nulls_from):
    """Chunks before `nulls_from` have no bitmap of nulls. With none at all, the column cannot have nulls either."""
    pick = random.Random(5)
    rows = [(pick.randrange(300), pick.randrange(10**6), pick.choice([None, 0.5, -2.0] if n >= nulls_from else [pick.gauss(0, 1)])) for n in range(30_000)]
    chunks = [pa.array([r[2] for r in rows[at:at + 5000]], pa.float64()) for at in range(0, len(rows), 5000)]
    assert [chunk.buffers()[0] is None for chunk in chunks] == [at < nulls_from for at in range(0, len(rows), 5000)]
    fields = [pa.field("n", pa.int64()), pa.field("k", pa.int64()), pa.field("t", pa.int64()), pa.field("x", pa.float64(), nullable=nulls_from < len(rows))]
    table = pa.table([pa.array(range(len(rows))), pa.array([r[0] for r in rows]), pa.array([r[1] for r in rows]), pa.chunked_array(chunks)], schema=pa.schema(fields))
    session = qe.Session(qe.Runtime(cpu_threads=threads))
    x = qe.col("x")
    result = session.from_arrow(table).window(
        x.ewm_mean(span=9).alias("mean"), x.count().alias("seen"), x.lag().alias("last"), partition_by="k", order_by=["t", "n"],
    ).sort("n").select("mean", "seen").collect().to_arrow()
    expected = [None] * len(rows)
    for key in range(300):
        places = sorted((i for i in range(len(rows)) if rows[i][0] == key), key=lambda i: (rows[i][1], i))
        mean, weight = None, 0.0
        for i in places:
            weight *= 0.8
            if rows[i][2] is not None:
                mean = rows[i][2] if mean is None else (mean * weight + rows[i][2]) / (weight + 1)
                weight += 1
            expected[i] = mean
    close(result["mean"].to_pylist(), expected)


def test_infinity_and_not_a_number():
    table = pa.table({"n": range(4), "t": range(4), "x": [1.0, math.inf, 5.0, -math.inf]})
    result = run(table, qe.col("x").ewm_mean(alpha=0.5))
    assert result[:3] == [1.0, math.inf, math.inf] and math.isnan(result[3])


@pytest.mark.parametrize("arguments, message", [
    ({}, "give one of"), ({"span": 3, "alpha": 0.5}, "give one of"), ({"span": 0.5}, "span must be"), ({"alpha": 0}, "alpha"),
    ({"alpha": 1.5}, "alpha"), ({"half_life": -1}, "must be positive"), ({"half_life": timedelta(0)}, "must be positive"),
    ({"half_life": timedelta(1), "adjust": False}, "adjust=True")])
def test_arguments(arguments, message):
    with pytest.raises(ValueError, match=message):
        qe.col("x").ewm_mean(**arguments)


def test_plan_errors():
    session = qe.Session()
    by_time = qe.col("x").ewm_mean(half_life=timedelta(seconds=1)).alias("mean")
    with pytest.raises(TypeError):
        session.from_arrow(TABLE).window(by_time, order_by="t")  # An integer has no seconds.
    with pytest.raises(ValueError, match="one order key"):
        session.from_arrow(TABLE).window(by_time)
    with pytest.raises(ValueError, match="window"):
        session.from_arrow(TABLE).select(by_time)
    with pytest.raises(TypeError, match="requires numbers"):
        session.from_arrow(pa.table({"t": [1], "x": ["a"]})).window(qe.col("x").ewm_mean(span=2).alias("mean"), order_by="t")
