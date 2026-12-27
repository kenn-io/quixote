"""The exponentially weighted mean: its arguments and errors in Python. The native test window_frame_test checks the numbers for every kind of time."""
from datetime import datetime, timedelta

import pyarrow as pa
import pytest

import quixote as qe

START = datetime(2026, 3, 2, 9, 30)
TABLE = pa.table({"t": [START + timedelta(seconds=20 * n) for n in range(3)], "n": range(3), "x": pa.array([4.0, 8.0, 1.0]), "k": [1, 1, 2]})


def run(order="n", partition=None, **arguments):
    query = qe.Session().from_arrow(TABLE).window(qe.col("x").ewm_mean(**arguments).alias("mean"), partition_by=partition, order_by=order)
    return query.sort("n").to_arrow()["mean"].to_pylist()


def test_known_values():
    """By hand, with alpha 1/2: (1*4 + 2*8)/3 and (1*4 + 2*8 + 4*1)/7. Unadjusted: (4 + 8)/2 and (6 + 1)/2."""
    half = pytest.approx([4.0, 20 / 3, 24 / 7])
    assert run(alpha=0.5) == run(span=3) == run(half_life=1) == half
    assert run(alpha=0.5, adjust=False) == pytest.approx([4.0, 6.0, 3.5])
    assert run(alpha=0.5, partition="k") == pytest.approx([4.0, 20 / 3, 1.0])
    for half_life in (timedelta(seconds=20), (20, "second")):
        assert run("t", half_life=half_life) == half
    assert run("n", half_life=(1, "")) == half  # An integer has no unit.


@pytest.mark.parametrize("arguments, message", [
    ({}, "give one of"), ({"span": 3, "alpha": 0.5}, "give one of"), ({"span": 0.5}, "span must be"), ({"alpha": 0}, "alpha"),
    ({"alpha": 1.5}, "alpha"), ({"half_life": -1}, "must be positive"), ({"half_life": timedelta(0)}, "must be positive"),
    ({"half_life": timedelta(1), "adjust": False}, "adjust=True")])
def test_arguments(arguments, message):
    with pytest.raises(ValueError, match=message):
        qe.col("x").ewm_mean(**arguments)


def test_plan_errors():
    for order, error in (("n", TypeError), (None, ValueError)):
        with pytest.raises(error):
            run(order, half_life=timedelta(seconds=1))
    with pytest.raises(ValueError, match="window"):
        qe.Session().from_arrow(TABLE).select(qe.col("x").ewm_mean(span=2).alias("mean"))
