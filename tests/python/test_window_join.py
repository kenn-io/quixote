"""A window join gives each row aggregates over the rows of its series around its time."""
import random
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pytest

import quixote as qe

START = datetime(2026, 3, 2, 14, 30, tzinfo=timezone.utc)
MINUTE = timedelta(minutes=1)


def stamps(minutes):
    return pa.array([START + m * MINUTE for m in minutes], pa.timestamp("us", "UTC"))


NEWS = pa.table({"id": [1, 2, 3], "sym": ["A", "B", "C"], "ts": stamps([10, 10, 10])})
TRADES = pa.table({"sym": ["A", "B", "A", "A", "A"], "ts": stamps([5, 7, 9, 10, 15]), "size": [100, 7, 50, 1, 1000],
                   "price": [1.0, 5.0, 2.0, 3.0, 9.0], "venue": ["x", "y", "z", None, "x"]})


@pytest.fixture
def session():
    return qe.Session()


def around(session, start, end, closed="both"):
    size, price = qe.col("size"), qe.col("price")
    return session.from_arrow(NEWS).window_join(
        session.from_arrow(TRADES), size.sum().alias("volume"), qe.count_rows().alias("trades"),
        (price * size).sum().alias("notional"), price.max().alias("high"), qe.col("venue").last_value().alias("venue"),
        on="ts", by="sym", start=start, end=end, closed=closed)


def test_before_and_after_events(session):
    before = around(session, -5 * MINUTE, 0, "left").collect().to_arrow().to_pydict()
    assert before == {**NEWS.to_pydict(), "volume": [150, 7, None], "trades": [2, 1, 0], "notional": [200.0, 35.0, None],
                      "high": [2.0, 5.0, None], "venue": ["z", "y", None]}
    after = around(session, 0, 5 * MINUTE, "left").collect().to_arrow().to_pydict()
    assert (after["trades"], after["volume"], after["venue"]) == ([1, 0, 0], [1, None, None], [None, None, None])


@pytest.mark.parametrize("closed, trades", [("both", 4), ("left", 3), ("right", 3), ("none", 2)])
def test_end_points(session, closed, trades):
    assert around(session, -5 * MINUTE, 5 * MINUTE, closed).select("trades").collect().to_arrow()["trades"][0].as_py() == trades


def test_open_sides_and_explain(session):
    assert around(session, None, 0).select("trades").collect().to_arrow().to_pydict() == {"trades": [3, 1, 0]}
    query = around(session, (1, "minute"), None).select("trades")
    assert query.explain().startswith("window join (")
    assert query.collect().to_arrow().to_pydict() == {"trades": [1, 0, 0]}


def test_errors(session):
    news, trades = session.from_arrow(NEWS), session.from_arrow(TRADES)
    volume = qe.col("size").sum().alias("volume")
    with pytest.raises(ValueError, match="closed must be"):
        news.window_join(trades, volume, on="ts", by="sym", start=0, end=0, closed="neither")
    with pytest.raises(ValueError, match="one time column on each side"):
        news.window_join(trades, volume, by="sym", start=0, end=0)
    with pytest.raises(ValueError, match="fixed length, not months"):
        news.window_join(trades, volume, on="ts", by="sym", start=(-1, "month"), end=0)
    with pytest.raises(TypeError):
        news.window_join(trades, volume, on="ts", by="sym")


@pytest.mark.parametrize("seed", range(3))
def test_floating_point_statistics_and_distinct_values(seed):
    """Long windows over data in no order, against a plain computation for each row."""
    pick = random.Random(seed)
    right = [(pick.choice("ABC"), pick.randrange(300), pick.choice([None, pick.gauss(0, 1), pick.gauss(0, 1)]), pick.choice(["x", "y", "z"]))
             for _ in range(900)]
    left = [(pick.choice("ABCD"), pick.randrange(300)) for _ in range(200)]
    session = qe.Session()
    a = session.from_arrow(pa.table({"k": [r[0] for r in left], "t": [r[1] for r in left]}))
    b = session.from_arrow(pa.table({"k": [r[0] for r in right], "t": [r[1] for r in right],
                                     "x": pa.array([r[2] for r in right], pa.float64()), "s": [r[3] for r in right]}))
    x = qe.col("x")
    result = a.window_join(b, x.avg().alias("mean"), x.stddev().alias("std"), x.min().alias("low"),
                           qe.col("s").count_distinct().alias("kinds"), on="t", by="k", start=-40, end=10).collect().to_arrow()
    for (k, t), row in zip(left, result.to_pylist()):
        rows = [r for r in right if r[0] == k and t - 40 <= r[1] <= t + 10]
        values = [r[2] for r in rows if r[2] is not None]
        mean = sum(values) / len(values) if values else None
        std = (sum((v - mean) ** 2 for v in values) / (len(values) - 1)) ** 0.5 if len(values) > 1 else None
        assert row["mean"] == pytest.approx(mean, rel=1e-9) and row["std"] == pytest.approx(std, rel=1e-9)
        assert row["low"] == min(values, default=None) and row["kinds"] == len({r[3] for r in rows})
