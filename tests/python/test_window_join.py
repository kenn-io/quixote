"""A window join gives each row aggregates over the rows of its series around its time: its arguments and errors in Python. The native
tests window_join_test and series_types_test check the rows for every type and order."""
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


def test_end_points(session):
    for closed, trades, volume in [("both", 4, 1151), ("left", 3, 151), ("right", 3, 1051), ("none", 2, 51)]:
        first = around(session, -5 * MINUTE, 5 * MINUTE, closed).select("trades", "volume").collect().to_arrow().to_pylist()[0]
        assert first == {"trades": trades, "volume": volume}, closed


def test_names_differ(session):
    trades = session.from_arrow(TRADES.rename_columns(["ticker", "at", "size", "price", "venue"]))
    query = session.from_arrow(NEWS).window_join(trades, qe.col("size").sum().alias("volume"), left_on="ts", right_on="at", left_by="sym", right_by="ticker", start=(-5, "minute"), end=0)
    assert query.select("volume").collect().to_arrow().to_pydict() == {"volume": [151, 7, None]}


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
