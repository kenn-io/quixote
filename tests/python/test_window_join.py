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


def test_the_row_that_was_valid_at_the_start(session):
    # The trades of A come at 5, 9, 10 and 15 minutes, and the one of B at 7.
    def around_valid(valid, start=-2 * MINUTE):
        volume, first = qe.col("size").sum().alias("volume"), qe.col("price").first_value().alias("first")
        query = session.from_arrow(NEWS).window_join(session.from_arrow(TRADES), qe.count_rows().alias("trades"), volume, first, on="ts", by="sym",
                                                     start=start, end=0, valid_at_start=valid)
        return query.select("trades", "volume", "first").collect().to_arrow().to_pydict()

    assert around_valid(False) == {"trades": [2, 0, 0], "volume": [51, None, None], "first": [2.0, None, None]}
    assert around_valid(True) == {"trades": [3, 1, 0], "volume": [151, 7, None], "first": [1.0, 5.0, None]}
    for age in (MINUTE, (1, "minute")):  # At the start, 8 minutes, the trade of B is one minute old and that of A three.
        assert around_valid(age) == {"trades": [2, 1, 0], "volume": [51, 7, None], "first": [2.0, 5.0, None]}
    assert around_valid(True, -5 * MINUTE)["trades"] == [3, 1, 0]  # A trade stands exactly at the start.
    with pytest.raises(ValueError, match="a range without a start"):
        around_valid(True, None)
    with pytest.raises(ValueError, match="a length of time that is not negative"):
        around_valid(-MINUTE)
    with pytest.raises(TypeError):
        around_valid(None)


@pytest.mark.parametrize("unit, start, end, age, found", [
    ("ms", -500, -500, None, 1), ("ms", -1500, -1499, None, 1), ("ms", -1499, -1500, None, None),  # In microseconds: none is a whole unit.
    ("s", -19_500_000, 0, 2_500_000, 1), ("s", -19_500_000, 0, 2_499_999, None), ("ms", -13_500, 0, 20_500, 1), ("ms", -13_500, 0, 20_499, None)])
def test_the_valid_row_with_bounds_finer_than_the_time(session, unit, start, end, age, found):
    at = {"ms": 34 if age else 10, "s": 22}[unit]
    left = session.from_arrow(pa.table({"ts": pa.array([at], pa.timestamp(unit))}))
    right = session.from_arrow(pa.table({"ts": pa.array([0], pa.timestamp(unit)), "x": [1]}))
    query = left.window_join(right, qe.col("x").sum().alias("x"), on="ts", start=timedelta(microseconds=start), end=timedelta(microseconds=end),
                             closed="left" if age else "both", valid_at_start=True if age is None else timedelta(microseconds=age))
    assert query.collect().to_arrow()["x"].to_pylist() == [found]


def test_functions_of_two_columns(session):
    size, price, venue = qe.col("size"), qe.col("price"), qe.col("venue")
    query = session.from_arrow(NEWS).window_join(
        session.from_arrow(TRADES), price.arg_max("size").alias("of the largest"), venue.arg_min(size).alias("smallest at"),
        price.corr("size").alias("corr"), size.covar_pop(price * 2).alias("covar"), size.regr_slope("price").alias("slope"),
        (price.arg_max("size") - price.min()).alias("above the lowest"), on="ts", by="sym", start=-5 * MINUTE, end=5 * MINUTE)
    # The trade of size 1 has no venue, so it is not the smallest one that counts. B has a single trade, and C none.
    first, *others = query.select("sym", *query.schema.names[3:]).collect().to_arrow().to_pylist()
    assert first == {"sym": "A", "of the largest": 9.0, "smallest at": "z", "above the lowest": 8.0,
                     "corr": pytest.approx(0.9510751505814554), "covar": pytest.approx(2443.375), "slope": pytest.approx(126.10967741935484)}
    assert others == [{"sym": "B", "of the largest": 5.0, "smallest at": "y", "corr": pytest.approx(float("nan"), nan_ok=True), "covar": 0.0,
                       "slope": pytest.approx(float("nan"), nan_ok=True), "above the lowest": 0.0},
                      {"sym": "C", "of the largest": None, "smallest at": None, "corr": None, "covar": None, "slope": None, "above the lowest": None}]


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
