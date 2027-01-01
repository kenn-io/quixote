"""A window join gives each row aggregates over the rows of its series around its time: its arguments and errors in Python. The native
tests window_join_test and series_types_test check the rows for every type and order."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal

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


def over_time(session, values, at, window, unit="us", closed="both", dtype=None, valid=False):
    """The mean over time of values at these times, for one window (start, end)."""
    right = pa.table({"ts": pa.array(at, pa.timestamp(unit)), "x": pa.array(values, dtype)})
    left = pa.table({"ts": pa.array([0], pa.timestamp(unit))})
    micros = [edge if isinstance(edge, tuple) else timedelta(microseconds=edge) for edge in window]
    query = session.from_arrow(left).window_join(session.from_arrow(right), qe.col("x").time_mean().alias("x"), on="ts",
                                                 start=micros[0], end=micros[1], closed=closed, valid_at_start=valid)
    return query.collect().to_arrow()["x"].to_pylist()[0]


def test_mean_over_time(session):
    # From -10 to 0: 2.0 holds for 6, 4.0 for 3 and 8.0 for 1.
    assert over_time(session, [1.0, 2.0, 4.0, 8.0], [-30, -20, -4, -1], (-10, 0)) == (2 * 6 + 4 * 3 + 8 * 1) / 10
    assert over_time(session, [4.0, 8.0], [-4, -1], (-10, 0)) == (4 * 3 + 8 * 1) / 4  # Nothing was valid before the first row.
    assert over_time(session, [2.0, None, 8.0], [-20, -4, -1], (-10, 0)) == (2 * 6 + 8 * 1) / 7  # Nobody knows the value for 3.
    assert over_time(session, [2.0, 100.0], [-5, 3], (-10, 0)) == 2.0  # What comes after the end does not shorten the last one.
    for values, at in (([], []), ([None], [-5])):
        assert over_time(session, values, at, (-10, 0), dtype=pa.float64()) is None
    # No time counts: the value at the end.
    assert over_time(session, [2.0, 8.0], [-5, 0], (0, 0)) == 8.0 and over_time(session, [2.0, 8.0], [-5, 0], (0, 0), closed="left") == 2.0
    assert over_time(session, [8.0], [0], (-10, 0)) == 8.0 and over_time(session, [2.0, None], [0, 0], (-10, 0)) is None
    assert over_time(session, [2.0], [-5], (0, -1)) is None


def test_a_value_that_runs_out_within_the_window(session):
    # The row is 4 old at the start, so it is valid there, and a mean counts it as a whole. Over time it counts for 2 more, until it is 6 old.
    age = timedelta(microseconds=6)
    assert over_time(session, [2.0, 8.0], [-14, -3], (-10, 0), valid=age) == (2 * 2 + 8 * 3) / 5
    assert over_time(session, [2.0], [-6], (0, 0), valid=age) == 2.0 and over_time(session, [2.0], [-7], (0, 0), valid=age) is None


def test_extreme_values_over_time(session):
    big = 1.7976931348623157e308
    year = 365 * 86_400_000_000
    assert over_time(session, [big, big], [-year, -5], (-year, 0)) == big
    assert over_time(session, [2**63 - 1, 2**63 - 1], [-year, -5], (-year, 0)) == float(2**63 - 1)
    wide = Decimal("9" * 38)
    assert over_time(session, [wide, wide], [-year, -5], (-year, 0), dtype=pa.decimal128(38, 0)) == float(wide)
    assert over_time(session, [5e-324, 5e-324], [-9, -5], (-10, 0)) == 5e-324
    # What has left the window leaves nothing behind. Each window has four quotes that hold equally long, and the next one begins a quote later. So each
    # value is the last one, then in the middle, which windows share, and then the first one.
    nan, inf = float("nan"), float("inf")
    values = [1.0, 2.0, 3.0, 1e300, 4.0, 8.0, 16.0, 32.0, inf, 1.0, 2.0, 4.0, 8.0, nan, 1.0, 2.0, 3.0, 4.0, 5.0]
    right = session.from_arrow(pa.table({"ts": pa.array(range(0, 190, 10), pa.timestamp("us")), "x": values}))
    left = session.from_arrow(pa.table({"ts": pa.array(range(40, 200, 10), pa.timestamp("us"))}))
    means = left.window_join(right, qe.col("x").time_mean().alias("x"), on="ts", start=-timedelta(microseconds=40), end=0, closed="left")
    expected = [2.5e299] * 4 + [15.0] + [inf] * 4 + [3.75] + [nan] * 4 + [2.5, 3.5]
    assert list(map(repr, means.collect().to_arrow()["x"].to_pylist())) == list(map(repr, expected))


def test_where_a_mean_over_time_is_refused(session):
    trades = session.from_arrow(TRADES)
    with pytest.raises(ValueError, match="a mean over time is a function of a window join"):
        trades.window(qe.col("price").time_mean().alias("x"), order_by="ts")
    with pytest.raises(ValueError):
        trades.group_by("sym").agg(qe.col("price").time_mean().alias("x"))
    with pytest.raises(ValueError, match="needs an end of the range"):
        session.from_arrow(NEWS).window_join(trades, qe.col("price").time_mean().alias("x"), on="ts", by="sym", start=0, end=None)
    with pytest.raises(TypeError, match="a mean over time requires numbers, not"):
        session.from_arrow(NEWS).window_join(trades, qe.col("venue").time_mean().alias("x"), on="ts", by="sym", start=-MINUTE, end=0)
    days = session.from_arrow(pa.table({"ts": pa.array([1, 2], pa.date32()), "x": [1.0, 2.0]}))
    with pytest.raises(NotImplementedError, match="a time that is a date"):
        days.window_join(days, qe.col("x").time_mean().alias("m"), on="ts", start=(-1, "day"), end=0)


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


def test_ends_that_are_times_of_the_row(session):
    # The trades of A come at 5, 9, 10 and 15 minutes, and the one of B at 7.
    news = NEWS.append_column("since", stamps([5, 8, 0])).append_column("until", pa.array([START + 9 * MINUTE, None, START], pa.timestamp("us", "UTC")))
    left, right = session.from_arrow(news), session.from_arrow(TRADES)

    def trades(start, end, count=qe.count_rows(), **names):
        return left.window_join(right, count.alias("n"), by="sym", start=start, end=end, **names).collect().to_arrow()["n"].to_pylist()

    since, until, ts = qe.col("since"), qe.col("until"), qe.col("ts")
    assert trades(since, until, right_on="ts") == [2, 0, 0]  # B has no end.
    assert trades(since, 0, on="ts") == [3, 0, 0]
    assert trades(-5 * MINUTE, until, on="ts") == [2, 0, 0]
    assert trades(since, None, right_on="ts") == [4, 0, 0]
    assert trades(until, since, right_on="ts") == [0, 0, 0]  # It ends before it starts.
    assert trades(ts.date_trunc("hour"), ts, right_on="ts") == trades(None, 0, on="ts") == [3, 1, 0]
    assert trades(since, until, qe.col("price").first_value(), right_on="ts", closed="right") == [2.0, None, None]
    # The trade at 5 is there from the start on, and the one of B at 7 was still valid at 8.
    price = qe.col("price")
    assert trades(since, 0, price.first_value(), on="ts", closed="right", valid_at_start=True) == [1.0, 5.0, None]
    assert trades(since, 0, price.time_mean(), on="ts") == [pytest.approx((4 * 1 + 1 * 2) / 5), 5.0, None]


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
    with pytest.raises(ValueError, match="needs the time of the left rows"):
        news.window_join(trades, volume, right_on="ts", by="sym", start=qe.col("ts"), end=0)
    with pytest.raises(TypeError, match="the start of the range has the type int64, and the time on the right has timestamp"):
        news.window_join(trades, volume, on="ts", by="sym", start=qe.col("id"), end=0)
    # A column of lengths is no moment. The message says how to make one of it.
    back = session.from_arrow(NEWS.append_column("back", pa.array([5 * MINUTE] * 3, pa.duration("us"))))
    with pytest.raises(TypeError, match="has the type duration.*for a distance write for example ts - lookback"):
        back.window_join(trades, volume, on="ts", by="sym", start=qe.col("back"), end=0)
    since = back.window_join(trades, volume, on="ts", by="sym", start=qe.col("ts") - qe.col("back"), end=0).collect().to_arrow()
    assert since["volume"].to_pylist() == [151, 7, None] and since.column_names == ["id", "sym", "ts", "back", "volume"]


def test_an_aggregate_does_not_read_the_left_row(session):
    news, trades = session.from_arrow(NEWS.append_column("limit", pa.array([2.5, 2.5, 2.5]))), session.from_arrow(TRADES)
    price, limit = qe.col("price"), qe.col("limit")

    def join(aggregate):
        return news.window_join(trades, aggregate.alias("x"), on="ts", by="sym", start=-5 * MINUTE, end=0)
    for aggregate in ((price - limit).avg(), qe.if_else(price <= limit, qe.col("size"), 0).sum(), price.avg() - (price - limit).max()):
        with pytest.raises(ValueError, match=r"'limit' is a column of the left rows, .* as in bid.avg\(\) - limit\. For a value of both sides"):
            join(aggregate)
    with pytest.raises(ValueError, match="unknown field: nobody"):
        join(qe.col("nobody").sum())
    assert join(price.avg() - limit).to_arrow()["x"].to_pylist() == [-0.5, 2.5, None]
    # Both sides have an id then, and that of the other side counts.
    ids = session.from_arrow(TRADES.append_column("id", pa.array([10, 20, 30, 40, 50])))
    assert news.window_join(ids, qe.col("id").sum().alias("x"), on="ts", by="sym", start=-5 * MINUTE, end=0).to_arrow()["x"].to_pylist() == [80, 20, None]
