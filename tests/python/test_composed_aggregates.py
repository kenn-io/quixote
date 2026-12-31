# SPDX-License-Identifier: MIT
"""One expression can put several aggregates together, in agg(), in select() and in window_join(). So a function in Python that returns
such an expression works in all of them."""
from datetime import datetime, timedelta

import pyarrow as pa
import pytest

import quixote as qe

START = datetime(2026, 3, 2, 14, 30)
TRADES = pa.table({"sym": ["A", "B", "A", "A"], "ts": [START + timedelta(minutes=m) for m in (1, 2, 3, 9)], "p": [10.0, 5.0, 13.0, 40.0],
                   "s": [1, 4, 2, 1]})
ORDERS = pa.table({"id": [1, 2, 3], "sym": ["A", "A", "C"], "ts": [START + timedelta(minutes=m) for m in (4, 20, 4)], "price": [11.0, 12.0, 13.0]})
p, s = qe.col("p"), qe.col("s")


def vwap(price, size):
    return (price * size).sum() / size.sum()


@pytest.fixture
def session():
    return qe.Session()


def rows(query):
    return query.collect().to_arrow().to_pylist()


def test_a_function_works_wherever_aggregates_do(session):
    trades = session.from_arrow(TRADES)
    assert rows(trades.group_by("sym").agg(vwap(p, s).alias("vwap")).sort("sym")) == [{"sym": "A", "vwap": 19.0}, {"sym": "B", "vwap": 5.0}]
    assert rows(trades.group_by().agg(vwap(p, s).alias("vwap"))) == [{"vwap": 12.0}]
    assert rows(trades.select(vwap(p, s).alias("vwap"), s.max().alias("most"))) == [{"vwap": 12.0, "most": 4}]
    around = session.from_arrow(ORDERS).window_join(trades, vwap(p, s).alias("vwap"), on="ts", by="sym", start=timedelta(minutes=-5), end=0)
    assert rows(around.select("id", "vwap")) == [{"id": 1, "vwap": 12.0}, {"id": 2, "vwap": None}, {"id": 3, "vwap": None}]


def test_other_values_beside_the_aggregates(session):
    trades = session.from_arrow(TRADES)
    # A key of the grouping by its name in the result, and constants.
    keyed = trades.group_by((s % 2).alias("odd")).agg((p.sum() + qe.col("odd") * 100).alias("x"), (p.max() - 1).alias("y")).sort("odd")
    assert rows(keyed) == [{"odd": 0, "x": 18.0, "y": 12.0}, {"odd": 1, "x": 150.0, "y": 39.0}]
    # Around a time, a column of the row itself: what an order costs against the others.
    own = session.from_arrow(ORDERS).window_join(trades, (qe.col("price") - vwap(p, s)).alias("cost"), s.sum().alias("size"),
                                                 on="ts", by="sym", start=timedelta(minutes=-5), end=0)
    assert own.schema.names == ("id", "sym", "ts", "price", "cost", "size")
    assert rows(own.select("cost", "size")) == [{"cost": -1.0, "size": 3}, {"cost": None, "size": None}, {"cost": None, "size": None}]


def test_the_name_of_both_sides(session):
    # Outside of an aggregate a name means the row itself, and inside those of the other query.
    trades = session.from_arrow(TRADES.rename_columns(["sym", "ts", "price", "s"]))
    joined = session.from_arrow(ORDERS).window_join(trades, (qe.col("price") - qe.col("price").max()).alias("x"), on="ts", by="sym",
                                                    start=timedelta(minutes=-5), end=0)
    assert rows(joined.select("x")) == [{"x": -2.0}, {"x": None}, {"x": None}]


def test_window_functions_beside_the_row(session):
    trades = session.from_arrow(TRADES)
    along = trades.window(vwap(p, s).alias("vwap"), (p - p.lag()).alias("change"), (p / p.max()).alias("of_most"), (qe.row_number() - 1).alias("place"),
                          partition_by="sym", order_by="ts").sort("sym", "ts")
    assert along.schema.names == ("sym", "ts", "p", "s", "vwap", "change", "of_most", "place")
    assert rows(along.select("vwap", "change", "of_most", "place")) == [
        {"vwap": 10.0, "change": None, "of_most": 1.0, "place": 0}, {"vwap": 12.0, "change": 3.0, "of_most": 1.0, "place": 1},
        {"vwap": 19.0, "change": 27.0, "of_most": 1.0, "place": 2}, {"vwap": 5.0, "change": None, "of_most": 1.0, "place": 0}]


def test_kinds_of_aggregates(session):
    trades = session.from_arrow(TRADES)
    mixed = trades.group_by("sym").agg((p.median() - p.avg()).alias("skew"), (s.count_distinct() * 10 + qe.count_rows()).alias("n"),
                                       (p.arg_max(s) / p.max()).alias("share"), (p.first(order_by="ts") - p.last(order_by="ts")).alias("move"))
    assert rows(mixed.sort("sym")) == [{"sym": "A", "skew": -8.0, "n": 23, "share": 0.325, "move": -30.0},
                                       {"sym": "B", "skew": 0.0, "n": 11, "share": 1.0, "move": 0.0}]


def test_the_same_aggregate_is_computed_once(session):
    plan = session.from_arrow(TRADES).group_by("sym").agg(vwap(p, s).alias("a"), (s.sum() + 1).alias("b"), s.sum().alias("c")).explain()
    assert plan.count("__reduction") == 2


def test_names(session):
    trades = session.from_arrow(TRADES)
    assert trades.group_by("sym").agg(p.sum() / s.sum()).schema.names == ("sym", "(sum(p) / sum(s))")
    # A column of the user can have the name that the engine would take inside.
    odd = session.from_arrow(TRADES.rename_columns(["__reduction0", "ts", "p", "s"]))
    assert rows(odd.group_by("__reduction0").agg((p.sum() / s.sum()).alias("x")).sort("x")) == [
        {"__reduction0": "B", "x": 1.25}, {"__reduction0": "A", "x": 15.75}]
    assert rows(odd.group_by(qe.col("__reduction0").cast(qe.Type.utf8)).agg((p.sum() / s.sum()).alias("x")).sort("x")) == [
        {"__reduction0": "B", "x": 1.25}, {"__reduction0": "A", "x": 15.75}]


def test_refusals(session):
    trades, orders = session.from_arrow(TRADES), session.from_arrow(ORDERS)

    def window(*aggregates):
        return orders.window_join(trades, *aggregates, on="ts", by="sym", start=timedelta(minutes=-5), end=0)

    for call, message in [
        (lambda: trades.group_by("sym").agg((p.sum() / s).alias("x")), "'s' is neither a key of the grouping nor inside of an aggregate"),
        (lambda: trades.group_by("sym").agg((p.sum() / s.sum()).alias("x"), p + 1), "grouped values must be reductions"),
        (lambda: trades.select(p - p.avg()), "cannot mix reductions and row expressions"),
        (lambda: trades.select((p.sum() / s.sum()).alias("x"), p), "cannot mix reductions and row expressions"),
        (lambda: trades.group_by("sym").agg(p.sum().max()), "not inside of another aggregate"),
        (lambda: trades.filter(p > p.avg()), "an aggregate cannot stand here"),
        (lambda: window(p.sum() / s.sum()), "require an alias"),
        (lambda: window((p.sum() / s).alias("x")), "'s' is no column of the left rows"),
        (lambda: window((qe.col("price") + 1).alias("x")), "takes aggregates"),
        (lambda: trades.window(p - p.lag(), partition_by="sym", order_by="ts"), "require an alias"),
        (lambda: trades.window((qe.col("nobody") - p.lag()).alias("x"), order_by="ts"), "unknown field: nobody"),
        # The engine has columns with such names inside, and nobody may read them.
        (lambda: trades.window((qe.col("__reduction0") - p.lag()).alias("x"), order_by="ts"), "unknown field: __reduction0"),
        (lambda: window((qe.col("__reduction0") + p.sum()).alias("x")), "'__reduction0' is no column of the left rows"),
        (lambda: trades.group_by("sym").agg((qe.col("__reduction0") + p.sum()).alias("x")), "'__reduction0' is neither a key"),
        (lambda: trades.select((qe.col("__reduction0") + p.sum()).alias("x")), "cannot mix reductions and row expressions"),
    ]:
        with pytest.raises(ValueError, match=message):
            call()
