"""Give a calculation a name with a Python function, and use it for groups, along rows and around a time."""
from datetime import datetime, timedelta

import pyarrow as pa
import quixote as qe

nine = datetime(2026, 3, 2, 9, 0)


def at(*minutes):
    return [nine + timedelta(minutes=m) for m in minutes]


def vwap(price, size):
    """The average price, where a large trade counts more than a small one."""
    return (price * size).sum() / size.sum()


trades = pa.table({"sym": ["AB", "AB", "AB", "XY"], "ts": at(1, 2, 8, 3), "price": [10.0, 13.0, 40.0, 5.0], "size": [1, 2, 1, 4]})
orders = pa.table({"id": [1, 2], "sym": ["AB", "XY"], "ts": at(5, 5), "paid": [11.0, 6.0]})
price, size = qe.col("price"), qe.col("size")
session = qe.Session()
source = session.from_arrow(trades)

by_symbol = source.group_by("sym").agg(vwap(price, size).alias("vwap")).sort("sym").to_arrow()
so_far = source.window(vwap(price, size).alias("vwap"), (price - price.lag()).alias("change"), partition_by="sym", order_by="ts")
# `paid` stands outside of the aggregates, so it is the value of the order itself.
cost = session.from_arrow(orders).window_join(
    source, (qe.col("paid") - vwap(price, size)).alias("cost"), on="ts", by="sym", start=-timedelta(minutes=5), end=0)

assert by_symbol["vwap"].to_pylist() == [19.0, 5.0]
assert so_far.sort("sym", "ts").to_arrow()["vwap"].to_pylist() == [10.0, 12.0, 19.0, 5.0]
assert so_far.sort("sym", "ts").to_arrow()["change"].to_pylist() == [None, 3.0, 27.0, None]
assert cost.sort("id").to_arrow()["cost"].to_pylist() == [-1.0, 1.0]
print(by_symbol)
