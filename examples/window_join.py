"""Compare how much was traded in the five minutes before and after each news item, and at which price the most."""
from datetime import datetime, timedelta

import pyarrow as pa
import quixote as qe

nine = datetime(2026, 3, 2, 9, 0)


def at(*minutes):
    return [nine + timedelta(minutes=m) for m in minutes]


news = pa.table({"sym": ["AB", "XY"], "ts": at(30, 40), "headline": ["AB wins a contract", "XY changes its name"]})
trades = pa.table({
    "sym": ["AB", "AB", "AB", "AB", "XY"],
    "ts": at(26, 29, 30, 33, 41),
    "size": [100, 200, 900, 600, 50],
    "price": [10.0, 10.5, 12.0, 11.5, 40.0],
})

session = qe.Session()
size = qe.col("size").sum()
before = session.from_arrow(news).window_join(
    session.from_arrow(trades), size.alias("before"), on="ts", by="sym", start=-timedelta(minutes=5), end=0, closed="left")
both = before.window_join(
    session.from_arrow(trades), size.alias("after"), qe.col("price").arg_max("size").alias("price of the largest"), on="ts", by="sym", start=0, end=timedelta(minutes=5), closed="left")
result = both.select("headline", "before", "after", "price of the largest").collect().to_arrow()

assert result["before"].to_pylist() == [300, None]
assert result["after"].to_pylist() == [1500, 50]
assert result["price of the largest"].to_pylist() == [12.0, 40.0]
print(result)
