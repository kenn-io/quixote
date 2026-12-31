"""How much was traded at the limit of each order or below, while the order was open."""
from datetime import datetime, timedelta

import pyarrow as pa
import quixote as qe

nine = datetime(2026, 3, 2, 9, 0)


def at(*minutes):
    return [nine + timedelta(minutes=m) for m in minutes]


orders = pa.table({"id": [1, 2, 3], "sym": ["AB", "AB", "XY"], "opened": at(0, 5, 2), "closed": at(10, 6, 9), "limit": [10.1, 10.0, 40.0]})
trades = pa.table({"sym": ["AB", "AB", "AB", "XY"], "ts": at(1, 5, 8, 4), "price": [10.0, 10.2, 10.1, 41.0], "size": [100, 200, 300, 50]})

session = qe.Session()
while_open = (qe.col("ts") >= qe.col("opened")) & (qe.col("ts") <= qe.col("closed"))
pairs = session.from_arrow(orders).join(session.from_arrow(trades), on="sym", filter=while_open & (qe.col("price") <= qe.col("limit")))
volume = pairs.group_by("id").agg(qe.col("size").sum().alias("volume"))
# An order without such a trade is in no pair. The second join brings it back.
result = session.from_arrow(orders).join(volume, on="id", how="left").select("id", qe.coalesce(qe.col("volume"), 0).alias("volume")).sort("id").to_arrow()

assert result["volume"].to_pylist() == [400, 0, 0]
print(result)
