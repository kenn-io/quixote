"""Give each trade the latest quote of its symbol, unless that is more than five seconds old."""
from datetime import datetime, timedelta

import pyarrow as pa
import quixote as qe

nine = datetime(2026, 3, 2, 9, 30)
trades = pa.table({
    "sym": ["AB", "AB", "XY"],
    "ts": [nine + timedelta(seconds=s) for s in (1, 20, 21)],
    "price": [10.02, 10.10, 55.0],
})
quotes = pa.table({
    "sym": ["AB", "XY", "AB", "XY"],
    "ts": [nine + timedelta(seconds=s) for s in (0, 3, 18, 19)],
    "bid": [10.00, 54.0, 10.08, 54.5],
    "ask": [10.02, 54.5, 10.12, 55.5],
})

session = qe.Session()
priced = (
    session.from_arrow(trades)
    .asof_join(session.from_arrow(quotes), "ts", by="sym", within=timedelta(seconds=5))
    .select("sym", "price", "bid", "ask", (qe.col("price") - (qe.col("bid") + qe.col("ask")) / 2).alias("slippage"))
)
result = priced.collect().to_arrow()

assert result["bid"].to_pylist() == [10.0, 10.08, 54.5]
assert [round(x, 3) for x in result["slippage"].to_pylist()] == [0.01, 0.0, 0.0]
print(result)
