"""Average the prices of the last ten minutes, as somebody would have known them at each trade."""
from datetime import datetime, timedelta

import pyarrow as pa
import quixote as qe

nine = datetime(2026, 3, 2, 9, 0)
trades = pa.table({
    "id": [1, 2, 3, 4],
    # Trades 2 and 3 have the same time. Trade 3 comes later in the table.
    "ts": [nine + timedelta(minutes=m) for m in (0, 5, 5, 20)],
    "price": [10.0, 20.0, 60.0, 40.0],
})

price = qe.col("price").avg()
ten_minutes = -timedelta(minutes=10)
query = (
    qe.from_arrow(trades)
    .window(price.alias("with_later_trades"), order_by="ts", frame=qe.range_between(ten_minutes, 0))
    .window(price.alias("known"), order_by="ts", frame=qe.range_between(ten_minutes, 0, exclude="following"))
)
result = query.sort("id").to_arrow()

# At trade 2, nobody knew the price of trade 3 yet.
assert result["with_later_trades"].to_pylist() == [10.0, 30.0, 30.0, 40.0]
assert result["known"].to_pylist() == [10.0, 15.0, 30.0, 40.0]
print(result)
