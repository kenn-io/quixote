"""Show the second sale by amount, with its calendar day and rounded magnitude."""
from datetime import datetime

import pyarrow as pa
import quixote as qe

sales = pa.record_batch({
    "sold": pa.array([datetime(1969, 12, 31, 22), datetime(2025, 1, 4, 15)], pa.timestamp("us")),
    "paid": pa.array([None, -12.25], pa.float64()),
    "quoted": [15.75, 18.00],
})

amount = qe.coalesce(qe.col("paid"), qe.col("quoted"))
query = qe.from_arrow(sales).select(
    qe.col("sold").date_trunc("day").alias("day"),
    amount.abs().round(1).alias("amount"),
)
page = query.sort(qe.SortKey("amount", descending=True)).limit(1, offset=1).to_arrow()

assert page.to_pydict() == {"day": [datetime(2025, 1, 4)], "amount": [12.3]}
print(page)
