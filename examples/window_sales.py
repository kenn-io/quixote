"""Rank sales and keep a running total within each region."""
import pyarrow as pa
import quixote as qe

sales = pa.record_batch({
    "region": ["east", "west", "east", "east"],
    "amount": [10, 8, 10, 5],
})

query = qe.from_arrow(sales).window(
    qe.rank().alias("place"),
    qe.col("amount").sum().alias("total"),
    partition_by="region",
    order_by=qe.SortKey("amount", descending=True),
)
result = query.sort("region", "place").to_arrow()

assert result["place"].to_pylist() == [1, 1, 3, 1]
assert result["total"].to_pylist() == [20, 20, 25, 8]
print(result)
