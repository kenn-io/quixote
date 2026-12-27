"""Find the two regions with the highest average sale."""
import pyarrow as pa
import quixote as qe

sales = pa.record_batch({
    "region": ["west", "east", "east", "west", "north"],
    "amount": [12.0, 5.0, 15.0, None, 7.0],
})

averages = qe.from_arrow(sales).group_by("region").agg(
    qe.col("amount").avg().alias("mean_sale")
)
table = averages.sort(qe.SortKey("mean_sale", descending=True), "region").limit(2).to_arrow()
assert table.to_pydict() == {"region": ["west", "east"], "mean_sale": [12.0, 10.0]}
print(table)
