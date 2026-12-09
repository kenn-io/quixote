"""Count suppliers per part, including parts with no known supplier."""
import pyarrow as pa
import quixote as qe

offers = pa.record_batch({"part": [1, 1, 1, 2], "supplier": ["A", "A", "B", None]})
query = qe.from_arrow(offers)
assert query.distinct().collect().num_rows == 3
counts = query.group_by("part").agg(qe.col("supplier").count_distinct().alias("suppliers"))
result = counts.sort("part").to_arrow()
assert result.to_pydict() == {"part": [1, 2], "suppliers": [2, 0]}
print(result)
