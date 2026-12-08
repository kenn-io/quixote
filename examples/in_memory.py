"""Add two nullable columns and sum the result for rows where x is below 512."""
import pyarrow as pa
import quixote as qe

batch = pa.record_batch({
    "x": pa.array([1, 600, None, 3], type=pa.int64()),
    "y": pa.array([10, 20, 30, None], type=pa.int64()),
})

with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
    query = session.from_arrow(batch).filter(qe.col("x") < 512).select(
        (qe.col("x") + qe.col("y")).alias("value")
    )
    result = query.select(
        qe.col("value").sum().alias("total"),
        qe.count_rows().alias("rows"),
    ).collect()

# Result buffers remain usable after closing the Session and Runtime.
# Empty and all-null sums return null (unlike Polars, which returns zero).
table = pa.table(result)
assert table.to_pydict() == {"total": [11], "rows": [2]}
print(table)
