"""Filter an Arrow column, add 10 to each value, then sum and stream the result."""
import pyarrow as pa
import quixote as qe

data = pa.record_batch({"x": pa.array([1, 2, None, 600, 3], type=pa.int64())})

with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
    query = session.from_arrow(data).filter(qe.col("x") < 512).select(
        (qe.col("x") + 10).alias("value")
    )
    print(query.explain())
    result = query.select(
        qe.col("value").sum().alias("total"),
        qe.count_rows().alias("rows"),
    ).collect()
    with query.stream() as stream:
        retained = pa.RecordBatchReader.from_stream(stream).read_all()
    assert retained.to_pydict() == {"value": [11, 12, 13]}

table = pa.table(result)
assert table.to_pydict() == {"total": [36], "rows": [3]}
print(table)
