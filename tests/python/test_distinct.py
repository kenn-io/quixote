from datetime import datetime, timezone
import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


def test_distinct_values_and_counts():
    first, second = (datetime(1970, 1, day, tzinfo=timezone.utc) for day in (1, 2))
    values = pa.array([first, None, second, first, second, None, None], pa.timestamp("us", tz="UTC"))
    table = pa.table({"k": [1, 1, 1, 1, 1, None, None], "v": values})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(table.to_batches()[0])
        distinct = q.distinct()
        assert "distinct" in distinct.explain().lower()
        with distinct.stream() as stream:
            rows = pa.RecordBatchReader.from_stream(stream).read_all()
        assert rows.schema == table.schema
        assert rows.sort_by([("k", "ascending"), ("v", "ascending")]).to_pydict() == {
            "k": [1, 1, 1, None], "v": [first, second, None, None]}
        grouped = q.group_by([qe.col("k")], [qe.col("v").count_distinct().alias("n"),
                                             qe.count_rows().alias("rows")])
        result = pa.table(grouped.collect()).sort_by("k")
        assert result.to_pydict() == {"k": [1, None], "n": [2, 0], "rows": [5, 2]}
        assert result.schema.field("n") == pa.field("n", pa.int64(), nullable=False)
        for source, count in [(q, 2), (q.filter(qe.lit(False)), 0)]:
            assert pa.table(source.group_by([], [qe.col("v").count_distinct()]).collect()).to_pydict() == {
                "count_distinct(v)": [count]}
        assert q.filter(qe.lit(False)).distinct().collect().num_rows == 0


def test_distinct_counts_in_expressions():
    x, y = qe.col("x"), qe.col("y")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"k": [None, None, None, None, "a"], "x": [1, 2, 1, None, None],
                                                "y": [3, 3, 5, 5, None]}))
        aggs = [(x.count_distinct() + 1).alias("next"), y.count_distinct().alias("ys"),
                (x + 1).count_distinct().alias("offsets"), x.sum(), y.avg(), (x.sum() + 1).alias("more"), x.count(), qe.count_rows().alias("rows")]
        for keys, expected in (([], [[3, 2, 2, 4, 4.0, 5, 3, 5]]), (["k"], [["a", 1, 0, 0, None, None, None, 0, 1], [None, 3, 2, 2, 4, 4.0, 5, 3, 4]])):
            result = pa.table(q.group_by(*keys).agg(*aggs).collect())
            assert result.column_names == keys + ["next", "ys", "offsets", "sum(x)", "avg(y)", "more", "count(x)", "rows"]
            assert [list(row.values()) for row in (result.sort_by("k") if keys else result).to_pylist()] == expected
        assert pa.table(q.select(x.count_distinct()).collect())[0].to_pylist() == [2]
        with pytest.raises(ValueError):
            q.group_by("k").agg(x.sum().count_distinct())
        with pytest.raises(ValueError):
            q.group_by("k").agg(qe.col("missing").count_distinct())


def test_distinct_preserves_schema_and_composes(tmp_path):
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False, metadata={b"key": b"order"}),
                        pa.field("v", pa.string())], metadata={b"source": b"sales"})
    batch = pa.record_batch([[1, 1, 2, 2, 3], ["a", "a", None, None, "a"]], schema)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(batch)
        unique = q.union_all(q).distinct()
        assert pa.table(unique.collect()).schema.equals(schema, check_metadata=True)
        other = session.from_arrow(pa.record_batch({"id": [2, 3]}))
        path = tmp_path / "unique.parquet"
        (unique.join(other, on="id", how="semi").filter(qe.col("id") >= 2)
         .window(qe.row_number().alias("row"), order_by=["id"])
         .select("id", "row").distinct().sort("id").limit(2).write_parquet(path))
        assert pa.table(session.scan_parquet(path).collect()).to_pydict() == {"id": [2, 3], "row": [1, 2]}
