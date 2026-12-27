"""Limits preserve operator order and finish without consuming the whole source."""
from decimal import Decimal
import os

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


@pytest.mark.parametrize("contexts", [1, 4])
def test_limit_order_boundaries_and_stream(contexts):
    batch = pa.record_batch({"x": pa.array(range(100003), pa.int64())})
    with make_runtime(cpu_threads=4, io_threads=1, memory_limit="32 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="16 MiB"
    ) as session:
        query = session.from_arrow(batch)
        assert pa.table(query.limit(5).filter(qe.col("x") >= 3).collect(max_contexts=contexts)).to_pydict() == {
            "x": [3, 4]}
        assert pa.table(query.filter(qe.col("x") >= 3).limit(5).collect(max_contexts=contexts)).to_pydict() == {
            "x": [3, 4, 5, 6, 7]}
        assert pa.table(query.limit(5).select(qe.col("x").sum().alias("total")).collect(
            max_contexts=contexts)).to_pydict() == {"total": [10]}
        limited = query.limit(32769).limit(32770)
        with limited.stream(max_contexts=contexts) as stream:
            result = pa.RecordBatchReader.from_stream(stream).read_all()
        assert result.num_rows == 32769
        assert result["x"][0].as_py() == 0 and result["x"][-1].as_py() == 32768
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


def test_limit_zero_does_not_pull_or_claim_and_preserves_schema():
    pulls = []
    schema = pa.schema([pa.field("x", pa.int64(), metadata={b"field": b"value"})],
                       metadata={b"schema": b"value"})
    def batches():
        pulls.append("batch")
        yield pa.record_batch([[1, None, 3]], schema=schema)
        pulls.append("eof")
    reader = pa.RecordBatchReader.from_batches(schema, batches())
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="8 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="4 MiB"
    ) as session:
        query = session.from_arrow(reader)
        zero = query.limit(0)
        with pytest.raises(ValueError, match="missing"):
            zero.select("missing")
        assert zero.schema == query.schema
        assert "limit 0" in zero.explain()
        assert pa.table(zero.collect()).schema.equals(schema, check_metadata=True)
        with zero.stream() as stream:
            assert list(stream) == []
        assert pa.table(zero.select(qe.col("x").sum().alias("sum"), qe.count_rows().alias("n")).collect()).to_pydict() == {
            "sum": [None], "n": [0]}
        assert pa.table(query.select(qe.col("x").sum().alias("sum")).limit(0).collect()).num_rows == 0
        assert pulls == []
        assert pa.table(query.collect()).to_pydict() == {"x": [1, None, 3]}
        assert pulls == ["batch", "eof"]


def test_limit_after_grouping_and_around_checked_projection():
    with make_runtime(cpu_threads=1, memory_limit="16 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="8 MiB"
    ) as session:
        query = session.from_arrow(pa.record_batch({"k": [1, 1, 2], "v": [2, 3, 4]}))
        grouped = query.group_by("k").agg(qe.col("v").sum().alias("total"))
        result = pa.table(grouped.limit(1).select((qe.col("total") + 1).alias("answer")).collect())
        assert result.num_rows == 1 and result["answer"][0].as_py() in (6, 5)
        assert pa.table(query.limit(2).group_by("k").agg(qe.count_rows().alias("n")).collect()).to_pydict() == {
            "k": [1], "n": [2]}
        decimals = session.from_arrow(pa.record_batch({"d": pa.array(
            [Decimal(0), Decimal("99999999999999999999999999999999999999")], pa.decimal128(38, 0))}))
        assert pa.table(decimals.limit(1).select((qe.col("d") + Decimal(1)).alias("value")).collect()).to_pydict() == {
            "value": [Decimal(1)]}
        checked = decimals.select((qe.col("d") + Decimal(1)).alias("value"))
        assert pa.table(checked.limit(1).collect()).to_pydict() == {"value": [Decimal(1)]}
        with pytest.raises(ValueError, match="overflow"):
            checked.limit(2).collect()


def test_limit_stops_foreign_source_and_validates_argument():
    pulls = []
    schema = pa.schema([pa.field("x", pa.int64())])
    def batches():
        for i in range(100):
            pulls.append(i)
            yield pa.record_batch([[i, i + 100]], schema=schema)
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="8 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="4 MiB"
    ) as session:
        query = session.from_arrow(pa.RecordBatchReader.from_batches(schema, batches()))
        for value in [True, False, 1.5, "2", None]:
            with pytest.raises(TypeError):
                query.limit(value)
        for value in [-1, 1 << 64]:
            with pytest.raises((ValueError, OverflowError)):
                query.limit(value)
        assert pulls == []
        assert pa.table(query.limit(1).collect()).to_pydict() == {"x": [0]}
        assert len(pulls) < 100
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_limit_parquet_order_and_sink_preserve_private_decimals(tmp_path):
    import pyarrow.parquet as pq
    source = tmp_path / "source.parquet"
    destination = tmp_path / "limited.parquet"
    table = pa.table({"x": pa.array(range(70000), pa.int64()),
                      "d": pa.array([Decimal("1.25"), None] * 35000, pa.decimal128(9, 2))})
    pq.write_table(table, source, compression="zstd", row_group_size=20000, data_page_size=4096)
    with make_runtime(cpu_threads=4, io_threads=1, memory_limit="32 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="16 MiB"
    ) as session:
        query = session.scan_parquet(source).limit(32769).filter(qe.col("x") >= 32765)
        expected = {"x": [32765, 32766, 32767, 32768],
                    "d": [None, Decimal("1.25"), None, Decimal("1.25")]}
        assert pa.table(query.collect(max_contexts=4)).to_pydict() == expected
        query.write_parquet(destination, max_contexts=4)
        assert pq.read_table(destination).to_pydict() == expected
        session.scan_parquet(source).limit(0).write_parquet(tmp_path / "empty.parquet")
        assert pq.read_table(tmp_path / "empty.parquet").num_rows == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert runtime.stats()["working_live_bytes"] == 0


# The offset counts from the last row of the first part. Few rows run on one thread, many on both.
@pytest.mark.parametrize("size", [3, 40_000])
@pytest.mark.parametrize("rows,offset", [(3, 0), (10, 2), (0, 1), (3, None), (1, 1 << 63), ((1 << 64) - 1, 0)])
def test_offset_across_union_and_batches(rows, offset, size):
    offset = 2 * size if offset is None else size - 1 + offset
    expected = list(range(2 * size))[offset:offset + rows]
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        def part(start):
            return session.from_arrow(pa.record_batch({"x": range(start, start + size)}))
        q = part(0).union_all(part(size)).limit(rows=rows, offset=offset)
        assert f"offset {offset}" in q.explain()
        assert pa.table(q.collect())["x"].to_pylist() == expected
        with q.stream() as stream:
            assert pa.table(stream)["x"].to_pylist() == expected


def test_offset_stops_source_and_preserves_slices():
    pulls = []
    schema = pa.schema([("x", pa.int64()), ("text", pa.string())])

    def batches():
        for i in range(1000):
            pulls.append(i)
            yield pa.record_batch([[None, 2*i, 2*i+1], ["unused", None, str(i)]], schema=schema).slice(1)

    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.RecordBatchReader.from_batches(schema, batches()))
        assert query.limit(0, offset=100).collect().num_rows == 0
        assert pulls == []
        for bad in [True, 1.5, -1, 1 << 64]:
            with pytest.raises((TypeError, ValueError, OverflowError)):
                query.limit(5, offset=bad)
        out = pa.table(query.limit(3, 5).collect(max_contexts=1))
        assert out.to_pydict() == {"x": [5, 6, 7], "text": ["2", None, "3"]}
        assert len(pulls) < 10
