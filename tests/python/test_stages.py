"""Query stages share one admission and working budget across aggregation."""
from decimal import Decimal
import gc
import os

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


@pytest.mark.parametrize("contexts", [1, 4])
def test_grouped_filter_projection_and_repeated_reduction(contexts):
    repeats = 21847
    batch = pa.record_batch({"key": [1, 1, 2, 2, None, None] * repeats,
                             "value": [10, None, -1, -2, 4, 6] * repeats})
    with make_runtime(cpu_threads=4, memory_limit="64 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="32 MiB"
    ) as session:
        grouped = session.from_arrow(batch).group_by("key").agg(
            qe.col("value").sum().alias("total"), qe.count_rows().alias("rows"))
        query = grouped.filter(qe.col("total") >= 0).select(
            qe.col("key").alias("k"), (qe.col("total") * 2).alias("doubled"), "rows")
        result = query.collect(max_contexts=contexts)
        expected = {1: (20 * repeats, 2 * repeats), None: (20 * repeats, 2 * repeats)}
        assert {r["k"]: (r["doubled"], r["rows"]) for r in pa.table(result).to_pylist()} == expected
        with query.stream(max_contexts=contexts) as stream:
            table = pa.RecordBatchReader.from_stream(stream).read_all()
        assert {r["k"]: (r["doubled"], r["rows"]) for r in table.to_pylist()} == expected
        reduced = query.select(qe.col("doubled").sum().alias("all"), qe.count_rows().alias("groups"))
        assert pa.table(reduced.collect(max_contexts=contexts)).to_pydict() == {
            "all": [40 * repeats], "groups": [2]}
        assert [f.name for f in query.schema.fields] == ["k", "doubled", "rows"]
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert runtime.stats()["working_live_bytes"] == 0


def test_scalar_empty_and_grouped_empty_stage_outputs():
    with make_runtime(cpu_threads=1, memory_limit="8 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="8 MiB"
    ) as session:
        source = session.from_arrow(pa.record_batch({"x": pa.array([], pa.int64())}))
        scalar = source.select(qe.col("x").sum().alias("total"), qe.count_rows().alias("n"))
        query = scalar.filter(qe.col("total").is_null()).select((qe.col("n") + 1).alias("answer"))
        assert pa.table(query.collect()).to_pydict() == {"answer": [1]}
        assert pa.table(query.filter(qe.col("answer") < 0).collect()).to_pydict() == {"answer": []}
        grouped = source.group_by("x").agg(qe.count_rows().alias("n")).select(
            qe.col("x").alias("key"), (qe.col("n") + 1).alias("count"))
        assert pa.table(grouped.collect()).to_pydict() == {"key": [], "count": []}
        with grouped.stream() as stream:
            assert list(stream) == []


def test_stage_binding_uses_output_schema_without_pulling_source():
    pulls = []
    schema = pa.schema([pa.field("key", pa.int64(), metadata={b"id": b"keep"}),
                        pa.field("value", pa.int64())], metadata={b"source": b"stage"})

    def data():
        pulls.append("batch")
        yield pa.record_batch([[1, 1, 2], [3, 4, 5]], schema=schema)
        pulls.append("eof")

    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="8 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="8 MiB"
    ) as session:
        grouped = session.from_arrow(pa.RecordBatchReader.from_batches(schema, data())).group_by("key").agg(
            qe.col("value").sum().alias("total"))
        with pytest.raises(ValueError, match="unknown field"):
            grouped.filter(qe.col("value") > 0)
        with pytest.raises(ValueError, match="duplicate"):
            grouped.select(qe.col("key").alias("same"), qe.col("total").alias("same"))
        query = grouped.filter(qe.col("total") > 5).select(qe.col("key").alias("k"),
            (qe.col("total") + 1).alias("answer"))
        assert query.schema.metadata == ((b"source", b"stage"),)
        assert query.schema.fields[0].metadata == ((b"id", b"keep"),)
        query.explain()
        assert pulls == []
        assert pa.table(query.collect()).to_pydict() == {"k": [1], "answer": [8]}
        assert pulls == ["batch", "eof"]


def test_decimal_failure_in_downstream_stage_drains_and_can_be_filtered():
    maximum = Decimal("99999999999999999999999999999999999999")
    with make_runtime(cpu_threads=1, memory_limit="8 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="8 MiB"
    ) as session:
        grouped = session.from_arrow(pa.record_batch({"key": [1],
            "value": pa.array([maximum], pa.decimal128(38, 0))})).group_by("key").agg(
                qe.col("value").sum().alias("total"))
        with pytest.raises(ValueError, match="overflow"):
            grouped.select(qe.col("total") + Decimal("1")).collect()
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
        result = grouped.filter(qe.lit(False)).select(qe.col("total") + Decimal("1")).collect()
        assert result.num_rows == 0


@pytest.mark.parametrize("limited", [False, True])
def test_staged_stream_retains_output_beyond_both_limits(limited):
    count = 150000
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="64 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="64 MiB"
    ) as session:
        grouped = session.from_arrow(pa.record_batch({"key": range(count)})).group_by("key").agg(
            qe.count_rows().alias("n"))
        query = grouped.select(*[(qe.col("n") + i).alias(f"v{i}") for i in range(64)])
        expected_rows = count - 1 if limited else count
        if limited:
            query = query.limit(expected_rows)
        with query.stream(max_contexts=1) as stream:
            retained = list(stream)
        assert sum(b.num_rows for b in retained) == expected_rows
        assert runtime.stats()["held_bytes"] > 64 * 1024**2
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
    for batch in retained:
        arrow = pa.record_batch(batch)
        assert arrow.column(0)[0].as_py() == 1
        assert arrow.column(63)[-1].as_py() == 64


def test_early_close_releases_unpublished_stage_data():
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="32 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="16 MiB"
    ) as session:
        query = session.from_arrow(pa.record_batch({"key": range(70000)})).group_by("key").agg(
            qe.count_rows().alias("n")).select((qe.col("n") + 10).alias("value"))
        stream = query.limit(65537).stream(max_contexts=4)
        first = next(stream)
        stream.close()
        del stream, query
        gc.collect()
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
    assert pa.record_batch(first).column(0)[0].as_py() == 11


def test_downstream_projection_uses_the_same_real_working_budget():
    with make_runtime(cpu_threads=1, memory_limit="16 MiB") as runtime, qe.Session(runtime) as session:
        grouped = session.from_arrow(pa.record_batch({"key": range(32)})).group_by("key").agg(
            qe.count_rows().alias("n"))
        retained = grouped.collect(memory_limit="64 KiB", max_contexts=1)
        assert retained.num_rows == 32
        wide = grouped.select(*[(qe.col("n") + i).alias(f"v{i}") for i in range(256)])
        with pytest.raises(qe.ResourceLimitError):
            wide.collect(memory_limit="64 KiB", max_contexts=1)
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert pa.table(retained).column("n").to_pylist() == [1] * 32


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
def test_parquet_aggregation_projection_and_sink(tmp_path):
    import pyarrow.parquet as pq

    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    schema = pa.schema([pa.field("key", pa.int64(), metadata={b"id": b"keep"}),
        pa.field("value", pa.decimal128(9, 2)), pa.field("unused", pa.string())],
        metadata={b"origin": b"stages"})
    pq.write_table(pa.table([[1, 1, 2, None], [Decimal("1.25"), Decimal("2.75"),
        Decimal("5.00"), Decimal("6.00")], ["unused"] * 4], schema=schema), source, compression="zstd")
    with make_runtime(cpu_threads=2, io_threads=1, memory_limit="64 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="32 MiB"
    ) as session:
        query = session.scan_parquet(source, columns=["key", "value"]).group_by("key").agg(
            qe.col("value").sum().alias("total")).filter(qe.col("total") > Decimal("4.00")).select(
                qe.col("key").alias("k"), (qe.col("total") - Decimal("0.50")).alias("amount"))
        expected = {2: Decimal("4.50"), None: Decimal("5.50")}
        assert {r["k"]: r["amount"] for r in pa.table(query.collect()).to_pylist()} == expected
        query.write_parquet(output)
        assert {r["k"]: r["amount"] for r in pq.read_table(output).to_pylist()} == expected
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
