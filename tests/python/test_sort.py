"""Ordering through the public query and Arrow stream APIs."""
from datetime import date
from decimal import Decimal
import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("workers", [1, 4])
def test_sort_multiple_keys_offsets_and_stable_ties(workers):
    schema = pa.schema([pa.field("k", pa.int64(), metadata={b"key": b"keep"}),
        pa.field("day", pa.date32()), pa.field("id", pa.int64())],
        metadata={b"source": b"ordering"})
    first = pa.record_batch([[99, 2, None, 1], [date(2000, 1, 1)] * 2 +
        [date(2000, 1, 6), date(2000, 1, 3)], [99, 0, 1, 2]], schema=schema).slice(1)
    second = pa.record_batch([[2, None, 1], [date(2000, 1, 4), date(2000, 1, 2),
        date(2000, 1, 3)], [3, 4, 5]], schema=schema)
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.Table.from_batches([first, second])).sort(
            "k", "day", descending=[False, True])
        assert query.schema.fields[0].metadata == ((b"key", b"keep"),)
        assert query.schema.metadata == ((b"source", b"ordering"),)
        assert pa.table(query.collect()).column("id").to_pylist() == [2, 5, 3, 0, 1, 4]
        stream_query = session.from_arrow(pa.Table.from_batches([first, second])).sort(
            "k", "day", descending=[False, True])
        assert pa.RecordBatchReader.from_stream(stream_query.stream()).read_all().column("id").to_pylist() == [2, 5, 3, 0, 1, 4]


def test_sort_boundaries_groups_and_empty_input():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"x": [4, 3, 2, 1]}))
        assert pa.table(q.sort("x").limit(2).filter(qe.col("x") > 1).collect()).to_pydict() == {"x": [2]}
        assert pa.table(q.limit(2).sort("x").collect()).to_pydict() == {"x": [3, 4]}
        assert pa.table(q.sort("x").select(qe.col("x").sum()).collect()).to_pydict() == {"sum(x)": [10]}
        grouped = session.from_arrow(pa.table({"k": [3, 1, 3, 2], "v": [2, 8, 3, 6]})).group_by("k").agg(
            qe.col("v").sum().alias("total")).sort("total", descending=True).select("k")
        assert pa.table(grouped.collect()).to_pydict() == {"k": [1, 2, 3]}
        empty = q.filter(qe.lit(False)).sort("x").collect()
        assert empty.num_rows == 0
        assert empty.schema == q.schema
        assert pa.table(q.sort("x").sort("x", descending=True).collect()).column("x").to_pylist() == [4, 3, 2, 1]


def test_sort_validates_before_pulling_and_zero_limit_skips_source():
    pulls = []
    schema = pa.schema([("x", pa.int64())])

    def batches():
        pulls.append(True)
        yield pa.record_batch([[3, 1]], schema=schema)

    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.RecordBatchReader.from_batches(schema, batches()))
        for keys, kwargs, error in [
            ((), {}, ValueError), (("missing",), {}, ValueError),
            ((1,), {}, TypeError), ((qe.col("x"),), {}, TypeError),
            (("x",), {"descending": []}, ValueError),
            (("x",), {"descending": [1]}, TypeError),
            (("x",), {"descending": 1}, TypeError),
        ]:
            with pytest.raises(error):
                q.sort(*keys, **kwargs)
        assert q.sort("x").limit(0).collect().num_rows == 0
        assert pulls == []
        assert pa.table(q.sort("x").collect()).column("x").to_pylist() == [1, 3]


def test_sort_budget_failure_drains_and_can_retry():
    with make_runtime(cpu_threads=1, memory_limit="16 MiB") as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"x": range(10000)})).sort("x", descending=True)
        with pytest.raises(qe.ResourceLimitError):
            q.collect(memory_limit="64 KiB", max_contexts=1)
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert pa.table(q.limit(2).collect(memory_limit="4 MiB")).column("x").to_pylist() == [9999, 9998]


def test_retained_sorted_stream_larger_than_admission_limit():
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="32 MiB") as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.table({"x": range(99999, -1, -1)})).sort("x").select(
            *[(qe.col("x") + i).alias(f"v{i}") for i in range(64)])
        with q.stream(memory_limit="32 MiB", max_contexts=1) as stream:
            retained = list(stream)
        assert sum(batch.num_rows for batch in retained) == 100000
        assert runtime.stats()["held_bytes"] > 32 * 1024**2
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
    result = pa.Table.from_batches([pa.record_batch(batch) for batch in retained])
    assert result.column("v0").to_pylist() == list(range(100000))
    assert result.column("v63")[-1].as_py() == 100062


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
def test_sort_parquet_narrow_decimals_and_sink(tmp_path):
    import pyarrow.parquet as pq

    source, destination = tmp_path / "input.parquet", tmp_path / "sorted.parquet"
    data = pa.table({"amount": pa.array([Decimal("3.25"), None, Decimal("-2.50"),
        Decimal("1.00")], pa.decimal128(9, 2)), "id": [0, 1, 2, 3]})
    pq.write_table(data, source, use_dictionary=False, compression="zstd", store_decimal_as_integer=True)
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.scan_parquet(source).sort("amount")
        assert pa.table(q.collect()).column("id").to_pylist() == [2, 3, 0, 1]
        q.sink_parquet(destination)
    assert pq.read_table(destination).to_pydict() == {
        "amount": [Decimal("-2.50"), Decimal("1.00"), Decimal("3.25"), None], "id": [2, 3, 0, 1]}


def test_sort_does_not_publish_partial_results_before_source_error():
    schema = pa.schema([("x", pa.int64())])

    def batches():
        yield pa.record_batch([[3, 1]], schema=schema)
        raise ValueError("sort input failed")

    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.RecordBatchReader.from_batches(schema, batches())).sort("x")
        with q.stream() as stream:
            reader = pa.RecordBatchReader.from_stream(stream)
            with pytest.raises(pa.ArrowInvalid, match="sort input failed"):
                reader.read_next_batch()
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


def test_topk_above_one_run_fits_working_budget():
    # The full row index alone would need 2 MiB.
    data = pa.record_batch({"k": range(131072)})
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        q = session.from_arrow(data).sort("k", descending=True)
        result = pa.table(q.limit(2049).collect(memory_limit="1 MiB", max_contexts=1))
        assert result["k"].to_pylist() == list(range(131071, 129022, -1))


@pytest.mark.parametrize("workers", [1, 8])
def test_external_sort_stable_multipass_and_cleanup(tmp_path, workers):
    # A large single source batch also exercises partitioning the incoming row index.
    n = 600_000
    ids = pa.array(range(n))
    table = pa.table({"key": pa.array([i % 17 for i in range(n)]), "id": ids})
    with qe.Runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        with pytest.raises(qe.ResourceLimitError):
            next(session.from_arrow(table).sort("key").stream(memory_limit="4 MiB"))
    directory = tmp_path / "runs"
    with qe.Runtime(cpu_threads=workers, spill_directory=directory) as runtime, qe.Session(runtime) as session:
        stream = session.from_arrow(table).sort("key").stream(memory_limit="4 MiB", profile=True)
        result = pa.table(stream)
        profile = stream.profile
        op = next(o for o in profile.operators if o["name"] == "Sort")
        assert op["spill_bytes_written"] == profile.total_spilled_bytes == runtime.stats()["total_spilled_bytes"]
        assert op["spill_bytes_read"] > 0 and op["spill_ns"] > 0
        assert profile.peak_spilled_bytes == runtime.stats()["peak_spilled_bytes"]
        assert result.equals(table.sort_by([("key", "ascending"), ("id", "ascending")]))
        stats = runtime.stats()
        assert stats["peak_working_bytes"] <= 4 * 1024**2
        assert stats["total_spilled_bytes"] > stats["peak_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert list(directory.iterdir()) == []


def test_external_sort_quota_and_invalid_directory(tmp_path):
    path = tmp_path / "regular-file"
    path.touch()
    with pytest.raises((ValueError, OSError), match="spill"):
        qe.Runtime(spill_directory=path)
    with qe.Runtime(spill_directory=tmp_path, max_spill_bytes="1 KiB") as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.table({"x": range(400_000)})).sort("x")
        with pytest.raises(qe.ResourceLimitError, match="spill"):
            next(q.stream(memory_limit="8 MiB"))
        assert runtime.stats()["spilled_bytes"] == 0
        assert list(tmp_path.iterdir()) == [path]


def test_cancel_during_external_merge(tmp_path):
    with qe.Runtime(spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.table({"x": range(400_000)})).sort("x", descending=True)
        with q.stream(memory_limit="8 MiB") as stream:
            assert next(stream).num_rows > 0
            assert runtime.stats()["spilled_bytes"] > 0
            session.cancel()
        assert runtime.stats()["spilled_bytes"] == 0
        assert list(tmp_path.iterdir()) == []


def test_cancel_during_run_generation(tmp_path):
    import threading

    entered, release = threading.Event(), threading.Event()
    batch = pa.record_batch({"x": range(4096)})
    with qe.Runtime(spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        def batches():
            # On a busy machine many batches are read before the first spill counts. So this has no last batch until then.
            while not runtime.stats()["spilled_bytes"]:
                yield batch
            entered.set()
            assert release.wait(10)

        source = pa.RecordBatchReader.from_batches(batch.schema, batches())
        with session.from_arrow(source).sort("x").stream(memory_limit="8 MiB") as stream:
            try:
                assert entered.wait(10)
                session.cancel()
            finally:
                release.set()
            with pytest.raises(qe.CancelledError):
                next(stream)
        assert runtime.stats()["spilled_bytes"] == 0
        assert list(tmp_path.iterdir()) == []


def test_external_sort_large_imported_binary_rows(tmp_path):
    # Imported buffers are outside the working budget; the row index alone fits.
    keys = list(reversed(range(10)))
    values = [bytes([key]) * 2**20 for key in keys]
    table = pa.table({"key": keys, "payload": values})
    with qe.Runtime(spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        result = pa.table(session.from_arrow(table).sort("key").stream(memory_limit="8 MiB"))
        assert result.equals(table.take(list(reversed(range(10)))))
        assert runtime.stats()["peak_working_bytes"] <= 8 * 2**20
        assert runtime.stats()["spilled_bytes"] == 0


def test_offset_heap_fits_budget_that_cannot_hold_full_index():
    data = pa.record_batch({"k": range(131072)})
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as session:
        ordered = session.from_arrow(data).sort("k", descending=True)
        result = pa.table(ordered.limit(100, 500).collect(memory_limit="1 MiB"))
        assert result["k"].to_pylist() == list(range(130571, 130471, -1))
        with pytest.raises(qe.ResourceLimitError):
            ordered.collect(memory_limit="1 MiB")
