import gc

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("workers,contexts", [(1, 1), (1, 4), (3, 4)])
@pytest.mark.parametrize("source", [False, True])
def test_parallel_order_and_partial_reductions(workers, contexts, source):
    batch = pa.record_batch({"x": [1, None, 600, 3] * 49152})
    with make_runtime(cpu_threads=workers, memory_limit="32 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="16 MiB") as session:
            def query():
                data = pa.RecordBatchReader.from_batches(batch.schema, [batch]) if source else batch
                return session.from_arrow(data).filter(qe.col("x") < 512).select((qe.col("x") + 10).alias("y"))
            result = query().collect(max_contexts=contexts)
            assert pa.table(result)["y"].to_pylist() == [11, 13] * 49152
            result = query().select(qe.col("y").sum().alias("sum"), qe.col("y").count().alias("n")).collect(max_contexts=contexts)
            assert pa.table(result).to_pydict() == {"sum": [1179648], "n": [98304]}


@pytest.mark.parametrize("consumer", ["list", "read_all"])
def test_parallel_retained_stream_and_short_query(consumer):
    with make_runtime(cpu_threads=1, memory_limit="4 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="2 MiB") as session:
            batch = pa.record_batch({"x": range(1048576)})
            query = session.from_arrow(batch).select((qe.col("x") + 1).alias("x"))
            with pytest.raises(qe.ResourceLimitError):
                query.collect(max_contexts=4)
            with query.stream(max_contexts=4) as stream:
                first = next(stream)
                short = session.from_arrow(pa.record_batch({"x": [7]})).select((qe.col("x") + 1).alias("x"))
                assert pa.table(short.collect(memory_limit="128 KiB"))["x"].to_pylist() == [8]
                if consumer == "list":
                    retained = [first, *stream]
                    result = pa.Table.from_batches([pa.record_batch(b) for b in retained])
                else:
                    rest = pa.RecordBatchReader.from_stream(stream).read_all()
                    result = pa.concat_tables([pa.Table.from_batches([pa.record_batch(first)]), rest])
            assert runtime.stats()["held_bytes"] > 4 * 1024**2
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0
        runtime.close()
        assert result["x"].to_pylist() == list(range(1, 1048577))
        del result, first
        if consumer == "list":
            del retained
        else:
            del rest
        gc.collect()
        assert runtime.stats()["held_bytes"] == 0


@pytest.mark.parametrize("contexts,error", [(0, ValueError), (-1, OverflowError), (True, TypeError)])
def test_invalid_context_limit(contexts, error):
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"x": [1]}))
        with pytest.raises(error):
            query.collect(max_contexts=contexts)


def test_parallel_close_keeps_delivered_output():
    with make_runtime(cpu_threads=3, memory_limit="4 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="2 MiB") as session:
            query = session.from_arrow(pa.record_batch({"x": range(1048576)})).select((qe.col("x") + 1).alias("x"))
            stream = query.stream(max_contexts=4)
            first = next(stream)
            stream.close()
            assert runtime.stats()["active_reserved_bytes"] == 0
            assert runtime.stats()["working_live_bytes"] == 0
        runtime.close()
        assert pa.record_batch(first)["x"].to_pylist() == list(range(1, 32769))
        del first
        gc.collect()
        assert runtime.stats()["held_bytes"] == 0


@pytest.mark.parametrize("contexts", [256, 1024, 2**63])
def test_context_storage_must_fit_before_source_is_claimed(contexts):
    with make_runtime(memory_limit="64 KiB") as runtime:
        with qe.Session(runtime, query_memory_limit="32 KiB") as session:
            reader = pa.RecordBatchReader.from_batches(pa.schema([("x", pa.int64())]), [])
            # Without the filter one thread would do, however many are allowed.
            query = session.from_arrow(reader).filter(qe.col("x") > 0)
            with pytest.raises(qe.ResourceLimitError):
                query.collect(max_contexts=contexts)
            assert runtime.stats()["active_reserved_bytes"] == 0
            assert runtime.stats()["working_live_bytes"] == 0
            assert pa.table(query.collect(max_contexts=1)).to_pydict() == {"x": []}
