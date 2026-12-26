"""An Arrow stream can wait for its next batch as long as it likes. Other queries of its runtime go on."""
import os
import threading
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

BATCH = pa.record_batch({"x": pa.array(range(1_000))})
needs_parquet = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component not selected")


def reader(batches):
    return pa.RecordBatchReader.from_batches(BATCH.schema, batches)


@pytest.mark.parametrize("source", ["stream", pytest.param("file", marks=needs_parquet)])
def test_streams_that_wait_stop_no_other_query(source, tmp_path):
    pq.write_table(pa.table(BATCH), tmp_path / "x.parquet")
    waiting, go_on = threading.Barrier(4), threading.Event()

    def slow():
        waiting.wait(timeout=60)
        go_on.wait()
        yield BATCH

    # Three streams wait, and there is one I/O thread. The time limits only end the test if it fails.
    with (
        make_runtime(cpu_threads=2, io_threads=1, memory_limit="64 MiB") as runtime,
        qe.Session(runtime, query_memory_limit="8 MiB") as waits,
        qe.Session(runtime, query_memory_limit="8 MiB") as other,
        ThreadPoolExecutor() as threads,
    ):
        def total(query):
            return threads.submit(lambda: query.select(qe.col("x").sum().alias("s")).collect().to_arrow().to_pylist())

        slow_queries = [total(waits.from_arrow(reader(slow()))) for _ in range(3)]
        try:
            waiting.wait(timeout=60)
            query = other.scan_parquet(tmp_path / "x.parquet") if source == "file" else other.from_arrow(reader([BATCH]))
            assert total(query).result(timeout=60) == [{"s": 499_500}]
            assert not any(query.done() for query in slow_queries)
        finally:
            go_on.set()
        assert [query.result(timeout=60) for query in slow_queries] == [[{"s": 499_500}]] * 3
