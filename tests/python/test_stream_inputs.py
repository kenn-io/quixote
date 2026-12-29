"""Queries over Arrow streams that have nothing to give for a while."""
import threading

import pyarrow as pa
import pytest

import quixote as qe

SCHEMA = pa.schema([("n", pa.int64())])
ONE = pa.record_batch([pa.array([1], pa.int64())], schema=SCHEMA)


@pytest.mark.parametrize("workers", [1, 2, 4])
def test_rows_that_are_ready_do_not_wait_for_a_stream(workers):
    """The stream gives a batch only after the caller has taken eight more batches that do not need the stream.

    Fewer than that are on their way to the caller. So both wait for each other if a worker still holds such rows
    while it reads the stream. Which worker reads is open, so the query runs several times.
    """
    rows = 400_000
    with qe.Runtime(cpu_threads=workers, io_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("many", pa.table({"n": pa.array([1] * rows, pa.int64())}))
        for _ in range(12):
            taken = threading.Semaphore(0)
            waited_in_vain = []
            got = 0

            def events():
                yield ONE
                while got < rows:
                    for _ in range(8):
                        if not taken.acquire(timeout=20):
                            waited_in_vain.append(got)
                            return
                    yield ONE

            tables = {
                "events": session.from_arrow(pa.RecordBatchReader.from_batches(SCHEMA, events())),
                "s": session.from_arrow(pa.Table.from_batches([ONE])),
            }
            # A part that numbers its rows runs once for both of its readers, in front of the rest of the query.
            union = session.sql(
                "WITH c AS (SELECT n, row_number() OVER () AS i FROM events) "
                "SELECT n FROM s UNION ALL SELECT x.n FROM c x JOIN c y ON x.n = y.n WHERE x.i > 0", tables=tables)
            with union.join(session.sql("SELECT n FROM many"), on="n").limit(rows).stream() as stream:
                for batch in stream:
                    got += batch.num_rows
                    taken.release(1 if got < rows else 8)
            assert got == rows and not waited_in_vain
