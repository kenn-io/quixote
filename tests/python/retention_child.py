"""A blocked caller cannot pass this test by relying on another consumer thread."""
import gc

import pyarrow as pa
import polars as pl
import quixote as qe
from runtime_factory import make_runtime

numbers = pa.array(range(1_048_577))


def retain(consumer):
    print(consumer, flush=True)
    runtime = make_runtime(cpu_threads=1, io_threads=1, memory_limit="4 MiB")
    session = qe.Session(runtime, query_memory_limit="2 MiB")
    query = session.from_arrow(pa.record_batch({"x": numbers[:-1]})).select((qe.col("x") + 1).alias("x"))
    try:
        query.collect()
    except qe.ResourceLimitError:
        pass
    else:
        raise AssertionError("collect bypassed its working budget")
    assert runtime.stats()["working_live_bytes"] == 0
    with query.stream() as stream:
        if consumer == "list":
            kept = []
            for batch in stream:
                kept.append(batch)
                assert runtime.stats()["working_live_bytes"] <= 2 * 1024**2
            del batch
            result = pa.Table.from_batches([pa.record_batch(batch) for batch in kept])
        elif consumer == "pyarrow":
            reader = pa.RecordBatchReader.from_stream(stream)
            result = reader.read_all()
            reader.close()
            del reader
        else:
            result = pl.from_arrow(stream)
    assert runtime.stats()["active_reserved_bytes"] == 0
    assert runtime.stats()["working_live_bytes"] == 0
    assert runtime.stats()["held_bytes"] > 4 * 1024**2
    session.close()
    runtime.close()
    values = result.struct.field("x").to_arrow() if consumer == "polars" else result["x"].combine_chunks()
    assert values.equals(numbers[1:])
    del values
    if consumer == "list":
        del kept
        gc.collect()
        assert runtime.stats()["held_bytes"] > 4 * 1024**2
    # Consumer exports still own the allocations after the native Batch list dies.
    del result
    gc.collect()
    assert runtime.stats()["held_bytes"] == 0


for consumer in ("list", "pyarrow", "polars"):
    retain(consumer)
print("OK")
