import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe


pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


@pytest.mark.parametrize("dtype", [pa.int64(), pa.date32()])
@pytest.mark.parametrize("compression,budget", [("uncompressed", "128 KiB"),
                                              ("zstd", "256 KiB")])
@pytest.mark.parametrize("fragmented", [False, True])
def test_nullable_pages_with_small_budget(tmp_path, dtype, compression, budget, fragmented):
    values = [None if i % 7 == 0 else i - 16390 for i in range(32776)]
    array = pa.array(values, type=dtype).slice(5)
    chunks = [array.slice(0, 13000), array.slice(13000, 9971), array.slice(22971)] if fragmented else [array]
    source = pa.table({"x": pa.chunked_array(chunks)})
    expected = source.to_pydict()
    path = tmp_path / "nullable-budget.parquet"
    backend = os.environ.get("QUIXOTE_TEST_CPU_EXECUTOR", "thread_pool")
    with qe.Runtime(cpu_executor=backend, cpu_threads=1, io_threads=1,
                    memory_limit="16 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit=budget) as session:
            session.from_arrow(source).write_parquet(str(path), compression=compression,
                                                   row_group_rows=32771, page_rows=32768,
                                                   max_contexts=1)
            assert pq.read_table(path).to_pydict() == expected
            assert source.to_pydict() == expected
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0
        with qe.Session(runtime, query_memory_limit="4 MiB") as reader:
            assert pa.table(reader.scan_parquet(str(path)).collect(max_contexts=1)).to_pydict() == expected
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
