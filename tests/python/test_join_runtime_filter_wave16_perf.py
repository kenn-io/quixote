"""A join on long binary keys on disk, and one that meets the quota."""

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


def batches(keys, dtype, name, size):
    column = pa.array([b"prefix", *keys, b"suffix"], type=dtype)
    table = pa.table({name: range(len(column)), "k": column}).slice(1, len(keys))
    return pa.Table.from_batches(table.to_batches(max_chunksize=size), schema=table.schema)


@pytest.mark.parametrize("quota", ["4 KiB", "8 MiB"])
def test_spilled_binary_duplicates_and_quota_failure(tmp_path, quota):
    keys = [bytes([i]) * 16384 for i in range(40)]
    build = batches([*keys, keys[3], None, keys[3]], pa.binary(), "b", 5)
    probe = batches([keys[3], keys[-1], None], pa.binary(), "p", 2)
    with (
        make_runtime(cpu_threads=2, spill_directory=tmp_path, max_spill_bytes=quota) as runtime,
        qe.Session(runtime) as session,
    ):
        query = session.from_arrow(probe).join(session.from_arrow(build), "k").select("b")
        if quota == "4 KiB":
            with pytest.raises(qe.ResourceLimitError, match="spill"):
                query.collect(memory_limit="1 MiB")
        else:
            result = pa.table(query.stream(memory_limit="1 MiB"))
            assert sorted(result["b"].to_pylist()) == [4, 40, 41, 43]
            assert runtime.stats()["total_spilled_bytes"] > 0
        stats = runtime.stats()
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == stats["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())
