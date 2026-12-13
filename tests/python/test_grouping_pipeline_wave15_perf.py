# SPDX-License-Identifier: MIT
"""Nullable text groups survive slicing, a failed collection and TopK."""

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_binary()])
def test_text_groups_after_memory_limit(dtype):
    keys = ["skip", "a", None, "", "b", "", None, "a", "a", None, "skip"]
    if pa.types.is_large_binary(dtype):
        keys = [key.encode() if key is not None else None for key in keys]
    batch = pa.record_batch({
        "k": pa.array(keys, dtype),
        "v": [99, 2, 3, None, 1, 5, 7, 4, 6, 10, 99],
    })
    table = pa.Table.from_batches([batch.slice(1, 4), batch.slice(5, 5)])
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        grouped = session.from_arrow(table).group_by("k").agg(
            qe.count_rows().alias("n"), qe.col("v").sum().alias("total")
        )
        query = grouped.sort("total", descending=True).limit(3)
        with pytest.raises(qe.ResourceLimitError):
            query.collect(memory_limit="1 KiB")
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
        result = pa.table(query.collect())
        assert result.to_pydict() == {
            "k": [None, keys[1], keys[3]], "n": [3, 3, 2], "total": [20, 12, 5],
        }
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
