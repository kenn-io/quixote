# SPDX-License-Identifier: MIT
"""String keys at byte and batch boundaries."""

from collections import Counter

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


@pytest.mark.parametrize("dtype", [pa.large_string(), pa.large_binary()])
@pytest.mark.parametrize("numeric", [False, True])
def test_composite_keys_across_sliced_batches(dtype, numeric):
    long_key = "x" * 65536
    keys = ["", None, "a\0b", "a", long_key, long_key + "1", long_key + "2", ""]
    if pa.types.is_large_binary(dtype):
        keys = [None if k is None else k.encode() for k in keys]
        keys[2] = b"\xffa\0b"
    tags = [1, 1, None, 0, 2, 2, 2, None] if numeric else ["", "", None, "a", "雪", "雪", "雪", None]
    batch = pa.record_batch({
        "k": pa.array([None, *keys], dtype),
        "tag": [None, *tags],
        "v": [None, 5, 4, 1, 3, 7, 2, None, 8],
    }).slice(1)
    table = pa.Table.from_batches([batch, batch.slice(2, 5)])
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        grouped = session.from_arrow(table).group_by("k", "tag").agg(
            qe.count_rows().alias("n"), qe.col("v").sum().alias("total")
        )
        result = pa.table(grouped.collect(memory_limit="16 MiB", max_contexts=2))
        assert Counter(zip(*(col.to_pylist() for col in result.columns))) == Counter(
            zip(keys, tags, [1, 1, 2, 2, 2, 2, 2, 1], [5, 4, 2, 6, 14, 4, None, 8])
        )
        assert runtime.stats()["working_live_bytes"] == 0


def test_computed_text_key_and_nullable_fields_across_radix_handover():
    long_key = "X" * 65537
    batch = pa.record_batch({
        "a": [long_key, "A", "AB", None, "", "a", "a", "a"],
        "b": [None, "b", "", "b", "b", None, "b", "b"],
        "value": ["end", None, "v", "", None, "cd", "z", "a"],
    })
    # Cross the 16,384-group threshold in at least one of two contexts.
    # The same keys then arrive as staged rows, including a key whose
    # length only fits in the offset of the following null field.
    names = [f"item-{i}" for i in range(36_000)]
    other = pa.table({
        "a": names,
        "b": pa.nulls(len(names), pa.string()),
        "value": pa.nulls(len(names), pa.string()),
    })
    table = pa.Table.from_batches([batch, *other.to_batches(max_chunksize=1024), batch.slice(1, 6), batch])
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(table).group_by(qe.col("a").lower().alias("k"), "b").agg(
            qe.col("value").min().alias("first"), qe.count_rows().alias("n")
        )
        result = query.collect(memory_limit="114 MiB", max_contexts=2, profile=True)
        assert any(span["name"] == "GroupBy.RadixBuild" for span in result.profile.spans)
        expected = Counter((name, None, None, 1) for name in names)
        expected.update([
            (long_key.lower(), None, "end", 2), ("a", "b", "a", 8), ("ab", "", "v", 3),
            (None, "b", "", 3), ("", "b", None, 3), ("a", None, "cd", 3),
        ])
        assert Counter(zip(*(col.to_pylist() for col in pa.table(result).columns))) == expected
        assert runtime.stats()["working_live_bytes"] == 0
