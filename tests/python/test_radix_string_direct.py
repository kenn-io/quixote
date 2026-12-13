# SPDX-License-Identifier: MIT
"""String keys shared by worker partials, staged rows and spill frames."""

import os
from collections import Counter

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


# Both keys hash to 0x625f88106313f238 with 64-bit libstdc++.
FIRST = "ordinarykeys-123"
SECOND = "EFjLVIcoc!/)/r{8"


def test_colliding_text_with_numeric_key():
    table = pa.table({"s": [FIRST, SECOND, FIRST, SECOND, FIRST, SECOND],
                      "n": [1, 1, None, 2, 1, None]})
    with make_runtime() as rt, qe.Session(rt) as session:
        grouped = session.from_arrow(table).group_by("s", "n").agg(qe.count_rows().alias("rows"))
        result = pa.table(grouped.collect())
        assert Counter(zip(*(c.to_pylist() for c in result.columns))) == Counter([
            (FIRST, 1, 2), (FIRST, None, 1), (SECOND, 1, 1), (SECOND, 2, 1), (SECOND, None, 1),
        ])


def test_single_text_key_large_string_aggregates():
    keys = [FIRST] + [f"item-{i}" for i in range(64)]
    late = [SECOND, "", None, "late-11", "a\0b", "a", "x" * 65537, "x" * ((1 << 20) + 1)]
    batches = []
    for names, value, text in [(keys, -2, "z"), (late, 20, "b"), (keys + late, None, None),
                               (keys + late, 4, "a")]:
        table = pa.table({
            "k": pa.array(names, pa.large_string()),
            "v": pa.array([value] * len(names), pa.int64()),
            "s": pa.array([text] * len(names), pa.string()),
            "tag": ["" if k is None else f"tag-{len(k)}" for k in names],
        })
        batches.extend(table.to_batches(max_chunksize=16))

    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
        v = qe.col("v")
        query = session.from_arrow(pa.Table.from_batches(batches)).group_by("k").agg(
            qe.count_rows().alias("rows"), v.count().alias("n"), v.sum().alias("total"),
            v.avg().alias("mean"), v.min().alias("lo"), v.max().alias("hi"),
            qe.col("s").min().alias("first"), qe.col("s").max().alias("last"),
            qe.col("tag").any_value().alias("tag"))
        result = pa.table(query.collect(max_contexts=2))
        expected = Counter((k, 3, 2, 2, 1, -2, 4, "a", "z", f"tag-{len(k)}") for k in keys)
        expected.update((k, 3, 2, 24, 12, 4, 20, "a", "b", "" if k is None else f"tag-{len(k)}")
                        for k in late)
        assert Counter(zip(*(column.to_pylist() for column in result.columns))) == expected
        stats = rt.stats()
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == stats["spilled_bytes"] == 0


@pytest.mark.skipif(
    not os.environ.get("QUIXOTE_TEST_LARGE_GROUP_SPILL"),
    reason="opt-in default-threshold stress check; small-threshold handover/spill runs in grouping_partition_inputs",
)
@pytest.mark.parametrize("spill", [False, True])
def test_partitioned_text_aggregates(tmp_path, spill):
    # Two contexts cross the tight-budget handover threshold during the first
    # pass. New keys, including NULL, arrive after the workers have handed off.
    keys = [FIRST] + [f"item-{i}" for i in range(70_000 if spill else 36_000)]
    # On 64-bit libstdc++, "late-11" and NULL enter the same partition.
    late = [SECOND, "", None, "late-11", "a\0b", "a"]
    if not spill:
        late += ["x" * 65537, "x" * ((1 << 20) + 1)]
    batches = []
    for names, value, text in [(keys, -2, "z"), (late, 20, "b"), (keys + late, None, None),
                               (keys + late, 4, "a")]:
        table = pa.table({
            "k": pa.array(names, pa.large_string()),
            "v": pa.array([value] * len(names), pa.int64()),
            "s": pa.array([text] * len(names), pa.string()),
            "tag": ["" if k is None else f"tag-{len(k)}" for k in names],
        })
        batches.extend(table.to_batches(max_chunksize=2048))

    with make_runtime(cpu_threads=2, spill_directory=tmp_path if spill else None) as rt, qe.Session(rt) as session:
        v = qe.col("v")
        query = session.from_arrow(pa.Table.from_batches(batches)).group_by("k").agg(
            qe.count_rows().alias("rows"), v.count().alias("n"), v.sum().alias("total"),
            v.avg().alias("mean"), v.min().alias("lo"), v.max().alias("hi"),
            qe.col("s").min().alias("first"), qe.col("s").max().alias("last"),
            qe.col("tag").any_value().alias("tag"))
        stream = query.stream(memory_limit="112 MiB" if spill else "120 MiB", max_contexts=2, profile=True)
        result = pa.table(stream)
        assert any(span["name"] == "GroupBy.RadixBuild" for span in stream.profile.spans)
        expected = Counter((k, 3, 2, 2, 1, -2, 4, "a", "z", f"tag-{len(k)}") for k in keys)
        expected.update((k, 3, 2, 24, 12, 4, 20, "a", "b", "" if k is None else f"tag-{len(k)}")
                        for k in late)
        assert Counter(zip(*(column.to_pylist() for column in result.columns))) == expected
        stats = rt.stats()
        assert (stats["total_spilled_bytes"] > 0) == spill
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == stats["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())
