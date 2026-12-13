# SPDX-License-Identifier: MIT
"""String keys shared across Python Arrow ingestion and single-key grouping."""

from collections import Counter

import pyarrow as pa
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
