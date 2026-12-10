# SPDX-License-Identifier: MIT
"""Behavioral tests for parallel GROUP BY spill, adaptive replay and publish."""

from collections import Counter
import pyarrow as pa
import pytest
import quixote as qe


@pytest.fixture
def spill_path(tmp_path):
    path = tmp_path / "spill"
    path.mkdir()
    return path.resolve()


def _rows(table):
    return Counter(zip(*(table[name].to_pylist() for name in table.column_names)))


@pytest.mark.parametrize("limit", ["8 MiB", "16 MiB"])
def test_spilled_computed_fixed_and_string_keys(spill_path, limit):
    # Mix a computed fixed-width key with a direct string key and fixed-width
    # aggregates (the Q18 / Q34 shape) across multiple contexts.
    n = 45_000
    base = pa.record_batch({
        "t": pa.array([i % 60 for i in range(n)], pa.int32()),
        "s": pa.array([f"url/{i % 15000:05d}/path/{i % 13}" for i in range(n)], pa.string()),
        "v": pa.array([(i % 11) + 1 for i in range(n)], pa.int64()),
    })
    table = pa.Table.from_batches([base, base])

    expected_counts = Counter()
    expected_sums = Counter()
    for i in range(n):
        key = ((i % 60) % 7, f"url/{i % 15000:05d}/path/{i % 13}")
        expected_counts[key] += 2
        expected_sums[key] += 2 * ((i % 11) + 1)
    expected = Counter(
        (k[0], k[1], expected_counts[k], expected_sums[k]) for k in expected_counts
    )

    limit_bytes = int(limit.split()[0]) * (1 << 20)
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = (
            s.from_arrow(table)
            .group_by((qe.col("t") % 7).alias("m"), qe.col("s"))
            .agg(qe.count_rows().alias("c"), qe.col("v").sum().alias("sv"))
        )
        result = q.collect(memory_limit=limit, max_contexts=4)
        actual = pa.table(result)
        assert _rows(actual) == expected
        del result, actual
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
        assert stats["peak_working_bytes"] <= limit_bytes
    assert list(spill_path.iterdir()) == []


@pytest.mark.parametrize("limit", ["4 MiB", "16 MiB"])
def test_parallel_replay_adapts_and_feeds_topk(spill_path, limit):
    # High-cardinality composite fixed keys feeding GROUP BY -> ORDER BY DESC LIMIT 10
    # across tight and moderate budgets to exercise parallel replay, adaptive width
    # backoff, and multi-batch publish into downstream TopK.
    n = 90_000
    keys_a = pa.array([(i * 2654435761) & 0xFFFFFFFF for i in range(n)], pa.int64())
    keys_b = pa.array([i % 997 for i in range(n)], pa.int32())
    vals = pa.array([i % 5 for i in range(n)], pa.int64())
    # Repeat a handful of heavy keys so the top-10 ordering is uniquely determined.
    heavy_a = pa.array([1000 + j for j in range(12) for _ in range(20 - j)], pa.int64())
    heavy_b = pa.array([j for j in range(12) for _ in range(20 - j)], pa.int32())
    heavy_v = pa.array([3 for j in range(12) for _ in range(20 - j)], pa.int64())
    batches = [
        pa.record_batch({"a": keys_a, "b": keys_b, "v": vals}),
        pa.record_batch({"a": keys_a, "b": keys_b, "v": vals}),
        pa.record_batch({"a": heavy_a, "b": heavy_b, "v": heavy_v}),
    ]
    table = pa.Table.from_batches(batches)
    expected = [(1000 + j, j, 20 - j, 3 * (20 - j)) for j in range(10)]

    limit_bytes = int(limit.split()[0]) * (1 << 20)
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = (
            s.from_arrow(table)
            .group_by("a", "b")
            .agg(qe.count_rows().alias("c"), qe.col("v").sum().alias("sv"))
            .sort("c", "a", descending=[True, False])
            .limit(10)
        )
        result = pa.table(q.collect(memory_limit=limit, max_contexts=4))
        got = list(zip(
            result["a"].to_pylist(),
            result["b"].to_pylist(),
            result["c"].to_pylist(),
            result["sv"].to_pylist(),
        ))
        assert got == expected
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
        assert stats["peak_working_bytes"] <= limit_bytes
    assert list(spill_path.iterdir()) == []


def test_parallel_publish_cancellation_releases_spill_and_memory(spill_path):
    # Cancelling a stream mid-output after spilling must drain all readers and
    # leave zero leaked spill files or working bytes.
    n = 80_000
    batch = pa.record_batch({
        "k": pa.array(range(n), pa.int64()),
        "v": pa.array([i % 7 for i in range(n)], pa.int64()),
    })
    table = pa.Table.from_batches([batch, batch])
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(table).group_by("k").agg(qe.col("v").sum().alias("sv"))
        with q.stream(memory_limit="16 MiB", max_contexts=4) as stream:
            first = next(stream)
            assert first.num_rows > 0
            s.cancel()
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
    assert list(spill_path.iterdir()) == []


def test_oversized_single_string_key_still_spills_safely(spill_path):
    # A genuine single oversized key must still fall back to safe flush while
    # normal-length string keys in larger morsels keep parallel flush enabled.
    big = "x" * (256 * 1024)
    small = [f"key-{i:06d}-" + ("a" * 80) for i in range(20_000)]
    b1 = pa.record_batch({"k": pa.array([big] + small, pa.string())})
    b2 = pa.record_batch({"k": pa.array([big] + small[:5000], pa.string())})
    table = pa.Table.from_batches([b1, b2])

    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(table).group_by("k").agg(qe.count_rows().alias("c"))
        result = pa.table(q.collect(memory_limit="8 MiB", max_contexts=4))
        got = dict(zip(result["k"].to_pylist(), result["c"].to_pylist()))
        assert got[big] == 2
        assert got[small[0]] == 2
        assert got[small[19_999]] == 1
        assert len(got) == 20_001
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
    assert list(spill_path.iterdir()) == []
