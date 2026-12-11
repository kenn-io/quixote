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


def test_parallel_variable_key_flush_with_128m_per_context(spill_path):
    # With 256 MiB across 2 contexts (128 MiB per context), parallel_flush is
    # active for computed fixed + direct string keys and parallel_key_bytes is
    # 1 MiB. Each 64-row batch has 4 MiB of combined string keys (> 1 MiB) while
    # every individual key is 64 KiB (< 1 MiB), forcing a parallel spill.
    pad = "a" * (64 * 1024)
    num_batches = 24
    rows_per_batch = 64
    batches = []
    expected_counts = Counter()
    expected_sums = Counter()
    for b in range(num_batches):
        ts = []
        ss = []
        vs = []
        for r in range(rows_per_batch):
            idx = b * rows_per_batch + r
            t = idx % 21
            key_s = f"{idx:06d}:{pad}"
            v = (idx % 13) + 1
            ts.append(t)
            ss.append(key_s)
            vs.append(v)
            expected_counts[(t % 7, key_s)] += 2
            expected_sums[(t % 7, key_s)] += 2 * v
        batches.append(pa.record_batch({
            "t": pa.array(ts, pa.int32()),
            "s": pa.array(ss, pa.string()),
            "v": pa.array(vs, pa.int64()),
        }))
    table = pa.Table.from_batches(batches + batches)

    limit_bytes = 256 << 20
    with qe.Runtime(cpu_threads=2, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = (
            s.from_arrow(table)
            .group_by((qe.col("t") % 7).alias("m"), qe.col("s"))
            .agg(qe.count_rows().alias("c"), qe.col("v").sum().alias("sv"))
        )
        got = Counter()
        with q.stream(memory_limit="256 MiB", max_contexts=2) as stream:
            for batch in stream:
                rb = pa.record_batch(batch)
                for row in zip(
                    rb["m"].to_pylist(),
                    rb["s"].to_pylist(),
                    rb["c"].to_pylist(),
                    rb["sv"].to_pylist(),
                ):
                    got[row] += 1
                del rb, batch
        expected = Counter(
            (k[0], k[1], expected_counts[k], expected_sums[k]) for k in expected_counts
        )
        assert got == expected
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
    # Cancelling a stream mid-output after spilling must exercise concurrent
    # replay publication (limit / contexts >= 4 MiB with multiple level-1
    # partitions fitting the replay window) and leave zero leaked spill files,
    # working bytes, or active reservations.
    n = 80_000
    batches = [
        pa.record_batch({
            "k": pa.array(range(b * n, (b + 1) * n), pa.int64()),
            "v1": pa.array([(i % 7) + 1 for i in range(n)], pa.int64()),
            "v2": pa.array([(i % 13) + 1 for i in range(n)], pa.int64()),
        })
        for b in range(4)
    ]
    table = pa.Table.from_batches(batches)
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(table).group_by("k").agg(
            qe.col("v1").sum().alias("s1"),
            qe.col("v2").sum().alias("s2"),
        )
        # 20 MiB across 4 contexts = 5 MiB/context (>= 4 MiB required for
        # CanParallelPublishReplays), with ~700 KiB/partition on disk so 3
        # level-1 partitions replay and publish concurrently.
        with q.stream(memory_limit="20 MiB", max_contexts=4) as stream:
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
    # Under 256 MiB across 2 contexts (128 MiB/context, parallel_key_bytes = 1 MiB)
    # with parallel multi-batch input, a genuine single key exceeding 1 MiB must
    # fall back to serial flush while completing cleanly within budget.
    big = "x" * (1200 * 1024)
    pad = "a" * (64 * 1024)
    batches = []
    expected_keys = {big: 2}
    for b in range(24):
        keys = [big] if b in (2, 14) else []
        for r in range(64):
            idx = b * 64 + r
            k = f"k-{idx:06d}-{pad}"
            keys.append(k)
            expected_keys[k] = 2
        batches.append(pa.record_batch({"k": pa.array(keys, pa.string())}))
    table = pa.Table.from_batches(batches + [
        pa.record_batch({"k": pa.array([f"k-{b * 64 + r:06d}-{pad}" for r in range(64)], pa.string())})
        for b in range(24)
    ])

    limit_bytes = 256 << 20
    with qe.Runtime(cpu_threads=2, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(table).group_by("k").agg(qe.count_rows().alias("c"))
        got = {}
        with q.stream(memory_limit="256 MiB", max_contexts=2) as stream:
            for batch in stream:
                rb = pa.record_batch(batch)
                for k, c in zip(rb["k"].to_pylist(), rb["c"].to_pylist()):
                    got[k] = c
                del rb, batch
        assert got == expected_keys
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
        assert stats["peak_working_bytes"] <= limit_bytes
    assert list(spill_path.iterdir()) == []


@pytest.mark.parametrize("with_sort", [False, True])
def test_serial_then_parallel_spill_publish_completes(spill_path, with_sort):
    # Six 2 MiB keys push their spilled partitions past the 16 MiB parallel
    # replay threshold (~1.77 MiB/partition), forcing serial SpillStep
    # publication before the remaining small (~32 KiB) partitions publish in
    # parallel via PublishSpillSlice. Both stream() and downstream ORDER BY
    # must receive every group without deadlocking OrderedBatches.
    small_pad = "s" * 32
    large_pad = "H" * (2 * 1024 * 1024)
    heavy = [f"heavy-{i:02d}-{large_pad}" for i in range(6)]
    small = [f"small-{i:06d}-{small_pad}" for i in range(16_000)]
    expected_counts = {k: 2 for k in heavy + small}
    batches = [
        pa.record_batch({
            "k": pa.array(heavy[:3] + small[:8_000], pa.string()),
            "v": pa.array([10] * 3 + [1] * 8_000, pa.int64()),
        }),
        pa.record_batch({
            "k": pa.array(heavy[3:] + small[8_000:], pa.string()),
            "v": pa.array([10] * 3 + [1] * 8_000, pa.int64()),
        }),
    ]
    table = pa.Table.from_batches(batches + batches)

    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(table).group_by("k").agg(qe.count_rows().alias("c"), qe.col("v").sum().alias("sv"))
        if with_sort:
            q = q.sort("sv", "k", descending=[True, False]).limit(20)
            res = pa.table(q.collect(memory_limit="16 MiB", max_contexts=4))
            assert res.num_rows == 20
            got_keys = res["k"].to_pylist()
            assert got_keys[:6] == heavy
            assert res["c"].to_pylist() == [2] * 20
            assert res["sv"].to_pylist()[:6] == [20] * 6
            assert res["sv"].to_pylist()[6:] == [2] * 14
            del res
        else:
            got = {}
            with q.stream(memory_limit="16 MiB", max_contexts=4) as stream:
                for batch in stream:
                    rb = pa.record_batch(batch)
                    for k, c in zip(rb["k"].to_pylist(), rb["c"].to_pylist()):
                        got[k] = c
                    del rb, batch
            assert got == expected_counts
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
        assert stats["peak_working_bytes"] <= 16 << 20
    assert list(spill_path.iterdir()) == []


def test_single_dominant_context_many_aggregates_spills_within_budget(spill_path):
    # One context receives almost all groups alongside 16 fixed-width aggregates
    # while the other contexts stay nearly empty. GroupMemoryPressure must keep
    # full vector-doubling headroom for the dominant context so spilling stays
    # within the 16 MiB working memory budget.
    n = 90_000
    cols = {"k": pa.array(range(n), pa.int64())}
    for j in range(16):
        cols[f"v{j}"] = pa.array([(i + j) % 17 for i in range(n)], pa.int64())
    dominant = pa.record_batch(cols)
    tiny_cols = {"k": pa.array([n + 1], pa.int64())}
    for j in range(16):
        tiny_cols[f"v{j}"] = pa.array([j + 1], pa.int64())
    tiny = pa.record_batch(tiny_cols)
    # 1 dominant batch + 3 tiny batches across 4 contexts.
    table = pa.Table.from_batches([dominant, tiny, tiny, tiny])

    aggs = [qe.col(f"v{j}").sum().alias(f"s{j}") for j in range(16)]
    limit_bytes = 16 << 20
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(table).group_by("k").agg(*aggs)
        row_count = 0
        check_rows = {}
        with q.stream(memory_limit="16 MiB", max_contexts=4) as stream:
            for batch in stream:
                rb = pa.record_batch(batch)
                ks = rb["k"].to_pylist()
                row_count += len(ks)
                for pos, k in enumerate(ks):
                    if k in (0, 12345, n - 1, n + 1):
                        check_rows[k] = [rb[f"s{j}"][pos].as_py() for j in range(16)]
                del rb, batch
        assert row_count == n + 1
        assert check_rows[0] == [j % 17 for j in range(16)]
        assert check_rows[12345] == [(12345 + j) % 17 for j in range(16)]
        assert check_rows[n - 1] == [(n - 1 + j) % 17 for j in range(16)]
        assert check_rows[n + 1] == [3 * (j + 1) for j in range(16)]
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
        assert stats["peak_working_bytes"] <= limit_bytes
    assert list(spill_path.iterdir()) == []


@pytest.mark.parametrize(
    "rows_per_batch,num_aggs,limit",
    [
        # Serial merge candidate (to_merge < 32,768) with 16 wide aggregates and
        # composite (int64, string) keys across 4 balanced workers: finishes
        # input under ~42% of budget, then PrepareMerge must spill rather than
        # overflow during capacity doubling.
        (2_600, 16, "18 MiB"),
        # Parallel merge candidate (to_merge >= 32,768) with 4 wide aggregates
        # and composite (int64, string) keys across 4 balanced workers: finishes
        # input below pressure (~11 MiB / 32 MiB), then PrepareMerge must spill
        # rather than overflow destination capacity + overlapping growth.
        (11_000, 4, "32 MiB"),
    ],
)
def test_balanced_workers_wide_aggregates_prepare_merge_within_budget(
    spill_path, rows_per_batch, num_aggs, limit
):
    # Balanced workers can finish input below the per-worker spill threshold
    # while holding ~35-40% of the budget in wide aggregate rows. PrepareMerge
    # must account for power-of-2 capacity rounding and overlapping doubling
    # allocations, spilling when the merge peak would exceed free headroom.
    batches = []
    for b in range(4):
        base = b * rows_per_batch
        cols = {
            "k": pa.array(range(base, base + rows_per_batch), pa.int64()),
            "s": pa.array([f"grp-{base + i:06d}-" + ("z" * 48) for i in range(rows_per_batch)], pa.string()),
        }
        for j in range(num_aggs):
            cols[f"v{j}"] = pa.array([((base + i + j) % 19) + 1 for i in range(rows_per_batch)], pa.int64())
        batches.append(pa.record_batch(cols))
    table = pa.Table.from_batches(batches)

    aggs = [qe.col(f"v{j}").sum().alias(f"s{j}") for j in range(num_aggs)]
    total_expected = 4 * rows_per_batch
    limit_bytes = int(limit.split()[0]) * (1 << 20)
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(table).group_by("k", "s").agg(*aggs)
        row_count = 0
        samples = {}
        sample_keys = {0, rows_per_batch, total_expected - 1}
        with q.stream(memory_limit=limit, max_contexts=4) as stream:
            for batch in stream:
                rb = pa.record_batch(batch)
                ks = rb["k"].to_pylist()
                row_count += len(ks)
                for pos, k in enumerate(ks):
                    if k in sample_keys:
                        samples[k] = (
                            rb["s"][pos].as_py(),
                            [rb[f"s{j}"][pos].as_py() for j in range(num_aggs)],
                        )
                del rb, batch
        assert row_count == total_expected
        for k in sample_keys:
            assert samples[k] == (
                f"grp-{k:06d}-" + ("z" * 48),
                [((k + j) % 19) + 1 for j in range(num_aggs)],
            )
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
        assert stats["peak_working_bytes"] <= limit_bytes
    assert list(spill_path.iterdir()) == []
