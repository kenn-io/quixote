# SPDX-License-Identifier: MIT
"""Behavioral tests for parallel GROUP BY spill, adaptive replay and publish."""

from collections import Counter
from decimal import Decimal
import os
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe

requires_parquet = pytest.mark.skipif(
    not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet support"
)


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


@pytest.mark.parametrize("spills", [True, False])
@pytest.mark.parametrize("threads", [1, 2, 4])
@pytest.mark.parametrize("shape,n", [("key", 100_000), ("any value", 100_000), ("last of many keys", 40_000)])
def test_groups_that_share_long_strings(spill_path, shape, n, threads, spills):
    # The table stores each of the four strings once. Written out for every
    # group they take 80 or 200 MB: when a context hands its groups to the
    # partitions, and in the result. One batch of 32,768 groups with its strings
    # takes 62 MiB, which does not fit beside the table. With 4 threads the
    # table, the staged rows and the queues take less than 40 MiB.
    size = 2000
    strings = [chr(ord("a") + i) * size for i in range(4)]
    table = pa.table({"k": pa.array(range(n), pa.int64()),
                      "s": pa.array([strings[i % 4] for i in range(n)], pa.large_string()),
                      "empty": pa.array([""] * n)})
    table = pa.Table.from_batches(table.to_batches(max_chunksize=1000))
    directory = {"spill_directory": spill_path} if spills else {}
    with qe.Runtime(cpu_threads=threads, io_threads=2, **directory) as rt, qe.Session(rt) as s:
        source, s_ = s.from_arrow(table), qe.col("s")
        if shape == "any value":
            query = source.group_by("k").agg(s_.any_value().alias("s"), qe.count_rows().alias("c"))
        else:
            empty = [qe.col("empty").alias(f"e{i}") for i in range(16 if shape != "key" else 0)]
            query = source.group_by("k", *empty, "s").agg(qe.count_rows().alias("c"))
        seen = []
        for batch in query.stream(memory_limit="64 MiB"):
            batch = pa.record_batch(batch)
            seen += zip(batch["k"].to_pylist(), batch["c"].to_pylist())
            assert all(text == strings[k % 4] for k, text in zip(batch["k"].to_pylist(), batch["s"].to_pylist()))
        assert rt.stats()["working_live_bytes"] == 0
    assert sorted(seen) == [(k, 1) for k in range(n)]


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
        # 16 wide aggregates and composite (int64, string) keys across 4 workers:
        # 8 MiB is below both the in-memory footprint and the input-pressure
        # floor regardless of vector growth factor or worker skew.
        (2_600, 16, "8 MiB"),
        # 4 wide aggregates and composite (int64, string) keys across 4 workers:
        # 16 MiB is below both the in-memory footprint and the input-pressure
        # floor regardless of vector growth factor or worker skew.
        (11_000, 4, "16 MiB"),
    ],
)
def test_balanced_workers_wide_aggregates_spill_within_budget(
    spill_path, rows_per_batch, num_aggs, limit
):
    # Four workers grouping composite (int64, string) keys with wide aggregate
    # payloads must spill and replay cleanly within tight budgets without
    # exceeding peak working memory or leaking spill state. Deterministic
    # PrepareMerge headroom spill checks live in tests/native/spill_test.cc.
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


def test_parallel_spill_publish_retries_large_variable_payloads(spill_path):
    # Under 20 MiB across 4 contexts (5 MiB/context >= 4 MiB for
    # CanParallelPublishReplays), spilled partitions holding wide string/binary
    # keys and 64 KiB string ANY_VALUE payloads must emit every group cleanly
    # (retrying smaller output slices on ResourceLimit and preserving declared
    # 32-bit string/binary types) without exceeding budget.
    num_groups = 320
    str_pad = "p" * (64 * 1024)
    bin_pad = b"\x01\x02" * 512
    batches = []
    expected = {}
    for b in range(4):
        ks, bks, vals = [], [], []
        for i in range(b, num_groups, 4):
            k = f"key-{i:04d}"
            bk = f"bin-{i:04d}-".encode("ascii") + bin_pad
            val = f"val-{i:04d}-{str_pad}"
            ks.append(k)
            bks.append(bk)
            vals.append(val)
            expected[(k, bk)] = (2, val)
        batches.append(pa.record_batch({
            "k": pa.array(ks, pa.string()),
            "bk": pa.array(bks, pa.binary()),
            "v": pa.array(vals, pa.string()),
        }))
    table = pa.Table.from_batches(batches + batches)

    limit_bytes = 20 << 20
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = (
            s.from_arrow(table)
            .group_by("k", "bk")
            .agg(qe.count_rows().alias("c"), qe.col("v").any_value().alias("av"))
        )
        got = {}
        seen_types = None
        with q.stream(memory_limit="20 MiB", max_contexts=4) as stream:
            for batch in stream:
                rb = pa.record_batch(batch)
                if seen_types is None:
                    seen_types = {field.name: field.type for field in rb.schema}
                for k, bk, c, av in zip(
                    rb["k"].to_pylist(),
                    rb["bk"].to_pylist(),
                    rb["c"].to_pylist(),
                    rb["av"].to_pylist(),
                ):
                    got[(k, bk)] = (c, av)
                del rb, batch
        assert seen_types["k"] == pa.string()
        assert seen_types["bk"] == pa.binary()
        assert seen_types["av"] == pa.string()
        assert got == expected
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
        assert stats["peak_working_bytes"] <= limit_bytes
    assert list(spill_path.iterdir()) == []


@requires_parquet
def test_interleaved_filtered_compact_decimal_sums_spill_within_budget(tmp_path, spill_path):
    # Four workers read sorted, interleaved narrow-decimal runs with a HAVING
    # filter on SUM(v). Compact sum states bypass ordered-output shortcuts due
    # to interleaving, so PrepareMerge must include ExpandOrderedSums() memory
    # in its headroom check and spill intact compact states within budget.
    rows_per_rg = 60_000
    n_rgs = 4
    path = tmp_path / "interleaved_narrow_dec.parquet"
    schema = pa.schema([("k", pa.int32()), ("v", pa.decimal128(12, 0))])
    with pq.ParquetWriter(
        path, schema, compression="zstd", use_dictionary=False, store_decimal_as_integer=True
    ) as writer:
        for b in range(n_rgs):
            ks = [b + n_rgs * i for i in range(rows_per_rg)]
            vs = [(k % 5) - 1 for k in ks]
            writer.write_table(
                pa.table({"k": pa.array(ks, pa.int32()), "v": pa.array(vs, pa.decimal128(12, 0))}),
                row_group_size=rows_per_rg,
            )

    total_keys = rows_per_rg * n_rgs
    expected_passing = sum(1 for k in range(total_keys) if (k % 5) - 1 > 0)
    limit_bytes = 24 << 20
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = (
            s.scan_parquet(path)
            .group_by("k")
            .agg(qe.col("v").sum().alias("s"))
            .filter(qe.col("s") > Decimal(0))
        )
        row_count = 0
        samples = {}
        sample_keys = {2, 3, 4, total_keys - 1}
        with q.stream(memory_limit="24 MiB", max_contexts=4) as stream:
            for batch in stream:
                rb = pa.record_batch(batch)
                ks = rb["k"].to_pylist()
                ss = rb["s"].to_pylist()
                row_count += len(ks)
                for k, sv in zip(ks, ss):
                    assert sv > Decimal(0)
                    if k in sample_keys:
                        samples[k] = sv
                del rb, batch
        assert row_count == expected_passing
        for k in sample_keys:
            if (k % 5) - 1 > 0:
                assert samples[k] == Decimal((k % 5) - 1)
            else:
                assert k not in samples
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
        assert stats["peak_working_bytes"] <= limit_bytes
    assert list(spill_path.iterdir()) == []


def test_even_workers_wide_fixed_aggregates_double_and_spill_safely(spill_path):
    # Four evenly loaded workers with 16 fixed-width aggregates cross power-of-2
    # vector doubling boundaries together; GroupMemoryPressure must leave enough
    # headroom for concurrent doubling without hitting ResourceLimitError.
    rows_per_batch = 10_000
    num_aggs = 16
    batches = []
    for b in range(4):
        base = b * rows_per_batch
        cols = {"k": pa.array(range(base, base + rows_per_batch), pa.int64())}
        for j in range(num_aggs):
            cols[f"v{j}"] = pa.array([((base + i + j) % 23) + 1 for i in range(rows_per_batch)], pa.int64())
        batches.append(pa.record_batch(cols))
    table = pa.Table.from_batches(batches)

    aggs = [qe.col(f"v{j}").sum().alias(f"s{j}") for j in range(num_aggs)]
    limit_bytes = 16 << 20
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(table).group_by("k").agg(*aggs)
        row_count = 0
        samples = {}
        sample_keys = {0, rows_per_batch, 4 * rows_per_batch - 1}
        with q.stream(memory_limit="16 MiB", max_contexts=4) as stream:
            for batch in stream:
                rb = pa.record_batch(batch)
                ks = rb["k"].to_pylist()
                row_count += len(ks)
                for pos, k in enumerate(ks):
                    if k in sample_keys:
                        samples[k] = [rb[f"s{j}"][pos].as_py() for j in range(num_aggs)]
                del rb, batch
        assert row_count == 4 * rows_per_batch
        for k in sample_keys:
            assert samples[k] == [((k + j) % 23) + 1 for j in range(num_aggs)]
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
        assert stats["peak_working_bytes"] <= limit_bytes
    assert list(spill_path.iterdir()) == []
