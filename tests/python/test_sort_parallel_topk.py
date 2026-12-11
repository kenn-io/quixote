# SPDX-License-Identifier: MIT
"""Behavioral tests for parallel TopK with string payloads when spill is configured."""

import os
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe

requires_parquet = pytest.mark.skipif(
    not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet support"
)


@pytest.mark.parametrize("mode", ["collect", "stream"])
@pytest.mark.parametrize("order", [
    [("t", False)],
    [("s", False)],
    [("t", False), ("s", False)],
    [("t", True), ("s", True)],
])
def test_parallel_topk_string_payload_with_spill_configured(tmp_path, mode, order):
    # Exercises Q24/Q25/Q26 shapes: small LIMIT with string payloads on a
    # multi-threaded runtime with spill_directory enabled and ample budget.
    n = 40_000
    times = [(i * 104729) % 5000 for i in range(n)]
    phrases = [
        "" if i % 17 == 0 else f"phrase-{(i * 7919) % 10000:05d}-{'é' if i % 5 == 0 else 'a'}"
        for i in range(n)
    ]
    table = pa.table({
        "t": pa.array(times, pa.int64()),
        "s": pa.array(phrases, pa.string()),
    })
    # Build batches of varying sizes so all workers process multiple batches.
    batches = pa.Table.from_batches(table.to_batches(max_chunksize=1024))

    rows = [(times[i], phrases[i], i) for i in range(n) if phrases[i] != ""]
    for col, desc in reversed(order):
        idx = 0 if col == "t" else 1
        rows.sort(key=lambda r: r[idx], reverse=desc)
    expected_t = [r[0] for r in rows[:10]]
    expected_s = [r[1] for r in rows[:10]]

    spill_dir = tmp_path / "spill"
    spill_dir.mkdir()
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_dir) as rt, qe.Session(rt) as s:
        q = (
            s.from_arrow(batches)
            .filter(qe.col("s") != "")
            .sort(*[c for c, _ in order], descending=[d for _, d in order])
            .limit(10)
        )
        if mode == "collect":
            res = pa.table(q.collect(memory_limit="128 MiB", max_contexts=4))
        else:
            res = pa.table(q.stream(memory_limit="128 MiB", max_contexts=4))

        if len(order) == 2:
            assert res["t"].to_pylist() == expected_t
            assert res["s"].to_pylist() == expected_s
        elif order[0][0] == "t":
            assert res["t"].to_pylist() == expected_t
            assert all(p != "" for p in res["s"].to_pylist())
        else:
            assert res["s"].to_pylist() == expected_s

        del res
        stats = rt.stats()
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
    assert list(spill_dir.iterdir()) == []


def _write_wide_string_parquet(path, num_batches: int, rows_per_batch: int, pad_bytes: int):
    """Write a Parquet file whose decoded batches carry budget-charged wide strings."""
    pad = "x" * pad_bytes
    schema = pa.schema([("k", pa.int64()), ("tag", pa.int64()), ("s", pa.string())])
    expected_rows = []
    with pq.ParquetWriter(path, schema, compression="zstd") as writer:
        for b in range(num_batches):
            keys = []
            tags = []
            strings = []
            for r in range(rows_per_batch):
                idx = b * rows_per_batch + r
                # Duplicate keys across batches exercise tie ordering alongside wide strings.
                key = (idx * 37) % 41
                keys.append(key)
                tags.append(idx)
                strings.append(f"{key:04d}:{idx:06d}:{pad}")
                expected_rows.append((key, idx))
            batch_table = pa.table(
                {
                    "k": pa.array(keys, pa.int64()),
                    "tag": pa.array(tags, pa.int64()),
                    "s": pa.array(strings, pa.string()),
                },
                schema=schema,
            )
            writer.write_table(batch_table, row_group_size=rows_per_batch)
    expected_rows.sort(key=lambda row: (-row[0], row[1]))
    return expected_rows


@requires_parquet
def test_topk_string_payload_tight_budget_preserves_spill_path(tmp_path):
    # Under a budget between 16 and 64 MiB with budget-charged wide strings,
    # string top-K must stay on the spill-capable serial sort path, spill to
    # disk, stream exact results even when output > working budget, and clean up.
    pad_bytes = 256 * 1024
    parquet_path = tmp_path / "wide_tight.parquet"
    expected_all = _write_wide_string_parquet(parquet_path, num_batches=48, rows_per_batch=4, pad_bytes=pad_bytes)
    limit = 120  # ~30 MiB output > 24 MiB budget

    spill_dir = tmp_path / "spill"
    spill_dir.mkdir()
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_dir) as rt, qe.Session(rt) as s:
        q = s.scan_parquet(parquet_path).sort("k", "tag", descending=[True, False]).limit(limit)
        got = []
        with q.stream(memory_limit="24 MiB", max_contexts=4) as reader:
            for batch in reader:
                rb = pa.record_batch(batch)
                ks = rb["k"].to_pylist()
                tags = rb["tag"].to_pylist()
                ss = rb["s"].to_pylist()
                for k, tag, val in zip(ks, tags, ss):
                    assert val.startswith(f"{k:04d}:{tag:06d}:")
                    assert len(val) == len(f"{k:04d}:{tag:06d}:") + pad_bytes
                    got.append((k, tag))
                del rb, batch
        assert got == expected_all[:limit]
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
    assert list(spill_dir.iterdir()) == []


@requires_parquet
@pytest.mark.parametrize("mode", ["collect", "stream"])
def test_parallel_topk_wide_charged_strings_spill_transition(tmp_path, mode):
    # Under a 64 MiB budget with spill configured and k <= 1024, MakeSortPipeline
    # starts ParallelTopKState. When budget-charged wide strings outgrow working
    # memory (both collect with 36 MiB output > copy headroom, and stream with
    # 72 MiB output > entire 64 MiB budget), it must transition to spill-capable
    # SortState, preserve all winners and remaining input, and clean up spill files.
    pad_bytes = 512 * 1024
    parquet_path = tmp_path / f"wide_64m_{mode}.parquet"
    expected_all = _write_wide_string_parquet(parquet_path, num_batches=48, rows_per_batch=4, pad_bytes=pad_bytes)
    limit = 72 if mode == "collect" else 144  # 36 MiB (collect) / 72 MiB (stream)

    spill_dir = tmp_path / "spill"
    spill_dir.mkdir()
    with qe.Runtime(cpu_threads=4, io_threads=2, spill_directory=spill_dir) as rt, qe.Session(rt) as s:
        q = s.scan_parquet(parquet_path).sort("k", "tag", descending=[True, False]).limit(limit)
        got = []
        if mode == "collect":
            res = pa.table(q.collect(memory_limit="64 MiB", max_contexts=4))
            for k, tag, val in zip(res["k"].to_pylist(), res["tag"].to_pylist(), res["s"].to_pylist()):
                assert val.startswith(f"{k:04d}:{tag:06d}:")
                assert len(val) == len(f"{k:04d}:{tag:06d}:") + pad_bytes
                got.append((k, tag))
            del res
        else:
            with q.stream(memory_limit="64 MiB", max_contexts=4) as reader:
                for batch in reader:
                    rb = pa.record_batch(batch)
                    for k, tag, val in zip(rb["k"].to_pylist(), rb["tag"].to_pylist(), rb["s"].to_pylist()):
                        assert val.startswith(f"{k:04d}:{tag:06d}:")
                        assert len(val) == len(f"{k:04d}:{tag:06d}:") + pad_bytes
                        got.append((k, tag))
                    del rb, batch
        assert got == expected_all[:limit]
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
    assert list(spill_dir.iterdir()) == []
