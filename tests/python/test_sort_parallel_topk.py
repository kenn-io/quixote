# SPDX-License-Identifier: MIT
"""Behavioral tests for parallel TopK with string payloads when spill is configured."""

import pyarrow as pa
import pytest
import quixote as qe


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


def test_topk_string_payload_tight_budget_preserves_spill_path(tmp_path):
    # Under a tight budget (< 64 MiB), string top-K must still fall back cleanly
    # to the spill-capable serial sort path without OOM or leaks.
    n = 30_000
    table = pa.table({
        "k": pa.array([(i * 2654435761) & 0xFFFF for i in range(n)], pa.int64()),
        "s": pa.array([f"val-{i:06d}-" + ("x" * 64) for i in range(n)], pa.string()),
    })
    spill_dir = tmp_path / "spill"
    spill_dir.mkdir()
    with qe.Runtime(cpu_threads=4, spill_directory=spill_dir) as rt, qe.Session(rt) as s:
        q = s.from_arrow(table).sort("k", "s").limit(10)
        res = pa.table(q.stream(memory_limit="4 MiB", max_contexts=4))
        assert res.num_rows == 10
        assert res["k"].to_pylist() == sorted(table["k"].to_pylist())[:10]
        del res
        stats = rt.stats()
        assert stats["spilled_bytes"] == 0
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
    assert list(spill_dir.iterdir()) == []
