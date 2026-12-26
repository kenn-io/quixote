# SPDX-License-Identifier: MIT
"""Counting rows by an integer key, whatever sizes the batches have.

Keys in a narrow range are counted in arrays, and others in a hash table. Each thread chooses by the first
batches that it gets, and small ones say little about the range.
"""

import random
from collections import Counter

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def batches(r, rows, sizes):
    out, at = [], 0
    while at < rows:
        size = min(rows - at, r.choice(sizes))
        out.append((at, size))
        at += size
    return out


@pytest.mark.parametrize("contexts", [1, 3, 20])
@pytest.mark.parametrize("seed", range(12))
def test_counts_do_not_depend_on_the_sizes_of_the_batches(seed, contexts):
    r = random.Random(seed)
    rows = 60_000
    low = r.choice([0, 5_000, -400_000, 1 << 33])
    width = r.choice([3_000, 300_000, 1_500_000])
    keys = [low + int(r.random() ** 2 * width) for _ in range(rows)]
    if seed % 4 == 3:
        keys[r.randrange(rows)] = low + 40 * width  # Outside the range of all others.
    values = [None if r.random() < 0.3 else 1 for _ in range(rows)]
    if seed % 6 == 5:
        keys[r.randrange(rows)] = None
    key = pa.int64() if low + 40 * width >= 1 << 31 else r.choice([pa.int64(), pa.int32()])
    table = pa.table({"k": pa.array(keys, key), "v": pa.array(values, pa.int8())})
    sizes = r.choice([[1, 20, 60], [1, 60, 9_000], [60, 9_000, 9_000, 9_000]])
    chunks = pa.Table.from_batches([table.slice(at, n).to_batches()[0] for at, n in batches(r, rows, sizes)])
    with make_runtime(cpu_threads=contexts, memory_limit="1 GiB") as runtime, qe.Session(runtime) as session:
        session.register("t", chunks)
        for what, expected in [
            ("count(*)", Counter(keys)),
            ("count(v)", {**dict.fromkeys(keys, 0), **Counter(k for k, v in zip(keys, values) if v)}),
        ]:
            out = pa.table(session.sql(f"SELECT k, {what} AS c FROM t GROUP BY k").collect(max_contexts=contexts))
            assert out.num_rows == len(expected)
            assert dict(zip(out["k"].to_pylist(), out["c"].to_pylist())) == expected
        out = pa.table(session.sql("SELECT DISTINCT k FROM t").collect(max_contexts=contexts))
        assert out.num_rows == len(set(keys))
        assert set(out["k"].to_pylist()) == set(keys)


def test_a_thread_with_only_small_batches_does_not_cost_the_others_their_arrays():
    # One batch is large enough for arrays, whichever thread gets it, and the others are not. The arrays give the
    # keys in order, a hash table does not.
    r = random.Random(1)
    keys = [r.randrange(1_500_000) for _ in range(50_000)]
    chunks = [pa.array(keys[at : at + 60], pa.int64()) for at in range(0, 3_000, 60)]
    chunks.insert(25, pa.array(keys[3_000:], pa.int64()))
    with make_runtime(cpu_threads=3, memory_limit="1 GiB") as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"k": pa.chunked_array(chunks)}))
        out = pa.table(session.sql("SELECT k, count(*) AS c FROM t GROUP BY k").collect(max_contexts=3))
    assert list(zip(out["k"].to_pylist(), out["c"].to_pylist())) == sorted(Counter(keys).items())
