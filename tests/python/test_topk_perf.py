# SPDX-License-Identifier: MIT
"""Top-K cutoffs, stable ties and payload ownership through SQL."""

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


def _register_source(session, name, table, workers, *, max_chunksize=None):
    # Small tables run on one context; Arrow streams keep parallel Top-K active.
    if workers > 1:
        batches = table.to_batches(max_chunksize=max_chunksize)
        session.register(name, session.from_arrow(pa.RecordBatchReader.from_batches(table.schema, batches)))
    else:
        session.register(name, table)


def _has_parallel_merge(result):
    return any(span["name"] == "TopK.Merge" for span in result.profile.spans)


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string()])
@pytest.mark.parametrize("order, expected", [
    ("ASC NULLS LAST", [8, 9, 11, 4]),
    ("ASC NULLS FIRST", [7, 5, 8, 9]),
    ("DESC NULLS LAST", [0, 1, 4, 6]),
    ("DESC NULLS FIRST", [7, 3, 0, 1]),
])
def test_string_cutoff_in_sliced_batch(workers, dtype, order, expected):
    prefix = "shared" * 30
    keys = ["z", prefix + "b", None, "é", prefix + "a", "", prefix + "a",
            None, "", "\0", prefix + "a", prefix]
    table = pa.table({"k": pa.array(["skip", *keys], dtype), "id": range(-1, 12)}).slice(1)
    with make_runtime(cpu_threads=workers) as rt, qe.Session(rt) as session:
        _register_source(session, "t", table, workers)
        query = session.sql(f"SELECT id FROM t ORDER BY k {order} LIMIT 4 OFFSET 1")
        result = query.collect(max_contexts=workers, profile=True)
        assert _has_parallel_merge(result) == (workers > 1)
        assert pa.table(result)["id"].to_pylist() == expected


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("dtype", [pa.binary(), pa.large_binary()])
def test_binary_cutoff_uses_unsigned_bytes_then_secondary_key(workers, dtype):
    keys = [b"\xff", b"\x80", b"\xff", None, b"\xff", b"\x7f", b"\xff", b"\xff"]
    table = pa.table({
        "k": pa.array(keys, dtype),
        "score": [9, 0, 7, 0, 1, 0, 7, 5],
        "id": range(len(keys)),
    })
    with make_runtime(cpu_threads=workers) as rt, qe.Session(rt) as session:
        _register_source(session, "t", table, workers, max_chunksize=4)
        query = session.sql("SELECT id FROM t ORDER BY k DESC NULLS LAST, score LIMIT 2 OFFSET 1")
        result = query.collect(max_contexts=workers, profile=True)
        assert _has_parallel_merge(result) == (workers > 1)
        assert pa.table(result)["id"].to_pylist() == [7, 2]


@pytest.mark.parametrize("dtype, low, high", [
    (pa.int8(), -128, 127),
    (pa.date32(), -1000, 1000),
    (pa.uint64(), 0, 2**64 - 1),
    (pa.int64(), -(2**63), 2**63 - 1),
])
def test_dense_integer_cutoff_with_secondary_key(dtype, low, high):
    table = pa.table({
        "k": pa.array([low, high, 5, high, high, low, high, high], dtype),
        "s": ["a", "z", "b", "c", "d", "a", "b", "c"],
        "id": range(8),
    })
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as session:
        _register_source(session, "t", table, 4, max_chunksize=4)
        query = session.sql("SELECT id FROM t ORDER BY k DESC, s LIMIT 2 OFFSET 1")
        result = query.collect(max_contexts=4, profile=True)
        assert _has_parallel_merge(result)
        assert pa.table(result)["id"].to_pylist() == [3, 7]


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("dtype", [pa.float32(), pa.float64()])
@pytest.mark.parametrize("order, expected", [
    ("ASC NULLS FIRST", [4, 1, 3, 7]),
    ("DESC NULLS LAST", [5, 0, 1, 3]),
])
def test_float_cutoff_and_stable_zero(workers, dtype, order, expected):
    keys = [2.0, -0.0, float("nan"), 0.0, -1.0, float("nan"), None, -0.0]
    table = pa.table({"k": pa.array(keys, dtype), "id": range(len(keys))})
    with make_runtime(cpu_threads=workers) as rt, qe.Session(rt) as session:
        _register_source(session, "t", table, workers, max_chunksize=4)
        query = session.sql(f"SELECT id FROM t ORDER BY k {order} LIMIT 4 OFFSET 1")
        result = query.collect(max_contexts=workers, profile=True)
        assert _has_parallel_merge(result) == (workers > 1)
        assert pa.table(result)["id"].to_pylist() == expected


@pytest.mark.parametrize("order, expected", [
    ("ts, phrase DESC NULLS FIRST", [4, 5, 8]),
    ("phrase DESC NULLS FIRST, ts", [7, 4, 5]),
])
def test_parallel_cutoff_keeps_wide_rows_across_batches(order, expected):
    table = pa.table({
        "ts": pa.array([3, 2, 1, 3, 1, 1, 1, 2, 1, 1], pa.timestamp("us")),
        "phrase": ["a", "b", None, "", "z", "z", "a", None, "z", "z"],
        **{f"v{i}": [100 * i + row for row in range(10)] for i in range(103)},
    })
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as session:
        _register_source(session, "t", table, 4, max_chunksize=5)
        query = session.sql(f"SELECT * FROM t ORDER BY {order} LIMIT 3 OFFSET 1")
        assert pa.table(query.stream(max_contexts=4)).equals(table.take(expected))
        _register_source(session, "t", table, 4, max_chunksize=5)
        collected = session.sql(f"SELECT * FROM t ORDER BY {order} LIMIT 3 OFFSET 1").collect(
            max_contexts=4, profile=True
        )
        assert _has_parallel_merge(collected)
        assert pa.table(collected).equals(table.take(expected))
        _register_source(session, "t", table, 4, max_chunksize=5)
        empty = session.sql(f"SELECT * FROM t ORDER BY {order} LIMIT 0 OFFSET 1")
        assert pa.table(empty.collect(max_contexts=4)).equals(table.slice(0, 0))


def test_string_cutoff_spills_across_tied_runs(tmp_path):
    # The projection charges the text buffers to the query. Ties
    # cross the page boundary and the boundary between spill runs.
    keys = [letter + "x" * 4096 for letter in "DECAABACDFAA"]
    table = pa.table({"s": keys, "id": range(len(keys))})
    with make_runtime(cpu_threads=1, spill_directory=tmp_path) as rt, qe.Session(rt) as session:
        session.register("t", pa.Table.from_batches(table.to_batches(max_chunksize=6)))
        query = session.sql("SELECT lower(s) AS k, id FROM t ORDER BY k LIMIT 2 OFFSET 1")
        result = pa.table(query.collect(memory_limit="128 KiB"))
        assert result["id"].to_pylist() == [4, 6]
        assert result["k"].to_pylist() == ["a" + "x" * 4096] * 2
        stats = rt.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["spilled_bytes"] == stats["working_live_bytes"] == stats["active_reserved_bytes"] == 0
    assert not list(tmp_path.iterdir())
