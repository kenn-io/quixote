"""Integer join indexes, scan filters and build row lifetimes."""
import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize(("how", "expected"), [
    ("inner", [(10, 1), (10, 3), (13, 4)]),
    ("left", [(10, 1), (10, 3), (11, None), (12, None), (13, 4)]),
    ("right", [(10, 1), (10, 3), (13, 4), (None, 2), (None, 5)]),
    ("full", [(10, 1), (10, 3), (11, None), (12, None), (13, 4), (None, 2), (None, 5)]),
    ("semi", [(10,), (13,)]),
    ("anti", [(11,), (12,)]),
    ("right_semi", [(1,), (3,), (4,)]),
    ("right_anti", [(2,), (5,)]),
])
def test_sliced_slot_joins(workers, how, expected):
    # A hole in the leading key, a duplicate pair across batches, and nulls
    # on both sides. The sliced-out prefix must never become a match.
    probe = pa.table({"a": [8, 6, 7, 6, 8], "b": [1, 2, 1, None, 1],
                      "x": [9, 10, 11, 12, 13]}).slice(1)
    build = pa.table({"a": [7, 6, 6, 6, 8, None], "b": [1, 2, 3, 2, 1, 1],
                      "y": [0, 1, 2, 3, 4, 5]}).slice(1)
    build = pa.Table.from_batches(build.to_batches(max_chunksize=2))
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(probe).join(session.from_arrow(build), on=["a", "b"], how=how)
        result = pa.table(query.collect())
    assert list(zip(*(result[name].to_pylist() for name in ("x", "y") if name in result.column_names))) == expected


@pytest.mark.parametrize(("how", "empty_build", "empty_probe"), [
    ("inner", 0, 0), ("cross", 0, 0), ("left", 2, 0), ("right", 0, 2),
    ("full", 2, 2), ("semi", 0, 0), ("anti", 2, 0),
    ("right_semi", 0, 0), ("right_anti", 0, 2),
])
def test_empty_side(how, empty_build, empty_probe):
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        table = pa.record_batch({"k": [1, None]})
        rows = session.from_arrow(table)
        empty = session.from_arrow(table.slice(0, 0))
        key = None if how == "cross" else "k"
        assert rows.join(empty, on=key, how=how).collect().num_rows == empty_build
        assert empty.join(rows, on=key, how=how).collect().num_rows == empty_probe


@pytest.mark.parametrize(("how", "expected"), [
    ("inner", [(2, 2), (1, 1), (1, 1)]),
    ("right", [(2, 2), (1, 1), (1, 1), (None, 4)]),
    ("left", [(2, 2), (None, None), (3, None), (1, 1), (1, 1)]),
    ("full", [(2, 2), (None, None), (3, None), (1, 1), (1, 1), (None, 4)]),
])
def test_projected_build_keys(how, expected):
    probe = pa.table({"a": [4, 2, None, 3, 1]}).slice(1)
    build = pa.table({"b": [1, 4, 2, 1]})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(probe).join(session.from_arrow(build), left_on="a", right_on="b", how=how)
        result = pa.table(query.collect())
        assert list(zip(result["a"].to_pylist(), result["b"].to_pylist())) == expected


def test_colliding_keys_and_nullable_marks():
    # These three distinct integers have the same high hash word.
    step = 614540362697595703
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        session.register("p", pa.table({"id": range(4), "k": [step, 2 * step, 0, None]}))
        session.register("b", pa.table({"k": [0, step, step, None]}))
        result = session.sql("""
            SELECT id, k IN (SELECT k FROM b) AS hit,
                   EXISTS (SELECT 1 FROM b WHERE b.k = p.k) AS found
            FROM p ORDER BY id
        """).collect()
        assert pa.table(result).to_pydict() == {
            "id": [0, 1, 2, 3], "hit": [True, None, True, None], "found": [True, False, True, False]
        }


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
@pytest.mark.parametrize("dtype", [pa.int32(), pa.int64()])
@pytest.mark.parametrize(("interior", "expected"), [
    (7, [1, 2, 5]),
    (10, [1, 1, 5]),
    (-1, [1, 3, 5]),
    (2048, [1, 4, 5]),
    (None, [1, 5]),
])
def test_scan_membership_validates_interior_keys(tmp_path, dtype, interior, expected):
    import pyarrow.parquet as pq

    # The middle key can duplicate another batch's key or lie outside
    # every batch endpoint. Neither case permits dropping a probe match.
    keys = pa.array([99, *range(0, 100, 2), interior, *range(102, 200, 2)], dtype).slice(1)
    build = pa.Table.from_batches(pa.table({"k": keys}).to_batches(max_chunksize=37))
    path = tmp_path / "probe.parquet"
    probe = pa.array([None, 10, 7, -1, 2048, 198, 100], dtype)
    pq.write_table(pa.table({"k": probe, "id": range(len(probe))}), path, use_dictionary=False)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(path).join(session.from_arrow(build), "k").select("id")
        assert pa.table(query.collect())["id"].to_pylist() == expected


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
def test_wider_scan_membership_within_budget(tmp_path):
    import pyarrow.parquet as pq

    # A bitmap covering the interior minimum still fits. A hash index does not.
    keys = list(range(0, 16384, 2))
    keys[211] = -2
    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": [-2, 6, 7, 422], "x": [1, 2, 3, 4]}), path, use_dictionary=False)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        build = session.from_arrow(pa.table({"k": keys}))
        query = session.scan_parquet(path).join(build, "k").select("x")
        assert pa.table(query.collect(memory_limit="384 KiB"))["x"].to_pylist() == [1, 2]


def test_spilled_duplicate_chain_with_nulls(tmp_path):
    # Use a few wide binary keys to reach the spill threshold.
    keys = [bytes([i]) * 16384 for i in range(36)]
    build = pa.table({"k": [*keys, None, keys[2]], "y": range(38)})
    probe = pa.table({"k": [None, keys[2], b"", keys[-1]], "x": range(4)})
    with make_runtime(cpu_threads=2, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(probe).join(session.from_arrow(build), "k", how="left")
        result = pa.table(query.select("x", "y").stream(memory_limit="1 MiB")).sort_by("x")
        assert result.to_pydict() == {"x": [0, 1, 1, 2, 3], "y": [None, 2, 37, None, 35]}
        stats = runtime.stats()
        assert stats["total_spilled_bytes"] > 0 and stats["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())
