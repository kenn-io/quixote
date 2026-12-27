"""Joins with a filter and no equality keys: errors, cancellation, memory and the side that stays in memory."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

A = pa.table({"i": pa.array([1, 2, 3, 3, None], pa.int64()), "x": ["a", "b", None, "d", "e"]})
B = pa.table({"j": pa.array([2, 3, 9, None], pa.int64()), "y": ["p", None, "r", "s"]})


def test_join_without_keys_needs_a_filter():
    with make_runtime() as rt, qe.Session(rt) as s:
        a, b = s.from_arrow(A), s.from_arrow(B)
        with pytest.raises(ValueError, match="needs a filter"):
            a.join(b, how="left")
        with pytest.raises(ValueError, match="key counts"):
            a.join(b, left_on="i", how="left", filter=qe.col("i") < qe.col("j"))


@pytest.mark.parametrize("how, matches", [("left", True), ("right", True), ("full", True), ("anti", False)])
def test_filter_join_cancels_and_releases_its_memory(how, matches):
    # One tiny input batch per probe row keeps the producer behind the stream.
    rows = pa.table({"i": pa.array(range(64), pa.int64())})
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as s:
        left = s.from_arrow(pa.Table.from_batches(rows.to_batches(max_chunksize=1)))
        right = s.from_arrow(rows.rename_columns(["j"]))
        with left.join(right, how=how, filter=qe.lit(matches)).stream() as stream:
            assert next(stream).num_rows > 0
            s.cancel()
            with pytest.raises(qe.CancelledError):
                for _ in stream:
                    pass
        assert rt.stats()["working_live_bytes"] == 0
        assert rt.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("how", ["left", "right", "full", "anti"])
def test_filter_join_fails_when_its_build_input_exceeds_the_budget(how, tmp_path):
    with make_runtime(cpu_threads=2, spill_directory=tmp_path) as rt, qe.Session(rt) as s:
        # The build input is computed, so its rows count against the budget.
        other = s.from_arrow(pa.table({"n": pa.array(range(200_000), pa.int64())})).select((qe.col("n") + 1).alias("j"))
        joined = s.from_arrow(A).join(other, how=how, filter=qe.col("i") > qe.col("j"))
        with pytest.raises(qe.ResourceLimitError):
            joined.collect(memory_limit="1 MiB")
        assert rt.stats()["working_live_bytes"] == 0
        assert rt.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("on", ["few.i < many.j", "few.i * 2 + 1 < many.j"])
def test_sql_outer_join_keeps_the_smaller_table_in_memory(on):
    # Without keys the build input, on the right in the plan, cannot spill.
    with make_runtime() as rt, qe.Session(rt) as s:
        s.register("few", pa.table({"i": pa.array(range(3), pa.int64())}))
        s.register("many", pa.table({"j": pa.array(range(300), pa.int64())}))
        for kind, swapped in (("LEFT", "right join"), ("RIGHT", "left join")):
            swap = s.sql(f"SELECT i, j FROM few {kind} JOIN many ON {on}").explain()
            keep = s.sql(f"SELECT i, j FROM many {kind} JOIN few ON {on}").explain()
            assert swapped in swap
            assert f"{kind.lower()} join" in keep
