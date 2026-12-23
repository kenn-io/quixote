"""Joins with a filter and no equality keys, through the query API and SQL."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

A = pa.table({"i": pa.array([1, 2, 3, 3, None], pa.int64()), "x": ["a", "b", None, "d", "e"]})
B = pa.table({"j": pa.array([2, 3, 9, None], pa.int64()), "y": ["p", None, "r", "s"]})
# Rows of A and B by position, joined on i < j.
PAIRS = [(0, 0), (0, 1), (0, 2), (1, 1), (1, 2), (2, 2), (3, 2)]
KINDS = {
    "inner": PAIRS,
    "left": [*PAIRS, (4, None)],
    "right": [*PAIRS, (None, 3)],
    "full": [*PAIRS, (4, None), (None, 3)],
    "semi": [(0, None), (1, None), (2, None), (3, None)],
    "anti": [(4, None)],
    "right_semi": [(None, 0), (None, 1), (None, 2)],
    "right_anti": [(None, 3)],
}


def rows_at(pairs, how):
    a, b = A.to_pylist(), B.to_pylist()
    sides = {"semi": [0], "anti": [0], "right_semi": [1], "right_anti": [1]}.get(how, [0, 1])
    nulls = ({"i": None, "x": None}, {"j": None, "y": None})
    return [{k: v for side in sides
             for k, v in (nulls[side] if pair[side] is None else (a, b)[side][pair[side]]).items()} for pair in pairs]


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("how", KINDS)
def test_join_on_a_filter_alone(how, workers):
    with make_runtime(cpu_threads=workers) as rt, qe.Session(rt) as s:
        # One row for each batch, so a match and a null row can come from any of them.
        a = s.from_arrow(pa.Table.from_batches(A.to_batches(max_chunksize=1)))
        b = s.from_arrow(pa.Table.from_batches(B.to_batches(max_chunksize=1)))
        result = pa.table(a.join(b, how=how, filter=qe.col("i") < qe.col("j")).collect())
        assert result.to_pylist() == rows_at(KINDS[how], how)


@pytest.mark.parametrize("how, left_empty, right_empty", [
    ("inner", 0, 0), ("left", 0, 5), ("right", 4, 0), ("full", 4, 5),
    ("semi", 0, 0), ("anti", 0, 5), ("right_semi", 0, 0), ("right_anti", 4, 0),
])
def test_join_on_a_filter_with_an_empty_input(how, left_empty, right_empty):
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        for left, right, expected in [(A.slice(0, 0), B, left_empty), (A, B.slice(0, 0), right_empty)]:
            query = s.from_arrow(left).join(s.from_arrow(right), how=how, filter=qe.lit(True))
            assert query.collect().num_rows == expected


def test_join_without_keys_needs_a_filter():
    with make_runtime() as rt, qe.Session(rt) as s:
        a, b = s.from_arrow(A), s.from_arrow(B)
        with pytest.raises(ValueError, match="needs a filter"):
            a.join(b, how="left")
        with pytest.raises(ValueError, match="key counts"):
            a.join(b, left_on="i", how="left", filter=qe.col("i") < qe.col("j"))


def test_more_pairs_than_one_output_batch():
    # Every left row but the last meets 9,000 build rows, so its matches span output batches.
    left = pa.table({"i": pa.array([5, 0, 4, 9000], pa.int64())})
    right = pa.table({"j": pa.array(range(9001), pa.int64())})
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as s:
        pairs = s.from_arrow(left).join(s.from_arrow(right), how="full", filter=qe.col("i") < qe.col("j"))
        got = pa.table(pairs.group_by("i").agg(qe.count_rows().alias("n"), qe.col("j").min().alias("low"),
                                               qe.col("j").max().alias("high")).sort("i").collect()).to_pylist()
        assert got == [
            {"i": 0, "n": 9000, "low": 1, "high": 9000},
            {"i": 4, "n": 8996, "low": 5, "high": 9000},
            {"i": 5, "n": 8995, "low": 6, "high": 9000},
            {"i": 9000, "n": 1, "low": None, "high": None},
            {"i": None, "n": 1, "low": 0, "high": 0},
        ]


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


T = pa.table({"id": pa.array(range(6), pa.int64()), "k": pa.array([1, 1, 2, 2, 3, None], pa.int64()),
              "v": pa.array([10, 20, 30, None, 50, 60], pa.int64())})
U = pa.table({"k": pa.array([1, 2, 2, 5, None], pa.int64()), "w": pa.array([15, 200, 40, None, 7], pa.int64())})
TABLES = {"t": T, "u": U, "e": U.slice(0, 0), "one": pa.table({"z": [7]})}


@pytest.fixture(scope="module")
def compare():
    import duckdb

    with (make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s,
          duckdb.connect(config={"threads": 1}) as db):
        for name, table in TABLES.items():
            s.register(name, table)
            db.register(name, table)

        def check(sql):
            got = pa.table(s.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.column_names == want.column_names
            order = [(name, "ascending") for name in got.column_names]
            assert got.sort_by(order).to_pylist() == want.sort_by(order).to_pylist()

        yield check


@pytest.mark.parametrize("kind", ["LEFT", "RIGHT", "FULL", "SEMI", "ANTI"])
@pytest.mark.parametrize("on", [
    "t.v < u.w",
    "true",
    "false",
    "NULL",
    "t.k = u.k OR t.v = u.w",
    "t.k < u.k AND u.w > 20",
    "t.v > 20",
    "u.w > 20",
    "t.v > 20 AND u.w > 20",
    "t.k <> u.k AND t.v + u.w > 50",
    "t.k IS NOT DISTINCT FROM u.k",
    "t.k BETWEEN u.k AND u.w",
])
def test_sql_join_on_any_condition(compare, kind, on):
    columns = "*" if kind in ("SEMI", "ANTI") else "id, t.k, v, u.k AS uk, w"
    compare(f"SELECT {columns} FROM t {kind} JOIN u ON {on}")


@pytest.mark.parametrize("sql", [
    # An empty side keeps or drops the rows of the other.
    "SELECT id, w FROM t LEFT JOIN e ON true",
    "SELECT id, w FROM t RIGHT JOIN e ON t.v < e.w",
    "SELECT id, w FROM t FULL JOIN e ON t.v < e.w",
    "SELECT id, w FROM e LEFT JOIN t ON true",
    "SELECT id, w FROM e FULL JOIN t ON true",
    # A one-row table, and a chain where a null row meets a second condition.
    "SELECT * FROM t LEFT JOIN one ON true",
    "SELECT t.id, a.w AS a, b.w AS b FROM t LEFT JOIN u a ON t.v < a.w LEFT JOIN u b ON a.w < b.w OR a.w IS NULL",
    "SELECT t.id, u.w FROM t LEFT JOIN u ON t.v < u.w WHERE u.w IS NULL",
    "SELECT count(*) AS n, count(u.k) AS m, sum(t.v) AS s FROM t FULL JOIN u ON t.k > u.k",
    "SELECT t.id, count(u.w) AS n FROM t LEFT JOIN u ON u.w > t.v GROUP BY t.id",
])
def test_sql_outer_join_without_equality(compare, sql):
    compare(sql)
