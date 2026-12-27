"""SQL math functions, bit operators and their precedence, checked against DuckDB."""
import os

import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({
    "x": pa.array([0.0, 0.5, -1.0, 2.0, 27.0, None, float("nan"), float("inf"), float("-inf")]),
    "f": pa.array([0.25, 1.0, -8.0, None, 3.0, 0.5, float("nan"), float("inf"), 2.0], pa.float32()),
    "i": pa.array([0, 1, -1, 12, 18, None, 255, -256, 7], pa.int64()),
    "j": pa.array([5, 0, 3, 8, 12, 1, None, 6, 21], pa.int64()),
    "s": pa.array([1, 2, -3, 4, None, 6, 7, -8, 100], pa.int8()),
    "u": pa.array([0, 1, 2**64 - 1, 2**63, 255, None, 7, 8, 9], pa.uint64()),
    "d": pa.array([1, 2, None, 4, 5, 6, 7, 8, 9], pa.int32()),
})


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        session.register("t", T)
        db.register("t", T)
        yield session, db


def test_plans_treat_them_like_other_expressions(engines):
    session, _ = engines
    # A key that another one determines is computed after the grouping.
    assert "group [" in (plan := session.sql("SELECT j, j & 1, count(*) FROM t GROUP BY j, j & 1").explain())
    assert plan.count("__gk") == 0, plan
    # NULL for an outer row without matches never equals anything, so an inner join is enough.
    for item in ("max(v.i) & 7", "max(v.i) ^ 2", "sin(max(v.i))", "gcd(max(v.i), 6)"):
        plan = session.sql(f"SELECT j FROM t WHERE i = (SELECT {item} FROM t v WHERE v.j = t.j)").explain()
        assert "inner join" in plan and "left join" not in plan, plan


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
def test_a_scan_splits_a_condition_that_contains_them(tmp_path):
    pq = pytest.importorskip("pyarrow.parquet")
    path = tmp_path / "flags.parquet"
    pq.write_table(pa.table({"k": range(2000), "flags": [i % 8 for i in range(2000)]}), path, row_group_size=1000)
    k, flags = qe.col("k"), qe.col("flags")
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        for test in (flags.bitwise_and(1) == 1, flags.is_finite(), flags.sin() > -2.0, flags.shift_right(1) == 0):
            result = session.scan_parquet(str(path)).filter((k == 1001) & test).select(k).collect(profile=True)
            assert pa.table(result)["k"].to_pylist() == [1001]
            assert sum(op["row_groups_pruned"] for op in result.profile.operators) == 1


def test_operators_filter_group_and_take_parameters(engines):
    session, db = engines
    sql = "SELECT i & 1 AS odd, count(*) AS n FROM t WHERE j & 4 = 0 GROUP BY i & 1 ORDER BY odd"
    assert [tuple(r.values()) for r in pa.table(session.sql(sql).collect()).to_pylist()] == db.execute(sql).fetchall()
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT ? & 6, 1 << ?, ? ^ 2, sin(?), ~?", (5, 3, 3.0, 0.0, 0))
        assert cur.fetchall() == [(4, 8, 9.0, 0.0, -1)]
        cur.execute("CREATE TABLE b (u UBIGINT, s TINYINT)")
        assert cur.adbc_prepare("SELECT xor(?, u), xor(s, ?) FROM b").types == [pa.uint64(), pa.int8()]
