"""Integer predicates and single-stage SQL distinct counts."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        yield session


@pytest.mark.parametrize(("dtype", "lo", "hi"), [
    (pa.int8(), -128, 127),
    (pa.int16(), -32768, 32767),
    (pa.int32(), -(2**31), 2**31 - 1),
    (pa.uint8(), 0, 255),
    (pa.uint16(), 0, 65535),
    (pa.uint32(), 0, 2**32 - 1),
])
def test_integer_comparison_bounds(session, dtype, lo, hi):
    session.register("t", pa.table({"x": pa.array([lo, 1, hi, None], dtype)}))
    result = pa.table(session.sql(f"""
        SELECT x = {lo} AS eq, x <> {hi} AS ne, x < 1 AS lt, x <= 1 AS le,
               x > 1 AS gt, x >= 1 AS ge, 1 < x AS rev,
               x BETWEEN {lo} AND {hi} AS inside, x IN ({lo}, {hi}) AS member,
               x NOT IN ({hi}, NULL) AS missing
        FROM t
    """).collect())
    assert result.to_pydict() == {
        "eq": [True, False, False, None], "ne": [True, True, False, None],
        "lt": [True, False, False, None], "le": [True, True, False, None],
        "gt": [False, False, True, None], "ge": [False, True, True, None],
        "rev": [False, False, True, None], "inside": [True, True, True, None],
        "member": [True, False, True, None], "missing": [None, None, False, None],
    }

    # Narrowing either out-of-range bound by truncation would wrap to the opposite endpoint.
    outside = pa.table(session.sql(f"""
        SELECT x = {hi + 1} AS eq, {lo - 1} <> x AS ne, x > {lo - 1} AS gt,
               x BETWEEN {lo} AND {hi + 1} AS inside, x IN ({lo - 1}, 1, {hi + 1}) AS member,
               x IN ({hi + 1}, NULL) AS missing, x + 1 AS incremented
        FROM t
    """).collect())
    assert outside.to_pydict() == {
        "eq": [False, False, False, None], "ne": [True, True, True, None],
        "gt": [True, True, True, None], "inside": [True, True, True, None],
        "member": [False, True, False, None], "missing": [None] * 4,
        "incremented": [lo + 1, 2, hi + 1, None],
    }
    assert outside.schema.field("incremented").type == pa.int64()


def test_signed_literal_list_and_expression(session):
    session.register("t", pa.table({"x": pa.array([-1, 0, 6, None], pa.int16())}))
    result = pa.table(session.sql("""
        SELECT 0 <> x AS rev, x IN (-1, 6) AS member,
               CAST(x AS TINYINT) BETWEEN SYMMETRIC 6 AND -1 AS inside,
               x = 100000 AS outside, x < -9223372036854775808 AS below
        FROM t
    """).collect())
    assert result.to_pydict() == {
        "rev": [True, False, True, None], "member": [True, False, True, None],
        "inside": [True, True, True, None], "outside": [False, False, False, None],
        "below": [False, False, False, None],
    }


def test_unsigned_bigint_above_signed_range(session):
    session.register("t", pa.table({"x": pa.array([0, 2**63, 2**64 - 1, None], pa.uint64())}))
    result = pa.table(session.sql("""
        SELECT x > 9223372036854775807 AS above, x IN (0, -1) AS member,
               x BETWEEN 0 AND 9223372036854775807 AS inside FROM t
    """).collect())
    assert result.to_pydict() == {
        "above": [False, True, True, None], "member": [True, False, False, None],
        "inside": [True, False, False, None],
    }


def test_between_parameter_keeps_its_inferred_type():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as adbc

    with adbc.connect(db_kwargs={"quixote.cpu_threads": "2"}) as conn, conn.cursor() as cur:
        schema = cur.adbc_prepare("SELECT 1::SMALLINT BETWEEN ? AND 10")
        assert schema.field(0).type == pa.int64()


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("predicate", ["x <> 0", "0 <> x", "x IN (-1, 6)", "x BETWEEN 1 AND 6"])
def test_filtered_scan(session, tmp_path, predicate):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"x": pa.array([0, 0, None, 6, 6, None], pa.int16())}),
                   path, row_group_size=3)
    session.register("t", path)
    query = session.sql(f"SELECT x FROM t WHERE {predicate}")
    assert "scan -> filter -> select [x]" in query.explain()
    result = query.collect(profile=True)
    assert pa.table(result).to_pydict() == {"x": [6, 6]}
    scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
    assert (scan["row_groups_total"], scan["row_groups_pruned"]) == (2, 1)


@pytest.fixture
def counts(session):
    session.register("t", pa.table({
        "k": pa.array([1, 1, 1, 2, 2, None, None], pa.int32()),
        "x": pa.array([-(2**63), -1, -1, None, None, 2**63 - 1, None], pa.int64()),
        "s": ["a", "a", "b", "b", None, None, None],
    }))
    return session


@pytest.mark.parametrize(("condition", "expected"), [("true", 3), ("false", 0), ("k = 2", 0)])
def test_global_distinct(counts, condition, expected):
    query = counts.sql(f"SELECT count(DISTINCT x) AS n FROM t WHERE {condition}")
    result = pa.table(query.collect())
    assert result.to_pydict() == {"n": [expected]}
    assert result.schema.field("n") == pa.field("n", pa.int64(), nullable=False)
    assert " -> reduce [" in query.explain()
    assert " -> distinct [" not in query.explain()


def test_grouped_distinct(counts):
    query = counts.sql("""
        SELECT k, count(DISTINCT x) AS n FROM t GROUP BY k
        HAVING count(DISTINCT x) < 2 ORDER BY n DESC
    """)
    assert pa.table(query.collect()).to_pydict() == {"k": [None, 2], "n": [1, 0]}
    assert " -> group [" in query.explain()
    assert " -> distinct [" not in query.explain()
    empty = counts.sql("SELECT k, count(DISTINCT x) FROM t WHERE false GROUP BY k")
    assert empty.collect().num_rows == 0


def test_reused_distinct_count_with_bigint_key(counts):
    query = counts.sql("""
        SELECT * FROM (
            SELECT x, count(DISTINCT x) AS n, count(DISTINCT x) + 1 AS next_n
            FROM t GROUP BY x
        ) AS grouped ORDER BY x NULLS LAST
    """)
    assert pa.table(query.collect()).to_pydict() == {
        "x": [-(2**63), -1, 2**63 - 1, None], "n": [1, 1, 1, 0], "next_n": [2, 2, 2, 1],
    }
    assert " -> distinct [" not in query.explain()


def test_multiple_distinct_operands(counts):
    query = counts.sql("SELECT count(DISTINCT k) AS keys, count(DISTINCT x) AS vals FROM t")
    assert pa.table(query.collect()).to_pydict() == {"keys": [2], "vals": [3]}
    assert " -> distinct [" not in query.explain()


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_dense_integer_distinct_keeps_bitmap_plan(session, tmp_path):
    path = tmp_path / "dense.parquet"
    pq.write_table(pa.table({"x": [1, 2, 3, 2, 1]}), path)
    session.register("t", path)
    query = session.sql("SELECT count(DISTINCT x) AS n FROM t")
    assert pa.table(query.collect()).to_pydict() == {"n": [3]}
    assert " -> distinct [" in query.explain()


def test_text_distinct_plans(counts):
    values = counts.sql("SELECT count(DISTINCT s) AS n FROM t")
    assert pa.table(values.collect()).to_pydict() == {"n": [2]}
    assert " -> distinct [" in values.explain()
    keys = counts.sql("SELECT s, count(DISTINCT x) AS n FROM t GROUP BY s ORDER BY s NULLS LAST")
    assert pa.table(keys.collect()).to_pydict() == {"s": ["a", "b", None], "n": [2, 1, 1]}
    assert " -> distinct [" in keys.explain()
