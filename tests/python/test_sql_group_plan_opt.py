"""Grouping keys that can be computed from the other keys."""
import math

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({
            "k": pa.array([1, 1, 3, 3, 5, None, None], pa.int32()),
            "v": [1, 2, 2, 2, None, 3, None],
        }))
        yield session


def key_count(query):
    group = next(stage for stage in query.explain().split(" -> ") if stage.startswith("group ["))
    keys = group.removeprefix("group [").partition("; ")[0]
    return len(keys.split(", "))


@pytest.mark.parametrize("keys", ["1", "1, 2"])
def test_constant_group_needs_a_row(session, keys):
    sql = "SELECT 7 AS a, 'x' AS b, count(*) AS n FROM t"
    empty = session.sql(f"{sql} WHERE false GROUP BY {keys}")
    assert pa.table(empty.collect()).num_rows == 0
    query = session.sql(f"{sql} GROUP BY {keys}")
    assert pa.table(query.collect()).to_pydict() == {"a": [7], "b": ["x"], "n": [7]}
    assert key_count(query) == 1


def test_constant_with_column_preserves_order_by_position(session):
    query = session.sql("""
        SELECT k, 1 AS c, NULL AS missing, count(*) AS n FROM t
        GROUP BY 2, k, missing ORDER BY 1 DESC NULLS LAST LIMIT 2
    """)
    result = pa.table(query.collect())
    assert result.to_pydict() == {"k": [5, 3], "c": [1, 1], "missing": [None, None], "n": [1, 2]}
    assert result.schema.field("c") == pa.field("c", pa.int64(), nullable=False)
    assert result.schema.field("missing") == pa.field("missing", pa.int32())
    assert key_count(query) == 1


def test_repeated_column_by_name_and_position(session):
    query = session.sql("SELECT k, count(*) AS n FROM t GROUP BY t.k, 1 ORDER BY k")
    assert pa.table(query.collect()).to_pydict() == {"k": [1, 3, 5, None], "n": [2, 2, 1, 2]}
    assert key_count(query) == 1


def test_derived_key_before_its_column_and_after_having(session):
    query = session.sql("""
        SELECT k - 1 AS d, k, k + 1 AS p, grouping(k - 1) AS g, count(*) AS n
        FROM t GROUP BY d, t.k, k + 1
        HAVING k - 1 < 4 OR k IS NULL ORDER BY d DESC NULLS FIRST LIMIT 2
    """)
    result = pa.table(query.collect())
    assert result.to_pydict() == {
        "d": [None, 2], "k": [None, 3], "p": [None, 4], "g": [0, 0], "n": [2, 2],
    }
    assert result.schema.field("d") == pa.field("d", pa.int64())
    assert key_count(query) == 1


def test_derived_key_needs_all_its_inputs_in_group_by(session):
    query = session.sql("""
        SELECT k, k + v AS total, count(*) AS n FROM t
        GROUP BY k, k + v ORDER BY k, total
    """)
    assert pa.table(query.collect()).to_pydict() == {
        "k": [1, 1, 3, 5, None], "total": [2, 3, 5, None, None], "n": [1, 1, 2, 1, 2],
    }
    assert key_count(query) == 2
    query = session.sql("""
        SELECT k, v FROM t GROUP BY k, k + v, v ORDER BY k + v, k, v LIMIT 3
    """)
    assert pa.table(query.collect()).to_pydict() == {"k": [1, 1, 3], "v": [1, 2, 2]}
    assert key_count(query) == 2


def test_a_group_by_arithmetic_on_a_key_has_one_key(session):
    query = session.sql("""
        SELECT k, k - 1 AS d, k * 2 AS twice FROM (VALUES (-4611686018427387904), (10)) t(k)
        GROUP BY ALL ORDER BY k
    """)
    assert pa.table(query.collect()).to_pydict() == {"k": [-(2**62), 10], "d": [-(2**62) - 1, 9], "twice": [-(2**63), 20]}
    assert key_count(query) == 1


@pytest.mark.parametrize(("key", "message"), [
    ("CAST(k + 1000 AS TINYINT)", "cast overflow"),
    ("k // (k - k)", "division by zero"),
])
def test_unused_key_can_fail_before_having(session, key, message):
    with pytest.raises(ValueError, match=message):
        session.sql(f"SELECT k FROM t GROUP BY k, k + 1, {key} HAVING count(*) > 99").collect()


def test_float_keys_canonicalize_each_result(session):
    session.register("f", pa.table({"x": [-0.0, 0.0, float("nan"), float("nan")]}))
    query = session.sql("SELECT x, x * -1 AS y, count(*) AS n FROM f GROUP BY x, x * -1, true ORDER BY x")
    rows = pa.table(query.collect()).to_pylist()
    assert [row["n"] for row in rows] == [2, 2]
    for name in ("x", "y"):
        assert rows[0][name] == 0 and math.copysign(1, rows[0][name]) == 1
        assert math.isnan(rows[1][name])


def test_grouping_sets_omit_derived_key(session):
    query = session.sql("""
        SELECT k, k - 1 AS d, grouping(k - 1) AS g FROM t WHERE k = 3
        GROUP BY GROUPING SETS ((k, k - 1), (k)) ORDER BY g
    """)
    assert pa.table(query.collect()).to_pydict() == {"k": [3, 3], "d": [2, None], "g": [0, 1]}


def test_distinct_counts_with_redundant_keys(session):
    query = session.sql("""
        SELECT k, k - 1 AS d, count(DISTINCT v) AS n FROM t
        GROUP BY k, k - 1 HAVING count(DISTINCT v) < 2 ORDER BY k
    """)
    assert pa.table(query.collect()).to_pydict() == {"k": [3, 5, None], "d": [2, 4, None], "n": [1, 0, 1]}
    query = session.sql("""
        SELECT 1 AS c, count(DISTINCT v) AS nv, count(DISTINCT k) AS nk
        FROM t GROUP BY 1, k HAVING count(DISTINCT k) = 0
    """)
    assert pa.table(query.collect()).to_pydict() == {"c": [1], "nv": [1], "nk": [0]}
    assert session.sql("SELECT count(DISTINCT v) FROM t WHERE false GROUP BY k, k - 1").collect().num_rows == 0
    empty = session.sql("SELECT count(DISTINCT v) AS n FROM t WHERE false")
    assert pa.table(empty.collect()).to_pydict() == {"n": [0]}
