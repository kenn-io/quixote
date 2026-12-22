"""NATURAL JOIN: equality on every column name that both inputs have."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

TABLES = {
    "t": pa.table({"k": pa.array([1, 1, 2, 3, None], pa.int64()), "v": pa.array([10, 20, 30, 50, 60], pa.int64())}),
    "u": pa.table({"k": pa.array([1, 2, 2, 5], pa.int64()), "w": pa.array([15, 200, 40, 500], pa.int64())}),
    "mixed": pa.table({"V": pa.array([10, 30, 99], pa.int64()), "K": pa.array([1, 2, 1], pa.int64()), "z": ["a", "b", "c"]}),
    "narrow": pa.table({"k": pa.array([1, 2], pa.int32()), "q": [True, False]}),
    "other": pa.table({"z": ["a"]}),
}


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        for name, table in TABLES.items():
            s.register(name, table)
        yield s


@pytest.fixture(scope="module")
def db():
    import duckdb

    with duckdb.connect(config={"threads": 1}) as con:
        for name, table in TABLES.items():
            con.register(name, table)
        yield con


@pytest.mark.parametrize("sql", [
    "SELECT * FROM t NATURAL JOIN u",
    "SELECT * FROM t NATURAL INNER JOIN u",
    "SELECT * FROM t NATURAL LEFT JOIN u",
    "SELECT * FROM t NATURAL LEFT OUTER JOIN u",
    "SELECT * FROM t NATURAL RIGHT JOIN u",
    "SELECT * FROM t NATURAL FULL JOIN u",
    "SELECT * FROM t NATURAL SEMI JOIN u",
    "SELECT * FROM t NATURAL ANTI JOIN u",
    # Names match without case, in the order of the left input, and nulls do not match.
    "SELECT * FROM t NATURAL JOIN mixed",
    "SELECT * FROM mixed NATURAL JOIN t",
    "SELECT * FROM t a NATURAL JOIN t b",
    # The key is one column. Each input's own column stays reachable by its table name.
    "SELECT k, t.k AS a, u.k AS b, w FROM t NATURAL FULL JOIN u",
    "SELECT * FROM t NATURAL JOIN narrow",
    # A second join reads the merged key of the first.
    "SELECT * FROM t NATURAL LEFT JOIN u NATURAL JOIN narrow",
    "SELECT count(*) AS n FROM t NATURAL JOIN u WHERE w > 30",
    "SELECT * EXCLUDE (k) FROM t NATURAL JOIN u",
    "SELECT * FROM t NATURAL JOIN (SELECT k, max(w) AS w FROM u GROUP BY k) m",
])
def test_natural_join_matches_duckdb(session, db, sql):
    got = pa.table(session.sql(sql).collect())
    want = db.sql(sql).to_arrow_table()
    assert got.schema.names == want.schema.names
    assert got.schema.types == want.schema.types
    order = [(name, "ascending") for name in got.column_names]
    assert got.sort_by(order).to_pylist() == want.sort_by(order).to_pylist()


def test_natural_join_without_a_shared_name_is_an_error(session):
    with pytest.raises(ValueError, match="NATURAL JOIN have no column name in common"):
        session.sql("SELECT * FROM t NATURAL JOIN other")


@pytest.mark.parametrize("sql", [
    "SELECT * FROM t NATURAL CROSS JOIN u",
    "SELECT * FROM t NATURAL JOIN u ON t.k = u.k",
    "SELECT * FROM t NATURAL JOIN u USING (k)",
])
def test_natural_join_takes_no_condition(session, sql):
    with pytest.raises(ValueError, match="SQL error"):
        session.sql(sql)
