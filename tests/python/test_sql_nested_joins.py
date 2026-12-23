"""Joins whose right side is a join without parentheses: the last ON belongs to the first JOIN."""
import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

TABLES = {name: pa.table({"k": pa.array(keys, pa.int64()), f"{name}v": pa.array([10 * k for k in keys], pa.int64())})
          for name, keys in (("a", [1, 2, 3, 4]), ("b", [2, 3, 5]), ("c", [3, 2, 7]))}


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for name, table in TABLES.items():
            session.register(name, table)
            db.register(name, table)
        yield session, db


@pytest.mark.parametrize("source, parenthesized", [
    ("a LEFT JOIN b JOIN c ON b.k = c.k ON a.k = b.k", "a LEFT JOIN (b JOIN c ON b.k = c.k) ON a.k = b.k"),
    ("a JOIN b LEFT JOIN c ON b.k = c.k ON a.k = b.k", "a JOIN (b LEFT JOIN c ON b.k = c.k) ON a.k = b.k"),
    ("a LEFT JOIN b CROSS JOIN c ON a.k = b.k", "a LEFT JOIN (b CROSS JOIN c) ON a.k = b.k"),
    ("a LEFT JOIN b NATURAL JOIN c ON a.k = b.k", "a LEFT JOIN (b NATURAL JOIN c) ON a.k = b.k"),
    ("a FULL JOIN b JOIN c JOIN a z ON z.k = c.k ON b.k = c.k ON a.k = b.k",
     "a FULL JOIN (b JOIN (c JOIN a z ON z.k = c.k) ON b.k = c.k) ON a.k = b.k"),
    ("a LEFT JOIN b JOIN c ON b.k = c.k JOIN a z ON z.k = c.k ON a.k = b.k",
     "a LEFT JOIN ((b JOIN c ON b.k = c.k) JOIN a z ON z.k = c.k) ON a.k = b.k"),
    # Without a condition that is left over, joins still go from left to right.
    ("a LEFT JOIN b ON a.k = b.k JOIN c ON b.k = c.k", "(a LEFT JOIN b ON a.k = b.k) JOIN c ON b.k = c.k"),
    ("a CROSS JOIN b JOIN c ON b.k = c.k", "(a CROSS JOIN b) JOIN c ON b.k = c.k"),
])
def test_joins_nest_like_their_conditions(engines, source, parenthesized):
    session, db = engines
    rows = lambda text: sorted(map(str, zip(*(column.to_pylist() for column in pa.table(
        session.sql(f"SELECT a.av, b.bv, c.cv FROM {text}").collect()).columns))))
    expected = sorted(map(str, db.execute(f"SELECT a.av, b.bv, c.cv FROM {source}").fetchall()))
    assert rows(source) == rows(parenthesized) == expected


def test_using_nests_too(engines):
    session, db = engines
    sql = "SELECT k, av, bv, cv FROM a JOIN b JOIN c USING (k) USING (k) ORDER BY k"
    assert [tuple(row.values()) for row in pa.table(session.sql(sql).collect()).to_pylist()] == db.execute(sql).fetchall()


@pytest.mark.parametrize("source", ["a JOIN b JOIN c ON b.k = c.k", "a JOIN b", "a JOIN b ON a.k = b.k ON a.k = b.k",
                                    "a CROSS JOIN b ON a.k = b.k", "a LEFT JOIN b, c ON a.k = b.k"])
def test_conditions_have_to_match_the_joins(engines, source):
    with pytest.raises(ValueError, match="SQL error at line 1"):
        engines[0].sql(f"SELECT 1 FROM {source}")


@pytest.mark.parametrize("field", ["'year'", "'YEAR'", "'years'", "'dow'", "'epoch'", "'week'", '"year"', "month"])
def test_extract_takes_a_field_in_quotes(engines, field):
    session, db = engines
    sql = f"SELECT CAST(extract({field} FROM DATE '2024-02-29') AS DOUBLE) AS r"
    assert pa.table(session.sql(sql).collect())["r"].to_pylist() == [db.execute(sql).fetchone()[0]]


@pytest.mark.parametrize("field", ["'nope'", "''"])
def test_extract_refuses_an_unknown_field(engines, field):
    with pytest.raises((ValueError, NotImplementedError)):
        engines[0].sql(f"SELECT extract({field} FROM DATE '2024-02-29')")
