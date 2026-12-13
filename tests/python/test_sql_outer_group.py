"""Grouping by a key of the preserved side of an outer join."""
from decimal import Decimal

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        s.register("stores", pa.table({"id": [1, 2, 3, 4], "area": [1, 1, 2, None]}),
                   primary_key=["id"])
        s.register("sales", pa.table({
            "store": [1, 1, 1, 2, 3, 3, 7, None],
            "units": [5, 5, None, 7, None, None, 8, 9],
        }))
        yield s


@pytest.mark.parametrize("tables", ["stores LEFT JOIN sales", "sales RIGHT JOIN stores"])
def test_one_group_per_preserved_row(session, tables):
    query = session.sql(f"""
        SELECT id, area, count(*) AS n, count(units) AS present, min(units) AS lo, max(units) AS hi
        FROM {tables} ON id = store GROUP BY id, area ORDER BY id
    """)
    result = query.collect(profile=True)
    table = pa.table(result)
    assert table.to_pydict() == {
        "id": [1, 2, 3, 4], "area": [1, 1, 2, None], "n": [3, 1, 2, 1],
        "present": [2, 1, 0, 0], "lo": [5, 7, None, None], "hi": [5, 7, None, None],
    }
    for name in ("n", "present"):
        assert table.schema.field(name) == pa.field(name, pa.int64(), nullable=False)
    assert [op["rows_out"] for op in result.profile.operators if op["name"] == "HashJoin"] == [4]


def test_repeated_and_null_join_keys(session):
    query = session.sql("""
        SELECT id, count(store) AS n FROM stores LEFT JOIN sales ON area = store
        GROUP BY id HAVING count(store) <> 1 ORDER BY id
    """)
    assert pa.table(query.collect()).to_pydict() == {"id": [1, 2, 4], "n": [3, 3, 0]}


def test_composite_key_and_filtered_matches(session):
    session.register("bins", pa.table({"site": [1, 1, 2], "slot": [1, 2, 1]}), primary_key=["site", "slot"])
    session.register("parts", pa.table({
        "s": [1, 1, 1, 1, 1, 2, 2],
        "k": [1, 1, 1, 2, 2, 1, None],
        "ok": [True, True, True, False, True, None, True],
    }))
    query = session.sql("""
        SELECT site, slot, count(s) AS n FROM bins LEFT JOIN parts ON site = s AND slot = k AND ok
        GROUP BY site, slot ORDER BY site, slot
    """)
    result = query.collect(profile=True)
    assert pa.table(result).to_pydict() == {"site": [1, 1, 2], "slot": [1, 2, 1], "n": [3, 1, 0]}
    assert [op["rows_out"] for op in result.profile.operators if op["name"] == "HashJoin"] == [3]


@pytest.mark.parametrize(("predicate", "ids"), [
    ("EXISTS (SELECT 1 FROM offers WHERE owner = t.id AND qty <> t.n)", [2]),
    ("NOT EXISTS (SELECT 1 FROM offers WHERE owner = t.id AND qty <> t.n)", [1, 3, 4]),
    ("n IN (SELECT qty FROM offers WHERE owner = t.id)", [1, 4]),
    ("n NOT IN (SELECT qty FROM offers WHERE owner = t.id)", [2]),
])
def test_correlated_witnesses_after_grouping(session, predicate, ids):
    # Store 3 has a single NULL offer. IN and NOT IN are both unknown.
    session.register("offers", pa.table({"owner": [1, 1, 2, 3, 4, None], "qty": [2, None, 7, None, 0, 1]}))
    result = session.sql(f"""
        SELECT id FROM (
            SELECT id, count(units) AS n FROM stores LEFT JOIN sales ON id = store GROUP BY id
        ) t WHERE {predicate}
        ORDER BY id
    """)
    assert pa.table(result.collect())["id"].to_pylist() == ids


def test_duplicate_preserved_rows_without_a_key(session):
    session.register("tags", pa.table({"id": [1, 1, 4, 4]}))
    result = session.sql("""
        SELECT id, count(store) AS matches, count(*) AS n
        FROM tags LEFT JOIN sales ON id = store GROUP BY id ORDER BY id
    """)
    assert pa.table(result.collect()).to_pydict() == {"id": [1, 4], "matches": [6, 0], "n": [6, 2]}


@pytest.mark.parametrize(("sql", "expected"), [
    ("SELECT area, count(store) FROM stores LEFT JOIN sales ON id = store GROUP BY area ORDER BY area", [4, 2, 0]),
    ("SELECT id, count(*) FROM stores LEFT JOIN sales ON id = store AND area < units GROUP BY id ORDER BY id",
     [2, 1, 1, 1]),
    ("SELECT id, count(*) FROM stores LEFT JOIN sales ON id = store WHERE units IS NULL GROUP BY id ORDER BY id",
     [1, 2, 1]),
    ("SELECT id, count(area) FROM stores LEFT JOIN sales ON id = store GROUP BY id ORDER BY id", [3, 1, 2, 0]),
    ("SELECT id, count(*) FROM stores LEFT JOIN sales ON id = store GROUP BY id, units ORDER BY id, units",
     [2, 1, 1, 2, 1]),
])
def test_join_multiplicity_and_filters(session, sql, expected):
    assert pa.table(session.sql(sql).collect()).column(1).to_pylist() == expected


def test_empty_inputs(session):
    session.register("empty", pa.table({"k": pa.array([], pa.int64())}), primary_key=["k"])
    result = session.sql("SELECT id, count(k), count(*) FROM stores LEFT JOIN empty ON id = k GROUP BY id")
    table = pa.table(result.collect())
    assert table.column(1).to_pylist() == [0, 0, 0, 0]
    assert table.column(2).to_pylist() == [1, 1, 1, 1]
    result = session.sql("SELECT k, count(store) FROM empty LEFT JOIN sales ON k = store GROUP BY k")
    assert pa.table(result.collect()).num_rows == 0


def test_unmatched_rows_cannot_overflow(session):
    session.register("debits", pa.table({
        "store": [1, 1, 2, 7, 7],
        "amount": pa.array([Decimal(1), Decimal(2), None, Decimal("9" * 38), Decimal(1)], pa.decimal128(38, 0)),
    }))
    result = session.sql("""
        SELECT id, sum(amount) FROM stores LEFT JOIN debits ON id = store GROUP BY id ORDER BY id
    """)
    assert pa.table(result.collect()).column(1).to_pylist() == [Decimal(3), None, None, None]
