"""The plan of a grouping by a key of the preserved side of an outer join. More answers are in tests/sql_templates/declared_keys.py."""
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
