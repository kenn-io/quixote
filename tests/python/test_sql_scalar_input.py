"""A group and a scalar aggregate can read the same filtered join. More answers are in tests/sql_templates/declared_keys.py."""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        s.register("departments", pa.table({"id": [1, 2, 3], "region": ["a", "a", "b"]}), primary_key=["id"])
        s.register("items", pa.table({
            "dept": [1, 1, 1, 2, 2, 3, None, 4],
            "alt": [17, 3, 3, 2, 2, 1, 3, 4],
            "price": [5, 5, None, 3, None, 50, 9, 1],
        }))
        yield s


def test_share_filtered_join_across_aliases(session):
    query = session.sql("""
        SELECT dept, sum(price) AS total FROM items JOIN departments ON dept = id
        WHERE region = 'a' GROUP BY dept HAVING sum(price) > (
            SELECT max(p) FROM items AS i(d, a, p) JOIN departments AS r ON i.d = r.id
            WHERE r.region = 'a')
    """)
    result = query.collect(profile=True)
    assert pa.table(result).to_pydict() == {"dept": [1], "total": [10]}
    assert sum(op["name"] == "TableScan" for op in result.profile.operators) == 2


def test_share_nested_lookups_with_different_aggregate_inputs(session):
    session.register("regions", pa.table({"code": ["a", "b"], "zone": [10, 20]}), primary_key=["code"])
    query = session.sql("""
        SELECT dept, sum(price) AS total FROM items, departments, regions
        WHERE dept = id AND region = code AND zone = 10
        GROUP BY dept HAVING sum(price) > (
            SELECT sum(alt) FROM items, departments, regions
            WHERE dept = id AND region = code AND zone = 10) / 2
    """)
    result = query.collect(profile=True)
    assert pa.table(result).num_rows == 0
    assert sum(op["name"] == "TableScan" for op in result.profile.operators) == 3
