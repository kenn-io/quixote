"""What the planner puts between two joins."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        s.register("lines", pa.table({
            "ord": [1, 1, 2, 3, None], "part": [10, 20, 10, 30, 10], "qty": [5, 6, 7, 8, 9]}))
        s.register("orders", pa.table({
            "id": [1, 2, 3, 4], "cust": [7, 8, 7, 8]}))
        s.register("custs", pa.table({"cid": [7, 8], "name": ["ann", "bob"]}))
        s.register("parts", pa.table({"pid": [10, 20, 30], "label": ["bolt", "nut", None]}))
        yield s


def test_no_projection_between_joins_on_plain_columns(session):
    result = session.sql("""
        SELECT name, label, sum(qty) AS total FROM lines JOIN orders ON ord = id JOIN custs ON cust = cid
        JOIN parts ON part = pid GROUP BY name, label ORDER BY total
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {
        "name": ["ann", "ann", "bob", "ann"], "label": ["bolt", "nut", "bolt", None], "total": [5, 6, 7, 8]}
    ops = {op["id"]: op for op in result.profile.operators}
    joins = {i for i, op in ops.items() if op["name"] == "HashJoin"}
    assert len(joins) == 3
    fed_by_a_join = {op["parent_id"] for i, op in ops.items() if i in joins}
    assert [ops[i]["name"] for i in fed_by_a_join if ops[i]["name"] == "Project" and ops[i]["parent_id"] in joins] == []
