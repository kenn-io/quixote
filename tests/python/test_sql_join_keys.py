"""The columns SQL joins compare, and what the planner puts between two joins."""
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
            "id": [1, 2, 3, 4], "cust": [7, 8, 7, 8], "twin": pa.array([1, 0, 3, 4], pa.int32())}))
        s.register("custs", pa.table({"cid": [7, 8], "name": ["ann", "bob"]}))
        s.register("parts", pa.table({"pid": [10, 20, 30], "label": ["bolt", "nut", None]}))
        yield s


def rows(query):
    return [tuple(row.values()) for row in pa.table(query.collect()).to_pylist()]


@pytest.mark.parametrize(("sql", "expected"), [
    # One column in two comparisons. The planner cannot make one of them, because `twin` is an int32.
    ("SELECT ord, qty FROM lines JOIN orders ON ord = id AND ord = twin ORDER BY qty", [(1, 5), (1, 6), (3, 8)]),
    # Two plain columns, and a computed key beside a plain one.
    ("SELECT id, name FROM orders JOIN custs ON cust = cid ORDER BY id", [(1, "ann"), (2, "bob"), (3, "ann"), (4, "bob")]),
    ("SELECT ord, id FROM lines JOIN orders ON ord + 1 = id AND part = 10 * id - 10 ORDER BY ord", [(1, 2), (3, 4)]),
    # The key itself is selected, from either side, and not selected at all.
    ("SELECT id, ord, part FROM lines JOIN orders ON ord = id WHERE qty = 7", [(2, 2, 10)]),
    ("SELECT count(*) FROM lines JOIN orders ON ord = id", [(4,)]),
    # A table joined to itself, and a CTE read twice, with an int64 and an int32 key.
    ("SELECT a.qty, b.qty FROM lines a JOIN lines b ON a.ord = b.ord WHERE a.qty < b.qty", [(5, 6)]),
    ("WITH w AS (SELECT * FROM orders) SELECT a.id FROM w a JOIN w b ON a.id = b.twin ORDER BY 1", [(1,), (3,), (4,)]),
])
def test_joins_on_columns_of_their_inputs(session, sql, expected):
    assert rows(session.sql(sql)) == expected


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
