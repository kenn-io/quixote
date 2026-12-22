"""The keys a correlated subquery is evaluated for, taken from the outer query."""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    # With few outer rows and many groups, the planner evaluates only the groups they ask for.
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        s.register("moves", pa.table({
            "item": [i % 100 for i in range(400)],
            "place": [i % 4 for i in range(400)],
            "amount": [i % 100 + i // 100 for i in range(400)],
        }))
        yield s


# In "moves", item i was moved four times, always at place i % 4: item 7 by 34 in all, item 9
# by 42 and item 500 never.
STOCK = pa.table({"item": [7, 7, 9, 500], "place": [3, 1, 1, 0], "held": [8, 9, 99, 1]})


@pytest.mark.parametrize(("key", "distincts"), [
    ({"primary_key": ["item", "place"]}, 0),
    ({}, 1),
])
def test_unique_outer_keys_are_not_made_distinct_again(session, key, distincts):
    session.register("stock", STOCK, **key)
    query = session.sql("""
        SELECT item, place, held FROM stock AS s
        WHERE held < (SELECT sum(amount) FROM moves AS m WHERE m.item = s.item AND m.place = s.place)
        ORDER BY item, place
    """)
    assert pa.table(query.collect()).to_pylist() == [{"item": 7, "place": 3, "held": 8}]
    assert query.explain().count("distinct [") == distincts


def test_part_of_a_key_is_still_made_distinct(session):
    session.register("stock", STOCK, primary_key=["item", "place"])
    query = session.sql("""
        SELECT item, place FROM stock AS s
        WHERE held < (SELECT sum(amount) FROM moves AS m WHERE m.item = s.item) ORDER BY item, place
    """)
    assert pa.table(query.collect()).to_pydict() == {"item": [7, 7], "place": [1, 3]}
    assert query.explain().count("distinct [") == 1


def test_a_join_that_repeats_the_key_still_needs_distinct(session):
    session.register("items", pa.table({"id": [7, 9, 500], "low": [8, 99, 1]}), primary_key=["id"])
    session.register("tags", pa.table({"of": [7, 7, 9], "tag": ["a", "b", "c"]}))
    query = session.sql("""
        SELECT id, tag FROM items JOIN tags ON id = of
        WHERE low < (SELECT sum(amount) FROM moves WHERE item = id) ORDER BY id, tag
    """)
    assert pa.table(query.collect()).to_pydict() == {"id": [7, 7], "tag": ["a", "b"]}
    assert query.explain().count("distinct [") == 1
