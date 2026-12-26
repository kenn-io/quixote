"""What the planner knows of the keys that come out of a UNION ALL, seen by the side that a later join keeps in a hash
table."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")


@pytest.fixture(scope="module")
def session(tmp_path_factory):
    folder = tmp_path_factory.mktemp("unions")
    new = {"item": pa.array(range(1000, 2000), pa.int64()), "maker": pa.array([i * 11 % 3000 for i in range(1000)], pa.int64())}
    files = {
        "old_items": {"item": pa.array(range(1000), pa.int64()), "maker": pa.array([i * 7 % 3000 for i in range(1000)], pa.int64())},
        "new_items": new,
        "narrow_items": new | {"item": new["item"].cast(pa.int32())},
        "items_with_nulls": new | {"item": pa.array([None if i == 1500 else i for i in range(1000, 2000)], pa.int64())},
        "sales": {"item": pa.array([i % 20 * 100 for i in range(200)], pa.int64())},
        "makers": {"maker": pa.array(range(3000), pa.int64())},
        # 2,000 rows for twenty items, a hundred for each.
        "orders": {"item": pa.array([i % 20 for i in range(2000)], pa.int64()), "shop": pa.array([i // 20 for i in range(2000)], pa.int64())},
        "stock": {"item": pa.array(range(3000), pa.int64()), "shop": pa.array([i % 100 for i in range(3000)], pa.int64())},
        "wanted": {"item": pa.array(range(20), pa.int64())},
        "shops": {"shop": pa.array(range(100), pa.int64())},
    }
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as s:
        for name, columns in files.items():
            pq.write_table(pa.table(columns), folder / f"{name}.parquet")
            s.register(name, folder / f"{name}.parquet")
        s.register("items_in_memory", pa.table(new))
        yield s


def joins(session, items):
    result = session.sql(f"""SELECT count(*) AS n FROM ({items}) AS items, sales, makers
        WHERE items.item = sales.item AND items.maker = makers.maker""").collect(profile=True)
    return pa.table(result)["n"].to_pylist(), sorted(op["build_rows"] for op in result.profile.operators if op["name"] == "HashJoin")


# The 200 sales leave as many of the items, or fewer. So the next join keeps these, and not the 3,000 makers or 2,000 items.
@pytest.mark.parametrize("items, rows", [
    ("SELECT * FROM old_items UNION ALL SELECT * FROM new_items", 200),
    ("SELECT * FROM old_items UNION ALL SELECT * FROM narrow_items", 200),
    ("SELECT * FROM old_items UNION ALL SELECT * FROM items_with_nulls", 190),
    ("SELECT * FROM old_items WHERE item < 500 UNION ALL SELECT * FROM old_items WHERE item >= 500 UNION ALL SELECT * FROM new_items", 200),
    # A side without rows has no values, so nobody has to know them.
    ("SELECT * FROM old_items UNION ALL SELECT * FROM new_items UNION ALL SELECT * FROM items_in_memory WHERE false", 200),
])
def test_a_union_knows_how_many_values_its_keys_have(session, items, rows):
    assert joins(session, items) == ([rows], sorted([rows, 200]))


@pytest.mark.parametrize("side", ["SELECT * FROM items_in_memory", "SELECT item + 0 * maker, maker FROM new_items"])
def test_a_side_without_statistics_leaves_the_union_without(session, side):
    assert joins(session, f"SELECT * FROM old_items UNION ALL {side}") == ([200], [200, 2000])


def test_many_values_in_one_side_do_not_hide_the_rows_of_the_other(session):
    # The orders have a hundred rows for each wanted item. The stock has one row for each of 3,000 items.
    result = session.sql("""SELECT count(*) AS n FROM (SELECT * FROM orders UNION ALL SELECT * FROM stock) AS moves, wanted, shops
        WHERE moves.item = wanted.item AND moves.shop = shops.shop""").collect(profile=True)
    assert pa.table(result)["n"].to_pylist() == [2020]
    assert sorted(op["build_rows"] for op in result.profile.operators if op["name"] == "HashJoin") == [20, 100]
