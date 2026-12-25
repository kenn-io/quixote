"""Conditions that can fail keep their place in a query, and all others may move."""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as s:
        n = 3000
        s.register("sales", s.from_arrow(pa.table({"day": [i % 100 for i in range(n)], "item": [i % 60 for i in range(n)],
                                                   "shop": [i % 7 for i in range(n)], "price": [i / 4 for i in range(n)]})).collect())
        s.register("days", s.from_arrow(pa.table({"day": range(100), "month": [i // 30 for i in range(100)]})).collect())
        s.register("items", s.from_arrow(pa.table({"item": range(60), "code": [f"{10 + i % 5}-{i}" for i in range(60)], "text": ["7"] * 59 + ["x"],
                                                   "limit_": [float(i) for i in range(60)], "pack": [i % 4 for i in range(60)]})).collect())
        s.register("shops", s.from_arrow(pa.table({"shop": range(7), "zip": [f"{10 + i}999" for i in range(7)], "size": range(7),
                                                   "rate": pa.array(range(7), pa.int32()).cast(pa.decimal128(12, 2))})).collect())
        yield s


JOIN = ("FROM days, sales, items, shops WHERE days.day = sales.day AND sales.item = items.item AND sales.shop = shops.shop AND days.day = 3")
MOVES = {
    "plain": "code <> zip",
    "substring": "substring(code, 1, 2) <> substring(zip, 1, 2)",
    "left_and_right": "left(code, 2) <> right(zip, 2)",
    "float_product": "limit_ <= 0.5 * price",
    "integer_sum": "pack + size > 1",
    "decimal_as_double": "rate <= 0.5e0 * price",
    "modulo_by_a_number": "(pack + size) % 3 > 0",
}


@pytest.mark.parametrize("name", MOVES)
def test_a_condition_that_cannot_fail_leaves_the_join_order_free(session, name):
    query = session.sql(f"SELECT count(*) AS n {JOIN} AND {MOVES[name]}")
    result = query.collect(profile=True)
    joins = [op for op in result.profile.operators if op["name"] == "HashJoin"]
    # In the order of the FROM clause, the first join would keep all sales in its hash table.
    assert joins and max(op["build_rows"] for op in joins) < 3000
    rows = session.sql(f"SELECT {MOVES[name]} AS ok {JOIN}").to_arrow()["ok"].to_pylist()
    assert pa.table(result)["n"].to_pylist() == [sum(map(bool, rows))]


def test_a_free_join_order_still_compares_all_keys_early(session):
    # Each row of a month meets the month before and the month after it. These two have shop and item in common,
    # but no month, so a join of the two alone gives every pair of months.
    rows = [(f"shop {s}", f"item {i}", m, 1.0 + s + i + m) for s in range(5) for i in range(20) for m in range(12)]
    session.register("months", session.from_arrow(pa.table(list(map(list, zip(*rows))), ["shop", "item", "month", "total"])).collect())
    result = session.sql("""SELECT count(*) AS n FROM months a, months b, months c
        WHERE a.shop = b.shop AND a.item = b.item AND a.shop = c.shop AND a.item = c.item AND a.month = b.month + 1
          AND a.month = c.month - 1 AND abs(a.total - b.total) / c.total > 0""").collect(profile=True)
    joins = [op["rows_out"] for op in result.profile.operators if op["name"] == "HashJoin"]
    assert len(joins) == 2 and max(joins) <= len(rows)
    assert pa.table(result)["n"].to_pylist() == [5 * 20 * 10]


FAILS = {
    "division_by_zero": ("price // pack > size", "division"),
    "modulo_by_zero": ("price * 4 >= 0 AND size % pack >= 0", "modulo"),
    "text_that_is_no_number": ("CAST(text AS INTEGER) > size", "invalid cast"),
    "cast_out_of_range": ("CAST(limit_ * 1e10 AS INTEGER) > size", "overflow|fit|range"),
    "decimal_overflow": ("CAST(pack AS DECIMAL(38, 0)) * CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)) > size", "overflow|precision|range"),
}


@pytest.mark.parametrize("name", FAILS)
def test_a_condition_that_fails_still_fails(session, name):
    condition, message = FAILS[name]
    join = "FROM sales, items, shops WHERE sales.item = items.item AND sales.shop = shops.shop"
    with pytest.raises((ValueError, ArithmeticError), match=message):
        session.sql(f"SELECT count(*) {join} AND {condition}").collect()


GUARDED = {
    "before_the_join": "pack <> 0 AND size // pack >= 0",
    "with_a_sum_between": "pack + 0 <> 0 AND (size + 1) // pack >= 0",
    "with_a_text_between": "text <> 'x' AND substring(code, 1, 1) = '1' AND CAST(text AS INTEGER) > size",
}


@pytest.mark.parametrize("name", GUARDED)
def test_a_condition_before_one_that_can_fail_still_guards_it(session, name):
    join = "FROM sales, items, shops WHERE sales.item = items.item AND sales.shop = shops.shop"
    rows = session.sql(f"SELECT pack, size, text, code {join}").to_arrow().to_pylist()
    expected = {"before_the_join": lambda r: r["pack"] != 0, "with_a_sum_between": lambda r: r["pack"] != 0,
                "with_a_text_between": lambda r: r["text"] != "x" and r["code"][0] == "1" and 7 > r["size"]}[name]
    assert session.sql(f"SELECT count(*) AS n {join} AND {GUARDED[name]}").to_arrow()["n"].to_pylist() == [sum(map(expected, rows))]
