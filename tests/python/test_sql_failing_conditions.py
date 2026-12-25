"""Conditions that can fail keep their place in a query, and all others may move."""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as s:
        n = 60
        s.register("sales", s.from_arrow(pa.table({"day": [i % 10 for i in range(n)], "item": [i % 12 for i in range(n)],
                                                   "shop": [i % 7 for i in range(n)], "price": [i / 4 for i in range(n)]})).collect())
        s.register("days", s.from_arrow(pa.table({"day": range(10), "month": [i // 3 for i in range(10)]})).collect())
        s.register("items", s.from_arrow(pa.table({"item": range(12), "code": [f"{10 + i % 5}-{i}" for i in range(12)], "text": ["7"] * 11 + ["x"],
                                                   "limit_": [float(i) for i in range(12)], "pack": [i % 4 for i in range(12)]})).collect())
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
    assert joins and max(op["build_rows"] for op in joins) < 60
    rows = session.sql(f"SELECT {MOVES[name]} AS ok {JOIN}").to_arrow()["ok"].to_pylist()
    assert pa.table(result)["n"].to_pylist() == [sum(map(bool, rows))]


def largest_join(result):
    joins = [op["rows_out"] for op in result.profile.operators if op["name"] == "HashJoin"]
    assert len(joins) == 2
    return max(joins)


NUMBERS = {
    "month": "month",
    "rank": "rank() OVER (PARTITION BY shop, item ORDER BY month)",
    "dense_rank": "dense_rank() OVER (PARTITION BY item, shop ORDER BY month DESC)",
    "row_number": "row_number() OVER (PARTITION BY shop, item ORDER BY sum(price))",
}


@pytest.mark.parametrize("name", NUMBERS)
def test_a_free_join_order_starts_with_a_key_that_is_unique(session, name):
    # Each month meets the month before and the month after it. These two agree in shop and item, but nothing says
    # which months they are, so a join of the two alone gives every pair of months.
    rows = [(f"shop {s}", f"item {i}", m, 1.0 + s + i + m) for s in range(2) for i in range(2) for m in range(4)]
    session.register("months", session.from_arrow(pa.table(list(map(list, zip(*rows))), ["shop", "item", "month", "price"])).collect())
    result = session.sql(f"""WITH m AS (SELECT sum(price) AS total, {NUMBERS[name]} AS number, item, shop FROM months GROUP BY shop, item, month)
        SELECT count(*) AS n FROM m a, m b, m c
        WHERE a.shop = b.shop AND a.item = b.item AND a.shop = c.shop AND a.item = c.item AND a.number = b.number + 1
          AND a.number = c.number - 1 AND abs(a.total - b.total) / c.total > 0""").collect(profile=True)
    assert largest_join(result) <= len(rows)
    assert pa.table(result)["n"].to_pylist() == [2 * 2 * 2]


# Nothing here says that a row of g meets at most one of w. It meets all of them.
REPEATED = {
    "one_of_two_keys": ("SELECT one FROM ones GROUP BY one, id", "g.n = w.one"),
    "a_rank_with_ties": ("SELECT one, rank() OVER (PARTITION BY one ORDER BY count(*)) AS place FROM ones GROUP BY one, id",
                         "g.n = w.one AND g.m = w.place"),
    "integers_as_doubles": ("SELECT large FROM (SELECT 4611686018427387904 + id AS large FROM ones) GROUP BY large", "g.large = w.large"),
    "integers_as_computed_doubles": ("SELECT large FROM (SELECT 4611686018427387904 + id AS large FROM ones) GROUP BY large",
                                     "g.large + g.m - 1 = w.large"),
    "decimals_as_doubles": ("SELECT large FROM (SELECT CAST('1' || repeat('0', 28) || ten_more AS DECIMAL(38, 0)) AS large FROM ones) GROUP BY large",
                            "g.larger = w.large"),
    "a_cast_that_gives_null": ("SELECT rank() OVER (ORDER BY digit) AS place FROM"
                               " (SELECT TRY_CAST(ten_more AS DECIMAL(1, 0)) AS digit FROM ones GROUP BY ten_more)", "g.m = w.place"),
}


@pytest.mark.parametrize("name", REPEATED)
def test_a_join_order_stays_if_no_key_is_known_to_be_unique(session, name):
    # Only one x is in both g and h. A join of g and w first gives all pairs of their rows.
    n = 20
    session.register("some", session.from_arrow(pa.table({"x": range(n), "y": [i % 7 for i in range(n)]})).collect())
    session.register("others", session.from_arrow(pa.table({"x": range(n - 1, 2 * n - 1), "y": [i % 5 for i in range(n)]})).collect())
    session.register("ones", session.from_arrow(pa.table({"one": [1] * n, "id": range(n), "ten_more": range(10, 10 + n)})).collect())
    w, condition = REPEATED[name]
    result = session.sql(f"""WITH g AS (SELECT x, y, count(*) AS n, min(1) AS m, min(4611686018427387904e0) AS large, min(1e30) AS larger
                                        FROM some GROUP BY x, y),
            h AS (SELECT x, y FROM others GROUP BY x, y), w AS ({w})
        SELECT count(*) AS n FROM g, h, w WHERE g.x = h.x AND {condition}""").collect(profile=True)
    assert largest_join(result) <= n
    assert pa.table(result)["n"].to_pylist() == [n]


def test_a_text_is_not_computed_for_a_whole_table_to_help_a_join(session):
    # Every item passes the part of the OR that is about it alone. The join leaves few rows to compute a text for.
    query = """SELECT count(*) AS n FROM items, shops WHERE items.item = shops.shop AND
        ((left(items.code, 1) = '1' AND shops.size = 1) OR (left(items.code, 1) = '1' AND shops.size = 2))"""
    result = session.sql(query).collect(profile=True)
    assert pa.table(result)["n"].to_pylist() == [2]
    join = next(op for op in result.profile.operators if op["name"] == "HashJoin")
    assert not any(op["name"] == "Filter" and op["rows_in"] == 12 for op in result.profile.operators)
    assert join["rows_in"] <= 12 + 7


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
