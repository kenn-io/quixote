"""Reuse of aggregates already computed by a grouped IN subquery."""
from decimal import Decimal

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        s.register("shops", pa.table({"id": [1, 2, 3, 4], "label": ["a", "a", "b", "c"]}),
                   primary_key=["id"])
        s.register("sales", pa.table({
            "shop": [1, 1, 1, 2, 2, 3, 5, None],
            "units": pa.array([5, 5, None, 7, 8, None, 25, 40], pa.int16()),
            "cost": [1, 2, 3, 4, 5, 6, 7, 8],
        }))
        yield s


def test_reuse_aggregates_from_qualified_groups(session):
    query = session.sql("""
        SELECT id, label, sum(units) AS total, count(*) AS n, count(units) AS present
        FROM shops JOIN sales ON id = shop
        WHERE id IN (SELECT k FROM sales AS history(k, x, y) GROUP BY k
                     HAVING (sum(x) >= 10 OR count(x) = 0) AND count(*) > 0)
        GROUP BY id, label ORDER BY id
    """)
    result = query.collect(profile=True)
    table = pa.table(result)
    assert table.to_pydict() == {
        "id": [1, 2, 3], "label": ["a", "a", "b"],
        "total": [10, 15, None], "n": [3, 2, 1], "present": [2, 2, 0],
    }
    assert table.schema.field("total").type == pa.int64()
    assert table.schema.field("n") == pa.field("n", pa.int64(), nullable=False)
    assert query.explain().count("group [") == 1
    assert sum(op["name"] == "TableScan" for op in result.profile.operators) == 2


def test_reuse_decimal_after_lookup(session):
    # A larger regions table makes the planner join the shops to the
    # invoices first. It must still look up each group's region afterwards.
    session.register("regions", pa.table({
        "code": list("abcdefgh"), "place": ["east", "west", "north", "south", "nw", "ne", "sw", "se"],
    }), primary_key=["code"])
    session.register("invoices", pa.table({
        "store": [1, 1, 2, 3, 4, None],
        "price": pa.array([Decimal("9.05"), Decimal("9.05"), Decimal("7.00"), None,
                           Decimal("-0.01"), Decimal("50.00")], pa.decimal128(15, 2)),
    }))
    query = session.sql("""
        SELECT store, place, sum(price) AS total FROM invoices
        JOIN shops ON store = id JOIN regions ON label = code
        WHERE id IN (SELECT store FROM invoices GROUP BY store HAVING sum(price) > 7)
        GROUP BY store, place
    """)
    result = pa.table(query.collect())
    assert result.to_pydict() == {"store": [1], "place": ["east"], "total": [Decimal("18.10")]}
    assert result.schema.field("total").type == pa.decimal128(38, 2)
    assert query.explain().count("group [") == 1


def register_places(session):
    # Few enough rows that the planner joins the shops to them before the sales.
    # No region has the code "b", so shop 3 is dropped.
    session.register("regions", pa.table({"code": ["a", "c"], "area": [1, 9]}), primary_key=["code"])
    session.register("areas", pa.table({"number": [1, 2], "place": ["east", "west"]}), primary_key=["number"])


@pytest.mark.parametrize(("joins", "column"), [
    ("JOIN regions ON label = code", "area"),
    ("JOIN regions ON label = code JOIN areas ON area = number", "place"),
])
def test_reuse_when_the_filtered_table_is_joined_to_others_first(session, joins, column):
    register_places(session)
    query = session.sql(f"""
        SELECT id, label, {column}, sum(units) AS total, count(*) AS n
        FROM shops {joins} JOIN sales ON id = shop
        WHERE id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) >= 10 OR count(*) = 1)
        GROUP BY id, label, {column} ORDER BY id
    """)
    result = query.collect(profile=True)
    value = {"area": 1, "place": "east"}[column]
    assert pa.table(result).to_pydict() == {
        "id": [1, 2], "label": ["a", "a"], column: [value, value], "total": [10, 15], "n": [3, 2],
    }
    assert query.explain().count("group [") == 1
    scans = sum(op["name"] == "TableScan" for op in result.profile.operators)
    assert scans == 2 + joins.count("JOIN")


@pytest.mark.parametrize(("select", "condition", "expected"), [
    ("sum(units)", "area = 1", [10, 15]),
    ("sum(units)", "area = 9", []),
    ("sum(units)", "cost > 1", [5, 15]),
    ("sum(units + area)", "true", [12, 17]),
    ("sum(area)", "true", [3, 2]),
])
def test_filters_and_aggregates_over_the_other_tables_keep_their_values(session, select, condition, expected):
    register_places(session)
    query = session.sql(f"""
        SELECT id, area, {select} AS total FROM shops JOIN regions ON label = code JOIN sales ON id = shop
        WHERE {condition} AND id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) >= 10)
        GROUP BY id, area ORDER BY id
    """)
    assert pa.table(query.collect())["total"].to_pylist() == expected


@pytest.mark.parametrize(("condition", "expected"), [
    ("id IN (SELECT shop FROM sales WHERE cost > 1 GROUP BY shop HAVING sum(units) > 6)", [15]),
    ("id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) > 6) AND cost > 1", [5, 15]),
    ("id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(cost) > 4)", [10, 15, None]),
    ("id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) > 6 LIMIT 0)", []),
    ("id IN (SELECT shop + 1 FROM sales GROUP BY shop HAVING sum(units) > 6)", [15, None]),
    ("id NOT IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) > 6)", []),
    ("EXISTS (SELECT 1 FROM sales h WHERE h.shop = id AND h.cost > sales.cost)", [10, 7]),
])
def test_other_rows_or_aggregates_keep_their_own_values(session, condition, expected):
    query = session.sql(f"""
        SELECT id, sum(units) AS total FROM shops JOIN sales ON id = shop
        WHERE {condition} GROUP BY id ORDER BY id
    """)
    assert pa.table(query.collect())["total"].to_pylist() == expected


def test_outer_join_and_duplicate_matches(session):
    session.register("tags", pa.table({"ref": [1, 1, 2, 4]}))
    for join in ("LEFT", "INNER"):
        query = session.sql(f"""
            SELECT ref, sum(units) AS total FROM tags {join} JOIN sales ON ref = shop
            WHERE ref IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) > 6)
            GROUP BY ref ORDER BY ref
        """)
        assert pa.table(query.collect()).to_pydict() == {"ref": [1, 2], "total": [20, 15]}


def test_grouping_by_more_than_the_lookup_key(session):
    query = session.sql("""
        SELECT id, cost, sum(units) AS total FROM shops JOIN sales ON id = shop
        WHERE id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) = 10)
        GROUP BY id, cost ORDER BY cost
    """)
    assert pa.table(query.collect()).to_pydict() == {
        "id": [1, 1, 1], "cost": [1, 2, 3], "total": [5, 5, None],
    }


def test_empty_input_and_overflow_in_a_group_missing_from_the_lookup(session):
    amounts = pa.array([Decimal("9" * 38), Decimal(1)], pa.decimal128(38, 0))
    charges = pa.table({"shop": [7, 7], "amount": amounts})
    sql = """
        SELECT id, sum(amount) AS total FROM shops JOIN charges ON id = shop
        WHERE id IN (SELECT shop FROM charges GROUP BY shop HAVING sum(amount) > 0)
        GROUP BY id
    """
    session.register("charges", charges.slice(0, 0))
    assert pa.table(session.sql(sql).collect()).num_rows == 0
    session.register("charges", charges)
    with pytest.raises(ValueError, match="overflow"):
        session.sql(sql).collect()


def test_lookup_still_applies_other_filters(session):
    query = session.sql("""
        SELECT id, min(cost) AS first_cost, max(cost) AS latest FROM shops JOIN sales ON id = shop
        WHERE id <> 3 AND id IN (SELECT shop FROM sales GROUP BY shop HAVING max(cost) >= 3 AND min(cost) > 0)
        GROUP BY id ORDER BY id
    """)
    assert pa.table(query.collect()).to_pydict() == {"id": [1, 2], "first_cost": [1, 4], "latest": [3, 5]}
    assert query.explain().count("group [") == 1


@pytest.mark.parametrize(("aggregate", "expected"), [
    ("sum(DISTINCT units)", [5, 15]),
    ("sum(units) FILTER (WHERE cost > 1)", [5, 15]),
    ("count(*)", [3, 2]),
    ("avg(units)", [5.0, 7.5]),
])
def test_different_reductions_need_separate_groups(session, aggregate, expected):
    query = session.sql(f"""
        SELECT id, {aggregate} AS result FROM shops JOIN sales ON id = shop
        WHERE id IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) >= 10 AND count(units) > 0)
        GROUP BY id ORDER BY id
    """)
    assert pa.table(query.collect())["result"].to_pylist() == expected
    assert query.explain().count("group [") >= 2


def test_lossy_in_comparison_can_admit_more_keys(session):
    # Only the first account qualifies, but both keys compare equal as doubles.
    big = 2**53
    session.register("accounts", pa.table({"id": [big, big + 1, 2, 3]}), primary_key=["id"])
    session.register("bills", pa.table({"account": [big, big + 1], "price": [10, 1]}))
    query = session.sql("""
        SELECT id, sum(price) AS total FROM accounts JOIN bills ON account = id
        WHERE cast(id AS double) IN (SELECT account FROM bills GROUP BY account HAVING sum(price) > 5)
        GROUP BY id ORDER BY id
    """)
    assert pa.table(query.collect()).to_pydict() == {"id": [big, big + 1], "total": [10, 1]}


def test_same_columns_from_another_table_are_not_the_same_rows(session):
    session.register("returns", pa.table({"shop": [1, 1, 2], "units": pa.array([4, 5, 2], pa.int16())}))
    query = session.sql("""
        SELECT id, sum(units) AS total FROM shops JOIN sales ON id = shop
        WHERE id IN (SELECT shop FROM returns GROUP BY shop HAVING sum(units) > 5)
        GROUP BY id
    """)
    assert pa.table(query.collect()).to_pydict() == {"id": [1], "total": [10]}


def test_in_on_a_different_lookup_column(session):
    session.register("branches", pa.table({"id": [1, 2, 3, 4], "parent": [4, 1, 2, 3]}), primary_key=["id"])
    query = session.sql("""
        SELECT id, sum(units) AS total FROM branches JOIN sales ON id = shop
        WHERE parent IN (SELECT shop FROM sales GROUP BY shop HAVING sum(units) >= 10)
        GROUP BY id ORDER BY id
    """)
    assert pa.table(query.collect()).to_pydict() == {"id": [2, 3], "total": [15, None]}
