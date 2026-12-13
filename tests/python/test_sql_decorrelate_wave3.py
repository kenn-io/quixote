"""Reusing joined rows for scalar aggregates and simplifying NOT IN filters."""

from decimal import Decimal

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        s.register("shops", pa.table({
            "id": [1, 2, 3, 4, 5, 6, 7, 8],
            "area": ["a", "b", "c", "d", "e", "f", "g", "h"],
        }), primary_key=["id"])
        s.register("vendors", pa.table({"id": [10, 20, 30], "active": [True, False, True]}),
                   primary_key=["id"])
        s.register("offers", pa.table({
            "shop": [1, 1, 1, 1, 1, 2, 3, 4, 5, 6, 7, 8, None],
            "vendor": [10, 10, 30, 20, None, 10, 30, 10, 10, 10, 10, 10, 10],
            "alt": [20, 20, 10, 30, 10, 10, 30, 10, 10, 10, 10, 10, 10],
            "price": [5, 5, None, 2, 1, 4, 3, 4, 5, 6, 7, 8, 0],
        }))
        yield s


@pytest.mark.parametrize(("aggregate", "value"), [
    ("min(amount)", 5), ("max(amount)", 5), ("count(*)", 3), ("count(amount)", 2),
])
def test_same_filtered_joins_across_aliases(session, aggregate, value):
    result = session.sql(f"""
        SELECT o.vendor, (SELECT {aggregate}
            FROM vendors v2 JOIN offers AS i(s, v, a, amount) ON v2.id = i.v
            WHERE v2.active AND i.s = sh.id) AS answer
        FROM offers o JOIN shops sh ON sh.id = o.shop JOIN vendors v ON o.vendor = v.id
        WHERE sh.area = 'a' AND v.active ORDER BY o.vendor
    """).collect(profile=True)
    table = pa.table(result)
    assert table.to_pydict() == {"vendor": [10, 10, 30], "answer": [value] * 3}
    assert table.schema.field("answer").type == pa.int64()
    assert sum(op["name"] == "TableScan" for op in result.profile.operators) == 3


def test_identical_filters_on_both_reads(session):
    result = session.sql("""
        SELECT o.vendor, (SELECT count(*) FROM offers i
            WHERE i.shop = sh.id AND i.vendor <> 20) AS n
        FROM offers o JOIN shops sh ON sh.id = o.shop
        WHERE sh.area = 'a' AND o.vendor <> 20 ORDER BY o.vendor
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {"vendor": [10, 10, 30], "n": [3, 3, 3]}
    assert sum(op["name"] == "TableScan" for op in result.profile.operators) == 2


@pytest.mark.parametrize(("join", "predicate", "expected"), [
    ("i.vendor = v2.id", "NOT v2.active", [2, 2, 2]),
    ("i.alt = v2.id", "v2.active", [1, 1, 1]),
    ("i.vendor = v2.id", "v2.active AND i.price > 5", [None, None, None]),
    ("i.vendor = v2.id", "v2.active AND i.vendor = o.vendor", [5, 5, None]),
])
def test_different_join_keys_or_filters(session, join, predicate, expected):
    result = session.sql(f"""
        SELECT o.vendor, (SELECT min(i.price) FROM offers i JOIN vendors v2 ON {join}
            WHERE {predicate} AND i.shop = sh.id) AS price
        FROM offers o JOIN shops sh ON sh.id = o.shop JOIN vendors v ON o.vendor = v.id
        WHERE sh.area = 'a' AND v.active ORDER BY o.vendor
    """).collect()
    assert pa.table(result)["price"].to_pylist() == expected


def test_lookup_key_must_be_unique(session):
    session.register("tags", pa.table({"shop": [1, 1, 2], "tag": ["a", "a", "b"]}))
    result = session.sql("""
        SELECT (SELECT count(*) FROM offers i JOIN vendors w ON i.vendor = w.id
                WHERE i.shop = t.shop AND w.active) AS n
        FROM offers o JOIN vendors v ON o.vendor = v.id JOIN tags t ON o.shop = t.shop
        WHERE v.active AND t.tag = 'a'
    """).collect()
    assert pa.table(result)["n"].to_pylist() == [3] * 6


def test_composite_lookup_and_null_keys(session):
    session.register("bins", pa.table({
        "shop": [1, 1, 2, 3, 4, 5, 6, 7], "vendor": [10, 30, 10, 30, 10, 10, 10, 10],
    }), primary_key=["shop", "vendor"])
    result = session.sql("""
        SELECT o.vendor, (SELECT count(*) FROM offers i JOIN vendors w ON w.id = i.alt
            WHERE i.shop = b.shop AND i.vendor = b.vendor) AS n
        FROM bins b JOIN offers o ON o.shop = b.shop AND o.vendor = b.vendor
        JOIN vendors v ON v.id = o.alt WHERE b.shop = 1 ORDER BY o.vendor
    """).collect(profile=True)
    assert pa.table(result).to_pydict() == {"vendor": [10, 10, 30], "n": [2, 2, 1]}
    assert sum(op["name"] == "TableScan" for op in result.profile.operators) == 3

    # A lookup by both columns may drop some of a shop's offers.
    result = session.sql("""
        SELECT o.vendor, (SELECT count(*) FROM offers i JOIN vendors w ON w.id = i.vendor
            WHERE i.shop = b.shop) AS n
        FROM bins b JOIN offers o ON o.shop = b.shop AND o.vendor = b.vendor
        JOIN vendors v ON v.id = o.vendor WHERE b.shop = 1 ORDER BY o.vendor
    """).collect()
    assert pa.table(result).to_pydict() == {"vendor": [10, 10, 30], "n": [4, 4, 4]}


def test_empty_inputs_and_absent_groups(session):
    session.register("empty", pa.table({"id": pa.array([], pa.int64())}), primary_key=["id"])
    query = """
        SELECT o.shop,
            (SELECT min(i.price) FROM offers i JOIN empty e ON e.id = i.vendor WHERE i.shop = o.shop) AS lo,
            (SELECT count(*) FROM offers i JOIN empty e ON e.id = i.vendor WHERE i.shop = o.shop) AS n,
            (SELECT i.price FROM offers i JOIN empty e ON e.id = i.vendor WHERE i.shop = o.shop) AS price
        FROM offers o {join} WHERE o.shop IS NULL
    """
    assert pa.table(session.sql(query.format(join="")).collect()).to_pylist() == [
        {"shop": None, "lo": None, "n": 0, "price": None}
    ]
    empty = query.format(join="JOIN empty z ON z.id = o.shop")
    assert pa.table(session.sql(empty).collect()).num_rows == 0


@pytest.mark.parametrize(("predicate", "vendors"), [
    ("NOT EXISTS (SELECT 1 FROM offers x WHERE x.shop = sh.id AND x.vendor = o.vendor AND x.price < 5)",
     [10, 10, 30]),
    ("o.vendor NOT IN (SELECT x.vendor FROM offers x WHERE x.shop = sh.id AND x.price < 5)", []),
])
def test_nullable_witnesses_after_scalar_filter(session, predicate, vendors):
    result = session.sql(f"""
        SELECT o.vendor FROM offers o JOIN shops sh ON sh.id = o.shop JOIN vendors v ON o.vendor = v.id
        WHERE sh.area = 'a' AND v.active AND (SELECT count(*) FROM offers i JOIN vendors w
            ON w.id = i.vendor WHERE i.shop = sh.id AND w.active) = 3 AND {predicate}
        ORDER BY o.vendor
    """).collect()
    assert pa.table(result)["vendor"].to_pylist() == vendors


def test_only_demanded_rows_can_overflow(session):
    amounts = pa.array([Decimal(3), Decimal("9" * 38), Decimal(1), Decimal(1), Decimal("9" * 38)],
                       pa.decimal128(38, 0))
    session.register("fees", pa.table({"shop": [1, 2, 2, 1, None], "vendor": [10, 10, 10, 20, 10],
                                       "amount": amounts}))
    query = """
        SELECT (SELECT sum(i.amount) FROM fees i JOIN vendors w ON i.vendor = w.id
                WHERE i.shop = sh.id AND w.active) AS total
        FROM fees f JOIN shops sh ON f.shop = sh.id JOIN vendors v ON f.vendor = v.id
        WHERE sh.area = '{area}' AND v.active
    """
    assert pa.table(session.sql(query.format(area="a")).collect())["total"].to_pylist() == [Decimal(3)]
    with pytest.raises(ValueError, match="overflow"):
        session.sql(query.format(area="b")).collect()


@pytest.mark.parametrize(("correlation", "expected"), [
    ("", [2, 2]),
    ("WHERE i.site = o.site AND i.lane = o.lane", [2, 2, 3, 4]),
])
@pytest.mark.parametrize(("copies", "join"), [(1, "anti"), (2, "right_anti")])
def test_not_in_with_required_values(session, correlation, expected, copies, join):
    schema = pa.schema([pa.field("item", pa.int32(), nullable=False),
                        pa.field("site", pa.int64()), pa.field("lane", pa.int64())])
    session.register("stock", pa.table([[1, 2, 2, 3, 4], [1, 1, 1, None, 2], [1, 1, 1, 1, 1]], schema=schema))
    sold = pa.table([[1, 1, 3, 4], [1, 1, None, 2], [1, 1, 1, 2]], schema=schema)
    session.register("sold", pa.concat_tables([sold] * copies))
    result = session.sql(f"""
        SELECT item FROM stock o WHERE item NOT IN (SELECT i.item FROM sold i {correlation})
        ORDER BY item
    """).collect(profile=True)
    assert pa.table(result)["item"].to_pylist() == expected
    assert [op["detail"] for op in result.profile.operators if op["name"] == "HashJoin"] == [join]


@pytest.mark.parametrize(("probe", "value", "where", "expected"), [
    ("id", "id", "", [2]),
    ("id", "id", "WHERE id < 0", [1, 2]),
    ("NULLIF(id, 2)", "id", "", []),
    ("NULLIF(id, 2)", "id", "WHERE id < 0", [1, 2]),
    ("id", "NULLIF(id, 1)", "", []),
    ("id", "try_cast('bad' AS INTEGER)", "", []),
])
def test_not_in_uses_projected_nullability(session, probe, value, where, expected):
    schema = pa.schema([pa.field("id", pa.int32(), nullable=False)])
    session.register("items", pa.table([[1, 2]], schema=schema))
    session.register("returned", pa.table([[1, 1, 3]], schema=schema))
    result = session.sql(f"""
        SELECT id FROM items WHERE {probe} NOT IN (SELECT {value} FROM returned {where})
        ORDER BY id
    """).collect()
    assert pa.table(result)["id"].to_pylist() == expected


def test_not_in_still_evaluates_checked_expressions(session):
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False)])
    session.register("items", pa.table([[2]], schema=schema))
    session.register("returns", pa.table([[1, 1, 2]], schema=schema))
    query = "SELECT id FROM items WHERE id NOT IN (SELECT 10 % (id - 1) FROM returns {clause})"
    with pytest.raises(ValueError, match="division by zero"):
        session.sql(query.format(clause="")).collect()
    result = session.sql(query.format(clause="WHERE id > 1")).collect(profile=True)
    assert pa.table(result)["id"].to_pylist() == [2]
