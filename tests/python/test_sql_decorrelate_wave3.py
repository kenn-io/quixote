"""The plan that reads joined rows once for a scalar aggregate, and that of NOT IN without NULLs. More answers are in
tests/sql_templates/declared_keys.py."""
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
