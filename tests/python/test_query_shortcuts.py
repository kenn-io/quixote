"""head, with_columns, drop, between, names by keyword, and errors that say what to write instead."""
from datetime import date

import pyarrow as pa
import pytest

import quixote as qe
from quixote import col


@pytest.fixture
def trips():
    with qe.Session() as session:
        yield session.from_arrow(pa.table({
            "zone": ["b", "a", "b", "c", "a", "c"], "fare": [10, 20, 30, 40, 50, 60], "tip": [1, 2, None, 4, 5, 6]}))


def rows(query):
    return pa.table(query.collect()).to_pydict()


def test_head_keeps_the_first_rows(trips):
    assert rows(trips.select("fare").head()) == {"fare": [10, 20, 30, 40, 50]}
    assert rows(trips.select("fare").head(2)) == {"fare": [10, 20]}
    assert rows(trips.select("fare").head(n=0)) == {"fare": []}
    for n in (-1, 1.5, True, None):
        with pytest.raises((TypeError, OverflowError)):
            trips.head(n)


def test_with_columns_adds_at_the_end_and_replaces_in_place(trips):
    added = trips.with_columns((col("fare") * 2).alias("double"), total=col("fare") + col("tip"))
    assert added.schema.names == ("zone", "fare", "tip", "double", "total")
    assert rows(added)["double"] == [20, 40, 60, 80, 100, 120]
    assert rows(added)["total"] == [11, 22, None, 44, 55, 66]
    # Both read the columns as they were before.
    swapped = trips.with_columns(one=1, tip="fare", fare=col("tip"))
    assert swapped.schema.names == ("zone", "fare", "tip", "one")
    assert rows(swapped.head(2)) == {"zone": ["b", "a"], "fare": [1, 2], "tip": [10, 20], "one": [1, 1]}
    assert trips.with_columns().schema == trips.schema


def test_with_columns_refuses_what_would_lose_rows_or_names(trips):
    with pytest.raises(ValueError, match="duplicate output field: x"):
        trips.with_columns(col("fare").alias("x"), x=col("tip"))
    # Every column is replaced, so nothing else would tell that one row is left.
    for query in (trips, trips.select("fare")):
        for total in (col("fare").sum(), col("fare") - col("fare").avg()):
            with pytest.raises(ValueError, match=r"with_columns\(\) keeps all rows.*window\(\)"):
                query.with_columns(fare=total)


def test_drop_leaves_the_others_in_order(trips):
    assert rows(trips.drop("zone", "tip").head(2)) == {"fare": [10, 20]}
    assert trips.drop("fare").schema.names == ("zone", "tip")
    assert trips.drop().schema == trips.schema
    with pytest.raises(ValueError, match="unknown field: fares"):
        trips.drop("fare", "fares")
    with pytest.raises(ValueError, match="at least one column"):
        trips.drop("zone", "fare", "tip")
    with pytest.raises(TypeError, match="an argument of its own"):
        trips.drop(["zone", "tip"])


def test_between_has_both_ends(trips):
    assert rows(trips.filter(col("fare").between(20, 40)).select("fare")) == {"fare": [20, 30, 40]}
    assert rows(trips.filter(~col("fare").between(20, 40)).select("fare")) == {"fare": [10, 50, 60]}
    assert rows(trips.filter(col("fare").between(low=40, high=20)).select("fare")) == {"fare": []}
    assert rows(trips.select(x=col("tip").between(2, col("fare") / 10)))["x"] == [False, True, None, True, True, True]
    assert rows(trips.filter(col("zone").between("a", "b")).select("zone")) == {"zone": ["b", "a", "b", "a"]}
    days = trips.select(day=qe.lit(date(2026, 1, 31)))
    assert rows(days.filter(col("day").between(date(2026, 1, 1), date(2026, 1, 31))))["day"] == [date(2026, 1, 31)] * 6


def test_keywords_name_the_outputs_of_select_and_agg(trips):
    assert rows(trips.select("zone", total=col("fare") + 1, place="zone").head(1)) == {"zone": ["b"], "total": [11], "place": ["b"]}
    assert rows(trips.select(highest=col("fare").max())) == {"highest": [60]}
    shares = trips.group_by("zone").agg(col("tip").count(), fare=col("fare").sum(), share=col("tip").sum() / col("fare").sum())
    assert shares.schema.names == ("zone", "count(tip)", "fare", "share")
    assert rows(shares.sort("zone"))["fare"] == [70, 40, 100]
    with pytest.raises(ValueError, match="duplicate output field: fare"):
        trips.select("fare", fare=col("tip"))


def test_sort_takes_sort_keys(trips):
    # The fares are 10, 20, 30, 0, 10 and 20, so those of zone a have to change places.
    by_zone = trips.with_columns(fare=col("fare") % 40).sort(qe.SortKey("zone", descending=True), "fare")
    assert rows(by_zone)["fare"] == [0, 20, 10, 30, 10, 20]
    assert rows(trips.sort(qe.SortKey("tip", descending=True, nulls_first=True)))["tip"] == [None, 6, 5, 4, 2, 1]
    for other in ({"descending": True}, {"descending": False}, {"descending": [True, False]}, {"nulls_first": True}, {"nulls_first": False}):
        with pytest.raises(ValueError, match="or in each SortKey, not both"):
            trips.sort(qe.SortKey("zone", descending=True, nulls_first=True), "fare", **other)
    assert rows(trips.sort("tip", descending=None, nulls_first=None))["tip"] == rows(trips.sort("tip"))["tip"] == [1, 2, 4, 5, 6, None]
    with pytest.raises(TypeError, match="column names or SortKey objects"):
        trips.sort(col("zone"))


def test_errors_say_what_to_write_instead(trips):
    with pytest.raises(ValueError, match=r"unknown field: \*\. .*with_columns\(\)"):
        trips.select("*", double=col("fare") * 2)
    with pytest.raises(ValueError, match="unknown field: -fare. .*descending=True"):
        trips.sort("-fare")
    with pytest.raises(ValueError, match="unknown field: -fares$"):
        trips.sort("-fares")
    with pytest.raises(AttributeError, match=r"count_rows\(\)"):
        qe.count()  # type: ignore[attr-defined]
    with pytest.raises(AttributeError, match="has no attribute 'counts'$"):
        qe.counts  # type: ignore[attr-defined]
    with qe.Session() as session:
        shops = session.from_arrow(pa.table({"shop": [{"name": "x"}]}))
        with pytest.raises(ValueError, match=r'unknown field: shop.name. .*col\("shop"\).struct_field\("name"\)'):
            shops.select(col("shop.name"))
        with pytest.raises(ValueError, match="unknown field: shop.size$"):
            shops.filter(col("shop.size") > 1)


def test_type_mismatches_name_the_column_and_both_types():
    with qe.Session() as session:
        narrow = session.from_arrow(pa.table({"id": pa.array([1], pa.int32()), "v": [1]}))
        wide = session.from_arrow(pa.table({"id": pa.array([1], pa.int64()), "v": [1.5]}))
        with pytest.raises(ValueError, match="id is int32 on the left, and id is int64 on the right"):
            narrow.join(wide, on="id")
        with pytest.raises(ValueError, match="mismatch at v: int64 in the first query, and float64 in the second"):
            narrow.select("v").union_all(wide.select("v"))


def test_text_that_is_not_unicode_says_so():
    """Python has such a str for a file name that is not UTF-8. UnicodeEncodeError is a ValueError."""
    broken = "a\udcff"
    with qe.Session() as session:
        one = session.sql("SELECT 1 AS a")
        for call in (lambda: qe.lit(broken), lambda: col(broken), lambda: col("a").is_in([broken]), lambda: one.select(broken),
                     lambda: one.group_by(broken), lambda: one.sort(broken), lambda: one.select(**{broken: 1}),
                     lambda: session.sql(f"SELECT '{broken}'"), lambda: session.execute(f"SELECT '{broken}'"),
                     lambda: session.sql("SELECT ?", params=[broken]), lambda: session.sql("SELECT 1", tables={broken: one})):
            with pytest.raises(UnicodeEncodeError, match="surrogates not allowed"):
                call()


def test_union_all_of_columns_in_another_order_names_both(trips):
    with pytest.raises(ValueError, match="column 1: 'zone' is utf8 in the first query, and 'fare' is int64 in the second.*Select them in the same order"):
        trips.select("zone", "fare").union_all(trips.select("fare", "zone"))
    both = trips.select("zone", "fare").union_all(trips.select("fare", "zone").select("zone", "fare"))
    assert sorted(rows(both)["fare"]) == [10, 10, 20, 20, 30, 30, 40, 40, 50, 50, 60, 60]


def test_between_checks_the_types_of_both_ends():
    """A struct with fewer fields at one end must not be read as if it had them all."""
    with qe.Session() as session:
        two, one = [{"a": 2, "b": 2}], [{"a": 3}]
        table = session.from_arrow(pa.table({"x": two, "low": [{"a": 1, "b": 9}], "high": [{"a": 2, "b": 3}], "one": one,
                                             "xs": [two], "lows": [[{"a": 1, "b": 9}]], "ones": [one]}))
        assert rows(table.select(a=col("x").between(col("low"), col("high")), b=col("x").between(col("high"), col("high")),
                                 c=col("xs").between(col("lows"), col("xs")))) == {"a": [True], "b": [False], "c": [True]}
        for probe, low, high in (("x", "one", "high"), ("x", "low", "one"), ("one", "low", "one"), ("one", "one", "high"),
                                 ("xs", "ones", "xs"), ("xs", "lows", "ones"), ("ones", "ones", "lows")):
            with pytest.raises(TypeError):
                table.select(col(probe).between(col(low), col(high)))
