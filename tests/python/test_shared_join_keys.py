"""A key that both sides of a join share is one column of the result, as with USING in SQL."""
import datetime as dt

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

duckdb = pytest.importorskip("duckdb")


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as opened:
        yield opened


def rows(table):
    return sorted(map(repr, zip(*(column.to_pylist() for column in table.columns))))


@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti"])
@pytest.mark.parametrize("on", ["k", ["k"], ["j", "k"]], ids=str)
def test_a_join_shares_the_columns_in_on(session, how, on):
    left = pa.table({"a": [1, 2, 3, 4, 5], "k": [1, 1, 2, None, 4], "v": [10, 20, 30, 40, 50], "j": ["x", "y", "x", "x", None]})
    # The right side has a column with the name that the key had before.
    right = pa.table({"j": ["x", "x", "y", "z", None], "v": [1, 2, 3, 4, 5], "k": [1, 2, 1, None, 4], "k_right": [6, 7, 8, 9, 0], "key0": [1, 2, 3, 4, 5]})
    got = pa.table(session.from_arrow(left).join(session.from_arrow(right), on=on, how=how).collect())
    with duckdb.connect() as db:
        db.register("l", left), db.register("r", right)
        want = db.sql(f"SELECT * FROM l {how} JOIN r USING ({on if isinstance(on, str) else ', '.join(on)})").to_arrow_table()
    assert rows(got) == rows(want)
    others = [f"{name}_right" if name in left.column_names else name for name in right.column_names if name not in on]
    assert got.column_names == [*left.column_names, *(others if how not in ("semi", "anti") else [])]


def test_the_key_has_its_value_and_type_in_every_row(session):
    day = dt.date(2026, 1, 5)
    for type_, first, second in ((pa.large_string(), "a", "b"), (pa.date32(), day, day + dt.timedelta(1)), (pa.decimal128(9, 2), 1, 2), (pa.float64(), 0.5, float("inf"))):
        left, right = (session.from_arrow(pa.table({"k": pa.array([value], type_), side: [True]})) for value, side in ((first, "l"), (second, "r")))
        both = pa.table(left.join(right, on="k", how="full").sort("k").collect())
        assert both.schema.field("k").type == type_ and [(row["l"], row["r"]) for row in both.to_pylist()] == [(True, None), (None, True)]
        assert None not in both["k"].to_pylist()
        assert pa.table(left.join(right, on="k", how="right").collect()).to_pylist() == [{"k": both["k"][1].as_py(), "l": None, "r": True}]


def test_two_lists_of_keys_keep_both_sides(session):
    left, right = session.from_arrow(pa.table({"k": [1, 2]})), session.from_arrow(pa.table({"k": [2, 3]}))
    both = pa.table(left.join(right, left_on="k", right_on="k", how="full").collect())
    assert sorted(both.to_pylist(), key=repr) == [{"k": 1, "k_right": None}, {"k": 2, "k_right": 2}, {"k": None, "k_right": 3}]


def test_the_filter_sees_the_shared_key(session):
    left = session.from_arrow(pa.table({"k": [1, 2]}))
    right = left.select("k", (qe.col("k") * 10).alias("x"))
    joined = left.join(right, on="k", how="left", filter=qe.col("k") + qe.col("x") > 20)
    assert pa.table(joined.sort("k").collect()).to_pylist() == [{"k": 1, "x": None}, {"k": 2, "x": 20}]
    # Without keys it is a join by the filter alone.
    assert pa.table(left.join(right.select("x"), on=[], filter=qe.col("x") > qe.col("k") * 10).collect()).to_pylist() == [{"k": 1, "x": 20}]


def test_the_second_key_of_an_old_program_says_what_to_write(session):
    left = session.from_arrow(pa.table({"k": [1, 2], "t": [1, 2]}))
    joined, dated = left.join(left, on="k"), left.asof_join(left, "t", by="k")
    for use in (lambda: joined.select("k_right"), lambda: joined.filter(qe.col("k_right") > 1), lambda: joined.sort("k_right"), lambda: joined.group_by("k_right").agg(qe.count_rows()),
                lambda: joined.join(left, left_on="k_right", right_on="k"), lambda: left.join(left, on="k", filter=qe.col("k_right") > 1), lambda: dated.select("k_right")):
        with pytest.raises(ValueError, match=r"k_right.*is one column: write k\. To keep both.*left_on and right_on"):
            use()
    with pytest.raises(ValueError, match="unknown field: x_right$"):
        joined.select("x_right")


def test_an_as_of_join_shares_the_columns_in_by(session):
    trades = session.from_arrow(pa.table({"sym": ["A", None, "B"], "ts": [3, 3, 3], "price": [1, 2, 3]}))
    quotes = session.from_arrow(pa.table({"ts": [1, 2, 3], "sym": ["A", "A", None], "bid": [7, 8, 9]}))
    want = {"sym": ["A", None, "B"], "ts": [3, 3, 3], "price": [1, 2, 3], "ts_right": [2, None, None], "bid": [8, None, None]}
    assert pa.table(trades.asof_join(quotes, "ts", by="sym").collect()).to_pydict() == want
    renamed = quotes.select("sym", qe.col("ts").alias("at"), "bid")
    want["at"] = want.pop("ts_right")
    assert pa.table(trades.asof_join(renamed, left_on="ts", right_on="at", by="sym").collect()).to_pydict() == want
    both = trades.asof_join(quotes, "ts", left_by="sym", right_by="sym").select("sym", "sym_right")
    assert pa.table(both.collect()).to_pydict() == {"sym": ["A", None, "B"], "sym_right": ["A", None, None]}
