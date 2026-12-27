# SPDX-License-Identifier: MIT
"""What the Python API returns and which names it takes: shared join keys, parts of lists and texts, results of statements, types."""
import itertools

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

duckdb = pytest.importorskip("duckdb")


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as opened:
        yield opened


@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti"])
@pytest.mark.parametrize("on", ["k", ["k"], ["j", "k"]], ids=str)
def test_a_join_shares_the_columns_in_on_as_using_does(session, how, on):
    left = pa.table({"a": [1, 2, 3, 4, 5], "k": [1, 1, 2, None, 4], "v": [10, 20, 30, 40, 50], "j": ["x", "y", "x", "x", None]})
    right = pa.table({"j": ["x", "x", "y", "z", None], "v": [1, 2, 3, 4, 5], "k": [1, 2, 1, None, 4], "k_right": [6, 7, 8, 9, 0]})
    got = pa.table(session.from_arrow(left).join(session.from_arrow(right), on=on, how=how).collect())
    with duckdb.connect() as db:
        db.register("l", left), db.register("r", right)
        want = db.sql(f"SELECT * FROM l {how} JOIN r USING ({on if isinstance(on, str) else ', '.join(on)})").to_arrow_table()
    order = lambda table: sorted(map(repr, zip(*(column.to_pylist() for column in table.columns))))
    assert order(got) == order(want)
    others = [f"{name}_right" if name in left.column_names else name for name in right.column_names if name not in on]
    assert got.column_names == [*left.column_names, *(others if how not in ("semi", "anti") else [])]


def test_a_join_with_two_lists_of_keys_keeps_both(session):
    left, right = session.from_arrow(pa.table({"k": [1, 2]})), session.from_arrow(pa.table({"k": [2, 3]}))
    both = pa.table(left.join(right, left_on="k", right_on="k", how="full").collect())
    assert sorted(both.to_pylist(), key=repr) == [{"k": 1, "k_right": None}, {"k": 2, "k_right": 2}, {"k": None, "k_right": 3}]
    # The filter sees the shared key and all other columns by their names in the result.
    filtered = left.join(right.select("k", (qe.col("k") * 10).alias("x")), on="k", how="left", filter=(qe.col("k") + qe.col("x")) > 22)
    assert pa.table(filtered.sort("k").collect()).to_pylist() == [{"k": 1, "x": None}, {"k": 2, "x": None}]
    for on, message in (("x", "unknown join key: x"), (["k", "k"], "join key is given twice: k"), ([], "needs one")):
        with pytest.raises(ValueError, match=message):
            left.join(right, on=on)


def test_parts_of_lists_and_texts_are_those_of_python(session):
    text = "añ日🎉"
    ends = [None, *range(-6, 7)]
    parts = list(itertools.product(ends, ends))
    values, words = qe.col("l"), qe.col("s")
    rows = session.from_arrow(pa.table({"l": [list(range(n)) for n in range(5)], "s": [text[:n] for n in range(5)]}))
    got = pa.table(rows.select(*(e[a:b].alias(f"{kind}{i}") for i, (a, b) in enumerate(parts) for kind, e in (("l", values), ("s", words)))).collect())
    for i, (a, b) in enumerate(parts):
        assert got[f"l{i}"].to_pylist() == [list(range(n))[a:b] for n in range(5)], (a, b)
        assert got[f"s{i}"].to_pylist() == [text[:n][a:b] for n in range(5)], (a, b)
    elements = pa.table(rows.select(*(values[i].alias(str(i)) for i in range(-5, 5))).collect())
    for i in range(-5, 5):
        assert elements[str(i)].to_pylist() == [list(range(n))[i] if -n <= i < n else None for n in range(5)]


def test_a_part_with_computed_ends(session):
    rows = session.from_arrow(pa.table({"l": [[1, 2, 3], [4, 5], None], "i": [1, None, 0]}))
    got = pa.table(rows.select(qe.col("l")[qe.col("i"):].alias("a"), qe.col("l")[:qe.col("i") + 1].alias("b")).collect())
    assert got.to_pydict() == {"a": [[2, 3], None, None], "b": [[1, 2], None, None]}


def test_an_expression_is_no_sequence():
    values = qe.col("l")
    with pytest.raises(ValueError, match="step"):
        values[::2]
    for at in ("name", 1.0, True, qe.col("i"), None):
        with pytest.raises(TypeError, match=r"e\[0\].*struct_field\(\).*map_get\(\)"):
            values[at]
    with pytest.raises(TypeError, match="position must be an integer or an expression"):
        values["a":]
    with pytest.raises(TypeError):
        iter(values)
    with pytest.raises(TypeError):
        1 in values


def test_a_statement_says_how_many_rows_it_changed(session):
    def run(statement):
        result = session.execute(statement)
        assert isinstance(result, qe.SqlExecutionResult)
        return result.rows_affected if result.table is None else pa.table(result.table).to_pylist()

    assert run("CREATE TABLE t AS SELECT range AS x FROM range(5)") == 5
    assert [run("INSERT INTO t VALUES (5), (6)"), run("UPDATE t SET x = -1 WHERE x < 3"), run("DELETE FROM t WHERE x = 7")] == [2, 3, 0]
    assert run("DELETE FROM t WHERE x < 6; SELECT x FROM t") == [{"x": 6}]
    assert run("SELECT x FROM t WHERE x < 0") == []
    assert session.execute("SELECT 1").rows_affected is None
    assert repr(session.execute("DELETE FROM t")) == "SqlExecutionResult(table=None, rows_affected=1)"


def test_first_needs_an_order_and_any_value_none(session):
    rows = session.from_arrow(pa.table({"k": [1, 1, 1], "v": [None, 2, 2]}))
    value = qe.col("v")
    got = pa.table(rows.group_by("k").agg(value.first(order_by=qe.SortKey("v", nulls_first=True)).alias("first"), value.any_value().alias("any")).collect())
    assert got.to_pylist() == [{"k": 1, "first": None, "any": 2}]
    empty = rows.filter(value == 3).group_by().agg(value.any_value(ignore_nulls=False).alias("v"))
    assert pa.table(empty.collect()).to_pylist() == [{"v": None}]
    with pytest.raises(TypeError):
        value.first()
    with pytest.raises(ValueError, match="any_value"):
        value.first(order_by=[])


def test_any_value_keeps_nulls_in_windows_too(session):
    rows = session.from_arrow(pa.table({"k": [1, 1, 2, 2], "t": [1, 2, 1, 2], "v": [None, 5, 7, None], "l": [None, [5], [7], None]}))
    calls = [qe.col(name).any_value(ignore_nulls=ignore).alias(f"{name}{int(ignore)}") for name in ("v", "l") for ignore in (True, False)]
    windowed = pa.table(rows.window(*calls, partition_by="k", order_by="t").sort("k", "t").select("v1", "v0", "l1", "l0").collect())
    assert windowed.to_pydict() == {"v1": [None, 5, 7, 7], "v0": [None, None, 7, 7], "l1": [None, [5], [7], [7]], "l0": [None, None, [7], [7]]}
    times = session.from_arrow(pa.table({"k": [1, 2, 3], "t": [2, 2, 2]}))
    joined = pa.table(times.window_join(rows, *calls[:2], on="t", by="k", start=None, end=0).sort("k").select("v1", "v0").collect())
    assert joined.to_pydict() == {"v1": [5, 7, None], "v0": [None, 7, None]}


def test_a_name_is_not_the_second_value_of_a_statistic():
    for function in (qe.col("v").corr, qe.col("v").covar_pop, qe.col("v").covar_samp, qe.col("v").regr_slope):
        with pytest.raises(TypeError, match=r"quixote.col\('x'\)"):
            function("x")


def test_only_decimals_have_digits():
    kinds = [qe.Type.int64, qe.Type.timestamp("us"), qe.Type.time("ns"), qe.Type.list(qe.Type.int8)]
    assert [(kind.precision, kind.scale) for kind in kinds] == [(None, None)] * 4
    assert (qe.Type.decimal128(5, 2).precision, qe.Type.decimal128(5, 0).scale) == (5, 0)
