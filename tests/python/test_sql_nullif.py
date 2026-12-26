# SPDX-License-Identifier: MIT
"""nullif(a, b) is CASE WHEN a = b THEN NULL ELSE a END, so it has the type of `a`. DuckDB is the reference."""

import datetime as dt
from decimal import Decimal as D

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({
    "id": [0, 1, 2],
    "tiny": pa.array([1, 100, None], pa.int8()),
    "i": pa.array([1, 10, None], pa.int32()),
    "b": pa.array([2**53 + 1, 10, 3], pa.int64()),
    "d": pa.array([D("1.5"), D("10.0"), None], pa.decimal128(3, 1)),
    "wide": pa.array([D("1.5"), D("10"), None], pa.decimal128(38, 20)),
    "f": [2.0**53, 10.0, 0.5],
    "s": ["1", "x", None],
    "day": pa.array([dt.date(2024, 1, 1), dt.date(2024, 1, 2), None], pa.date32()),
    "ts": pa.array([dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2, 12), None], pa.timestamp("us")),
})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("t", T)
        yield con


@pytest.mark.parametrize("value", [
    "nullif(i, 2.5)", "nullif(i, 1.0)", "nullif(i, 1)", "nullif(i, d)", "nullif(i, f)", "nullif(i, b)", "nullif(i, '1')", "nullif(i, 99999999999)",
    "nullif(tiny, 1)", "nullif(tiny, 1000)", "nullif(tiny, 100.0)", "nullif(b, i)", "nullif(b, f)", "nullif(b, 10.5)",
    "nullif(d, 10)", "nullif(d, 1000)", "nullif(d, 1.50)", "nullif(d, 12.345)", "nullif(d, i)", "nullif(d, f)", "nullif(d, wide)", "nullif(wide, d)", "nullif(wide, b)", "nullif(f, 10)", "nullif(f, d)",
    "nullif(day, ts)", "nullif(ts, day)", "nullif(day, '2024-01-01')", "nullif(day, TIMESTAMP '2024-01-01 12:00:00')", "nullif(s, 'x')", "nullif(s, s)", "nullif('1', i)",
    "nullif(i, NULL)", "nullif(d, NULL::DOUBLE)", "nullif(nullif(i, 1.0), 10.0)", "nullif(sum(i) OVER (), 11.0)::INTEGER", "nullif(i + 1, 2.0) + 1", "coalesce(nullif(i, 1.0), 7)",
    # One inside of the other, and beside a DOUBLE, where = rounds both.
    "nullif(nullif(nullif(tiny, i), b), d)", "nullif(nullif(b, f), 10)", "nullif(b, 9007199254740992::DOUBLE)", "nullif(b, 9007199254740992)", "nullif(f, wide)", "nullif(wide, f)", "nullif(i - tiny, b + 1)",
    "10 / nullif(d, 1.5)", "10 // nullif(i, 1)", "i % nullif(tiny, 100.0)",
])
def test_nullif_keeps_the_first_type(session, duck, value):
    sql = f"SELECT {value} AS v FROM t ORDER BY id"
    ours, theirs = pa.table(session.sql(sql).collect())["v"], duck.sql(sql).to_arrow_table()["v"]
    assert ours.to_pylist() == theirs.to_pylist()
    if value.startswith("nullif(") and value.endswith(")") and value.count("(") == 1:
        assert ours.type == theirs.type


def test_nullif_of_literals_and_of_a_null(session):
    row = pa.table(session.sql("SELECT nullif(10, 2.5) AS a, nullif(10, 2.5)::VARCHAR AS b, nullif(2.5, 10) AS c, nullif(1, 1.0) AS d, nullif(NULL, 1) AS e").collect())
    assert row.to_pylist() == [{"a": 10, "b": "10", "c": D("2.5"), "d": None, "e": None}]


def test_nullif_with_a_constant_of_more_than_64_bits(session):
    # Its lower 64 bits are 1, like the first number.
    table = pa.table({"d": pa.array([D("0.01"), D("5.00")], pa.decimal128(9, 2)), "w": pa.array([D("0.01"), D("184467440737095516.17")], pa.decimal128(20, 2))})
    rows = session.sql("SELECT nullif(0.01, 184467440737095516.17) AS a, nullif(d, 184467440737095516.17) AS b, nullif(d, w) AS c, nullif(w, 184467440737095516.17) AS e, nullif(w, 0.01) AS f FROM u", tables={"u": table})
    assert pa.table(rows.collect()).to_pydict() == {"a": [D("0.01")] * 2, "b": [D("0.01"), D("5.00")], "c": [None, D("5.00")], "e": [D("0.01"), None], "f": [None, D("184467440737095516.17")]}


def test_nullif_with_a_day_that_nanoseconds_do_not_reach(session):
    rows = pa.table(session.sql("SELECT nullif(ts::TIMESTAMP_NS, DATE '9999-12-31') = ts AS a, nullif(ts::TIMESTAMP_NS, DATE '2024-01-01') IS NULL AS b FROM t ORDER BY id").collect())
    assert rows.to_pydict() == {"a": [True, True, None], "b": [True, False, True]}


def test_nullif_inside_of_nullif_plans_in_steps(session):
    # Each level with an argument of a wider type. If the first one stood twice in the plan, 40 levels would never end.
    value = "i"
    for level in range(40):
        value = f"nullif({value}, {('b', 'd', 'f', 'wide')[level % 4]})"
    assert pa.table(session.sql(f"SELECT {value} AS v FROM t ORDER BY id").collect())["v"].to_pylist() == [1, None, None]


def test_nullif_in_other_clauses(session, duck):
    for sql in ("SELECT nullif(i, 1.0) AS k, count(*) AS n FROM t GROUP BY 1 ORDER BY 1 NULLS LAST", "SELECT id FROM t WHERE nullif(b, 10.0) > 3 ORDER BY id",
                "SELECT max(nullif(day, ts)) AS v FROM t", "SELECT nullif(max(i), 10.0) AS v FROM t", "SELECT t.id FROM t JOIN t u ON nullif(t.i, 1.0) = u.i ORDER BY 1"):
        assert pa.table(session.sql(sql).collect()).to_pylist() == duck.sql(sql).to_arrow_table().to_pylist()


def test_nullif_with_a_decimal_that_is_larger_than_its_type(session):
    # Arrow columns are taken without a look at every value.
    def decimals(numbers, type_):
        return pa.Array.from_buffers(type_, len(numbers), [None, pa.py_buffer(b"".join(n.to_bytes(16, "little", signed=True) for n in numbers))])
    table = pa.table({"a": decimals([100, 7], pa.decimal128(2, 0)), "b": decimals([10**12, 150], pa.decimal128(12, 2))})
    rows = session.sql("SELECT nullif(a, 100) IS NULL AS a, nullif(a, 100.0) IS NULL AS b, nullif(b, 10000000000) IS NULL AS c, nullif(b, 1.5) IS NULL AS d, nullif(a, 7.5) IS NULL AS e FROM u", tables={"u": table})
    assert pa.table(rows.collect()).to_pydict() == {"a": [True, False], "b": [True, False], "c": [True, False], "d": [False, True], "e": [False, False]}
    # One that is not equal comes back as it was.
    rows = session.sql("SELECT nullif(a, 1000)::VARCHAR AS a, nullif(a, 7)::VARCHAR AS b, nullif(a, 7.5)::VARCHAR AS c, nullif(b, 20000000000)::VARCHAR AS d FROM u", tables={"u": table})
    assert pa.table(rows.collect()).to_pydict() == {"a": ["100", "7"], "b": ["100", None], "c": ["100", "7"], "d": ["10000000000.00", "1.50"]}


@pytest.mark.parametrize("narrow,wide", [(pa.string(), pa.large_string()), (pa.binary(), pa.large_binary())], ids=["text", "bytes"])
def test_nullif_of_texts_with_two_widths(session, narrow, wide):
    values = lambda *items: [i if i is None or narrow == pa.string() else i.encode() for i in items]
    table = pa.table({"s": pa.array(values("a", "b", None, "a longer text than twelve"), narrow), "l": pa.array(values("a", "c", "d", None), wide)})
    for a, b, type_, left in (("s", "l", narrow, values(None, "b", None, "a longer text than twelve")), ("l", "s", wide, values(None, "c", "d", None))):
        got = pa.table(session.sql(f"SELECT nullif({a}, {b}) AS v FROM u", tables={"u": table}).collect())["v"]
        assert got.type == type_ and got.to_pylist() == left
        both = pa.table(session.sql(f"SELECT nullif({a}, {b}) AS v FROM u UNION ALL SELECT {a} FROM u", tables={"u": table}).collect())["v"]
        assert both.type == type_ and both.to_pylist() == left + table[a].to_pylist()


def test_nullif_refuses_what_cannot_be_compared(session):
    with pytest.raises(TypeError, match="incompatible SQL types"):
        session.sql("SELECT nullif(i, day) FROM t")
