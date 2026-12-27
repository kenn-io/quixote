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


def test_nullif_inside_of_nullif_plans_in_steps(session):
    # Each level with an argument of a wider type. If the first one stood twice in the plan, 40 levels would never end.
    # In DuckDB they do not end, so this cannot stand in a file that DuckDB runs too.
    value = "i"
    for level in range(40):
        value = f"nullif({value}, {('b', 'd', 'f', 'wide')[level % 4]})"
    assert pa.table(session.sql(f"SELECT {value} AS v FROM t ORDER BY id").collect())["v"].to_pylist() == [1, None, None]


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


def test_nullif_of_texts_with_two_widths(session, subtests):
    for narrow, wide in [(pa.string(), pa.large_string()), (pa.binary(), pa.large_binary())]:
        with subtests.test(narrow=str(narrow), wide=str(wide)):
            values = lambda *items: [i if i is None or narrow == pa.string() else i.encode() for i in items]
            table = pa.table({"s": pa.array(values("a", "b", None, "a longer text than twelve"), narrow), "l": pa.array(values("a", "c", "d", None), wide)})
            for a, b, type_, left in (("s", "l", narrow, values(None, "b", None, "a longer text than twelve")), ("l", "s", wide, values(None, "c", "d", None))):
                got = pa.table(session.sql(f"SELECT nullif({a}, {b}) AS v FROM u", tables={"u": table}).collect())["v"]
                assert got.type == type_ and got.to_pylist() == left
                both = pa.table(session.sql(f"SELECT nullif({a}, {b}) AS v FROM u UNION ALL SELECT {a} FROM u", tables={"u": table}).collect())["v"]
                assert both.type == type_ and both.to_pylist() == left + table[a].to_pylist()
