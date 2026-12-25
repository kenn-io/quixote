# SPDX-License-Identifier: MIT
"""A value keeps its value when it is compared with one of another type. DuckDB is the reference."""

import datetime as dt
from decimal import Decimal as D

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

DEC = pa.decimal128(3, 1)
T = pa.table({
    "id": [0, 1, 2],
    "i": pa.array([1, 10, None], pa.int32()),
    "b": pa.array([1, 1000, None], pa.int64()),
    "u": pa.array([1, 2**64 - 1, None], pa.uint64()),
    "d": pa.array([D("1.5"), D("10.0"), None], DEC),
    "f": [1.0, 2.5, None],
    "ts": [dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2, 12), None],
    "il": pa.array([[1, 3], [2, 3], None], pa.list_(pa.int32())),
    "ul": pa.array([[1], [], [None, 2]], pa.list_(pa.uint8())),
    "fl": pa.array([[1.0], [2.5, 10], None], pa.list_(pa.float64())),
    "gl": pa.array([[0.1], [2.5, 10], None], pa.list_(pa.float32())),
    "dl": pa.array([[D("1.5")], [D("2.5"), D("10.0")], None], pa.list_(DEC)),
    "al": pa.array([[dt.date(2024, 1, 1)], [dt.date(2024, 1, 2)], None], pa.list_(pa.date32())),
    "m": pa.array([[(1, "a"), (3, "c")], [(2, "b")], None], pa.map_(pa.int32(), pa.string())),
    "md": pa.array([[(D("1.5"), "a")], [(D("10.0"), "b")], None], pa.map_(DEC, pa.string())),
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
    # An integer beside a decimal bound: 10 has more digits than 1.
    "1 BETWEEN 10 AND 2.5", "-1 BETWEEN -10 AND 2.5", "1 BETWEEN 2.5 AND 10", "2.5 BETWEEN 1 AND 10", "100 NOT BETWEEN 2.5 AND 1000",
    "5 BETWEEN b AND 9.5", "5 BETWEEN i AND 9.5", "5 BETWEEN b AND d", "5 NOT BETWEEN d AND b", "1 BETWEEN u AND 2.5", "i BETWEEN b AND d", "b BETWEEN 1 AND 2.5", "b BETWEEN NULL AND 2.5",
    "1 BETWEEN 10 AND 2.5::DOUBLE", "5 BETWEEN b AND '9.5'",
    # An element or a key can only be equal to a value of its own type.
    "list_contains(il, 2.5)", "list_contains(il, 2.0)", "list_contains(il, 2)", "list_contains(il, 2.5::DOUBLE)", "list_contains(il, 1e10)", "list_contains(il, 99999999999)", "list_contains(il, 'nan'::DOUBLE)",
    "list_contains(il, b)", "list_contains(il, d)", "list_contains(il, f)", "list_contains(il, '3')", "list_contains(il, NULL)", "list_contains(il, NULL::DOUBLE)",
    "list_contains(ul, 256)", "list_contains(ul, -1)", "list_contains(ul, 2)", "list_contains(ul, 2.5)", "list_contains(ul, i)", "list_contains(ul, d)",
    "list_contains(fl, 10)", "list_contains(fl, 2.5)", "list_contains(fl, d)", "list_contains(gl, 0.1)", "list_contains(gl, 0.1::DOUBLE)", "list_contains(gl, 10)", "list_contains(gl, d)", "list_contains(gl, f)", "list_contains(dl, 1000)", "list_contains(dl, 10)", "list_contains(dl, 2.55)", "list_contains(dl, 2.50)", "list_contains(dl, b)", "list_contains(dl, f)",
    "list_contains(al, TIMESTAMP '2024-01-01 12:00:00')", "list_contains(al, TIMESTAMP '2024-01-01')", "list_contains(al, ts)", "list_contains(al, '2024-01-01')", "list_contains(al, TIMESTAMP_NS '1677-09-21 12:00:00')",
    "m[2.5]", "m[3.0]", "m[3]", "m[99999999999]", "m[d]", "m[b]", "m['3']", "md[1.5]", "md[1.55]", "md[1000]", "md[i]", "md[b]",
])
def test_a_compared_value_does_not_change(session, duck, value):
    sql = f"SELECT {value} AS v FROM t ORDER BY id"
    assert pa.table(session.sql(sql).collect())["v"].to_pylist() == duck.sql(sql).to_arrow_table()["v"].to_pylist()


def test_between_symmetric_with_more_digits(session):
    rows = session.sql("SELECT 5 BETWEEN SYMMETRIC 9.5 AND b AS v, 1 BETWEEN SYMMETRIC 10 AND 2.5 AS w FROM t ORDER BY id")
    assert pa.table(rows.collect()).to_pydict() == {"v": [True, False, None], "w": [False] * 3}


def test_lookups_in_a_filter(session):
    for sql, ids in (("list_contains(il, 2.5)", []), ("NOT list_contains(il, 2.5)", [0, 1]), ("element_at(m, 2.5) IS NULL", [0, 1, 2]), ("5 BETWEEN b AND 9.5", [0])):
        assert pa.table(session.sql(f"SELECT id FROM t WHERE {sql} ORDER BY id").collect())["id"].to_pylist() == ids


@pytest.mark.parametrize("sql", ["list_contains(il, 'x')", "m['x']", "list_contains(al, 'x')", "list_contains(il, 1 // (id - 1))", "m[1 // (id - 1)]"])
def test_a_value_that_cannot_be_read_is_an_error(session, sql):
    with pytest.raises(ValueError, match="cannot be converted|division|expected ISO date"):
        session.sql(f"SELECT {sql} FROM t").collect()


def test_a_list_without_elements_does_not_need_the_value(session):
    for value in ("(1 // (id - id))::DOUBLE", "1 // (id - id)"):
        rows = session.sql(f"SELECT list_contains(il, {value}) AS v FROM t WHERE il IS NULL UNION ALL SELECT list_contains(ul, {value}) FROM t WHERE len(ul) = 0")
        assert pa.table(rows.collect())["v"].to_pylist() == [None, False]
