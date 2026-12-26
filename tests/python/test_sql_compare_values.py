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
    "m[2.5]", "m[3.0]", "m[3]", "m[99999999999]", "m[d]", "m[b]", "m['3']", "md[1.5]", "md[1.55]", "md[1000]", "md[i]", "md[b]", "md[f]", "m[f]", "m[NULL::DOUBLE]",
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


KINDS = {
    "integers": (pa.int32(), [0, 1, -5, 2**31 - 1]), "unsigned": (pa.uint64(), [0, 1, 2**63, 2**64 - 1]), "doubles": (pa.float64(), [0.5, -1.0, float("inf"), float("nan")]),
    "decimals": (pa.decimal128(5, 2), [D("0.50"), D("1.00"), D("-3.25"), D("999.99")]), "texts": (pa.string(), ["", "a", "ab", "a text of more than twelve"]), "bytes": (pa.binary(), [b"", b"a", b"\xff", b"\x00"]),
    "dates": (pa.date32(), [dt.date(1969, 12, 31), dt.date(2024, 1, 1), dt.date(2024, 1, 2), dt.date(2025, 1, 1)]), "booleans": (pa.bool_(), [False, True]),
}


@pytest.mark.parametrize("where", ["", "WHERE id % 3 = 1"])
@pytest.mark.parametrize("list_type", [pa.list_, pa.large_list])
@pytest.mark.parametrize("kind", KINDS)
def test_lookups_in_a_column(session, kind, list_type, where):
    type_, pool = KINDS[kind]
    rows, skipped = 90, 5  # So that nothing starts at a multiple of 8.
    pick = lambda k: None if k % 7 == 3 else pool[k % len(pool)]
    values = [pick(k) for k in range(rows)]
    lists = [None if k % 11 == 4 else [pick(k * 5 + j) for j in range(k % 5)] for k in range(rows)]
    maps = [None if k % 13 == 6 else [(key, pick(k + j)) for j, key in enumerate(pool[:k % 5])] for k in range(rows)]
    column = lambda data, t: pa.array([None] * skipped + data, t).slice(skipped)
    table = pa.table({"id": range(rows), "v": column(values, type_), "l": column(lists, list_type(type_)), "m": column(maps, pa.map_(type_, type_))})
    same = lambda a, b: a == b or a != a and b != b
    contains = lambda items, value: None if items is None or value is None and items else any(i is not None and same(i, value) for i in items)
    get = lambda pairs, value: None if pairs is None or value is None else next((item for key, item in pairs if same(key, value)), None)
    got = pa.table(session.sql(f"SELECT id, list_contains(l, v) AS a, m[v] AS b, m[m[v]] AS c FROM u {where} ORDER BY id", tables={"u": table}).collect()).to_pydict()
    ids = [k for k in range(rows) if not where or k % 3 == 1]
    found = [get(maps[k], values[k]) for k in ids]
    assert got["id"] == ids and got["a"] == [contains(lists[k], values[k]) for k in ids]
    assert list(map(repr, got["b"])) == list(map(repr, found)) and list(map(repr, got["c"])) == [repr(get(maps[k], f)) for k, f in zip(ids, found)]


def test_a_decimal_that_is_larger_than_its_type(session):
    # Arrow columns are taken without a look at every value.
    items = pa.Array.from_buffers(pa.decimal128(3, 1), 3, [None, pa.py_buffer(b"".join(n.to_bytes(16, "little") for n in (10000, 25, 10)))])
    lists = pa.ListArray.from_arrays(pa.array([0, 2, 3], pa.int32()), items)
    maps = pa.MapArray.from_arrays(pa.array([0, 2, 3], pa.int32()), items, pa.array(["large", "b", "c"]))
    table = pa.table({"l": lists, "m": maps, "x": pa.array([1000, 1000], pa.int64()), "f": [1000.0, 1.0]})
    for value, there, found in (("1000", [True, False], ["large", None]), ("1000.00", [True, False], ["large", None]), ("2.5", [True, False], ["b", None]), ("2.55", [False, False], [None, None]),
                                ("x", [True, False], ["large", None]), ("f", [True, True], ["large", "c"]), ("1e10", [False, False], [None, None])):
        assert pa.table(session.sql(f"SELECT list_contains(l, {value}) AS a, m[{value}] AS b FROM o", tables={"o": table}).collect()).to_pydict() == {"a": there, "b": found}, value


@pytest.mark.parametrize("type_", [pa.int64(), pa.int16(), pa.uint64(), pa.float64(), pa.decimal128(4, 0), pa.decimal128(9, 2)], ids=str)
def test_a_value_that_is_larger_than_its_type(session, type_):
    wide = pa.array([D("1000.0"), D("2.0"), D("1000.5")], pa.decimal128(10, 1))
    value = pa.Array.from_buffers(pa.decimal128(3, 1), 3, wide.buffers())
    of = lambda *items: pa.array(items, pa.int64()).cast(pa.decimal128(38, 0)).cast(type_)
    lists = pa.ListArray.from_arrays(pa.array([0, 2, 3, 4], pa.int32()), of(1000, 5, 2, 1000))
    maps = pa.MapArray.from_arrays(pa.array([0, 1, 2, 3], pa.int32()), of(1000, 2, 1000), pa.array([7, 9, 8]))
    table = pa.table({"i": [0, 1, 2], "d": value, "l": lists, "m": maps})
    for l, m in (("l", "m"), ("CASE WHEN i < 9 THEN l END", "(CASE WHEN i < 9 THEN m END)")):  # A column, and one that is computed.
        got = pa.table(session.sql(f"SELECT list_contains({l}, d) AS a, {m}[d] AS b FROM o ORDER BY i", tables={"o": table}).collect())
        assert got.to_pydict() == {"a": [True, True, False], "b": [7, 9, None]}


def test_a_day_that_nanoseconds_do_not_reach(session):
    type_ = pa.timestamp("ns")
    day = lambda y: dt.datetime(y, 1, 1)
    table = pa.table({"l": pa.array([[day(2024)], [], None, [day(2025)]], pa.list_(type_)), "m": pa.array([[(day(2024), 1)], [], None, [(day(2025), 2)]], pa.map_(type_, pa.int64())),
                      "d": pa.array([dt.date(9999, 12, 31), None, dt.date(1, 1, 1), dt.date(2025, 1, 1)], pa.date32()), "s": pa.array([10**12, 5, 5, 1735689600], pa.timestamp("s"))})
    for value, there, found in (("DATE '9999-12-31'", [False, False, None, False], [None] * 4), ("DATE '2025-01-01'", [False, False, None, True], [None, None, None, 2]),
                                ("d", [False, False, None, True], [None, None, None, 2]), ("s", [False, False, None, True], [None, None, None, 2])):
        assert pa.table(session.sql(f"SELECT list_contains(l, {value}) AS a, m[{value}] AS b FROM o", tables={"o": table}).collect()).to_pydict() == {"a": there, "b": found}, value


def test_lookups_inside_one_another(session):
    # The value looked up must stand in the expression only once. Three times at each of 40 levels would never end.
    table = pa.table({"m": pa.array([[(1, 2.0), (2, 1.0), (3, 2.5)]] * 3, pa.map_(pa.int32(), pa.float64())), "x": [1.0, 3.0, 0.5]})
    levels = 40
    got = pa.table(session.sql(f"SELECT {'m[' * levels}x{']' * levels} AS v, list_contains(map_keys(m), {'m[' * levels}x{']' * levels}) AS c FROM w", tables={"w": table}).collect())
    assert got.to_pydict() == {"v": [1.0, None, None], "c": [True, None, None]}
