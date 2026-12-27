# SPDX-License-Identifier: MIT
"""Structs, lists of lists, and mixes of stored and made values, as a query gives them back."""

import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 240
EPOCH = dt.datetime(2024, 1, 2, 3, 4, 5)
VALUES = {
    "int8": (pa.int8(), lambda i: i % 100 - 50),
    "uint16": (pa.uint16(), lambda i: 65535 - i),
    "int32": (pa.int32(), lambda i: i * 1000003 % 2**31),
    "int64": (pa.int64(), lambda i: 2**62 - i),
    "uint64": (pa.uint64(), lambda i: 2**64 - 1 - i),
    "float32": (pa.float32(), lambda i: i / 4),
    "float64": (pa.float64(), lambda i: i / 7),
    "bool": (pa.bool_(), lambda i: i % 3 == 0),
    "small_decimal": (pa.decimal128(9, 2), lambda i: Decimal(i) / 4),
    "decimal": (pa.decimal128(38, 3), lambda i: Decimal(10**30 + i)),
    "date": (pa.date32(), lambda i: dt.date(2024, 1, 1) + dt.timedelta(days=i)),
    "timestamp": (pa.timestamp("us"), lambda i: EPOCH + dt.timedelta(seconds=i)),
    "text": (pa.string(), lambda i: "" if i % 5 == 0 else "text " * (i % 4) + str(i)),
    "large_text": (pa.large_string(), lambda i: "ä" * (i % 20)),
    "bytes": (pa.binary(), lambda i: bytes([i % 256, 0])),
}


@pytest.fixture(scope="module")
def rows():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime:

        def run(expression, data, where=""):
            with qe.Session(runtime) as session:
                session.register("t", data)
                result = pa.table(session.sql(f"SELECT {expression} FROM t {where}").collect())
            result.validate(full=True)
            return result.column(0).to_pylist()

        yield run


class Table:
    """Values, lists, lists of lists, structs and lists of structs of one type. Some of each are NULL."""

    def __init__(self, name, large=False):
        kind, value = VALUES[name]
        list_of = pa.large_list if large else pa.list_
        struct = pa.struct([("x", kind), ("y", list_of(kind))])

        def item(i):
            return None if i % 7 == 2 else value(i % ROWS)

        def items(i):
            return None if i % 11 == 5 else [item(i + k) for k in range(i % 4)]

        def pair(i):
            return None if i % 5 == 3 else {"x": item(i), "y": items(i + 1)}

        every = range(ROWS)
        self.a = [item(i) for i in every]
        self.l = [items(i) for i in every]
        self.ll = [None if i % 13 == 1 else [items(i + k) for k in range(i % 3)] for i in every]
        self.s = [pair(i) for i in every]
        self.sl = [None if i % 9 == 7 else [pair(i + k) for k in range(i % 3)] for i in every]
        kinds = {"a": kind, "l": list_of(kind), "ll": list_of(list_of(kind)), "s": struct, "sl": list_of(struct)}
        table = pa.table({"id": every, **{c: pa.array(getattr(self, c), t) for c, t in kinds.items()}})
        # Batches that do not begin at a full byte of a bitmap.
        self.data = pa.concat_tables([table.slice(0, 77), table.slice(77, 3), table.slice(80)])


def each(function, where=lambda i: True):
    return [function(i) for i in range(ROWS) if where(i)]


@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("name", VALUES)
def test_made_from_values(rows, name, large):
    t = Table(name, large)
    a, l, s = t.a, t.l, t.s
    pair = "{'x': a, 'y': l}"
    made = each(lambda i: {"x": a[i], "y": l[i]})
    assert rows(pair, t.data) == made
    assert rows(pair, t.data, "WHERE id % 3 = 1") == [made[i] for i in range(1, ROWS, 3)]
    assert rows(f"CASE WHEN id % 2 = 0 THEN {pair} END", t.data) == each(lambda i: None if i % 2 else made[i])
    assert rows(f"[{pair}, NULL, s]", t.data) == each(lambda i: [made[i], None, s[i]])
    assert rows("[[a], [], [a, a], NULL, l]", t.data) == each(lambda i: [[a[i]], [], [a[i], a[i]], None, l[i]])
    assert rows("[[], [a]]", t.data) == each(lambda i: [[], [a[i]]])
    assert rows("CASE WHEN id % 2 = 0 THEN [] ELSE [a, a] END", t.data) == each(lambda i: [a[i], a[i]] if i % 2 else [])
    assert rows("{'p': {'q': [a, NULL]}, 'r': s}", t.data) == each(lambda i: {"p": {"q": [a[i], None]}, "r": s[i]})


@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("name", VALUES)
def test_stored_and_made(rows, name, large):
    t = Table(name, large)
    a, l, ll, s, sl = t.a, t.l, t.ll, t.s, t.sl
    assert rows("coalesce(l, [a])", t.data) == each(lambda i: [a[i]] if l[i] is None else l[i])
    assert rows("coalesce(s, {'x': a, 'y': [a]})", t.data) == each(lambda i: {"x": a[i], "y": [a[i]]} if s[i] is None else s[i])
    # A part of the rows is stored, a part is made, and a part is NULL.
    choice = "CASE id % 3 WHEN 0 THEN {} WHEN 1 THEN {} END"
    assert rows(choice.format("ll", "[l, [a]]"), t.data) == each(lambda i: [ll[i], [l[i], [a[i]]], None][i % 3])
    assert rows(choice.format("sl", "[s, {'x': a, 'y': l}]"), t.data) == each(lambda i: [sl[i], [s[i], {"x": a[i], "y": l[i]}], None][i % 3])
    assert rows(choice.format("s.y", "l"), t.data, "WHERE id % 4 <> 0") == each(
        lambda i: [s[i] and s[i]["y"], l[i], None][i % 3], lambda i: i % 4 != 0)


@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("name", VALUES)
def test_parts_of_stored_lists(rows, name, large):
    t = Table(name, large)
    a, l, ll, s, sl = t.a, t.l, t.ll, t.s, t.sl
    for column, values in (("l", l), ("ll", ll), ("sl", sl)):
        assert rows(f"{column}[2:]", t.data) == each(lambda i, v=values: v[i] and v[i][1:])
        assert rows(f"{column}[1:1]", t.data, "WHERE id % 2 = 1") == each(lambda i, v=values: v[i] and v[i][:1], lambda i: i % 2)
        assert rows(f"[{column}[2:], {column}]", t.data) == each(lambda i, v=values: [v[i] and v[i][1:], v[i]])
    assert rows("{'x': s.y, 'y': ll[1]}", t.data) == each(lambda i: {"x": s[i] and s[i]["y"], "y": ll[i][0] if ll[i] else None})
    assert rows("list_concat([a], l[2:])", t.data) == each(lambda i: [a[i], *(l[i] or [])[1:]])


def test_maps(rows):
    maps = [None if i % 5 == 2 else [(k, None if (i + n) % 3 == 0 else i + n) for n, k in enumerate("abc"[: i % 4])] for i in range(ROWS)]
    data = pa.table({"id": range(ROWS), "m": pa.array(maps, pa.map_(pa.string(), pa.int64()))}).slice(1)
    kept = maps[1:]
    assert rows("{'m': m, 'n': [m]}", data) == [{"m": m, "n": [m]} for m in kept]
    assert rows("CASE WHEN id % 2 = 0 THEN m END", data) == [None if i % 2 else maps[i] for i in range(1, ROWS)]
    # The keys and values of these maps are made.
    cast = [m and [(k, None if v is None else str(v)) for k, v in m] for m in kept]
    assert rows("[m::MAP(VARCHAR, VARCHAR)]", data) == [[m] for m in cast]


def test_many_vectors(rows):
    # More of them, and more elements, than are copied in one block.
    n, width = 700, 40
    data = pa.table({"k": pa.array([None if i % 6 == 0 else i for i in range(n)], pa.int32()), "w": [f"t{i % 9}" for i in range(n)]})
    k = data["k"].to_pylist()
    add = [None if v is None else [v + j for j in range(width)] for v in k]
    lists = rows("[" + ", ".join(f"[k + {j}, NULL]" for j in range(width)) + "]", data)
    assert lists == [[[None if v is None else v[j], None] for j in range(width)] for v in add]
    structs = rows("[" + ", ".join(f"{{'n': k + {j}, 'w': w}}" for j in range(width)) + "]", data)
    assert structs == [[{"n": None if v is None else v[j], "w": f"t{i % 9}"} for j in range(width)] for i, v in enumerate(add)]


@pytest.mark.parametrize("kind", [pa.string(), pa.large_string()])
def test_bytes_under_nulls(rows, kind):
    full = pa.array([f"text {i}" for i in range(ROWS)], kind)
    every_third = pa.array([i % 3 != 0 for i in range(ROWS)])
    # The NULLs still have their bytes.
    texts = pa.Array.from_buffers(kind, ROWS, [every_third.buffers()[1], *full.buffers()[1:]])
    lists = pa.ListArray.from_arrays(pa.array(range(0, ROWS + 1, 2), pa.int32()), texts)
    data = pa.table({"id": range(ROWS // 2), "w": texts.slice(0, ROWS // 2), "l": lists}).slice(5)
    w = [f"text {i}" if i % 3 else None for i in range(ROWS)]
    pairs = [w[2 * i : 2 * i + 2] for i in range(ROWS // 2)]
    kept = range(5, ROWS // 2)
    assert rows("{'w': w, 'l': l}", data) == [{"w": w[i], "l": pairs[i]} for i in kept]
    assert rows("[w, w || '', 'x']", data) == [[w[i], w[i], "x"] for i in kept]
    assert rows("[l, [w], l[2:]]", data) == [[pairs[i], [w[i]], pairs[i][1:]] for i in kept]


def test_no_rows(rows):
    t = Table("int64")
    for expression in ("{'x': a, 'y': l}", "[[a], l]", "[s]", "sl[2:]", "coalesce(l, [a])"):
        assert rows(expression, t.data, "WHERE id < 0") == []
