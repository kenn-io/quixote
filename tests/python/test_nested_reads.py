"""Fields of structs and elements of lists, read out of columns."""
import datetime
import decimal

import pyarrow as pa
import pytest

import quixote as qx

VALUES = {
    pa.int64(): [1, -(2**63), 2**63 - 1, 7],
    pa.uint64(): [0, 2**64 - 1, 5, 6],
    pa.int8(): [-128, 127, 0, 1],
    pa.float32(): [1.5, -0.25, 0.0, 3.0],
    pa.float64(): [1.5, -0.25, 1e300, 3.0],
    pa.bool_(): [True, False, False, True],
    pa.string(): ["a", "", "longer than sixteen bytes", "é"],
    pa.large_binary(): [b"\x00", b"", b"x" * 40, b"y"],
    pa.date32(): [datetime.date(2024, 1, day) for day in (1, 2, 3, 4)],
    pa.decimal128(30, 2): [decimal.Decimal(n) / 100 for n in (1, -2, 10**25, 4)],
    pa.list_(pa.int32()): [[1, 2], [], [3], [4, 5, 6]],
    pa.struct([("x", pa.int64()), ("y", pa.string())]): [{"x": n, "y": str(n)} for n in (1, 2, 3, 4)],
}
types = pytest.mark.parametrize("typ", VALUES, ids=str)


@pytest.fixture
def session():
    return qx.Session()


def values(typ, count, null_every=0):
    known = VALUES[typ]
    return [None if null_every and i % null_every == 2 else known[i % len(known)] for i in range(count)]


def read(session, sql, column, name="v"):
    session.register("t", pa.table({name: column, "i": range(len(column))}))
    everything = session.sql(f"SELECT {sql} AS x FROM t").to_arrow()["x"].to_pylist()
    some = session.sql(f"SELECT {sql} AS x FROM t WHERE i % 3 = 1").to_arrow()["x"].to_pylist()
    assert some == everything[1::3]
    return everything


@types
@pytest.mark.parametrize("struct_nulls", [False, True], ids=["structs", "null-structs"])
@pytest.mark.parametrize("field_nulls", [0, 5], ids=["fields", "null-fields"])
@pytest.mark.parametrize("parent, child", [(0, 0), (3, 0), (0, 3), (5, 11)])
def test_a_field_of_a_struct(session, typ, struct_nulls, field_nulls, parent, child):
    count = 130
    stored = values(typ, count + parent + child, field_nulls)
    field = pa.array(stored, typ).slice(child)
    # A null struct can have values in storage.
    null = [struct_nulls and i % 4 == 1 for i in range(count + parent)]
    column = pa.StructArray.from_arrays([pa.array(range(count + parent)), field], ["other", "f"], mask=pa.array(null)).slice(parent)
    want = [None if gone else value for gone, value in zip(null, stored[child:])][parent:]
    assert read(session, "v.f", column) == want


@pytest.mark.parametrize("typ", [pa.int64(), pa.bool_(), pa.string(), pa.list_(pa.int32())], ids=str)
def test_a_struct_and_its_field_share_a_bitmap(session, typ):
    # The field starts one bit later in it, so other rows are null there.
    bitmap = pa.py_buffer(bytes([0b10110110]))
    stored = pa.array(values(typ, 8), typ)
    field = pa.Array.from_buffers(typ, 7, [bitmap, *stored.buffers()[1:1 + (3 if pa.types.is_string(typ) else 1)]], offset=1,
                                  children=[stored.values] if pa.types.is_list(typ) else None)
    column = pa.Array.from_buffers(pa.struct([("f", typ)]), 7, [bitmap], children=[field])
    want = [row and row["f"] for row in column.to_pylist()]
    assert want.count(None) > column.null_count
    assert read(session, "v.f", column) == want


def lists(typ, large, nulls):
    """Lists of 0 to 3 values. A null list has values in storage."""
    sizes = [i * 7 % 4 for i in range(120)]
    ends = [2]
    for size in sizes:
        ends.append(ends[-1] + size)
    stored = values(typ, ends[-1] + 3, 5 if nulls else 0)
    kind, offsets = (pa.LargeListArray, pa.int64()) if large else (pa.ListArray, pa.int32())
    mask = pa.array([nulls and i % 6 == 3 for i in range(len(sizes))])
    column = kind.from_arrays(pa.array(ends, offsets), pa.array([*stored[:1], *stored], typ).slice(1), mask=mask)
    return column.slice(5), [None if mask[i].as_py() else stored[ends[i]:ends[i + 1]] for i in range(5, len(sizes))]


@types
@pytest.mark.parametrize("nulls", [False, True], ids=["full", "nulls"])
@pytest.mark.parametrize("large", [False, True], ids=["list", "large-list"])
def test_an_element_of_a_list(session, typ, large, nulls):
    column, rows = lists(typ, large, nulls)
    for index in (1, 3, 4, -1, -3, -4, 2**63 - 1, -(2**63) + 1):
        at = index - 1 if index > 0 else index
        want = [row[at] if row and -len(row) <= at < len(row) else None for row in rows]
        assert read(session, f"v[{index}]", column) == want


@pytest.mark.parametrize("nulls", [False, True], ids=["full", "nulls"])
def test_a_field_of_a_struct_in_a_list(session, nulls):
    typ = next(t for t in VALUES if pa.types.is_struct(t))
    column, rows = lists(typ, False, nulls)
    want = [row[1] if row and len(row) > 1 else None for row in rows]
    for name in ("x", "y"):
        assert read(session, f"v[2].{name}", column) == [value and value[name] for value in want]
    want = [row[i % 2]["x"] if row and len(row) > i % 2 and row[i % 2] else None for i, row in enumerate(rows)]
    assert read(session, "(CASE WHEN i % 2 = 0 THEN v[1] ELSE v[2] END).x", column) == want


def test_lists_without_any_element(session):
    assert read(session, "v[1]", pa.array([[], None, []], pa.list_(pa.string()))) == [None] * 3
    assert read(session, "v[1].x", pa.array([[], None], pa.list_(pa.struct([("x", pa.int64())])))) == [None] * 2


@pytest.mark.parametrize("sql", ["CAST(s.l AS {})", "CAST(s.a AS STRUCT(l {})).l", "CAST(s.a.l AS {})", "CAST(s AS STRUCT(a STRUCT(l {0}), l {0})).a.l",
                                 "CAST(CAST(s.a AS STRUCT(l {1}, x BIGINT)) AS STRUCT(l {0})).l",
                                 "CAST(CAST(s AS STRUCT(a STRUCT(l {1}, x BIGINT))) AS STRUCT(a STRUCT(l {0}))).a.l"])
@pytest.mark.parametrize("own_nulls", [False, True], ids=["", "own-nulls"])
@pytest.mark.parametrize("deep", [False, True], ids=["list", "list-of-lists"])
def test_a_cast_leaves_out_what_a_null_hides(session, sql, own_nulls, deep):
    # The struct that is null has elements in storage, which take more than the limit once they are cast.
    hidden = 40_000
    lists = pa.ListArray.from_arrays(pa.array([0, hidden, hidden + 2], pa.int32()), pa.nulls(hidden + 2, pa.int32()).fill_null(5))
    if deep:
        lists = pa.ListArray.from_arrays(pa.array([0, 1, 1, 2, 2], pa.int32()), lists, mask=pa.array([False, False, False, own_nulls]))
        want, typ = [None, [], [[5, 5]], None if own_nulls else []], "BIGINT[][]"
    else:
        lists = pa.concat_arrays([lists, pa.array([None if own_nulls else []], lists.type)])
        want, typ = [None, [5, 5], None if own_nulls else []], "BIGINT[]"
    inner = pa.StructArray.from_arrays([lists], ["l"])
    null = pa.array([i == 0 for i in range(len(lists))])
    session.register("t", pa.table({"s": pa.StructArray.from_arrays([inner, lists], ["a", "l"], mask=null)}))
    rows = session.sql(f"SELECT {sql.format(typ, typ.replace('BIGINT', 'INTEGER'))} AS x FROM t").to_arrow(memory_limit="128 KiB")
    assert rows["x"].to_pylist() == want


def test_a_missing_element_shows_no_other_row(session):
    session.register("t", pa.table({"l": pa.array([[41], []], pa.list_(pa.int64())), "i": [0, 1]}))
    result = session.sql("SELECT l[1] AS x FROM t WHERE i = 1").to_arrow()["x"].combine_chunks()
    assert result.to_pylist() == [None]
    assert pa.Array.from_buffers(pa.int64(), 1, [None, result.buffers()[1]], offset=result.offset).to_pylist() == [0]


def test_reads_in_keys_and_aggregates(session):
    column = pa.StructArray.from_arrays([pa.array(["a", "b", "a", "b", "c"]), pa.array([[1], [2, 5], [3], [4], []])], ["k", "l"],
                                        mask=pa.array([False, False, False, True, False]))
    session.register("t", pa.table({"v": column}))
    rows = session.sql("SELECT v.k AS k, sum(v.l[1]) AS s, max(v.k) AS m, count(v.l) AS n FROM t GROUP BY v.k ORDER BY k").to_arrow()
    assert rows.to_pydict() == {"k": ["a", "b", "c", None], "s": [4, 2, None, None], "m": ["a", "b", "c", None], "n": [2, 1, 1, 0]}
