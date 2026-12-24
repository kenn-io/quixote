"""Lengths of lists in columns, which come from the offsets, and of all other lists."""
import pyarrow as pa
import pyarrow.compute
import pytest
import quixote as qe


def lists(kind, rows):
    """`rows` lists of 0 to 6 elements. Every fifth is NULL and still has elements in storage."""
    lengths = [i * 5 % 7 for i in range(rows)]
    offsets = [0]
    for length in lengths:
        offsets.append(offsets[-1] + length)
    large = kind == "large_list"
    offsets = pa.array(offsets, pa.int64() if large else pa.int32())
    nulls = pa.array([i % 5 == 2 for i in range(rows)])
    items = pa.array(range(offsets[-1].as_py()), pa.int64())
    if kind == "map":
        # pyarrow makes a map with NULLs only from NULL offsets, which removes the elements.
        array = pa.MapArray.from_arrays(offsets, items, items)
        bitmap = pa.compute.invert(nulls).buffers()[1]
        array = pa.Array.from_buffers(array.type, rows, [bitmap, array.buffers()[1]], children=[array.values])
    else:
        array = (pa.LargeListArray if large else pa.ListArray).from_arrays(offsets, items, mask=nulls)
    return array, [None if i % 5 == 2 else length for i, length in enumerate(lengths)]


@pytest.mark.parametrize("kind", ["list", "large_list", "map"])
@pytest.mark.parametrize("start,rows", [(0, 1), (0, 100), (3, 61), (8, 64), (13, 5000)])
def test_length_of_a_sliced_column(kind, start, rows):
    array, lengths = lists(kind, start + rows + 9)
    table = pa.table({"l": array.slice(start, rows), "i": pa.array(range(rows), pa.int64())})
    expected = lengths[start:start + rows]
    with qe.Runtime() as rt, qe.Session(rt) as s:
        s.register("t", table)
        query = s.from_arrow(table).select(qe.col("l").list_length().alias("n"), "i")
        assert pa.table(query.collect())["n"].to_pylist() == expected
        # Rows that a filter removes do not count.
        query = s.from_arrow(table).filter(qe.col("i") % 3 == 1).select(qe.col("l").list_length().alias("n"))
        assert pa.table(query.collect())["n"].to_pylist() == expected[1::3]
        if kind != "map":
            present = [n for n in expected[1::3] if n is not None]
            total = sum(present) if present else None
            assert pa.table(s.sql("SELECT sum(len(l)) AS n FROM t WHERE i % 3 = 1").collect())["n"].to_pylist() == [total]


def test_length_of_lists_that_are_no_column():
    table = pa.table({"l": pa.array([[1, 2], None, [], [3]] * 5, pa.list_(pa.int64())),
                      "ll": pa.array([[[1], [2, 3, 4]], [None], None, []] * 5, pa.list_(pa.list_(pa.int64()))),
                      "m": pa.array([[("a", 1)], None, [], [("b", 2), ("c", 3)]] * 5, pa.map_(pa.string(), pa.int64())),
                      "s": pa.array([{"l": [1, 2, 3]}, {"l": None}, None, {"l": []}] * 5,
                                    pa.struct([("l", pa.list_(pa.int64()))])),
                      "i": pa.array(range(20), pa.int64())})
    col = qe.col
    with qe.Runtime() as rt, qe.Session(rt) as s:
        got = pa.table(s.from_arrow(table).select(
            col("ll").list_element(1).list_length().alias("inner"),
            col("m").map_keys().list_length().alias("keys"),
            col("m").list_length().alias("map"),
            col("s").struct_field("l").list_length().alias("field"),
            qe.coalesce(col("l"), col("s").struct_field("l")).list_length().alias("either")).collect()).to_pydict()
    assert got == {"inner": [3, None, None, None] * 5, "keys": [1, None, 0, 2] * 5, "map": [1, None, 0, 2] * 5,
                   "field": [3, None, None, 0] * 5, "either": [2, None, 0, 1] * 5}
