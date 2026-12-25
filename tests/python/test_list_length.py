"""Lengths of lists in columns, which come from the offsets, and of all other lists."""
import collections

import pyarrow as pa
import pyarrow.compute
import pytest
import quixote as qe


def lists(kind, rows, with_nulls=True):
    """`rows` lists of 0 to 6 elements. Every fifth is NULL and still has elements in storage."""
    lengths = [i * 5 % 7 for i in range(rows)]
    offsets = [0]
    for length in lengths:
        offsets.append(offsets[-1] + length)
    large = kind == "large_list"
    offsets = pa.array(offsets, pa.int64() if large else pa.int32())
    nulls = pa.array([i % 5 == 2 for i in range(rows)])
    items = pa.array(range(offsets[-1].as_py()), pa.int64())
    if not with_nulls:
        make = {"map": pa.MapArray, "list": pa.ListArray, "large_list": pa.LargeListArray}[kind]
        return make.from_arrays(offsets, *[items] * (2 if kind == "map" else 1)), lengths
    if kind == "map":
        # pyarrow makes a map with NULLs only from NULL offsets, which removes the elements.
        array = pa.MapArray.from_arrays(offsets, items, items)
        bitmap = pa.compute.invert(nulls).buffers()[1]
        array = pa.Array.from_buffers(array.type, rows, [bitmap, array.buffers()[1]], children=[array.values])
    else:
        array = (pa.LargeListArray if large else pa.ListArray).from_arrays(offsets, items, mask=nulls)
    return array, [None if i % 5 == 2 else length for i, length in enumerate(lengths)]


@pytest.mark.parametrize("with_nulls", [True, False])
@pytest.mark.parametrize("kind", ["list", "large_list", "map"])
@pytest.mark.parametrize("start,rows", [(0, 1), (5, 0), (0, 100), (3, 61), (8, 64), (13, 5000)])
def test_length_of_a_sliced_column(kind, start, rows, with_nulls):
    array, lengths = lists(kind, start + rows + 9, with_nulls)
    table = pa.table({"l": array.slice(start, rows), "i": pa.array(range(rows), pa.int64())})
    # The next batch uses the buffers of the one before it again.
    table = pa.concat_tables([table.slice(0, rows // 2), table.slice(rows // 2)])
    expected = lengths[start:start + rows]
    some = [(i, n) for i, n in enumerate(expected) if i % 3 == 1]
    length, i = qe.col("l").list_length(), qe.col("i")
    with qe.Runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
        source = lambda: s.from_arrow(table)
        read = lambda query: list(zip(*(column.to_pylist() for column in pa.table(query.collect()).columns)))
        assert read(source().select(i, length.alias("n"))) == list(enumerate(expected))
        # Rows that a filter removes, and what is stored for a NULL, do not count.
        assert read(source().filter(i % 3 == 1).select(i, length.alias("n"))) == some
        assert read(source().filter((i % 3 == 1) & (length > 2)).select(i, (length + length).alias("n"))) == [
            (row, 2 * n) for row, n in some if n is not None and n > 2]
        groups = collections.Counter(n for _, n in some)
        counts = source().filter(i % 3 == 1).group_by(length.alias("n")).agg(qe.count_rows().alias("c"), length.sum().alias("s"))
        assert sorted(read(counts), key=str) == sorted(
            ((n, c, None if n is None else n * c) for n, c in groups.items()), key=str)


def test_length_of_lists_that_are_no_column():
    table = pa.table({"l": pa.array([[1, 2], None, [], [3]] * 5, pa.list_(pa.int64())),
                      "ll": pa.array([[[1], [2, 3, 4]], [None], None, []] * 5, pa.list_(pa.list_(pa.int64()))),
                      "m": pa.array([[("a", 1)], None, [], [("b", 2), ("c", 3)]] * 5, pa.map_(pa.string(), pa.int64())),
                      "s": pa.array([{"l": [1, 2, 3]}, {"l": [7, None, 8, 9]}, None, {"l": []}] * 5,
                                    pa.struct([("l", pa.list_(pa.int64()))])),
                      "i": pa.array(range(20), pa.int64())})
    col = qe.col
    with qe.Runtime() as rt, qe.Session(rt) as s:
        got = pa.table(s.from_arrow(table).select(
            col("ll").list_element(1).list_length().alias("inner"),
            col("m").map_keys().list_length().alias("keys"),
            col("m").map_values().list_length().alias("values"),
            col("s").struct_field("l").list_length().alias("field"),
            col("l").cast(qe.Type.large_list(qe.Type.utf8)).list_length().alias("cast"),
            qe.if_else(col("i") % 2 == 0, col("l"), col("s").struct_field("l")).list_length().alias("chosen"),
            qe.coalesce(col("l"), col("s").struct_field("l")).list_length().alias("either")).collect()).to_pydict()
    assert got == {"inner": [3, None, None, None] * 5, "keys": [1, None, 0, 2] * 5, "values": [1, None, 0, 2] * 5,
                   "field": [3, 4, None, 0] * 5, "cast": [2, None, 0, 1] * 5, "chosen": [2, 4, 0, 0] * 5,
                   "either": [2, 4, 0, 1] * 5}


def test_length_of_a_list_that_failed():
    table = pa.table({"l": pa.array([[1], [1000]], pa.list_(pa.int64()))})
    with qe.Runtime() as rt, qe.Session(rt) as s:
        query = s.from_arrow(table).select(qe.col("l").cast(qe.Type.list_(qe.Type.int8)).list_length().alias("n"))
        with pytest.raises((ValueError, OverflowError)):
            query.collect()
