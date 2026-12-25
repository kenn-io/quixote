"""Offset validation and conversion at the Arrow batch boundary."""
import struct

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("large", [False, True])
def test_sliced_byte_and_list_offsets(large):
    text = pa.large_string() if large else pa.string()
    lists = pa.large_list(text) if large else pa.list_(text)
    batch = pa.record_batch({
        "text": pa.array(["skip", "α", "", None, "end", "tail"], text),
        "items": pa.array([["skip"], [], [None, ""], None, ["end"], ["tail"]], lists),
    }).slice(1, 4)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        result = pa.table(session.from_arrow(batch).collect())
    assert result.schema == batch.schema
    assert result.to_pydict() == {"text": ["α", "", None, "end"], "items": [[], [None, ""], None, ["end"]]}
    del result
    assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("nested", [False, True])
def test_one_wrong_offset_is_found_at_every_place(large, nested):
    # The check runs over many offsets at a time, and the last ones may be fewer.
    code, low = ("q", -2**63) if large else ("i", -2**31)
    data = pa.py_buffer(bytes(4000))
    def column(offsets, skip):
        buffers = [None, pa.py_buffer(b"x" + struct.pack(f"={len(offsets)}{code}", *offsets)).slice(1)]
        rows = len(offsets) - 1 - skip
        if nested:
            typ = pa.large_list(pa.int8()) if large else pa.list_(pa.int8())
            return pa.Array.from_buffers(typ, rows, buffers, offset=skip, children=[pa.array([0] * 4000, pa.int8())])
        return pa.Array.from_buffers(pa.large_binary() if large else pa.binary(), rows, [*buffers, data], offset=skip)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        for count in (2, 3, 17, 40):
            right = [10 * i for i in range(count + 1)]
            for skip in (0, 1):
                assert pa.table(session.from_arrow(pa.record_batch({"v": column(right, skip)})).collect()).num_rows == count - skip
                for place in range(skip + 1, count):
                    # One below the last one, zero, a negative one, the lowest number, and one that lies far above the next.
                    for wrong in (right[place - 1] - 1, -1, low, -low - 1):
                        offsets = [*right[:place], wrong, *right[place + 1:]]
                        with pytest.raises(ValueError, match="descending"):
                            session.from_arrow(pa.record_batch({"v": column(offsets, skip)}))
    assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("nested", [False, True])
def test_descending_interior_offset_in_unaligned_slice(large, nested):
    # Both endpoints are in range. Only the interior 3 -> 2 step is invalid.
    offsets = pa.py_buffer(b"x" + struct.pack("=5q" if large else "=5i", 0, 1, 3, 2, 4)).slice(1)
    if nested:
        typ = pa.large_list(pa.int32()) if large else pa.list_(pa.int32())
        column = pa.Array.from_buffers(typ, 3, [None, offsets], offset=1,
                                       children=[pa.array([1, 2, 3, 4], pa.int32())])
    else:
        typ = pa.large_binary() if large else pa.binary()
        column = pa.Array.from_buffers(typ, 3, [None, offsets, pa.py_buffer(b"abcd")], offset=1)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match="descending"):
            session.from_arrow(pa.record_batch({"value": column}))
    assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("kind", ["text", "list", "struct"])
@pytest.mark.parametrize("source", ["table", "reader"])
def test_offsets_are_checked_in_columns_that_a_query_leaves_out(kind, source):
    """A query takes the batches of a table without another check, so none with bad offsets may get into one."""
    offsets = pa.py_buffer(struct.pack("=4i", 0, 3, 2, 4))
    text = pa.Array.from_buffers(pa.string(), 3, [None, offsets, pa.py_buffer(b"abcd")])
    column = {"text": lambda: text, "struct": lambda: pa.StructArray.from_arrays([text], ["s"]),
              "list": lambda: pa.Array.from_buffers(pa.list_(pa.int32()), 3, [None, offsets], children=[pa.array([1, 2, 3, 4], pa.int32())])}[kind]()
    good = pa.record_batch({"k": [1, 2, 3], "bad": pa.array([None] * 3, column.type)})
    table = pa.Table.from_batches([good, pa.record_batch({"k": [4, 5, 6], "bad": column})])
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match="descending"):
            query = session.from_arrow(table if source == "table" else table.to_reader())
            query.select("k").collect()
    assert runtime.stats()["working_live_bytes"] == 0


def test_queries_on_the_same_wide_table():
    """Every query takes over all columns of a table, with slices, nulls and nested values, and leaves them as they are."""
    rows = 1000
    table = pa.table({"k": range(rows)} | {f"s{c}": [None if k % 7 == c % 7 else f"text {k * c}" for k in range(rows)] for c in range(40)}
                     | {f"l{c}": [None if k % 5 == c else [str(k), None, "ä" * c] for k in range(rows)] for c in range(4)}
                     | {"r": [{"a": k, "b": [k] * (k % 3)} for k in range(rows)]}).slice(3, 900)
    table = pa.Table.from_batches(table.to_batches(max_chunksize=170))
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        for _ in range(2):
            assert pa.table(session.sql("SELECT sum(k) AS n FROM t").collect())["n"].to_pylist() == [sum(range(3, 903))]
            assert pa.table(session.sql("SELECT * FROM t").collect()).sort_by("k").equals(table.combine_chunks().cast(table.schema), check_metadata=False)
    assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("stream", [False, True])
def test_sliced_dictionary_values_and_indices(stream):
    strings = ["skip", "", None, "longer than twelve bytes", "π"]
    indices = pa.array([1, 2, 0, None, 3, 1, 2, 0, None, 3, 1], pa.int16())
    batch = pa.record_batch({
        "view": pa.DictionaryArray.from_arrays(indices, pa.array(strings, pa.string_view()).slice(1)),
        "text": pa.DictionaryArray.from_arrays(indices, pa.array(strings, pa.string()).slice(1)),
        "binary": pa.DictionaryArray.from_arrays(
            indices, pa.array([b"skip", b"", None, b"\x00\xff", b"x"], pa.large_binary()).slice(1)),
        "fixed": pa.array([b"xx", b"ab", None, b"cd", b"ef", b"gh", b"ij", b"kl", b"mn", b"op", b"qr"], pa.binary(2)),
    }).slice(1, 9)
    source = pa.Table.from_batches([batch]) if stream else batch
    with make_runtime() as runtime, qe.Session(runtime) as session:
        result = pa.table(session.from_arrow(source).collect())
    del source, batch
    expected = ["longer than twelve bytes", "", None, "π", None, "longer than twelve bytes", "", None, "π"]
    assert result.schema.types == [pa.string(), pa.string(), pa.large_binary(), pa.binary()]
    assert result.to_pydict() == {
        "view": expected,
        "text": expected,
        "binary": [b"\x00\xff", b"", None, b"x", None, b"\x00\xff", b"", None, b"x"],
        "fixed": [b"ab", None, b"cd", b"ef", b"gh", b"ij", b"kl", b"mn", b"op"],
    }
    del result
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


def test_only_valid_dictionary_indices_must_be_in_range():
    indices = pa.array([0, -1, 1], pa.int8())
    values = pa.array([b"left", b"right"], pa.binary_view())
    with make_runtime() as runtime, qe.Session(runtime) as session:
        invalid = pa.DictionaryArray.from_arrays(indices, values, safe=False)
        with pytest.raises(ValueError, match="dictionary index out of range"):
            session.from_arrow(pa.record_batch({"x": invalid}))
        masked = pa.Array.from_buffers(pa.int8(), 3, [pa.py_buffer(b"\x05"), indices.buffers()[1]])
        valid = pa.DictionaryArray.from_arrays(masked, values)
        result = session.from_arrow(pa.record_batch({"x": valid})).collect()
        assert pa.table(result).to_pydict() == {"x": [b"left", None, b"right"]}
        del result
    assert runtime.stats()["working_live_bytes"] == 0


def test_empty_dictionary_payload_and_query_limit():
    values = pa.DictionaryArray.from_arrays(pa.array([0, 1, None, 0], pa.int8()), pa.array(["", None]))
    with make_runtime() as runtime:
        with qe.Session(runtime, query_memory_limit=1) as session:
            query = session.from_arrow(pa.record_batch({"x": values}))
            with pytest.raises(qe.ResourceLimitError):
                query.collect()
            del query
            assert runtime.stats()["working_live_bytes"] == 0
        with qe.Session(runtime) as session:
            result = session.from_arrow(pa.record_batch({"x": values})).collect()
            assert pa.table(result).to_pydict() == {"x": ["", None, None, ""]}
            del result
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
