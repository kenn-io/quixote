"""Repetition and definition levels that writers seldom produce, and damaged ones."""
import os
import random
import struct
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from parquet_footer import data_page, dictionary_page, replace_pages

pytestmark = pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")

PLAIN, RLE, DELTA, DELTA_LENGTH, DELTA_STRINGS, DICTIONARY, STREAMS = 0, 3, 5, 6, 7, 8, 9


def leaves(field, path=(), definition=0, repetition=0):
    """The child numbers, type and highest levels of each leaf below a field."""
    kind = field.type
    definition += field.nullable
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        return leaves(kind.value_field, (*path, 0), definition + 1, repetition + 1)
    if pa.types.is_struct(kind):
        return [leaf for i in range(kind.num_fields)
                for leaf in leaves(kind.field(i), (*path, i), definition, repetition)]
    return [(path, kind, definition, repetition)]


def shred(field, value, path, repetition=0, definition=0, depth=0):
    """The events (repetition, definition, value) of one leaf for one value of a field."""
    if field.nullable:
        if value is None:
            return [(repetition, definition, None)]
        definition += 1
    kind = field.type
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        if not value:
            return [(repetition, definition, None)]
        return [event for i, item in enumerate(value)
                for event in shred(kind.value_field, item, path[1:], depth + 1 if i else repetition,
                                   definition + 1, depth + 1)]
    if pa.types.is_struct(kind):
        child = kind.field(path[0])
        return shred(child, value[child.name], path[1:], repetition, definition, depth)
    return [(repetition, definition, value)]


def plain(kind, values):
    if pa.types.is_boolean(kind):
        bits = sum(1 << i for i, value in enumerate(values) if value)
        return bits.to_bytes((len(values) + 7) // 8, "little")
    if pa.types.is_decimal(kind):
        values = [int(value.scaleb(kind.scale)) for value in values]
    if pa.types.is_integer(kind) or pa.types.is_decimal(kind):
        return b"".join(struct.pack("<q", value) for value in values)
    return b"".join(struct.pack("<I", len(value.encode())) + value.encode() for value in values)


def encode(kind, value, encoding):
    """One value, which must be small."""
    if encoding == RLE:
        return struct.pack("<I", 2) + bytes([2, value])
    if encoding in (PLAIN, STREAMS):
        return plain(kind, [value])

    def delta(number):
        return bytes([0x80, 1, 4, 1, 2 * number])

    if encoding == DELTA:
        return delta(int.from_bytes(plain(kind, [value]), "little"))
    prefix = delta(0) if encoding == DELTA_STRINGS else b""
    return prefix + delta(len(value)) + value.encode()


def page(events, leaf, version="1.0", **wrong):
    _, kind, definition, repetition = leaf
    values = plain(kind, [value for _, level, value in events if level == definition])
    return data_page([event[0] for event in events], [event[1] for event in events], values,
                     repetition, definition, version, **wrong)


def write(path, field, rows, split, version="1.0", codec=None, **options):
    """Write rows of one column. split(events) returns the events of each page of a leaf."""
    write_schema(path, field, rows)
    chunks = []
    for leaf in leaves(field):
        events = [event for row in rows for event in shred(field, row, leaf[0])]
        chunks.append([page(part, leaf, version, codec=codec, **options) for part in split(events)])
    replace_pages(path, chunks, codec)


def write_schema(path, field, rows):
    """A file whose pages are to be replaced."""
    table = pa.table({field.name: pa.array(rows, field.type)}, schema=pa.schema([field]))
    pq.write_table(table, path, store_decimal_as_integer=True)


def read(path):
    with qe.Runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        table = pa.table(s.scan_parquet(path).collect())
        table.validate(full=True)
        return table.column(0).to_pylist()


NARROW = pa.decimal128(18, 2)  # Stored as INT64.
INTS = pa.field("l", pa.list_(pa.int64()))
DEEP = pa.field("l", pa.list_(pa.list_(pa.string())))
PAIR = pa.field("l", pa.list_(pa.struct([("a", pa.int64()), ("b", pa.bool_()), ("c", pa.list_(pa.string()))])))
REQUIRED = pa.field("l", pa.list_(pa.field("element", pa.struct([pa.field("a", pa.int64(), False)]), True)), False)


def random_value(rng, field):
    if field.nullable and rng.random() < 0.2:
        return None
    kind = field.type
    if pa.types.is_list(kind):
        return [random_value(rng, kind.value_field) for _ in range(rng.choice([0, 0, 1, 2, 9]))]
    if pa.types.is_struct(kind):
        return {child.name: random_value(rng, child) for child in kind}
    if pa.types.is_boolean(kind):
        return rng.random() < 0.5
    return rng.randrange(100) if pa.types.is_integer(kind) else "é" * rng.randrange(4)


@pytest.mark.parametrize("version,packed", [("1.0", False), ("1.0", True), ("2.0", False)])
@pytest.mark.parametrize("field", [INTS, DEEP, PAIR, REQUIRED], ids=["ints", "deep", "pair", "required"])
def test_pages_that_split_rows_and_lists_anywhere(tmp_path, field, version, packed):
    path = tmp_path / "pages.parquet"
    for seed in range(12):
        rng = random.Random(seed)
        rows = [random_value(rng, field) for _ in range(rng.choice([1, 7, 90]))]

        def split(events):
            parts, start = [], 0
            while start < len(events):
                stop = min(len(events), start + rng.choice([0, 1, 2, 5, 40, 300]))
                # A V2 page starts with a row.
                while version == "2.0" and stop < len(events) and events[stop][0]:
                    stop += 1
                parts.append(events[start:stop])
                start = stop
            return parts

        write(path, field, rows, split, version, packed=packed)
        assert read(path) == rows


@pytest.mark.parametrize("codec", [None, "snappy", "zstd"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("kind,value", [
    (pa.int64(), 7), (NARROW, Decimal("0.07")), (pa.string(), "seven"), (pa.bool_(), True)], ids=str)
def test_pages_without_any_element(tmp_path, kind, value, version, codec):
    path = tmp_path / "empty.parquet"
    empty, full = [None, [], []], [[value], [None, value]]
    for pages in ([empty], [empty, full], [full, empty], [empty, empty, full, empty, empty, full], [empty] * 3):
        rows = [row for part in pages for row in part]
        field = pa.field("l", pa.list_(kind))

        def split(events, sizes=[sum(max(len(row or []), 1) for row in part) for part in pages]):
            starts = [sum(sizes[:i]) for i in range(len(sizes) + 1)]
            return [events[a:b] for a, b in zip(starts, starts[1:])]

        write(path, field, rows, split, version, codec)
        assert read(path) == rows


def damaged(tmp_path, field, rows, change, version="1.0"):
    """Read a file of one page for each leaf after change(leaf number, events), which returns a page."""
    path = tmp_path / "damaged.parquet"
    write_schema(path, field, rows)
    chunks = []
    for number, leaf in enumerate(leaves(field)):
        events = [event for row in rows for event in shred(field, row, leaf[0])]
        result = change(number, events)
        parts, wrong = result if isinstance(result, tuple) else (result, {})
        if not parts or not isinstance(parts[0], list):
            parts = [parts]
        chunks.append([page(part, leaf, version, **wrong) for part in parts])
    replace_pages(path, chunks)
    with pytest.raises(ValueError) as error:
        read(path)
    return str(error.value)


@pytest.mark.parametrize("events", [
    [(1, 3, 1), (1, 3, 2), (0, 3, 3)],  # The first row starts in the middle.
    [[], [(1, 3, 1), (0, 3, 2), (0, 3, 3)]],
])
def test_first_event_continues_a_row(tmp_path, events):
    assert "first Parquet leaf event" in damaged(tmp_path, INTS, [[1], [2], [3]], lambda *_: events)


@pytest.mark.parametrize("field,rows,events", [
    (INTS, [[1], [2]], [(0, 1, None), (1, 3, 1), (0, 3, 2)]),  # after an empty list
    (INTS, [[1], [2]], [(0, 0, None), (1, 3, 1), (0, 3, 2)]),  # after a null list
    (INTS, [[1], [2]], [(0, 3, 1), (1, 1, None), (0, 3, 2)]),  # with an empty list
    (INTS, [[1], [2]], [(0, 3, 1), (1, 0, None), (0, 3, 2)]),
    (INTS, [[1], [2]], [[(0, 3, 1), (0, 1, None)], [(1, 3, 2)]]),  # on the next page
    (INTS, [[1], [2]], [[(0, 3, 1), (0, 1, None)], [], [(1, 3, 2)]]),
    (DEEP, [[["a"]], [["b"]]], [(0, 3, None), (2, 5, "a"), (0, 5, "b")]),  # in the inner list
    (DEEP, [[["a"]], [["b"]]], [(0, 1, None), (2, 5, "a"), (0, 5, "b")]),
    (DEEP, [[["a"]], [["b"]]], [(0, 5, "a"), (2, 2, None), (0, 5, "b")]),
])
def test_repetition_continues_an_absent_element(tmp_path, field, rows, events):
    assert "continues an absent element" in damaged(tmp_path, field, rows, lambda *_: events)


@pytest.mark.parametrize("second", [
    [(0, 4, 1), (0, 4, 2), (1, 4, 3)],  # The same elements in other lists.
    [(0, 4, 1), (1, 4, 2), (0, 2, None)],  # A null in place of a struct.
    [(0, 4, 1), (1, 4, 2), (0, 1, None)],
    [(0, 4, 1), (1, 4, 2), (0, 4, 3), (1, 4, 4)],  # Another element at the end.
    [(0, 4, 1), (1, 4, 2), (0, 4, 3), (0, 4, 4)],  # Another row.
])
def test_siblings_disagree(tmp_path, second):
    field = pa.field("l", pa.list_(pa.struct([("a", pa.int64()), ("b", pa.int64())])))
    rows = [[{"a": 1, "b": 1}, {"a": 2, "b": 2}], [{"a": 3, "b": 3}]]
    message = damaged(tmp_path, field, rows, lambda number, events: second if number else events)
    assert "disagree" in message


@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("events", [
    [(0, 3, 1), (0, 3, 2), (0, 3, 3), (0, 3, 4)],
    [(0, 3, 1), (0, 3, 2), (1, 3, 3)],
])
def test_other_number_of_rows(tmp_path, events, version):
    message = damaged(tmp_path, INTS, [[1], [2], [3]], lambda *_: events, version)
    assert "length disagrees" in message


@pytest.mark.parametrize("wrong", [{"rows": 1}, {"rows": 3}, {"nulls": 0}, {"nulls": 3}])
def test_v2_header_disagrees_with_levels(tmp_path, wrong):
    message = damaged(tmp_path, INTS, [[1], [None, 2]], lambda _, events: (events, wrong), "2.0")
    assert "V2 row or null count" in message


@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_level_stream_of_another_length(tmp_path, version):
    rows = [[1], [2, 3]]
    message = damaged(tmp_path, INTS, rows, lambda _, events: (events, {"extra_levels": b"\x10\x01"}), version)
    assert "excess Parquet levels" in message


@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("kind,value,encoding,message", [
    (pa.int64(), 7, DELTA, "delta count disagrees"),
    (NARROW, Decimal("0.07"), DELTA, "delta count disagrees"),
    (pa.int64(), 7, STREAMS, "BYTE_STREAM_SPLIT size disagrees"),
    (pa.string(), "seven", PLAIN, "trailing PLAIN string data"),
    (pa.string(), "seven", DELTA_LENGTH, "count disagrees"),
    (pa.string(), "seven", DELTA_STRINGS, "count disagrees"),
    (pa.bool_(), True, PLAIN, "excess Parquet Boolean values"),
    (pa.bool_(), True, RLE, "excess Parquet Boolean values"),
], ids=str)
def test_values_behind_a_page_without_elements(tmp_path, kind, value, encoding, message, version):
    field = pa.field("l", pa.list_(kind))
    path = tmp_path / "trailing.parquet"
    rows = [[value], None, []]
    write_schema(path, field, rows)
    encoded = encode(kind, value, encoding)
    first = data_page([0], [3], encoded, 1, 3, version, encoding)
    absent = data_page([0, 0], [0, 1], b"", 1, 3, version)
    replace_pages(path, [[first, absent]])
    assert read(path) == rows
    replace_pages(path, [[first, data_page([0, 0], [0, 1], encoded, 1, 3, version, encoding)]])
    with pytest.raises(ValueError, match=message):
        read(path)


@pytest.mark.parametrize("codec", [None, "snappy", "zstd"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("kind,values,encodings", [
    (pa.int64(), [7, 8], [PLAIN, DELTA, STREAMS, DICTIONARY]),
    (NARROW, [Decimal("0.07"), Decimal("0.08")], [PLAIN, DELTA, STREAMS, DICTIONARY]),
    (pa.string(), ["seven", "eight"], [PLAIN, DELTA_LENGTH, DELTA_STRINGS, DICTIONARY]),
    (pa.bool_(), [False, True], [PLAIN, RLE]),
], ids=["int64", "decimal", "string", "bool"])
@pytest.mark.parametrize("container", ["list", "struct"])
def test_page_without_values_does_not_read_on_in_the_page_before(tmp_path, container, kind, values, encodings,
                                                                 version, codec):
    if container == "list":
        field = pa.field("v", pa.list_(kind))
        rows = [[value] for value in reversed(values)]
        level_bytes = 4 if version == "2.0" else 12
    else:
        # Without optional fields a page has no levels, so it can be empty.
        field = pa.field("v", pa.struct([pa.field("a", kind, False)]), False)
        rows = [{"a": value} for value in reversed(values)]
        level_bytes = 0
    path = tmp_path / "pages.parquet"
    write_schema(path, field, rows)
    ((_, _, definition, repetition),) = leaves(field)

    def one_value(encoded, encoding, **wrong):
        return data_page([0], [definition], encoded, repetition, definition, version, encoding, codec=codec, **wrong)

    if kind == pa.bool_():
        # Eight packed values, of which the page needs one.
        before = [one_value(b"\2\0\0\0\x03\xff", RLE)]
    else:
        # The index 1, 2048 times. The page needs one of them.
        before = [dictionary_page(plain(kind, values), 2, codec), one_value(b"\x01\x80\x20\x01", DICTIONARY)]
    last = plain(kind, values[:1])
    replace_pages(path, [[*before, one_value(last, PLAIN)]], codec)
    assert read(path) == rows

    # The page has nothing for its value, or only its header says so. For zstd that is enough to decode nothing.
    missing = "truncated Parquet|(delta read|PLAIN string) count|(count|SPLIT size) disagrees"
    pages = [(b"", {})]
    if codec == "zstd" and (version == "2.0" or not level_bytes):
        pages.append((last, {"size": level_bytes}))
    for encoding in encodings:
        for encoded, wrong in pages:
            replace_pages(path, [[*before, one_value(encoded, encoding, **wrong)]], codec)
            with pytest.raises(ValueError, match=missing):
                read(path)
