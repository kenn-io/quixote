"""Dictionaries that Quixote writes: which values they have, and that the pages point to the right ones."""
import datetime
import os
import random
import struct

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

# How to make value i of a column. All values of a column are different. The table looks up 1024 of them at a time.
KINDS = {
    "text": (pa.string(), lambda i: "" if i == 0 else f"value {i * 7919}"),
    "long text": (pa.string(), lambda i: f"{i * 7919 % 10_007:05}" + " and a rather long text" * 3),
    "binary": (pa.binary(), lambda i: struct.pack("<IH", i * 2654435761 % 2**32, i)),
    "smallint": (pa.int16(), lambda i: i * 7919 % 65_521 - 32_768),
    "int": (pa.int32(), lambda i: i * 1_000_003 % 2**31 - 2**30),
    "uint": (pa.uint32(), lambda i: 2**32 - 1 - i * 65536),
    "ubigint": (pa.uint64(), lambda i: 2**64 - 1 - (i << 32)),
    "float": (pa.float32(), lambda i: float(i) / 4),
    "double": (pa.float64(), lambda i: float(i) * 2**40),
    "timestamp": (pa.timestamp("us"), lambda i: datetime.datetime(2020, 1, 1) + datetime.timedelta(days=i)),
}


def write(path, table, **options):
    with qe.Session() as session:
        session.from_arrow(table).write_parquet(path, **options)
        assert session.scan_parquet(path).collect().to_arrow().equals(table)
    assert pq.read_table(path).equals(table)


@pytest.mark.parametrize("different", [1, 2, 256, 257, 1024, 1025, 2500])
@pytest.mark.parametrize("name", KINDS)
def test_each_value_is_in_the_dictionary_once(tmp_path, name, different):
    kind, make = KINDS[name]
    if name == "smallint" and different == 2500:
        pytest.skip("deltas take less")
    generator = random.Random(different)
    # First every value, so that the first page has all of them.
    order = list(range(different)) + [generator.randrange(different) for _ in range(12_000)]
    table = pa.table({"x": pa.array([None if i % 31 == 7 and i > different else make(k) for i, k in enumerate(order)], kind)})
    path = tmp_path / "t.parquet"
    write(path, table, compression="uncompressed")
    chunk = pq.read_metadata(path).row_group(0).column(0)
    assert chunk.has_dictionary_page
    if pa.types.is_string(kind) or pa.types.is_binary(kind):
        coded = pq.read_table(path, read_dictionary=["x"])["x"]
        assert [len(piece.dictionary) for piece in coded.chunks] == [different]
    # The dictionary, and for each row as many bits as its size needs.
    entry = {"text": 20, "long text": 80, "binary": 10}.get(name) or max(4, kind.bit_width // 8)
    assert chunk.total_compressed_size < entry * different + len(table) * (different - 1).bit_length() / 8 + len(table) / 8 + 500
    with duckdb.connect() as db:
        pq.write_table(table, tmp_path / "arrow.parquet")
        ours, theirs = (db.execute(f"SELECT x FROM '{tmp_path / p}'").fetchall() for p in ("t.parquet", "arrow.parquet"))
    assert ours == theirs


def test_numbers_that_are_equal_but_have_other_bits_stay_apart(tmp_path):
    bits = [0x0000000000000000, 0x8000000000000000, 0x7FF8000000000000, 0x7FF8000000000001, 0xFFF8000000000000, 0x3FF0000000000000]
    order = random.Random(3).choices(bits, k=12_000)
    numbers = pa.array(order, pa.uint64()).view(pa.float64())
    path = tmp_path / "t.parquet"
    with qe.Session() as session:
        session.from_arrow(pa.table({"x": numbers})).write_parquet(path)
        back = session.scan_parquet(path).collect().to_arrow()["x"].combine_chunks()
    assert pq.read_metadata(path).row_group(0).column(0).has_dictionary_page
    for column in (back, pq.read_table(path)["x"].combine_chunks()):
        assert column.view(pa.uint64()).to_pylist() == order


@pytest.mark.parametrize("name", KINDS)
def test_a_new_value_on_a_later_page(tmp_path, name):
    """The dictionary has the values of the whole row group, and each row group has its own."""
    kind, make = KINDS[name]
    generator = random.Random(1)
    # The values of page p are 50 * p to 50 * p + 99. So half of them are new on every page.
    order = [50 * (i // 1000) + generator.randrange(100) for i in range(8000)]
    table = pa.table({"x": pa.array([make(k) for k in order], kind)})
    path = tmp_path / "t.parquet"
    write(path, table, page_rows=1000, row_group_rows=5000, compression="uncompressed")
    footer = pq.read_metadata(path)
    assert [set(footer.row_group(i).column(0).encodings) for i in range(2)] == [{"PLAIN", "RLE", "RLE_DICTIONARY"}] * 2
    if pa.types.is_string(kind) or pa.types.is_binary(kind):
        pieces = pq.ParquetFile(path, read_dictionary=["x"])
        groups = [order[:5000], order[5000:]]
        assert [len(pieces.read_row_group(i)["x"].chunk(0).dictionary) for i in range(2)] == [len(set(group)) for group in groups]


def test_the_dictionary_is_given_up_if_it_does_not_help(tmp_path):
    generator, rows = random.Random(2), 40_000
    table = pa.table({
        "all different": pa.array(generator.sample(range(2**31), rows), pa.uint32()),
        "all different texts": [str(generator.getrandbits(80)) for _ in range(rows)],
        "only at first": [generator.randrange(100) / 7 if i < 9000 else generator.random() for i in range(rows)],
    })
    path = tmp_path / "t.parquet"
    write(path, table)
    footer = pq.read_metadata(path).row_group(0)
    assert not any(footer.column(i).has_dictionary_page for i in range(3))


def test_equal_values_in_a_row_take_little_space(tmp_path):
    table = pa.table({"x": [f"value {i // 400:03}" for i in range(40_000)]})
    path = tmp_path / "t.parquet"
    write(path, table, compression="uncompressed")
    chunk = pq.read_metadata(path).row_group(0).column(0)
    # 100 texts with their lengths, and a few bytes for each run. With seven bits for each row it would be 35,000 bytes more.
    assert chunk.has_dictionary_page and chunk.total_compressed_size < 100 * 13 + 100 * 5 + 500


def test_a_row_group_with_more_rows_than_a_dictionary_numbers(tmp_path):
    """Pages after the first million values use the dictionary as well, but not one with a value that is not in it."""
    rows = 1_100_000
    values = [i * 7919 % 1000 * 65_537 for i in range(rows)]
    values[-1] = 1
    table = pa.table({"x": pa.array(values, pa.int32())})
    path = tmp_path / "t.parquet"
    write(path, table, row_group_rows=rows, compression="uncompressed")
    chunk = pq.read_metadata(path).row_group(0).column(0)
    assert set(chunk.encodings) == {"PLAIN", "RLE", "RLE_DICTIONARY", "DELTA_BINARY_PACKED"}
    assert chunk.total_compressed_size < rows * 10 / 8 + 60_000
