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
    "time": (pa.time64("us"), lambda i: (datetime.datetime.min + datetime.timedelta(microseconds=i * 1_000_003 % 86_400_000_000)).time()),
}


def write(path, table, **options):
    with qe.Session() as session:
        session.from_arrow(table).write_parquet(path, **options)
        assert session.scan_parquet(path).collect().to_arrow().equals(table)
    assert pq.read_table(path).equals(table)


@pytest.mark.parametrize("name, different", [(name, n) for name in KINDS for n in (1, 1025)] +
                         [(name, n) for name in ("text", "double") for n in (2, 256, 257, 1024, 2500)])
def test_each_value_is_in_the_dictionary_once(tmp_path, name, different):
    kind, make = KINDS[name]
    generator = random.Random(different)
    # First every value, so that the first page has all of them.
    order = list(range(different)) + [generator.randrange(different) for _ in range(8000)]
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


@pytest.mark.parametrize("name", [*KINDS, "tinyint", "date64", "time in seconds"])
def test_values_between_nulls(tmp_path, name):
    """The writer looks at up to 64 rows at a time, and a column can start within a byte of its validity bits."""
    kind, make = {"tinyint": (pa.int8(), lambda i: i % 256 - 128),
                  "date64": (pa.date64(), lambda i: datetime.date(1960, 1, 1) + datetime.timedelta(days=i)),
                  "time in seconds": (pa.time32("s"), lambda i: datetime.time(i // 60 % 24, i % 60, 59))}.get(name) or KINDS[name]
    generator = random.Random(name)
    valid = [False] * 70 + [True] * 200 + [i % 2 == 0 for i in range(130)] + [i % 64 == 63 for i in range(300)]
    valid += [generator.random() < share for share in (0.02, 0.5, 0.98) for _ in range(500)]
    values = pa.array([make(generator.randrange(200)) if there else None for there in valid], kind)
    for offset in (0, 1, 7, 8, 63):
        for rows in (1, 65, 1500, len(values) - offset):
            part = values.slice(offset, rows)
            table = pa.table({"flat": part, "struct": pa.StructArray.from_arrays([part], ["x"]),
                              "two batches": pa.chunked_array([part.slice(0, rows // 3), part.slice(rows // 3)])})
            path = tmp_path / "t.parquet"
            with qe.Session() as session:
                session.from_arrow(table).write_parquet(path, page_rows=450, overwrite=True)
            assert pq.read_table(path).cast(table.schema).to_pydict() == table.to_pydict()


@pytest.mark.parametrize("kind, low", [(pa.int16(), -20), (pa.int32(), -100), (pa.int32(), -2**31), (pa.uint32(), 2**32 - 30_000),
                                       (pa.uint64(), 2**64 - 30_000), (pa.timestamp("us"), -100)])
def test_numbers_close_together_and_far_away(tmp_path, kind, low):
    """The writer remembers the numbers of values close to each other by their distance. Later pages can have others."""
    generator = random.Random(low)
    near = [low + 100 * generator.randrange(300) for _ in range(9000)]
    far = [-30_000 + i % 7 if kind == pa.int16() else 50_000 + i % 7 for i in range(100)]
    table = pa.table({"x": pa.array(near[:4500] + far + near[4500:], kind)})
    path = tmp_path / "t.parquet"
    write(path, table, page_rows=1000, compression="uncompressed")
    assert pq.read_metadata(path).row_group(0).column(0).has_dictionary_page


def test_numbers_that_are_equal_but_have_other_bits_stay_apart(tmp_path):
    bits = [0x0000000000000000, 0x8000000000000000, 0x7FF8000000000000, 0x7FF8000000000001, 0xFFF8000000000000, 0x3FF0000000000000]
    order = random.Random(3).choices(bits, k=1800)
    numbers = pa.array(order, pa.uint64()).view(pa.float64())
    path = tmp_path / "t.parquet"
    with qe.Session() as session:
        session.from_arrow(pa.table({"x": numbers})).write_parquet(path)
        back = session.scan_parquet(path).collect().to_arrow()["x"].combine_chunks()
    assert pq.read_metadata(path).row_group(0).column(0).has_dictionary_page
    for column in (back, pq.read_table(path)["x"].combine_chunks()):
        assert column.view(pa.uint64()).to_pylist() == order


@pytest.mark.parametrize("kind", [pa.string(), pa.timestamp("us")])
def test_nulls_make_the_largest_dictionary_smaller(tmp_path, kind):
    """A reader of one row needs the whole dictionary, so it may only be as large as two pages. Most rows of these are NULL."""
    path = tmp_path / "t.parquet"
    generator = random.Random(1)
    for different, expected in ((150, True), (1000, False)):  # A page of 1000 rows has 100 values.
        order = [generator.randrange(different) for _ in range(20_000)]
        make = (lambda k: f"value {k * 7919:07}") if kind == pa.string() else (lambda k: k * 1_000_003_000_007 % 2**50)
        values = [make(order[i // 10]) if i % 10 == 3 else None for i in range(200_000)]
        write(path, pa.table({"x": pa.array(values, kind)}), page_rows=1000, compression="uncompressed", overwrite=True)
        assert pq.read_metadata(path).row_group(0).column(0).has_dictionary_page == expected
        # Without the NULLs, there is room for both.
        write(path, pa.table({"x": pa.array([v for v in values if v is not None], kind)}), page_rows=1000, compression="uncompressed", overwrite=True)
        assert pq.read_metadata(path).row_group(0).column(0).has_dictionary_page


def test_a_dictionary_that_is_given_up_leaves_nothing_behind(tmp_path):
    """The first pages are in order. On the fifth, which is not, the writer compares a dictionary with deltas. The rest has
    only new values, so there is no dictionary, and the first pages have to look at deltas for themselves."""
    path = tmp_path / "t.parquet"
    generator = random.Random(2)
    ordered = [i // 4 * 1_000_000 for i in range(4000)]
    some = generator.choices([generator.randrange(2**60) for _ in range(200)], k=1000)
    table = pa.table({"x": pa.array(ordered + some + [generator.randrange(2**60) for _ in range(9000)], pa.timestamp("us"))})
    write(path, table, page_rows=1000, compression="uncompressed")
    chunk = pq.read_metadata(path).row_group(0).column(0)
    assert not chunk.has_dictionary_page and "DELTA_BINARY_PACKED" in chunk.encodings


@pytest.mark.parametrize("name", KINDS)
def test_a_new_value_on_a_later_page(tmp_path, name):
    """The dictionary has the values of the whole row group, and each row group has its own."""
    kind, make = KINDS[name]
    generator = random.Random(1)
    # The values of page p are 20 * p to 20 * p + 39. So half of them are new on every page.
    order = [20 * (i // 1000) + generator.randrange(40) for i in range(8000)]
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


def test_a_dictionary_is_as_large_as_two_pages_at_most(tmp_path):
    """A scan of one row has to read it first. Long texts have large pages, so their dictionary can be large as well."""
    generator, rows = random.Random(4), 20_000
    texts = lambda length, different: [generator.randbytes(length) for _ in range(different)]
    table = pa.table({f"{length} x {different}": pa.array(generator.choices(texts(length, different), k=rows), pa.binary())
                      for length, different in [(20, 1500), (20, 3000), (4000, 1500)]})
    path = tmp_path / "t.parquet"
    write(path, table, page_rows=1000)
    footer = pq.read_metadata(path).row_group(0)
    assert [footer.column(i).has_dictionary_page for i in range(3)] == [True, False, True]


def test_a_dictionary_that_is_almost_too_large(tmp_path):
    """The writer guesses from the first page how many different values will come. Here that is close to what two pages allow."""
    generator, rows = random.Random(8), 3 * 131_072
    table = pa.table({str(n): pa.array(generator.choices([generator.random() for _ in range(n)], k=rows)) for n in (14_000, 15_500, 30_000)})
    path = tmp_path / "t.parquet"
    write(path, table)
    footer = pq.read_metadata(path)
    assert [[footer.row_group(g).column(i).has_dictionary_page for g in range(3)] for i in range(3)] == [[True] * 3, [True] * 3, [False] * 3]


@pytest.mark.parametrize("codec, kind, saves, loses", [("uncompressed", pa.uint32(), 200, 500), ("zstd", pa.uint32(), 200, 500),
                                                       ("uncompressed", pa.timestamp("us"), 1500, 3500)])
def test_a_dictionary_saves_much_where_readers_only_copy(tmp_path, codec, kind, saves, loses):
    """The codec does not make these numbers smaller. Of 4 bytes a dictionary has to save two thirds, if the first page does
    not have all values. These save 70 and 61 percent. Of 8 bytes it has to save a third, and these save 51 and 25. Zstd
    finds repeated values of 8 bytes, so readers have to unpack them anyway."""
    generator, rows = random.Random(6), 4500
    values = {n: pa.array([generator.getrandbits(kind.bit_width - 1) for _ in range(n)], pa.int64()).cast(kind) for n in (saves, loses)}
    table = pa.table({str(n): column.take(pa.array(generator.choices(range(n), k=rows))) for n, column in values.items()})
    path = tmp_path / "t.parquet"
    write(path, table, compression=codec, page_rows=1500)
    footer = pq.read_metadata(path).row_group(0)
    assert [footer.column(i).has_dictionary_page for i in range(2)] == [True, False]


def test_integers_with_a_few_thousand_values_are_copied(tmp_path):
    """Zstd does not make them smaller, so readers only copy them. Snappy does, and then a dictionary is faster to read. It
    also stays if the first page has all values."""
    generator, rows = random.Random(7), 40_000
    values = {n: generator.sample(range(2**31), n) for n in (900, 1500, 3000, 10_000)}
    columns = {str(n): generator.choices(known, k=rows) for n, known in values.items()}
    columns["3000, all at the start"] = values[3000] + generator.choices(values[3000], k=rows - 3000)
    table = pa.table({name: pa.array(column, pa.int32()) for name, column in columns.items()})
    for codec, expected in (("zstd", [True, False, False, False, True]), ("snappy", [True] * 5)):
        path = tmp_path / f"{codec}.parquet"
        write(path, table, compression=codec)
        footer = pq.read_metadata(path).row_group(0)
        assert [footer.column(i).has_dictionary_page for i in range(5)] == expected, codec


@pytest.mark.parametrize("codec", ["uncompressed", "snappy", "zstd"])
def test_a_few_bytes_do_not_outweigh_the_time_to_read(tmp_path, codec):
    """After Zstd the texts take some bytes less than the numbers of a dictionary, but they are eight times as many to read."""
    table = pa.table({"x": ["a" if i % 3 else "b" for i in range(120_000)]})
    path = tmp_path / "t.parquet"
    write(path, table, compression=codec)
    assert pq.read_metadata(path).row_group(0).column(0).has_dictionary_page


def test_equal_values_in_a_row_take_little_space(tmp_path):
    table = pa.table({"x": [f"value {i // 400:03}" for i in range(40_000)]})
    path = tmp_path / "t.parquet"
    write(path, table, compression="uncompressed")
    chunk = pq.read_metadata(path).row_group(0).column(0)
    # 100 texts with their lengths, and a few bytes for each run. With seven bits for each row it would be 35,000 bytes more.
    assert chunk.has_dictionary_page and chunk.total_compressed_size < 100 * 13 + 100 * 5 + 500


@pytest.mark.parametrize("codec", ["uncompressed", "snappy", "zstd"])
@pytest.mark.parametrize("different", [1000, 9000])
def test_more_memory_never_makes_a_write_fail(tmp_path, codec, different):
    """With little memory the column has no dictionary, and with more it has one. All limits in between are enough as well."""
    generator, rows, path = random.Random(5), 20_000, tmp_path / "t.parquet"
    values = [f"{generator.getrandbits(64):016x}" for _ in range(different)]
    table = pa.table({"x": generator.choices(values, k=rows), "y": pa.array(generator.choices(range(2**40, 2**40 + 2**35, 2**20), k=rows), pa.uint64())})

    def dictionaries(limit):
        """How many columns have a dictionary, or None if the limit is too small."""
        with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
            try:
                session.from_arrow(table).write_parquet(path, compression=codec, memory_limit=limit, overwrite=True)
            except qe.ResourceLimitError:
                return None
        assert pq.read_table(path).equals(table)
        return sum(pq.read_metadata(path).row_group(0).column(i).has_dictionary_page for i in range(2))

    too_small, enough = 1 << 18, 64 << 20
    most = dictionaries(enough)
    assert most
    while enough - too_small > 1 << 14:
        middle = (too_small + enough) // 2
        too_small, enough = (too_small, middle) if dictionaries(middle) is not None else (middle, enough)
    # In small steps first: memory can run out at any point, also while the writer writes the dictionary.
    found = [dictionaries(enough + step) for step in [*range(0, 1 << 18, 1 << 13), *range(1 << 18, 1 << 21, 1 << 18)]]
    assert None not in found and most in found


def test_a_dictionary_leaves_no_memory_to_the_next_column(tmp_path):
    """The limit that is enough for a column alone is also enough after one with a dictionary."""
    random.seed(3)
    rows = 1 << 17
    many = pa.Array.from_buffers(pa.int64(), rows, [None, pa.py_buffer(random.randbytes(8 * rows))])
    few = pa.array([1.5, 2.5, 3.5, 4.5] * (rows // 4))

    def fits(limit, **columns):
        with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
            try:
                session.from_arrow(pa.table(columns)).write_parquet(tmp_path / "t.parquet", compression="uncompressed",
                                                                    overwrite=True, memory_limit=limit)
            except qe.ResourceLimitError:
                return False
        return True

    low, high = 64 << 10, 16 << 20
    while high - low > 16 << 10:
        middle = (low + high) // 2
        low, high = (low, middle) if fits(middle, many=many) else (middle, high)
    assert fits(high + (32 << 10), few=few, many=many)
    assert pq.ParquetFile(tmp_path / "t.parquet").metadata.row_group(0).column(0).has_dictionary_page


@pytest.mark.parametrize("options, plain", [({}, 60_000), ({"page_rows": 1_050_000}, 210_000)], ids=["small pages", "a page of a million rows"])
def test_a_row_group_with_more_rows_than_a_dictionary_numbers(tmp_path, options, plain):
    """Values after the first million use the dictionary as well, but not a page with a value that is not in it."""
    rows = 1_100_000
    values = [i * 7919 % 1000 * 65_537 for i in range(rows)]
    values[-1] = 1
    table = pa.table({"x": pa.array(values, pa.int32())})
    path = tmp_path / "t.parquet"
    write(path, table, row_group_rows=rows, compression="uncompressed", **options)
    chunk = pq.read_metadata(path).row_group(0).column(0)
    assert set(chunk.encodings) == {"PLAIN", "RLE", "RLE_DICTIONARY", "DELTA_BINARY_PACKED"}
    assert chunk.total_compressed_size < rows * 10 / 8 + plain
