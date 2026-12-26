"""How small Quixote writes what is there besides the values, and integers in order. PyArrow, DuckDB and Quixote have to read the same rows."""
import datetime
import os
import random

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

# Whether row i of n is there. Runs begin and end inside and at the ends of groups of eight, and just reach 64 values or not.
NULLS = {
    "none": lambda i, n: True,
    "all": lambda i, n: False,
    "every other": lambda i, n: i % 2 == 0,
    "one in the middle": lambda i, n: i != n // 2,
    "only one": lambda i, n: i == n // 2,
    "first half": lambda i, n: i >= n // 2,
    "blocks of 64": lambda i, n: i // 64 % 2 == 0,
    "blocks of 63": lambda i, n: i // 63 % 2 == 0,
    "blocks of 75": lambda i, n: i // 75 % 2 == 1,
    "a few, then none": lambda i, n: i > 20 or i % 3 == 0,
}
SIZES = [1, 7, 8, 9, 63, 64, 65, 200, 1003]


def distinct_nulls():
    """One pattern for each size and set of nulls. In few rows, many of the patterns are the same."""
    cases = {}
    for rows in SIZES:
        for nulls, there in NULLS.items():
            cases.setdefault(tuple(there(i, rows) for i in range(rows)), (nulls, rows))
    return list(cases.values())


def write(path, table, **options):
    with qe.Session() as session:
        session.sql("SELECT * FROM t", tables={"t": table}).write_parquet(path, **options)
    return pq.ParquetFile(path)


def check(path, table):
    """All three readers find the rows of the table."""
    assert pq.read_table(path).to_pydict() == table.to_pydict()
    with qe.Session() as session:
        assert session.scan_parquet(path).collect().to_arrow().to_pydict() == table.to_pydict()
    pq.write_table(table, path.with_name("arrow.parquet"))
    with duckdb.connect() as db:
        ours, theirs = (db.execute(f"SELECT * FROM '{p}'").fetchall() for p in (path, path.with_name("arrow.parquet")))
    assert ours == theirs


@pytest.mark.parametrize(("nulls", "rows"), distinct_nulls())
def test_nulls_of_flat_columns(tmp_path, nulls, rows):
    there = [NULLS[nulls](i, rows) for i in range(rows)]
    column = lambda make, kind: pa.array([make(i) if there[i] else None for i in range(rows)], kind)
    table = pa.table({
        "bigint": column(lambda i: i * i, pa.int64()),
        "int": column(lambda i: i % 5, pa.int32()),
        "bool": column(lambda i: i % 3 == 0, pa.bool_()),
        "double": column(lambda i: i / 7, pa.float64()),
        "text": column(lambda i: f"row {i % 9}", pa.string()),
        "decimal": column(lambda i: i, pa.decimal128(20, 0)),
        "date": column(lambda i: datetime.date(2024, 1, 1) + datetime.timedelta(i), pa.date32()),
    })
    write(tmp_path / "t.parquet", table)
    check(tmp_path / "t.parquet", table)
    write(tmp_path / "t.parquet", table, page_rows=min(rows, 100), row_group_rows=min(rows, 500), compression="uncompressed", overwrite=True)
    check(tmp_path / "t.parquet", table)


@pytest.mark.parametrize(("nulls", "rows"), distinct_nulls())
def test_nulls_of_nested_columns(tmp_path, nulls, rows):
    there = [NULLS[nulls](i, rows) for i in range(rows)]
    table = pa.table({
        "list": pa.array([[i, None, i + 1][:1 + i % 3] if there[i] else None for i in range(rows)], pa.list_(pa.int64())),
        "same length": pa.array([[i, i + 1] for i in range(rows)], pa.list_(pa.int32())),
        "mostly empty": pa.array([[] if i % 90 else ["x"] * 100 for i in range(rows)], pa.list_(pa.string())),
        "struct": pa.array([{"a": i if there[i] else None, "b": {"c": str(i)} if i % 2 else None} for i in range(rows)],
                           pa.struct([("a", pa.int64()), ("b", pa.struct([("c", pa.string())]))])),
        "map": pa.array([[(str(i), i)] if there[i] else [] for i in range(rows)], pa.map_(pa.string(), pa.int64())),
        "list of lists": pa.array([[[i] * 70, None, []] if there[i] else [] for i in range(rows)], pa.list_(pa.list_(pa.int32()))),
    })
    write(tmp_path / "t.parquet", table)
    check(tmp_path / "t.parquet", table)


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("kind", [pa.int64(), pa.int32(), pa.float64(), pa.bool_(), pa.string(), pa.decimal128(12, 2)], ids=str)
def test_a_column_without_nulls_does_not_pay_for_them(tmp_path, kind, nested):
    """A page needs three bytes more if the column could hold nulls, and not one bit for each row."""
    rows, page = 20_000, 5_000
    values = pa.array([i % 97 for i in range(rows)], pa.int32())
    values = values.cast(pa.bool_()) if pa.types.is_boolean(kind) else values.cast(kind)
    size = {}
    for nullable in (True, False):
        field = pa.field("x", kind, nullable)
        column = pa.StructArray.from_arrays([values], fields=[field]) if nested else values
        table = pa.Table.from_arrays([column], schema=pa.schema([pa.field("x", column.type, nested or nullable)]))
        file = write(tmp_path / f"{nullable}.parquet", table, compression="uncompressed", page_rows=page)
        assert file.schema.column(0).max_definition_level == nested + nullable
        size[nullable] = file.metadata.row_group(0).column(0).total_compressed_size
    assert 0 <= size[True] - size[False] <= 4 * rows // page


@pytest.mark.parametrize("shape, depths", [("struct", (1, 2, 3, 6, 7, 14, 15, 16, 30, 31)), ("list", (1, 2, 3, 4, 7, 8, 15, 16, 31))])
def test_levels_of_all_widths(tmp_path, shape, depths):
    """A level says how deep a value goes before it is null. With 15 structs inside each other it takes five bits."""
    for depth in depths:
        generator, kind = random.Random(depth), pa.int32()
        for _ in range(depth):
            kind = pa.struct([("x", kind)]) if shape == "struct" else pa.list_(kind)

        def value(left, ends):
            """A value inside of `left` structs or lists, which is null where `ends` more of them are left."""
            if left == ends:
                return None
            if left == 0:
                return generator.randrange(100)
            inside = value(left - 1, ends)
            return {"x": inside} if shape == "struct" else [inside] * generator.choice([1, 1, 1, 2 if left > depth - 3 else 1])

        rows = [value(depth, generator.randrange(-1, depth + 1)) for _ in range(200)]
        rows += [value(depth, end) for end in (-1, 0, 1) for _ in range(40)]  # And some that become runs.
        table = pa.table({"c": pa.array(rows, kind)})
        path = tmp_path / f"{depth}.parquet"
        write(path, table, page_rows=77)
        assert pq.read_table(path)["c"].to_pylist() == rows
        with qe.Session() as session:
            assert session.scan_parquet(path).collect().to_arrow()["c"].to_pylist() == rows


def test_long_lists_of_equal_numbers_take_almost_no_space(tmp_path):
    table = pa.table({"x": pa.array([[7] * 10_000, [7] * 10_000], pa.list_(pa.int64()))})
    file = write(tmp_path / "t.parquet", table, compression="uncompressed")
    assert file.metadata.row_group(0).column(0).total_compressed_size < 1000  # The levels alone took 7,500 bytes.
    check(tmp_path / "t.parquet", table)


KINDS = [pa.int8(), pa.uint8(), pa.int16(), pa.uint16(), pa.int32(), pa.uint32(), pa.int64(), pa.uint64(), pa.date32(),
         pa.timestamp("us"), pa.timestamp("us", "UTC")]


@pytest.mark.parametrize("nested", ["flat", "list", "struct"])
@pytest.mark.parametrize("kind", KINDS, ids=str)
def test_integers_in_order_become_deltas(tmp_path, kind, nested):
    rows, first = (250, -125 if kind == pa.int8() else 0) if kind.bit_width == 8 else (5000, 0)
    numbers = pa.array([None if i % 50 == 7 else first + i for i in range(rows)], pa.int32() if kind.bit_width <= 32 else pa.int64()).cast(kind)
    column = {"flat": lambda: numbers, "list": lambda: pa.ListArray.from_arrays(list(range(0, rows + 1, 2)), numbers),
              "struct": lambda: pa.StructArray.from_arrays([numbers], ["x"])}[nested]()
    table = pa.table({"t": column})
    chunk = write(tmp_path / "t.parquet", table).metadata.row_group(0).column(0)
    assert "DELTA_BINARY_PACKED" in chunk.encodings and not chunk.has_dictionary_page
    check(tmp_path / "t.parquet", table)


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("kind", [kind for kind in KINDS if kind.bit_width >= 32], ids=str)
def test_integers_without_any_order_stay_plain(tmp_path, kind, nested):
    bits = kind.bit_width
    generator = random.Random(bits)
    values = [generator.randrange(-(2 ** (bits - 1)), 2 ** (bits - 1)) for _ in range(3000)]
    numbers = pa.array(values, pa.int32() if bits == 32 else pa.int64()).view(kind)
    table = pa.table({"t": pa.ListArray.from_arrays(list(range(0, 3001, 3)), numbers) if nested else numbers})
    chunk = write(tmp_path / "t.parquet", table).metadata.row_group(0).column(0)
    assert not chunk.has_dictionary_page and "DELTA_BINARY_PACKED" not in chunk.encodings
    with qe.Session() as session:
        assert session.scan_parquet(tmp_path / "t.parquet").collect().to_arrow().equals(table)
    assert pq.read_table(tmp_path / "t.parquet").equals(table)


@pytest.mark.parametrize("kind", [pa.list_(pa.uint64()), pa.list_(pa.timestamp("us")), pa.list_(pa.int64())], ids=str)
def test_the_codec_decides_between_deltas_and_plain(tmp_path, kind):
    """Deltas take fewer bits for values that repeat in blocks, but hide the repetition from Zstd."""
    generator = random.Random(5)
    numbers = [n for _ in range(4000) for n in [generator.randrange(2**45)] * 5]
    table = pa.table({"t": pa.array([numbers[i:i + 2] for i in range(0, 20_000, 2)], kind)})
    for codec in ("uncompressed", "zstd"):
        chunk = write(tmp_path / f"{codec}.parquet", table, compression=codec).metadata.row_group(0).column(0)
        assert ("DELTA_BINARY_PACKED" in chunk.encodings) == (codec == "uncompressed")
        assert pq.read_table(tmp_path / f"{codec}.parquet").equals(table)


def test_pages_that_look_different_choose_again(tmp_path):
    """After a page of numbers in order come some that repeat, which Zstd makes smaller without deltas."""
    generator = random.Random(8)
    repeated = [n for _ in range(1000) for n in [generator.randrange(2**28)] * 4]
    ordered = list(range(500))
    size = {}
    for name, values in {"after others": ordered + repeated, "alone": repeated, "others": ordered}.items():
        table = pa.table({"t": pa.array(values, pa.uint32())})
        file = write(tmp_path / f"{name}.parquet", table, page_rows=500)
        size[name] = file.metadata.row_group(0).column(0).total_compressed_size
        assert pq.read_table(tmp_path / f"{name}.parquet").equals(table)
    assert size["after others"] <= size["alone"] + size["others"] + 100


@pytest.mark.parametrize("codec", ["uncompressed", "snappy", "zstd"])
def test_no_write_fails_because_there_is_no_memory_to_compare(tmp_path, codec):
    generator, rows, path = random.Random(7), 50_000, tmp_path / "t.parquet"
    # The page of nulls comes first, so that the writer does not try a dictionary, which needs more memory than deltas.
    table = pa.table({"t": pa.array([None] * rows + [generator.randrange(2**50) for _ in range(2 * rows)], pa.uint64())})

    seen = set()

    def size(limit):
        """The size of the file, or None if the limit is too small."""
        with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
            try:
                session.from_arrow(table).write_parquet(path, compression=codec, page_rows=rows, row_group_rows=3 * rows,
                                                        memory_limit=limit, overwrite=True)
            except qe.ResourceLimitError:
                return None
        if path.stat().st_size not in seen:
            assert pq.read_table(path).equals(table)
            seen.add(path.stat().st_size)
        return path.stat().st_size

    too_small, enough = 1 << 20, 64 << 20
    best = size(enough)
    while enough - too_small > 1 << 14:
        middle = (too_small + enough) // 2
        too_small, enough = (too_small, middle) if size(middle) else (middle, enough)
    # Where the comparison only just fits, the page has to fit after it as well. That can be a few KiB of all limits, and
    # where they are depends on how the standard library lets a buffer grow.
    sizes = [size(enough + (step << 12)) for step in range(128)]
    assert None not in sizes and min(sizes) == best
    # So the limits begin where the comparison does not fit, and the pages stay plain. Windows has no such limits: a buffer
    # grows in smaller steps there, and what the page needs is enough to compare.
    if os.name != "nt":
        assert sizes[0] > 1.05 * best


@pytest.mark.parametrize("codec", ["snappy", "lz4", "zstd"])
def test_more_memory_never_makes_the_write_of_a_second_column_fail(tmp_path, codec):
    """The columns share the buffers of the writer. Those of the first one are larger than the second one needs."""
    generator, rows, path = random.Random(7), 50_000, tmp_path / "t.parquet"
    first = pa.array([generator.randrange(-2**63, 2**63) for _ in range(3 * rows)], pa.int64())
    five = [value for _ in range(2 * rows // 5) for value in [generator.randrange(2**40)] * 5]
    table = pa.table({"a": first, "b": pa.array([None] * rows + five, pa.uint64())})

    def works(limit):
        with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
            try:
                session.from_arrow(table).write_parquet(path, compression=codec, page_rows=rows, row_group_rows=3 * rows,
                                                        memory_limit=limit, overwrite=True)
                return True
            except qe.ResourceLimitError:
                return False

    limits = range(3 << 19, 7 << 19, 1 << 14)
    results = [works(limit) for limit in limits]
    assert results == sorted(results) and set(results) == {False, True}
    assert pq.read_table(path).equals(table)


@pytest.mark.parametrize("codec, value", [("gzip", lambda i: 2**40), ("snappy", lambda i: i)])
def test_a_failed_comparison_leaves_the_memory_to_the_page(tmp_path, codec, value):
    """Doubles with the same bytes have no deltas to compare with. So they show how much memory the page itself needs."""
    rows, least = 50_000, {}
    integers = pa.array([None] * rows + [value(i) for i in range(rows)], pa.uint64())
    for kind in (pa.uint64(), pa.float64()):
        table = pa.table({"t": integers.view(kind)})
        too_small, enough = 1 << 19, 16 << 20
        while enough - too_small > 1 << 12:
            middle = (too_small + enough) // 2
            with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
                try:
                    session.from_arrow(table).write_parquet(tmp_path / "t.parquet", compression=codec, page_rows=rows,
                                                            row_group_rows=2 * rows, memory_limit=middle, overwrite=True)
                    enough = middle
                except qe.ResourceLimitError:
                    too_small = middle
        least[kind] = enough
    assert least[pa.uint64()] <= least[pa.float64()] + (1 << 14)


def test_each_row_group_chooses_with_its_first_page(tmp_path):
    generator = random.Random(6)
    ordered, mixed = list(range(1000)), [generator.randrange(2**64) for _ in range(1000)]
    table = pa.table({"t": pa.array(mixed + ordered + ordered + mixed, pa.uint64())})
    with qe.Runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.from_arrow(table).write_parquet(tmp_path / "t.parquet", row_group_rows=2000, page_rows=1000)
    footer = pq.read_metadata(tmp_path / "t.parquet")
    assert [set(footer.row_group(i).column(0).encodings) - {"RLE"} for i in range(2)] == [{"PLAIN"}, {"PLAIN", "DELTA_BINARY_PACKED"}]
    check(tmp_path / "t.parquet", table)


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("kind", KINDS, ids=str)
def test_integers_at_the_ends_of_their_range(tmp_path, kind, nested):
    """The step from the largest to the smallest does not fit the type, and wraps around."""
    signed = not pa.types.is_unsigned_integer(kind)
    bits = kind.bit_width
    low, high = (-(2 ** (bits - 1)), 2 ** (bits - 1) - 1) if signed else (0, 2**bits - 1)
    storage = {8: (pa.int8(), pa.uint8()), 16: (pa.int16(), pa.uint16()), 32: (pa.int32(), pa.uint32()), 64: (pa.int64(), pa.uint64())}[bits][not signed]
    # Many in order, so that deltas are worth it, and the ends between them.
    numbers = pa.array([low, high, low, *range(low, low + 100), high, None, *range(high - 100, high + 1), low], storage).cast(kind)
    table = pa.table({"t": pa.ListArray.from_arrays([0, 3, 3, len(numbers)], numbers) if nested else numbers})
    path = tmp_path / "t.parquet"
    write(path, table, compression="uncompressed")
    ints = lambda t: (t["t"].combine_chunks().flatten() if nested else t["t"].combine_chunks()).cast(storage).to_pylist()
    assert ints(pq.read_table(path)) == numbers.cast(storage).to_pylist()
    with qe.Session() as session:
        assert ints(session.scan_parquet(path).collect().to_arrow()) == numbers.cast(storage).to_pylist()
    chunk = pq.ParquetFile(path).metadata.row_group(0).column(0)
    assert "DELTA_BINARY_PACKED" in chunk.encodings
    if not nested:
        assert [chunk.statistics.min_raw, chunk.statistics.max_raw] in ([low, high], [low, high - 2**bits])
