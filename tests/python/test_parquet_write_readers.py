"""PyArrow and DuckDB read what Quixote writes. How it stores a column is in tests/native/parquet_write_choices_test.cc."""
import base64
import os
import random

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from parquet_footer import keep_only_old_annotations
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")

UNITS = {"s": 1, "ms": 1000, "us": 10**6, "ns": 10**9}
DAY = 86_400
# How to make value i of a column. Those of dates and times are ticks.
KINDS = {
    **{kind: lambda i, size=2**kind.bit_width, low=2 ** (kind.bit_width - 1) * pa.types.is_signed_integer(kind): i * 7 % size - low
       for kind in (pa.int8(), pa.uint8(), pa.int16(), pa.uint16(), pa.int32(), pa.uint32(), pa.int64(), pa.uint64())},
    pa.bool_(): lambda i: i % 3 == 0, pa.float32(): lambda i: i / 4, pa.float64(): lambda i: i / 7,
    **{pa.decimal128(digits, 2): lambda i, most=10 ** (digits - 3): i % most - most // 2 for digits in (9, 18, 38)},
    pa.string(): lambda i: f"value {i}" if i else "", pa.large_string(): lambda i: "long text " * 9 + str(i), pa.binary(): lambda i: i.to_bytes(3, "big"),
    pa.date32(): lambda i: i - 500, pa.date64(): lambda i: (i - 500) * DAY * 1000,
    **{(pa.time32 if unit in ("s", "ms") else pa.time64)(unit): lambda i, day=DAY * second: i * 1_000_003 % day for unit, second in UNITS.items()},
    **{pa.timestamp(unit, zone): lambda i: (i - 500) * 1_000_003 for unit in UNITS for zone in (None, "UTC")},
}
ORDERS = {"in order": lambda i, generator: i, "mixed": lambda i, generator: generator.randrange(10**6), "with few values": lambda i, generator: generator.randrange(9)}
NULLS = {"without nulls": lambda i: True, "of nulls": lambda i: False, "with every other null": lambda i: i % 2 == 0,
         "with runs of nulls": lambda i: i // 150 % 2 == 1, "with few nulls": lambda i: i % 50 != 7}


def column(kind, numbers):
    values = [None if i is None else KINDS[kind](i) for i in numbers]
    if pa.types.is_temporal(kind):
        return pa.array(values, pa.int32() if kind.bit_width == 32 else pa.int64()).view(kind)
    return pa.array(values, kind)


def write(path, table, **options):
    """The file, which PyArrow and DuckDB read, and so they do with a copy that Quixote makes of it. DuckDB finds the same as in a file of PyArrow."""
    arrow, again = path.with_name("arrow.parquet"), path.with_name("again.parquet")
    pq.write_table(table, arrow)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        # Two batches, of which the second one begins inside a byte of the validity bits.
        session.from_arrow(pa.concat_tables([table.slice(0, 333), table.slice(333)])).write_parquet(path, overwrite=True, **options)
        session.scan_parquet(path).write_parquet(again, overwrite=True, page_rows=53, row_group_rows=127)
        want = db.sql(f"SELECT * FROM '{arrow}'").to_arrow_table()
        for file in (path, again):
            assert pq.read_table(file).cast(table.schema).equals(table)
            assert db.sql(f"SELECT * FROM '{file}'").to_arrow_table().equals(want)
    return pq.read_metadata(path)


def test_a_column_of_each_kind(tmp_path):
    """In order, mixed, and with few values. Alone and inside structs, lists and maps."""
    rows, generator, columns = 700, random.Random(1), {}
    twos = pa.array([None if i % 11 == 3 else i // 2 for i in range(rows)] + [rows // 2], pa.int32())
    for kind in KINDS:
        for order, number in ORDERS.items():
            name = f"{kind} {order}"
            for nulls, there in NULLS.items():
                columns[f"{name} {nulls}"] = values = column(kind, [number(i, generator) if there(i) else None for i in range(rows)])
            columns[f"struct of {name}"] = pa.StructArray.from_arrays([values, columns[f"{name} with runs of nulls"]], ["x", "y"],
                                                                      mask=pa.array([i % 9 == 4 for i in range(rows)]))
            columns[f"list of {name}"] = pa.ListArray.from_arrays(twos, values)
            columns[f"map to {name}"] = pa.MapArray.from_arrays(twos, pa.array([f"key {i % 5}" for i in range(rows)]), values)
    encodings = set()
    for codec, pages in {"uncompressed": 77, "zstd": 8192, "snappy": 300, "lz4": 1200, "gzip": 1200}.items():
        file = write(tmp_path / "t.parquet", pa.table(columns), compression=codec, page_rows=pages, row_group_rows=max(pages, 500))
        for i in range(file.num_columns):
            chunk = file.row_group(0).column(i)
            assert chunk.compression == codec.upper()
            encodings.update(chunk.encodings)
    assert encodings == {"PLAIN", "RLE", "RLE_DICTIONARY", "DELTA_BINARY_PACKED", "DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY", "BYTE_STREAM_SPLIT"}


def test_times_in_every_unit(tmp_path):
    """The types are those of a file that PyArrow writes, alone and inside other columns. It has no seconds, and neither does Parquet."""
    path, columns, stored = tmp_path / "t.parquet", {}, {}
    for kind in KINDS:
        if not (pa.types.is_time(kind) or pa.types.is_timestamp(kind)):
            continue
        values, texts = pa.array([1, None, 3, 45_045], pa.int32() if kind.bit_width == 32 else pa.int64()).view(kind), pa.array(["a", "b", None, "c"])
        columns |= {f"{kind}": values, f"list of {kind}": pa.ListArray.from_arrays([0, 1, 1, 3, 4], values), f"map to {kind}": pa.MapArray.from_arrays([0, 1, 1, 3, 4], pa.array(list("wxyz")), values),
                    f"struct of {kind}": pa.StructArray.from_arrays([values, texts], ["t", "s"])}
        stored[kind] = {"time32[s]": pa.time32("ms"), "timestamp[s]": pa.timestamp("ms"), "timestamp[s, tz=UTC]": pa.timestamp("ms", "UTC")}.get(str(kind), kind)
    write(path, pa.table(columns))
    file, arrow = (pq.ParquetFile(tmp_path / name) for name in ("t.parquet", "arrow.parquet"))
    assert [str(file.schema.column(i)) for i in range(len(file.schema))] == [str(arrow.schema.column(i)) for i in range(len(arrow.schema))]
    # The file also holds a schema of Arrow, because of the nested columns. It must say the same.
    schema = pa.ipc.read_schema(pa.py_buffer(base64.b64decode(file.metadata.metadata[b"ARROW:schema"])))
    for kind, unit in stored.items():
        assert [schema.field(f"{kind}").type, schema.field(f"list of {kind}").type.value_type, schema.field(f"map to {kind}").type.item_type,
                schema.field(f"struct of {kind}").type.field("t").type] == [unit] * 4

    # A reader from before the logical types sees plain integers for what the old annotations do not have.
    keep_only_old_annotations(path)
    with duckdb.connect() as db:
        types = dict(db.execute(f"SELECT column_name, column_type FROM (DESCRIBE FROM '{path}')").fetchall())
    assert {str(kind): types[str(kind)] for kind in stored} == {str(kind): "BIGINT" if unit.unit == "ns" else "TIMESTAMP" if pa.types.is_timestamp(kind) else "TIME" for kind, unit in stored.items()}


def test_limits_of_row_groups_and_pages(tmp_path):
    """DuckDB prints the limits as it prints the smallest and the largest value of these rows, and skips what they leave out."""
    path, rows = tmp_path / "t.parquet", 400
    there = lambda i: i >= 50 and i % 10 != 3  # The first page has only nulls.
    numbers = [i if there(i) else None for i in range(rows)]
    columns = {}
    for kind in KINDS:
        if pa.types.is_temporal(kind) and kind != pa.date64():
            columns[str(kind)] = pa.array(numbers, pa.int32() if kind.bit_width == 32 else pa.int64()).view(kind)
        elif pa.types.is_decimal(kind) or pa.types.is_integer(kind) and kind.bit_width > 8 or kind == pa.float64():
            columns[str(kind)] = pa.array(numbers, kind)
    columns |= {"down": pa.array([2**64 - i - 1 if there(i) else None for i in range(rows)], pa.uint64()), "text": [f"key{i:03}" if there(i) else None for i in range(rows)],
                "nan": [float("nan") if i == 77 else float(i) for i in range(rows)], "i": range(rows)}
    with qe.Session() as session:
        session.from_arrow(pa.table(columns)).write_parquet(path, row_group_rows=200, page_rows=50)
    file = pq.read_metadata(path)
    chunks = {(g, file.row_group(g).column(i).path_in_schema): file.row_group(g).column(i) for g in range(2) for i in range(len(columns))}
    assert all(chunk.has_offset_index and chunk.has_column_index == (key != (0, "nan")) for key, chunk in chunks.items())
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        found = {(name, group * 200 + first): page for name, group, first, *page in db.execute(
            "SELECT path_in_schema, row_group_id, first_row_index, num_rows, min_value, max_value, null_count, boundary_order FROM parquet_page_index(?)", [str(path)]).fetchall()}
        for name in columns.keys() - {"nan", "i"}:
            want = db.execute(f"SELECT i // 50 * 50 AS first, count(*), min(\"{name}\")::VARCHAR, max(\"{name}\")::VARCHAR, count(*) - count(\"{name}\") FROM '{path}' GROUP BY first").fetchall()
            assert {first: found[name, first] for first in range(0, rows, 50)} == {first: [*page, "DESCENDING" if name == "down" else "ASCENDING"] for first, *page in want}
            for low in (60, 199, 200, 399):
                got = db.execute(f"SELECT i FROM '{path}' WHERE \"{name}\" >= (SELECT \"{name}\" FROM '{path}' WHERE i = {low}) ORDER BY i").fetchall()
                assert [i for i, in got] == [i for i in (range(low + 1) if name == "down" else range(low, rows)) if there(i)]


def test_deep_columns(tmp_path):
    """With 15 structs inside each other, a level takes five bits."""
    generator, columns = random.Random(2), {}
    for shape in ("struct", "list"):
        for depth in (3, 7, 15):
            def value(left, ends):
                """A value inside of `left` structs or lists, which is null where `ends` more of them are left."""
                if left == ends or left == 0:
                    return None if left == ends else generator.randrange(100)
                inside = value(left - 1, ends)
                return {"x": inside} if shape == "struct" else [inside] * generator.choice([0, 1, 1, 2 if left > depth - 3 else 1])

            kind = pa.int32()
            for _ in range(depth):
                kind = pa.struct([("x", kind)]) if shape == "struct" else pa.list_(kind)
            columns[f"{depth} times {shape}"] = pa.array([value(depth, generator.randrange(-1, depth + 1)) for _ in range(400)], kind)
    write(tmp_path / "t.parquet", pa.table(columns), page_rows=77)


def test_all_bits_of_floating_point_numbers(tmp_path):
    """The first page has the bytes of its numbers apart. The second one has no order and stays plain."""
    generator, path = random.Random(3), tmp_path / "t.parquet"
    special = {32: [0x80000000, 0x7FC00011, 0xFF800000], 64: [2**63, 0x7FF8000000000011, 0xFFF0000000000000]}
    words = {}
    for bits, kind, word in ((32, pa.float32(), pa.uint32()), (64, pa.float64(), pa.uint64())):
        even = pa.array([i / 4 for i in range(3, 2048)], kind).view(word).to_pylist()
        words[bits] = pa.array(special[bits] + even + [generator.getrandbits(bits) for _ in range(2048)], word)
    table = pa.table({"32": words[32].view(pa.float32()), "64": words[64].view(pa.float64())})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        session.from_arrow(table).write_parquet(path, page_rows=2048)
        for i, back in enumerate((session.scan_parquet(path).to_arrow(), pq.read_table(path), db.sql(f"SELECT * FROM '{path}'").to_arrow_table())):
            assert all(back[str(bits)].combine_chunks().view(values.type).equals(values) for bits, values in words.items()), i
    file = pq.read_metadata(path).row_group(0)
    assert all({"PLAIN", "BYTE_STREAM_SPLIT"} <= set(file.column(i).encodings) for i in range(2))
