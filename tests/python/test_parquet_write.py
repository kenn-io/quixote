import os
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime
import _quixote_test as support

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


def test_compact_decimal_transcode_with_small_budget(tmp_path):
    values = [Decimal(row - 32769).scaleb(-2) for row in range(65539)]
    dtype = pa.decimal128(9, 2)
    source = pa.Table.from_arrays([pa.array(values, type=dtype)],
                                 schema=pa.schema([pa.field("x", dtype, nullable=False)]))
    input_path, output_path = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pq.write_table(source, input_path, store_decimal_as_integer=True, use_dictionary=False,
                   write_statistics=False, compression="NONE", row_group_size=32768,
                   data_page_size=32768, max_rows_per_page=8192)
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="8 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="384 KiB") as session:
            session.scan_parquet(str(input_path)).write_parquet(
                str(output_path), compression="uncompressed", row_group_rows=32768,
                page_rows=8192, max_contexts=1)
            assert pq.read_table(output_path).equals(source)
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("precision", [9, 18])
@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("workers", [1, 4])
def test_scan_decimal_sink_selection(tmp_path, precision, dictionary, workers):
    values = [None if row % 7 == 0 or 257 <= row < 514 else
              Decimal(row % 41 - 20).scaleb(-2) for row in range(1033)]
    source = pa.table({"x": pa.array(values, type=pa.decimal128(precision, 2)),
                       "key": range(1033)})
    input_path, output_path = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pq.write_table(source, input_path, store_decimal_as_integer=True, use_dictionary=dictionary,
                   row_group_size=519, write_batch_size=257, max_rows_per_page=257,
                   compression="zstd", write_statistics=False)
    encodings = pq.read_metadata(input_path).row_group(0).column(0).encodings
    assert ("RLE_DICTIONARY" in encodings) == dictionary
    with make_runtime(cpu_threads=workers, io_threads=1) as runtime, qe.Session(runtime) as session:
        for mode in ("predicate", "output", "add"):
            query = session.scan_parquet(str(input_path))
            if mode == "predicate":
                query = query.filter(qe.col("x") < Decimal("0.00"))
                expected = [v for v in values if v is not None and v < 0]
            else:
                query = query.filter(qe.col("key") < 516)
                expected = values[:516]
            if mode == "add":
                query = query.select((qe.col("x") + Decimal("0.01")).alias("amount"))
                expected = [None if v is None else v + Decimal("0.01") for v in expected]
            else:
                query = query.select(qe.col("x").alias("amount"))
            query.write_parquet(str(output_path), row_group_rows=263, page_rows=67,
                               max_contexts=workers, overwrite=True)
            assert pq.read_table(output_path).to_pydict() == {"amount": expected}
            assert pa.table(query.collect(max_contexts=workers)).to_pydict() == {"amount": expected}
            with query.stream(max_contexts=workers) as stream:
                retained = pa.RecordBatchReader.from_stream(stream).read_all()
            assert retained.to_pydict() == {"amount": expected}
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("precision,scale,physical,maximum", [
    (1, 1, "INT32", "0.9"),
    (9, 2, "INT32", "9999999.99"),
    (10, 2, "INT64", "99999999.99"),
    (18, 2, "INT64", "9999999999999999.99"),
    (19, 0, "FIXED_LEN_BYTE_ARRAY", "9999999999999999999"),
    (38, 0, "FIXED_LEN_BYTE_ARRAY", "99999999999999999999999999999999999999"),
])
@pytest.mark.parametrize("compression", ["uncompressed", "zstd"])
@pytest.mark.parametrize("workers", [1, 4])
def test_compact_decimal_output(tmp_path, precision, scale, physical, maximum,
                                compression, workers):
    dtype = pa.decimal128(precision, scale)
    values = [Decimal("-" + maximum), None, Decimal(maximum), Decimal("0"),
              None, None, None, Decimal("-0.1") if scale else Decimal("-1")]
    array = pa.array([None] * 5 + values, type=dtype).slice(5)
    source = pa.table({"amount": pa.chunked_array([array.slice(0, 3), array.slice(3)])})
    path = tmp_path / "decimal.parquet"
    with make_runtime(cpu_threads=workers, io_threads=1) as runtime, qe.Session(runtime) as session:
        session.from_arrow(source).write_parquet(str(path), compression=compression,
                                               row_group_rows=7, page_rows=3,
                                               max_contexts=workers)
        assert pq.read_schema(path).field("amount").type == dtype
        assert pq.ParquetFile(path).schema.column(0).physical_type == physical
        assert pq.read_table(path).to_pydict() == {"amount": values}
        assert pa.table(session.scan_parquet(str(path)).collect()).to_pydict() == {"amount": values}
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("precision", [9, 18])
@pytest.mark.parametrize("nullable", [False, True])
def test_compact_decimal_rejects_invalid_values(tmp_path, precision, nullable):
    dtype = pa.decimal128(precision, 2)
    # Foreign C Data can describe values that do not fit its declared precision.
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        for i, value in enumerate((10 ** precision, -(10 ** precision), 1 << 96, -(1 << 96))):
            # A directory per value, so no file is deleted after a read. Windows can keep a
            # just-read file locked briefly outside the engine.
            case = tmp_path / str(i)
            case.mkdir()
            path = case / "invalid.parquet"
            data = value.to_bytes(16, "little", signed=True) + (123).to_bytes(16, "little", signed=True)
            invalid = pa.Array.from_buffers(dtype, 2, [None, pa.py_buffer(data)])
            schema = pa.schema([pa.field("amount", dtype, nullable=nullable)])
            with pytest.raises(ValueError, match="decimal value exceeds its precision"):
                session.from_arrow(pa.Table.from_arrays([invalid], schema=schema)).write_parquet(str(path))
            assert not list(case.iterdir())
            if nullable:
                # The same poison under a null bit must neither fail nor narrow into a value.
                safe = pa.Array.from_buffers(dtype, 2, [pa.py_buffer(b"\x02"), pa.py_buffer(data)])
                session.from_arrow(pa.table({"amount": safe})).write_parquet(str(path))
                assert pq.read_table(path).to_pydict() == {"amount": [None, Decimal("1.23")]}
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("dtype", [pa.int64(), pa.date32()])
@pytest.mark.parametrize("compression", ["uncompressed", "zstd"])
def test_required_pages_with_small_budget(tmp_path, dtype, compression):
    path = tmp_path / "required-budget.parquet"
    array = pa.array(range(-16390, 16386), type=dtype).slice(5)
    source = pa.Table.from_arrays([array], schema=pa.schema([pa.field("x", dtype, nullable=False)]))
    expected = source.to_pydict()
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="16 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="128 KiB") as session:
            session.from_arrow(source).write_parquet(str(path), compression=compression,
                                                    row_group_rows=32771, page_rows=32768)
            assert pq.read_table(path).to_pydict() == expected
            assert source.to_pydict() == expected
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("compression", ["uncompressed", "zstd"])
@pytest.mark.parametrize("dtype", [pa.int64(), pa.date32()])
@pytest.mark.parametrize("fragmented", [False, True])
def test_nullable_pages_with_small_budget(tmp_path, dtype, compression, fragmented):
    values = [None if i % 7 == 0 else i - 16390 for i in range(32776)]
    array = pa.array(values, type=dtype).slice(5)
    chunks = [array.slice(0, 13000), array.slice(13000, 9971), array.slice(22971)] if fragmented else [array]
    source = pa.table({"x": pa.chunked_array(chunks)})
    expected = source.to_pydict()
    path = tmp_path / "nullable-budget.parquet"
    budget = "128 KiB" if compression == "uncompressed" else "256 KiB"
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="16 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit=budget) as session:
            session.from_arrow(source).write_parquet(str(path), compression=compression,
                                                   row_group_rows=32771, page_rows=32768,
                                                   max_contexts=1)
            assert pq.read_table(path).to_pydict() == expected
            assert source.to_pydict() == expected
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0
        with qe.Session(runtime, query_memory_limit="4 MiB") as reader:
            assert pa.table(reader.scan_parquet(str(path)).collect(max_contexts=1)).to_pydict() == expected
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("compression", ["uncompressed", "zstd"])
def test_adaptive_pages_through_python(tmp_path, compression):
    path = tmp_path / "adaptive.parquet"
    # A compressible page followed by an irregular page and an all-null page.
    noise = 1
    irregular = []
    for _ in range(513):
        noise ^= noise << 13 & ((1 << 64) - 1)
        noise ^= noise >> 7
        noise ^= noise << 17 & ((1 << 64) - 1)
        irregular.append(noise if noise < 1 << 63 else noise - (1 << 64))
    values = list(range(-256, 257)) + irregular + [None] * 513
    source = pa.table({"x": pa.array([42] * 5 + values, type=pa.int64()).slice(5)})
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        session.from_arrow(source).write_parquet(str(path), compression=compression,
                                               row_group_rows=1539, page_rows=513)
        assert pq.read_table(path).equals(source)
        assert set(pq.read_metadata(path).row_group(0).column(0).encodings) == {
            "PLAIN", "RLE", "DELTA_BINARY_PACKED"}
        with session.scan_parquet(str(path)).stream() as stream:
            assert pa.RecordBatchReader.from_stream(stream).read_all().equals(source)
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("compression", ["uncompressed", "zstd"])
@pytest.mark.parametrize("workers", [1, 4])
def test_sink_pipeline_and_grouping(tmp_path, compression, workers):
    path = tmp_path / "written.parquet"
    source = pa.table({"x": [1, None, 600, 3] * 10000, "y": [10, 20, 30, 40] * 10000})
    with make_runtime(cpu_threads=workers, io_threads=1, memory_limit="16 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="4 MiB") as session:
            query = session.from_arrow(source).filter(qe.col("x") < 512).select(
                (qe.col("y") + qe.col("x")).alias("z"), qe.col("y"))
            assert query.write_parquet(str(path), compression=compression,
                                      row_group_rows=1001, page_rows=257, max_contexts=workers) is None
            assert pq.read_table(path).to_pydict() == {"z": [11, 43] * 10000,
                                                    "y": [10, 40] * 10000}
            assert pq.read_metadata(path).num_row_groups == 20
            assert runtime.stats()["held_bytes"] == 0
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0
            query = session.scan_parquet(str(path))
            with pytest.raises(OSError):
                query.write_parquet(str(path))
            assert pq.read_table(path).num_rows == 20000
            grouped = query.group_by("z").agg(qe.count_rows().alias("n"))
            grouped.write_parquet(str(path), overwrite=True, row_group_rows=1, page_rows=1)
            assert sorted(zip(*pq.read_table(path).to_pydict().values())) == [(11, 10000), (43, 10000)]
            assert len(list(tmp_path.iterdir())) == 1


@pytest.mark.parametrize("option", ["page_rows", "row_group_rows"])
@pytest.mark.parametrize("value", [True, False])
def test_writer_row_counts_reject_booleans_before_open(tmp_path, option, value):
    path = tmp_path / "out.parquet"
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.table({"x": [1, 2]}))
        # Keep the other option valid even when the bad value would coerce to 1.
        options = {"page_rows": 1, "row_group_rows": 2, option: value}
        with pytest.raises(TypeError):
            query.write_parquet(path, **options)
        assert not list(tmp_path.iterdir())
        path.write_bytes(b"existing destination")
        with pytest.raises(TypeError):
            query.write_parquet(path, overwrite=True, **options)
        assert path.read_bytes() == b"existing destination"


@pytest.mark.parametrize("option", ["page_rows", "row_group_rows"])
@pytest.mark.parametrize("value", [-1, 1 << 32])
def test_writer_row_counts_reject_out_of_range_values(tmp_path, option, value):
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.table({"x": [1, 2]}))
        with pytest.raises(OverflowError):
            query.write_parquet(tmp_path / "out.parquet", **{option: value})
        assert not list(tmp_path.iterdir())


def test_writer_budget_and_validation(tmp_path):
    path = tmp_path / "out.parquet"
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.table({"x": range(10000)}))
        for options in ({"page_rows": 0}, {"row_group_rows": 0},
                        {"page_rows": 2, "row_group_rows": 1}, {"compression": "unknown"}):
            with pytest.raises(ValueError):
                query.write_parquet(str(path), **options)
        with pytest.raises(qe.ResourceLimitError):
            query.write_parquet(str(path), memory_limit="16 KiB")
        with pytest.raises(qe.ResourceLimitError):
            query.select((qe.col("x") < 2).alias("flag")).write_parquet(str(path), memory_limit="1 KiB")
        assert not list(tmp_path.iterdir())
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


def test_source_failure_preserves_destination(tmp_path):
    path = tmp_path / "old.parquet"
    path.write_bytes(b"old destination")
    calls, released = [], []

    def pull():
        if calls:
            raise ValueError("source failed during writing")
        calls.append(True)
        return pa.record_batch({"x": range(32768)})

    class Producer:
        def __arrow_c_stream__(self, requested_schema=None):
            return support.stream(pa.schema([("x", pa.int64())]), pull,
                                  lambda: released.append(True))

    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match="source failed during writing"):
            session.from_arrow(Producer()).write_parquet(str(path), row_group_rows=1024,
                                                       page_rows=1024, overwrite=True)
        assert released == [True]
        assert path.read_bytes() == b"old destination"
        assert len(list(tmp_path.iterdir())) == 1
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert runtime.stats()["working_live_bytes"] == 0


def codec_table():
    return pa.table({
        "key": pa.array([None, 1, 4, -2] * 512, pa.int32()),
        "sequence": range(2048),
        "flag": [True, False, None, True] * 512,
        "value": [None, 1.5, -0.25, 10.0] * 512,
        "label": ["repeated" * 50, "ä", "", None] * 512,
        "day": pa.array([1, -2, None, 45] * 512, pa.date32()),
        "price": pa.array([Decimal("1.23"), None] * 1024, pa.decimal128(24, 2)),
    })


@pytest.mark.parametrize("compression", ["snappy", "lz4", "gzip"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_block_codec_pyarrow(tmp_path, compression, version):
    source = codec_table()
    # Exercise each physical type with and without definition levels.
    required = [col.fill_null(col[0] if col[0].is_valid else col[1]) for col in source.columns]
    schema = pa.schema(list(source.schema) + [
        pa.field(f"{field.name}_required", field.type, nullable=False) for field in source.schema])
    source = pa.Table.from_arrays(source.columns + required, schema=schema)
    original, output = tmp_path / "original.parquet", tmp_path / "output.parquet"
    pq.write_table(source, original, compression=compression, data_page_version=version,
                   use_dictionary=["label", "key"], column_encoding={"sequence": "DELTA_BINARY_PACKED"})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(original)
        assert pa.table(scan.collect()).equals(source)
        scan.write_parquet(output, compression=compression, page_rows=257)
        assert pa.table(session.scan_parquet(output).collect()).equals(source)
    group = pq.read_metadata(output).row_group(0)
    assert all(group.column(i).compression == compression.upper() for i in range(group.num_columns))
    assert pq.read_table(output).equals(source)


@pytest.mark.parametrize("compression", ["snappy", "lz4", "gzip"])
def test_block_codec_duckdb(tmp_path, compression):
    import duckdb

    original, output = tmp_path / "duckdb.parquet", tmp_path / "quixote.parquet"
    source = codec_table()
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("source", source)
        # Exercise DuckDB's default Snappy writer.
        options = {"snappy": "FORMAT PARQUET", "lz4": "FORMAT PARQUET, COMPRESSION LZ4_RAW",
                   "gzip": "FORMAT PARQUET, COMPRESSION GZIP"}[compression]
        db.execute(f"COPY source TO ? ({options})", [str(original)])
        assert pq.read_metadata(original).row_group(0).column(0).compression == compression.upper()
        with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
            scan = session.scan_parquet(original)
            assert pa.table(scan.collect()).equals(source)
            scan.write_parquet(output, compression=compression, page_rows=257)
        assert db.read_parquet(str(output)).to_arrow_table().equals(source)


@pytest.mark.parametrize("codec", ["uncompressed", "zstd", "snappy", "lz4", "gzip"])
def test_boolean_sink_interop(tmp_path, codec):
    import duckdb

    path = tmp_path / "out.parquet"
    flags = [None if i < 257 or i % 11 == 0 else i % 3 == 0 for i in range(3111)]
    array = pa.array([False] * 3 + flags).slice(3)
    required = [i < 1061 or i % 5 < 3 for i in range(len(flags))]
    schema = pa.schema([pa.field("flag", pa.bool_()), pa.field("required", pa.bool_(), nullable=False)])
    source = pa.Table.from_arrays(
        [pa.chunked_array([array.slice(0, 1501), array.slice(1501)]), required], schema=schema)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.from_arrow(source).write_parquet(path, compression=codec,
                                                row_group_rows=1061, page_rows=257)
    metadata = pq.read_metadata(path)
    assert metadata.num_row_groups == 3
    uniform = metadata.row_group(0).column(1)
    assert uniform.physical_type == "BOOLEAN" and uniform.compression == codec.upper()
    assert (uniform.total_compressed_size < uniform.total_uncompressed_size) == (codec != "uncompressed")
    assert pq.read_table(path).equals(source)
    with duckdb.connect() as db:
        assert db.read_parquet(str(path)).fetchall() == list(zip(flags, required))


def test_gzip_read_budget_and_corrupt_page(tmp_path):
    import zlib

    path = tmp_path / "page.parquet"
    source = pa.table({"text": ["abcdef" * 512] * 128})
    pq.write_table(source, path, compression="gzip", use_dictionary=False,
                   data_page_version="1.0", write_statistics=False)
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        with pytest.raises(qe.ResourceLimitError):
            session.scan_parquet(path).collect(memory_limit="64 KiB")
        assert pa.table(session.scan_parquet(path).collect()).equals(source)

        # Locate the member end independently of the Parquet page header.
        wire = bytearray(path.read_bytes())
        page = pq.read_metadata(path).row_group(0).column(0).data_page_offset
        start = wire.index(b"\x1f\x8b\x08", page)
        member = zlib.decompressobj(wbits=31)
        member.decompress(wire[start:])
        assert member.eof
        wire[len(wire) - len(member.unused_data) - 8] ^= 1
        path.write_bytes(wire)
        with pytest.raises(ValueError, match="CRC32"):
            session.scan_parquet(path).collect()
        assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("codec", ["uncompressed", "zstd", "snappy", "lz4", "gzip"])
def test_row_group_order_all_types(tmp_path, codec):
    import duckdb

    base = codec_table()
    rows = base.num_rows
    source = base.append_column("bytes", pa.array(
        [None if i % 7 == 0 else i.to_bytes(2, "big") for i in range(rows)]))
    source = source.append_column("time", pa.array(
        [None if i % 13 == 0 else i for i in range(rows)], type=pa.timestamp("us")))
    for t in (pa.int8(), pa.int16(), pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64()):
        high = 2 ** (t.bit_width - int(pa.types.is_signed_integer(t))) - 1
        source = source.append_column(str(t), pa.array(
            [None if i % 17 == 0 else high - i % 128 for i in range(rows)], t))
    path = tmp_path / "groups.parquet"
    rewritten = tmp_path / "rewritten.parquet"
    with make_runtime(cpu_threads=8, io_threads=2) as rt, qe.Session(rt) as s:
        s.from_arrow(source).write_parquet(path, compression=codec, row_group_rows=211, page_rows=73)
        assert pa.table(s.scan_parquet(path).collect()).equals(source)
        s.scan_parquet(path).write_parquet(rewritten, compression=codec, row_group_rows=127, page_rows=53)
    f = pq.ParquetFile(path)
    assert f.num_row_groups == 10
    for i in range(f.num_row_groups):
        assert f.read_row_group(i).equals(source.slice(i * 211, 211))
    with duckdb.connect(config={"threads": 1}) as db:
        assert db.read_parquet(str(path)).to_arrow_table().equals(source)
        assert db.read_parquet(str(rewritten)).to_arrow_table().equals(source)
    assert pq.read_table(rewritten).equals(source)


@pytest.mark.parametrize("workers", [1, 8])
def test_narrow_writer_tight_budget(tmp_path, workers):
    data = pa.table({"x": pa.array(range(64001), type=pa.int64())})
    path = tmp_path / "bounded.parquet"
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as s:
        s.from_arrow(data).write_parquet(path, compression="zstd", row_group_rows=4096,
                                       page_rows=257, memory_limit="128 KiB")
        assert pq.read_table(path).equals(data)
        assert rt.stats()["peak_working_bytes"] <= 128 * 1024
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


def test_single_column_sink_tiny_session_grant(tmp_path):
    source = pa.record_batch({"k": pa.array(range(64001), type=pa.int64())})
    path = tmp_path / "small.parquet"
    # Less than half of the 32 KiB of values in a row group. The query needs about 9 KiB, and some bytes more with
    # every member that a stage of a query gets.
    limit = 12 << 10
    with make_runtime(cpu_threads=8, io_threads=2) as rt, qe.Session(rt, query_memory_limit=limit) as s:
        s.from_arrow(source).write_parquet(path, compression="uncompressed",
                                          row_group_rows=4096, page_rows=257)
        assert pq.read_table(path).equals(pa.Table.from_batches([source]))
        assert rt.stats()["peak_working_bytes"] <= limit


def test_write_group_with_large_binary_values_after_small_group(tmp_path):
    import random
    rng = random.Random(123)
    sizes = [19] * 8 + [262144] * 16 + [19] * 8
    source = pa.record_batch({"x": pa.array([rng.randbytes(n) for n in sizes])})
    path = tmp_path / "skew.parquet"
    with make_runtime(cpu_threads=8, io_threads=2) as rt, qe.Session(rt, query_memory_limit="10 MiB") as s:
        s.from_arrow(source).write_parquet(path, compression="uncompressed",
                                          row_group_rows=8, page_rows=8)
        assert pq.read_table(path).equals(pa.Table.from_batches([source]))
        assert rt.stats()["peak_working_bytes"] <= 10 << 20


def test_wide_writer_tiny_session_grant(tmp_path):
    source = pa.record_batch({f"c{i}": [i] for i in range(16)})
    path = tmp_path / "wide.parquet"
    with make_runtime(cpu_threads=32, io_threads=2) as rt, qe.Session(rt, query_memory_limit="15 KiB") as s:
        s.from_arrow(source).write_parquet(path, compression="uncompressed",
                                          row_group_rows=1, page_rows=1)
        assert pq.read_table(path).equals(pa.Table.from_batches([source]))
        assert rt.stats()["peak_working_bytes"] <= 15 << 10


def test_encoder_storage_fits_late_binary_groups(tmp_path):
    import random

    rng = random.Random(2385)
    values = [rng.randbytes(8192) for _ in range(96)]
    values.extend(rng.randbytes(256 * 1024) for _ in range(16))
    source = pa.record_batch({"value": values})
    path = tmp_path / "late.parquet"
    with make_runtime(cpu_threads=8, io_threads=2) as rt, qe.Session(rt, query_memory_limit="12 MiB") as s:
        s.from_arrow(source).write_parquet(path, compression="zstd", row_group_rows=8, page_rows=8)
        assert pq.read_table(path).equals(pa.Table.from_batches([source]))
        # Leave room for allocator and codec workspace differences across hosts.
        assert rt.stats()["peak_working_bytes"] <= 11 << 20


@pytest.mark.parametrize("codec", ["uncompressed", "snappy", "zstd", "gzip", "lz4"])
def test_split_float_sink_interop(tmp_path, codec):
    import duckdb

    values = [None if i % 19 == 0 else (i - 2000) / 32 for i in range(8193)]
    source = pa.table({"f": pa.array(values, pa.float32()), "d": pa.array(values, pa.float64())})
    path = tmp_path / "floats.parquet"
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.from_arrow(source).write_parquet(path, compression=codec, page_rows=1024)
        assert pa.table(session.scan_parquet(path).collect()).equals(source)
    group = pq.read_metadata(path).row_group(0)
    for i in range(2):
        col = group.column(i)
        assert ("BYTE_STREAM_SPLIT" in col.encodings) == (codec != "uncompressed")
        if codec != "uncompressed":
            assert col.total_compressed_size < col.total_uncompressed_size / 2
    assert pq.read_table(path).equals(source)
    with duckdb.connect(config={"threads": 1}) as db:
        assert db.read_parquet(str(path)).to_arrow_table().equals(source)


def test_split_and_plain_pages_preserve_ieee_bits(tmp_path):
    import duckdb
    import random
    import struct

    rng = random.Random(723)
    arrays = []
    expected = []
    for width, dtype, word_type in [(4, pa.float32(), pa.uint32()), (8, pa.float64(), pa.uint64())]:
        fmt = "<f" if width == 4 else "<d"
        words = [int.from_bytes(struct.pack(fmt, i * .25), "little") for i in range(2048)]
        words[:3] = ([0x80000000, 0x7fc00011, 0xff800000] if width == 4 else
                     [0x8000000000000000, 0x7ff8000000000011, 0xfff0000000000000])
        words += [rng.getrandbits(width * 8) for _ in range(2048)]
        expected.append(pa.array(words, word_type))
        arrays.append(expected[-1].view(dtype))
    source = pa.Table.from_arrays(arrays, names=["f", "d"])
    path = tmp_path / "mixed.parquet"
    with make_runtime() as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1}) as db:
        s.from_arrow(source).write_parquet(path, compression="zstd", page_rows=2048)
        for i, bits in enumerate(expected):
            col = pq.read_metadata(path).row_group(0).column(i)
            assert {"PLAIN", "BYTE_STREAM_SPLIT"} <= set(col.encodings)
        for result in (pa.table(s.scan_parquet(path).collect()), pq.read_table(path),
                       db.read_parquet(str(path)).to_arrow_table()):
            for i, bits in enumerate(expected):
                assert result[i].combine_chunks().view(bits.type).equals(bits)


def test_page_indexes_streamed_groups(tmp_path):
    import duckdb
    path = tmp_path / "indexed.parquet"
    rows = 37
    source = pa.table({
        "n": range(rows),
        "amount": pa.array([Decimal(i - 12) for i in range(rows)], pa.decimal128(25, 0)),
        "u": pa.array([2**64 - i - 1 for i in range(rows)], pa.uint64()),
        "s": [None if i < 5 else f"key{i:02}" for i in range(rows)],
        "f": [-0., 0., float("nan")] + [float(i) for i in range(3, rows)],
        "blob": [b"x" * 8192] + [b"y"] * (rows - 1),
    })
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session:
        session.from_arrow(source).write_parquet(str(path), row_group_rows=20, page_rows=5)
    meta = pq.read_metadata(path)
    assert meta.num_row_groups == 2
    for g in range(2):
        for i, name in enumerate(source.column_names):
            chunk = meta.row_group(g).column(i)
            assert chunk.has_offset_index
            assert chunk.has_column_index == (g == 1 or name != "f")
    rows_arrow = pq.read_table(path).to_pylist()
    with duckdb.connect() as conn:
        rows_duck = conn.read_parquet(str(path)).to_arrow_table().to_pylist()
        pages = conn.sql("select row_group_id, path_in_schema, first_row_index, num_rows, "
                         "min_value, max_value, null_count, boundary_order "
                         "from parquet_page_index(?) where path_in_schema in ('n', 'u', 's')",
                         params=[str(path)]).fetchall()
        assert len(pages) == 24
        for group, name, first, count, lo, hi, nulls, order in pages:
            values = source[name].slice(group * 20 + first, count).to_pylist()
            present = [v for v in values if v is not None]
            assert (lo, hi) == ((str(min(present)), str(max(present))) if present else (None, None))
            assert nulls == len(values) - len(present)
            assert order == ("DESCENDING" if name == "u" else "ASCENDING")
    import math
    for actual in (rows_arrow, rows_duck):
        assert math.isnan(actual[2]["f"])
        actual[2]["f"] = None
        expected = source.to_pylist()
        expected[2]["f"] = None
        assert actual == expected
