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
            session.scan_parquet(str(input_path)).sink_parquet(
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
            query.sink_parquet(str(output_path), row_group_rows=263, page_rows=67,
                               max_contexts=workers, overwrite=True)
            assert pq.read_table(output_path).to_pydict() == {"amount": expected}
            assert pa.table(query.collect(max_contexts=workers)).to_pydict() == {"amount": expected}
            with query.stream(max_contexts=workers) as stream:
                retained = pa.RecordBatchReader.from_stream(stream).read_all()
            assert retained.to_pydict() == {"amount": expected}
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
                session.from_arrow(pa.Table.from_arrays([invalid], schema=schema)).sink_parquet(str(path))
            assert not list(case.iterdir())
            if nullable:
                # The same poison under a null bit must neither fail nor narrow into a value.
                safe = pa.Array.from_buffers(dtype, 2, [pa.py_buffer(b"\x02"), pa.py_buffer(data)])
                session.from_arrow(pa.table({"amount": safe})).sink_parquet(str(path))
                assert pq.read_table(path).to_pydict() == {"amount": [None, Decimal("1.23")]}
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
            assert query.sink_parquet(str(path), compression=compression,
                                      row_group_rows=1001, page_rows=257, max_contexts=workers) is None
            assert pq.read_table(path).to_pydict() == {"z": [11, 43] * 10000,
                                                    "y": [10, 40] * 10000}
            assert pq.read_metadata(path).num_row_groups == 20
            assert runtime.stats()["held_bytes"] == 0
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0
            query = session.scan_parquet(str(path))
            with pytest.raises(OSError):
                query.sink_parquet(str(path))
            assert pq.read_table(path).num_rows == 20000
            grouped = query.group_by("z").agg(qe.count_rows().alias("n"))
            grouped.sink_parquet(str(path), overwrite=True, row_group_rows=1, page_rows=1)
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
            query.sink_parquet(path, **options)
        assert not list(tmp_path.iterdir())
        path.write_bytes(b"existing destination")
        with pytest.raises(TypeError):
            query.sink_parquet(path, overwrite=True, **options)
        assert path.read_bytes() == b"existing destination"


@pytest.mark.parametrize("option", ["page_rows", "row_group_rows"])
@pytest.mark.parametrize("value", [-1, 1 << 32])
def test_writer_row_counts_reject_out_of_range_values(tmp_path, option, value):
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.table({"x": [1, 2]}))
        with pytest.raises(OverflowError):
            query.sink_parquet(tmp_path / "out.parquet", **{option: value})
        assert not list(tmp_path.iterdir())


def test_writer_budget_and_validation(tmp_path):
    path = tmp_path / "out.parquet"
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.table({"x": range(10000)}))
        for options in ({"page_rows": 0}, {"row_group_rows": 0},
                        {"page_rows": 2, "row_group_rows": 1}, {"compression": "unknown"}):
            with pytest.raises(ValueError):
                query.sink_parquet(str(path), **options)
        with pytest.raises(qe.ResourceLimitError):
            query.sink_parquet(str(path), memory_limit="16 KiB")
        with pytest.raises(qe.ResourceLimitError):
            query.select((qe.col("x") < 2).alias("flag")).sink_parquet(str(path), memory_limit="1 KiB")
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
            session.from_arrow(Producer()).sink_parquet(str(path), row_group_rows=1024,
                                                       page_rows=1024, overwrite=True)
        assert released == [True]
        assert path.read_bytes() == b"old destination"
        assert len(list(tmp_path.iterdir())) == 1
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert runtime.stats()["working_live_bytes"] == 0


def test_copy_empty_and_required_columns(tmp_path):
    schema = pa.schema([pa.field("id", pa.uint32(), False), pa.field("label", pa.string(), False)])
    source = pa.Table.from_arrays([[42, 7, 42], ["abc", "", "abc"]], schema=schema)
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as session:
        session.register("src", source)
        for condition, expected in (("true", source), ("false", source.slice(0, 0))):
            path = tmp_path / f"{condition}.parquet"
            session.execute(f"COPY (SELECT * FROM src WHERE {condition}) TO '{path}' (FORMAT PARQUET)")
            for actual in (pq.read_table(path), pa.table(session.scan_parquet(path).collect())):
                assert actual.schema == schema
                assert actual.equals(expected)
            assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


def test_dictionary_failure_releases_grant(tmp_path):
    batch = pa.record_batch({"k": ["apple", "pear", "pear", "apple"] * 4,
                             "v": pa.array([None, 0, 42, 42] * 4, pa.uint8())})
    path = tmp_path / "saved.parquet"
    with make_runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as session:
        session.from_arrow(batch).sink_parquet(path, memory_limit="64 KiB", compression="uncompressed")
        original = path.read_bytes()

        def batches():
            yield batch
            session.cancel()
            yield batch

        stream = pa.RecordBatchReader.from_batches(batch.schema, batches())
        with pytest.raises(qe.CancelledError):
            session.from_arrow(stream).sink_parquet(path, overwrite=True, row_group_rows=16, page_rows=8)
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0
        with pytest.raises(qe.ResourceLimitError):
            session.from_arrow(batch).sink_parquet(path, overwrite=True, memory_limit="1 KiB")
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0
        assert path.read_bytes() == original
        assert list(tmp_path.iterdir()) == [path]
        assert pq.read_table(path).equals(pa.Table.from_batches([batch]))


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
        scan.sink_parquet(output, compression=compression, page_rows=257)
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
            scan.sink_parquet(output, compression=compression, page_rows=257)
        assert db.read_parquet(str(output)).to_arrow_table().equals(source)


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
        session.from_arrow(source).sink_parquet(str(path), row_group_rows=20, page_rows=5)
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
