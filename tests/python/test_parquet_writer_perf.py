"""Check writer page boundaries through independent Parquet readers."""
import math
import os
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


@pytest.mark.parametrize("codec", ["uncompressed", "snappy", "zstd", "lz4", "gzip"])
def test_sliced_pages_across_batches(tmp_path, codec):
    cases = [
        (pa.bool_(), False, True),
        (pa.float32(), -1.5, 2.5), (pa.float64(), -2.5, 3.5),
        (pa.decimal128(9, 2), Decimal("-0.01"), Decimal("1.23")),
        (pa.decimal128(18, 2), Decimal("-456789012.34"), Decimal("2.34")),
        (pa.decimal128(38, 2), Decimal("-1234567890123456789.12"), Decimal("3.45")),
        (pa.string(), "", "café"), (pa.large_string(), "δ", "alphabet"),
        (pa.binary(), b"", b"\x00\xff"), (pa.large_binary(), b"a\x00", b"\xff"),
        (pa.date32(), -1, 10), (pa.timestamp("us", tz="UTC"), -1234567, 7654321),
        (pa.list_(pa.string()), [], [None, "x", "x"]),
    ]
    for dtype in (pa.int8(), pa.int16(), pa.int32(), pa.int64(),
                  pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64()):
        bits = dtype.bit_width - int(pa.types.is_signed_integer(dtype))
        cases.append((dtype, -(1 << bits) if pa.types.is_signed_integer(dtype) else 0,
                      (1 << bits) - 1))
    columns = {}
    for dtype, low, high in cases:
        values = [low, high, None, high, low, low, high, None, high] + [None] * 9 + [high, low] * 6
        array = pa.array([None] * 5 + values, dtype).slice(5)
        columns[str(dtype)] = pa.chunked_array([array.slice(0, 3), array.slice(3, 11), array.slice(14)])
    source = pa.table(columns)
    path = tmp_path / "mixed.parquet"
    with make_runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as session:
        session.from_arrow(source).write_parquet(path, compression=codec, page_rows=9,
                                               row_group_rows=18, max_contexts=4)
        assert pq.read_metadata(path).num_row_groups == 2
        for actual in (pq.read_table(path), pa.table(session.scan_parquet(path).collect())):
            assert actual.schema == source.schema
            assert actual.equals(source)
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


def test_dictionary_miss_after_packed_groups(tmp_path):
    # Three-bit IDs, a partial final group and a miss late in the second page.
    keys = [65535, 4, 280, 9, 0, 4, 9, 4, 280, 9, 4]
    source = pa.table({"k": pa.array(keys + keys[:-1] + [6] + keys * 7, pa.uint16())})
    path = tmp_path / "fallback.parquet"
    with make_runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as session:
        session.from_arrow(source).write_parquet(path, page_rows=11, compression="uncompressed")
        chunk = pq.read_metadata(path).row_group(0).column(0)
        assert "RLE_DICTIONARY" in chunk.encodings
        assert (chunk.statistics.min, chunk.statistics.max) == (0, 65535)
        assert pq.read_table(path).equals(source)
        assert pa.table(session.scan_parquet(path).collect()).equals(source)
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("dtype,word", [(pa.float32(), pa.uint32()), (pa.float64(), pa.uint64())])
def test_float_dictionary_bounds(tmp_path, dtype, word):
    values = pa.array([float("nan"), None, -0., 0., 0., -0., 0., -0., 0., float("nan"),
                       None, float("nan"), None, float("nan")], dtype)
    source = pa.table({"x": values})
    path = tmp_path / "bounds.parquet"
    with make_runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as session:
        session.from_arrow(source).write_parquet(path, row_group_rows=10, page_rows=10, compression="uncompressed")
        meta = pq.read_metadata(path)
        chunk = meta.row_group(0).column(0)
        assert "RLE_DICTIONARY" in chunk.encodings
        stats = chunk.statistics
        assert stats.null_count == 1 and stats.min == stats.max == 0
        assert math.copysign(1, stats.min) == -1 and math.copysign(1, stats.max) == 1
        nan_stats = meta.row_group(1).column(0).statistics
        assert nan_stats.null_count == 2 and not nan_stats.has_min_max
        for actual in (pq.read_table(path), pa.table(session.scan_parquet(path).collect())):
            assert actual["x"].combine_chunks().view(word).equals(values.view(word))
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0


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
        session.from_arrow(batch).write_parquet(path, memory_limit="64 KiB", compression="uncompressed")
        original = path.read_bytes()

        def batches():
            yield batch
            session.cancel()
            yield batch

        stream = pa.RecordBatchReader.from_batches(batch.schema, batches())
        with pytest.raises(qe.CancelledError):
            session.from_arrow(stream).write_parquet(path, overwrite=True, row_group_rows=16, page_rows=8)
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0
        with pytest.raises(qe.ResourceLimitError):
            session.from_arrow(batch).write_parquet(path, overwrite=True, memory_limit="1 KiB")
        assert rt.stats()["working_live_bytes"] == rt.stats()["active_reserved_bytes"] == 0
        assert path.read_bytes() == original
        assert list(tmp_path.iterdir()) == [path]
        assert pq.read_table(path).equals(pa.Table.from_batches([batch]))
