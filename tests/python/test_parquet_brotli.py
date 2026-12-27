"""Brotli-compressed Parquet columns. pyarrow writes them and Quixote only reads them."""
import os
import threading
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from parquet_footer import set_codec
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


def brotli_table(n=1500):
    return pa.Table.from_arrays([
        pa.array(range(n), pa.int64()),
        pa.array([None if i % 11 == 0 else i % 5 for i in range(n)], pa.int32()),
        pa.array([None if i % 7 == 0 else ["", "red", "grün"][i % 3] for i in range(n)]),
        pa.array([f"row {i} of the table" for i in range(n)]),
        pa.array([Decimal(i) / 100 for i in range(n)], pa.decimal128(12, 2)),
        pa.array([None] * n, pa.float64()),
        pa.array([None if i % 13 == 0 else list(range(i % 4)) for i in range(n)], pa.list_(pa.int64())),
    ], schema=pa.schema([
        pa.field("id", pa.int64(), nullable=False), ("key", pa.int32()), ("color", pa.string()),
        ("note", pa.string()), ("price", pa.decimal128(12, 2)), ("empty", pa.float64()),
        ("tags", pa.list_(pa.int64()))]))


@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("dictionary", [False, True])
def test_reads_pyarrow_files(tmp_path, version, dictionary):
    source, path = brotli_table(), tmp_path / "brotli.parquet"
    pq.write_table(source, path, compression="brotli", data_page_version=version, use_dictionary=dictionary,
                   row_group_size=600, data_page_size=1024, write_batch_size=64)
    group = pq.read_metadata(path).row_group(0)
    assert {group.column(i).compression for i in range(group.num_columns)} == {"BROTLI"}
    assert group.column(2).has_dictionary_page == dictionary
    statement = f"SELECT id, color FROM '{path}' WHERE key = 3 AND id < 30 ORDER BY id"
    expected = {"id": [3, 8, 13, 18, 23, 28], "color": ["", "grün", "red", "", "grün", None]}
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        assert pa.table(scan.collect()).equals(source)
        assert pa.table(session.sql(statement).collect()).to_pydict() == expected
        # A sink of flat columns plans its memory from the scan.
        flat, copy = source.drop_columns("tags"), tmp_path / "copy.parquet"
        session.scan_parquet(path, columns=flat.column_names).write_parquet(copy, row_group_rows=256, page_rows=64)
        assert pq.read_table(copy).equals(flat)
        assert runtime.stats()["working_live_bytes"] == 0
    pytest.importorskip("adbc_driver_manager")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute(statement)
        assert cursor.fetch_arrow_table().to_pydict() == expected


def varint(value):
    out = b""
    while value > 127:
        out, value = out + bytes([value & 127 | 128]), value >> 7
    return out + bytes([value])


def one_page(tmp_path, version):
    """Write a required column as one page of PLAIN strings. Return its rows, the page, the file and the page's offsets."""
    rows = [f"{i * 2654435761 % 2**32:08x}" for i in range(20_000)]
    page = b"".join(b"\x08\0\0\0" + row.encode() for row in rows)
    path = tmp_path / "page.parquet"
    schema = pa.schema([pa.field("text", pa.string(), nullable=False)])
    pq.write_table(pa.table({"text": rows}, schema=schema), path, compression="brotli", compression_level=1,
                   use_dictionary=False, write_statistics=False, data_page_version=version,
                   data_page_size=1 << 20, write_batch_size=20_000, max_rows_per_page=20_000)
    chunk = pq.read_metadata(path).row_group(0).column(0)
    header, end = chunk.data_page_offset, chunk.data_page_offset + chunk.total_compressed_size
    wire = path.read_bytes()
    start = end - len(pa.Codec("brotli", compression_level=1).compress(page))
    assert pa.decompress(wire[start:end], decompressed_size=len(page), codec="brotli", asbytes=True) == page
    return rows, page, path, header, start, end


@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_large_page_and_memory_limit(tmp_path, version):
    # The page is larger than one scheduling step. This limit fits the page, its strings
    # and the result, but not the decoder's window as well.
    rows, page, path, *_ = one_page(tmp_path, version)
    assert len(page) == 240_000
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        assert pa.table(scan.collect()).to_pydict() == {"text": rows}
        with pytest.raises(qe.ResourceLimitError):
            scan.collect(memory_limit="512 KiB")
        assert runtime.stats()["working_live_bytes"] == 0


def test_one_window_at_a_time(tmp_path):
    # "mixed" compresses poorly, so its page needs a second read while the page of "flat" is
    # already being decoded. Another query on the only CPU thread suspends that decoder. The scan
    # must finish it before it starts on "mixed", or it holds both windows.
    n, path = 75_000, tmp_path / "two.parquet"
    pq.write_table(pa.table({"mixed": pa.array([i * 2654435761 % 2**32 for i in range(n)], pa.int64()),
                             "flat": pa.array([7] * n, pa.int64())}),
                   path, compression="brotli", compression_level=1, use_dictionary=False, write_statistics=False,
                   data_page_size=1 << 20, write_batch_size=n, max_rows_per_page=n)
    with make_runtime() as runtime, qe.Session(runtime) as session, qe.Session(runtime) as other:
        def peak():
            # This limit keeps the first read of each column small.
            result = session.scan_parquet(path).collect(max_contexts=1, profile=True, memory_limit="8 MiB")
            return result.profile.peak_working_bytes

        alone = peak()
        busy = other.from_arrow(pa.record_batch({"k": range(20_000)})).group_by("k").agg(qe.count_rows().alias("n"))
        stop = threading.Event()

        def compete():
            while not stop.is_set():
                busy.collect()

        threads = [threading.Thread(target=compete) for _ in range(2)]
        for thread in threads:
            thread.start()
        try:
            shared = max(peak() for _ in range(10))
        finally:
            stop.set()
            for thread in threads:
                thread.join()
        assert shared < alone + (512 << 10)  # Each window is 1 MiB.


@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("damage,message", [
    ("truncated", "truncated Brotli data"), ("trailing", "unexpected data after the Brotli stream"),
    ("short", "Brotli data is shorter than"), ("long", "Brotli data is longer than"),
    ("garbage", "corrupt Brotli data")])
def test_corrupt_pages(tmp_path, version, damage, message):
    _, page, path, header, start, end = one_page(tmp_path, version)
    wire = bytearray(path.read_bytes())
    size = end - start
    if damage == "truncated":
        # Level 0 writes a longer stream of the same page, and level 5 a shorter one.
        longer = pa.Codec("brotli", compression_level=0).compress(page, asbytes=True)
        assert len(longer) > size
        wire[start:end] = longer[:size]
    elif damage == "trailing":
        shorter = pa.Codec("brotli", compression_level=5).compress(page, asbytes=True)
        assert len(shorter) < size
        wire[start:end] = shorter.ljust(size, b"\0")
    elif damage == "garbage":
        wire[start:end] = b"\xff" * size
    else:
        # The page header declares one byte more or less than the stream holds.
        declared = len(page) + (1 if damage == "short" else -1)
        assert wire.count(varint(2 * len(page)), header, start) == 1
        at = wire.index(varint(2 * len(page)), header, start)
        wire[at:at + 3] = varint(2 * declared)
    path.write_bytes(wire)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match=message):
            session.scan_parquet(path).collect()
        assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("codec,name", [(3, "LZO"), (5, "LZ4"), (42, "42")])
def test_unsupported_codec_is_named(tmp_path, codec, name):
    path = tmp_path / "codec.parquet"
    pq.write_table(pa.table({"x": [1, 2], "y": [3, 4]}), path, compression="lz4")
    set_codec(path, "y", codec)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        assert pa.table(session.sql(f"SELECT x FROM '{path}'").collect()).to_pydict() == {"x": [1, 2]}
        with pytest.raises(NotImplementedError, match=f"^unsupported Parquet compression codec {name}$"):
            session.scan_parquet(path).collect()
