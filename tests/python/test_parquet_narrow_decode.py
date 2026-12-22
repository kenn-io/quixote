# SPDX-License-Identifier: MIT
from decimal import Decimal
import os
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("dtype,low,high", [
    (pa.int8(), -128, 127), (pa.uint8(), 0, 255),
    (pa.int16(), -32768, 32767), (pa.uint16(), 0, 65535),
])
@pytest.mark.parametrize("fallback", [False, True])
def test_narrow_pages_and_selected_rows(tmp_path, version, dtype, low, high, fallback):
    path = tmp_path / "numbers.parquet"
    # Two rows per page. The second page has one survivor, the third none.
    # A small dictionary forces a switch to PLAIN after the first page.
    table = pa.table({"keep": [1, 1, 1, 0, 0, 0, 1, 1],
                      "n": pa.array([low, high, None, high, 2, 1, high, None], dtype)})
    pq.write_table(table, path, data_page_version=version, compression="zstd",
                   write_statistics=False, use_dictionary=["n"], max_rows_per_page=2,
                   dictionary_pagesize_limit=1 if fallback else 1024, write_batch_size=2)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        assert pa.table(scan.select("n").collect()).equals(table.select(["n"]))
        for threshold, rows in [(2, []), (1, [0, 1, 2, 6, 7]), (0, list(range(8)))]:
            result = scan.filter(qe.col("keep") >= threshold).select("n").collect(profile=True)
            assert pa.table(result).equals(table.select(["n"]).take(pa.array(rows, pa.int32())))
            if threshold == 1:
                op = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
                assert op["pages_pruned"] == 1
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("dtype", [pa.int8(), pa.uint16(), pa.int32(), pa.int64(), pa.float64()])
def test_repeated_runs_of_every_short_length(tmp_path, dtype):
    # Runs end before, on and after each whole block of 32 bytes. The first
    # ends inside the previous batch, and long runs span several batches.
    lengths = list(range(1, 72)) + [1023, 1024, 1025, 3000]
    values = [n % 100 for n in lengths for _ in range(n)]
    path = tmp_path / "runs.parquet"
    pq.write_table(pa.table({"n": pa.array(values, dtype)}), path, write_statistics=False)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        assert pa.table(session.scan_parquet(path).collect())["n"].to_pylist() == values


def test_one_run_of_each_length_covers_a_whole_batch(tmp_path):
    # A run that covers the batch is stored as values, not as dictionary IDs.
    # Every bit pattern has nonzero high bytes.
    table = pa.table({
        "i8": pa.array([-3], pa.int8()), "u16": pa.array([65432], pa.uint16()), "i16": pa.array([-30001], pa.int16()),
        "i32": pa.array([-2000000001], pa.int32()), "i64": pa.array([-9000000000000000007], pa.int64()),
        "f64": pa.array([-1.2345e-300], pa.float64()),
        "dec": pa.array([Decimal("-1234567890123456789012345.67")], pa.decimal128(27, 2)),
    })
    with make_runtime() as runtime, qe.Session(runtime) as session:
        for rows in [*range(8, 42), 1023, 1031, 2049]:
            path = tmp_path / f"{rows}.parquet"
            expected = table.take(pa.array([0] * rows))
            pq.write_table(expected, path, write_statistics=False)
            assert pa.table(session.scan_parquet(path).collect()).equals(expected), rows


@pytest.mark.parametrize("dtype,low,high", [
    (pa.int8(), -128, 127), (pa.uint8(), 0, 255), (pa.int16(), -32768, 32767), (pa.uint16(), 0, 65535),
])
def test_narrow_delta_pages(tmp_path, dtype, low, high):
    # Delta pages hold INT32 values, which are narrowed after a block is decoded.
    values = [None if i % 11 == 4 else (low, high, low + i % 100, high - i % 90)[i % 4] for i in range(5000)]
    table = pa.table({"n": pa.array(values, dtype), "i": pa.array(range(5000), pa.int32())})
    path = tmp_path / "delta.parquet"
    pq.write_table(table, path, use_dictionary=False, column_encoding={"n": "DELTA_BINARY_PACKED"}, max_rows_per_page=3001)
    assert "DELTA_BINARY_PACKED" in pq.read_metadata(path).row_group(0).column(0).encodings
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        assert pa.table(scan.collect()).equals(table)
        for step in (2, 7, 1023):
            result = pa.table(scan.filter(qe.col("i") % step == 0).select("n").collect())
            assert result["n"].to_pylist() == values[::step]


@pytest.mark.parametrize("damage", ["corrupt", "truncated", "id"])
def test_narrow_dictionary_rejects_bad_input(tmp_path, damage):
    path = tmp_path / "broken.parquet"
    pq.write_table(pa.table({"n": pa.array([1, 2, 3, 1], pa.int16())}), path,
                   compression="NONE" if damage == "id" else "zstd", write_statistics=False)
    chunk = pq.read_metadata(path).row_group(0).column(0)
    data = bytearray(path.read_bytes())
    if damage == "id":
        end = chunk.dictionary_page_offset + chunk.total_compressed_size
        data[end - 2] |= 3  # Two bits per ID, only entries 0 through 2 exist.
        error = "dictionary index out of bounds"
    else:
        frame = data.index(b"\x28\xb5\x2f\xfd", chunk.dictionary_page_offset, chunk.data_page_offset)
        if damage == "truncated":
            # The single-segment frame has a one-byte size and one final
            # block. Clear its last-block bit to promise a missing block.
            assert data[frame + 4:frame + 6] == b"\x20\x0c"
            data[frame + 6] &= 0xfe
            error = "truncated Zstd page"
        else:
            data[frame] = 0
            error = "Unknown frame descriptor"
    path.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match=error):
            session.scan_parquet(path).collect()
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("dtype,bad", [
    (dtype, bad) for dtype, low, high in [(pa.int8(), -128, 127), (pa.uint8(), 0, 255),
                                          (pa.int16(), -32768, 32767), (pa.uint16(), 0, 65535)]
    for bad in (low - 1, high + 1)
])
def test_one_bad_entry_anywhere_keeps_the_range_check(tmp_path, dtype, bad):
    path = tmp_path / "entry.parquet"
    values = [1, 2, 3, 1, 2, 3]
    pq.write_table(pa.table({"n": pa.array(values, dtype)}), path, compression="NONE", write_statistics=False)
    data = path.read_bytes()
    entries = struct.pack("<3i", 1, 2, 3)
    at = data.index(entries)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        for entry in range(3):
            changed = bytearray(data)
            struct.pack_into("<i", changed, at + 4 * entry, bad)
            path.write_bytes(changed)
            with pytest.raises(ValueError, match="exceeds annotated width"):
                session.scan_parquet(path).collect()


@pytest.mark.parametrize("dtype,bad", [
    (pa.int8(), -129), (pa.uint8(), -1), (pa.int16(), 32768), (pa.uint16(), 65536),
])
def test_narrow_dictionary_checks_only_referenced_values(tmp_path, dtype, bad):
    path = tmp_path / "range.parquet"
    # Read the first page in full and only the first row of the second
    # page. Both use the same dictionary, whose last entry is invalid.
    pq.write_table(pa.table({"keep": [1, 1, 1, 0], "n": pa.array([1, 1, 1, 2], dtype)}), path,
                   compression="NONE", write_statistics=False, use_dictionary=["n"],
                   max_rows_per_page=2, write_batch_size=2)
    chunk = pq.read_metadata(path).row_group(0).column(1)
    data = bytearray(path.read_bytes())
    # Dictionary entries are physical INT32 values, even for a byte column.
    struct.pack_into("<i", data, chunk.data_page_offset - 4, bad)
    path.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        with pytest.raises(ValueError, match="exceeds annotated width"):
            scan.select("n").collect()
        keep = scan.filter(qe.col("keep") == 1).select("n")
        assert pa.table(keep.collect())["n"].to_pylist() == [1, 1, 1]
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
