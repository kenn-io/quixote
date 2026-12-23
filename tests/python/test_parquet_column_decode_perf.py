# SPDX-License-Identifier: MIT
import os
import struct
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("dtype", [pa.int8(), pa.uint16(), pa.int32(), pa.int64(),
                                   pa.float32(), pa.float64(), pa.decimal128(20, 2)])
def test_repeated_dictionary_page(tmp_path, version, dtype):
    path = tmp_path / "runs.parquet"
    # One bit-packed page followed by a single repeated ID on the next.
    values = [1, 2, 3, 1, 2, 3, 1, 2] + [3] * 8
    if pa.types.is_decimal(dtype):
        values = [Decimal(-v) for v in values]
    table = pa.table({"v": pa.array(values, dtype)})
    pq.write_table(table, path, compression="NONE", write_statistics=False,
                   data_page_version=version, write_batch_size=8, max_rows_per_page=8)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        assert pa.table(session.scan_parquet(path).collect()).equals(table)
        chunk = pq.read_metadata(path).row_group(0).column(0)
        end = chunk.dictionary_page_offset + chunk.total_compressed_size
        data = bytearray(path.read_bytes())
        assert data[end - 3:end] == bytes([2, 16, 2])
        data[end - 1] = 3  # Fits the bit width but exceeds the dictionary.
        path.write_bytes(data)
        with pytest.raises(ValueError, match="dictionary index out of bounds"):
            session.scan_parquet(path).collect()


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
def test_repeated_value_must_fit_narrow_type(tmp_path):
    path = tmp_path / "narrow.parquet"
    pq.write_table(pa.table({"v": pa.array([7] * 8, pa.int8())}), path,
                   compression="NONE", write_statistics=False)
    chunk = pq.read_metadata(path).row_group(0).column(0)
    data = bytearray(path.read_bytes())
    struct.pack_into("<i", data, chunk.data_page_offset - 4, 128)
    path.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match="exceeds annotated width"):
            session.scan_parquet(path).collect()


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("encoding", ["plain", "dictionary", "fallback"])
@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string(), pa.binary(), pa.large_binary()])
def test_full_and_selected_string_pages(tmp_path, version, encoding, dtype):
    path = tmp_path / "strings.parquet"
    # Four rows per page. Include a null-only page and a value larger than
    # the page reader's initial window. Keep nulls and empty strings distinct.
    values = ["left", "", "left", "xy", None, "", "skip", "a\0b",
              None, None, None, None, "雪" * 6000, "skip", "", "tail"]
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        values = [s.encode() if s is not None else None for s in values]
        values[7] = b"\xff\x00"
    table = pa.table({"row": range(16), "v": pa.array(values, dtype)})
    pq.write_table(table, path, data_page_version=version, write_statistics=False,
                   use_dictionary=["v"] if encoding != "plain" else False,
                   dictionary_pagesize_limit=1 if encoding == "fallback" else 65536,
                   write_batch_size=4, max_rows_per_page=4, compression="NONE")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        assert pa.table(scan.collect()).equals(table)
        rows = [1, 3, 4, 5, 7, 9, 12, 14, 15]
        assert pa.table(scan.filter(qe.col("row").is_in(rows)).collect()).equals(table.take(rows))


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_dictionary_filter_block_tail(tmp_path, version):
    path = tmp_path / "blocks.parquet"
    values = ["drop", "", "keep", "drop", "", "drop", "keep", "keep"] * 128 + ["keep", "", "drop", "keep"]
    table = pa.table({"row": range(len(values)), "s": values})
    pq.write_table(table, path, use_dictionary=["s"], data_page_version=version,
                   write_statistics=False, compression="NONE")
    expected = table.take([i for i, value in enumerate(values) if value == "keep"])
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(path).filter(qe.col("s") == "keep")
        assert pa.table(query.select("row").collect()).equals(expected.select(["row"]))
        assert pa.table(query.collect()).equals(expected)

        # The final packed group straddles the end of the column. Corrupt
        # the last real ID and leave the padding alone. An entry must match, or
        # the scan skips the page and its IDs.
        chunk = pq.read_metadata(path).row_group(0).column(1)
        end = chunk.dictionary_page_offset + chunk.total_compressed_size
        data = bytearray(path.read_bytes())
        data[end - 2] |= 3 << 6
        path.write_bytes(data)
        with pytest.raises(ValueError, match="dictionary index out of bounds"):
            session.scan_parquet(path).filter(qe.col("s") == "drop").select("row").collect()


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("damage", ["plain", "dictionary", "id", "trailing"])
def test_selected_strings_validate_unselected_rows(tmp_path, version, damage):
    path = tmp_path / "damaged.parquet"
    dictionary = damage in ("dictionary", "id")
    table = pa.table({"row": range(4), "s": ["one", "", "one", "broken"]})
    pq.write_table(table, path, use_dictionary=["s"] if dictionary else False,
                   write_statistics=False, compression="NONE", data_page_version=version)
    data = bytearray(path.read_bytes())
    if damage == "id":
        chunk = pq.read_metadata(path).row_group(0).column(1)
        end = chunk.dictionary_page_offset + chunk.total_compressed_size
        data[end - 2] |= 3 << 6  # The last two-bit ID cannot name a fourth entry.
        error = "dictionary index out of bounds"
    else:
        pos = data.index(b"broken")
        length = 5 if damage == "trailing" else 7
        data[pos - 4:pos] = length.to_bytes(4, "little")
        error = "trailing PLAIN string data" if damage == "trailing" else "truncated PLAIN string"
    path.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        for query in (scan, scan.filter(qe.col("row") < 2)):
            with pytest.raises(ValueError, match=error):
                query.collect()
            assert runtime.stats()["working_live_bytes"] == 0
