import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_dictionary_padding_after_nulls(tmp_path, version):
    path = tmp_path / "indices.parquet"
    table = pa.table({"x": [3, 4, None, 5, 6, 7, 7, 3, 6, 4, None, 3]})
    pq.write_table(table, path, compression="NONE", data_page_version=version,
                   use_dictionary=True, write_statistics=True)
    chunk = pq.read_metadata(path).row_group(0).column(0)
    end = chunk.dictionary_page_offset + chunk.total_compressed_size
    data = bytearray(path.read_bytes())
    # Two packed groups of three-bit IDs. Only the first two IDs of the
    # second group belong to the column. Padding can exceed the dictionary.
    assert data[end - 8:end] == bytes.fromhex("03 05 88 46 62 01 00 00")
    data[end - 3:end] = bytes.fromhex("c1 ff ff")
    path.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        assert pa.table(session.scan_parquet(path).collect()).equals(table)

        # Move an out-of-bounds ID into the final non-null row.
        data[end - 3] = 0xf9
        path.write_bytes(data)
        with pytest.raises(ValueError, match="dictionary index out of bounds"):
            session.scan_parquet(path).collect()


@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("page", ["dictionary_page_offset", "data_page_offset"])
def test_missing_dictionary_or_data_header(tmp_path, version, page):
    path = tmp_path / "missing.parquet"
    pq.write_table(pa.table({"x": [2, None, 1]}), path, data_page_version=version,
                   use_dictionary=True, write_statistics=True)
    chunk = pq.read_metadata(path).row_group(0).column(0)
    with path.open("r+b") as stream:
        stream.seek(getattr(chunk, page))
        stream.write(b"\x00")  # Thrift STOP before any required fields.
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError):
            session.scan_parquet(path).collect()
