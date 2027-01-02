"""Brotli-compressed Parquet columns. pyarrow writes them and Quixote only reads them. The damaged ones are in tests/native/brotli_codec_test.cc."""
from decimal import Decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")


def test_reads_pyarrow_files(tmp_path):
    n = 1500
    source = pa.table({
        "id": range(n), "key": pa.array([None if i % 11 == 0 else i % 5 for i in range(n)], pa.int32()),
        "color": [None if i % 7 == 0 else ["", "red", "grün"][i % 3] for i in range(n)], "note": [f"row {i} of the table" for i in range(n)],
        "price": pa.array([Decimal(i) / 100 for i in range(n)], pa.decimal128(12, 2)), "empty": pa.array([None] * n, pa.float64()),
        "tags": pa.array([None if i % 13 == 0 else list(range(i % 4)) for i in range(n)], pa.list_(pa.int64()))})
    for version, dictionary in ("1.0", False), ("1.0", True), ("2.0", False), ("2.0", True):
        path = tmp_path / f"{version}-{dictionary}.parquet"
        pq.write_table(source, path, compression="brotli", data_page_version=version, use_dictionary=dictionary, row_group_size=600, data_page_size=1024, write_batch_size=64)
        assert pq.read_metadata(path).row_group(0).column(0).compression == "BROTLI"
        with qe.Session() as session:
            assert pa.table(session.scan_parquet(path).collect()).equals(source)
            picked = session.sql(f"SELECT id, color FROM '{path}' WHERE key = 3 AND id < 30 ORDER BY id").collect()
            assert pa.table(picked).to_pydict() == {"id": [3, 8, 13, 18, 23, 28], "color": ["", "grün", "red", "", "grün", None]}
