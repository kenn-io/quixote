# SPDX-License-Identifier: MIT
import os
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("dtype", [pa.int16(), pa.int32(), pa.int64(), pa.float64(), pa.decimal128(20, 0)])
def test_selected_numeric_payload_after_skipped_rows(tmp_path, version, dictionary, dtype):
    path = tmp_path / "selected.parquet"
    values = [7, 3, -9, 7, 3, 7, -9, 3, 7, -9, 3, 7, -9, 3,
              7, 7, 3, -9, 7, 3, -9, 7, None, -9, 7, 3, -9]
    if pa.types.is_decimal(dtype):
        values = [Decimal(v) if v is not None else None for v in values]
    table = pa.table({"row": range(len(values)), "v": pa.array(values, dtype)})
    # The first filter page has no matches. Dictionary reads resume partway
    # through a packed group and encounter a null in the final batch.
    pq.write_table(table, path, use_dictionary=["v"] if dictionary else False, write_statistics=False,
                   data_page_version=version, compression="zstd",
                   data_page_size=80, write_batch_size=1)
    rows = [11, 13, 14, 15, 20, 22, 26]
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(path).filter(qe.col("row").is_in(rows)).select("v")
        assert pa.table(query.collect()).equals(table.select(["v"]).take(rows))
        assert runtime.stats()["working_live_bytes"] == 0
