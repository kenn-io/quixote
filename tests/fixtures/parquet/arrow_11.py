# /// script
# requires-python = "==3.11.*"
# dependencies = ["pyarrow==11.0.0", "numpy<2"]
# ///
"""Writes arrow-11-v2-pages.parquet with an Arrow before version 12: uv run tests/fixtures/parquet/arrow_11.py

In data pages of version 2, such an Arrow wrote the number of items for the number of rows, and it let pages begin inside of a
row. Without statistics it also wrote that a page has no NULL.
"""
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROWS = range(60)
COLUMNS = {
    "i": (pa.int64(), [i for i in ROWS]),
    "flag": (pa.bool_(), [i % 3 == 0 if i % 4 else None for i in ROWS]),
    "pair": (pa.struct([("a", pa.int64()), ("b", pa.string())]), [{"a": i, "b": f"b{i % 5}" if i % 3 else None} if i % 7 else None for i in ROWS]),
    "numbers": (pa.list_(pa.int64()), [[j if j % 4 else None for j in range(i % 6)] if i % 9 else None for i in ROWS]),
    "texts": (pa.list_(pa.string()), [[f"{i}-{j}" for j in range(20 if i == 30 else i % 3)] for i in ROWS]),
}
table = pa.table({name: pa.array(values, kind) for name, (kind, values) in COLUMNS.items()})
pq.write_table(table, Path(__file__).with_name("arrow-11-v2-pages.parquet"), data_page_version="2.0", data_page_size=64, write_batch_size=7,
               write_statistics=False, use_dictionary=["pair"], compression="ZSTD", store_schema=False)
os._exit(0)  # This version can crash when Python ends.
