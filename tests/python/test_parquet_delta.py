"""Read DELTA_BINARY_PACKED columns through filters, with both common block layouts."""
import datetime as dt
from decimal import Decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

ROWS = 5000
# Neighbors far apart, so that packed deltas are wide and carry across blocks.
NUMBERS = [(i * 2654435761) % 2**31 - 2**30 for i in range(ROWS)]
COLUMNS = {
    "i32": (pa.int32(), NUMBERS),
    "i64": (pa.int64(), [v * 4_000_000_007 for v in NUMBERS]),
    "day": (pa.date32(), [dt.date(1970, 1, 1) + dt.timedelta(days=v % 40_000) for v in NUMBERS]),
    "price": (pa.decimal128(12, 2), [Decimal(v).scaleb(-2) for v in NUMBERS]),
}
# Selected rows on both sides of the decoder's 1024-value blocks, in runs and alone.
PICKS = {
    "none": set(),
    "edges": {0, 1023, 1024, 1025, 2047, 4095, 4096, ROWS - 1},
    "one late row": {4500},
    "sparse": set(range(7, ROWS, 611)),
    "half": set(range(0, ROWS, 2)),
    "most": set(range(ROWS)) - {3, 1024, 3000},
    "only nulls": set(range(2, ROWS, 7)),  # In the nullable tables.
}


@pytest.mark.parametrize("nullable", [False, True])
@pytest.mark.parametrize("writer", ["pyarrow", "duckdb"])
def test_selected_rows_of_delta_columns(tmp_path, writer, nullable):
    values = {name: [None if nullable and i % 7 == 2 else v for i, v in enumerate(column)]
              for name, (_, column) in COLUMNS.items()}
    table = pa.table({**{name: pa.array(values[name], COLUMNS[name][0]) for name in COLUMNS},
                      "text": pa.array([f"{i:060d}" for i in range(ROWS)]),
                      **{name: pa.array([int(i in rows) for i in range(ROWS)], pa.int32()) for name, rows in PICKS.items()}})
    path = tmp_path / "delta.parquet"
    if writer == "pyarrow":
        # Blocks of 128 values, on pages that end inside a block. The text pages
        # are far shorter, so a delta page is read in several parts.
        pq.write_table(table, path, use_dictionary=list(PICKS), data_page_version="2.0", max_rows_per_page=3001,
                       write_batch_size=100, data_page_size=30_000, store_decimal_as_integer=True,
                       column_encoding={name: "DELTA_BINARY_PACKED" for name in COLUMNS})
    else:
        # Blocks of 2048 values, one page.
        import duckdb

        with duckdb.connect() as db:
            db.from_arrow(table).to_view("source")
            db.execute(f"COPY source TO '{path}' (FORMAT PARQUET, PARQUET_VERSION V2, DICTIONARY_SIZE_LIMIT 2)")
    metadata = pq.read_metadata(path)
    for i in range(len(COLUMNS)):
        assert "DELTA_BINARY_PACKED" in metadata.row_group(0).column(i).encodings
    with make_runtime() as runtime, qe.Session(runtime) as session:
        for name, rows in PICKS.items():
            query = session.scan_parquet(path).filter(qe.col(name) == 1).select(*COLUMNS, "text")
            result = pa.table(query.collect())
            assert result["text"].to_pylist() == [f"{i:060d}" for i in sorted(rows)], name
            for column in COLUMNS:
                assert result[column].to_pylist() == [values[column][i] for i in sorted(rows)], (name, column)
