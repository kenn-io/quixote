"""Threads that share a row group read its dictionary only where their pages use it."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="Parquet component not selected")

ROWS = 132_000  # Enough for three readers of one row group.


def scan(path, contexts, query):
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        result = query(session.scan_parquet(path)).collect(profile=True, max_contexts=contexts)
        read, = [op["io_bytes"] for op in result.profile.operators if op["name"] == "ParquetScan"]
        return pa.table(result), read


def test_parts_do_not_read_a_dictionary_that_none_of_their_pages_uses(tmp_path):
    path = tmp_path / "data.parquet"
    values = [i * 7919 % ROWS for i in range(ROWS)]
    # The writer gives up the dictionary in the first of the three parts. The index tells the others where to begin.
    pq.write_table(pa.table({"v": values}), path, compression="none", write_page_index=True, max_rows_per_page=2000,
                   dictionary_pagesize_limit=200_000)
    column = pq.ParquetFile(path).metadata.row_group(0).column(0)
    dictionary = column.data_page_offset - column.dictionary_page_offset
    query = lambda source: source.filter(qe.col("v") >= 5)
    whole, once = scan(path, 1, query)
    split, read = scan(path, 4, query)
    assert whole["v"].to_pylist() == split["v"].to_pylist() == [v for v in values if v >= 5]
    assert dictionary > 150_000
    assert read - once < dictionary


def scattered(value):
    """Numbers that no codec makes smaller, so a dictionary of them needs a read of its own."""
    return value * 0x9E3779B97F4A7C15 % 2**62


@pytest.mark.parametrize("compression", ["none", "zstd"])
@pytest.mark.parametrize("index", [False, True])
def test_dictionaries_that_end_in_different_parts(tmp_path, compression, index):
    path = tmp_path / "data.parquet"
    # The writer gives up a dictionary after about 12,500 values of 8 bytes. That is in the first, the second
    # and the third part, and never for the last column.
    table = pa.table({"first": [scattered(i) for i in range(ROWS)], "second": [scattered(i // 5) for i in range(ROWS)],
                      "third": [scattered(i // 8) for i in range(ROWS)], "all": [scattered(i % 9000) for i in range(ROWS)],
                      "text": [None if i % 5 == 0 else f"{scattered(i // 8):x}" for i in range(ROWS)], "row": range(ROWS)})
    pq.write_table(table, path, compression=compression, write_page_index=index, dictionary_pagesize_limit=100_000)
    query = lambda source: source.filter(qe.col("row") % 7 != 3)
    whole, _ = scan(path, 1, query)
    split, _ = scan(path, 4, query)
    assert split.equals(whole)
    assert split.to_pylist() == [row for row in table.to_pylist() if row["row"] % 7 != 3]
