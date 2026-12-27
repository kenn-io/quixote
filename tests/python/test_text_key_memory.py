# SPDX-License-Identifier: MIT
"""PyArrow gives up the dictionary of a column when it gets too large, so later pages hold plain text. A grouping by such a
column has to count the memory for both. tests/native/long_text_groups_test.cc has the files of our own writer."""
from collections import Counter

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

pq = pytest.importorskip("pyarrow.parquet")
ROWS = 60_000


def test_a_column_that_starts_with_a_dictionary(tmp_path):
    texts = [f"{i % 50:03}" * 40 if i < ROWS // 2 else f"{i % 5000:04}" * 30 for i in range(ROWS)]
    pq.write_table(pa.table({"s": texts}), tmp_path / "t", row_group_size=ROWS, dictionary_pagesize_limit=20_000, store_schema=False)
    assert {"PLAIN", "RLE_DICTIONARY"} <= set(pq.read_metadata(tmp_path / "t").row_group(0).column(0).encodings)
    for threads, kib, spill in [(1, 4_200, False), (3, 4_200, False), (1, 1_900, True), (3, 1_800, True)]:
        options = {"spill_directory": str(tmp_path)} if spill else {}
        with make_runtime(cpu_threads=threads, **options) as runtime, qe.Session(runtime, query_memory_limit=kib * 1024) as session:
            query = session.scan_parquet(str(tmp_path / "t")).group_by("s").agg(qe.count_rows().alias("c"))
            out = pa.table(query.collect()).to_pydict()
        assert len(out["s"]) == len(set(texts)) and dict(zip(out["s"], out["c"])) == Counter(texts), (threads, spill)
