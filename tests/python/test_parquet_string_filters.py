# SPDX-License-Identifier: MIT
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


@pytest.mark.parametrize("encoding", ["dictionary", "mixed", "PLAIN", "DELTA_BYTE_ARRAY",
                                      "DELTA_LENGTH_BYTE_ARRAY"])
def test_string_filters_with_and_without_projection(tmp_path, encoding):
    path = tmp_path / "values.parquet"
    # The same IDs name different values in the two row groups.
    values = ["skip", "red", None, "", "red", "Red", "r_d", "ré%d", "résumé",
              "", "Red", "red", "ré%d", None, "r_d", "red", "redder"]
    table = pa.table({"s": values, "id": range(-1, 16)}).slice(1)
    if encoding in ("dictionary", "mixed"):
        options = {"use_dictionary": ["s"], "dictionary_pagesize_limit": 1 if encoding == "mixed" else 1024}
    else:
        options = {"use_dictionary": False, "column_encoding": {"s": encoding}}
    pq.write_table(table, path, row_group_size=8, max_rows_per_page=3, write_batch_size=2,
                   write_statistics=False, compression="zstd", **options)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("items", path)
        for condition, rows in [
            ("s = ''", [2, 8]),
            ("s LIKE '%red%'", [0, 3, 10, 14, 15]),
            ("s NOT LIKE '%red%' AND s <> ''", [4, 5, 6, 7, 9, 11, 13]),
            ("s LIKE 'r_d'", [0, 3, 5, 10, 13, 14]),
            ("s LIKE '%!_%' ESCAPE '!'", [5, 13]),
            ("s ILIKE 'RÉ!%d' ESCAPE '!'", [6, 11]),
            ("s IN ('red', 'ré%d', NULL)", [0, 3, 6, 10, 11, 14]),
            ("s NOT IN ('Red', NULL)", []),
            ("regexp_matches(s, '^r.*d$')", [0, 3, 5, 6, 10, 11, 13, 14]),
        ]:
            query = f"FROM items WHERE {condition}"
            assert pa.table(session.sql(f"SELECT id {query}").collect())[0].to_pylist() == rows
            assert pa.table(session.sql(f"SELECT s, id {query}").collect()).equals(table.take(pa.array(rows, pa.int32())))


@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_dictionary_matches_across_words_and_payload_slices(tmp_path, version):
    path = tmp_path / "words.parquet"
    values = [f"item-{i}" for i in range(66)] + [None, "item-63", "", "item-31", "item-0"]
    table = pa.table({"s": values, "payload": ["x" * 64 + str(i) for i in range(len(values))]})
    pq.write_table(table, path, use_dictionary=["s"], data_page_version=version,
                   write_batch_size=2, data_page_size=128, write_statistics=False)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        scan = session.scan_parquet(path)
        keep = qe.col("s").is_in(["item-0", "item-31", "item-32", "item-63", "item-64", ""])
        expected = table.take([0, 31, 32, 63, 64, 67, 68, 69, 70])
        assert pa.table(scan.filter(keep).collect()).equals(expected)
        assert pa.table(scan.filter(keep).select("payload").collect()).equals(expected.select(["payload"]))


@pytest.mark.parametrize("damage", ["entry", "id"])
def test_dictionary_filter_checks_rejected_values(tmp_path, damage):
    path = tmp_path / "damaged.parquet"
    pq.write_table(pa.table({"s": ["one", "two", "three", "one"]}), path,
                   use_dictionary=True, write_statistics=False, compression="NONE")
    data = bytearray(path.read_bytes())
    if damage == "entry":
        pos = data.index(b"three")
        data[pos - 4:pos] = b"\xff" * 4
        value, error = "absent", "truncated PLAIN string"
    else:
        chunk = pq.read_metadata(path).row_group(0).column(0)
        end = chunk.dictionary_page_offset + chunk.total_compressed_size
        data[end - 2] |= 3 << 4  # ID 3 in a dictionary with three entries.
        # An entry must match, or the scan skips the page and its IDs.
        value, error = "one", "dictionary index out of bounds"
    path.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match=error):
            session.scan_parquet(path).filter(qe.col("s") == value).select(qe.count_rows()).collect()
