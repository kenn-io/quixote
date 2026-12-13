import os
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("indexed", [False, True])
def test_deferred_search_skips_rejected_pages(tmp_path, version, indexed):
    path = tmp_path / "pages.parquet"
    # Two rows per page. The first, middle and last pages have no candidates.
    # NOT LIKE eliminates the first candidate page before payload decoding.
    table = pa.table({"title": ["-", "hi", "t", "hit", "", None, "hit", "hit", "-", "-"],
                      "url": ["a" * 64, "b", "c", "blocked" * 10, "e" * 64, "f", "ok" * 32, None, "i" * 64, "j"],
                      "phrase": ["keep"] * 10, "id": range(10), "payload": ["long value" * 30] * 10})
    pq.write_table(table, path, write_statistics=False, use_dictionary=False,
                   write_page_index=indexed, compression="zstd", data_page_version=version,
                   max_rows_per_page=2, write_batch_size=2)
    # Damage only compressed bodies. Headers still declare valid ranges.
    data = bytearray(path.read_bytes())
    group = pq.read_metadata(path).row_group(0)
    for column, rejected in [(1, [0, 2, 4]), (4, [1])]:
        chunk = group.column(column)
        start = chunk.data_page_offset
        body = data[start:start + chunk.total_compressed_size]
        frames = [start + m.start() for m in re.finditer(re.escape(b"\x28\xb5\x2f\xfd"), body)]
        assert len(frames) == 5
        for page in rejected:
            data[frames[page]] = 0
    path.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime, query_memory_limit="2 MiB") as session:
        scan = session.scan_parquet(path)
        for column in ["url", "payload"]:
            with pytest.raises(ValueError):
                scan.select(column).collect()
        title, url = qe.col("title"), qe.col("url")
        keep = ~url.like("%blocked%") & title.like("%hit%")
        result = scan.filter(keep).collect(profile=True)
        assert pa.table(result).equals(table.take([6]))
        op = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
        assert op["pages_pruned"] >= 2
        session.register("pages", scan)
        sql = "SELECT id FROM pages WHERE title LIKE '%hit%' AND url NOT LIKE '%blocked%' AND phrase <> ''"
        assert pa.table(session.sql(sql).collect())["id"].to_pylist() == [6]
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


def test_excluded_page_still_checks_header_length(tmp_path):
    path = tmp_path / "size.parquet"
    pq.write_table(pa.table({"title": ["-", "-", "hit"], "url": ["a", "b", "c"]}), path,
                   compression="NONE", use_dictionary=False, write_statistics=False,
                   max_rows_per_page=2, write_batch_size=2)
    offset = pq.read_metadata(path).row_group(0).column(1).data_page_offset
    data = bytearray(path.read_bytes())
    # Three one-byte compact I32 fields start this V1 header. Set the
    # compressed size to zigzag -1 on the page before the first candidate.
    data[offset + 5] = 1
    path.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        keep = qe.col("title").contains("hit") & ~qe.col("url").contains("blocked")
        with pytest.raises(ValueError, match="negative Parquet page size"):
            session.scan_parquet(path).filter(keep).collect()


@pytest.mark.parametrize("encoding", ["PLAIN", "dictionary", "DELTA_BYTE_ARRAY", "DELTA_LENGTH_BYTE_ARRAY"])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_search_conjunction_across_encodings(tmp_path, encoding, version):
    path = tmp_path / "strings.parquet"
    table = pa.table({"title": ["hit", "hit", None, "hit", "hit", "", "hit", "hit", "hit", "hit"],
                      "phrase": ["p", "q", "r", "", None, "s", "t", "u", "v", "w"],
                      "url": ["blo", "ck", "x", "y", "z", "", None, "block", "open", "last"],
                      "payload": ["p" * 60 + str(i) for i in range(10)]})
    options = ({"use_dictionary": ["title", "phrase", "url"], "dictionary_pagesize_limit": 1}
               if encoding == "dictionary" else
               {"use_dictionary": False, "column_encoding": {"title": encoding, "url": encoding}})
    pq.write_table(table, path, write_statistics=False, compression="zstd",
                   write_batch_size=1, data_page_size=48, data_page_version=version, **options)
    with make_runtime() as runtime, qe.Session(runtime, query_memory_limit="2 MiB") as session:
        scan = session.scan_parquet(path)
        positive = qe.col("title").like("%hit%")
        negative = ~qe.col("url").like("%block%")
        phrase = qe.col("phrase") != ""
        for keep in [negative & positive & phrase, positive & phrase & negative]:
            query = scan.filter(keep)
            assert pa.table(query.collect()).equals(table.take([0, 1, 8, 9]))
            assert pa.table(query.select("payload").collect()).equals(table.take([0, 1, 8, 9]).select(["payload"]))

        with qe.Session(runtime, query_memory_limit="32 KiB") as small:
            with pytest.raises(qe.ResourceLimitError):
                small.scan_parquet(path).filter(positive & negative).collect()
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("dictionary", [False, ["title"], ["url"]])
def test_late_search_across_payload_slices(tmp_path, dictionary):
    path = tmp_path / "slices.parquet"
    # Each filter has different page boundaries. The short payload pages
    # split the selection again before the scan returns the matching strings.
    rows = range(559)
    table = pa.table({
        "title": ["hit" if i % 3 else "-" for i in rows],
        "url": [None if i % 13 == 0 else ("blocked" if i % 7 == 0 else f"open/{i}") for i in rows],
        "payload": [f"{i}-" + "p" * 150 for i in rows],
    })
    pq.write_table(table, path, row_group_size=259, write_batch_size=11, data_page_size=1024,
                   compression="zstd", use_dictionary=dictionary, write_page_index=True)
    expected = table.take([i for i in rows if i % 3 and i % 7 and i % 13])
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        keep = ~qe.col("url").like("%block%ed%") & qe.col("title").contains("hit")
        query = session.scan_parquet(path).filter(keep)
        assert pa.table(query.collect()).equals(expected)
        assert pa.table(query.select("url", "title").collect()).equals(expected.select(["url", "title"]))


@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("titles", [["hit", "-", "-", "hit"], ["x" * 300, "y" * 300, "hit", "hit"],
                                      ["hit" * 100, "-", "-", "-"]])
def test_deferred_search_validates_rejected_lanes(tmp_path, dictionary, titles):
    path = tmp_path / "broken.parquet"
    # The longer titles split the filter before the damaged row. A partial
    # skip within the URL page still has to validate the dictionary IDs.
    pq.write_table(pa.table({"title": titles, "url": ["a", "damaged", "c", "a"]}),
                   path, compression="NONE", use_dictionary=["url"] if dictionary else False,
                   write_batch_size=1, data_page_size=256, write_statistics=False)
    data = bytearray(path.read_bytes())
    if dictionary:
        # The last two bytes hold the bit-packed, two-bit dictionary IDs.
        chunk = pq.read_metadata(path).row_group(0).column(1)
        end = chunk.dictionary_page_offset + chunk.total_compressed_size
        data[end - 2] |= 3 << 2
        error = "dictionary index out of bounds"
    else:
        pos = data.index(b"damaged")
        data[pos - 4:pos] = b"\xff" * 4
        error = "truncated PLAIN string"
    path.write_bytes(data)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        keep = qe.col("title").contains("hit") & ~qe.col("url").contains("blocked")
        with pytest.raises(ValueError, match=error):
            session.scan_parquet(path).filter(keep).select("title").collect()


@pytest.mark.parametrize("t", [pa.int8(), pa.int16()])
@pytest.mark.parametrize("dictionary", [True, False])
def test_signed_flags_after_range(tmp_path, t, dictionary):
    path = tmp_path / "flags.parquet"
    table = pa.table({"id": pa.array(range(9), pa.int32()),
                      "flag": pa.array([0, -1, None, -1, 0, 1, None, -1, 1], t)})
    pq.write_table(table, path, use_dictionary=dictionary, max_rows_per_page=3, write_statistics=False)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("flags", session.scan_parquet(path))
        for condition, rows in [("id >= 2 AND flag = -1", [3, 7]), ("0 <> flag", [1, 3, 5, 7, 8]),
                                ("flag = 65535", []), ("flag <> 65535", [0, 1, 3, 4, 5, 7, 8])]:
            result = session.sql(f"SELECT id FROM flags WHERE {condition}").collect()
            assert pa.table(result)["id"].to_pylist() == rows
