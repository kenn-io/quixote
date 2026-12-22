# SPDX-License-Identifier: MIT
"""Filters over one string column, which the scan can answer per dictionary entry.

Expected rows come from the same query over an in-memory table, which has no
dictionary, or are written out where an error or a budget is the subject.
"""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

ROWS = 1500
LAYOUTS = {
    "dictionary": dict(),
    # The dictionary overflows part way through each row group.
    "plain_fallback": dict(dictionary_pagesize_limit=300),
    "plain": dict(use_dictionary=False),
    "delta": dict(use_dictionary=False, column_encoding={"s": "DELTA_BYTE_ARRAY", "u": "DELTA_LENGTH_BYTE_ARRAY"}),
}
FILTERS = [
    "substr(s, 3, 2) = '07'",
    "upper(s) LIKE 'K_1%'",
    "length(s) > 5",
    "s || '!' <> 'k-10!'",
    "substr(s, 3) IN ('01', '20', '33') OR s = 'k-é'",
    # Null rows are not in the dictionary, and each of these keeps them.
    "coalesce(s, 'none') = 'none'",
    "s IS NULL",
    "s IS NULL OR s LIKE '%3%'",
    "CASE WHEN s IS NULL THEN true ELSE s > 'k-4' END",
    "NOT (length(s) > 3 AND s IS NOT NULL)",
    # Before and after filters on other columns and on the same one.
    "i > 700 AND substr(s, 3, 1) = '2'",
    "s <> 'k-11' AND substr(s, 4, 1) = '1' AND i % 3 = 0",
    "s LIKE '%1%' AND coalesce(substr(s, 4, 1), '') <> '1'",
    "substr(s, 3, 1) = '1' AND substr(u, 2, 1) = '4'",
    "i IN (3, 40, 900, 901, 1400) AND lower(u) <> 'u3'",
    # A filter over both columns keeps them as text.
    "substr(s, 3, 1) = substr(u, 2, 1)",
    "substr(s, 3, 1) = '2' AND s > u",
    "length(s) < 0",
]


def _table():
    # Row groups differ in their entries, and one value appears only once.
    def key(i):
        if i % 13 == 5:
            return None
        if i == 777:
            return "k-é"
        return "" if i % 50 == 9 else f"k-{(i * 7 + i // 400) % 45:02d}" + "x" * (i % 4 == 0)
    return pa.table({"i": pa.array(range(ROWS)), "s": pa.array([key(i) for i in range(ROWS)]),
                     "u": pa.array([f"u{i % 61}" for i in range(ROWS)])})


@pytest.mark.parametrize("workers", [1, 3])
@pytest.mark.parametrize("version", ["1.0", "2.0"])
@pytest.mark.parametrize("layout", LAYOUTS)
def test_filters_match_a_table(tmp_path, layout, version, workers):
    table = _table()
    pq.write_table(table, tmp_path / "t.parquet", row_group_size=400, data_page_size=200, write_batch_size=30,
                   data_page_version=version, **LAYOUTS[layout])
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as session:
        session.register("ref", table)
        session.register("t", str(tmp_path / "t.parquet"))
        for where in FILTERS:
            for select in ("SELECT i FROM {t} WHERE {w} ORDER BY i", "SELECT i, s, u FROM {t} WHERE {w} ORDER BY i",
                           "SELECT count(*), min(s), sum(octet_length(s)) FROM {t} WHERE {w}",
                           "SELECT s, count(*) AS c FROM {t} WHERE {w} GROUP BY s ORDER BY s NULLS FIRST",
                           "SELECT s, i FROM {t} WHERE {w} ORDER BY i DESC LIMIT 6"):
                sql = select.format(t="{t}", w=where)
                expected = pa.table(session.sql(sql.format(t="ref")).collect(max_contexts=1))
                actual = pa.table(session.sql(sql.format(t="t")).collect(max_contexts=workers))
                assert actual.equals(expected), sql


@pytest.mark.parametrize("workers", [1, 3])
def test_groups_whose_entries_repeat_or_not(tmp_path, workers):
    # The first groups fill part of a dictionary with values used once and then
    # overflow it, so the scan may stop testing entries. Later ones repeat a few.
    rows, group = 36_000, 4000
    texts = [None if i % 11 == 3 else f"{i * 7919 % rows:06d}" if i // group % 6 < 3 else f"{i % 23:06d}"
             for i in range(rows)]
    table = pa.table({"i": pa.array(range(rows)), "s": pa.array(texts)})
    pq.write_table(table, tmp_path / "t.parquet", row_group_size=group, dictionary_pagesize_limit=15_000,
                   data_page_size=4000, write_batch_size=100)
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as session:
        session.register("ref", table)
        session.register("t", str(tmp_path / "t.parquet"))
        for where in ("substr(s, 5, 1) = '1'", "s <> '000012' AND substr(s, 6, 1) IN ('2', '7')",
                      "i % 2 = 0 AND coalesce(substr(s, 6, 1), '2') = '2' AND length(s) IS NULL"):
            sql = "SELECT i, s FROM {} WHERE " + where + " ORDER BY i"
            expected = pa.table(session.sql(sql.format("ref")).collect(max_contexts=1))
            actual = pa.table(session.sql(sql.format("t")).collect(max_contexts=workers))
            assert expected.num_rows and actual.equals(expected), where


@pytest.mark.parametrize("workers", [1, 3])
def test_joins_and_streams(tmp_path, workers):
    table = _table()
    pq.write_table(table, tmp_path / "t.parquet", row_group_size=400)
    kept = [i for i, s in enumerate(table["s"].to_pylist()) if s is not None and s[2:3] == "3"]
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as session:
        session.register("t", str(tmp_path / "t.parquet"))
        session.register("few", pa.table({"id": pa.array(range(0, ROWS, 9))}))
        got = pa.table(session.sql("SELECT i FROM t JOIN few ON i = id WHERE substr(s, 3, 1) = '3' ORDER BY i")
                       .collect(max_contexts=workers))
        assert got["i"].to_pylist() == [i for i in kept if i % 9 == 0]
        scan = session.scan_parquet(str(tmp_path / "t.parquet"))
        assert pa.table(scan.filter(qe.col("s").substr(3, 1) == "3").select("i").stream())["i"].to_pylist() == kept


@pytest.mark.parametrize("encoding", [dict(), dict(use_dictionary=False)])
def test_only_values_of_selected_rows_can_fail(tmp_path, encoding):
    # 'oops' and the null are in the first row group. No number can be read from
    # the one, and the other makes the condition null.
    values = ["12", "7", "oops", "12", None, "7", "30", "12"]
    pq.write_table(pa.table({"s": values, "i": list(range(8))}), tmp_path / "t.parquet", row_group_size=5, **encoding)
    with make_runtime() as rt, qe.Session(rt) as session:
        session.register("t", str(tmp_path / "t.parquet"))
        def ids(where):
            return pa.table(session.sql(f"SELECT i FROM t WHERE {where} ORDER BY i").collect())["i"].to_pylist()
        assert ids("i <> 2 AND CAST(s AS INTEGER) = 12") == [0, 3, 7]
        assert ids("s <> 'oops' AND CAST(s AS INTEGER) < 13") == [0, 1, 3, 5, 7]
        with pytest.raises(ValueError, match="a string cannot be converted"):
            ids("CAST(s AS INTEGER) = 12")
        with pytest.raises(ValueError, match="a string cannot be converted"):
            ids("i > 0 AND CAST(s AS INTEGER) = 12")


def test_long_repeated_strings_need_little_memory(tmp_path):
    # Three entries of 64 KiB stand for 256 MiB of text, far above the budget.
    texts = pa.array([letter * 65536 for letter in "abc"])
    codes = pa.array([i % 3 for i in range(4096)], pa.int32())
    pq.write_table(pa.table({"s": pa.DictionaryArray.from_arrays(codes, texts)}), tmp_path / "t.parquet",
                   compression="zstd")
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt, query_memory_limit="16 MiB") as session:
        session.register("t", str(tmp_path / "t.parquet"))
        got = pa.table(session.sql("SELECT count(*) FROM t WHERE substr(s, 9, 2) = 'bb'").collect())
        assert got[0][0].as_py() == 1365
