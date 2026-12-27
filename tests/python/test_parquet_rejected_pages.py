# SPDX-License-Identifier: MIT
"""Data pages that the scan skips because no dictionary entry passes the filter."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


def _pruned(session, sql):
    result = session.sql(sql).collect(max_contexts=1, profile=True)
    scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
    return pa.table(result).num_rows, scan["pages_pruned"], scan["pages_total"]


@pytest.mark.parametrize("version", ["1.0", "2.0"])
def test_which_pages_are_skipped(tmp_path, version):
    # Two row groups of four pages for each column. Only the second holds a 5.
    n = [0, 9, None, 0] * 16 + [0, 9, 9, 0] * 15 + [0, 5, None, 9]
    table = pa.table({"n": pa.array(n), "s": pa.array([None if v is None else f"s{v}" for v in n]), "i": pa.array(range(128))})
    path = str(tmp_path / "t.parquet")
    pq.write_table(table, path, row_group_size=64, max_rows_per_page=16, write_batch_size=16, data_page_version=version,
                   use_dictionary=["n", "s"])
    with make_runtime() as rt, qe.Session(rt) as session:
        session.register("t", path)
        assert _pruned(session, "SELECT n FROM t WHERE n = 5") == (1, 4, 8)
        assert _pruned(session, "SELECT s FROM t WHERE s = 's5'") == (1, 4, 8)
        assert _pruned(session, "SELECT n FROM t WHERE n = 4") == (0, 8, 8)
        assert _pruned(session, "SELECT n FROM t WHERE n * 2 + 1 = 11") == (1, 4, 8)
        # Null rows pass, or an entry does.
        assert _pruned(session, "SELECT n FROM t WHERE coalesce(n, 5) = 5") == (18, 0, 8)
        assert _pruned(session, "SELECT n FROM t WHERE n = 0")[1] == 0


@pytest.mark.parametrize("index", [True, False])
def test_other_filter_columns_skip_the_same_rows(tmp_path, index):
    # Two row groups of four pages for each column. No n is 4, and every m is 1. With
    # statistics for the other columns, the scan would not read them at all.
    table = pa.table({"m": [1] * 128, "n": [3, 5] * 64, "i": range(128)})
    path = str(tmp_path / "t.parquet")
    pq.write_table(table, path, row_group_size=64, max_rows_per_page=16, write_batch_size=16, use_dictionary=["m", "n"],
                   write_page_index=index, write_statistics=["n"])
    with make_runtime() as rt, qe.Session(rt) as session:
        session.register("t", path)
        # Only the first page of the other column is loaded before n is known to reject.
        for other in ("i >= 0", "m = 1"):
            assert _pruned(session, f"SELECT n FROM t WHERE {other} AND n = 4") == (0, 15, 16)


def test_a_large_page_is_skipped_in_batches(tmp_path):
    # a needs eight bits a row and b one, so one page of b spans two of a. Skipping
    # all rows of the first at once would need more memory than the query has.
    rows = 2_000_000
    many, twos = pa.array([i % 200 for i in range(rows)], pa.int32()), [2] * rows
    twos[5::100_000] = [None] * len(twos[5::100_000])
    path = str(tmp_path / "t.parquet")
    pq.write_table(pa.table({"a": many, "b": pa.array(twos, pa.int32())}), path, compression="NONE", row_group_size=rows,
                   data_page_size=1_300_000, max_rows_per_page=rows, write_statistics=False)
    with make_runtime() as rt, qe.Session(rt, query_memory_limit="2 MiB") as session:
        session.register("t", path)
        assert _pruned(session, "SELECT a FROM t WHERE a = 999") == (0, 2, 2)
        assert _pruned(session, "SELECT b FROM t WHERE b = 999") == (0, 1, 1)
        for where, count in (("a = 999 AND b > 0", 0), ("a = 1 AND b > 0", rows // 200)):
            result = session.sql(f"SELECT count(*) FROM t WHERE {where}").collect(max_contexts=1)
            assert pa.table(result)[0][0].as_py() == count, where


@pytest.mark.parametrize("values", [[3, 5, 8] * 4, ["s3", "s5", "s8"] * 4, [3.5, 5.5, 8.5] * 4])
def test_a_damaged_dictionary_cannot_hide_a_row(tmp_path, values):
    # The last entry is the one that matches. Each damage loses it, so the scan
    # must report the file and not find that no entry matches.
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"v": values}), path, compression="NONE", write_statistics=False)
    chunk = pq.read_metadata(path).row_group(0).column(0)
    good = path.read_bytes()
    header = chunk.dictionary_page_offset
    # The Thrift header holds the page type, two sizes and then the entry count.
    count = good.index(b"\x4c\x15\x06", header) + 2
    assert good[header:header + 2] == b"\x15\x04"
    literal = f"'{values[2]}'" if isinstance(values[2], str) else values[2]
    with make_runtime() as rt, qe.Session(rt) as session:
        def rows(at, byte):
            path.write_bytes(good[:at] + bytes([byte]) + good[at + 1:])
            session.register("t", str(path))
            return pa.table(session.sql(f"SELECT count(*) FROM t WHERE v = {literal}").collect())[0][0].as_py()
        assert rows(0, good[0]) == 4
        for at, byte in ((count, 4), (count, 0), (header + 1, 2)):  # Two entries, none, and no dictionary page.
            with pytest.raises(ValueError):
                rows(at, byte)


@pytest.mark.parametrize("workers", [1, 3])
def test_unusual_dictionaries(tmp_path, workers):
    nan = float("nan")
    # Row groups of eight: special values, only nulls, only NaN, ordinary values.
    floats = [nan, -0.0, 1.5, None] * 2 + [None] * 8 + [nan] * 8 + [2.5, -1.0] * 4
    table = pa.table({"f": pa.array(floats), "g": pa.array(floats, pa.float32()), "i": range(32)})
    path = str(tmp_path / "t.parquet")
    pq.write_table(table, path, row_group_size=8, write_statistics=False)
    with make_runtime(cpu_threads=workers) as rt, qe.Session(rt) as session:
        session.register("ref", table)
        session.register("t", path)
        session.register("few", pa.table({"id": [2, 9, 18, 24, 26]}))
        for c in "fg":
            for where in (f"{c} = 0", f"{c} = CAST('NaN' AS DOUBLE)", f"{c} > 1000", f"{c} < -0.5", f"{c} <> 1.5",
                          f"{c} IN (0, 2.5)", f"NOT ({c} >= 2)", f"{c} IS NULL", f"{c} = 7"):
                for sql in (f"SELECT i, {c} IS NULL AS n FROM {{t}} WHERE {where} ORDER BY i",
                            f"SELECT i FROM {{t}} JOIN few ON i = id WHERE {where} ORDER BY i",
                            f"SELECT a.i FROM {{t}} a JOIN {{t}} b ON a.i = b.i WHERE a.{where.replace('NOT (', '').replace(')', '') if 'NOT (' in where else where} ORDER BY a.i"):
                    expected = pa.table(session.sql(sql.format(t="ref")).collect(max_contexts=1))
                    assert pa.table(session.sql(sql.format(t="t")).collect(max_contexts=workers)).equals(expected), sql


@pytest.mark.parametrize("dictionary", [True, False])
def test_an_entry_that_no_selected_row_uses_cannot_fail(tmp_path, dictionary):
    # 1000 does not fit a TINYINT. A null row and one group without it follow.
    path = str(tmp_path / "t.parquet")
    pq.write_table(pa.table({"i": range(8), "n": pa.array([1000, 2, 3, 2, None, 2, 2, 3])}), path, row_group_size=5,
                   use_dictionary=dictionary)
    with make_runtime() as rt, qe.Session(rt) as session:
        session.register("t", path)
        def ids(where):
            return pa.table(session.sql(f"SELECT i FROM t WHERE {where} ORDER BY i").collect())["i"].to_pylist()
        assert ids("i <> 0 AND CAST(n AS TINYINT) = 3") == [2, 7]
        assert ids("i <> 0 AND CAST(n AS TINYINT) = 4") == []
        with pytest.raises(ValueError):
            ids("CAST(n AS TINYINT) = 4")


def test_an_entry_that_is_absent_drops_the_rows_that_fail(tmp_path):
    # The cast fails for the rows with k = 1 and s = 'a'.
    path = str(tmp_path / "t.parquet")
    pq.write_table(pa.table({"n": [1000, 2] * 40, "k": [1, 9] * 40, "s": ["a", "z"] * 40}), path)
    with make_runtime() as rt, qe.Session(rt) as session:
        session.register("t", path)
        for absent in ("k = 5", "s = 'm'"):
            assert pa.table(session.sql(f"SELECT n FROM t WHERE {absent} AND CAST(n AS TINYINT) = 2").collect()).num_rows == 0
            assert pa.table(session.sql(f"SELECT n FROM t WHERE CAST(n AS TINYINT) = 2 AND {absent}").collect()).num_rows == 0
        for present in ("k = 1", "s = 'a'"):
            with pytest.raises(ValueError):
                session.sql(f"SELECT n FROM t WHERE CAST(n AS TINYINT) = 2 AND {present}").collect()


@pytest.mark.parametrize("nullable", [True, False])
def test_a_null_that_no_row_holds_cannot_fail(tmp_path, nullable):
    # For null, the first condition asks for more text than an offset can address.
    schema = pa.schema([pa.field("n", pa.int32(), nullable=nullable)])
    path = str(tmp_path / "t.parquet")
    pq.write_table(pa.table({"n": [3, 4] * 50}, schema=schema), path)
    with make_runtime() as rt, qe.Session(rt, query_memory_limit="64 MiB") as session:
        session.register("t", path)
        for where, rows in (("length(repeat('x', coalesce(n, 2000000000))) = 3", 50),
                            ("length(repeat('x', coalesce(n, 2000000000))) = 5", 0), ("n = 3", 50), ("n = 5", 0)):
            assert _pruned(session, f"SELECT n FROM t WHERE {where}")[0] == rows, where
        # Only a column without nulls can go by its entries when null fails.
        assert _pruned(session, "SELECT n FROM t WHERE length(repeat('x', coalesce(n, 2000000000))) = 5") == (0, not nullable, 1)


@pytest.mark.parametrize("compression", ["NONE", "zstd"])
def test_split_row_groups_and_streams(tmp_path, compression):
    # The pages of v take several decoding steps when they are compressed.
    rows = 200_000
    table = pa.table({"k": pa.array([i // 50_000 * 100 + i % 50 for i in range(rows)]), "i": pa.array(range(rows)),
                      "v": pa.array([i * 7919 % 1_000_003 for i in range(rows)])})
    path = str(tmp_path / "t.parquet")
    pq.write_table(table, path, row_group_size=rows // 2, data_page_size=400_000, max_rows_per_page=rows, use_dictionary=["k"],
                   compression=compression)
    with make_runtime(cpu_threads=8, io_threads=2) as rt, qe.Session(rt) as session:
        session.register("t", path)
        for key in (7, 57, 107, 160, 349):
            expected = [i for i in range(rows) if i // 50_000 * 100 + i % 50 == key]
            got = pa.table(session.sql(f"SELECT i FROM t WHERE k = {key} ORDER BY i").collect(max_contexts=8))
            assert got["i"].to_pylist() == expected
            got = pa.table(session.sql(f"SELECT i FROM t WHERE v >= 500000 AND k = {key} ORDER BY i").collect(max_contexts=2))
            assert got["i"].to_pylist() == [i for i in expected if i * 7919 % 1_000_003 >= 500_000]
            scan = session.scan_parquet(path)
            assert pa.table(scan.filter(qe.col("k") == key).select("i").stream())["i"].to_pylist() == expected
