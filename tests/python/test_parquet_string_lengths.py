# SPDX-License-Identifier: MIT
"""OCTET_LENGTH over Parquet strings, which the scan can answer without copying them."""
import os
import statistics

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

ROWS = 1200
LAYOUTS = {
    "dictionary": dict(use_dictionary=["s", "k"]),
    "plain": dict(use_dictionary=False),
    # The dictionary overflows part way through each row group.
    "fallback": dict(use_dictionary=["s", "k"], dictionary_pagesize_limit=512),
    "delta_length": dict(use_dictionary=False, column_encoding={"s": "DELTA_LENGTH_BYTE_ARRAY"}),
    "delta_bytes": dict(use_dictionary=False, column_encoding={"s": "DELTA_BYTE_ARRAY"}),
}


def _strings(nulls):
    # Lengths count bytes, so some values hold characters of two to four bytes.
    values = ["é" * (i % 5) + "😀" * (i % 3) + "x" * (i * 7 % 40) if i % 6 else "" for i in range(ROWS)]
    return [None if nulls and i % 11 == 3 else v for i, v in enumerate(values)]


def _size(value):
    return None if value is None else len(value.encode())


@pytest.fixture(params=[(layout, nulls, version) for layout in LAYOUTS for nulls in (False, True)
                        for version in ("1.0", "2.0")], ids=lambda p: f"{p[0]}-{'nulls' if p[1] else 'full'}-v{p[2][0]}")
def strings(request, tmp_path):
    layout, nulls, version = request.param
    values = _strings(nulls)
    table = pa.table({"s": pa.array(values, pa.string()), "k": pa.array([i % 3 for i in range(ROWS)], pa.int64()),
                      "i": pa.array(range(ROWS), pa.int64()), "u": pa.array([f"tag{i % 14}" for i in range(ROWS)])})
    pq.write_table(table, tmp_path / "t.parquet", row_group_size=500, data_page_size=600, write_batch_size=40,
                   data_page_version=version, **LAYOUTS[layout])
    return values, str(tmp_path / "t.parquet")


@pytest.mark.parametrize("workers", [1, 3])
def test_lengths_of_selected_rows(strings, workers):
    values, path = strings
    rows = list(enumerate(values))
    cases = [
        ("", lambda i, v: True),
        ("WHERE s <> ''", lambda i, v: bool(v)),
        ("WHERE s LIKE '%xxx%' AND i < 900", lambda i, v: v is not None and "xxx" in v and i < 900),
        ("WHERE i % 97 = 5", lambda i, v: i % 97 == 5),
        ("WHERE i >= 480 AND i < 520", lambda i, v: 480 <= i < 520),
        # The scan cannot test this on encoded values, so it decodes them first.
        ("WHERE length(s) > 20", lambda i, v: v is not None and len(v) > 20),
        ("WHERE s LIKE '%xxx%' AND length(s) > 20", lambda i, v: v is not None and "xxx" in v and len(v) > 20),
        ("WHERE i IN (SELECT id FROM few)", lambda i, v: i % 100 == 7),
        ("WHERE i < 0", lambda i, v: False),
        ("WHERE s IS NULL", lambda i, v: v is None),
    ]
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as session:
        session.register("t", path)
        session.register("few", pa.table({"id": pa.array(range(7, ROWS, 100), pa.int64())}))
        for where, keep in cases:
            kept = [(i, v) for i, v in rows if keep(i, v)]
            got = pa.table(session.sql(f"SELECT i, octet_length(s) AS n FROM t {where} ORDER BY i")
                           .collect(max_contexts=workers))
            assert got["i"].to_pylist() == [i for i, _ in kept], where
            assert got["n"].to_pylist() == [_size(v) for _, v in kept], where
            sizes = [_size(v) for _, v in kept if v is not None]
            got = pa.table(session.sql("SELECT count(octet_length(s)), sum(octet_length(s)), min(octet_length(s)), "
                                       "max(octet_length(s)), count(DISTINCT octet_length(s)), avg(octet_length(s)) "
                                       f"FROM t {where}").collect(max_contexts=workers))
            *whole, mean = [c[0].as_py() for c in got.columns]
            assert whole == [len(sizes), sum(sizes) if sizes else None, min(sizes, default=None),
                             max(sizes, default=None), len(set(sizes))], where
            assert mean == (pytest.approx(sum(sizes) / len(sizes)) if sizes else None), where


@pytest.mark.parametrize("workers", [1, 3])
def test_lengths_beside_the_strings_themselves(strings, workers):
    values, path = strings
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as session:
        session.register("t", path)
        def run(sql):
            return pa.table(session.sql(sql).collect(max_contexts=workers)).to_pydict()
        kept = [v for v in values if v]
        got = run("SELECT s, octet_length(s) AS n FROM t WHERE s <> '' ORDER BY i")
        assert got == {"s": kept, "n": [_size(v) for v in kept]}
        # The key needs the text, one aggregate only its length.
        got = run("SELECT s, sum(octet_length(s)) AS n FROM t WHERE s <> '' GROUP BY s ORDER BY s")
        assert got["n"] == [_size(v) * kept.count(v) for v in got["s"]]
        assert sorted(set(kept), key=str.encode) == got["s"]
        got = run("SELECT k, sum(octet_length(s)) AS n, min(s) AS s FROM t WHERE s <> '' GROUP BY k ORDER BY k")
        groups = [[v for i, v in enumerate(values) if v and i % 3 == k] for k in range(3)]
        assert got == {"k": [0, 1, 2], "n": [sum(map(_size, g)) for g in groups],
                       "s": [min(g, key=str.encode) for g in groups]}
        got = run("SELECT k, sum(octet_length(s)) AS n, count(*) AS c FROM t WHERE s <> '' GROUP BY k ORDER BY k")
        assert got == {"k": [0, 1, 2], "n": [sum(map(_size, g)) for g in groups], "c": [len(g) for g in groups]}
        # These read a length together with the text or with another column.
        got = run("SELECT k, list(octet_length(s) ORDER BY s) AS l, arg_max(octet_length(s), s) AS a, "
                  "first(octet_length(s) ORDER BY s DESC) AS f, median(octet_length(s)) AS m, "
                  "covar_pop(octet_length(s), i) FILTER (WHERE s LIKE '%x%') AS c FROM t WHERE s <> '' GROUP BY k ORDER BY k")
        assert got["l"] == [[_size(v) for v in sorted(g, key=str.encode)] for g in groups]
        assert got["a"] == got["f"] == [_size(max(g, key=str.encode)) for g in groups]
        assert got["m"] == [statistics.median(map(_size, g)) for g in groups]
        pairs = [[(_size(v), i) for i, v in enumerate(values) if v and "x" in v and i % 3 == k] for k in range(3)]
        assert got["c"] == [pytest.approx(statistics.covariance(*zip(*p)) * (len(p) - 1) / len(p)) for p in pairs]
        # Only lengths are read here, by aggregates that take one operand and by those that take two.
        got = run("SELECT median(octet_length(s)) AS m, max(octet_length(s)) AS a, "
                  "arg_max(octet_length(s), i) AS l, corr(octet_length(s), octet_length(s)) AS c FROM t WHERE s <> ''")
        assert got == {"m": [statistics.median(map(_size, kept))], "a": [max(map(_size, kept))], "l": [_size(kept[-1])],
                       "c": [pytest.approx(1.0)]}
        longest = sorted(((-_size(v), i) for i, v in enumerate(values) if v))[:5]
        for where in ("s <> ''", "s IS NOT NULL"):
            got = run(f"SELECT i, k FROM t WHERE {where} ORDER BY octet_length(s) DESC, i LIMIT 5")
            assert got["i"] == [i for _, i in longest]
        # The scan searches u after s, and both only for their lengths.
        both = [(v, f"tag{i % 14}") for i, v in enumerate(values) if v and "xx" in v and i % 14 not in (1, 10, 11, 12, 13)]
        got = run("SELECT sum(octet_length(s)) AS s, sum(octet_length(u)) AS u, count(*) AS c FROM t "
                  "WHERE s LIKE '%xx%' AND u NOT LIKE '%1%'")
        assert got == {"s": [sum(_size(v) for v, _ in both)], "u": [sum(len(u) for _, u in both)], "c": [len(both)]}


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("options", [dict(use_dictionary=False), dict(), dict(dictionary_pagesize_limit=512)])
def test_lengths_beside_a_top_k_bound(tmp_path, workers, options):
    # The scan reads the sort key first and skips rows that cannot win, so the
    # length of a kept row must still come from that row.
    n = 2048
    mix = [(i * 1237) % n for i in range(n)]
    table = pa.table({"k": pa.array([None if m % 31 == 0 else m // 5 for m in mix]), "id": pa.array(range(n)),
                      "s": pa.array([None if m % 17 == 0 else "é" * (m % 23) for m in mix]),
                      "u": pa.array([f"u{m % 90}" for m in mix])})
    pq.write_table(table, tmp_path / "t.parquet", row_group_size=256, data_page_size=400, write_batch_size=32, **options)
    filters = ["", "WHERE s <> ''", "WHERE u LIKE '%7%'", "WHERE s LIKE '%é%' AND u NOT LIKE '%3%'",
               "WHERE length(s) > 9", "WHERE k > 9 AND s <> ''"]
    orders = ["k", "k DESC", "k NULLS FIRST", "k, id DESC", "octet_length(s) DESC, id"]
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as session:
        session.register("ref", table)
        session.register("t", str(tmp_path / "t.parquet"))
        for where in filters:
            for order in orders:
                sql = f"SELECT id, octet_length(s) AS n FROM {{t}} {where} ORDER BY {order} LIMIT 9"
                expected = pa.table(session.sql(sql.format(t="ref")).collect(max_contexts=1))
                assert pa.table(session.sql(sql.format(t="t")).collect(max_contexts=workers)).equals(expected), sql


def test_streamed_lengths_and_a_parquet_sink(strings, tmp_path):
    values, path = strings
    out = tmp_path / "out.parquet"
    with make_runtime(cpu_threads=2, io_threads=2) as rt, qe.Session(rt) as session:
        scan = session.scan_parquet(path)
        lengths = scan.select(qe.col("s").byte_length().alias("n"))
        assert pa.table(lengths.stream())["n"].to_pylist() == [_size(v) for v in values]
        lengths = scan.filter(qe.col("s") != "").select(qe.col("s").byte_length().alias("n"))
        kept = [_size(v) for v in values if v]
        assert pa.table(lengths.stream())["n"].to_pylist() == kept
        lengths.write_parquet(str(out))
    assert pq.read_table(out)["n"].to_pylist() == kept


def test_lengths_of_long_repeated_strings_need_little_memory(tmp_path):
    # Three entries of 64 KiB stand for 256 MiB of text, far above the budget.
    texts = [letter * 65536 for letter in "abc"]
    path = tmp_path / "long.parquet"
    table = pa.table({"s": pa.DictionaryArray.from_arrays(pa.array([i % 3 for i in range(4096)], pa.int32()),
                                                          pa.array(texts)), "i": pa.array(range(4096))})
    pq.write_table(table, path, compression="zstd")
    with make_runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt, query_memory_limit="16 MiB") as session:
        session.register("t", str(path))
        for where, rows in (("", 4096), ("WHERE s <> ''", 4096), ("WHERE s LIKE 'b%'", 1365), ("WHERE i >= 96", 4000)):
            got = pa.table(session.sql(f"SELECT sum(octet_length(s)) FROM t {where}").collect())
            assert got[0][0].as_py() == rows * 65536, where
        # A limit takes the rows before their other expressions, and still only the lengths.
        for select, where, first in (("octet_length(s) AS n", "", 0), ("octet_length(s) AS n, i + 1 AS j, CAST(i AS VARCHAR) AS c", "", 0),
                                     ("octet_length(s) AS n, CAST(i AS VARCHAR) AS c", "WHERE i >= 96", 96)):
            got = pa.table(session.sql(f"SELECT {select} FROM t {where} LIMIT 3 OFFSET 5").collect()).to_pydict()
            assert got["n"] == [65536] * 3, select
            if "c" in got:
                assert got["c"] == [str(first + k) for k in (5, 6, 7)], select


def test_delta_lengths_need_no_copy_of_the_text(tmp_path):
    # One page holds 16 MiB of text. The budget fits it once, but not twice.
    path = tmp_path / "delta.parquet"
    table = pa.table({"s": [chr(97 + i % 26) * 4096 for i in range(4096)], "i": range(4096)})
    pq.write_table(table, path, compression="zstd", use_dictionary=False, data_page_size=1 << 30, write_statistics=False,
                   column_encoding={"s": "DELTA_LENGTH_BYTE_ARRAY"})
    with make_runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt, query_memory_limit="24 MiB") as session:
        session.register("t", str(path))
        for where, rows in (("", 4096), ("WHERE s <> ''", 4096), ("WHERE s LIKE 'b%'", 158), ("WHERE i >= 96", 4000)):
            got = pa.table(session.sql(f"SELECT sum(octet_length(s)) FROM t {where}").collect())
            assert got[0][0].as_py() == rows * 4096, where


def test_lengths_across_split_row_groups(tmp_path):
    n = 140_000
    path = tmp_path / "ranges.parquet"
    pq.write_table(pa.table({"s": pa.array(["x" * (i % 13) for i in range(n)]), "i": pa.array(range(n))}), path,
                   row_group_size=n // 2, data_page_size=8192)
    with make_runtime(cpu_threads=8, io_threads=2) as rt, qe.Session(rt) as session:
        session.register("t", str(path))
        result = session.sql("SELECT sum(octet_length(s)) FROM t WHERE i >= 100").collect(max_contexts=8, profile=True)
        assert pa.table(result)[0][0].as_py() == sum(i % 13 for i in range(100, n))
        assert "ParquetScan.RowRange" in {span["name"] for span in result.profile.spans}


@pytest.mark.parametrize("sql", ["SELECT s FROM t", "SELECT sum(octet_length(s)) FROM t",
                                 "SELECT sum(octet_length(s)) FROM t WHERE s <> 'q'",
                                 "SELECT sum(octet_length(s)) FROM t WHERE i > 0"])
@pytest.mark.parametrize("dictionary", [True, False])
@pytest.mark.parametrize("last, error", [(9, "truncated PLAIN string"), (3, "trailing PLAIN string data")])
def test_damaged_lengths_are_rejected_like_damaged_strings(tmp_path, sql, dictionary, last, error):
    path = tmp_path / "damaged.parquet"
    pq.write_table(pa.table({"s": ["alpha", "gamma", "omega"], "i": [1, 2, 3]}), path, compression="NONE",
                   use_dictionary=dictionary, write_statistics=False, store_schema=False)
    data = bytearray(path.read_bytes())
    at = data.index(b"\x05\x00\x00\x00omega")
    data[at] = last
    path.write_bytes(data)
    with make_runtime() as rt, qe.Session(rt) as session:
        session.register("t", str(path))
        with pytest.raises(ValueError, match=error):
            session.sql(sql).collect()
