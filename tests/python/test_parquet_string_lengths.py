# SPDX-License-Identifier: MIT
"""OCTET_LENGTH over Parquet strings, which the scan can answer without copying them."""
import os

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
                      "i": pa.array(range(ROWS), pa.int64())})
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
        ("WHERE s IS NULL", lambda i, v: v is None),
    ]
    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as session:
        session.register("t", path)
        for where, keep in cases:
            kept = [(i, v) for i, v in rows if keep(i, v)]
            got = pa.table(session.sql(f"SELECT i, octet_length(s) AS n FROM t {where} ORDER BY i")
                           .collect(max_contexts=workers))
            assert got["i"].to_pylist() == [i for i, _ in kept], where
            assert got["n"].to_pylist() == [_size(v) for _, v in kept], where
            sizes = [_size(v) for _, v in kept if v is not None]
            got = pa.table(session.sql(f"SELECT count(octet_length(s)), sum(octet_length(s)), max(octet_length(s)) "
                                       f"FROM t {where}").collect(max_contexts=workers))
            assert [c[0].as_py() for c in got.columns] == [len(sizes), sum(sizes) if sizes else None,
                                                           max(sizes, default=None)], where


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
        longest = sorted(((-_size(v), i) for i, v in enumerate(values) if v is not None))[:5]
        got = run("SELECT i, k FROM t WHERE s IS NOT NULL ORDER BY octet_length(s) DESC, i LIMIT 5")
        assert got["i"] == [i for _, i in longest]


def test_streamed_lengths_and_a_parquet_sink(strings, tmp_path):
    values, path = strings
    out = tmp_path / "out.parquet"
    with make_runtime(cpu_threads=2, io_threads=2) as rt, qe.Session(rt) as session:
        lengths = session.scan_parquet(path).select(qe.col("s").byte_length().alias("n"))
        assert pa.table(lengths.stream())["n"].to_pylist() == [_size(v) for v in values]
        lengths.sink_parquet(str(out))
    assert pq.read_table(out)["n"].to_pylist() == [_size(v) for v in values]
