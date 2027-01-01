"""Two-way DuckDB/PyArrow interoperability and Python/SQL COPY tests for Parquet Bloom filter writing."""
import os
import random

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")


def _op(profile, name):
    matches = [op for op in profile.to_dict()["operators"] if op["name"] == name]
    assert len(matches) == 1, f"expected 1 {name}, got {matches}"
    return matches[0]


def test_issue_1212_example_and_duckdb_pyarrow_interop(tmp_path):
    """Issue #1212 reproducible example: 100k rows, 1k Int64 keys; DuckDB/PyArrow/Quixote all read and prune."""
    out = tmp_path / "out.parquet"
    with qe.Session() as s:
        s.sql("SELECT (range % 1000) * 2 AS k, range AS other FROM range(0, 100000)").write_parquet(
            out,
            overwrite=True,
            compression="uncompressed",
            bloom_filter_columns=["k"],
            bloom_filter_false_positive_ratio=0.01,
        )

    con = duckdb.connect()
    meta = con.execute(
        f"SELECT path_in_schema, bloom_filter_offset, bloom_filter_length FROM parquet_metadata('{out}')"
    ).fetchall()
    assert len(meta) == 2
    assert meta[0][0] == "k" and meta[0][1] is not None and meta[0][2] == 2064
    assert meta[1][0] == "other" and meta[1][1] is None and meta[1][2] is None

    # DuckDB parquet_bloom_probe: bloom_filter_excludes must be False for every present key, True for almost all absent odd keys.
    for v in (0, 2, 100, 998, 1998):
        assert con.execute(
            f"SELECT bloom_filter_excludes FROM parquet_bloom_probe('{out}', 'k', {v}::BIGINT)"
        ).fetchall() == [(False,)]
    absent_hits = sum(
        not con.execute(
            f"SELECT bloom_filter_excludes FROM parquet_bloom_probe('{out}', 'k', {v}::BIGINT)"
        ).fetchone()[0]
        for v in range(1, 400, 2)
    )
    assert absent_hits < 5

    # PyArrow round-trip reads exact data.
    tbl = pq.read_table(out)
    assert tbl.num_rows == 100000
    assert tbl["k"][0].as_py() == 0 and tbl["k"][999].as_py() == 1998

    # Quixote's own reader prunes on absent odd key and finds present key.
    with qe.Session() as s:
        s.register("t", s.scan_parquet(out))
        r_miss = s.sql("SELECT count(*) FROM t WHERE k = 1001").collect(profile=True)
        assert r_miss.to_arrow().column(0).to_pylist() == [0]
        assert _op(r_miss.profile, "ParquetScan")["bloom_filter_row_groups_pruned"] == 1
        r_hit = s.sql("SELECT count(*) FROM t WHERE k = 1000").collect()
        assert r_hit.to_arrow().column(0).to_pylist() == [100]


def test_all_supported_types_duckdb_bloom_probe_and_two_way_roundtrip(tmp_path):
    """All 8 integer widths, string/large_string, binary/large_binary verified with DuckDB parquet_bloom_probe and Quixote."""
    n = 8192
    rg = 4096
    i8 = [-128 if i == 0 else (127 if i == 1 else (i % 60) * 2 - 60) for i in range(n)]
    i16 = [-32768 if i == 0 else (32767 if i == 1 else (i % 200) * 2 - 200) for i in range(n)]
    i32 = [-(1 << 31) if i == 0 else ((1 << 31) - 1 if i == 1 else (i % 500) * 2) for i in range(n)]
    i64 = [-(1 << 63) if i == 0 else ((1 << 63) - 1 if i == 1 else (i % 500) * 2) for i in range(n)]
    u8 = [0 if i == 0 else (255 if i == 1 else (i % 100) * 2) for i in range(n)]
    u16 = [0 if i == 0 else (65535 if i == 1 else (i % 500) * 2) for i in range(n)]
    u32 = [0 if i == 0 else ((1 << 32) - 1 if i == 1 else (i % 500) * 2) for i in range(n)]
    u64 = [0 if i == 0 else ((1 << 64) - 1 if i == 1 else (i % 500) * 2) for i in range(n)]
    s = ["" if i == 0 else (None if i == 1 else f"str_{(i % 500) * 2}") for i in range(n)]
    ls = ["" if i == 0 else f"lstr_{(i % 500) * 2}" for i in range(n)]
    b = [b"" if i == 0 else (b"a\x00b" if i == 1 else f"bin_{(i % 500) * 2}".encode()) for i in range(n)]
    lb = [b"" if i == 0 else (b"x\x00y" if i == 1 else f"lbin_{(i % 500) * 2}".encode()) for i in range(n)]

    tbl = pa.table({
        "i8": pa.array(i8, type=pa.int8()),
        "i16": pa.array(i16, type=pa.int16()),
        "i32": pa.array(i32, type=pa.int32()),
        "i64": pa.array(i64, type=pa.int64()),
        "u8": pa.array(u8, type=pa.uint8()),
        "u16": pa.array(u16, type=pa.uint16()),
        "u32": pa.array(u32, type=pa.uint32()),
        "u64": pa.array(u64, type=pa.uint64()),
        "s": pa.array(s, type=pa.string()),
        "ls": pa.array(ls, type=pa.large_string()),
        "b": pa.array(b, type=pa.binary()),
        "lb": pa.array(lb, type=pa.large_binary()),
        "unselected": pa.array(list(range(n)), type=pa.int64()),
    })
    bloom_cols = ["i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "s", "ls", "b", "lb"]
    out = tmp_path / "all_types.parquet"
    with qe.Session() as sess:
        # Slice input across two batches so validity/value offsets start mid-byte.
        sess.from_arrow(pa.concat_tables([tbl.slice(0, 333), tbl.slice(333)])).sink_parquet(
            out,
            overwrite=True,
            compression="uncompressed",
            row_group_rows=rg,
            page_rows=1024,
            bloom_filter_columns=bloom_cols,
            bloom_filter_false_positive_ratio=0.001,
        )

    assert pq.read_table(out).cast(tbl.schema).equals(tbl)

    con = duckdb.connect()
    meta = con.execute(
        f"SELECT row_group_id, path_in_schema, bloom_filter_offset FROM parquet_metadata('{out}')"
    ).fetchall()
    for _rg, col, off in meta:
        if col == "unselected":
            assert off is None
        else:
            assert off is not None, col

    # DuckDB parquet_bloom_probe checks every edge value in RG0 specifically (and repeated values in BOTH RG0 & RG1).
    probes_rg0 = [
        ("i8", "(-128)::TINYINT"), ("i8", "127::TINYINT"),
        ("i16", "(-32768)::SMALLINT"), ("i16", "32767::SMALLINT"),
        ("i32", "(-2147483648)::INTEGER"), ("i32", "2147483647::INTEGER"),
        ("i64", "(-9223372036854775808)::BIGINT"), ("i64", "9223372036854775807::BIGINT"),
        ("u8", "0::UTINYINT"), ("u8", "255::UTINYINT"),
        ("u16", "0::USMALLINT"), ("u16", "65535::USMALLINT"),
        ("u32", "0::UINTEGER"), ("u32", "4294967295::UINTEGER"),
        ("u64", "0::UBIGINT"), ("u64", "18446744073709551615::UBIGINT"),
        ("s", "''::VARCHAR"), ("ls", "''::VARCHAR"),
        ("b", "''::BLOB"), ("b", "'a\\x00b'::BLOB"),
        ("lb", "''::BLOB"), ("lb", "'x\\x00y'::BLOB"),
    ]
    for col, expr in probes_rg0:
        excludes = [r[0] for r in con.execute(
            f"SELECT bloom_filter_excludes FROM parquet_bloom_probe('{out}', '{col}', {expr}) ORDER BY row_group_id"
        ).fetchall()]
        assert excludes[0] is False, f"RG0 present value {col}={expr} excluded: {excludes}"
    probes_both_rgs = [
        ("i8", "20::TINYINT"), ("i16", "100::SMALLINT"), ("i32", "100::INTEGER"), ("i64", "100::BIGINT"),
        ("u8", "20::UTINYINT"), ("u16", "100::USMALLINT"), ("u32", "100::UINTEGER"), ("u64", "100::UBIGINT"),
        ("s", "'str_100'::VARCHAR"), ("ls", "'lstr_100'::VARCHAR"),
        ("b", "'bin_100'::BLOB"), ("lb", "'lbin_100'::BLOB"),
    ]
    for col, expr in probes_both_rgs:
        excludes = [r[0] for r in con.execute(
            f"SELECT bloom_filter_excludes FROM parquet_bloom_probe('{out}', '{col}', {expr}) ORDER BY row_group_id"
        ).fetchall()]
        assert excludes == [False, False], f"present value {col}={expr} excluded in a row group: {excludes}"

    probes_absent = [
        ("i8", "5::TINYINT"), ("i16", "101::SMALLINT"), ("i32", "501::INTEGER"), ("i64", "501::BIGINT"),
        ("u8", "5::UTINYINT"), ("u16", "501::USMALLINT"), ("u32", "501::UINTEGER"), ("u64", "501::UBIGINT"),
        ("s", "'str_501'::VARCHAR"), ("ls", "'lstr_501'::VARCHAR"),
        ("b", "'bin_501'::BLOB"), ("lb", "'lbin_501'::BLOB"),
    ]
    for col, expr in probes_absent:
        excludes = [r[0] for r in con.execute(
            f"SELECT bloom_filter_excludes FROM parquet_bloom_probe('{out}', '{col}', {expr})"
        ).fetchall()]
        assert excludes == [True, True], f"unexpected false positive on {col}={expr}: {excludes}"

    # Two-way check: DuckDB file -> Quixote rewrite with Bloom -> DuckDB + PyArrow + Quixote all prune & match.
    ddb_in = tmp_path / "ddb_in.parquet"
    qx_out = tmp_path / "qx_out.parquet"
    con.execute(
        f"COPY (SELECT (i % 1000) * 2 AS k, 'x_' || CAST(i % 500 AS VARCHAR) AS s FROM range(32768) t(i)) "
        f"TO '{ddb_in}' (FORMAT PARQUET, BLOOM_FILTER_FALSE_POSITIVE_RATIO 0.01)"
    )
    with qe.Session() as sess:
        sess.scan_parquet(ddb_in).write_parquet(
            qx_out, overwrite=True, compression="uncompressed", row_group_rows=16384, bloom_filter_columns=["k", "s"]
        )
        sess.register("q", sess.scan_parquet(qx_out))
        r = sess.sql("SELECT count(*) FROM q WHERE k = 1001").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [0]
        assert _op(r.profile, "ParquetScan")["bloom_filter_row_groups_pruned"] == 2
    assert con.execute(f"SELECT count(*) FROM '{qx_out}' WHERE k = 1001").fetchone() == (0,)
    assert con.execute(f"SELECT count(*) FROM '{qx_out}' WHERE k = 1000").fetchone() == (33,)
    assert pq.read_table(qx_out).equals(pq.read_table(ddb_in))


def test_sql_copy_python_validation_and_tight_memory_omission(tmp_path):
    """Tests SQL COPY Bloom options, Python option parsing/validation, and tight-memory omission reporting."""
    copy_path = tmp_path / "copy.parquet"
    with qe.Session() as s:
        s.execute(
            f"COPY (SELECT (range % 500) * 2 AS k, 'v_' || CAST(range % 250 AS VARCHAR) AS label, range AS raw "
            f"FROM range(0, 16384)) TO '{copy_path}' "
            f"(FORMAT PARQUET, COMPRESSION UNCOMPRESSED, BLOOM_FILTER_COLUMNS (K, label), "
            f"BLOOM_FILTER_FALSE_POSITIVE_RATIO 0.01, BLOOM_FILTER_MAX_BYTES 4096)"
        )
        # Single string column argument & KiB string size in Python.
        single_path = tmp_path / "single.parquet"
        s.sql("SELECT (range % 500) * 2 AS k FROM range(0, 8192)").sink_parquet(
            single_path, overwrite=True, bloom_filter_columns="k", bloom_filter_max_bytes="64 KiB"
        )

        # Validation errors in Python.
        q = s.sql("SELECT range AS k, range::DOUBLE AS f FROM range(0, 16)")
        with pytest.raises(TypeError):
            q.sink_parquet(tmp_path / "e1.parquet", bloom_filter_columns="k", bloom_filter_false_positive_ratio=True)
        with pytest.raises(TypeError):
            q.sink_parquet(tmp_path / "e2.parquet", bloom_filter_columns="k", bloom_filter_max_bytes=True)
        with pytest.raises(ValueError):
            q.sink_parquet(tmp_path / "e3.parquet", bloom_filter_columns="k", bloom_filter_max_bytes="16 MiB")
        with pytest.raises(ValueError):
            q.sink_parquet(tmp_path / "e4.parquet", bloom_filter_false_positive_ratio=0.01)
        with pytest.raises(ValueError):
            q.sink_parquet(tmp_path / "e5.parquet", bloom_filter_columns="f")

        # Tight memory limit omits Bloom filter cleanly instead of failing the write.
        tight_path = tmp_path / "tight.parquet"
        prof = s.sql("SELECT (range % 500) * 2 AS k FROM range(0, 131072)").sink_parquet(
            tight_path,
            overwrite=True,
            compression="uncompressed",
            row_group_rows=131072,
            page_rows=4096,
            bloom_filter_columns="k",
            bloom_filter_false_positive_ratio=1e-12,
            bloom_filter_max_bytes="8 MiB",
            memory_limit="3 MiB",
            max_contexts=2,
            profile=True,
        )
        assert _op(prof, "ParquetWrite")["bloom_filters_omitted"] == 1
        assert "1 bloom omitted" in prof.summary()
        tight_tbl = pq.read_table(tight_path)
        assert tight_tbl.num_rows == 131072
        assert sum(tight_tbl["k"].to_pylist()) == 65374112

    con = duckdb.connect()
    meta = con.execute(
        f"SELECT path_in_schema, bloom_filter_offset, bloom_filter_length FROM parquet_metadata('{copy_path}')"
    ).fetchall()
    assert meta[0][0] == "k" and meta[0][1] is not None and meta[0][2] <= 4096 + 24
    assert meta[1][0] == "label" and meta[1][1] is not None and meta[1][2] <= 4096 + 24
    assert meta[2][0] == "raw" and meta[2][1] is None


def test_over_million_rows_dictionary_fallback_bloom_completeness(tmp_path):
    """A single row group > kMostNumbers (1,048,576) with late-appearing keys must include every value in the Bloom filter."""
    n = 1_060_000
    out = tmp_path / "big_rg.parquet"
    with qe.Session() as s:
        s.sql(
            f"SELECT CASE WHEN range = {n - 1} THEN 'late_sentinel' "
            f"            ELSE 'v_' || CAST(range % 400 AS VARCHAR) END AS s "
            f"FROM range(0, {n})"
        ).write_parquet(
            out,
            overwrite=True,
            row_group_rows=n,
            page_rows=8192,
            bloom_filter_columns=["s"],
            bloom_filter_false_positive_ratio=0.01,
        )
        s.register("big", s.scan_parquet(out))
        assert s.sql("SELECT count(*) FROM big WHERE s = 'late_sentinel'").collect().to_arrow().column(0).to_pylist() == [1]
        # 'v_1000' lies inside [min='late_sentinel', max='v_99'] so stats cannot prune it; Bloom must prune it.
        r_miss = s.sql("SELECT count(*) FROM big WHERE s = 'v_1000'").collect(profile=True)
        assert r_miss.to_arrow().column(0).to_pylist() == [0]
        assert _op(r_miss.profile, "ParquetScan")["bloom_filter_row_groups_pruned"] == 1
    con = duckdb.connect()
    assert con.execute(f"SELECT bloom_filter_excludes FROM parquet_bloom_probe('{out}', 's', 'late_sentinel')").fetchall() == [(False,)]
    assert con.execute(f"SELECT bloom_filter_excludes FROM parquet_bloom_probe('{out}', 's', 'v_1000')").fetchall() == [(True,)]
