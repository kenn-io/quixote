"""Parquet split-block Bloom filter row-group pruning tests against DuckDB and PyArrow files."""
import json
import os
import random

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

pytestmark = pytest.mark.skipif(
    os.environ.get("QUIXOTE_TEST_PARQUET") != "1",
    reason="Parquet support not enabled",
)


def _scan_op(profile):
    ops = [op for op in profile.operators if op["name"] == "ParquetScan"]
    assert len(ops) == 1
    return ops[0]


def _write_pyarrow_plain(path, table, row_group_size, bloom_cols):
    opts = {c: {"ndv": row_group_size, "fpp": 0.01} for c in bloom_cols}
    pq.write_table(
        table,
        path,
        row_group_size=row_group_size,
        use_dictionary=False,
        compression="none",
        bloom_filter_options=opts,
    )


def test_duckdb_example_and_profile_exports(tmp_path):
    """Issue #1211 example written by DuckDB: prunes absent key, keeps present key, reports profile."""
    path = tmp_path / "keys.parquet"
    con = duckdb.connect()
    con.execute(
        f"COPY (SELECT (i % 1000) * 2 AS k FROM range(100000) t(i)) "
        f"TO '{path}' (FORMAT PARQUET, BLOOM_FILTER_FALSE_POSITIVE_RATIO 0.01)"
    )

    with qe.Session() as s:
        res_miss = s.sql(f"SELECT count(*) AS n FROM read_parquet('{path}') WHERE k = 1001").collect(profile=True)
        assert res_miss.to_arrow().to_pydict() == {"n": [0]}
        op = _scan_op(res_miss.profile)
        assert op["row_groups_total"] == 1
        assert op["row_groups_pruned"] == 1
        assert op["bloom_filter_row_groups_pruned"] == 1
        assert "(1 bloom)" in res_miss.profile.summary()
        assert json.loads(res_miss.profile.to_json())["operators"][op["id"]]["bloom_filter_row_groups_pruned"] == 1

        # EXPLAIN ANALYZE also reports bloom pruning.
        exp = s.execute(f"EXPLAIN ANALYZE SELECT count(*) FROM read_parquet('{path}') WHERE k = 1001").to_arrow()
        assert "(1 bloom)" in exp.to_pydict()["plan"][0]

        # Present key in IN list must still return all 100 rows.
        res_hit = s.sql(f"SELECT count(*) AS n FROM read_parquet('{path}') WHERE k IN (1000, 1001)").collect(profile=True)
        assert res_hit.to_arrow().to_pydict() == {"n": [100]}
        assert _scan_op(res_hit.profile)["bloom_filter_row_groups_pruned"] == 0


def test_all_integer_types_edge_values_and_strings(tmp_path):
    """Exact physical hashing across INT8..64, UINT8..64, Utf8, LargeUtf8, Binary, empty & embedded NUL."""
    n = 16384  # 2 row groups of 8192 rows so Bloom (4-16 KB) << uncompressed chunk
    rg = 8192
    # Keep values unsorted across both groups with extreme min/max in both groups so stats cannot prune.
    i8 = [-128 if i % rg == 0 else (127 if i % rg == 1 else ((i * 13) % 60) * 2 - 60) for i in range(n)]
    i16 = [-32768 if i % rg == 0 else (32767 if i % rg == 1 else ((i * 251) % 10000) * 2 - 10000) for i in range(n)]
    i32 = [-(1 << 31) if i % rg == 0 else ((1 << 31) - 1 if i % rg == 1 else ((i * 7919) % 50000) * 2) for i in range(n)]
    i64 = [-(1 << 63) if i % rg == 0 else ((1 << 63) - 1 if i % rg == 1 else ((i * 7919) % 50000) * 2) for i in range(n)]
    u8 = [0 if i % rg == 0 else (255 if i % rg == 1 else ((i * 13) % 100) * 2) for i in range(n)]
    u16 = [0 if i % rg == 0 else (65535 if i % rg == 1 else ((i * 251) % 20000) * 2) for i in range(n)]
    u32 = [0 if i % rg == 0 else ((1 << 32) - 1 if i % rg == 1 else ((i * 7919) % 50000) * 2) for i in range(n)]
    u64 = [0 if i % rg == 0 else ((1 << 64) - 1 if i % rg == 1 else ((i * 7919) % 50000) * 2) for i in range(n)]
    s = ["" if i % rg == 0 else ("zzzz" if i % rg == 1 else f"k_{((i * 7919) % 50000) * 2}") for i in range(n)]
    b = [b"" if i % rg == 0 else (b"a\x00z" if i % rg == 1 else f"b_{((i * 7919) % 50000) * 2}".encode()) for i in range(n)]

    table = pa.table({
        "i8": pa.array(i8, type=pa.int8()),
        "i16": pa.array(i16, type=pa.int16()),
        "i32": pa.array(i32, type=pa.int32()),
        "i64": pa.array(i64, type=pa.int64()),
        "u8": pa.array(u8, type=pa.uint8()),
        "u16": pa.array(u16, type=pa.uint16()),
        "u32": pa.array(u32, type=pa.uint32()),
        "u64": pa.array(u64, type=pa.uint64()),
        "s": pa.array(s, type=pa.string()),
        "ls": pa.array(s, type=pa.large_string()),
        "b": pa.array(b, type=pa.binary()),
        "lb": pa.array(b, type=pa.large_binary()),
    })
    path = tmp_path / "types.parquet"
    _write_pyarrow_plain(path, table, rg, list(table.column_names))

    with qe.Session() as sess:
        sess.register("t", sess.scan_parquet(str(path)))
        # Present edge values must NEVER be falsely pruned!
        for sql, expected in [
            ("SELECT count(*) FROM t WHERE i8 = -128", i8.count(-128)),
            ("SELECT count(*) FROM t WHERE i8 = 127", i8.count(127)),
            ("SELECT count(*) FROM t WHERE i16 = -32768", i16.count(-32768)),
            ("SELECT count(*) FROM t WHERE i16 = 32767", i16.count(32767)),
            ("SELECT count(*) FROM t WHERE i32 = -2147483648", i32.count(-(1 << 31))),
            ("SELECT count(*) FROM t WHERE i32 = 2147483647", i32.count((1 << 31) - 1)),
            ("SELECT count(*) FROM t WHERE i64 = -9223372036854775808", i64.count(-(1 << 63))),
            ("SELECT count(*) FROM t WHERE i64 = 9223372036854775807", i64.count((1 << 63) - 1)),
            ("SELECT count(*) FROM t WHERE u8 = 0", u8.count(0)),
            ("SELECT count(*) FROM t WHERE u8 = 255", u8.count(255)),
            ("SELECT count(*) FROM t WHERE u16 = 65535", u16.count(65535)),
            ("SELECT count(*) FROM t WHERE u32 = 4294967295", u32.count((1 << 32) - 1)),
            ("SELECT count(*) FROM t WHERE u64 = 18446744073709551615", u64.count((1 << 64) - 1)),
            ("SELECT count(*) FROM t WHERE s = ''", s.count("")),
            ("SELECT count(*) FROM t WHERE ls = ''", s.count("")),
            ("SELECT count(*) FROM t WHERE b = ''::BLOB", b.count(b"")),
            ("SELECT count(*) FROM t WHERE b = '\\x61\\x00\\x7a'::BLOB", b.count(b"a\x00z")),
            ("SELECT count(*) FROM t WHERE lb = '\\x61\\x00\\x7a'::BLOB", b.count(b"a\x00z")),
        ]:
            res = sess.sql(sql).collect()
            assert res.to_arrow().column(0).to_pylist() == [expected], sql

        # Absent odd values inside [min, max] must be pruned by Bloom on 64-bit, text, and binary columns.
        for col, lit in [
            ("i64", "1001"), ("u64", "1001"), ("s", "'k_1001'"), ("ls", "'k_1001'"),
            ("b", "'b_1001'::BLOB"), ("lb", "'b_1001'::BLOB"),
        ]:
            res = sess.sql(f"SELECT count(*) FROM t WHERE {col} = {lit}").collect(profile=True)
            assert res.to_arrow().column(0).to_pylist() == [0], col
            assert _scan_op(res.profile)["bloom_filter_row_groups_pruned"] == 2, col

        # Verify INT8/16/32 and UINT8/16/32 prune AND keep all present edge values when Bloom is active.
        small_bloom_path = tmp_path / "small_int_types.parquet"
        si16 = [-32768 if i % rg == 0 else (32767 if i % rg == 1 else ((i * 13) % 500) * 2) for i in range(n)]
        si32 = [-(1 << 31) if i % rg == 0 else ((1 << 31) - 1 if i % rg == 1 else ((i * 13) % 500) * 2) for i in range(n)]
        su16 = [0 if i % rg == 0 else (65535 if i % rg == 1 else ((i * 13) % 500) * 2) for i in range(n)]
        su32 = [0 if i % rg == 0 else ((1 << 32) - 1 if i % rg == 1 else ((i * 13) % 500) * 2) for i in range(n)]
        small_table = pa.table({
            "i8": pa.array(i8, type=pa.int8()),
            "i16": pa.array(si16, type=pa.int16()),
            "i32": pa.array(si32, type=pa.int32()),
            "u8": pa.array(u8, type=pa.uint8()),
            "u16": pa.array(su16, type=pa.uint16()),
            "u32": pa.array(su32, type=pa.uint32()),
        })
        pq.write_table(
            small_table,
            small_bloom_path,
            row_group_size=rg,
            use_dictionary=False,
            compression="none",
            bloom_filter_options={c: {"ndv": 600, "fpp": 0.001} for c in small_table.column_names},
        )
        sess.register("ts", sess.scan_parquet(str(small_bloom_path)))
        for col, lit in [
            ("i8", "1"), ("i16", "501"), ("i32", "501"),
            ("u8", "1"), ("u16", "501"), ("u32", "501"),
        ]:
            res = sess.sql(f"SELECT count(*) FROM ts WHERE {col} = {lit}").collect(profile=True)
            assert res.to_arrow().column(0).to_pylist() == [0], col
            assert _scan_op(res.profile)["bloom_filter_row_groups_pruned"] == 2, col
        for sql, expected in [
            ("SELECT count(*) FROM ts WHERE i8 = -128", i8.count(-128)),
            ("SELECT count(*) FROM ts WHERE i8 = 127", i8.count(127)),
            ("SELECT count(*) FROM ts WHERE i16 = -32768", si16.count(-32768)),
            ("SELECT count(*) FROM ts WHERE i16 = 32767", si16.count(32767)),
            ("SELECT count(*) FROM ts WHERE i32 = -2147483648", si32.count(-(1 << 31))),
            ("SELECT count(*) FROM ts WHERE i32 = 2147483647", si32.count((1 << 31) - 1)),
            ("SELECT count(*) FROM ts WHERE u8 = 0", u8.count(0)),
            ("SELECT count(*) FROM ts WHERE u8 = 255", u8.count(255)),
            ("SELECT count(*) FROM ts WHERE u16 = 65535", su16.count(65535)),
            ("SELECT count(*) FROM ts WHERE u32 = 4294967295", su32.count((1 << 32) - 1)),
        ]:
            res = sess.sql(sql).collect()
            assert res.to_arrow().column(0).to_pylist() == [expected], sql


def test_predicates_nulls_negation_or_casts_and_error_fence(tmp_path):
    """Covers IN with NULL/dups, NOT IN, !=, same-column OR, cross-column OR, oversized IN, non-exact types, and error order."""
    n = 16384
    rg = 8192
    k = [((i * 7919) % 50000) * 2 for i in range(n)]
    other = [i % 10 for i in range(n)]
    flt = [-0.0 if i == 0 else (float("nan") if i == 1 else float(i)) for i in range(n)]
    bad_txt = ["not_an_int" if i == 10 else "1" for i in range(n)]
    z = [None if i == 10 else 1 for i in range(n)]
    table = pa.table({
        "k": pa.array(k, type=pa.int64()),
        "other": pa.array(other, type=pa.int64()),
        "flt": pa.array(flt, type=pa.float64()),
        "bad": pa.array(bad_txt, type=pa.string()),
        "z": pa.array(z, type=pa.int64()),
    })
    path = tmp_path / "preds.parquet"
    _write_pyarrow_plain(path, table, rg, ["k", "other", "flt", "bad"])

    with qe.Session() as s:
        s.register("t", s.scan_parquet(str(path)))

        # Positive IN with NULL & duplicates prunes both row groups.
        r = s.sql("SELECT count(*) FROM t WHERE k IN (1001, NULL, 1003, 1001)").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [0]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 2

        # Same-column OR merges into IN and prunes.
        r = s.sql("SELECT count(*) FROM t WHERE k = 1001 OR k = 1003").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [0]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 2

        # Cross-column OR must NOT prune rows matching the other arm!
        r = s.sql("SELECT count(*) FROM t WHERE k = 1001 OR other = 5").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [sum(1 for x in other if x == 5)]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 0

        # NOT IN and != must NEVER prune via Bloom.
        r = s.sql("SELECT count(*) FROM t WHERE k NOT IN (1001, 1003)").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [n]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 0
        r = s.sql("SELECT count(*) FROM t WHERE k != 1001").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [n]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 0

        # Oversized IN (> 64 distinct values) skips Bloom cleanly and returns exact answer.
        big_in = ", ".join(str(i * 2 + 1) for i in range(80))
        r = s.sql(f"SELECT count(*) FROM t WHERE k IN ({big_in})").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [0]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 0

        # Float -0.0 == +0.0 must NOT lose rows (floats are excluded from Bloom in step 1).
        r = s.sql("SELECT count(*) FROM t WHERE flt = 0.0").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [1]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 0

        # Error ordering with AND: failing non-Invalid predicate first must raise (not be hidden by Bloom pruning),
        # while absent-key equality first prunes via Bloom without raising.
        with pytest.raises(qe.ResourceLimitError):
            s.sql(
                "SELECT count(*) FROM t WHERE length(repeat('x', coalesce(z, 2000000000))) = 1 AND k = 1001"
            ).collect(memory_limit="32 MiB")
        r = s.sql(
            "SELECT count(*) FROM t WHERE k = 1001 AND length(repeat('x', coalesce(z, 2000000000))) = 1"
        ).collect(memory_limit="32 MiB", profile=True)
        assert r.to_arrow().column(0).to_pylist() == [0]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 2
        # Failing cast before absent-key equality: error fence keeps Bloom off (0 pruned) vs active when reversed (2 pruned).
        r = s.sql("SELECT count(*) FROM t WHERE CAST(bad AS BIGINT) = 1 AND k = 1001").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [0]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 0
        r = s.sql("SELECT count(*) FROM t WHERE k = 1001 AND CAST(bad AS BIGINT) = 1").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [0]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 2
        # Cross-column OR with a failing arm must also preserve the error.
        with pytest.raises(ValueError):
            s.sql("SELECT count(*) FROM t WHERE k = 1001 OR CAST(bad AS BIGINT) = 1").collect()

        # Excluded types (date, timestamp, decimal, fixed-size binary) and lossy casts must NEVER use Bloom.
        import datetime
        from decimal import Decimal
        excl_path = tmp_path / "excluded_types.parquet"
        excl_tbl = pa.table({
            "d": pa.array([datetime.date(2020, 1, 1) + datetime.timedelta(days=(i % 100) * 2) for i in range(rg)], type=pa.date32()),
            "ts": pa.array([datetime.datetime(2020, 1, 1) + datetime.timedelta(seconds=(i % 100) * 2) for i in range(rg)], type=pa.timestamp("us")),
            "dec": pa.array([Decimal(f"{(i % 100) * 2}.00") for i in range(rg)], type=pa.decimal128(10, 2)),
            "fb": pa.array([f"{(i % 100) * 2:08d}".encode() for i in range(rg)], type=pa.binary(8)),
            "i64": pa.array([((i % 100) * 2) + (1 << 33) for i in range(rg)], type=pa.int64()),
        })
        pq.write_table(
            excl_tbl,
            excl_path,
            row_group_size=rg,
            use_dictionary=False,
            compression="none",
            bloom_filter_options={c: {"ndv": 200, "fpp": 0.001} for c in excl_tbl.column_names},
        )
        s.register("te", s.scan_parquet(str(excl_path)))
        for sql in [
            "SELECT count(*) FROM te WHERE d = DATE '2020-01-04'",
            "SELECT count(*) FROM te WHERE ts = TIMESTAMP '2020-01-01 00:00:03'",
            "SELECT count(*) FROM te WHERE dec = CAST(3.00 AS DECIMAL(10, 2))",
            "SELECT count(*) FROM te WHERE fb = '00000003'::BLOB",
        ]:
            r = s.sql(sql).collect(profile=True)
            assert r.to_arrow().column(0).to_pylist() == [0], sql
            assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 0, sql
        # Lossy narrowing cast must not prune rows that match after truncation/wrap or fail cleanly.
        r = s.sql("SELECT count(*) FROM te WHERE CAST(i64 AS DOUBLE) = CAST(8589934592 AS DOUBLE)").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [excl_tbl["i64"].to_pylist().count(1 << 33)]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 0


def test_multifile_widened_schemas_and_mixed_writers(tmp_path):
    """Multi-file scan mixing INT32->INT64, UINT32->UINT64, DuckDB, PyArrow, and no-Bloom Quixote files."""
    rg = 8192
    f_i32 = tmp_path / "p1_i32.parquet"
    f_i64 = tmp_path / "p2_i64.parquet"
    f_u32 = tmp_path / "u1_u32.parquet"
    f_u64 = tmp_path / "u2_u64.parquet"

    _write_pyarrow_plain(
        f_i32,
        pa.table({"k": pa.array([((i * 7919) % 50000) * 2 for i in range(rg)], type=pa.int32())}),
        rg,
        ["k"],
    )
    _write_pyarrow_plain(
        f_i64,
        pa.table({"k": pa.array([((i * 7919) % 50000) * 2 for i in range(rg)], type=pa.int64())}),
        rg,
        ["k"],
    )
    # UINT32 max (4294967295) widened to UINT64 must NOT be lost!
    _write_pyarrow_plain(
        f_u32,
        pa.table({"u": pa.array([(1 << 32) - 1 if i == 0 else ((i * 7919) % 50000) * 2 for i in range(rg)], type=pa.uint32())}),
        rg,
        ["u"],
    )
    _write_pyarrow_plain(
        f_u64,
        pa.table({"u": pa.array([(1 << 64) - 1 if i == 0 else ((i * 7919) % 50000) * 2 for i in range(rg)], type=pa.uint64())}),
        rg,
        ["u"],
    )

    with qe.Session() as s:
        r = s.sql(f"SELECT count(*) FROM read_parquet(['{f_i32}', '{f_i64}'], union_by_name => true) WHERE k = 1001").collect(profile=True)
        assert r.to_arrow().column(0).to_pylist() == [0]
        assert _scan_op(r.profile)["bloom_filter_row_groups_pruned"] == 2

        # Present UINT32_MAX in widened UINT32->UINT64 file must be found!
        r_u32_max = s.sql(
            f"SELECT count(*) FROM read_parquet(['{f_u32}', '{f_u64}'], union_by_name => true) WHERE u = 4294967295"
        ).collect(profile=True)
        assert r_u32_max.to_arrow().column(0).to_pylist() == [1]

        # Present UINT64_MAX in second file must be found!
        r_u64_max = s.sql(
            f"SELECT count(*) FROM read_parquet(['{f_u32}', '{f_u64}'], union_by_name => true) WHERE u = 18446744073709551615"
        ).collect(profile=True)
        assert r_u64_max.to_arrow().column(0).to_pylist() == [1]

        # Absent odd value in both unsigned files prunes both!
        r_u_miss = s.sql(
            f"SELECT count(*) FROM read_parquet(['{f_u32}', '{f_u64}'], union_by_name => true) WHERE u = 1001"
        ).collect(profile=True)
        assert r_u_miss.to_arrow().column(0).to_pylist() == [0]
        assert _scan_op(r_u_miss.profile)["bloom_filter_row_groups_pruned"] == 2


def test_random_differential_against_full_scan(tmp_path):
    """Randomized differential test across DuckDB + PyArrow + no-Bloom files; asserts exact match AND real pruning."""
    rng = random.Random(20270101)
    rg = 8192
    f_pa = tmp_path / "pa.parquet"
    f_duck = tmp_path / "duck.parquet"
    f_plain = tmp_path / "nobloom.parquet"

    # PyArrow plain file: 2 RGs with even keys + occasional special edge keys.
    pa_rows = 2 * rg
    pa_k = [((i * 7919) % 40000) * 2 for i in range(pa_rows)]
    pa_k[0] = -100000
    pa_k[1] = 100000
    pa_k[rg] = -100000
    pa_k[rg + 1] = 100000
    pa_s = [f"s_{v}" for v in pa_k]
    _write_pyarrow_plain(
        f_pa,
        pa.table({"k": pa.array(pa_k, type=pa.int64()), "s": pa.array(pa_s, type=pa.string())}),
        rg,
        ["k", "s"],
    )

    # DuckDB file with Bloom filters.
    con = duckdb.connect()
    con.execute(
        f"COPY (SELECT CASE WHEN i IN (0, 1) THEN (CASE WHEN i=0 THEN -100000 ELSE 100000 END) "
        f"                  ELSE ((i % 2000) * 2) END AS k, "
        f"             's_' || CAST(CASE WHEN i IN (0, 1) THEN (CASE WHEN i=0 THEN -100000 ELSE 100000 END) "
        f"                               ELSE ((i % 2000) * 2) END AS VARCHAR) AS s "
        f"      FROM range(40000) t(i)) "
        f"TO '{f_duck}' (FORMAT PARQUET, BLOOM_FILTER_FALSE_POSITIVE_RATIO 0.01)"
    )

    # No-Bloom Quixote file.
    with qe.Session() as s:
        s.sql("SELECT ((range % 500) * 2)::BIGINT AS k, 's_' || CAST((range % 500) * 2 AS VARCHAR) AS s FROM range(0, 8192)").write_parquet(
            str(f_plain), overwrite=True
        )

    files = [str(f_pa), str(f_duck), str(f_plain)]
    total_bloom_pruned = 0
    with qe.Session() as s:
        # Reference full-table load (unfiltered).
        full = s.scan_parquet(files).collect().to_arrow()
        full_k = full["k"].to_pylist()
        full_s = full["s"].to_pylist()

        for _ in range(40):
            kind = rng.choice(["int_eq", "int_in", "int_or", "str_eq", "str_in"])
            if kind == "int_eq":
                val = rng.choice([-100000, 100000, 0, 1000, 1001, rng.randrange(0, 80000) * 2 + 1, rng.randrange(0, 40000) * 2])
                sql = f"SELECT count(*) FROM read_parquet({files!r}) WHERE k = {val}"
                expected = sum(1 for x in full_k if x == val)
            elif kind == "int_in":
                vals = [rng.choice([1000, 1001, -100000, 100000, rng.randrange(0, 80000) * 2 + 1]) for _ in range(rng.randint(1, 8))]
                with_null = rng.choice([True, False])
                items = [str(v) for v in vals] + (["NULL"] if with_null else [])
                sql = f"SELECT count(*) FROM read_parquet({files!r}) WHERE k IN ({', '.join(items)})"
                vset = set(vals)
                expected = sum(1 for x in full_k if x in vset)
            elif kind == "int_or":
                a = rng.choice([1001, 1003, 1000, rng.randrange(0, 80000) * 2 + 1])
                b = rng.choice([1005, 1007, 2000, rng.randrange(0, 80000) * 2 + 1])
                sql = f"SELECT count(*) FROM read_parquet({files!r}) WHERE k = {a} OR k = {b}"
                expected = sum(1 for x in full_k if x == a or x == b)
            elif kind == "str_eq":
                val = f"s_{rng.choice([1000, 1001, -100000, rng.randrange(0, 80000) * 2 + 1])}"
                sql = f"SELECT count(*) FROM read_parquet({files!r}) WHERE s = '{val}'"
                expected = sum(1 for x in full_s if x == val)
            else:
                vals = [f"s_{rng.choice([1000, 1001, rng.randrange(0, 80000) * 2 + 1])}" for _ in range(rng.randint(1, 6))]
                items = [f"'{v}'" for v in vals] + (["NULL"] if rng.choice([True, False]) else [])
                sql = f"SELECT count(*) FROM read_parquet({files!r}) WHERE s IN ({', '.join(items)})"
                vset = set(vals)
                expected = sum(1 for x in full_s if x in vset)

            res = s.sql(sql).collect(profile=True)
            assert res.to_arrow().column(0).to_pylist() == [expected], sql
            total_bloom_pruned += _scan_op(res.profile)["bloom_filter_row_groups_pruned"]

    # Must actually prune row groups so the test cannot pass trivially.
    assert total_bloom_pruned >= 10
