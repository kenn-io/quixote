"""Differential, encoding, type, and eligibility tests for late-materialized top-K."""
import datetime as dt
from decimal import Decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")


# A second pass for the rows of a top-K only pays if it can leave out most pages.
MANY_PAGES = {"data_page_size": 32, "write_batch_size": 4}


def _op_names(profile):
    assert profile is not None
    return [op["name"] for op in profile.operators]


def _make_rich_table(n=2048):
    rows = range(n)
    base_day = dt.date(2020, 1, 1)
    base_ts = dt.datetime(2020, 1, 1, 0, 0, 0)
    return pa.table({
        "id": pa.array(list(rows), pa.int64()),
        # Heavy ties and nulls across every row group and page.
        "k1": pa.array([None if i % 17 == 0 else (i * 13) % 19 for i in rows], pa.int64()),
        "k2": pa.array([None if i % 23 == 0 else f"k{(i * 7) % 11:02d}" for i in rows], pa.string()),
        "i8": pa.array([None if i % 13 == 0 else (i % 200) - 100 for i in rows], pa.int8()),
        "u16": pa.array([None if i % 15 == 0 else (i * 31) % 60000 for i in rows], pa.uint16()),
        "f32": pa.array([None if i % 19 == 0 else float(i % 97) * 0.25 for i in rows], pa.float32()),
        "f64": pa.array([None if i % 21 == 0 else float(i) * 1.125 for i in rows], pa.float64()),
        "flag": pa.array([None if i % 9 == 0 else (i % 3 == 0) for i in rows], pa.bool_()),
        "dec18": pa.array(
            [None if i % 11 == 0 else Decimal(f"{(i % 500) - 250}.{(i * 7) % 100:02d}") for i in rows],
            pa.decimal128(18, 2),
        ),
        "dec28": pa.array(
            [None if i % 29 == 0 else Decimal(f"{i * 123456789}.{(i * 13) % 10000:04d}") for i in rows],
            pa.decimal128(28, 4),
        ),
        "day": pa.array([None if i % 14 == 0 else base_day + dt.timedelta(days=i % 400) for i in rows], pa.date32()),
        "ts": pa.array([None if i % 16 == 0 else base_ts + dt.timedelta(seconds=i * 37) for i in rows], pa.timestamp("us")),
        "text": pa.array([None if i % 7 == 0 else f"payload_{i}_" + ("x" * (i % 24)) for i in rows], pa.string()),
        "large_text": pa.array([None if i % 12 == 0 else f"large_{i}" for i in rows], pa.large_string()),
        "raw": pa.array([None if i % 18 == 0 else f"bin_{i}\x00".encode() for i in rows], pa.binary()),
    })


def _make_nested_table(n=2048):
    rows = range(n)
    return pa.table({
        "id": pa.array(list(rows), pa.int64()),
        "k": pa.array([None if i % 17 == 0 else (i * 11) % 13 for i in rows], pa.int64()),
        "st": pa.array(
            [None if i % 9 == 0 else {"a": i, "b": None if i % 4 == 0 else f"s{i}"} for i in rows],
            pa.struct([("a", pa.int64()), ("b", pa.string())]),
        ),
        "lst": pa.array(
            [None if i % 8 == 0 else [i, i + 1, None] if i % 3 else [] for i in rows],
            pa.list_(pa.int64()),
        ),
        "llst": pa.array(
            [None if i % 10 == 0 else [f"v{i}", f"w{i}"] for i in rows],
            pa.large_list(pa.string()),
        ),
        "mp": pa.array(
            [None if i % 11 == 0 else [("k1", i), ("k2", i * 2)] for i in rows],
            pa.map_(pa.string(), pa.int64()),
        ),
    })


@pytest.mark.parametrize("with_page_index", [True, False])
@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("mode", ["collect", "stream"])
def test_differential_all_scalar_types_and_modes(tmp_path, with_page_index, workers, mode):
    table = _make_rich_table(2048)
    path = tmp_path / f"rich_{with_page_index}.parquet"
    if with_page_index:
        with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
            s.from_arrow(table).write_parquet(str(path), row_group_rows=256, page_rows=64, overwrite=True)
    else:
        pq.write_table(
            table,
            path,
            row_group_size=256,
            **MANY_PAGES,
            write_page_index=False,
            compression="zstd",
        )

    with make_runtime(cpu_threads=workers, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("ref", table)
        s.register("pq", str(path))

        sql_cases = [
            ("SELECT * FROM {t} ORDER BY k1 DESC NULLS LAST LIMIT 15", True),
            ("SELECT * FROM {t} ORDER BY k1 ASC NULLS FIRST LIMIT 20", True),
            ("SELECT * FROM {t} ORDER BY k1 DESC NULLS FIRST, k2 ASC NULLS LAST LIMIT 16 OFFSET 7", True),
            # Offset past surviving rows (filter leaves 3 rows) -> 0 rows via late top-K
            ("SELECT * FROM {t} WHERE id < 3 ORDER BY k1 DESC LIMIT 5 OFFSET 10", True),
            # Offset near end of unfiltered table (K + OFFSET > total / 64) -> declined, still exact
            ("SELECT * FROM {t} ORDER BY k1 DESC LIMIT 5 OFFSET 2040", False),
            # Unselected sort key
            ("SELECT id, text, dec28, flag FROM {t} ORDER BY k1 DESC NULLS LAST LIMIT 12", True),
            # Computed sort key + non-throwing payload expression
            ("SELECT id, text LIKE '%_1%' AS has_one, dec18 FROM {t} ORDER BY k1 + 10 DESC NULLS LAST LIMIT 12", True),
            # Filter on payload column (leaves < K or > K rows)
            ("SELECT * FROM {t} WHERE flag = true ORDER BY k1 DESC NULLS LAST LIMIT 12", True),
            # Filter leaving 0 rows
            ("SELECT * FROM {t} WHERE k1 > 99999 ORDER BY k1 DESC LIMIT 10", True),
            # Filter leaving fewer rows than K (5 rows < 20)
            ("SELECT * FROM {t} WHERE id < 5 ORDER BY k1 DESC LIMIT 20", True),
        ]

        for template, expect_late in sql_cases:
            expected = pa.table(s.sql(template.format(t="ref")).collect(max_contexts=1))
            q = s.sql(template.format(t="pq"))
            if mode == "collect":
                res = q.collect(max_contexts=workers, profile=True)
                actual = pa.table(res)
                prof = res.profile
            else:
                st = q.stream(max_contexts=workers, profile=True)
                actual = pa.table(st)
                prof = st.profile
            assert actual.equals(expected), f"Mismatch for {template}"
            ops = _op_names(prof)
            assert ("RankGather" in ops) == expect_late, f"Unexpected plan {ops} for {template}"
            assert ("Fetch" in ops) == expect_late
            if expect_late:
                assert "TopK" in ops

        # Also verify Python query builder API directly.
        expected_py = pa.table(
            s.from_arrow(table).sort("k1", "k2", descending=True, nulls_first=True).limit(12, offset=3).collect()
        )
        pq_q = s.scan_parquet(str(path)).sort("k1", "k2", descending=True, nulls_first=True).limit(12, offset=3)
        res_py = pq_q.collect(max_contexts=workers, profile=True)
        assert pa.table(res_py).equals(expected_py)
        ops_py = _op_names(res_py.profile)
        assert "TopK" in ops_py and "Fetch" in ops_py and "RankGather" in ops_py


@pytest.mark.parametrize("with_page_index", [True, False])
def test_nested_payload_columns_and_nulls(tmp_path, with_page_index):
    table = _make_nested_table(2048)
    path = tmp_path / f"nested_{with_page_index}.parquet"
    pq.write_table(table, path, row_group_size=256, write_page_index=with_page_index, **MANY_PAGES)

    with make_runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("ref", table)
        s.register("pq", str(path))
        sql = "SELECT * FROM {t} ORDER BY k DESC NULLS LAST LIMIT 15 OFFSET 4"
        expected = pa.table(s.sql(sql.format(t="ref")).collect(max_contexts=1))
        res = s.sql(sql.format(t="pq")).collect(max_contexts=4, profile=True)
        assert pa.table(res).equals(expected)
        ops = _op_names(res.profile)
        assert "Fetch" in ops and "RankGather" in ops


@pytest.mark.parametrize("codec", ["NONE", "SNAPPY", "LZ4", "GZIP", "ZSTD"])
@pytest.mark.parametrize("version", ["1.0", "2.6"])
@pytest.mark.parametrize("use_dict", [True, False])
def test_encodings_codecs_and_page_skipping_without_page_index(tmp_path, codec, version, use_dict):
    n = 8192
    table = pa.table({
        "id": pa.array(list(range(n)), pa.int64()),
        "k": pa.array([n - i for i in range(n)], pa.int64()),
        "dict_str": pa.array([f"cat_{i % 16}" for i in range(n)], pa.string()),
        "plain_f64": pa.array([float(i) * 0.5 for i in range(n)], pa.float64()),
        "flag": pa.array([None if i % 7 == 0 else (i % 2 == 0) for i in range(n)], pa.bool_()),
    })
    path = tmp_path / f"enc_{codec}_{version}_{use_dict}.parquet"
    pq.write_table(
        table,
        path,
        row_group_size=2048,
        data_page_size=512,
        write_batch_size=128,
        version=version,
        compression=codec,
        use_dictionary=use_dict,
        write_page_index=False,
    )

    with make_runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("ref", table)
        s.register("pq", str(path))
        # ASC puts winners at the very end of the file (rows 8187..8191), exercising
        # both row-group pruning and flat page-header skipping without page indexes.
        sql = "SELECT * FROM {t} ORDER BY k ASC LIMIT 5"
        expected = pa.table(s.sql(sql.format(t="ref")).collect(max_contexts=1))
        res = s.sql(sql.format(t="pq")).collect(max_contexts=4, profile=True)
        assert pa.table(res).equals(expected)
        fetch = next(op for op in res.profile.operators if op["name"] == "Fetch")
        assert fetch["row_groups_pruned"] == 3
        assert fetch["pages_pruned"] > 0


def test_delta_and_byte_stream_split_without_page_index(tmp_path):
    n = 8192
    table = pa.table({
        "id": pa.array(list(range(n)), pa.int64()),
        "k": pa.array([n - i for i in range(n)], pa.int64()),
        "delta_i": pa.array([i * 3 + (i % 5) for i in range(n)], pa.int64()),
        "bss_f": pa.array([float(i) * 1.25 for i in range(n)], pa.float64()),
        "delta_s": pa.array([f"prefix_{i:05d}" for i in range(n)], pa.string()),
    })
    path = tmp_path / "special_enc.parquet"
    pq.write_table(
        table,
        path,
        row_group_size=2048,
        data_page_size=512,
        write_batch_size=128,
        version="2.6",
        use_dictionary=False,
        column_encoding={
            "delta_i": "DELTA_BINARY_PACKED",
            "bss_f": "BYTE_STREAM_SPLIT",
            "delta_s": "DELTA_BYTE_ARRAY",
        },
        write_page_index=False,
    )
    with make_runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("ref", table)
        s.register("pq", str(path))
        sql = "SELECT * FROM {t} ORDER BY k ASC LIMIT 5"
        expected = pa.table(s.sql(sql.format(t="ref")).collect(max_contexts=1))
        res = s.sql(sql.format(t="pq")).collect(max_contexts=4, profile=True)
        assert pa.table(res).equals(expected)
        fetch = next(op for op in res.profile.operators if op["name"] == "Fetch")
        assert fetch["row_groups_pruned"] == 3
        assert fetch["pages_pruned"] > 0


def test_multifile_parquet_ties_spanning_files(tmp_path):
    # Construct 2,400 rows split across 3 files (800 rows each) where tied top keys
    # (k1 = 100, 8 rows per file; k1 = 99, 8 rows per file) force LIMIT 20 OFFSET 5
    # (total_k = 25 <= 2400/64 = 37) to fetch winners from every file.
    n = 2400
    base = _make_rich_table(n)
    k1_vals = []
    for i in range(n):
        if i % 100 == 17:
            k1_vals.append(100)
        elif i % 100 == 53:
            k1_vals.append(99)
        elif i % 37 == 0:
            k1_vals.append(None)
        else:
            k1_vals.append(((i * 7) % 23) - 10)
    table = base.set_column(base.schema.get_field_index("k1"), "k1", pa.array(k1_vals, pa.int64()))
    paths = []
    for idx in range(3):
        p = tmp_path / f"part_{idx}.parquet"
        pq.write_table(table.slice(idx * 800, 800), p, row_group_size=200, write_page_index=False, **MANY_PAGES)
        paths.append(str(p))

    with make_runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as s:
        expected = pa.table(
            s.from_arrow(table).sort("k1", descending=True, nulls_first=False).limit(20, offset=5).collect()
        )
        res = s.scan_parquet(paths).sort("k1", descending=True, nulls_first=False).limit(20, offset=5).collect(
            max_contexts=4, profile=True
        )
        actual = pa.table(res)
        assert actual.equals(expected)
        ops = _op_names(res.profile)
        assert "Fetch" in ops and "RankGather" in ops
        ids = actual.column("id").to_pylist()
        assert any(0 <= v < 800 for v in ids)
        assert any(800 <= v < 1600 for v in ids)
        assert any(1600 <= v < 2400 for v in ids)

        # SQL multi-file scan via registered path list
        s.register("ref", table)
        s.register("multi_pq", paths)
        sql_ref = "SELECT id, k1, text FROM ref ORDER BY k1 DESC NULLS LAST LIMIT 20 OFFSET 5"
        sql_pq = "SELECT id, k1, text FROM multi_pq ORDER BY k1 DESC NULLS LAST LIMIT 20 OFFSET 5"
        res_sql = s.sql(sql_pq).collect(max_contexts=4, profile=True)
        actual_sql = pa.table(res_sql)
        assert actual_sql.equals(pa.table(s.sql(sql_ref).collect()))
        assert "RankGather" in _op_names(res_sql.profile)
        sql_ids = actual_sql.column("id").to_pylist()
        assert any(0 <= v < 800 for v in sql_ids)
        assert any(800 <= v < 1600 for v in sql_ids)
        assert any(1600 <= v < 2400 for v in sql_ids)


def test_eligibility_decline_rules_and_error_preservation(tmp_path):
    n = 3000
    table = pa.table({
        "k": pa.array(list(range(n)), pa.int64()),
        "p": pa.array([0 if i == 0 else i for i in range(n)], pa.int64()),
        "txt": pa.array([f"v{i}" for i in range(n)], pa.string()),
    })
    dim = pa.table({"k": pa.array(list(range(0, n, 10)), pa.int64()), "d": pa.array(list(range(n // 10)), pa.int64())})
    path = tmp_path / "elig.parquet"
    pq.write_table(table, path, row_group_size=300, write_page_index=False, **MANY_PAGES)

    with make_runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("ref", table)
        s.register("dim", dim)
        s.register("pq", str(path))

        def assert_declined(sql):
            res = s.sql(sql).collect(max_contexts=4, profile=True)
            ops = _op_names(res.profile)
            assert "RankGather" not in ops and "Fetch" not in ops, f"Expected decline, got {ops} for: {sql}"
            return pa.table(res)

        # 1. Table input (never rewritten).
        assert_declined("SELECT * FROM ref ORDER BY k DESC LIMIT 10")
        # 2. No physical column saved (only sort key selected).
        assert_declined("SELECT k FROM pq ORDER BY k DESC LIMIT 10")
        # 3. All selected columns already read by predicates.
        assert_declined("SELECT k, p FROM pq WHERE p >= 0 ORDER BY k DESC LIMIT 10")
        # 4. K = 0.
        t0 = assert_declined("SELECT * FROM pq ORDER BY k DESC LIMIT 0")
        assert t0.num_rows == 0 and t0.column_names == ["k", "p", "txt"]
        # 5. K larger than input, or so large that a second pass could leave out hardly a page.
        t_big = assert_declined("SELECT * FROM pq ORDER BY k DESC LIMIT 5000")
        assert t_big.num_rows == n
        assert_declined("SELECT * FROM pq ORDER BY k DESC LIMIT 1500")
        # 6. Positive OFFSET with K + OFFSET > 2048 (does not fuse to TopK).
        assert_declined("SELECT * FROM pq ORDER BY k DESC LIMIT 10 OFFSET 2040")
        # 7. Join runtime filter on scan (not a direct scan->topK).
        assert_declined("SELECT pq.k, pq.txt, dim.d FROM pq JOIN dim ON pq.k = dim.k ORDER BY pq.k DESC LIMIT 10")
        # 8. Throwing deferred expression (100 % p on losing row k=0, p=0 MUST still raise!).
        with pytest.raises(ValueError, match="modulo"):
            s.sql("SELECT k, 100 % p AS m FROM pq ORDER BY k DESC LIMIT 5").collect(max_contexts=4)
        # 9. Positive control: eligible query on the exact same file DOES rewrite.
        res_ok = s.sql("SELECT * FROM pq ORDER BY k DESC LIMIT 10").collect(max_contexts=4, profile=True)
        ops_ok = _op_names(res_ok.profile)
        assert "TopK" in ops_ok and "Fetch" in ops_ok and "RankGather" in ops_ok


@pytest.mark.parametrize("writer", ["counts", "index", "own"])
def test_a_second_pass_needs_pages_to_leave_out(tmp_path, writer):
    # The footer says how many pages there are, in the page index or in counts for each encoding.
    n = 40_000
    table = pa.table({"k": pa.array([i * 7919 % n for i in range(n)], pa.int64()),
                      **{f"c{c}": pa.array([i * (c + 3) % 9973 for i in range(n)], pa.int64()) for c in range(6)}})
    with make_runtime(cpu_threads=2, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("ref", table)
        for rows in (50, 10_000):
            path = tmp_path / f"{rows}.parquet"
            if writer == "own":
                s.sql("SELECT * FROM ref").write_parquet(path, row_group_rows=10_000, page_rows=rows)
            else:
                pq.write_table(table, path, row_group_size=10_000, max_rows_per_page=rows, write_batch_size=rows,
                               write_page_index=writer == "index")
            s.register("pq", str(path))
            for columns, limit, late in (("*", 30, rows == 50), ("*", 3000, False), ("k, c1", 30, rows == 50)):
                sql = f"SELECT {columns} FROM {{t}} ORDER BY k LIMIT {limit}"
                result = s.sql(sql.format(t="pq")).collect(profile=True)
                assert pa.table(result).equals(pa.table(s.sql(sql.format(t="ref")).collect()))
                assert ("Fetch" in _op_names(result.profile)) == late, (rows, columns, limit)


@pytest.mark.parametrize("spill, page_rows, late", [(True, 10, False), (False, 300, True)])
def test_a_top_k_near_the_memory_limit_takes_the_smaller_way(tmp_path, spill, page_rows, late):
    # Five different values of 16 bytes take almost nothing in the file. In memory, 2,500 fetched rows need about 18 MB.
    # One pass can write its rows to disk. If it may not, each thread keeps rows of its own, which takes more.
    n = 60_000
    few = pa.array([i % 5 for i in range(n)], pa.int64()).cast(pa.decimal128(38, 0))
    table = pa.table({"k": pa.array([i * 7919 % n for i in range(n)], pa.int64()), **{f"c{c}": few for c in range(40)}})
    path, spill_dir = tmp_path / "t.parquet", tmp_path / "spill"
    pq.write_table(table, path, row_group_size=20_000, max_rows_per_page=page_rows, write_batch_size=page_rows)
    spill_dir.mkdir()
    with make_runtime(cpu_threads=4, **({"spill_directory": spill_dir} if spill else {})) as rt, qe.Session(rt) as s:
        s.register("pq", str(path))
        query = "SELECT * FROM pq ORDER BY k LIMIT 2500"
        result = s.sql(query).collect(memory_limit="16 MiB", max_contexts=4, profile=True)
        assert ("Fetch" in _op_names(result.profile)) == late
        assert pa.table(result).equals(table.sort_by("k").slice(0, 2500))


def test_streaming_sparse_winners_at_rg_ends_compacts_pages(tmp_path):
    # 12 row groups x 16,384 rows, 5 uncompressed PLAIN int64 columns (~640 KiB per RG).
    # One winner sits at the very end of each RG so uncompacted fetched slices would
    # retain all 12 whole-page buffers (~7.5 MiB) and exceed the 2 MiB query budget.
    num_rgs = 12
    rg_rows = 16384
    n = num_rgs * rg_rows
    k = [0] * n
    p0 = list(range(n))
    p1 = [i * 2 for i in range(n)]
    p2 = [i * 3 for i in range(n)]
    p3 = [i * 5 for i in range(n)]
    for rg in range(num_rgs):
        k[rg * rg_rows + (rg_rows - 1)] = 1_000_000 - rg

    table = pa.table({
        "k": pa.array(k, pa.int64()),
        "p0": pa.array(p0, pa.int64()),
        "p1": pa.array(p1, pa.int64()),
        "p2": pa.array(p2, pa.int64()),
        "p3": pa.array(p3, pa.int64()),
    })
    path = tmp_path / "plain_rg_ends.parquet"
    pq.write_table(
        table,
        path,
        row_group_size=rg_rows,
        data_page_size=262144,
        compression="NONE",
        use_dictionary=False,
        write_page_index=False,
    )
    spill_dir = tmp_path / "spill"
    spill_dir.mkdir()

    # Reference result computed on an unconstrained runtime.
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit="64 MiB") as ref_rt, qe.Session(
        ref_rt, query_memory_limit="32 MiB"
    ) as ref_s:
        ref_s.register("ref", table)
        expected = pa.table(ref_s.sql("SELECT * FROM ref ORDER BY k DESC LIMIT 12").collect(max_contexts=1))

    with qe.Runtime(
        cpu_threads=1, io_threads=1, memory_limit="4 MiB", spill_directory=str(spill_dir)
    ) as rt, qe.Session(rt, query_memory_limit="2 MiB") as s:
        s.register("pq", str(path))
        st = s.sql("SELECT * FROM pq ORDER BY k DESC LIMIT 12").stream(
            max_contexts=1, memory_limit="2 MiB", profile=True
        )
        actual = pa.table(st)
        ops = _op_names(st.profile)
        del st
        assert actual.equals(expected)
        assert "TopK" in ops and "Fetch" in ops and "RankGather" in ops
        del actual
        assert rt.stats()["working_live_bytes"] == 0


def test_parallel_multikey_large_k_late_topk(tmp_path):
    # With parallel per-context TopK + multi-key first-key screening, multi-key
    # queries with K = 1,000 on multiple workers stay eligible and match eager exactly.
    n = 70_000
    k1 = [None if i % 29 == 0 else ((i * 7) % 53) - 25 for i in range(n)]
    k2 = [None if i % 31 == 0 else ((i * 13) % 41) - 20 for i in range(n)]
    payload = [f"row_{i}" for i in range(n)]
    table = pa.table({
        "id": pa.array(list(range(n)), pa.int64()),
        "k1": pa.array(k1, pa.int64()),
        "k2": pa.array(k2, pa.int64()),
        "payload": pa.array(payload, pa.string()),
    })
    path = tmp_path / "multikey_large_k.parquet"
    pq.write_table(table, path, row_group_size=5000, write_page_index=False)

    with make_runtime(cpu_threads=8, io_threads=4, memory_limit="256 MiB") as rt, qe.Session(
        rt, query_memory_limit="128 MiB"
    ) as s:
        s.register("ref", table)
        s.register("pq", str(path))
        # The scan can use a column to leave out rows, but not a sum.
        for key, late in (("k1", False), ("k1 + 1", True)):
            sql = f"SELECT * FROM {{t}} ORDER BY {key} DESC NULLS LAST, k2 ASC NULLS FIRST LIMIT 1000"
            expected = pa.table(s.sql(sql.format(t="ref")).collect(max_contexts=1))
            for workers in (1, 4, 8):
                res = s.sql(sql.format(t="pq")).collect(max_contexts=workers, profile=True)
                actual = pa.table(res)
                ops = _op_names(res.profile)
                assert actual.equals(expected)
                assert "TopK" in ops and ("Fetch" in ops) == ("RankGather" in ops) == late
