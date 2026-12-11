"""Behavioral tests for the ClickBench harness and all 43 queries against DuckDB."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from benchmarks.clickbench import harness, suite  # noqa: E402
from benchmarks.clickbench.compare import compare_tables  # noqa: E402
from benchmarks.clickbench.spec import CLICKBENCH_SPECS, ClickBenchQuerySpec, query_sql  # noqa: E402


def test_clickbench_spec_covers_all_43_queries() -> None:
    assert sorted(CLICKBENCH_SPECS) == list(range(43))
    assert "STRLEN(" in query_sql(27, byte_length_fn="STRLEN")
    assert "OCTET_LENGTH(" in query_sql(27)
    assert "STRLEN(" in query_sql(28, byte_length_fn="STRLEN")


def test_compare_tables_enforces_exact_and_tie_safe_contracts() -> None:
    spec_scalar = CLICKBENCH_SPECS[0]
    exp = pa.table({"c": pa.array([100], type=pa.int64())})
    wrong = pa.table({"c": pa.array([99], type=pa.int64())})
    assert compare_tables(exp, exp, spec_scalar).ok
    assert not compare_tables(wrong, exp, spec_scalar).ok

    spec_top3 = ClickBenchQuerySpec(99, "SELECT k, c ...", order_by=((1, True),), limit=3)
    expected = pa.table({"k": ["a", "b", "c"], "c": [10, 5, 5]})
    tied_cutoff = pa.table({"k": ["a", "d", "e"], "c": [10, 5, 5]})
    wrong_top = pa.table({"k": ["z", "b", "c"], "c": [10, 5, 5]})
    wrong_order = pa.table({"k": ["b", "a", "c"], "c": [5, 10, 5]})
    wrong_cutoff_score = pa.table({"k": ["a", "b", "c"], "c": [10, 5, 4]})

    assert compare_tables(tied_cutoff, expected, spec_top3).ok
    assert not compare_tables(wrong_top, expected, spec_top3).ok
    assert not compare_tables(wrong_order, expected, spec_top3).ok
    assert not compare_tables(wrong_cutoff_score, expected, spec_top3).ok

    spec_q26 = CLICKBENCH_SPECS[26]
    exp_q26 = pa.table({"SearchPhrase": ["alpha", "beta"]})
    swapped_q26 = pa.table({"SearchPhrase": ["beta", "alpha"]})
    assert compare_tables(exp_q26, exp_q26, spec_q26).ok
    assert not compare_tables(swapped_q26, exp_q26, spec_q26).ok


def test_compare_q24_validates_event_time_groups_and_boundary_ties() -> None:
    spec_q24 = CLICKBENCH_SPECS[24]
    ref = pa.table({
        "EventTime": pa.array([1, 2, 2, 3, 3, 3], type=pa.int64()),
        "SearchPhrase": ["p1", "p2a", "p2b", "p3a", "p3b", "p3c"],
    })
    exp = pa.table({"SearchPhrase": ["p1", "p2a", "p2b", "p3a"]})

    # Reordering within equal EventTime and picking a legal tie at the cutoff pass.
    legal = pa.table({"SearchPhrase": ["p1", "p2b", "p2a", "p3c"]})
    assert compare_tables(legal, exp, spec_q24, reference=ref).ok

    # Fabricated phrase, reversed distinct groups, and duplicate over-count must fail.
    fabricated = pa.table({"SearchPhrase": ["p1", "p2a", "p2b", "fake"]})
    reversed_groups = pa.table({"SearchPhrase": ["p2a", "p2b", "p1", "p3a"]})
    dup_phrase = pa.table({"SearchPhrase": ["p1", "p2a", "p2a", "p3a"]})
    assert not compare_tables(fabricated, exp, spec_q24, reference=ref).ok
    assert not compare_tables(reversed_groups, exp, spec_q24, reference=ref).ok
    assert not compare_tables(dup_phrase, exp, spec_q24, reference=ref).ok


def test_compare_limit_offset_validates_unsplit_and_split_boundaries() -> None:
    # Q42 shape: OFFSET 1000 with unique keys (neither boundary split) checks all columns.
    spec_q42 = CLICKBENCH_SPECS[42]
    exp_q42 = pa.table({"m": [10, 11, 12], "c": [5, 8, 3]})
    bad_first = pa.table({"m": [10, 11, 12], "c": [999, 8, 3]})
    bad_last = pa.table({"m": [10, 11, 12], "c": [5, 8, 999]})
    assert compare_tables(exp_q42, exp_q42, spec_q42, boundary_splits=(False, False)).ok
    assert not compare_tables(bad_first, exp_q42, spec_q42, boundary_splits=(False, False)).ok
    assert not compare_tables(bad_last, exp_q42, spec_q42, boundary_splits=(False, False)).ok

    # Without OFFSET, returning fewer rows than LIMIT must compare complete rows.
    spec_top5 = ClickBenchQuerySpec(98, "SELECT k, c ...", order_by=((1, True),), limit=5)
    exp_short = pa.table({"k": ["a", "b"], "c": [10, 5]})
    bad_short = pa.table({"k": ["a", "wrong"], "c": [10, 5]})
    assert compare_tables(exp_short, exp_short, spec_top5).ok
    assert not compare_tables(bad_short, exp_short, spec_top5).ok

    # Split boundary with reference checks membership and duplicate counts.
    spec_off = ClickBenchQuerySpec(97, "SELECT k, c ...", order_by=((1, True),), limit=3, offset=1)
    exp_off = pa.table({"k": ["b", "c", "d"], "c": [10, 5, 2]})
    ref_off = pa.table({"k": ["a", "b", "d", "e"], "c": [10, 10, 2, 2]})
    legal_alt = pa.table({"k": ["a", "c", "e"], "c": [10, 5, 2]})
    illegal_alt = pa.table({"k": ["z", "c", "e"], "c": [10, 5, 2]})
    assert compare_tables(legal_alt, exp_off, spec_off, reference=ref_off, boundary_splits=(True, True)).ok
    assert not compare_tables(illegal_alt, exp_off, spec_off, reference=ref_off, boundary_splits=(True, True)).ok


def test_compare_streamed_parquet_reference_validates_membership_and_duplicates(tmp_path: Path) -> None:
    # Write a multi-row-group Parquet reference file mimicking a large count-1
    # tie group (such as Q32) and verify streamed validation via reference_path.
    ref_path = tmp_path / "q32_ref.parquet"
    ref_tbl = pa.table({
        "WatchID": pa.array(list(range(1000)) + [42], type=pa.int64()),
        "ClientIP": pa.array([i % 17 for i in range(1000)] + [42 % 17], type=pa.int32()),
        "c": pa.array([1] * 1001, type=pa.int64()),
    })
    pq.write_table(ref_tbl, ref_path, row_group_size=128)
    spec = ClickBenchQuerySpec(96, "SELECT ...", order_by=((2, True),), limit=3)
    exp = pa.table({
        "WatchID": pa.array([1, 2, 3], type=pa.int64()),
        "ClientIP": pa.array([1, 2, 3], type=pa.int32()),
        "c": pa.array([1, 1, 1], type=pa.int64()),
    })
    # Duplicate (42, 42%17, 1) appears twice in reference -> legal.
    legal_dup = pa.table({
        "WatchID": pa.array([42, 42, 999], type=pa.int64()),
        "ClientIP": pa.array([42 % 17, 42 % 17, 999 % 17], type=pa.int32()),
        "c": pa.array([1, 1, 1], type=pa.int64()),
    })
    # (7, 7, 1) appears only once in reference -> returning it twice must fail.
    over_dup = pa.table({
        "WatchID": pa.array([7, 7, 999], type=pa.int64()),
        "ClientIP": pa.array([7, 7, 999 % 17], type=pa.int32()),
        "c": pa.array([1, 1, 1], type=pa.int64()),
    })
    # Fabricated row not in reference must fail.
    missing = pa.table({
        "WatchID": pa.array([999999, 1, 2], type=pa.int64()),
        "ClientIP": pa.array([0, 1, 2], type=pa.int32()),
        "c": pa.array([1, 1, 1], type=pa.int64()),
    })
    assert compare_tables(legal_dup, exp, spec, reference_path=ref_path, boundary_splits=(False, True)).ok
    assert not compare_tables(over_dup, exp, spec, reference_path=ref_path, boundary_splits=(False, True)).ok
    assert not compare_tables(missing, exp, spec, reference_path=ref_path, boundary_splits=(False, True)).ok


def test_prepare_rejects_nonempty_dir_and_overwrite_removes_stale_partitions(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    data_dir = tmp_path / "dataset"
    prep = [sys.executable, str(REPO_ROOT / "benchmarks/clickbench/prepare.py"), str(data_dir)]

    subprocess.run([*prep, "--synthetic-rows", "400", "--partitions", "4", "--threads", "2"], cwd=REPO_ROOT, check=True)
    assert len(list((data_dir / "tables" / "hits").glob("*.parquet"))) == 4

    # Reusing a populated directory without --overwrite must fail and leave files intact.
    res = subprocess.run(
        [*prep, "--synthetic-rows", "200", "--partitions", "2", "--threads", "2"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert res.returncode != 0
    assert harness.load_manifest(data_dir)["rows"] == 400

    # With --overwrite and fewer partitions, stale partitions are removed cleanly.
    subprocess.run(
        [*prep, "--synthetic-rows", "200", "--partitions", "2", "--threads", "2", "--overwrite"],
        cwd=REPO_ROOT,
        check=True,
    )
    files = sorted((data_dir / "tables" / "hits").glob("*.parquet"))
    assert [f.name for f in files] == ["hits_00.parquet", "hits_01.parquet"]
    manifest = harness.load_manifest(data_dir)
    assert manifest["rows"] == 200
    assert manifest["partitions"] == 2
    assert pq.read_table(data_dir / "golden" / "q00.parquet").column(0).to_pylist() == [200]
    assert "reference" in manifest["queries"]["Q24"]


def test_suite_resume_rejects_incompatible_provenance_and_unpinned_monitors_siblings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("duckdb")
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "out"
    subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "benchmarks/clickbench/prepare.py"),
            str(data_dir),
            "--synthetic-rows", "200",
            "--partitions", "2",
            "--threads", "2",
        ],
        cwd=REPO_ROOT,
        check=True,
    )
    suite_cmd = [
        sys.executable,
        str(REPO_ROOT / "benchmarks/clickbench/suite.py"),
        "--data-dir", str(data_dir),
        "--out-dir", str(out_dir),
        "--engines", "duckdb",
        "--threads", "2",
        "--pin", "none",
    ]
    subprocess.run([*suite_cmd, "--runs", "1", "--queries", "0,1"], cwd=REPO_ROOT, check=True)
    before = (out_dir / "suite.json").read_text()

    # Different query subset of the same size must be rejected without mutating suite.json.
    bad_queries = subprocess.run(
        [*suite_cmd, "--runs", "1", "--queries", "2,3"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert bad_queries.returncode != 0
    assert (out_dir / "suite.json").read_text() == before

    # Different run count must also be rejected without mutating suite.json.
    bad_runs = subprocess.run(
        [*suite_cmd, "--runs", "2", "--queries", "0,1"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert bad_runs.returncode != 0
    assert (out_dir / "suite.json").read_text() == before

    # Identical settings resume cleanly and skip the completed run.
    ok_resume = subprocess.run(
        [*suite_cmd, "--runs", "1", "--queries", "0,1"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "skipping completed duckdb-2t.json" in ok_resume.stdout

    # Unpinned monitoring expands allowed CPUs to include SMT hardware siblings.
    from benchmarks.tpch import cpus as tpch_cpus

    monkeypatch.setattr(tpch_cpus, "allowed_cpus", lambda: [0, 1])
    monkeypatch.setattr(tpch_cpus, "with_siblings", lambda cs: sorted(set(cs) | {c + 64 for c in cs}))
    assert suite.select_monitored_cpus("none", None) == [0, 1, 64, 65]


def test_suite_summarize_reports_query_subset_and_counts(tmp_path: Path) -> None:
    report = {
        "engine": "quixote-sql",
        "threads": 8,
        "total_median_ms": 1250.0,
        "summary": {"passed": 2, "failed": 0, "total": 2},
    }
    report_path = tmp_path / "quixote-sql-8t.json"
    raw = json.dumps(report).encode()
    report_path.write_bytes(raw)
    import hashlib
    manifest = {
        "dataset": "synthetic",
        "rows": 1200,
        "host": {"cpu_model": "TestCPU"},
        "timed_runs": 1,
        "queries": ["Q00", "Q05"],
        "source": {"commit": "0123456789abcdef", "dirty": False},
        "pin": "none",
        "runs": [
            {
                "engine": "quixote-sql",
                "threads": 8,
                "status": "ok",
                "result": report_path.name,
                "sha256": hashlib.sha256(raw).hexdigest(),
            }
        ],
    }
    (tmp_path / "suite.json").write_text(json.dumps(manifest))
    summary = suite.summarize(tmp_path)
    assert "2/43 queries (Q00, Q05)" in summary
    assert "| 8 | 1.25 s (2/2) |" in summary


def test_bench_quixote_no_warmup_skips_extra_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("quixote")
    from benchmarks.clickbench import bench_quixote

    hits_dir = tmp_path / "tables" / "hits"
    golden_dir = tmp_path / "golden"
    hits_dir.mkdir(parents=True)
    golden_dir.mkdir(parents=True)
    (hits_dir / "hits_00.parquet").write_bytes(b"stub")
    golden_table = pa.table({"c": pa.array([42], type=pa.int64())})
    pq.write_table(golden_table, golden_dir / "q00.parquet")
    manifest = {
        "benchmark": "clickbench",
        "dataset": "synthetic-42",
        "rows": 42,
        "partitions": 1,
        "queries": {"Q00": {"file": "golden/q00.parquet"}},
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    timings = iter([100.0, 200.0, 300.0, 400.0, 500.0])
    calls: list[int] = []

    def fake_run_once(*args, **kwargs):
        calls.append(1)
        ms = next(timings)
        return golden_table, {
            "wall_ms": ms,
            "cpu_ms": ms,
            "peak_working_bytes": 1024,
            "peak_reserved_bytes": 1024,
            "peak_spilled_bytes": 0,
            "total_spilled_bytes": 0,
        }

    monkeypatch.setattr(bench_quixote, "_run_once", fake_run_once)

    rep_warm = bench_quixote.run_benchmark(tmp_path, query_ids=[0], runs=1, warmup=True)
    assert len(calls) == 2
    assert rep_warm["queries"][0]["median_ms"] == 200.0

    calls.clear()
    rep_nowarm = bench_quixote.run_benchmark(tmp_path, query_ids=[0], runs=1, warmup=False)
    assert len(calls) == 1
    assert rep_nowarm["queries"][0]["median_ms"] == 300.0

    calls.clear()
    rep_nowarm2 = bench_quixote.run_benchmark(tmp_path, query_ids=[0], runs=2, warmup=False)
    assert len(calls) == 2
    assert rep_nowarm2["queries"][0]["median_ms"] == 450.0


def test_suite_is_complete_report_handles_warmup_setting(tmp_path: Path) -> None:
    import hashlib

    base_settings = {
        "io_threads": 4,
        "memory_limit": "64GiB",
        "query_memory_limit": "16GiB",
        "max_spill_bytes": "64GiB",
    }

    def _write_case(name: str, settings: dict) -> tuple[Path, list[dict]]:
        report = {
            "benchmark": "clickbench",
            "engine": "quixote-sql",
            "version": "0.3.0",
            "dataset": "synthetic-400",
            "rows": 400,
            "threads": 8,
            "runs": 1,
            "settings": settings,
            "total_median_ms": 100.0,
            "summary": {"passed": 1, "failed": 0, "total": 1},
            "queries": [{"query": "Q00", "status": "pass", "median_ms": 100.0}],
        }
        rpath = tmp_path / name
        raw = json.dumps(report).encode()
        rpath.write_bytes(raw)
        manifest_runs = [{
            "engine": "quixote-sql",
            "threads": 8,
            "status": "ok",
            "result": rpath.name,
            "sha256": hashlib.sha256(raw).hexdigest(),
        }]
        return rpath, manifest_runs

    expected = {**base_settings, "warmup": True}

    # Default report with explicit warmup=True resumes cleanly.
    p_warm, m_warm = _write_case("warm.json", {**base_settings, "warmup": True})
    assert suite.is_complete_report(
        p_warm, "quixote-sql", 8, expected_queries=["Q00"], expected_runs=1,
        expected_dataset="synthetic-400", expected_rows=400, expected_settings=expected,
        manifest_runs=m_warm, allow_failures=False,
    )

    # Legacy report omitting warmup is treated as warmup=True and resumes cleanly.
    p_legacy, m_legacy = _write_case("legacy.json", dict(base_settings))
    assert suite.is_complete_report(
        p_legacy, "quixote-sql", 8, expected_queries=["Q00"], expected_runs=1,
        expected_dataset="synthetic-400", expected_rows=400, expected_settings=expected,
        manifest_runs=m_legacy, allow_failures=False,
    )

    # Report recorded with warmup=False is rejected when warmup=True is expected.
    p_nowarm, m_nowarm = _write_case("nowarm.json", {**base_settings, "warmup": False})
    assert not suite.is_complete_report(
        p_nowarm, "quixote-sql", 8, expected_queries=["Q00"], expected_runs=1,
        expected_dataset="synthetic-400", expected_rows=400, expected_settings=expected,
        manifest_runs=m_nowarm, allow_failures=False,
    )

    # Incompatible memory setting is still rejected.
    p_mem, m_mem = _write_case("mem.json", {**base_settings, "memory_limit": "32GiB", "warmup": True})
    assert not suite.is_complete_report(
        p_mem, "quixote-sql", 8, expected_queries=["Q00"], expected_runs=1,
        expected_dataset="synthetic-400", expected_rows=400, expected_settings=expected,
        manifest_runs=m_mem, allow_failures=False,
    )


def test_clickbench_43_queries_match_duckdb_on_synthetic_parquet(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    pytest.importorskip("quixote")
    if not os.getenv("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")

    data_dir = tmp_path / "clickbench-synth"
    subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "benchmarks/clickbench/prepare.py"),
            str(data_dir),
            "--synthetic-rows", "1200",
            "--partitions", "2",
            "--row-group-size", "300",
            "--threads", "2",
        ],
        cwd=REPO_ROOT,
        check=True,
    )
    manifest = harness.load_manifest(data_dir)
    assert manifest["rows"] == 1200
    assert manifest["partitions"] == 2
    assert len(manifest["queries"]) == 43

    out_json = tmp_path / "quixote-sql.json"
    subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "benchmarks/clickbench/bench_quixote.py"),
            "--data-dir", str(data_dir),
            "--threads", "2",
            "--io-threads", "2",
            "--runs", "1",
            "--memory-limit", "2GiB",
            "--query-memory-limit", "1GiB",
            "--out", str(out_json),
        ],
        cwd=REPO_ROOT,
        check=True,
    )
    report = json.loads(out_json.read_text())
    assert report["engine"] == "quixote-sql"
    assert report["summary"] == {"passed": 43, "failed": 0, "total": 43}
    for rec in report["queries"]:
        assert rec["status"] == "pass"
        assert rec["peak_working_bytes"] >= 0
        golden = pq.read_table(data_dir / "golden" / f"{rec['query'].lower()}.parquet")
        assert rec["rows"] == golden.num_rows
