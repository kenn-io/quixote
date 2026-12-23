"""Behavioral tests for the ClickBench harness and all 43 queries against DuckDB."""
from __future__ import annotations

import json
import re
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

    # The metadata cache is a configuration of its own, with its own result file.
    subprocess.run(
        [*suite_cmd, "--runs", "1", "--queries", "0,1", "--engines", "duckdb-metadata-cache",
         "--lock", str(tmp_path / "machine.lock")],
        cwd=REPO_ROOT,
        check=True,
    )
    cached = json.loads((out_dir / "duckdb-metadata-cache-2t.json").read_text())
    assert cached["engine"] == "duckdb-metadata-cache"
    assert cached["settings"]["options"] == {"parquet_metadata_cache": "true"}
    runs = {r["engine"]: r for r in json.loads((out_dir / "suite.json").read_text())["runs"]}
    assert set(runs) == {"duckdb", "duckdb-metadata-cache"}
    assert all(re.fullmatch(r"\d{4}-\d\d-\d\dT[\d:]{8}Z", r["started_utc"]) for r in runs.values())
    assert runs["duckdb-metadata-cache"]["shared"] and str(tmp_path / "machine.lock") not in json.dumps(runs)

    # Unpinned monitoring expands allowed CPUs to include SMT hardware siblings.
    from benchmarks.tpch import cpus as tpch_cpus

    monkeypatch.setattr(tpch_cpus, "allowed_cpus", lambda: [0, 1])
    monkeypatch.setattr(tpch_cpus, "with_siblings", lambda cs: sorted(set(cs) | {c + 64 for c in cs}))
    assert suite.select_monitored_cpus("none", None) == [0, 1, 64, 65]


def test_a_busy_machine_ends_the_run_and_is_not_a_failed_query(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from contextlib import contextmanager

    from benchmarks.clickbench import harness

    asked: list[bool] = []

    class Machine:
        busy = False

        @contextmanager
        def query(self, last: bool = False):
            if self.busy:
                raise RuntimeError("other processes keep the machine busy")
            asked.append(last)
            usage: dict = {}
            yield usage
            usage["wall_s"] = 1.0

    machine = Machine()
    monkeypatch.setattr(harness.Turns, "from_environment", classmethod(lambda _cls: machine))
    monkeypatch.setattr(harness, "load_manifest", lambda _data_dir: {})

    def execute(_qid: int) -> pa.Table:
        raise ValueError("no such column")

    records = harness.time_queries(tmp_path, execute, runs=1, queries=[0, 1], require_all=False)
    assert [(r["status"], r["error"], r["turn"]) for r in records] == [("fail", "ValueError: no such column", {"wall_s": 1.0})] * 2
    assert asked == [False, True]
    machine.busy = True
    with pytest.raises(RuntimeError, match="busy"):
        harness.time_queries(tmp_path, execute, runs=1, queries=[0, 1], require_all=False)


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


def test_clickbench_43_queries_match_duckdb_on_synthetic_parquet(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("duckdb")
    pytest.importorskip("quixote")
    from benchmarks.clickbench import bench_quixote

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

    # Spill paths may not contain links, but the default temporary directory
    # can: on macOS /var is a link to /private/var.
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    linked_scratch = tmp_path / "linked-scratch"
    linked_scratch.symlink_to(scratch, target_is_directory=True)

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
        env={**os.environ, "TMPDIR": str(linked_scratch)},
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

    # With one runtime for all queries, the peak of a query does not contain that of the query before it.
    started = []
    runtime = bench_quixote.qe.Runtime
    monkeypatch.setattr(bench_quixote.qe, "Runtime", lambda **settings: started.append(1) or runtime(**settings))
    report = bench_quixote.run_benchmark(data_dir, query_ids=[32, 0], threads=2, runs=2, one_runtime=True, open_scans=True)
    grouping, count = report["queries"]
    assert len(started) == 1 and report["summary"]["passed"] == 2
    assert 0 <= count["peak_working_bytes"] < grouping["peak_working_bytes"]

    # Without room in memory, a query that may write no temporary files fails. It must not write them quietly.
    tight = {"query_ids": [32], "threads": 1, "runs": 1, "query_memory_limit": "256 KiB", "allow_failures": True}
    kept, spilled = (bench_quixote.run_benchmark(data_dir, max_spill_bytes=limit, **tight)["queries"][0] for limit in ("none", "1 GiB"))
    assert kept["status"] == "fail" and "ResourceLimitError" in kept["error"]
    assert spilled["status"] == "pass" and spilled["total_spilled_bytes"] > 0


def test_chdb_q03_and_q28_adaptations_match_duckdb(tmp_path: Path) -> None:
    """Verify pinned chDB 4.5.1 matches DuckDB on Q03 64-bit sum overflow and Q28 URL extraction."""
    import shutil

    duckdb = pytest.importorskip("duckdb")
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("requires uv to run pinned chdb==4.5.1")

    from benchmarks.clickbench.bench_chdb import chdb_query_sql

    # Four signed 64-bit UserIDs whose sum (> 2**64) overflows signed Int64,
    # plus Referer URLs exercising www. stripping, http/https, empty strings,
    # and an embedded newline where ClickHouse's default RE2 dot_nl=true diverges.
    fixture = pa.table({
        "UserID": pa.array(
            [(1 << 62) + 10, (1 << 62) + 20, (1 << 62) + 30, (1 << 62) + 40,
             (1 << 62) + 50, (1 << 62) + 60, (1 << 62) + 70],
            type=pa.int64(),
        ),
        "Referer": pa.array(
            [
                "https://www.example.com/a/b",
                "http://example.com/c",
                "https://www.example.com/with\nnewline",
                "http://www.sub.example.org/path?x=1",
                "https://sub.example.org/other",
                "not-a-url",
                "",
            ],
            type=pa.string(),
        ),
    })
    parquet_path = tmp_path / "hits.parquet"
    pq.write_table(fixture, parquet_path)

    q03_duck = query_sql(3)
    q28_duck = query_sql(28, byte_length_fn="STRLEN").replace(
        "HAVING COUNT(*) > 100000", "HAVING COUNT(*) >= 1"
    )
    q03_chdb = chdb_query_sql(3)
    q28_chdb = chdb_query_sql(28).replace(
        "HAVING COUNT(*) > 100000", "HAVING COUNT(*) >= 1"
    )

    con = duckdb.connect()
    try:
        con.execute(f"CREATE VIEW hits AS SELECT * FROM read_parquet('{parquet_path.as_posix()}')")
        exp_q03 = con.sql(q03_duck).to_arrow_table()
        exp_q28 = con.sql(q28_duck).to_arrow_table()
    finally:
        con.close()

    q03_out = tmp_path / "chdb_q03.parquet"
    q03_raw_out = tmp_path / "chdb_q03_raw.parquet"
    q28_out = tmp_path / "chdb_q28.parquet"
    q28_dotall_out = tmp_path / "chdb_q28_dotall.parquet"
    q28_dotall = q28_chdb.replace(r"[^\\n]*", ".*")
    runner = (
        "import sys, pyarrow.parquet as pq; "
        "from chdb import session as chdb_session; "
        "pq_path, q03, q03_raw, q28, q28_dot, o3, o3r, o28, o28d = sys.argv[1:10]; "
        "s = chdb_session.Session(); "
        "s.query(f\"CREATE VIEW hits AS SELECT * FROM file('{pq_path}', 'Parquet')\"); "
        "pq.write_table(s.query(q03, 'ArrowTable'), o3); "
        "pq.write_table(s.query(q03_raw, 'ArrowTable'), o3r); "
        "pq.write_table(s.query(q28, 'ArrowTable'), o28); "
        "pq.write_table(s.query(q28_dot, 'ArrowTable'), o28d); "
        "s.close()"
    )
    subprocess.run(
        [
            uv, "run", "--no-project", "--with", "chdb==4.5.1", "--with", "pyarrow==26.0.0",
            "python", "-c", runner,
            parquet_path.as_posix().replace("'", "''"),
            q03_chdb, q03_duck, q28_chdb, q28_dotall,
            str(q03_out), str(q03_raw_out), str(q28_out), str(q28_dotall_out),
        ],
        cwd=REPO_ROOT,
        check=True,
    )

    act_q03 = harness.normalize_sql_result(pq.read_table(q03_out), exp_q03)
    act_q03_raw = harness.normalize_sql_result(pq.read_table(q03_raw_out), exp_q03)
    act_q28 = harness.normalize_sql_result(pq.read_table(q28_out), exp_q28)
    act_q28_dotall = harness.normalize_sql_result(pq.read_table(q28_dotall_out), exp_q28)

    # Confirm the fixture triggers both ClickHouse divergences (Int64 sum overflow
    # in unadapted Q03 and dot_nl=true matching across '\n' in Q28), and that
    # chdb_query_sql() matches DuckDB on both.
    assert not compare_tables(act_q03_raw, exp_q03, CLICKBENCH_SPECS[3]).ok
    assert not compare_tables(act_q28_dotall, exp_q28, CLICKBENCH_SPECS[28]).ok
    assert compare_tables(act_q03, exp_q03, CLICKBENCH_SPECS[3]).ok
    assert compare_tables(act_q28, exp_q28, CLICKBENCH_SPECS[28]).ok
    # Confirm www. stripping merged example.com (2 non-newline rows) while leaving
    # the embedded-newline URL unmatched rather than merging it into example.com.
    by_key = {row["k"]: row["c"] for row in act_q28.to_pylist()}
    assert by_key["example.com"] == 2
    assert by_key["sub.example.org"] == 2
    assert by_key["https://www.example.com/with\nnewline"] == 1
