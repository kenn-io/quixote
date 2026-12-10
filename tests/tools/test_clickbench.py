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

from benchmarks.clickbench import harness  # noqa: E402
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
