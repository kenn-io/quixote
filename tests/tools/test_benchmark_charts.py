"""Tests for ClickBench and macOS chart validation and SVG rendering."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys
import xml.etree.ElementTree as ET

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import render_benchmark_charts as charts
from benchmarks.engines import CONFIGURATIONS


def _write_clickbench_suite(
    directory: Path,
    *,
    platform: str = "Linux-7.0.0-x86_64",
    cpu_model: str = "AMD EPYC 7763 64-Core Processor",
    pin: str = "physical",
    other_busy: float | None = 0.05,
    dirty: bool = False,
    threads_list: tuple[int, ...] = (64, 16),
    engines: tuple[tuple[str, str, float], ...] = (
        ("quixote-sql", "0.3.0", 250.0),
        ("duckdb", "2.0.1", 230.0),
        ("datafusion", "55.0.0", 300.0),
    ),
    commit: str = "f" * 40,
    dataset_sha256: str = "a" * 64,
    files_sha256: str | None = "b" * 64,
    cpu_offset: int = 0,
    rows: int = 99997497,
    partitions: int = 100,
) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    runs = []
    for engine, version, base_ms in engines:
        for threads in threads_list:
            scale = 64.0 / threads
            queries = []
            for qid in range(43):
                ms = round(base_ms * scale * (1.0 + qid * 0.01), 3)
                q = {
                    "query": f"Q{qid:02d}",
                    "status": "pass",
                    "median_ms": ms,
                    "samples_ms": [ms, ms, ms],
                }
                if engine == "quixote-sql":
                    q["peak_working_bytes"] = int(4.5 * (1024 ** 3))
                queries.append(q)
            report = {
                "condition": "warm-session", "engine": engine,
                "version": version,
                "threads": threads,
                "runs": 3,
                "dataset": "partitioned-100",
                "rows": 99997497,
                "total_median_ms": round(sum(q["median_ms"] for q in queries), 3),
                "summary": {"passed": 43, "failed": 0, "total": 43},
                "queries": queries,
                **({"settings": {"options": CONFIGURATIONS[engine].options}} if engine in CONFIGURATIONS else {}),
            }
            fname = f"{engine}-{threads}t-warm-session.json"
            raw = (json.dumps(report, indent=2) + "\n").encode()
            (directory / fname).write_bytes(raw)
            runs.append({
                "condition": "warm-session", "engine": engine,
                "threads": threads,
                "status": "ok",
                "elapsed_s": 50.0,
                "other_busy_cpus": other_busy,
                "pinned_cpus": list(range(cpu_offset, cpu_offset + threads)) if pin == "physical" else None,
                "result": fname,
                "sha256": hashlib.sha256(raw).hexdigest(),
            })
    suite = {
        "benchmark": "clickbench",
        "dataset": f"partitioned-{partitions}",
        "rows": rows,
        "partitions": partitions,
        "dataset_sha256": dataset_sha256,
        "files_sha256": files_sha256,
        "source": {"commit": commit, "dirty": dirty},
        "queries": [f"Q{qid:02d}" for qid in range(43)],
        "pin": pin,
        "numa_node": 0 if pin == "physical" else None,
        "condition": "warm-session", "timed_runs": 3,
        "host": {
            "platform": platform,
            "machine": "arm64" if platform.startswith("macOS") else "x86_64",
            "cpu_model": cpu_model,
            "visible_cpus": 18 if platform.startswith("macOS") else 256,
            "python": "3.14.4",
        },
        "runs": runs,
    }
    (directory / "suite.json").write_text(json.dumps(suite, indent=2) + "\n")
    return directory


def test_load_clickbench_rejects_noisy_linux_and_tampered_report(tmp_path):
    noisy = _write_clickbench_suite(tmp_path / "noisy", other_busy=5.0, threads_list=(64,))
    with pytest.raises(ValueError, match="other processes used"):
        charts.load_clickbench(noisy, publication=True)

    valid = _write_clickbench_suite(tmp_path / "valid", other_busy=0.05, threads_list=(64,))
    data = charts.load_clickbench(valid, publication=True)
    assert set(data["totals"]) == {"quixote-sql", "duckdb", "datafusion"}

    target = valid / "duckdb-64t-warm-session.json"
    target.write_text(target.read_text() + " ")
    with pytest.raises(ValueError, match="contents differ"):
        charts.load_clickbench(valid, publication=True)


def test_a_clickbench_sweep_can_be_drawn_for_its_owner(tmp_path):
    import publish_benchmarks

    sweep = _write_clickbench_suite(tmp_path / "sweep", dirty=True, threads_list=(64, 16))
    suite = json.loads((sweep / "suite.json").read_text())
    suite["rewrite"] = {"parquet_version": "V2", "writer": "duckdb 2.1"}
    (sweep / "suite.json").write_text(json.dumps(suite))
    drawing = ET.fromstring(publish_benchmarks.local_chart(sweep, "dark"))
    texts = " ".join(node.text for node in drawing.iter("{http://www.w3.org/2000/svg}text"))
    assert "ClickBench by thread count" in texts
    assert "Parquet V2 files by duckdb 2.1. Source ffffffffff with uncommitted changes." in texts


def test_format_comparison_requires_matching_verified_runs(tmp_path):
    sweep = _write_clickbench_suite(tmp_path / "sweep", threads_list=(16,), engines=(
        ("quixote-sql", "0.4.1", 220.0), ("quixote-sql-vortex", "0.4.1", 215.0),
    ))
    data = charts.load_clickbench(sweep)
    with pytest.raises(ValueError, match="Vortex"):
        charts.format_comparison_threads(data, data)
    data["suite"]["vortex_sha256"] = "d" * 64
    other = charts.load_clickbench(sweep)
    other["suite"]["vortex_sha256"] = "e" * 64
    other["suite"]["source"]["commit"] = "a" * 40
    with pytest.raises(ValueError, match="source"):
        charts.format_comparison_threads(data, other)
    other["suite"]["source"] = data["suite"]["source"]
    other["placements"][16] = list(range(16, 32))
    with pytest.raises(ValueError, match="cores"):
        charts.format_comparison_threads(data, other)


def test_format_scaling_svg_renders_shared_counts(tmp_path):
    tpch_sweep = _write_clickbench_suite(
        tmp_path / "tpch_like",
        threads_list=(64, 16),
        engines=(("quixote-sql", "0.4.1", 310.0), ("quixote-sql-vortex", "0.4.1", 280.0)),
    )
    cb_sweep = _write_clickbench_suite(
        tmp_path / "cb_like",
        threads_list=(64, 16),
        engines=(("quixote-sql", "0.4.1", 260.0), ("quixote-sql-vortex", "0.4.1", 240.0)),
    )
    tpch = charts.load_clickbench(tpch_sweep)
    cb = charts.load_clickbench(cb_sweep)
    tpch["suite"]["data_scale"] = "100"
    for data in (tpch, cb):
        data["suite"]["vortex_sha256"] = "d" * 64
        data["suite"]["timed_runs"] = 3
        data["suite"]["numa_node"] = 0
        data["suite"]["io_threads"] = 8
        data["suite"]["memory_limit"] = "96 GiB"
        data["suite"]["query_memory_limit"] = "16 GiB"
    for threads in (16, 64):
        for engine, fmt in (("quixote-sql", "parquet"), ("quixote-sql-vortex", "vortex")):
            rep = tpch["reports"][engine][threads]
            rep["frontend"] = "sql"
            rep["file_format"] = fmt
            rep["summary"] = {"simd_ok": True}
    assert charts.format_comparison_common_threads(tpch, cb) == [16, 64]
    svg = charts.render_format_scaling_svg(tpch, cb, "light")
    assert "Parquet and Vortex from 16 to 64 cores" in svg
    assert ">16c<" in svg and ">64c<" in svg
    assert "TPC-H SF 100" in svg and "ClickBench" in svg
    ET.fromstring(svg)
