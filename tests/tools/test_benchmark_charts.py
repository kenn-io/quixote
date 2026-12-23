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
from benchmarks.clickbench.suite import DEFAULT_ENGINES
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


def test_the_engines_of_a_default_sweep_can_be_drawn(tmp_path: Path) -> None:
    sweep = _write_clickbench_suite(tmp_path / "sweep", engines=tuple((engine, "1.0", 250.0) for engine in DEFAULT_ENGINES))
    data = charts.load_clickbench(sweep)
    assert set(data["totals"]) == {"quixote-sql", "duckdb", "datafusion", "chdb"}
    for svg in (charts.render_clickbench_scaling_svg(data, "light"), charts.render_clickbench_summary_svg([("Host", "64c", data, 64)], "light")):
        assert "Quixote SQL fffffff (opened scans)" in svg


def test_clickbench_charts_name_settings_and_refuse_mixed_ones(tmp_path: Path) -> None:
    engines = (("quixote-sql", "0.3.0", 250.0), ("duckdb-metadata-cache", "2.0.1", 220.0))
    cached = charts.load_clickbench(_write_clickbench_suite(tmp_path / "cached", engines=engines))
    assert set(cached["totals"]) == {"quixote-sql", "duckdb"}
    named = "DuckDB 2.0.1 (parquet_metadata_cache = true)"
    assert named in charts.render_clickbench_scaling_svg(cached, "light")
    assert named in charts.render_clickbench_summary_svg([("Host A", "64c", cached, 64)], "light")

    defaults = charts.load_clickbench(_write_clickbench_suite(tmp_path / "defaults"))
    with pytest.raises(ValueError, match="default settings.*differs from.*parquet_metadata_cache"):
        charts.render_clickbench_summary_svg([("Host A", "64c", cached, 64), ("Host B", "64c", defaults, 64)], "light")

    # An engine that the first panel lacks is still compared and named.
    alone = charts.load_clickbench(_write_clickbench_suite(tmp_path / "alone", engines=engines[:1]))
    first = ("Host C", "64c", alone, 64)
    assert named in charts.render_clickbench_summary_svg([first, ("Host A", "64c", cached, 64)], "light")
    with pytest.raises(ValueError, match="default settings.*differs from.*parquet_metadata_cache"):
        charts.render_clickbench_summary_svg(
            [first, ("Host A", "64c", cached, 64), ("Host B", "64c", defaults, 64)], "light")


def test_summary_panels_must_have_read_the_same_files(tmp_path: Path) -> None:
    def panel(name: str, **hashes) -> tuple:
        return name, "64c", charts.load_clickbench(_write_clickbench_suite(tmp_path / name, **hashes)), 64

    # The hash of a whole dataset covers reference answers, which differ between machines.
    first, same_files = panel("a"), panel("b", dataset_sha256="c" * 64)
    assert "a" in charts.render_clickbench_summary_svg([first, same_files], "light")
    for other in (panel("other", files_sha256="d" * 64), panel("unknown", files_sha256=None)):
        assert charts._files_label(other[2]["suite"]) == charts._files_label(first[2]["suite"])
        with pytest.raises(ValueError, match="did not read the files of the first panel"):
            charts.render_clickbench_summary_svg([first, other], "light")


def test_an_excluded_configuration_leaves_every_chart_and_panel(tmp_path: Path, monkeypatch) -> None:
    both = (("quixote-sql", "0.3.0", 250.0), ("duckdb", "2.0.1", 230.0), ("duckdb-metadata-cache", "2.0.1", 220.0))
    hosts = [_write_clickbench_suite(tmp_path / name, engines=both) for name in ("host-a", "host-b")]
    summary = [arg for host in hosts for arg in ("--clickbench-summary", f"{host}|64|{host.name}|64c")]

    def draw(*options: str) -> dict[str, str]:
        out = tmp_path / f"out-{len(options)}"
        monkeypatch.setattr(sys, "argv", ["render", "--out-dir", str(out), *options])
        charts.main()
        return {path.name: path.read_text() for path in out.glob("*-light.svg")}

    with pytest.raises(ValueError, match="duckdb and duckdb-metadata-cache; leave out all but one"):
        draw(*summary)
    alone = draw(*summary, "--exclude-engine", "duckdb")
    together = draw(*summary, "--exclude-engine", "duckdb", "--clickbench-scaling-dir", str(hosts[0]))
    assert (set(alone), len(together)) == ({"clickbench-summary-light.svg"}, 2)
    assert all("DuckDB 2.0.1 (parquet_metadata_cache = true)" in svg for svg in (*alone.values(), *together.values()))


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


def test_format_comparison_requires_matching_verified_runs(tmp_path):
    sweep = _write_clickbench_suite(tmp_path / "sweep", threads_list=(16,), engines=(
        ("quixote-sql", "0.4.1", 220.0), ("quixote-sql-vortex", "0.4.1", 215.0),
    ))
    data = charts._load_single_clickbench(sweep)
    with pytest.raises(ValueError, match="Vortex"):
        charts.format_comparison_threads(data, data)
    data["suite"]["vortex_sha256"] = "d" * 64
    other = charts._load_single_clickbench(sweep)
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
    tpch = charts._load_single_clickbench(tpch_sweep)
    cb = charts._load_single_clickbench(cb_sweep)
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


def test_clickbench_macos_and_svg_rendering(tmp_path):
    epyc = _write_clickbench_suite(tmp_path / "epyc", other_busy=0.05, threads_list=(64, 16))
    macos = _write_clickbench_suite(
        tmp_path / "m5max",
        platform="macOS-27.2.1-arm64",
        cpu_model="arm",
        pin="none",
        other_busy=0.05,
        threads_list=(18,),
    )
    epyc_data = charts.load_clickbench(epyc, publication=True)
    m5_data = charts.load_clickbench(macos, publication=True)

    for mode in ("light", "dark"):
        summary_svg = charts.render_clickbench_summary_svg(
            [
                ("Linux server", "AMD EPYC 7763 · 64 cores", epyc_data, 64),
                ("Apple M5 Max", "18 cores · macOS", m5_data, 18),
            ],
            mode,
        )
        ET.fromstring(summary_svg)
        assert "ClickBench total time (43 queries, ~100M rows)" in summary_svg
        assert "AMD EPYC 7763" in summary_svg
        assert "Apple M5 Max" in summary_svg
        assert "4.5 GiB peak" in summary_svg

        scaling_svg = charts.render_clickbench_scaling_svg(epyc_data, mode)
        ET.fromstring(scaling_svg)
        assert "ClickBench total time by core count (43 queries)" in scaling_svg
        assert "AMD EPYC 7763" in scaling_svg
        assert "43/43 verified" in scaling_svg


def test_tpch_macos_supports_cpu_label(tmp_path, monkeypatch):
    suite_dir = tmp_path / "m5max-tpch"
    suite_dir.mkdir()
    runs = []
    for engine, version, base_ms in (
        ("quixote", "0.3.0", 700.0),
        ("quixote-sql", "0.3.0", 780.0),
        ("duckdb", "2.0.1", 1200.0),
    ):
        queries = [
            {
                "query": f"Q{i:02d}",
                "status": "pass",
                "median_ms": base_ms,
                "samples_ms": [base_ms, base_ms, base_ms],
                **({"peak_working_bytes": int(1.5 * (1024 ** 3))} if engine.startswith("quixote") else {}),
            }
            for i in range(1, 23)
        ]
        report = {
            "condition": "warm-session", "engine": engine,
            "version": version,
            "threads": 18,
            "runs": 3,
            "total_median_ms": round(sum(q["median_ms"] for q in queries), 3),
            "query_memory_limit": "8 GiB" if engine.startswith("quixote") else None,
            "queries": queries,
        }
        fname = f"{engine}-18t-warm-session.json"
        raw = (json.dumps(report, indent=2) + "\n").encode()
        (suite_dir / fname).write_bytes(raw)
        runs.append({
            "condition": "warm-session", "engine": engine,
            "threads": 18,
            "cpus": [],
            "wall_s": 50.0,
            "other_cpu_s": 100.0,  # Two CPUs, which a laptop may have.
            "watched": "socket",
            "result": fname,
            "sha256": hashlib.sha256(raw).hexdigest(),
        })
    suite = {
        "data_scale": "100",
        "dataset_sha256": "b" * 64,
        "source": {"commit": "e" * 40, "dirty": False},
        "pin": "none",
        "numa_node": None,
        "condition": "warm-session", "timed_runs": 3,
        "host": {
            "platform": "macOS-27.2.1-arm64",
            "machine": "arm64",
            "cpu_model": "arm",
            "visible_cpus": 18,
            "python": "3.14.4",
        },
        "runs": runs,
    }
    (suite_dir / "suite.json").write_text(json.dumps(suite, indent=2) + "\n")

    out_dir = tmp_path / "assets"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "render_benchmark_charts.py",
            "--scaling-dir", str(suite_dir),
            "--prefix", "tpch-sf100-m5max",
            "--cpu-label", "Apple M5 Max",
            "--no-scaling",
            "--out-dir", str(out_dir),
        ],
    )
    charts.main()
    assert not (out_dir / "tpch-sf100-m5max-scaling-light.svg").exists()
    summary = (out_dir / "tpch-sf100-m5max-18c-summary-light.svg").read_text()
    queries_svg = (out_dir / "tpch-sf100-m5max-18c-queries-light.svg").read_text()
    ET.fromstring(summary)
    ET.fromstring(queries_svg)
    assert "Apple M5 Max" in summary
    assert "other processes at most 11.1%" in summary  # 2 of 18.
    assert "Apple M5 Max" in queries_svg


def test_load_clickbench_baseline_overlay_and_mismatches(tmp_path, monkeypatch):
    baseline = _write_clickbench_suite(
        tmp_path / "base",
        commit="a" * 40,
        threads_list=(64, 16),
    )
    primary = _write_clickbench_suite(
        tmp_path / "new",
        commit="9" * 40,
        threads_list=(64, 16),
        engines=(("quixote-sql", "0.3.0", 200.0),),
    )
    merged = charts.load_clickbench(primary, publication=True, baseline_dir=baseline)
    assert set(merged["totals"]) == {"quixote-sql", "duckdb", "datafusion"}
    assert merged["commits"]["quixote-sql"] == "9" * 40
    assert merged["commits"]["duckdb"] == "a" * 40
    assert merged["totals"]["quixote-sql"][64] < charts.load_clickbench(baseline)["totals"]["quixote-sql"][64]

    bad_hash = _write_clickbench_suite(tmp_path / "bad-hash", dataset_sha256="b" * 64, threads_list=(64, 16))
    with pytest.raises(ValueError, match="dataset_sha256"):
        charts.load_clickbench(primary, publication=True, baseline_dir=bad_hash)

    bad_cpu = _write_clickbench_suite(tmp_path / "bad-cpu", cpu_model="Other CPU", threads_list=(64, 16))
    with pytest.raises(ValueError, match="host.cpu_model"):
        charts.load_clickbench(primary, publication=True, baseline_dir=bad_cpu)

    bad_pin = _write_clickbench_suite(tmp_path / "bad-pin", cpu_offset=64, threads_list=(64, 16))
    with pytest.raises(ValueError, match="bound to different CPUs"):
        charts.load_clickbench(primary, publication=True, baseline_dir=bad_pin)

    out_dir = tmp_path / "cb-assets"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "render_benchmark_charts.py",
            "--clickbench-scaling-dir", str(primary),
            "--baseline-dir", str(baseline),
            "--clickbench-summary", f"{primary}|64|Linux server|EPYC 7763 · 64 cores|{baseline}",
            "--out-dir", str(out_dir),
        ],
    )
    charts.main()
    scaling_svg = (out_dir / "clickbench-scaling-dark.svg").read_text()
    summary_svg = (out_dir / "clickbench-summary-dark.svg").read_text()
    ET.fromstring(scaling_svg)
    ET.fromstring(summary_svg)
    assert "Quixote SQL 9999999" in scaling_svg
    assert "Quixote SQL 9999999" in summary_svg
    assert "DuckDB 2.0.1" in summary_svg
    assert "DataFusion 55.0.0" in summary_svg


def test_clickbench_xml_escaping_dynamic_size_and_panel_consistency(tmp_path):
    synth = _write_clickbench_suite(
        tmp_path / "synth",
        commit="1" * 40,
        threads_list=(16, 8),
        rows=4000,
        partitions=4,
    )
    other_rev = _write_clickbench_suite(
        tmp_path / "other-rev",
        commit="2" * 40,
        threads_list=(16, 8),
        rows=4000,
        partitions=4,
    )
    synth_data = charts.load_clickbench(synth, publication=True)
    other_data = charts.load_clickbench(other_rev, publication=True)

    summary_svg = charts.render_clickbench_summary_svg(
        [("R&D <Lab>", "x86 & NEON", synth_data, 16)],
        "dark",
    )
    ET.fromstring(summary_svg)
    assert "4,000 rows" in summary_svg
    assert "4-file Zstd Parquet" in summary_svg
    assert "R&amp;D &lt;Lab&gt;" in summary_svg

    scaling_svg = charts.render_clickbench_scaling_svg(synth_data, "dark", cpu_label="R&D <CPU>")
    ET.fromstring(scaling_svg)
    assert "4,000-row Parquet files" in scaling_svg
    assert "4-file Zstd Parquet" in scaling_svg
    assert "R&amp;D &lt;CPU&gt;" in scaling_svg

    with pytest.raises(ValueError, match="differs from"):
        charts.render_clickbench_summary_svg(
            [("Host A", "16c", synth_data, 16), ("Host B", "16c", other_data, 16)],
            "dark",
        )


def test_clickbench_dirty_annotation_and_uneven_max_threads(tmp_path):
    dirty = _write_clickbench_suite(
        tmp_path / "dirty",
        commit="3" * 40,
        dirty=True,
        threads_list=(64, 16),
        engines=(("quixote-sql", "0.3.0", 200.0),),
    )
    partial_base = _write_clickbench_suite(
        tmp_path / "base16",
        commit="4" * 40,
        dirty=False,
        threads_list=(16,),
        engines=(("duckdb", "2.0.1", 230.0),),
    )
    merged = charts.load_clickbench(dirty, publication=False, baseline_dir=partial_base)
    scaling_svg = charts.render_clickbench_scaling_svg(merged, "dark")
    summary_svg = charts.render_clickbench_summary_svg([("Dirty", "16c", merged, 16)], "dark")
    ET.fromstring(scaling_svg)
    ET.fromstring(summary_svg)
    assert "3333333 with uncommitted changes" in scaling_svg
    assert "3333333 with uncommitted changes" in summary_svg
    assert "labels show highest measured core totals" in scaling_svg
    assert "(64c)" in scaling_svg and "(16c)" in scaling_svg
