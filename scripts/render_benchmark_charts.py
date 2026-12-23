"""Read the output of the benchmark suites, and draw the charts that compare Parquet with Vortex.

publish_benchmarks.py draws all other charts. It loads and checks its input with
load_tpch() and load_clickbench().
"""
from __future__ import annotations

import argparse
import hashlib
import html
import json
import math
import re
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from benchmarks.conditions import TITLES, condition_of, read_report, shared_condition  # noqa: E402
from benchmarks.whole_set import MACHINES  # noqa: E402

ASSETS_DIR = ROOT / "docs" / "user" / "assets"

PALETTES = {
    "light": {
        "card_bg": "#fafafa",
        "border": "#e4e4e7",
        "grid": "#e4e4e7",
        "text": "#09090b",
        "muted": "#52525b",
        "subtle": "#71717a",
        "quixote-sql": "#0284c7",
        "vortex": "#7c3aed",
    },
    "dark": {
        "card_bg": "#111114",
        "border": "#27272a",
        "grid": "#27272a",
        "text": "#fafafa",
        "muted": "#d4d4d8",
        "subtle": "#a1a1aa",
        "quixote-sql": "#38bdf8",
        "vortex": "#a78bfa",
    },
}

FONT_SANS = "-apple-system, BlinkMacSystemFont, 'Inter', 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"
FONT_MONO = "'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace"


# Other processes may use at most this share of the benchmark's cores during a published run.
MAX_OTHER_CPU_SHARE = 0.02
# A suite that watched the whole socket has this limit instead. More than it would cost about 1%.
MAX_OTHER_CPUS_ON_SOCKET = 0.5
QUERY_NAMES = {f"Q{n:02d}" for n in range(1, 23)}
CLICKBENCH_QUERY_NAMES = {f"Q{n:02d}" for n in range(43)}


def _is_macos_suite(suite: dict) -> bool:
    platform_str = str((suite.get("host") or {}).get("platform") or "")
    return platform_str.startswith(("macOS", "Darwin"))


def _display_cpu(suite: dict, cpu_label: str | None = None) -> str:
    if cpu_label:
        return html.escape(cpu_label, quote=False)
    raw = str((suite.get("host") or {}).get("cpu_model") or "")
    return html.escape(re.sub(r"\s+\d+-Core Processor$", "", raw), quote=False)


def other_cpu_share(record: dict) -> float:
    """Share of a run's CPU capacity that other processes used while it ran."""
    capacity = record.get("capacity_cpus") or len(record.get("cpus") or ()) or record["threads"]
    return record["other_cpu_s"] / (record["wall_s"] * capacity)


def _refuse_noise(path: Path, suite: dict, record: dict, others: float, share: float) -> None:
    """Refuse a run beside which other processes used too many of the watched CPUs, `share` of the run's own."""
    if record.get("watched") == "socket":
        host = suite.get("host") or {}
        machine = MACHINES.get((host.get("cpu_model"), host.get("visible_cpus")))
        if others > (machine.background_cpus if machine else MAX_OTHER_CPUS_ON_SOCKET):
            raise ValueError(f"{path}: other processes used {others:.1f} CPUs of the socket during this run")
    elif share > MAX_OTHER_CPU_SHARE:
        raise ValueError(f"{path}: other processes used {share:.1%} of the benchmark's cores during this run")


def _result_files(directory: Path, suite: dict, older: dict[str, dict]) -> dict[str, dict]:
    """The reports in a directory by file name, without those that the list of older results sets aside."""
    named = "condition" in json.loads((directory / "suite.json").read_text())
    pattern = f"*-*t-{suite['condition']}.json" if named else "*-*t.json"
    return {path.name: read_report(path, older) for path in sorted(directory.glob(pattern))}


def _verified_total(path: Path, report: dict, suite: dict, publication: bool) -> tuple[dict, dict, float]:
    """Check one engine report against its suite record and return (report, record, total seconds).

    A chart may only show what the suite measured: the report must be the file the
    suite recorded, with all 22 answers verified and a total that its own per-query
    medians add up to.
    """
    shared_condition([("suite.json", suite), (path, report)])
    records = [r for r in suite.get("runs", []) if r.get("result") == path.name]
    if len(records) != 1 or (records[0]["engine"], records[0]["threads"]) != (report.get("engine"), report.get("threads")):
        raise ValueError(f"{path}: suite.json does not record this run")
    record = records[0]
    # Sweeps from before the suite hashed its reports can still be drawn for
    # local viewing. A published report must match its recorded hash.
    if "sha256" not in record:
        if publication:
            raise ValueError(f"{path}: the suite recorded no hash for this report")
    elif hashlib.sha256(path.read_bytes()).hexdigest() != record["sha256"]:
        raise ValueError(f"{path}: contents differ from what the suite recorded")
    queries = report.get("queries") or []
    if {q.get("query") for q in queries} != QUERY_NAMES or len(queries) != 22:
        raise ValueError(f"{path}: does not hold exactly the 22 TPC-H queries")
    if any(q.get("status") != "pass" or not q.get("median_ms", 0) > 0 for q in queries):
        raise ValueError(f"{path}: not all 22 queries passed")
    if report.get("runs") != suite.get("timed_runs") or any(
        len(q["samples_ms"]) != report["runs"] for q in queries if "samples_ms" in q
    ):
        raise ValueError(f"{path}: timed runs differ from the suite's setting")
    total_ms = sum(q["median_ms"] for q in queries)
    if abs(total_ms - report.get("total_median_ms", -1.0)) > 0.5:
        raise ValueError(f"{path}: total does not equal the sum of its query medians")
    if not report.get("version"):
        raise ValueError(f"{path}: engine version missing")
    if publication:
        if "other_cpu_s" not in record:
            raise ValueError(f"{path}: the suite did not measure what other processes used during this run")
        _refuse_noise(path, suite, record, record["other_cpu_s"] / record["wall_s"], other_cpu_share(record))
    return report, record, report["total_median_ms"] / 1000.0


def load_tpch(directory: Path, *, publication: bool = True, engines: list[str] | None = None, older: dict[str, dict] | None = None) -> dict:
    """Validate and load one TPC-H suite.py output directory, or some of its engines.

    `older` lists results that do not name their condition themselves.

    A sweep for publication needs a clean, committed source tree and runs during which
    other processes used at most MAX_OTHER_CPU_SHARE of the cores.
    """
    suite = read_report(directory / "suite.json", older or {})
    condition_of(suite, directory)
    commit = suite.get("source", {}).get("commit", "")
    dirty = suite.get("source", {}).get("dirty") is not False
    if not re.fullmatch(r"[0-9a-f]{40}", commit) or (dirty and publication):
        raise ValueError(f"{directory}: not measured from a clean, committed source tree")
    built = commit + ("+uncommitted" if dirty else "")
    totals: dict[str, dict[int, float]] = {}
    reports: dict[str, dict[int, dict]] = {}
    versions: dict[str, str] = {}
    records: list[dict] = []
    placements: dict[int, list[int]] = {}
    set_aside = set()
    for name, report in _result_files(directory, suite, older or {}).items():
        path, engine, threads = directory / name, report.get("engine"), report.get("threads")
        if report["set_aside"]:
            set_aside.add(name)
        if (engines and engine not in engines) or report["set_aside"]:
            continue
        report, record, seconds = _verified_total(path, report, suite, publication)
        if versions.setdefault(engine, report["version"]) != report["version"]:
            raise ValueError(f"{path}: {engine} {report['version']} differs from {versions[engine]} at other thread counts")
        if placements.setdefault(threads, record.get("cpus") or []) != (record.get("cpus") or []):
            raise ValueError(f"{path}: bound to different CPUs than another engine at {threads} threads")
        totals.setdefault(engine, {})[threads] = seconds
        reports.setdefault(engine, {})[threads] = report
        records.append(record)
    # A missing report would leave a gap that the line draws straight across.
    present = {r["result"] for r in records} | set_aside
    missing = sorted(
        r["result"]
        for r in suite.get("runs", [])
        if r.get("result") and (not engines or r.get("engine") in engines) and r["result"] not in present
    )
    if not totals and not any(run.get("status") == "failed" for run in suite.get("runs", [])):
        raise ValueError(f"{directory}: no engine reports")
    if missing:
        raise ValueError(f"{directory}: suite.json records {', '.join(missing)}, which is missing")
    return {"suite": suite, "totals": totals, "reports": reports, "versions": versions,
            "commits": dict.fromkeys(totals, built), "records": records, "placements": placements}


def clickbench_other_cpu_share(record: dict) -> float:
    """Share of a ClickBench run's cores used by other processes."""
    return float(record["other_busy_cpus"]) / float(record["threads"])


def _verified_clickbench_total(path: Path, report: dict, suite: dict, publication: bool) -> tuple[dict, dict, float]:
    """Validate one ClickBench engine report against its suite.json record."""
    shared_condition([("suite.json", suite), (path, report)])
    records = [
        r for r in suite.get("runs", [])
        if r.get("result") == path.name and r.get("status") == "ok"
    ]
    if len(records) != 1 or (records[0]["engine"], records[0]["threads"]) != (report.get("engine"), report.get("threads")):
        raise ValueError(f"{path}: suite.json does not record this ClickBench run")
    record = records[0]
    if "sha256" not in record:
        if publication:
            raise ValueError(f"{path}: the suite recorded no hash for this report")
    elif hashlib.sha256(path.read_bytes()).hexdigest() != record["sha256"]:
        raise ValueError(f"{path}: contents differ from what the suite recorded")
    queries = report.get("queries") or []
    if {q.get("query") for q in queries} != CLICKBENCH_QUERY_NAMES or len(queries) != 43:
        raise ValueError(f"{path}: does not hold exactly the 43 ClickBench queries")
    if any(q.get("status") != "pass" or not q.get("median_ms", 0) > 0 for q in queries):
        raise ValueError(f"{path}: not all 43 ClickBench queries passed")
    if report.get("runs") != suite.get("timed_runs") or any(
        len(q["samples_ms"]) != report["runs"] for q in queries if "samples_ms" in q
    ):
        raise ValueError(f"{path}: timed runs differ from the suite's setting")
    total_ms = sum(q["median_ms"] for q in queries)
    if abs(total_ms - report.get("total_median_ms", -1.0)) > 0.5:
        raise ValueError(f"{path}: total does not equal the sum of its query medians")
    if not report.get("version"):
        raise ValueError(f"{path}: engine version missing")
    if publication:
        other = record.get("other_busy_cpus")
        if other is None:
            raise ValueError(f"{path}: the suite did not measure what other processes used during this run")
        _refuse_noise(path, suite, record, other, clickbench_other_cpu_share(record))
    return report, record, report["total_median_ms"] / 1000.0


def load_clickbench(directory: Path, *, publication: bool = True, engines: list[str] | None = None, older: dict[str, dict] | None = None) -> dict:
    """Validate and load one ClickBench suite.py output directory, or some of its engines, as load_tpch does."""
    suite = read_report(directory / "suite.json", older or {})
    condition_of(suite, directory)
    if suite.get("benchmark") != "clickbench":
        raise ValueError(f"{directory}: not a ClickBench suite directory")
    commit = suite.get("source", {}).get("commit", "")
    dirty = suite.get("source", {}).get("dirty") is not False
    if not re.fullmatch(r"[0-9a-f]{40}", commit) or (dirty and publication):
        raise ValueError(f"{directory}: not measured from a clean, committed source tree")
    built = commit + ("+uncommitted" if dirty else "")
    totals: dict[str, dict[int, float]] = {}
    reports: dict[str, dict[int, dict]] = {}
    versions: dict[str, str] = {}
    records: list[dict] = []
    placements: dict[int, list[int]] = {}
    set_aside = set()
    for name, report in _result_files(directory, suite, older or {}).items():
        path, engine, threads = directory / name, report.get("engine"), report.get("threads")
        if report["set_aside"]:
            set_aside.add(name)
        if (engines and engine not in engines) or report["set_aside"]:
            continue
        report, record, seconds = _verified_clickbench_total(path, report, suite, publication)
        if versions.setdefault(engine, report["version"]) != report["version"]:
            raise ValueError(f"{path}: {engine} {report['version']} differs from {versions[engine]} at other thread counts")
        cpus = list(record.get("pinned_cpus") or [])
        if placements.setdefault(threads, cpus) != cpus:
            raise ValueError(f"{path}: bound to different CPUs than another engine at {threads} threads")
        totals.setdefault(engine, {})[threads] = seconds
        reports.setdefault(engine, {})[threads] = report
        records.append(record)
    present = {r["result"] for r in records} | set_aside
    missing = sorted(
        r["result"]
        for r in suite.get("runs", [])
        if r.get("status") == "ok" and r.get("result") and (not engines or r.get("engine") in engines) and r["result"] not in present
    )
    if not totals and not any(run.get("status") == "failed" for run in suite.get("runs", [])):
        raise ValueError(f"{directory}: no ClickBench engine reports")
    if missing:
        raise ValueError(f"{directory}: suite.json records {', '.join(missing)}, which is missing")
    return {
        "suite": suite,
        "totals": totals,
        "reports": reports,
        "versions": versions,
        "commits": dict.fromkeys(totals, built),
        "records": records,
        "placements": placements,
    }


def format_comparison_common_threads(tpch: dict, clickbench: dict) -> list[int]:
    """Validate and return all shared core counts for two paired SQL sweeps."""
    engines = ("quixote-sql", "quixote-sql-vortex")
    sweeps = (tpch, clickbench)
    shared_condition((name, data["suite"]) for name, data in (("TPC-H", tpch), ("ClickBench", clickbench)))
    common = sorted(
        set.intersection(*(set(data["reports"].get(engine, {})) for data in sweeps for engine in engines))
    )
    if not common:
        raise ValueError("Both suites need Parquet and Vortex SQL reports at a shared core count")
    for data in sweeps:
        suite = data["suite"]
        if not re.fullmatch(r"[0-9a-f]{64}", suite.get("vortex_sha256", "")):
            raise ValueError("Missing Vortex dataset fingerprint")
        for key in ("source", "timed_runs", "numa_node", "io_threads", "memory_limit", "query_memory_limit"):
            if suite.get(key) != tpch["suite"].get(key):
                raise ValueError(f"Format comparisons require the same {key}")
        if suite["host"]["cpu_model"] != tpch["suite"]["host"]["cpu_model"]:
            raise ValueError("Format comparisons require the same pinned physical cores")
        for threads in common:
            cpus = data["placements"][threads]
            if suite["pin"] != "physical" or len(set(cpus)) != threads or cpus != tpch["placements"][threads]:
                raise ValueError("Format comparisons require the same pinned physical cores")
            parquet, vortex = (data["reports"][engine][threads] for engine in engines)
            if parquet.get("settings") != vortex.get("settings"):
                raise ValueError("Parquet and Vortex used different query settings")
            if any(report["version"] != tpch["versions"]["quixote-sql"] for report in (parquet, vortex)):
                raise ValueError("Format comparisons require the same Quixote version")
    for threads in common:
        for engine, source in zip(engines, ("parquet", "vortex"), strict=True):
            report = tpch["reports"][engine][threads]
            if report.get("frontend") != "sql" or report.get("file_format") != source:
                raise ValueError(f"Expected a TPC-H SQL report for {source}")
            if report["summary"].get("simd_ok") is not True:
                raise ValueError("The TPC-H SIMD audit did not pass")
    return common


def format_comparison_threads(tpch: dict, clickbench: dict) -> int:
    """Choose the largest common core count for two paired SQL sweeps."""
    return format_comparison_common_threads(tpch, clickbench)[-1]


def render_format_comparison_svg(tpch: dict, clickbench: dict, mode: str) -> str:
    """Compare total SQL time on a single linear scale across both workloads."""
    threads = format_comparison_threads(tpch, clickbench)
    suite = tpch["suite"]
    p = PALETTES[mode]
    panels = (
        (f'TPC-H SF {html.escape(str(suite["data_scale"]))}', tpch),
        (f'ClickBench · {clickbench["suite"]["rows"]:,} rows', clickbench),
    )
    formats = (("Parquet", "quixote-sql", p["quixote-sql"]), ("Vortex", "quixote-sql-vortex", p["vortex"]))
    longest = max(data["totals"][key][threads] for _, data in panels for _, key, _ in formats)
    title = f"Parquet and Vortex on {threads} cores"
    out = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 640 346" width="640" height="346" '
        f'role="img" aria-label="{title}">',
        f'<rect x=".5" y=".5" width="639" height="345" rx="12" fill="{p["card_bg"]}" stroke="{p["border"]}"/>',
        f'<g font-family="{FONT_SANS}" fill="{p["text"]}">',
        f'<text x="24" y="33" font-size="20" font-weight="650">{title}</text>',
        f'<text x="24" y="55" font-size="14" fill="{p["muted"]}">Quixote SQL · {TITLES[suite["condition"]]} · {_display_cpu(suite)} · Lower times are better</text>',
    ]
    for i, (label, data) in enumerate(panels):
        y = 90 + i * 115
        queries = data["reports"]["quixote-sql"][threads]["queries"]
        out.append(f'<text x="24" y="{y}" font-size="16" font-weight="650">{label}</text>')
        out.append(f'<text x="616" y="{y}" text-anchor="end" font-size="14" fill="{p["muted"]}">'
                   f'{len(queries)} queries</text>')
        for j, (name, key, color) in enumerate(formats):
            seconds = data["totals"][key][threads]
            width = 423 * seconds / longest
            by = y + 12 + j * 31
            out.extend([
                f'<text x="24" y="{by + 16}" font-size="15">{name}</text>',
                f'<rect x="102" y="{by}" width="{width:.2f}" height="21" rx="3" fill="{color}"/>',
                f'<text x="616" y="{by + 16}" font-size="15" font-weight="600" text-anchor="end" '
                f'font-family="{FONT_MONO}">{seconds:.2f} s</text>',
            ])
    out.extend([
        f'<path d="M24 179H616 M24 295H616" stroke="{p["border"]}"/>',
        f'<text x="24" y="324" font-size="13" fill="{p["muted"]}">Sum of query medians · '
        f'{suite["timed_runs"]} runs · {html.escape(suite["query_memory_limit"])} query limit · '
        f'Quixote {suite["source"]["commit"][:7]}</text>',
        '</g></svg>',
    ])
    return "\n".join(out) + "\n"


def render_format_scaling_svg(tpch: dict, clickbench: dict, mode: str) -> str:
    """Compare paired Parquet and Vortex SQL totals across shared core counts."""
    counts = format_comparison_common_threads(tpch, clickbench)
    if len(counts) < 2:
        raise ValueError("Format scaling chart requires at least two shared core counts")
    suite = tpch["suite"]
    p = PALETTES[mode]
    w, h = 800, 356
    panels = (
        (f'TPC-H SF {html.escape(str(suite["data_scale"]))}', "22 queries", tpch, 28, 372),
        (f'ClickBench · {clickbench["suite"]["rows"]:,} rows', "43 queries", clickbench, 428, 772),
    )
    title = f"Parquet and Vortex from {counts[0]} to {counts[-1]} cores"
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" '
        f'role="img" aria-label="{title}">',
        f'<rect x=".5" y=".5" width="{w - 1}" height="{h - 1}" rx="12" fill="{p["card_bg"]}" stroke="{p["border"]}"/>',
        f'<g font-family="{FONT_SANS}" fill="{p["text"]}">',
        f'<text x="24" y="32" font-size="18" font-weight="650">{title}</text>',
        f'<text x="24" y="52" font-size="13" fill="{p["muted"]}">Quixote SQL · {TITLES[suite["condition"]]} · {_display_cpu(suite)} · Lower times are better</text>',
        f'<rect x="614" y="21" width="12" height="12" rx="2.5" fill="{p["quixote-sql"]}"/>',
        f'<text x="632" y="31" font-size="12.5" fill="{p["muted"]}">Parquet</text>',
        f'<rect x="700" y="21" width="12" height="12" rx="2.5" fill="{p["vortex"]}"/>',
        f'<text x="718" y="31" font-size="12.5" fill="{p["muted"]}">Vortex</text>',
        f'<line x1="400" y1="74" x2="400" y2="306" stroke="{p["border"]}"/>',
    ]
    plot_top = 114
    plot_bottom = 264
    plot_h = plot_bottom - plot_top
    for label, sub, data, x0, x1 in panels:
        panel_w = x1 - x0
        out.append(f'<text x="{x0}" y="86" font-size="14.5" font-weight="650">{label}</text>')
        out.append(f'<text x="{x1}" y="86" text-anchor="end" font-size="12.5" fill="{p["muted"]}">{sub}</text>')
        ymax = max(
            data["totals"][key][t]
            for key in ("quixote-sql", "quixote-sql-vortex")
            for t in counts
        )
        step = 10.0 if ymax > 35 else 5.0
        ceil = math.ceil((ymax * 1.15) / step) * step
        for frac in (0.0, 0.5, 1.0):
            gy = plot_bottom - frac * plot_h
            out.append(f'<line x1="{x0}" y1="{gy:.1f}" x2="{x1}" y2="{gy:.1f}" stroke="{p["grid"]}"/>')
        group_w = panel_w / len(counts)
        bar_w = min(28.0, group_w * 0.34)
        gap = 8.0
        for idx, t in enumerate(counts):
            cx = x0 + (idx + 0.5) * group_w
            p_sec = data["totals"]["quixote-sql"][t]
            v_sec = data["totals"]["quixote-sql-vortex"][t]
            p_h = plot_h * (p_sec / ceil)
            v_h = plot_h * (v_sec / ceil)
            px = cx - gap / 2 - bar_w
            vx = cx + gap / 2
            py = plot_bottom - p_h
            vy = plot_bottom - v_h
            out.extend([
                f'<rect x="{px:.1f}" y="{py:.1f}" width="{bar_w:.1f}" height="{p_h:.1f}" rx="3" fill="{p["quixote-sql"]}"/>',
                f'<text x="{px + bar_w / 2:.1f}" y="{py - 5:.1f}" text-anchor="middle" font-size="9.8" '
                f'font-family="{FONT_MONO}" fill="{p["muted"]}">{p_sec:.1f}s</text>',
                f'<rect x="{vx:.1f}" y="{vy:.1f}" width="{bar_w:.1f}" height="{v_h:.1f}" rx="3" fill="{p["vortex"]}"/>',
                f'<text x="{vx + bar_w / 2:.1f}" y="{vy - 5:.1f}" text-anchor="middle" font-size="9.8" font-weight="600" '
                f'font-family="{FONT_MONO}" fill="{p["text"]}">{v_sec:.1f}s</text>',
                f'<text x="{cx:.1f}" y="{plot_bottom + 18}" text-anchor="middle" font-size="12" font-weight="600">{t}c</text>',
            ])
            delta_pct = round((v_sec / p_sec - 1.0) * 100.0)
            delta_str = f"−{abs(delta_pct)}%" if delta_pct < 0 else f"+{delta_pct}%"
            out.append(
                f'<text x="{cx:.1f}" y="{plot_bottom + 33}" text-anchor="middle" font-size="10.5" '
                f'font-family="{FONT_MONO}" fill="{p["subtle"]}">{delta_str}</text>'
            )
    out.extend([
        f'<line x1="24" y1="316" x2="{w - 24}" y2="316" stroke="{p["border"]}"/>',
        f'<text x="24" y="338" font-size="12" fill="{p["muted"]}">Sum of query medians · '
        f'{suite["timed_runs"]} runs · {html.escape(suite["query_memory_limit"])} query limit · '
        f'Quixote {suite["source"]["commit"][:7]}</text>',
        '</g></svg>',
    ])
    return "\n".join(out) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--format-comparison", nargs=2, type=Path, metavar=("TPCH_DIR", "CLICKBENCH_DIR"), required=True,
                        help="Compare paired Quixote SQL Parquet and Vortex sweeps")
    parser.add_argument("--out-dir", type=Path, default=ASSETS_DIR,
                        help="Output directory for generated SVGs (default: docs/user/assets)")
    args = parser.parse_args()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    tpch = load_tpch(args.format_comparison[0])
    clickbench = load_clickbench(args.format_comparison[1])
    common = format_comparison_common_threads(tpch, clickbench)
    for mode in ("light", "dark"):
        (args.out_dir / f"parquet-vortex-{mode}.svg").write_text(render_format_comparison_svg(tpch, clickbench, mode))
        if len(common) >= 2:
            (args.out_dir / f"parquet-vortex-scaling-{mode}.svg").write_text(render_format_scaling_svg(tpch, clickbench, mode))


if __name__ == "__main__":
    main()
