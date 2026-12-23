"""Generate light and dark SVG TPC-H benchmark charts from measured JSON results.

Result files are kept on the `benchmark-data` branch, not with the code. Check
it out once, then draw the charts:

  git fetch origin benchmark-data
  git worktree add build/benchmark-data benchmark-data
  uv run --no-sync python scripts/render_benchmark_charts.py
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

from benchmarks.conditions import TITLES, condition_of, shared_condition  # noqa: E402
from benchmarks.engines import CONFIGURATIONS, describe  # noqa: E402

DATA_DIR = ROOT / "build" / "benchmark-data"
ASSETS_DIR = ROOT / "docs" / "user" / "assets"

PALETTES = {
    "light": {
        "bg": "#ffffff",
        "card_bg": "#fafafa",
        "border": "#e4e4e7",
        "grid": "#e4e4e7",
        "text": "#09090b",
        "muted": "#52525b",
        "subtle": "#71717a",
        "quixote": "#0f766e",
        "quixote_text": "#0f766e",
        "quixote-sql": "#0284c7",
        "vortex": "#7c3aed",
        "quixote_sql_text": "#0369a1",
        "polars": "#7c3aed",
        "duckdb": "#52525b",
        "chdb": "#d97706",
        "acero": "#71717a",
        "datafusion": "#a1a1aa",
        "pill_bg": "#ccfbf1",
        "pill_text": "#115e59",
    },
    "dark": {
        "bg": "#09090b",
        "card_bg": "#111114",
        "border": "#27272a",
        "grid": "#27272a",
        "text": "#fafafa",
        "muted": "#d4d4d8",
        "subtle": "#a1a1aa",
        "quixote": "#2dd4bf",
        "quixote_text": "#5eead4",
        "quixote-sql": "#38bdf8",
        "vortex": "#a78bfa",
        "quixote_sql_text": "#7dd3fc",
        "polars": "#a78bfa",
        "duckdb": "#a1a1aa",
        "chdb": "#f59e0b",
        "acero": "#71717a",
        "datafusion": "#52525b",
        "pill_bg": "#134e4a",
        "pill_text": "#99f6e4",
    },
}

FONT_SANS = "-apple-system, BlinkMacSystemFont, 'Inter', 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"
FONT_MONO = "'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace"


def _load_suite(quixote_file: Path, datafusion_file: Path) -> dict:
    qj = json.loads(quixote_file.read_text())
    dj = json.loads(datafusion_file.read_text())
    qq = {r["query"]: r for r in qj["queries"]}
    dq = {r["query"]: r for r in dj["queries"]}
    queries = []
    for i in range(1, 23):
        key = f"Q{i:02d}"
        queries.append(
            {
                "query": key,
                "quixote_ms": qq[key]["median_ms"],
                "duckdb_ms": qq[key]["duckdb_ms"],
                "datafusion_ms": dq[key]["median_ms"],
                "peak_mib": qq[key]["peak_working_bytes"] / (1024 * 1024),
            }
        )
    return {
        "quixote_s": sum(q["quixote_ms"] for q in queries) / 1000.0,
        "duckdb_s": sum(q["duckdb_ms"] for q in queries) / 1000.0,
        "datafusion_s": sum(q["datafusion_ms"] for q in queries) / 1000.0,
        "queries": queries,
    }


def render_summary_svg(linux: dict, m4: dict, mode: str) -> str:
    p = PALETTES[mode]
    w, h = 760, 316
    bar_x = 156
    bar_max_w = 456
    max_val = 160.0  # seconds

    def bx(sec: float) -> float:
        return (sec / max_val) * bar_max_w

    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="TPC-H SF 100 total execution time: Quixote (hand-written plans) vs DuckDB 2.0.1 (SQL) vs DataFusion 55.0 (SQL)">',
        f'  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="12" fill="{p["card_bg"]}" stroke="{p["border"]}"/>',
        f'  <text x="24" y="34" font-family="{FONT_SANS}" font-size="15" font-weight="650" fill="{p["text"]}">TPC-H SF 100 total (22 queries, 8 threads)</text>',
        f'  <text x="24" y="54" font-family="{FONT_SANS}" font-size="11.5" fill="{p["subtle"]}">23 GiB Zstd Parquet · warm cache · lower is better · not an apples-to-apples SQL benchmark</text>',
    ]

    # Legend top-right
    legend = [
        ("Quixote (plans)", p["quixote"], 430),
        ("DuckDB (SQL)", p["duckdb"], 538),
        ("DataFusion (SQL)", p["datafusion"], 638),
    ]
    for label, color, lx in legend:
        lines.append(f'  <rect x="{lx}" y="22" width="10" height="10" rx="2.5" fill="{color}"/>')
        lines.append(
            f'  <text x="{lx + 15}" y="31" font-family="{FONT_SANS}" font-size="11.5" font-weight="500" fill="{p["muted"]}">{label}</text>'
        )

    # Vertical grid lines
    grid_top = 74
    grid_bottom = 270
    for sec in (0, 40, 80, 120, 160):
        gx = bar_x + bx(sec)
        lines.append(
            f'  <line x1="{gx:.1f}" y1="{grid_top}" x2="{gx:.1f}" y2="{grid_bottom}" stroke="{p["grid"]}" stroke-width="1" stroke-dasharray="{"" if sec == 0 else "3,3"}"/>'
        )
        lines.append(
            f'  <text x="{gx:.1f}" y="{grid_bottom + 17}" text-anchor="middle" font-family="{FONT_MONO}" font-size="10.5" fill="{p["subtle"]}">{sec}s</text>'
        )

    groups = [
        ("Linux x86-64", "AVX2 · 8 CPU / 8 I/O", linux, 88),
        ("Apple Silicon M4", "NEON · 8 CPU / 8 I/O", m4, 184),
    ]

    for title, sub, data, gy in groups:
        lines.append(
            f'  <text x="24" y="{gy + 22}" font-family="{FONT_SANS}" font-size="13" font-weight="650" fill="{p["text"]}">{title}</text>'
        )
        lines.append(
            f'  <text x="24" y="{gy + 39}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">{sub}</text>'
        )

        rows = [
            ("Quixote", data["quixote_s"], p["quixote"], True),
            ("DuckDB", data["duckdb_s"], p["duckdb"], False),
            ("DataFusion", data["datafusion_s"], p["datafusion"], False),
        ]
        for idx, (_name, val, color, is_primary) in enumerate(rows):
            ry = gy + idx * 24
            bw = max(4.0, bx(val))
            bh = 16 if is_primary else 14
            y_off = 0 if is_primary else 1
            lines.append(
                f'  <rect x="{bar_x}" y="{ry + y_off}" width="{bw:.1f}" height="{bh}" rx="4" fill="{color}"/>'
            )
            label_x = bar_x + bw + 8
            val_text = f"{val:.1f}s"
            weight = "700" if is_primary else "500"
            tcolor = p["quixote_text"] if is_primary else p["muted"]
            lines.append(
                f'  <text x="{label_x:.1f}" y="{ry + 12}" font-family="{FONT_MONO}" font-size="11.5" font-weight="{weight}" fill="{tcolor}">{val_text}</text>'
            )

    lines.append(
        f'  <text x="24" y="{h - 11}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">Quixote 8c70ca9 hand-written plans (-O2 -g0 -DNDEBUG) · DuckDB 2.0.1 SQL · DataFusion 55.0.0 SQL · 22/22 verified</text>'
    )
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def render_queries_svg(linux: dict, m4: dict, mode: str) -> str:
    p = PALETTES[mode]
    w = 760
    row_h = 26
    top_y = 78
    h = top_y + 22 * row_h + 44
    max_s = 34.0  # Q18 Linux DataFusion is 32.67s

    panels = [
        ("Linux x86-64 (AVX2)", linux["queries"], 58, 300),
        ("Apple Silicon M4 (NEON)", m4["queries"], 426, 300),
    ]

    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="Per-query TPC-H SF 100 latency for Q01 through Q22 across Linux x86-64 and Apple Silicon M4">',
        f'  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="12" fill="{p["card_bg"]}" stroke="{p["border"]}"/>',
        f'  <text x="22" y="32" font-family="{FONT_SANS}" font-size="14.5" font-weight="650" fill="{p["text"]}">TPC-H SF 100 per-query latency (Q01-Q22)</text>',
    ]

    # Legend top-right
    legend = [
        ("Quixote (plans)", p["quixote"], 430),
        ("DuckDB (SQL)", p["duckdb"], 538),
        ("DataFusion (SQL)", p["datafusion"], 638),
    ]
    for label, color, lx in legend:
        lines.append(f'  <rect x="{lx}" y="21" width="10" height="10" rx="2.5" fill="{color}"/>')
        lines.append(
            f'  <text x="{lx + 14}" y="30" font-family="{FONT_SANS}" font-size="11" font-weight="500" fill="{p["muted"]}">{label}</text>'
        )

    for title, queries, px, pw in panels:
        lines.append(
            f'  <text x="{px}" y="62" font-family="{FONT_SANS}" font-size="12" font-weight="650" fill="{p["text"]}">{title}</text>'
        )
        bottom_y = top_y + 22 * row_h
        for sec in (0, 10, 20, 30):
            gx = px + (sec / max_s) * pw
            lines.append(
                f'  <line x1="{gx:.1f}" y1="{top_y - 4}" x2="{gx:.1f}" y2="{bottom_y}" stroke="{p["grid"]}" stroke-width="1" stroke-dasharray="{"" if sec == 0 else "2,3"}"/>'
            )
            lines.append(
                f'  <text x="{gx:.1f}" y="{bottom_y + 15}" text-anchor="middle" font-family="{FONT_MONO}" font-size="10" fill="{p["subtle"]}">{sec}s</text>'
            )

        for idx, q in enumerate(queries):
            ry = top_y + idx * row_h
            if idx % 2 == 1:
                lines.append(
                    f'  <rect x="{px - 36}" y="{ry - 1}" width="{pw + 42}" height="{row_h}" fill="{p["border"]}" opacity="0.22"/>'
                )
            lines.append(
                f'  <text x="{px - 8}" y="{ry + 16}" text-anchor="end" font-family="{FONT_MONO}" font-size="10.5" font-weight="600" fill="{p["muted"]}">{q["query"]}</text>'
            )
            vals = [
                (q["quixote_ms"] / 1000.0, p["quixote"], 6),
                (q["duckdb_ms"] / 1000.0, p["duckdb"], 5),
                (q["datafusion_ms"] / 1000.0, p["datafusion"], 5),
            ]
            by = ry + 3
            for val, color, bh in vals:
                bw = max(2.0, (val / max_s) * pw)
                lines.append(f'  <rect x="{px}" y="{by}" width="{bw:.1f}" height="{bh}" rx="1.5" fill="{color}"/>')
                by += bh + 1.5

    lines.append(
        f'  <text x="22" y="{h - 10}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">Median of 3 runs · 8 threads · Quixote hand-written plans vs DuckDB 2.0.1 &amp; DataFusion 55 SQL · lower is better</text>'
    )
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


SCALING_ENGINES = (
    # key, label, dash pattern, marker
    ("quixote", "Quixote plans", "", "circle"),
    ("quixote-sql", "Quixote SQL", "5,3", "ring"),
    ("polars", "Polars plans", "4,2", "hex"),
    ("duckdb", "DuckDB", "", "square"),
    ("chdb", "chDB", "8,3", "plus"),
    ("acero", "Acero plans", "6,4", "diamond"),
    ("datafusion", "DataFusion", "2,3", "triangle"),
)


# Other processes may use at most this share of the benchmark's cores during a published run.
MAX_OTHER_CPU_SHARE = 0.02
# A suite that watched the whole socket has this limit instead. More than it would cost about 1%.
MAX_OTHER_CPUS_ON_SOCKET = 0.5
QUERY_NAMES = {f"Q{n:02d}" for n in range(1, 23)}
CLICKBENCH_QUERY_NAMES = {f"Q{n:02d}" for n in range(43)}
CLICKBENCH_ENGINES = (
    # key, label, dash pattern, marker
    ("quixote-sql", "Quixote SQL", "", "circle"),
    ("duckdb", "DuckDB", "", "square"),
    ("datafusion", "DataFusion", "2,3", "triangle"),
    ("chdb", "chDB", "8,3", "plus"),
)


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


def _refuse_noise(path: Path, record: dict, others: float, share: float) -> None:
    """Refuse a run beside which other processes used too many of the watched CPUs, `share` of the run's own."""
    if record.get("watched") == "socket":
        if others > MAX_OTHER_CPUS_ON_SOCKET:
            raise ValueError(f"{path}: other processes used {others:.1f} CPUs of the socket during this run")
    elif share > MAX_OTHER_CPU_SHARE:
        raise ValueError(f"{path}: other processes used {share:.1%} of the benchmark's cores during this run")


def _verified_total(path: Path, suite: dict, publication: bool) -> tuple[dict, dict, float]:
    """Check one engine report against its suite record and return (report, record, total seconds).

    A chart may only show what the suite measured: the report must be the file the
    suite recorded, with all 22 answers verified and a total that its own per-query
    medians add up to.
    """
    report = json.loads(path.read_text())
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
            if not _is_macos_suite(suite):
                raise ValueError(f"{path}: the suite did not measure what other processes used during this run")
        else:
            _refuse_noise(path, record, record["other_cpu_s"] / record["wall_s"], other_cpu_share(record))
    return report, record, report["total_median_ms"] / 1000.0


def _load_single_scaling(directory: Path, publication: bool = True,
                         exclude_engines: set[str] | None = None,
                         *, allow_all_excluded: bool = False) -> dict:
    """Validate and load one suite.py output directory."""
    excluded = exclude_engines or set()
    suite = json.loads((directory / "suite.json").read_text())
    condition = condition_of(suite, directory)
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
    for path in sorted(directory.glob(f"*-*t-{condition}.json")):
        engine_hint = path.name.removesuffix(f"-{condition}.json").rsplit("-", 1)[0]
        if engine_hint in excluded:
            continue
        report, record, seconds = _verified_total(path, suite, publication)
        engine, threads = report["engine"], report["threads"]
        if engine in excluded:
            continue
        if versions.setdefault(engine, report["version"]) != report["version"]:
            raise ValueError(f"{path}: {engine} {report['version']} differs from {versions[engine]} at other thread counts")
        if placements.setdefault(threads, record.get("cpus") or []) != (record.get("cpus") or []):
            raise ValueError(f"{path}: bound to different CPUs than another engine at {threads} threads")
        totals.setdefault(engine, {})[threads] = seconds
        reports.setdefault(engine, {})[threads] = report
        records.append(record)
    # A missing report would leave a gap that the line draws straight across.
    present = {r["result"] for r in records}
    missing = sorted(
        r["result"]
        for r in suite.get("runs", [])
        if r.get("result") and r.get("engine") not in excluded and r["result"] not in present
    )
    if not allow_all_excluded:
        if not totals:
            raise ValueError(f"{directory}: no engine reports")
        if missing:
            raise ValueError(f"{directory}: suite.json records {', '.join(missing)}, which is missing")
    else:
        if missing:
            raise ValueError(f"{directory}: suite.json records {', '.join(missing)}, which is missing")
        has_excluded_runs = any(
            r.get("result") and r.get("engine") in excluded for r in suite.get("runs", [])
        )
        if not totals and not has_excluded_runs:
            raise ValueError(f"{directory}: no engine reports")
    return {"suite": suite, "totals": totals, "reports": reports, "versions": versions,
            "commits": dict.fromkeys(totals, built), "records": records, "placements": placements}


def _refuse_failed(suite: dict, excluded: set[str]) -> None:
    """Without a point that failed or was set aside, a line would end early or go straight across, and nobody would know."""
    for run in suite.get("runs", []):
        if run.get("status") in ("failed", "disturbed") and run["engine"] not in excluded:
            raise ValueError(f"{run['engine']} {'failed' if run['status'] == 'failed' else 'was disturbed'} at {run['threads']} threads ({run.get('error')}); measure it again, "
                             "or leave it out with --exclude-engine")


# The setups of Quixote's SQL, which share one line, and what a caption says about them.
QUIXOTE_SQL = {"quixote-sql": "", "quixote-sql-open": "opened scans", "quixote-sql-open-keys": "opened scans, declared primary keys"}


def _recorded_settings(name: str, reports: dict[int, dict]) -> str:
    """The settings that the runs used, which are not always those that engines.py has today."""
    used = [(report.get("settings") or {}).get("options") for report in reports.values()]
    if any(options != used[0] for options in used):
        raise ValueError(f"{name} ran with other settings at some thread counts, so one line cannot join them")
    return "settings not recorded" if used[0] is None else describe(used[0])


def _name_engines(data: dict) -> dict:
    """Give each engine's results the engine's own name, and keep the settings for the caption.

    A chart shows one configuration of an engine. It never chooses one: with two in
    the input, one line could hide the other.
    """
    parts = {part: dict(data[part]) for part in ("totals", "reports", "versions", "commits")}
    settings: dict[str, str] = {}
    lines = {**{name: c.engine for name, c in CONFIGURATIONS.items()}, **dict.fromkeys(QUIXOTE_SQL, "quixote-sql")}
    for engine in dict.fromkeys(lines.values()):
        measured = [name for name, line in lines.items() if line == engine and name in parts["totals"]]
        if len(measured) > 1:
            raise ValueError(f"the input has {' and '.join(measured)}; leave out all but one with --exclude-engine")
        for name in measured:
            settings[engine] = QUIXOTE_SQL[name] if name in QUIXOTE_SQL else _recorded_settings(name, parts["reports"][name])
            for values in parts.values():
                values[engine] = values.pop(name)
    drawn = {key for key, *_ in (*SCALING_ENGINES, *CLICKBENCH_ENGINES)}
    if unknown := sorted(set(parts["totals"]) - drawn):
        raise ValueError(f"the charts have no line for {', '.join(unknown)}; leave it out with --exclude-engine")
    return {**data, **parts, "settings": settings}


def _files_label(suite: dict) -> str:
    """The condition, and which files were read: the published ones, or their copy with Parquet V2 encodings."""
    rewrite = suite.get("rewrite")
    files = f"Parquet {rewrite['parquet_version']} files by {rewrite['writer']}" if rewrite else "published Parquet files"
    return f"{TITLES[suite['condition']]} · {files}"


def _built_label(data: dict, engine: str, label: str) -> str:
    """An engine's version and settings for a chart's caption."""
    settings = data.get("settings", {}).get(engine)
    return f'{label} {data["versions"].get(engine, "?")}' + (f" ({html.escape(settings)})" if settings else "")


def _check_compatible_baseline(primary_suite: dict, baseline_suite: dict,
                               primary_dir: Path, baseline_dir: Path) -> None:
    """Ensure a competitor baseline sweep matches the primary sweep's host, dataset, and settings."""
    p_host = primary_suite.get("host") or {}
    b_host = baseline_suite.get("host") or {}
    checks = [
        ("condition", primary_suite.get("condition"), baseline_suite.get("condition")),
        ("data_scale", primary_suite.get("data_scale"), baseline_suite.get("data_scale")),
        ("dataset_sha256", primary_suite.get("dataset_sha256"), baseline_suite.get("dataset_sha256")),
        ("host.cpu_model", p_host.get("cpu_model"), b_host.get("cpu_model")),
        ("host.machine", p_host.get("machine"), b_host.get("machine")),
        ("host.visible_cpus", p_host.get("visible_cpus"), b_host.get("visible_cpus")),
        ("pin", primary_suite.get("pin"), baseline_suite.get("pin")),
        ("numa_node", primary_suite.get("numa_node"), baseline_suite.get("numa_node")),
        ("timed_runs", primary_suite.get("timed_runs"), baseline_suite.get("timed_runs")),
    ]
    mismatches = [
        f"{label}: primary={p_val!r} vs baseline={b_val!r}"
        for label, p_val, b_val in checks
        if p_val != b_val
    ]
    if not primary_suite.get("dataset_sha256"):
        mismatches.append("dataset_sha256: missing from suite.json")
    if mismatches:
        raise ValueError(
            f"{primary_dir} and baseline {baseline_dir} are not comparable ("
            + "; ".join(mismatches) + ")"
        )


def load_scaling(directory: Path, publication: bool = True,
                 baseline_dir: Path | list[Path] | tuple[Path, ...] | None = None,
                 exclude_engines: set[str] | None = None) -> dict:
    """Total median seconds per engine and thread count from one suite output directory,
    optionally overlaid onto competitor engines from one or more verified same-host baseline sweeps.

    When `baseline_dir` is given (a single path or an ordered sequence of paths), every engine
    measured in `directory` is taken solely from `directory` (never mixing thread counts of one
    engine across directories), and any other engines (typically static Polars, DuckDB, chDB,
    Acero, and DataFusion runs) are taken from the first baseline directory that provides them
    after verifying matching host, dataset hash, pinning, NUMA node, timed run count, and
    per-thread CPU placement.

    A chart for publication also needs clean, committed source trees and runs during which
    other processes used at most MAX_OTHER_CPU_SHARE of the cores. With `publication` false
    the chart is drawn anyway and says so.
    """
    excluded = set(exclude_engines or ())
    primary = _load_single_scaling(directory, publication=publication, exclude_engines=excluded)
    _refuse_failed(primary["suite"], excluded)
    if baseline_dir is None:
        return _name_engines({k: v for k, v in primary.items() if k != "placements"})

    baseline_dirs = [baseline_dir] if isinstance(baseline_dir, Path) else list(baseline_dir)
    if not baseline_dirs:
        return _name_engines({k: v for k, v in primary.items() if k != "placements"})

    placements = dict(primary["placements"])
    totals = {engine: dict(series) for engine, series in primary["totals"].items()}
    reports = {engine: dict(series) for engine, series in primary["reports"].items()}
    versions = dict(primary["versions"])
    commits = dict(primary["commits"])
    records = list(primary["records"])

    for bdir in baseline_dirs:
        baseline = _load_single_scaling(
            bdir, publication=publication, exclude_engines=set(totals) | excluded, allow_all_excluded=True
        )
        _check_compatible_baseline(primary["suite"], baseline["suite"], directory, bdir)
        _refuse_failed(baseline["suite"], set(totals) | excluded)
        for engine, series in baseline["totals"].items():
            for threads in series:
                b_cpus = baseline["placements"][threads]
                if placements.setdefault(threads, b_cpus) != b_cpus:
                    raise ValueError(
                        f"{bdir}: {engine} at {threads} threads bound to different CPUs than {directory}"
                    )
            totals[engine] = dict(series)
            reports[engine] = dict(baseline["reports"][engine])
            versions[engine] = baseline["versions"][engine]
            commits[engine] = baseline["commits"][engine]
            records.extend(r for r in baseline["records"] if r["engine"] == engine)
    return _name_engines({"suite": primary["suite"], "totals": totals, "reports": reports, "versions": versions,
                         "commits": commits, "records": records})


def _marker(shape: str, x: float, y: float, color: str, ring: str) -> str:
    r = 4.0
    if shape == "circle":
        return f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r}" fill="{color}" stroke="{ring}" stroke-width="2"/>'
    if shape == "ring":
        return f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r}" fill="{ring}" stroke="{color}" stroke-width="2.2"/>'
    if shape == "hex":
        dx = r * 1.1
        dy = r * 0.65
        pts = (
            f"M{x:.1f} {y - r * 1.25:.1f}L{x + dx:.1f} {y - dy:.1f}L{x + dx:.1f} {y + dy:.1f}"
            f"L{x:.1f} {y + r * 1.25:.1f}L{x - dx:.1f} {y + dy:.1f}L{x - dx:.1f} {y - dy:.1f}Z"
        )
        return f'<path d="{pts}" fill="{color}" stroke="{ring}" stroke-width="2"/>'
    if shape == "square":
        return f'<rect x="{x - r:.1f}" y="{y - r:.1f}" width="{2 * r}" height="{2 * r}" rx="1" fill="{color}" stroke="{ring}" stroke-width="2"/>'
    if shape == "plus":
        s = r * 1.15
        return (
            f'<g><circle cx="{x:.1f}" cy="{y:.1f}" r="{r + 0.6:.1f}" fill="{ring}"/>'
            f'<path d="M{x - s:.1f} {y:.1f}H{x + s:.1f}M{x:.1f} {y - s:.1f}V{y + s:.1f}" '
            f'stroke="{color}" stroke-width="2.2" stroke-linecap="round"/></g>'
        )
    if shape == "diamond":
        d = r * 1.3
        return f'<path d="M{x:.1f} {y - d:.1f}L{x + d:.1f} {y:.1f}L{x:.1f} {y + d:.1f}L{x - d:.1f} {y:.1f}Z" fill="{color}" stroke="{ring}" stroke-width="2"/>'
    d = r * 1.25
    return f'<path d="M{x:.1f} {y - d:.1f}L{x + d:.1f} {y + d * 0.8:.1f}L{x - d:.1f} {y + d * 0.8:.1f}Z" fill="{color}" stroke="{ring}" stroke-width="2"/>'


def render_scaling_svg(data: dict, mode: str, *, cpu_label: str | None = None) -> str:
    p = PALETTES[mode]
    totals = data["totals"]
    w, h = 760, 446
    left, right, top, bottom = 64, 584, 92, 350
    threads = sorted({n for series in totals.values() for n in series})
    lo_t, hi_t = math.log2(threads[0]), math.log2(threads[-1])
    values = [v for series in totals.values() for v in series.values()]
    ticks = [round(m * 10.0**e, 6) for e in range(-3, 6) for m in (1, 2, 5)]
    y_lo = max(t for t in ticks if t <= min(values))
    y_hi = min(t for t in ticks if t >= max(values))
    y_ticks = [t for t in ticks if y_lo <= t <= y_hi]

    def px(n: int) -> float:
        if hi_t == lo_t:
            return (left + right) / 2.0
        return left + (math.log2(n) - lo_t) / (hi_t - lo_t) * (right - left)

    def py(sec: float) -> float:
        if y_hi == y_lo:
            return (top + bottom) / 2.0
        return bottom - (math.log10(sec) - math.log10(y_lo)) / (math.log10(y_hi) - math.log10(y_lo)) * (bottom - top)

    cpu = _display_cpu(data["suite"], cpu_label)
    # Name the scale factor and engines that were measured, not the published ones.
    scale = data["suite"].get("data_scale")
    workload = f"TPC-H SF {scale}" if scale else "TPC-H"
    shown = [name for key, name, *_ in SCALING_ENGINES if key in totals]
    engines = shown[0] if len(shown) == 1 else ", ".join(shown[:-1]) + " and " + shown[-1]
    placement = " · one socket" if data["suite"].get("pin") == "physical" else ""
    plan_engines = [
        label for key, label in (("quixote", "Quixote"), ("polars", "Polars"), ("acero", "Acero")) if key in totals
    ]
    sql_engines = [
        label
        for key, label in (("quixote-sql", "Quixote SQL"), ("duckdb", "DuckDB"), ("chdb", "chDB"), ("datafusion", "DataFusion"))
        if key in totals
    ]
    def _join_names(names: list[str]) -> str:
        if len(names) <= 1:
            return "".join(names)
        return ", ".join(names[:-1]) + " &amp; " + names[-1]
    method_parts = []
    if plan_engines:
        method_parts.append(f"{_join_names(plan_engines)}: hand-written plans")
    if sql_engines:
        method_parts.append(f"{_join_names(sql_engines)}: SQL")
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" '
        f'aria-label="{workload} total time from {threads[0]} to {threads[-1]} cores for {engines}">',
        f'  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="12" fill="{p["card_bg"]}" stroke="{p["border"]}"/>',
        f'  <text x="24" y="34" font-family="{FONT_SANS}" font-size="15" font-weight="650" fill="{p["text"]}">{workload} total time by core count (22 queries)</text>',
        f'  <text x="24" y="52" font-family="{FONT_SANS}" font-size="11.5" fill="{p["subtle"]}">{cpu}{placement} · log scales · lower is better</text>',
    ]
    if method_parts:
        out.append(
            f'  <text x="24" y="68" font-family="{FONT_SANS}" font-size="11" fill="{p["subtle"]}">{" · ".join(method_parts)}</text>'
        )
    for sec in y_ticks:
        y = py(sec)
        label = f"{sec:g}s"
        out.append(f'  <line x1="{left}" y1="{y:.1f}" x2="{right}" y2="{y:.1f}" stroke="{p["grid"]}" stroke-width="1" stroke-dasharray="3,3"/>')
        out.append(f'  <text x="{left - 8}" y="{y + 3.5:.1f}" text-anchor="end" font-family="{FONT_MONO}" font-size="10.5" fill="{p["subtle"]}">{label}</text>')
    for n in threads:
        x = px(n)
        out.append(f'  <line x1="{x:.1f}" y1="{bottom}" x2="{x:.1f}" y2="{bottom + 4}" stroke="{p["subtle"]}" stroke-width="1"/>')
        out.append(f'  <text x="{x:.1f}" y="{bottom + 18}" text-anchor="middle" font-family="{FONT_MONO}" font-size="10.5" fill="{p["subtle"]}">{n}</text>')
    out.append(f'  <line x1="{left}" y1="{bottom}" x2="{right}" y2="{bottom}" stroke="{p["subtle"]}" stroke-width="1"/>')
    out.append(f'  <text x="{(left + right) / 2:.1f}" y="{bottom + 36}" text-anchor="middle" font-family="{FONT_SANS}" font-size="11.5" fill="{p["muted"]}">Physical cores (threads)</text>')

    # Perfect scaling from Quixote's single-core time, as a reference.
    q = totals.get("quixote", {})
    if len(threads) >= 2 and threads[0] in q:
        base = q[threads[0]]
        x1, y1 = px(threads[0]), py(base)
        x2, y2 = px(threads[-1]), py(base * threads[0] / threads[-1])
        # The reference usually ends below the lowest tick; keep it inside the plot.
        out.append(f'  <clipPath id="plot"><rect x="{left}" y="{top}" width="{right - left}" height="{bottom - top}"/></clipPath>')
        out.append(f'  <line x1="{x1:.1f}" y1="{y1:.1f}" x2="{x2:.1f}" y2="{y2:.1f}" clip-path="url(#plot)" stroke="{p["quixote"]}" stroke-opacity="0.35" stroke-width="1.5" stroke-dasharray="1,4" stroke-linecap="round"/>')
        out.append(f'  <line x1="{w - 214}" y1="30" x2="{w - 190}" y2="30" stroke="{p["quixote"]}" stroke-opacity="0.5" stroke-width="1.5" stroke-dasharray="1,4" stroke-linecap="round"/>')
        out.append(f'  <text x="{w - 184}" y="34" font-family="{FONT_SANS}" font-size="11" fill="{p["subtle"]}">Quixote with perfect scaling</text>')

    labels = []
    for key, name, dash, shape in reversed(SCALING_ENGINES):
        series = totals.get(key)
        if not series:
            continue
        primary = key == "quixote"
        color = p[key]
        pts = [(px(n), py(series[n])) for n in sorted(series)]
        path = "M" + "L".join(f"{x:.1f} {y:.1f}" for x, y in pts)
        dash_attr = f' stroke-dasharray="{dash}"' if dash else ""
        out.append(f'  <path d="{path}" fill="none" stroke="{color}" stroke-width="{2.5 if primary else 2}" stroke-linejoin="round"{dash_attr}/>')
        for x, y in pts:
            out.append("  " + _marker(shape, x, y, color, p["card_bg"]))
        last = sorted(series)[-1]
        labels.append([pts[-1][1], key, name, series[last], primary])

    # Direct labels at the right end, nudged apart so they never overlap.
    labels.sort(key=lambda item: item[0])
    for i in range(1, len(labels)):
        labels[i][0] = max(labels[i][0], labels[i - 1][0] + 15)
    for y, key, name, sec, primary in labels:
        weight = "700" if primary or key == "quixote-sql" else "500"
        if primary:
            color = p["quixote_text"]
        elif key == "quixote-sql":
            color = p["quixote_sql_text"]
        else:
            color = p["muted"]
        out.append(f'  <text x="{right + 14}" y="{y + 4:.1f}" font-family="{FONT_SANS}" font-size="12" font-weight="{weight}" fill="{color}">{name}</text>')
        out.append(f'  <text x="{right + 114}" y="{y + 4:.1f}" font-family="{FONT_MONO}" font-size="11" fill="{color}">{sec:.1f}s</text>')

    quixote_built = _quixote_rev_label(data)

    suite = data["suite"]
    measured = [f'Measured by benchmarks/tpch/suite.py · median of {suite.get("timed_runs", "?")} timed runs per query']
    if suite.get("pin") == "physical":
        measured.append("one thread per pinned physical core")
    measured.append(_files_label(suite))
    records = data.get("records", [])
    if records and all("other_cpu_s" in r for r in records):
        checked = [f"other processes used at most {max(map(other_cpu_share, records)):.1%} of those cores"]
    else:
        checked = ["other processes not measured"]
    days = sorted({r["started_utc"][:10] for r in records if r.get("started_utc")})
    if days:
        checked.append(days[0] if len(days) == 1 else f"{days[0]} to {days[-1]}")
    checked.append(f"labels show {threads[-1]}-core totals · 22/22 verified")
    built_parts = [quixote_built]
    for eng, label in (
        ("polars", "Polars"),
        ("duckdb", "DuckDB"),
        ("chdb", "chDB"),
        ("acero", "Arrow Acero"),
        ("datafusion", "DataFusion"),
    ):
        if eng in totals:
            built_parts.append(_built_label(data, eng, label))
    built = " · ".join(built_parts)
    # Three short lines: one long line ran past the right edge of the image.
    for offset, text in ((44, " · ".join(measured)), (28, " · ".join(checked)), (12, built)):
        out.append(
            f'  <text x="24" y="{h - offset}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">{text}</text>'
        )
    out.append("</svg>")
    return "\n".join(out) + "\n"


def _shared_max_threads(data: dict, required: tuple[str, ...]) -> int | None:
    totals = data.get("totals") or {}
    if not all(eng in totals and totals[eng] for eng in required):
        return None
    common = set.intersection(*(set(totals[eng]) for eng in required))
    return max(common) if common else None


def _quixote_rev_label(data: dict) -> str:
    commits = data.get("commits", {})
    totals = data.get("totals", {})

    setup = data.get("settings", {}).get("quixote-sql")

    def _fmt(raw: str) -> str:
        return raw[:7] + (" with uncommitted changes" if raw.endswith("+uncommitted") else "")

    q_rev = commits.get("quixote") if "quixote" in totals else None
    sql_rev = commits.get("quixote-sql") if "quixote-sql" in totals else None
    if q_rev and sql_rev and q_rev != sql_rev:
        return f"Quixote {_fmt(q_rev)} · Quixote SQL {_fmt(sql_rev)}" + (f" ({setup})" if setup else "")
    if q_rev:
        return f"Quixote {_fmt(q_rev)}" + (f" (SQL: {setup})" if setup else "")
    if sql_rev:
        return f"Quixote SQL {_fmt(sql_rev)}" + (f" ({setup})" if setup else "")
    return f"Quixote {_fmt(data['suite']['source']['commit'])}"


def _peak_working_gib(report: dict | None) -> float | None:
    if not report:
        return None
    peaks = [q["peak_working_bytes"] for q in report.get("queries", []) if "peak_working_bytes" in q]
    return (max(peaks) / (1024.0 ** 3)) if peaks else None


def _query_memory_budget_label(data: dict, threads: int) -> str:
    """Format the per-query memory budget recorded on the plotted Quixote report(s), or '' if unset."""
    reports = data.get("reports") or {}
    present: list[tuple[str, str | None]] = []
    for eng, label in (("quixote", "plans"), ("quixote-sql", "SQL")):
        rep = reports.get(eng, {}).get(threads)
        if rep is None:
            continue
        limit = rep.get("query_memory_limit") or (rep.get("settings") or {}).get("query_memory_limit")
        present.append((label, str(limit).strip() if limit else None))
    if not present or any(limit is None for _, limit in present):
        return ""
    limits = [limit for _, limit in present]
    if set(limits) == {"default"}:
        return " (default query budget)"
    if len(set(limits)) == 1:
        return f" ({limits[0]}/query budget)"
    detail = ", ".join(f"{label} {limit}" for label, limit in present)
    return f" ({detail}/query budget)"


def render_headline_bar_svg(data: dict, mode: str, *, threads: int | None = None,
                            cpu_label: str | None = None) -> str:
    """Grouped horizontal bar chart at one core count separating unmodified SQL from hand-written plans."""
    p = PALETTES[mode]
    totals = data["totals"]
    reports = data.get("reports", {})
    versions = data.get("versions", {})
    t = threads if threads is not None else max(n for s in totals.values() for n in s)

    sql_rows = []
    for key, label in (
        ("quixote-sql", "Quixote SQL"),
        ("duckdb", f'DuckDB {versions.get("duckdb", "")}'.strip()),
        ("datafusion", f'DataFusion {versions.get("datafusion", "")}'.strip()),
        ("chdb", f'chDB {versions.get("chdb", "")}'.strip()),
    ):
        if key in totals and t in totals[key]:
            sql_rows.append((key, label, totals[key][t], _peak_working_gib(reports.get(key, {}).get(t))))

    plan_rows = []
    for key, label in (("quixote", "Quixote plans"), ("polars", f'Polars {versions.get("polars", "")} plans'.strip()),
                       ("acero", f'Acero {versions.get("acero", "")} plans'.strip())):
        if key in totals and t in totals[key]:
            plan_rows.append((key, label, totals[key][t], _peak_working_gib(reports.get(key, {}).get(t))))

    groups = [(name, rows) for name, rows in (("UNMODIFIED SQL", sql_rows), ("HAND-WRITTEN PLANS", plan_rows)) if rows]
    if not groups:
        raise ValueError(f"no engine totals available at {t} threads")

    max_s = max(val for _, rows in groups for _, _, val, _ in rows)
    step = 20 if max_s > 65 else (10 if max_s > 15 else 5)
    max_val = float(math.ceil((max_s * 1.08) / step) * step)
    ticks = list(range(0, int(max_val) + 1, step))

    w = 760
    bar_x = 152
    bar_max_w = 438
    row_pitch = 26
    bar_h = 16

    def bx(sec: float) -> float:
        return (sec / max_val) * bar_max_w

    suite = data["suite"]
    cpu = _display_cpu(suite, cpu_label)
    scale = suite.get("data_scale")
    workload = f"TPC-H SF {scale}" if scale else "TPC-H"
    placement = " · one socket" if suite.get("pin") == "physical" else ""

    grid_top = 66
    y_cursor = grid_top + 16
    group_layouts = []
    for g_idx, (g_name, rows) in enumerate(groups):
        if g_idx > 0:
            y_cursor += 14
        header_y = y_cursor
        y_cursor += 10
        row_ys = []
        for row in rows:
            row_ys.append((y_cursor, row))
            y_cursor += row_pitch
        group_layouts.append((g_name, header_y, row_ys))
    grid_bottom = y_cursor + 6
    h = grid_bottom + 68

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" '
        f'aria-label="{workload} total time at {t} cores comparing unmodified SQL engines and hand-written plans">',
        f'  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="12" fill="{p["card_bg"]}" stroke="{p["border"]}"/>',
        f'  <text x="24" y="32" font-family="{FONT_SANS}" font-size="15" font-weight="650" fill="{p["text"]}">{workload} total time at {t} cores (22 queries)</text>',
        f'  <text x="24" y="50" font-family="{FONT_SANS}" font-size="11.5" fill="{p["subtle"]}">{cpu}{placement} · median of {suite.get("timed_runs", "?")} runs · lower is better</text>',
    ]

    for sec in ticks:
        gx = bar_x + bx(sec)
        dash = "" if sec == 0 else ' stroke-dasharray="3,3"'
        out.append(f'  <line x1="{gx:.1f}" y1="{grid_top}" x2="{gx:.1f}" y2="{grid_bottom}" stroke="{p["grid"]}" stroke-width="1"{dash}/>')
        out.append(f'  <text x="{gx:.1f}" y="{grid_bottom + 16}" text-anchor="middle" font-family="{FONT_MONO}" font-size="10.5" fill="{p["subtle"]}">{sec}s</text>')

    for g_idx, (g_name, header_y, row_ys) in enumerate(group_layouts):
        if g_idx > 0:
            div_y = header_y - 16
            out.append(f'  <line x1="24" y1="{div_y}" x2="{w - 24}" y2="{div_y}" stroke="{p["border"]}" stroke-width="1"/>')
        out.append(
            f'  <text x="24" y="{header_y}" font-family="{FONT_SANS}" font-size="10" font-weight="700" '
            f'letter-spacing="0.06em" fill="{p["subtle"]}">{g_name}</text>'
        )
        base_s = row_ys[0][1][2]
        for ry, (key, label, sec, peak_gib) in row_ys:
            is_qx = key in ("quixote", "quixote-sql")
            color = p[key]
            tcolor = p["quixote_text"] if key == "quixote" else (p["quixote_sql_text"] if key == "quixote-sql" else p["muted"])
            bw = max(4.0, bx(sec))
            out.append(
                f'  <text x="{bar_x - 10}" y="{ry + 12}" text-anchor="end" font-family="{FONT_SANS}" '
                f'font-size="12" font-weight="{"700" if is_qx else "500"}" fill="{tcolor if is_qx else p["text"]}">{label}</text>'
            )
            out.append(f'  <rect x="{bar_x}" y="{ry}" width="{bw:.1f}" height="{bar_h}" rx="4" fill="{color}"/>')
            val_x = bar_x + bw + 8
            val_str = f"{sec:.2f} s"
            if is_qx and peak_gib is not None:
                meta = f"{peak_gib:.1f} GiB peak"
            elif not is_qx and base_s > 0:
                meta = f"{sec / base_s:.2f}x"
            else:
                meta = ""
            out.append(
                f'  <text x="{val_x:.1f}" y="{ry + 12}" font-family="{FONT_MONO}" font-size="11.5" '
                f'font-weight="{"700" if is_qx else "500"}" fill="{tcolor}">{val_str}</text>'
            )
            if meta:
                meta_x = val_x + len(val_str) * 7.2 + 6
                out.append(
                    f'  <text x="{meta_x:.1f}" y="{ry + 12}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">{meta}</text>'
                )

    records = data.get("records", [])
    if records and all("other_cpu_s" in r for r in records):
        quiet_part = f"other processes at most {max(map(other_cpu_share, records)):.1%}"
    elif _is_macos_suite(suite):
        quiet_part = "OS thread scheduling (macOS)"
    else:
        quiet_part = "other processes not measured"
    line1_parts = ["Measured by benchmarks/tpch/suite.py"]
    if suite.get("pin") == "physical":
        line1_parts.append("one thread per pinned physical core")
    line1_parts.append(_files_label(suite))
    line1_parts.extend([quiet_part, "22/22 verified"])
    line1 = " · ".join(line1_parts)
    built_parts = [f"{_quixote_rev_label(data)}{_query_memory_budget_label(data, t)}"]
    for eng, label in (("polars", "Polars"), ("duckdb", "DuckDB"), ("chdb", "chDB"), ("acero", "Arrow Acero"), ("datafusion", "DataFusion")):
        if eng in totals and t in totals[eng]:
            built_parts.append(_built_label(data, eng, label))
    line2 = " · ".join(built_parts)
    out.append(f'  <text x="24" y="{h - 28}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">{line1}</text>')
    out.append(f'  <text x="24" y="{h - 12}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">{line2}</text>')
    out.append("</svg>")
    return "\n".join(out) + "\n"


def render_per_query_comparison_svg(data: dict, mode: str, *, threads: int | None = None,
                                    cpu_label: str | None = None) -> str:
    """Vertical grouped bar chart comparing Q01-Q22 across Quixote plans, Quixote SQL, and DuckDB SQL."""
    p = PALETTES[mode]
    reports = data.get("reports", {})
    versions = data.get("versions", {})
    required = ("quixote", "quixote-sql", "duckdb")
    t = threads if threads is not None else _shared_max_threads(data, required)
    if t is None or any(t not in reports.get(eng, {}) for eng in required):
        raise ValueError("per-query comparison requires quixote, quixote-sql, and duckdb reports at a shared thread count")

    q_rep = {r["query"]: r["median_ms"] / 1000.0 for r in reports["quixote"][t]["queries"]}
    sql_rep = {r["query"]: r["median_ms"] / 1000.0 for r in reports["quixote-sql"][t]["queries"]}
    dk_rep = {r["query"]: r["median_ms"] / 1000.0 for r in reports["duckdb"][t]["queries"]}
    keys = [f"Q{i:02d}" for i in range(1, 23)]

    tot_q = sum(q_rep.values())
    tot_sql = sum(sql_rep.values())
    tot_dk = sum(dk_rep.values())
    max_s = max(max(q_rep.values()), max(sql_rep.values()), max(dk_rep.values()))
    step = 1.0 if max_s > 2.0 else 0.5
    max_y = math.ceil((max_s * 1.08) / step) * step
    n_ticks = int(round(max_y / step))
    y_ticks = [round(i * step, 2) for i in range(n_ticks + 1)]

    w, h = 760, 408
    left, right, top, bottom = 46, 738, 94, 318
    plot_w = right - left
    plot_h = bottom - top

    def py(sec: float) -> float:
        return bottom - (sec / max_y) * plot_h

    suite = data["suite"]
    cpu = _display_cpu(suite, cpu_label)
    scale = suite.get("data_scale")
    workload = f"TPC-H SF {scale}" if scale else "TPC-H"
    dk_ver = versions.get("duckdb", "")
    dk_label = f"DuckDB {dk_ver} SQL".strip()

    pin_part = f"{t} pinned physical cores" if suite.get("pin") == "physical" else f"{t} threads"
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" '
        f'aria-label="{workload} per-query latency at {t} cores: Quixote hand-written plans vs Quixote SQL vs DuckDB SQL">',
        f'  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="12" fill="{p["card_bg"]}" stroke="{p["border"]}"/>',
        f'  <text x="24" y="32" font-family="{FONT_SANS}" font-size="15" font-weight="650" fill="{p["text"]}">{workload} per-query latency: plans vs. SQL ({t} cores)</text>',
        f'  <text x="24" y="50" font-family="{FONT_SANS}" font-size="11.5" fill="{p["subtle"]}">{cpu} · {pin_part} · median of {suite.get("timed_runs", "?")} runs · lower is better</text>',
    ]

    legend = [
        (f"Quixote plans ({tot_q:.2f} s)", p["quixote"], 24),
        (f"Quixote SQL ({tot_sql:.2f} s)", p["quixote-sql"], 208),
        (f"{dk_label} ({tot_dk:.2f} s)", p["duckdb"], 384),
    ]
    for label, color, lx in legend:
        out.append(f'  <rect x="{lx}" y="62" width="10" height="10" rx="2.5" fill="{color}"/>')
        out.append(
            f'  <text x="{lx + 15}" y="71" font-family="{FONT_SANS}" font-size="11.5" font-weight="550" fill="{p["muted"]}">{label}</text>'
        )

    for sec in y_ticks:
        y = py(sec)
        dash = "" if sec == 0 else ' stroke-dasharray="3,3"'
        out.append(f'  <line x1="{left}" y1="{y:.1f}" x2="{right}" y2="{y:.1f}" stroke="{p["grid"]}" stroke-width="1"{dash}/>')
        label = f"{sec:g}s"
        out.append(f'  <text x="{left - 8}" y="{y + 3.5:.1f}" text-anchor="end" font-family="{FONT_MONO}" font-size="10.5" fill="{p["subtle"]}">{label}</text>')

    slot_w = plot_w / len(keys)
    bar_w = 7.0
    bar_gap = 1.4
    cluster_w = 3 * bar_w + 2 * bar_gap

    for idx, k in enumerate(keys):
        slot_x = left + idx * slot_w
        if idx % 2 == 1:
            out.append(
                f'  <rect x="{slot_x:.1f}" y="{top}" width="{slot_w:.1f}" height="{plot_h}" fill="{p["border"]}" opacity="0.22"/>'
            )
        cx = slot_x + (slot_w - cluster_w) / 2.0
        for b_idx, (val, color) in enumerate((
            (q_rep[k], p["quixote"]),
            (sql_rep[k], p["quixote-sql"]),
            (dk_rep[k], p["duckdb"]),
        )):
            bx = cx + b_idx * (bar_w + bar_gap)
            bh = max(2.0, (val / max_y) * plot_h)
            by = bottom - bh
            out.append(f'  <rect x="{bx:.1f}" y="{by:.1f}" width="{bar_w:.1f}" height="{bh:.1f}" rx="1.5" fill="{color}"/>')
        out.append(
            f'  <text x="{slot_x + slot_w / 2.0:.1f}" y="{bottom + 16}" text-anchor="middle" '
            f'font-family="{FONT_MONO}" font-size="9.5" font-weight="600" fill="{p["muted"]}">{k}</text>'
        )

    out.append(f'  <line x1="{left}" y1="{bottom}" x2="{right}" y2="{bottom}" stroke="{p["subtle"]}" stroke-width="1"/>')

    beats_dk = [k for k in keys if sql_rep[k] < dk_rep[k]]
    lost_dk = [k for k in keys if sql_rep[k] >= dk_rep[k]]
    within_1_5 = sum(1 for k in keys if sql_rep[k] <= 1.5 * q_rep[k])
    if not lost_dk:
        dk_phrase = f"all {len(beats_dk)}/22 queries"
    elif len(lost_dk) <= 3:
        dk_phrase = f"{len(beats_dk)}/22 queries (all except {', '.join(lost_dk)})"
    else:
        dk_phrase = f"{len(beats_dk)}/22 queries"
    summary_line = (
        f"Quixote SQL beats DuckDB on {dk_phrase} "
        f"and runs within 1.5x of hand-written plans on {within_1_5}/22"
    )
    records = data.get("records", [])
    if records and all("other_cpu_s" in r for r in records):
        quiet_part = f"other processes at most {max(map(other_cpu_share, records)):.1%}"
    elif _is_macos_suite(suite):
        quiet_part = "OS thread scheduling (macOS)"
    else:
        quiet_part = "other processes not measured"
    prov_line = (
        f"Measured by benchmarks/tpch/suite.py · {TITLES[data['suite']['condition']]} · {_quixote_rev_label(data)}{_query_memory_budget_label(data, t)} · "
        f"{_built_label(data, 'duckdb', 'DuckDB')} · {quiet_part} · 22/22 verified"
    )
    out.append(f'  <text x="24" y="{h - 40}" font-family="{FONT_SANS}" font-size="10.5" font-weight="550" fill="{p["muted"]}">{summary_line}</text>')
    out.append(f'  <text x="24" y="{h - 24}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">{prov_line}</text>')
    out.append(f'  <text x="24" y="{h - 10}" font-family="{FONT_SANS}" font-size="10" fill="{p["subtle"]}">Quixote plans run fixed physical plans; Quixote SQL and DuckDB plan unmodified SQL from scratch · {_files_label(suite)}</text>')
    out.append("</svg>")
    return "\n".join(out) + "\n"


def clickbench_other_cpu_share(record: dict) -> float:
    """Share of a ClickBench run's cores used by other processes."""
    return float(record["other_busy_cpus"]) / float(record["threads"])


def _verified_clickbench_total(path: Path, suite: dict, publication: bool) -> tuple[dict, dict, float]:
    """Validate one ClickBench engine report against its suite.json record."""
    report = json.loads(path.read_text())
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
            if not _is_macos_suite(suite):
                raise ValueError(f"{path}: the suite did not measure what other processes used during this run")
        else:
            _refuse_noise(path, record, other, clickbench_other_cpu_share(record))
    return report, record, report["total_median_ms"] / 1000.0


def _load_single_clickbench(directory: Path, *, publication: bool = True,
                            exclude_engines: set[str] | None = None,
                            allow_all_excluded: bool = False) -> dict:
    """Validate and load one ClickBench suite.py output directory."""
    excluded = exclude_engines or set()
    suite = json.loads((directory / "suite.json").read_text())
    if suite.get("benchmark") != "clickbench":
        raise ValueError(f"{directory}: not a ClickBench suite directory")
    condition = condition_of(suite, directory)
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
    for path in sorted(directory.glob(f"*-*t-{condition}.json")):
        engine_hint = path.name.removesuffix(f"-{condition}.json").rsplit("-", 1)[0]
        if engine_hint in excluded:
            continue
        report, record, seconds = _verified_clickbench_total(path, suite, publication)
        engine, threads = report["engine"], report["threads"]
        if engine in excluded:
            continue
        if versions.setdefault(engine, report["version"]) != report["version"]:
            raise ValueError(f"{path}: {engine} {report['version']} differs from {versions[engine]} at other thread counts")
        cpus = list(record.get("pinned_cpus") or [])
        if placements.setdefault(threads, cpus) != cpus:
            raise ValueError(f"{path}: bound to different CPUs than another engine at {threads} threads")
        totals.setdefault(engine, {})[threads] = seconds
        reports.setdefault(engine, {})[threads] = report
        records.append(record)
    present = {r["result"] for r in records}
    missing = sorted(
        r["result"]
        for r in suite.get("runs", [])
        if r.get("status") == "ok" and r.get("result") and r.get("engine") not in excluded and r["result"] not in present
    )
    if not allow_all_excluded:
        if not totals:
            raise ValueError(f"{directory}: no ClickBench engine reports")
        if missing:
            raise ValueError(f"{directory}: suite.json records {', '.join(missing)}, which is missing")
    else:
        if missing:
            raise ValueError(f"{directory}: suite.json records {', '.join(missing)}, which is missing")
        has_excluded_runs = any(
            r.get("status") == "ok" and r.get("result") and r.get("engine") in excluded
            for r in suite.get("runs", [])
        )
        if not totals and not has_excluded_runs:
            raise ValueError(f"{directory}: no ClickBench engine reports")
    return {
        "suite": suite,
        "totals": totals,
        "reports": reports,
        "versions": versions,
        "commits": dict.fromkeys(totals, built),
        "records": records,
        "placements": placements,
    }


def _check_compatible_clickbench_baseline(primary_suite: dict, baseline_suite: dict,
                                          primary_dir: Path, baseline_dir: Path) -> None:
    """Ensure a ClickBench competitor baseline matches the primary sweep's host, dataset, and settings."""
    p_host = primary_suite.get("host") or {}
    b_host = baseline_suite.get("host") or {}
    checks = [
        ("benchmark", primary_suite.get("benchmark"), baseline_suite.get("benchmark")),
        ("condition", primary_suite.get("condition"), baseline_suite.get("condition")),
        ("rows", primary_suite.get("rows"), baseline_suite.get("rows")),
        ("partitions", primary_suite.get("partitions"), baseline_suite.get("partitions")),
        ("dataset_sha256", primary_suite.get("dataset_sha256"), baseline_suite.get("dataset_sha256")),
        ("host.cpu_model", p_host.get("cpu_model"), b_host.get("cpu_model")),
        ("host.machine", p_host.get("machine"), b_host.get("machine")),
        ("host.visible_cpus", p_host.get("visible_cpus"), b_host.get("visible_cpus")),
        ("pin", primary_suite.get("pin"), baseline_suite.get("pin")),
        ("numa_node", primary_suite.get("numa_node"), baseline_suite.get("numa_node")),
        ("timed_runs", primary_suite.get("timed_runs"), baseline_suite.get("timed_runs")),
    ]
    mismatches = [
        f"{label}: primary={p_val!r} vs baseline={b_val!r}"
        for label, p_val, b_val in checks
        if p_val != b_val
    ]
    if not primary_suite.get("dataset_sha256"):
        mismatches.append("dataset_sha256: missing from suite.json")
    if mismatches:
        raise ValueError(
            f"{primary_dir} and baseline {baseline_dir} are not comparable ("
            + "; ".join(mismatches) + ")"
        )


def load_clickbench(directory: Path, *, publication: bool = True,
                    baseline_dir: Path | list[Path] | tuple[Path, ...] | None = None,
                    exclude_engines: set[str] | None = None) -> dict:
    """Validate and load one ClickBench suite.py output directory, optionally overlaying
    competitor engines from one or more verified same-host baseline sweeps."""
    excluded = set(exclude_engines or ())
    primary = _load_single_clickbench(directory, publication=publication, exclude_engines=excluded)
    _refuse_failed(primary["suite"], excluded)
    if baseline_dir is None:
        return _name_engines({k: v for k, v in primary.items() if k != "placements"})

    baseline_dirs = [baseline_dir] if isinstance(baseline_dir, Path) else list(baseline_dir)
    if not baseline_dirs:
        return _name_engines({k: v for k, v in primary.items() if k != "placements"})

    placements = dict(primary["placements"])
    totals = {engine: dict(series) for engine, series in primary["totals"].items()}
    reports = {engine: dict(series) for engine, series in primary["reports"].items()}
    versions = dict(primary["versions"])
    commits = dict(primary["commits"])
    records = list(primary["records"])

    for bdir in baseline_dirs:
        baseline = _load_single_clickbench(
            bdir, publication=publication, exclude_engines=set(totals) | excluded, allow_all_excluded=True
        )
        _check_compatible_clickbench_baseline(primary["suite"], baseline["suite"], directory, bdir)
        _refuse_failed(baseline["suite"], set(totals) | excluded)
        for engine, series in baseline["totals"].items():
            for threads in series:
                b_cpus = baseline["placements"][threads]
                if placements.setdefault(threads, b_cpus) != b_cpus:
                    raise ValueError(
                        f"{bdir}: {engine} at {threads} threads bound to different CPUs than {directory}"
                    )
            totals[engine] = dict(series)
            reports[engine] = dict(baseline["reports"][engine])
            versions[engine] = baseline["versions"][engine]
            commits[engine] = baseline["commits"][engine]
            records.extend(r for r in baseline["records"] if r["engine"] == engine)
    return _name_engines({
        "suite": primary["suite"],
        "totals": totals,
        "reports": reports,
        "versions": versions,
        "commits": commits,
        "records": records,
    })


def render_clickbench_summary_svg(
    panels: list[tuple[str, str, dict, int]], mode: str
) -> str:
    """Multi-host grouped horizontal bar chart for ClickBench (43 queries, 100M rows)."""
    if not panels:
        raise ValueError("ClickBench summary requires at least one host panel")
    p = PALETTES[mode]
    engine_order = (
        ("quixote-sql", "Quixote SQL", p["quixote"], p["quixote_text"]),
        ("duckdb", "DuckDB", p["duckdb"], p["muted"]),
        ("datafusion", "DataFusion", p["datafusion"], p["muted"]),
        ("chdb", "chDB", p["chdb"], p["muted"]),
    )
    active_engines = [
        e for e in engine_order
        if any(e[0] in data["totals"] and threads in data["totals"][e[0]] for _, _, data, threads in panels)
    ]
    all_vals = [
        data["totals"][key][threads]
        for _, _, data, threads in panels
        for key, _, _, _ in active_engines
        if key in data["totals"] and threads in data["totals"][key]
    ]
    if not all_vals:
        raise ValueError("no ClickBench totals available for summary")

    max_s = max(all_vals)
    step = 10 if max_s > 25 else 5
    max_val = float(math.ceil((max_s * 1.08) / step) * step)
    ticks = list(range(0, int(max_val) + 1, step))

    w = 760
    bar_x = 188
    bar_max_w = 400
    row_pitch = 23
    bar_h = 15
    group_gap = 20

    def bx(sec: float) -> float:
        return (sec / max_val) * bar_max_w

    grid_top = 80
    y_cursor = grid_top + 10
    layouts = []
    for g_idx, (title, sub, data, threads) in enumerate(panels):
        if g_idx > 0:
            y_cursor += group_gap
        rows = []
        for key, label, color, tcolor in active_engines:
            if key in data["totals"] and threads in data["totals"][key]:
                rows.append((
                    key, label, color, tcolor,
                    data["totals"][key][threads],
                    _peak_working_gib(data["reports"].get(key, {}).get(threads)),
                ))
        layouts.append((title, sub, y_cursor, rows))
        y_cursor += len(rows) * row_pitch
    grid_bottom = y_cursor + 6
    h = grid_bottom + 66

    first_suite = panels[0][2]["suite"]
    first_q_label = _quixote_rev_label(panels[0][2])
    for title, _sub, data, _threads in panels[1:]:
        s = data["suite"]
        if (s["condition"], s.get("rows"), s.get("partitions"), s.get("timed_runs")) != (
            first_suite["condition"], first_suite.get("rows"), first_suite.get("partitions"), first_suite.get("timed_runs")
        ):
            raise ValueError(
                f"ClickBench summary panel {title!r} has incompatible dataset or run count "
                f"(rows={s.get('rows')}, partitions={s.get('partitions')}, timed_runs={s.get('timed_runs')})"
            )
        if not s.get("files_sha256") or s["files_sha256"] != first_suite.get("files_sha256"):
            raise ValueError(
                f"ClickBench summary panel {title!r} did not read the files of the first panel, "
                "or a suite.json does not say which files it read"
            )
        q_label = _quixote_rev_label(data)
        if q_label != first_q_label:
            raise ValueError(
                f"ClickBench summary panel {title!r} uses {q_label}, "
                f"which differs from {first_q_label} in the first panel"
            )
    # An engine can be missing from some panels, so each is compared with the first panel that has it.
    built_labels = {}
    for title, _sub, data, _threads in panels:
        for key, label, _, _ in active_engines:
            if key not in data["totals"]:
                continue
            used = _built_label(data, key, label)
            if (first := built_labels.setdefault(key, used)) != used:
                raise ValueError(
                    f"ClickBench summary panel {title!r} uses {used}, "
                    f"which differs from {first} in an earlier panel"
                )
    rows_count = int(first_suite.get("rows") or 0)
    rows_label = f"~{round(rows_count / 1_000_000)}M rows" if rows_count >= 1_000_000 else f"{rows_count:,} rows"
    partitions = int(first_suite.get("partitions") or 1)
    file_label = f"{partitions}-file" if partitions != 1 else "1-file"
    shown_labels = [label for _, label, _, _ in active_engines]
    engines_desc = (
        shown_labels[0] if len(shown_labels) == 1
        else ", ".join(shown_labels[:-1]) + ", and " + shown_labels[-1]
    )
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" '
        f'aria-label="ClickBench total execution time across {len(panels)} machines for {engines_desc}">',
        f'  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="12" fill="{p["card_bg"]}" stroke="{p["border"]}"/>',
        f'  <text x="24" y="32" font-family="{FONT_SANS}" font-size="15" font-weight="650" fill="{p["text"]}">ClickBench total time (43 queries, {rows_label})</text>',
        f'  <text x="24" y="50" font-family="{FONT_SANS}" font-size="11.5" fill="{p["subtle"]}">{file_label} Zstd Parquet (hits) · unmodified SQL · median of {first_suite.get("timed_runs", "?")} runs · lower is better</text>',
    ]

    # Top-right legend
    lx = 24
    for _, label, color, _ in active_engines:
        out.append(f'  <rect x="{lx}" y="60" width="10" height="10" rx="2.5" fill="{color}"/>')
        out.append(
            f'  <text x="{lx + 15}" y="69" font-family="{FONT_SANS}" font-size="11.5" font-weight="550" fill="{p["muted"]}">{label}</text>'
        )
        lx += 116 if label == "Quixote SQL" else 92

    for sec in ticks:
        gx = bar_x + bx(sec)
        dash = "" if sec == 0 else ' stroke-dasharray="3,3"'
        out.append(f'  <line x1="{gx:.1f}" y1="{grid_top}" x2="{gx:.1f}" y2="{grid_bottom}" stroke="{p["grid"]}" stroke-width="1"{dash}/>')
        out.append(f'  <text x="{gx:.1f}" y="{grid_bottom + 16}" text-anchor="middle" font-family="{FONT_MONO}" font-size="10.5" fill="{p["subtle"]}">{sec}s</text>')

    for g_idx, (title, sub, gy, rows) in enumerate(layouts):
        if g_idx > 0:
            div_y = gy - group_gap / 2.0
            out.append(f'  <line x1="24" y1="{div_y:.1f}" x2="{w - 24}" y2="{div_y:.1f}" stroke="{p["border"]}" stroke-width="1"/>')
        mid_y = gy + (len(rows) * row_pitch) / 2.0
        esc_title = html.escape(title, quote=False)
        esc_sub = html.escape(sub, quote=False)
        out.append(f'  <text x="24" y="{mid_y - 4:.1f}" font-family="{FONT_SANS}" font-size="12.5" font-weight="650" fill="{p["text"]}">{esc_title}</text>')
        out.append(f'  <text x="24" y="{mid_y + 12:.1f}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">{esc_sub}</text>')
        qx_sec = next((r[4] for r in rows if r[0] == "quixote-sql"), 0.0)
        for idx, (key, _label, color, tcolor, sec, peak_gib) in enumerate(rows):
            ry = gy + idx * row_pitch
            is_qx = key == "quixote-sql"
            bw = max(4.0, bx(sec))
            out.append(f'  <rect x="{bar_x}" y="{ry}" width="{bw:.1f}" height="{bar_h}" rx="3.5" fill="{color}"/>')
            val_x = bar_x + bw + 8
            val_str = f"{sec:.2f} s"
            if is_qx and peak_gib is not None:
                meta = f"{peak_gib:.1f} GiB peak"
            elif not is_qx and qx_sec > 0:
                meta = f"{sec / qx_sec:.2f}x"
            else:
                meta = ""
            out.append(
                f'  <text x="{val_x:.1f}" y="{ry + 11.5:.1f}" font-family="{FONT_MONO}" font-size="11.5" '
                f'font-weight="{"700" if is_qx else "500"}" fill="{tcolor}">{val_str}</text>'
            )
            if meta:
                meta_x = val_x + len(val_str) * 7.2 + 6
                out.append(
                    f'  <text x="{meta_x:.1f}" y="{ry + 11.5:.1f}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">{meta}</text>'
                )

    linux_records = [
        r for _, _, data, _ in panels
        for r in data.get("records", [])
        if r.get("other_busy_cpus") is not None
    ]
    quiet_note = (
        f"Linux runs: other processes at most {max(map(clickbench_other_cpu_share, linux_records)):.1%}"
        if linux_records
        else "43/43 verified"
    )
    line1 = (
        f"Measured by benchmarks/clickbench/suite.py · {quiet_note} · 43/43 verified against DuckDB · "
        f"{_files_label(first_suite)}"
    )
    line2 = " · ".join([first_q_label, *(built_labels[key] for key, *_ in active_engines if key != "quixote-sql")])
    out.append(f'  <text x="24" y="{h - 28}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">{line1}</text>')
    out.append(f'  <text x="24" y="{h - 12}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">{line2}</text>')
    out.append("</svg>")
    return "\n".join(out) + "\n"


def render_clickbench_scaling_svg(data: dict, mode: str, *, cpu_label: str | None = None) -> str:
    """Log-log core-scaling chart for ClickBench (43 queries, 100M rows)."""
    p = PALETTES[mode]
    totals = data["totals"]
    suite = data["suite"]
    w, h = 760, 446
    left, right, top, bottom = 64, 584, 92, 350
    threads = sorted({n for series in totals.values() for n in series})
    lo_t, hi_t = math.log2(threads[0]), math.log2(threads[-1])
    values = [v for series in totals.values() for v in series.values()]
    ticks = [round(m * 10.0**e, 6) for e in range(-3, 6) for m in (1, 2, 5)]
    y_lo = max(t for t in ticks if t <= min(values))
    y_hi = min(t for t in ticks if t >= max(values))
    y_ticks = [t for t in ticks if y_lo <= t <= y_hi]

    def px(n: int) -> float:
        if hi_t == lo_t:
            return (left + right) / 2.0
        return left + (math.log2(n) - lo_t) / (hi_t - lo_t) * (right - left)

    def py(sec: float) -> float:
        if y_hi == y_lo:
            return (top + bottom) / 2.0
        return bottom - (math.log10(sec) - math.log10(y_lo)) / (math.log10(y_hi) - math.log10(y_lo)) * (bottom - top)

    cpu = _display_cpu(suite, cpu_label)
    placement = " · one socket" if suite.get("pin") == "physical" else ""
    shown = [name for key, name, *_ in CLICKBENCH_ENGINES if key in totals]
    engines_desc = shown[0] if len(shown) == 1 else ", ".join(shown[:-1]) + " and " + shown[-1]

    rows_count = int(suite.get("rows") or 0)
    rows_str = f"{rows_count / 1_000_000:.3f}M-row" if rows_count >= 1_000_000 else f"{rows_count:,}-row"
    partitions = int(suite.get("partitions") or 1)
    file_label = f"{partitions}-file" if partitions != 1 else "1-file"

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" '
        f'aria-label="ClickBench total time from {threads[0]} to {threads[-1]} cores for {engines_desc}">',
        f'  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="12" fill="{p["card_bg"]}" stroke="{p["border"]}"/>',
        f'  <text x="24" y="34" font-family="{FONT_SANS}" font-size="15" font-weight="650" fill="{p["text"]}">ClickBench total time by core count (43 queries)</text>',
        f'  <text x="24" y="52" font-family="{FONT_SANS}" font-size="11.5" fill="{p["subtle"]}">{cpu}{placement} · {file_label} Zstd Parquet · log scales · lower is better</text>',
        f'  <text x="24" y="68" font-family="{FONT_SANS}" font-size="11" fill="{p["subtle"]}">All engines run identical unmodified SQL against the same {rows_str} Parquet files</text>',
    ]

    for sec in y_ticks:
        y = py(sec)
        out.append(f'  <line x1="{left}" y1="{y:.1f}" x2="{right}" y2="{y:.1f}" stroke="{p["grid"]}" stroke-width="1" stroke-dasharray="3,3"/>')
        out.append(f'  <text x="{left - 8}" y="{y + 3.5:.1f}" text-anchor="end" font-family="{FONT_MONO}" font-size="10.5" fill="{p["subtle"]}">{sec:g}s</text>')
    for n in threads:
        x = px(n)
        out.append(f'  <line x1="{x:.1f}" y1="{bottom}" x2="{x:.1f}" y2="{bottom + 4}" stroke="{p["subtle"]}" stroke-width="1"/>')
        out.append(f'  <text x="{x:.1f}" y="{bottom + 18}" text-anchor="middle" font-family="{FONT_MONO}" font-size="10.5" fill="{p["subtle"]}">{n}</text>')
    out.append(f'  <line x1="{left}" y1="{bottom}" x2="{right}" y2="{bottom}" stroke="{p["subtle"]}" stroke-width="1"/>')
    out.append(f'  <text x="{(left + right) / 2:.1f}" y="{bottom + 36}" text-anchor="middle" font-family="{FONT_SANS}" font-size="11.5" fill="{p["muted"]}">Physical cores (threads)</text>')

    q = totals.get("quixote-sql", {})
    if len(threads) >= 2 and threads[0] in q:
        base = q[threads[0]]
        x1, y1 = px(threads[0]), py(base)
        x2, y2 = px(threads[-1]), py(base * threads[0] / threads[-1])
        out.append(f'  <clipPath id="cb-plot"><rect x="{left}" y="{top}" width="{right - left}" height="{bottom - top}"/></clipPath>')
        out.append(f'  <line x1="{x1:.1f}" y1="{y1:.1f}" x2="{x2:.1f}" y2="{y2:.1f}" clip-path="url(#cb-plot)" stroke="{p["quixote"]}" stroke-opacity="0.35" stroke-width="1.5" stroke-dasharray="1,4" stroke-linecap="round"/>')
        out.append(f'  <line x1="{w - 234}" y1="30" x2="{w - 210}" y2="30" stroke="{p["quixote"]}" stroke-opacity="0.5" stroke-width="1.5" stroke-dasharray="1,4" stroke-linecap="round"/>')
        out.append(f'  <text x="{w - 204}" y="34" font-family="{FONT_SANS}" font-size="11" fill="{p["subtle"]}">Quixote SQL with perfect scaling</text>')

    labels = []
    for key, name, dash, shape in reversed(CLICKBENCH_ENGINES):
        series = totals.get(key)
        if not series:
            continue
        primary = key == "quixote-sql"
        color = p["quixote"] if primary else p[key]
        pts = [(px(n), py(series[n])) for n in sorted(series)]
        path = "M" + "L".join(f"{x:.1f} {y:.1f}" for x, y in pts)
        dash_attr = f' stroke-dasharray="{dash}"' if dash else ""
        out.append(f'  <path d="{path}" fill="none" stroke="{color}" stroke-width="{2.5 if primary else 2}" stroke-linejoin="round"{dash_attr}/>')
        for x, y in pts:
            out.append("  " + _marker(shape, x, y, color, p["card_bg"]))
        last = sorted(series)[-1]
        labels.append([pts[-1][1], key, name, series[last], primary, last])

    labels.sort(key=lambda item: item[0])
    for i in range(1, len(labels)):
        labels[i][0] = max(labels[i][0], labels[i - 1][0] + 15)
    all_at_top = all(item[5] == threads[-1] for item in labels)
    for y, key, name, sec, primary, last in labels:
        weight = "700" if primary else "500"
        color = p["quixote_text"] if primary else p["muted"]
        sec_str = f"{sec:.2f}s" if all_at_top else f"{sec:.2f}s ({last}c)"
        out.append(f'  <text x="{right + 14}" y="{y + 4:.1f}" font-family="{FONT_SANS}" font-size="12" font-weight="{weight}" fill="{color}">{name}</text>')
        out.append(f'  <text x="{right + 114}" y="{y + 4:.1f}" font-family="{FONT_MONO}" font-size="11" fill="{color}">{sec_str}</text>')

    records = data.get("records", [])
    measured = [f'Measured by benchmarks/clickbench/suite.py · median of {suite.get("timed_runs", "?")} timed runs per query']
    if suite.get("pin") == "physical":
        measured.append("one thread per pinned physical core")
    measured.append(_files_label(suite))
    if records and all(r.get("other_busy_cpus") is not None for r in records):
        checked = [f"other processes used at most {max(map(clickbench_other_cpu_share, records)):.1%} of those cores"]
    elif _is_macos_suite(suite):
        checked = ["OS thread scheduling (macOS)"]
    else:
        checked = ["other processes not measured"]
    if all_at_top:
        checked.append(f"labels show {threads[-1]}-core totals · 43/43 verified")
    else:
        checked.append("labels show highest measured core totals · 43/43 verified")

    versions = data["versions"]
    built_parts = [_quixote_rev_label(data)]
    for eng, label in (("duckdb", "DuckDB"), ("datafusion", "DataFusion"), ("chdb", "chDB")):
        if eng in totals:
            built_parts.append(_built_label(data, eng, label))
    for offset, text in ((44, " · ".join(measured)), (28, " · ".join(checked)), (12, " · ".join(built_parts))):
        out.append(
            f'  <text x="24" y="{h - offset}" font-family="{FONT_SANS}" font-size="10.5" fill="{p["subtle"]}">{text}</text>'
        )
    out.append("</svg>")
    return "\n".join(out) + "\n"


def format_comparison_common_threads(tpch: dict, clickbench: dict) -> list[int]:
    """Validate and return all shared core counts for two paired SQL sweeps."""
    engines = ("quixote-sql", "quixote-sql-vortex")
    sweeps = (tpch, clickbench)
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
        f'<text x="24" y="55" font-size="14" fill="{p["muted"]}">Quixote SQL · {_display_cpu(suite)} · Lower times are better</text>',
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
        f'<text x="24" y="52" font-size="13" fill="{p["muted"]}">Quixote SQL · {_display_cpu(suite)} · Lower times are better</text>',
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


def render_logo_svg() -> str:
    """Minimal geometric Q + columnar bars mark for navbar and favicon."""
    return """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32" width="32" height="32" fill="none">
  <rect x="2" y="2" width="28" height="28" rx="7" fill="#0f766e"/>
  <rect x="8" y="15" width="3.5" height="9" rx="1.2" fill="#ccfbf1"/>
  <rect x="13.5" y="11" width="3.5" height="13" rx="1.2" fill="#ffffff"/>
  <rect x="19" y="8" width="3.5" height="16" rx="1.2" fill="#5eead4"/>
  <path d="M21.5 21.5L26 26" stroke="#ffffff" stroke-width="2.6" stroke-linecap="round"/>
</svg>
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, default=DATA_DIR,
                        help="Checkout of the benchmark-data branch (default: build/benchmark-data)")
    parser.add_argument("--scaling-dir", type=Path, default=None,
                        help="Suite output directory to render scaling SVGs from")
    parser.add_argument("--baseline-dir", type=Path, action="append", default=None,
                        help="Verified same-host suite directory providing static competitor engine baselines "
                             "(repeatable; used with --scaling-dir or --clickbench-scaling-dir)")
    parser.add_argument("--exclude-engine", action="append", default=None,
                        help="Engine or configuration to leave out of every chart and summary panel (repeatable)")
    parser.add_argument("--prefix", default=None,
                        help="Filename prefix override for --scaling-dir outputs (default: tpch-sf<scale>)")
    parser.add_argument("--cpu-label", default=None,
                        help="Display CPU name override for charts (useful on macOS where cpu_model is 'arm')")
    parser.add_argument("--no-scaling", action="store_true",
                        help="Skip the multi-core scaling line chart and write only the headline + per-query SVGs")
    parser.add_argument("--clickbench-scaling-dir", type=Path, default=None,
                        help="ClickBench suite output directory to render scaling SVGs from")
    parser.add_argument("--format-comparison", nargs=2, type=Path, metavar=("TPCH_DIR", "CLICKBENCH_DIR"),
                        help="Compare paired Quixote SQL Parquet and Vortex sweeps")
    parser.add_argument("--clickbench-summary", action="append", default=None,
                        help="ClickBench summary panel spec 'PATH|THREADS|TITLE|SUBTITLE[|BASELINE_PATH]' (repeatable)")
    parser.add_argument("--out-dir", type=Path, default=ASSETS_DIR,
                        help="Output directory for generated SVGs (default: docs/user/assets)")
    parser.add_argument("--allow-local", action="store_true",
                        help="Allow uncommitted or noisy runs when rendering scaling charts locally")
    args = parser.parse_args()
    if args.baseline_dir is not None and args.scaling_dir is None and args.clickbench_scaling_dir is None:
        parser.error("--baseline-dir requires --scaling-dir or --clickbench-scaling-dir")
    if args.exclude_engine is not None and not (args.scaling_dir or args.clickbench_scaling_dir or args.clickbench_summary):
        parser.error("--exclude-engine requires --scaling-dir, --clickbench-scaling-dir or --clickbench-summary")
    args.out_dir.mkdir(parents=True, exist_ok=True)
    if args.format_comparison:
        tpch = _load_single_scaling(args.format_comparison[0])
        clickbench = _load_single_clickbench(args.format_comparison[1])
        common = format_comparison_common_threads(tpch, clickbench)
        for mode in ("light", "dark"):
            svg = render_format_comparison_svg(tpch, clickbench, mode)
            (args.out_dir / f"parquet-vortex-{mode}.svg").write_text(svg)
            if len(common) >= 2:
                scaling_svg = render_format_scaling_svg(tpch, clickbench, mode)
                (args.out_dir / f"parquet-vortex-scaling-{mode}.svg").write_text(scaling_svg)
        return
    if args.clickbench_scaling_dir is not None or args.clickbench_summary is not None:
        if args.clickbench_scaling_dir is not None:
            cb_data = load_clickbench(
                args.clickbench_scaling_dir,
                publication=not args.allow_local,
                baseline_dir=args.baseline_dir,
                exclude_engines=set(args.exclude_engine or ()),
            )
            for mode in ("light", "dark"):
                (args.out_dir / f"clickbench-scaling-{mode}.svg").write_text(
                    render_clickbench_scaling_svg(cb_data, mode, cpu_label=args.cpu_label)
                )
        if args.clickbench_summary is not None:
            panels = []
            for spec in args.clickbench_summary:
                parts = spec.split("|")
                if len(parts) not in (4, 5):
                    parser.error(
                        f"invalid --clickbench-summary spec {spec!r}; "
                        "expected PATH|THREADS|TITLE|SUBTITLE[|BASELINE_PATH]"
                    )
                raw_path, raw_threads, title, subtitle = parts[:4]
                panel_baselines = [Path(p) for p in parts[4].split(",") if p] if len(parts) == 5 else None
                cb_data = load_clickbench(
                    Path(raw_path),
                    publication=not args.allow_local,
                    baseline_dir=panel_baselines,
                    exclude_engines=set(args.exclude_engine or ()),
                )
                panels.append((title, subtitle, cb_data, int(raw_threads)))
            for mode in ("light", "dark"):
                (args.out_dir / f"clickbench-summary-{mode}.svg").write_text(
                    render_clickbench_summary_svg(panels, mode)
                )
        print(f"Wrote ClickBench SVG assets to {args.out_dir}")
        return
    if args.scaling_dir is not None:
        data = load_scaling(
            args.scaling_dir,
            publication=not args.allow_local,
            baseline_dir=args.baseline_dir,
            exclude_engines=set(args.exclude_engine or ()),
        )
        scale = data["suite"].get("data_scale")
        prefix = args.prefix or (f"tpch-sf{scale}" if scale else "tpch")
        if not args.no_scaling:
            for mode in ("light", "dark"):
                (args.out_dir / f"{prefix}-scaling-{mode}.svg").write_text(
                    render_scaling_svg(data, mode, cpu_label=args.cpu_label)
                )
        top_t = _shared_max_threads(data, ("quixote", "quixote-sql", "duckdb"))
        if top_t is not None:
            for mode in ("light", "dark"):
                (args.out_dir / f"{prefix}-{top_t}c-summary-{mode}.svg").write_text(
                    render_headline_bar_svg(data, mode, threads=top_t, cpu_label=args.cpu_label)
                )
                (args.out_dir / f"{prefix}-{top_t}c-queries-{mode}.svg").write_text(
                    render_per_query_comparison_svg(data, mode, threads=top_t, cpu_label=args.cpu_label)
                )
        print(f"Wrote scaling SVG assets to {args.out_dir}")
        return

    runs = args.data_dir / "tpch" / "sf100-8t"
    if not runs.is_dir():
        parser.exit(1, f"{runs} not found. Check out the benchmark-data branch first:\n"
                       "  git fetch origin benchmark-data\n"
                       "  git worktree add build/benchmark-data benchmark-data\n")
    linux = _load_suite(runs / "linux-quixote-duckdb.json", runs / "linux-datafusion.json")
    m4 = _load_suite(runs / "m4-quixote-duckdb.json", runs / "m4-datafusion.json")

    for mode in ("light", "dark"):
        (args.out_dir / f"tpch-sf100-summary-{mode}.svg").write_text(
            render_summary_svg(linux, m4, mode)
        )
        (args.out_dir / f"tpch-sf100-queries-{mode}.svg").write_text(
            render_queries_svg(linux, m4, mode)
        )

    (args.out_dir / "logo.svg").write_text(render_logo_svg())
    print(f"Wrote SVG assets to {args.out_dir}")


if __name__ == "__main__":
    main()
