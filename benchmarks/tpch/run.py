# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Reproduce the TPC-H comparison on this machine with one command.

Usage, from a clone of the repository:
  uv run benchmarks/tpch/run.py --scale 10

The command:
  1. checks for CMake, Ninja and a C++ compiler,
  2. creates the locked Python environment and builds Quixote with -O2,
  3. generates the TPC-H Parquet files and reference answers if missing,
  4. runs Quixote, DuckDB, Acero and DataFusion at each thread count,
  5. writes summary.md and a scaling chart next to the JSON results.

Rerun the same command to resume: finished data and runs are kept.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))

from benchmarks.conditions import WARM_SESSION  # noqa: E402
from benchmarks.engines import CONFIGURATIONS  # noqa: E402
from benchmarks.tpch.cpus import core_count, default_thread_counts, stop_children_too  # noqa: E402

ENGINES = ("quixote", "polars", "duckdb-metadata-cache", "acero", "datafusion-pushdown")
SUMMARY_ENGINES = ("quixote", "quixote-sql", "quixote-sql-open", "quixote-sql-open-keys", "polars", *CONFIGURATIONS, "acero")
NAMES = {
    "quixote": "Quixote",
    "quixote-sql": "Quixote (SQL)",
    "quixote-sql-open": "Quixote (SQL, opened scans)",
    "quixote-sql-open-keys": "Quixote (SQL, opened scans, declared keys)",
    "polars": "Polars",
    **{name: config.label for name, config in CONFIGURATIONS.items()},
    "acero": "Acero",
}
OPT_FLAGS = "-O2 -g0 -DNDEBUG"


def step(text: str) -> None:
    print(f"\n==> {text}", flush=True)


def run(cmd: list[str]) -> None:
    """Run a step in the checkout. `uv run` points VIRTUAL_ENV at this script's own
    environment, so drop it and let each command find the project's .venv."""
    print("$ " + " ".join(cmd), flush=True)
    env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"}
    process = subprocess.Popen(cmd, cwd=REPO_ROOT, env=env)
    try:
        code = process.wait()
    except BaseException:
        process.terminate()
        process.wait()
        raise
    if code:
        raise subprocess.CalledProcessError(code, cmd)


def _version(tool: str) -> tuple[int, ...] | None:
    out = subprocess.run([tool, "--version"], capture_output=True, text=True)
    match = re.search(r"(\d+)\.(\d+)(?:\.(\d+))?", out.stdout)
    return tuple(int(g) for g in match.groups() if g) if match else None


def check_tools() -> list[str]:
    """Return a list of problems, each with the fix."""
    problems = []
    if shutil.which("cmake") is None:
        problems.append("CMake 3.28 or later is missing. Install it with your package manager or `uv tool install cmake`.")
    elif (_version("cmake") or (0,)) < (3, 28):
        problems.append("CMake is older than 3.28. Install a newer one, for example with `uv tool install cmake`.")
    if shutil.which("ninja") is None:
        problems.append("Ninja is missing. Install it with your package manager or `uv tool install ninja`.")
    if not any(shutil.which(c) for c in ("c++", "clang++", "g++")):
        problems.append("No C++ compiler found. Install GCC 13+ or Clang 17+ (Xcode command line tools on macOS).")
    return problems


def summarize(out_dir: Path) -> str:
    reports = [json.loads(p.read_text()) for p in sorted(out_dir.glob(f"*-*t-{WARM_SESSION}.json"))]
    totals: dict[str, dict[int, float]] = {}
    for r in reports:
        totals.setdefault(r["engine"], {})[r["threads"]] = r["total_median_ms"] / 1000.0
    engines = [e for e in SUMMARY_ENGINES if e in totals]
    threads = sorted({n for series in totals.values() for n in series}, reverse=True)
    suite = json.loads((out_dir / "suite.json").read_text())
    lines = [
        f"# TPC-H SF {suite['data_scale']} on {suite['host']['cpu_model']}",
        "",
        f"Warm session: total of the median seconds for 22 queries ({suite['timed_runs']} timed "
        f"run{'s' if suite['timed_runs'] != 1 else ''} per query). "
        f"Source {suite['source']['commit'][:10]}{' (uncommitted changes)' if suite['source']['dirty'] else ''}, "
        f"core pinning: {suite['pin']}.",
        "",
        "| Threads | " + " | ".join(NAMES[e] for e in engines) + " |",
        "| ---: | " + " | ".join("---:" for _ in engines) + " |",
    ]
    for n in threads:
        cells = [f"{totals[e][n]:.2f}" if n in totals[e] else "" for e in engines]
        lines.append(f"| {n} | " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scale", default="1", help="TPC-H scale factor: 1 is about 0.25 GB, 100 about 23 GB")
    parser.add_argument("--threads", help="Comma-separated thread counts (default: halving from the core count)")
    parser.add_argument("--engines", default=",".join(ENGINES))
    parser.add_argument("--runs", type=int, default=3, help="Timed runs per query after one checked warmup")
    parser.add_argument("--data-dir", type=Path, help="Default: build/tpch-data/sf<scale>")
    parser.add_argument("--out-dir", type=Path, help="Default: build/tpch-results/sf<scale>")
    parser.add_argument("--build-dir", type=Path, help="CMake build directory for the Quixote wheel")
    parser.add_argument("--skip-build", action="store_true", help="Use the Quixote already installed in .venv")
    parser.add_argument("--pin", choices=("physical", "none"), help="Core binding (default: physical with numactl)")
    args = parser.parse_args()
    stop_children_too()
    engines = [e.strip() for e in args.engines.split(",")]
    configured = [e for e in engines if e in CONFIGURATIONS]
    if len({CONFIGURATIONS[e].engine for e in configured}) < len(configured):
        parser.error(f"choose one of {', '.join(configured)}: the chart shows one configuration of an engine "
                     "(benchmarks/tpch/suite.py measures several)")

    data_dir = (args.data_dir or REPO_ROOT / "build" / "tpch-data" / f"sf{args.scale}").resolve()
    out_dir = (args.out_dir or REPO_ROOT / "build" / "tpch-results" / f"sf{args.scale}").resolve()
    build_dir = args.build_dir.resolve() if args.build_dir else (None if args.skip_build else (REPO_ROOT / "build" / "wheel" / "tpch-bench").resolve())
    cores = core_count()
    threads = args.threads or ",".join(str(n) for n in default_thread_counts(cores))

    step("Checking tools")
    problems = [] if args.skip_build else check_tools()
    if problems:
        sys.exit("Cannot build Quixote:\n  - " + "\n  - ".join(problems))
    if sys.platform == "linux" and shutil.which("numactl") is None:
        print("numactl not found: runs will not be pinned to physical cores. Install numactl to pin them.")
    print(f"{cores} physical cores available per run; thread counts {threads}")

    if not args.skip_build:
        step("Creating the Python environment")
        run(["uv", "sync", "--managed-python", "--locked", "--no-install-project", "--group", "dev", "--group", "interop"])
        step(f"Building Quixote with {OPT_FLAGS}")
        run(["uv", "pip", "install", "--python", ".venv", "--no-build-isolation", "--no-deps",
             "--reinstall-package", "quixote-engine", ".",
             "-C", f"build-dir={build_dir}",
             "-C", "cmake.build-type=Release",
             "-C", f"cmake.define.CMAKE_CXX_FLAGS_RELEASE={OPT_FLAGS}",
             "-C", f"cmake.define.CMAKE_C_FLAGS_RELEASE={OPT_FLAGS}"])

    if (data_dir / "manifest.json").exists():
        step(f"Using existing data in {data_dir}")
    else:
        step(f"Generating TPC-H SF {args.scale} in {data_dir}")
        run(["uv", "run", "--no-project", "benchmarks/tpch/generate.py", str(data_dir),
             "--scale", args.scale, "--threads", str(cores), "--timing-runs", "1"])

    step("Running the engines")
    cmd = ["uv", "run", "--no-sync", "python", "benchmarks/tpch/suite.py", "--condition", WARM_SESSION, "--data-dir", str(data_dir),
           "--out-dir", str(out_dir), "--engines", args.engines, "--threads", threads, "--runs", str(args.runs)]
    if build_dir is not None:
        cmd += ["--build-dir", str(build_dir)]
    if args.pin:
        cmd += ["--pin", args.pin]
    run(cmd)

    step("Summary")
    summary = summarize(out_dir)
    (out_dir / "summary.md").write_text(summary)
    print(summary)
    if len(threads.split(",")) > 1:
        sys.path.insert(0, str(REPO_ROOT / "scripts"))
        import render_benchmark_charts as charts

        # A local chart states how busy the machine was and whether the checkout had
        # uncommitted changes. Only a published chart refuses such runs.
        # The directory may hold another configuration from an earlier run.
        data = charts.load_scaling(out_dir, publication=False, exclude_engines=set(CONFIGURATIONS) - set(engines))
        for mode in ("light", "dark"):
            (out_dir / f"scaling-{mode}.svg").write_text(charts.render_scaling_svg(data, mode))
    print(f"Results, summary.md and charts are in {out_dir}")


if __name__ == "__main__":
    main()
