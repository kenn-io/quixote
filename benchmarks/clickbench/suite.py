"""Run the ClickBench comparison across engines and thread counts.

Usage:
  uv run --no-sync python benchmarks/clickbench/suite.py \\
    --data-dir build/clickbench-data/partitioned \\
    --out-dir build/clickbench-results/partitioned \\
    --engines quixote-sql,duckdb,datafusion,chdb \\
    --threads 64,32,16,8 --runs 3

Each engine runs in a fresh process for each thread count and writes JSON
results to `<engine>-<threads>t.json`. On Linux with `numactl`, `--pin physical`
binds each run to the first N physical cores of `--numa-node` and to that node's
memory. `suite.json` records commands, dataset fingerprint, source revision, and
per-run background CPU usage on the pinned cores. Rerunning with the same output
directory skips completed runs.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.clickbench import harness
from benchmarks.tpch.cpus import (
    allowed_cpus,
    busy_cpu_seconds,
    children_cpu_seconds,
    monitored_cpus,
    physical_cores,
    wait_until_quiet,
    with_siblings,
)
from benchmarks.tpch.suite import host_environment, source_revision

ALL_ENGINES = ("quixote-sql", "duckdb", "datafusion", "chdb")
NAMES = {
    "quixote-sql": "Quixote (SQL)",
    "duckdb": "DuckDB",
    "datafusion": "DataFusion",
    "chdb": "chDB",
}


def _shown(path: Path) -> str:
    path = path.resolve()
    return str(path.relative_to(REPO_ROOT)) if path.is_relative_to(REPO_ROOT) else str(path)


def engine_command(engine: str, args: argparse.Namespace, threads: int, out: Path) -> tuple[list[str], dict]:
    data = _shown(args.data_dir)
    common = ["--data-dir", data, "--threads", str(threads), "--runs", str(args.runs), "--out", _shown(out)]
    if args.queries:
        common.extend(["--queries", args.queries])
    if args.allow_failures:
        common.append("--allow-failures")
    env: dict[str, str] = {}
    if engine == "quixote-sql":
        cmd = [
            "uv", "run", "--no-sync", "python", "benchmarks/clickbench/bench_quixote.py",
            *common,
            "--io-threads", str(args.io_threads),
            "--memory-limit", args.memory_limit,
            "--query-memory-limit", args.query_memory_limit,
            "--max-spill-bytes", args.max_spill_bytes,
        ]
    elif engine == "duckdb":
        cmd = ["uv", "run", "--no-project", "benchmarks/clickbench/bench_duckdb.py", *common]
    elif engine == "datafusion":
        cmd = ["uv", "run", "--no-project", "benchmarks/clickbench/bench_datafusion.py", *common]
        env["TOKIO_WORKER_THREADS"] = str(threads)
    elif engine == "chdb":
        cmd = ["uv", "run", "--no-project", "benchmarks/clickbench/bench_chdb.py", *common]
    else:
        raise ValueError(f"unknown engine {engine}")
    return cmd, env


def dataset_fingerprint(manifest: dict) -> str:
    payload = {
        "dataset": manifest.get("dataset"),
        "rows": manifest.get("rows"),
        "files": [
            (f.get("file"), f.get("sha256"))
            for f in (manifest.get("tables", {}).get("hits", {}).get("files") or [])
        ],
        "queries": {k: v.get("sha256") for k, v in sorted((manifest.get("queries") or {}).items())},
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def is_complete_report(path: Path, engine: str, threads: int, expected_total: int, allow_failures: bool) -> bool:
    try:
        report = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError):
        return False
    if not isinstance(report, dict):
        return False
    summary = report.get("summary")
    if not isinstance(summary, dict):
        return False
    if (
        report.get("engine") != engine
        or report.get("threads") != threads
        or summary.get("total") != expected_total
        or not isinstance(report.get("total_median_ms"), (int, float))
        or not report.get("version")
    ):
        return False
    if not allow_failures and summary.get("failed") != 0:
        return False
    return True


def run_engine(cmd: list[str], env: dict, timeout: float | None) -> bool:
    process = subprocess.Popen(cmd, cwd=REPO_ROOT, env=env, start_new_session=True)
    try:
        code = process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        return False
    except BaseException:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        raise
    if code:
        raise subprocess.CalledProcessError(code, cmd)
    return True


def summarize(out_dir: Path) -> str:
    reports = [json.loads(p.read_text()) for p in sorted(out_dir.glob("*-*t.json"))]
    totals: dict[str, dict[int, tuple[float, int, int]]] = {}
    for r in reports:
        s = r["summary"]
        totals.setdefault(r["engine"], {})[r["threads"]] = (
            r["total_median_ms"] / 1000.0,
            s["passed"],
            s["total"],
        )
    engines = [e for e in ALL_ENGINES if e in totals]
    threads = sorted({n for series in totals.values() for n in series}, reverse=True)
    suite = json.loads((out_dir / "suite.json").read_text())
    lines = [
        f"# ClickBench ({suite['dataset']}, {suite['rows']:,} rows) on {suite['host']['cpu_model']}",
        "",
        f"Total of median seconds across passed queries ({suite['timed_runs']} timed "
        f"run{'s' if suite['timed_runs'] != 1 else ''} per query). "
        f"Source {suite['source']['commit'][:10]}{' (uncommitted changes)' if suite['source']['dirty'] else ''}, "
        f"core pinning: {suite['pin']}.",
        "",
        "| Threads | " + " | ".join(NAMES[e] for e in engines) + " |",
        "| ---: | " + " | ".join("---:" for _ in engines) + " |",
    ]
    for n in threads:
        cells = []
        for e in engines:
            if n not in totals[e]:
                cells.append("")
            else:
                sec, passed, tot = totals[e][n]
                suffix = f" ({passed}/{tot})" if passed != tot else ""
                cells.append(f"{sec:.2f} s{suffix}")
        lines.append(f"| {n} | " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--engines", default=",".join(ALL_ENGINES))
    parser.add_argument("--threads", default="8", help="Comma-separated thread counts")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--queries", help="Optional subset of queries, e.g. 0-42")
    parser.add_argument("--io-threads", type=int, default=8)
    parser.add_argument("--memory-limit", default="64GiB")
    parser.add_argument("--query-memory-limit", default="16GiB")
    parser.add_argument("--max-spill-bytes", default="64GiB")
    parser.add_argument("--allow-failures", action="store_true")
    has_numactl = sys.platform == "linux" and shutil.which("numactl") is not None
    parser.add_argument("--pin", choices=("physical", "none"), default="physical" if has_numactl else "none")
    parser.add_argument("--numa-node", type=int, default=0)
    parser.add_argument("--max-background-cpus", type=float, default=None)
    parser.add_argument("--settle-timeout", type=float, default=600.0)
    parser.add_argument("--run-timeout", type=float, default=None)
    args = parser.parse_args()

    if args.max_background_cpus is not None and busy_cpu_seconds([]) is None:
        parser.error("--max-background-cpus requires /proc/stat")

    args.data_dir = args.data_dir.resolve()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    thread_counts = [int(t) for t in args.threads.split(",") if t.strip()]
    qids = harness.parse_queries(args.queries)
    expected_total = len(qids) if qids is not None else 43
    cores = physical_cores(args.numa_node) if args.pin == "physical" else []
    if args.pin == "physical" and not cores:
        parser.error(f"NUMA node {args.numa_node} has no allowed physical cores")
    if cores and max(thread_counts) > len(cores):
        parser.error(f"NUMA node {args.numa_node} has {len(cores)} allowed physical cores")

    data_manifest = harness.load_manifest(args.data_dir)
    manifest_path = args.out_dir / "suite.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {"runs": []}
    manifest.update(
        {
            "benchmark": "clickbench",
            "dataset": data_manifest["dataset"],
            "rows": data_manifest["rows"],
            "partitions": data_manifest["partitions"],
            "dataset_sha256": dataset_fingerprint(data_manifest),
            "source": source_revision(),
            "host": harness.host_info(),
            "pin": args.pin,
            "numa_node": args.numa_node if args.pin == "physical" else None,
            "timed_runs": args.runs,
            "io_threads": args.io_threads,
            "memory_limit": args.memory_limit,
            "query_memory_limit": args.query_memory_limit,
            "max_spill_bytes": args.max_spill_bytes,
        }
    )

    def save_manifest() -> None:
        tmp = manifest_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(manifest, indent=2) + "\n")
        tmp.replace(manifest_path)

    save_manifest()

    for engine in engines:
        for threads in thread_counts:
            out = args.out_dir / f"{engine}-{threads}t.json"
            if is_complete_report(out, engine, threads, expected_total, args.allow_failures):
                print(f"skipping completed {out.name}", flush=True)
                continue

            cmd, extra_env = engine_command(engine, args, threads, out)
            if args.pin == "physical":
                pinned = cores[:threads]
                cpu_arg = ",".join(str(c) for c in pinned)
                cmd = ["numactl", f"--physcpubind={cpu_arg}", f"--membind={args.numa_node}", *cmd]
                mon_cpus = monitored_cpus(pinned)
            else:
                pinned = None
                mon_cpus = allowed_cpus()

            if args.max_background_cpus is not None:
                wait_until_quiet(mon_cpus, args.max_background_cpus, args.settle_timeout)

            env = {**os.environ, **extra_env}
            env.pop("VIRTUAL_ENV", None)
            busy_before = busy_cpu_seconds(mon_cpus)
            child_before = children_cpu_seconds()
            t0 = time.monotonic()
            print(f"\n==> {engine} {threads}t", flush=True)
            completed = run_engine(cmd, env, args.run_timeout)
            elapsed = time.monotonic() - t0
            busy_after = busy_cpu_seconds(mon_cpus)
            child_after = children_cpu_seconds()

            other_cpu = None
            if busy_before is not None and busy_after is not None:
                delta_busy = max(0.0, busy_after - busy_before)
                delta_child = max(0.0, child_after - child_before)
                other_cpu = round(max(0.0, delta_busy - delta_child) / max(elapsed, 1e-6), 4)

            entry = {
                "engine": engine,
                "threads": threads,
                "status": "ok" if completed else "timeout",
                "elapsed_s": round(elapsed, 2),
                "other_busy_cpus": other_cpu,
                "pinned_cpus": pinned,
                "host_env": host_environment(),
                "command": cmd,
            }
            if completed and out.exists():
                entry["result"] = out.name
                entry["sha256"] = hashlib.sha256(out.read_bytes()).hexdigest()
            manifest["runs"] = [
                r for r in manifest["runs"] if (r["engine"], r["threads"]) != (engine, threads)
            ] + [entry]
            save_manifest()
            if not completed:
                print(f"{engine} {threads}t timed out after {args.run_timeout}s; skipping lower threads", flush=True)
                break

    summary = summarize(args.out_dir)
    (args.out_dir / "summary.md").write_text(summary)
    print("\n" + summary, flush=True)


if __name__ == "__main__":
    main()
