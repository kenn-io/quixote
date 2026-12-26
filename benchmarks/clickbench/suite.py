"""Run the ClickBench comparison across engines and thread counts.

Usage:
  uv run --no-sync python benchmarks/clickbench/suite.py \\
    --condition warm-session --data-dir build/clickbench-data/partitioned \\
    --out-dir build/clickbench-results/partitioned \\
    --engines quixote-sql-open,duckdb-metadata-cache,datafusion-pushdown,chdb \\
    --threads 64,32,16,8 --runs 3

`--condition` says what a time means (docs/benchmarking.md): a warm session, in which each
engine runs in one process for each thread count and every query once untimed, or the
first run of every query in a new process. Results go to
`<engine>-<threads>t-<condition>.json`. On Linux with `numactl`, `--pin physical`
binds each run to the first N physical cores of `--numa-node` and to that node's
memory. `suite.json` records commands, dataset fingerprint, source revision, and
per-run background CPU usage on the pinned cores. Rerunning with the same output
directory skips completed runs.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import kept_queries, prepare_vortex
from benchmarks.clickbench import harness
from benchmarks.clickbench.spec import CLICKBENCH_SPECS
from benchmarks.conditions import FIRST_RUN, TITLES, WARM_SESSION, result_name
from benchmarks.engines import CONFIGURATIONS, ran_as_configured
from benchmarks.first_run import disk_bytes_read
from benchmarks.tpch.cpus import (
    busy_cpu_seconds,
    children_cpu_seconds,
    socket_cpus,
    physical_cores,
    shared_machine,
    stop_children_too,
    turn_totals,
    wait_until_quiet,
)
from benchmarks.tpch.harness import dataset_origin, io_threads
from benchmarks.tpch.suite import (
    check_clients,
    count_reads,
    disturbance,
    exit_with,
    first_run_command,
    forget_outdated,
    has_parts,
    host_environment,
    keep_failed,
    run_engine,
    runner_environment,
    set_aside,
    source_revision,
    write_manifest,
)

DEFAULT_ENGINES = ("quixote-sql-open", "duckdb-metadata-cache", "datafusion-pushdown", "chdb")
QUIXOTE_ENGINES = ("quixote-sql", "quixote-sql-open", "quixote-sql-vortex")
ALL_ENGINES = (*QUIXOTE_ENGINES, *CONFIGURATIONS)
NAMES = {
    "quixote-sql": "Quixote (SQL)",
    "quixote-sql-open": "Quixote (SQL, opened scan)",
    "quixote-sql-vortex": "Quixote (SQL, Vortex)",
    **{name: config.label for name, config in CONFIGURATIONS.items()},
}


def _shown(path: Path) -> str:
    path = path.resolve()
    return str(path.relative_to(REPO_ROOT)) if path.is_relative_to(REPO_ROOT) else str(path)


def engine_command(engine: str, args: argparse.Namespace, threads: int, out: Path) -> tuple[list[str], dict]:
    data = _shown(args.data_dir)
    first_run = args.condition == FIRST_RUN
    common = ["--data-dir", data, "--threads", str(threads)]
    if not first_run:
        common.extend(["--runs", str(args.runs), "--out", _shown(out)])
        if args.queries:
            common.extend(["--queries", args.queries])
    if args.allow_failures:
        common.append("--allow-failures")
    env: dict[str, str] = {}
    if engine in QUIXOTE_ENGINES:
        cmd = [
            "uv", "run", "--no-sync", "python", "benchmarks/clickbench/bench_quixote.py",
            *common,
            "--io-threads", str(args.io_threads),
            "--memory-limit", args.memory_limit,
            "--query-memory-limit", args.query_memory_limit,
            "--max-spill-bytes", args.max_spill_bytes,
            *([] if first_run else ["--one-runtime"]),
        ]
        if engine == "quixote-sql-vortex":
            cmd.extend(["--format", "vortex"])
        if engine == "quixote-sql-open":
            cmd.append("--open-scans")
    elif engine in CONFIGURATIONS:
        config = CONFIGURATIONS[engine]
        cmd = ["uv", "run", "--no-project", f"benchmarks/clickbench/bench_{config.engine}.py", *common,
               "--configuration", engine]
        if config.engine == "datafusion":
            env["TOKIO_WORKER_THREADS"] = str(threads)
    else:
        raise ValueError(f"unknown engine {engine}")
    if first_run:
        cmd = first_run_command(cmd, args, harness.parse_queries(args.queries) or sorted(CLICKBENCH_SPECS), out)
    return cmd, env


def dataset_fingerprint(manifest: dict) -> str:
    payload = {
        "dataset": manifest.get("dataset"),
        "rows": manifest.get("rows"),
        "files": [
            (f.get("file"), f.get("sha256"))
            for f in (manifest.get("tables", {}).get("hits", {}).get("files") or [])
        ],
        "queries": {
            k: {
                "sha256": v.get("sha256"),
                "reference_sha256": v.get("reference_sha256"),
                "first_split": v.get("first_split"),
                "last_split": v.get("last_split"),
            }
            for k, v in sorted((manifest.get("queries") or {}).items())
        },
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


PROVENANCE_KEYS = (
    "benchmark",
    "condition",
    "dataset",
    "rows",
    "partitions",
    "dataset_sha256",
    "vortex_sha256",
    "source",
    "queries",
    "pin",
    "numa_node",
    "timed_runs",
    "io_threads",
    "memory_limit",
    "query_memory_limit",
    "max_spill_bytes",
)


def incompatible_provenance(existing: dict, expected: dict) -> list[str]:
    """Return provenance keys whose values differ between an existing suite and a new run."""
    different = [k for k in PROVENANCE_KEYS if existing.get(k) != expected.get(k)]
    if (existing.get("host") or {}).get("cpu_model") != expected["host"]["cpu_model"]:
        different.append("host.cpu_model")
    return different


def is_complete_report(
    path: Path,
    engine: str,
    threads: int,
    *,
    expected_queries: list[str],
    expected_runs: int,
    expected_dataset: str,
    expected_rows: int,
    expected_settings: dict | None,
    manifest_runs: list[dict],
    allow_failures: bool,
    condition: str,
) -> bool:
    try:
        raw = path.read_bytes()
        report = json.loads(raw)
    except (OSError, json.JSONDecodeError):
        return False
    if not isinstance(report, dict):
        return False
    summary = report.get("summary")
    queries = report.get("queries")
    if not isinstance(summary, dict) or not isinstance(queries, list):
        return False
    if (
        report.get("engine") != engine
        or report.get("threads") != threads
        or report.get("condition") != condition
        or report.get("runs") != expected_runs
        or report.get("dataset") != expected_dataset
        or report.get("rows") != expected_rows
        or summary.get("total") != len(expected_queries)
        or [q.get("query") for q in queries if isinstance(q, dict)] != expected_queries
        # A report with a failed query has no total.
        or not (isinstance(report.get("total_median_ms"), (int, float)) or summary.get("failed"))
        or not report.get("version")
    ):
        return False
    if expected_settings is not None:
        actual_settings = report.get("settings")
        if not isinstance(actual_settings, dict):
            return False
        if {"warmup": True, **actual_settings} != {"warmup": True, **expected_settings}:
            return False
    if not ran_as_configured(engine, report) or (not allow_failures and summary.get("failed") != 0):
        return False
    if condition == FIRST_RUN and not has_parts(report):
        return False
    digest = hashlib.sha256(raw).hexdigest()
    recorded = next(
        (
            r
            for r in manifest_runs
            if r.get("engine") == engine and r.get("threads") == threads and r.get("status") == "ok"
        ),
        None,
    )
    if recorded is None or recorded.get("result") != path.name or recorded.get("sha256") != digest:
        return False
    return True


def summarize(out_dir: Path) -> str:
    suite = json.loads((out_dir / "suite.json").read_text())
    reports: list[dict] = []
    for entry in suite.get("runs") or []:
        name = entry.get("result")
        if entry.get("status") != "ok" or not name:
            continue
        rpath = out_dir / name
        if not rpath.exists():
            continue
        raw = rpath.read_bytes()
        if entry.get("sha256") and hashlib.sha256(raw).hexdigest() != entry["sha256"]:
            continue
        reports.append(json.loads(raw))
    totals: dict[str, dict[int, tuple[float | None, int, int]]] = {}
    for r in reports:
        s = r["summary"]
        totals.setdefault(r["engine"], {})[r["threads"]] = (
            r["total_median_ms"],
            s["passed"],
            s["total"],
        )
    engines = [e for e in ALL_ENGINES if e in totals]
    threads = sorted({n for series in totals.values() for n in series}, reverse=True)
    selected_queries = suite.get("queries") or []
    if len(selected_queries) == len(CLICKBENCH_SPECS):
        query_desc = f"all {len(selected_queries)} queries (Q00-Q42)"
    elif selected_queries:
        query_desc = f"{len(selected_queries)}/{len(CLICKBENCH_SPECS)} queries ({', '.join(selected_queries)})"
    else:
        query_desc = "selected queries"
    lines = [
        f"# ClickBench, {TITLES[suite['condition']].lower()} ({suite['dataset']}, {suite['rows']:,} rows) "
        f"on {suite['host']['cpu_model']}",
        "",
        f"Total of median seconds across passed queries ({suite['timed_runs']} timed "
        f"run{'s' if suite['timed_runs'] != 1 else ''} per query; {query_desc}). "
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
                total, passed, tot = totals[e][n]
                cells.append(f"{'no total' if total is None else f'{total / 1000:.2f} s'} ({passed}/{tot})")
        lines.append(f"| {n} | " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--condition", choices=tuple(TITLES), required=True,
                        help="What is timed: the first run of each query in a new process, or a warm session")
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--engines", default=",".join(DEFAULT_ENGINES))
    parser.add_argument("--threads", default="8", help="Comma-separated thread counts")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--queries", help="Optional subset of queries, e.g. 0-42")
    parser.add_argument("--io-threads", type=io_threads, default="default", help="Quixote I/O threads")
    parser.add_argument("--memory-limit", default="default", help="Quixote runtime memory limit, such as '64 GiB'")
    parser.add_argument("--query-memory-limit", default="default", help="Quixote per-query budget")
    parser.add_argument("--max-spill-bytes", default="none", help="Quixote's limit for temporary files, such as '64 GiB'")
    parser.add_argument("--allow-failures", action="store_true")
    has_numactl = sys.platform == "linux" and shutil.which("numactl") is not None
    parser.add_argument("--pin", choices=("physical", "none"), default="physical" if has_numactl else "none")
    parser.add_argument("--numa-node", type=int, default=0)
    parser.add_argument("--max-background-cpus", type=float, default=None)
    parser.add_argument("--settle-timeout", type=float, default=600.0)
    parser.add_argument("--run-timeout", type=float, default=None)
    parser.add_argument("--lock", type=Path, default=None,
                        help="Share the machine: hold this lock file only while queries run, and let other "
                             "benchmarks that use it run between queries")
    parser.add_argument("--check-clients", action="store_true",
                        help="Also time DuckDB and DataFusion through their own clients at the highest thread count, "
                             "and fail if our scripts are slower (benchmarks/README.md)")
    parser.add_argument("--count-reads", action="store_true",
                        help="Also run each engine once under strace, and record how often a query opens a file "
                             "and reads its footer")
    args = parser.parse_args()
    stop_children_too()
    if args.lock and args.run_timeout:
        parser.error("--run-timeout would count the time spent waiting for --lock")

    if args.max_background_cpus is not None and busy_cpu_seconds([]) is None:
        parser.error("--max-background-cpus needs to measure other processes, and this system does not say what they use")

    args.data_dir = args.data_dir.resolve()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    if args.condition == FIRST_RUN:
        if "quixote-sql-vortex" in engines:
            parser.error("no first run for quixote-sql-vortex")
        if args.check_clients or args.allow_failures:
            parser.error("--check-clients and --allow-failures need a warm session")
    thread_counts = sorted({int(t) for t in args.threads.split(",") if t.strip()}, reverse=True)
    qids = harness.parse_queries(args.queries)
    selected_qids = qids if qids is not None else sorted(CLICKBENCH_SPECS)
    expected_queries = [f"Q{qid:02d}" for qid in selected_qids]
    cores = physical_cores(args.numa_node) if args.pin == "physical" else []
    if args.pin == "physical" and not cores:
        parser.error(f"NUMA node {args.numa_node} has no allowed physical cores")
    if cores and max(thread_counts) > len(cores):
        parser.error(f"NUMA node {args.numa_node} has {len(cores)} allowed physical cores")

    data_manifest = harness.load_manifest(args.data_dir)
    manifest_path = args.out_dir / "suite.json"
    expected_config: dict = {
        "benchmark": "clickbench",
        "condition": args.condition,
        "dataset": data_manifest["dataset"],
        "rows": data_manifest["rows"],
        "partitions": data_manifest["partitions"],
        "dataset_sha256": dataset_fingerprint(data_manifest),
        **dataset_origin(args.data_dir),
        "source": source_revision(),
        "queries": expected_queries,
        "pin": args.pin,
        "numa_node": args.numa_node if args.pin == "physical" else None,
        "timed_runs": args.runs,
        "io_threads": args.io_threads,
        "memory_limit": args.memory_limit,
        "query_memory_limit": args.query_memory_limit,
        "max_spill_bytes": args.max_spill_bytes,
        "host": harness.host_info(),
    }
    if "quixote-sql-vortex" in engines:
        expected_config["vortex_sha256"] = prepare_vortex.verify(args.data_dir, check_parquet=True)
    manifest: dict
    if manifest_path.exists():
        existing = json.loads(manifest_path.read_text())
        mismatches = incompatible_provenance(existing, expected_config)
        if mismatches:
            sys.exit(
                f"Refusing to resume incompatible suite in {args.out_dir}: "
                f"mismatched {', '.join(mismatches)}. Use a fresh --out-dir."
            )
        manifest = existing
    else:
        manifest = {"runs": [], **expected_config}

    def save_manifest() -> None:
        write_manifest(manifest_path, manifest)

    quixote_settings = {
        "io_threads": args.io_threads,
        "memory_limit": args.memory_limit,
        "query_memory_limit": args.query_memory_limit,
        "max_spill_bytes": args.max_spill_bytes,
        "warmup": args.condition == WARM_SESSION,
        "one_runtime": args.condition == WARM_SESSION,
    }

    def measured(engine: str, threads: int, runs: list[dict] | None = None) -> bool:
        """Whether the directory has a complete result of the setup that this call measures."""
        return is_complete_report(
            args.out_dir / result_name(engine, threads, args.condition),
            engine,
            threads,
            expected_queries=expected_queries,
            expected_runs=args.runs,
            expected_dataset=data_manifest["dataset"],
            expected_rows=data_manifest["rows"],
            expected_settings=({**quixote_settings, "open_scans": engine == "quixote-sql-open"}
                               if engine in QUIXOTE_ENGINES else None),
            manifest_runs=manifest["runs"] if runs is None else runs,
            allow_failures=args.allow_failures,
            condition=args.condition,
        )

    forget_outdated(args.out_dir, manifest, measured)
    save_manifest()

    failed: list[str] = []
    for engine in engines:
        for threads in thread_counts:
            out = args.out_dir / result_name(engine, threads, args.condition)
            if out.exists():
                print(f"skipping completed {out.name}", flush=True)
                continue

            tmp_out = out.with_name(f"{out.stem}.tmp{out.suffix}")
            tmp_out.unlink(missing_ok=True)
            cmd, extra_env = engine_command(engine, args, threads, tmp_out)
            if args.pin == "physical":
                pinned = cores[:threads]
                cpu_arg = ",".join(str(c) for c in pinned)
                cmd = ["numactl", f"--physcpubind={cpu_arg}", f"--membind={args.numa_node}", *cmd]
            else:
                pinned = None
            mon_cpus = socket_cpus(pinned or [])

            # With a lock, the runner waits for a quiet machine at the start of each turn.
            if args.max_background_cpus is not None and not args.lock:
                wait_until_quiet(mon_cpus, args.max_background_cpus, args.settle_timeout)

            kept = kept_queries.of_run(out, engine, args.lock, {**expected_config, "environment": host_environment(), "command": cmd}) if args.condition == WARM_SESSION else None
            resumed = bool(kept_queries.KeptQueries(kept).records)
            env = {**runner_environment(), **extra_env, **({kept_queries.VARIABLE: str(kept)} if kept else {})}
            env.pop("VIRTUAL_ENV", None)
            busy_before = busy_cpu_seconds(mon_cpus)
            child_before, read_before = children_cpu_seconds(), disk_bytes_read()
            started_utc = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            t0 = time.monotonic()
            print(f"\n==> {engine} {threads}t, {TITLES[args.condition].lower()}", flush=True)
            error = ""
            with shared_machine(args.lock, args.max_background_cpus, args.settle_timeout) as (turn_env, lock_fd):
                try:
                    completed = run_engine(cmd, {**env, **turn_env}, args.run_timeout, lock_fd)
                except subprocess.CalledProcessError as exc:
                    completed, error = False, exc.stderr
            if kept:
                kept.unlink(missing_ok=True)  # Only a suite that was stopped leaves it.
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
                "started_utc": started_utc,
                "elapsed_s": round(elapsed, 2),
                "other_busy_cpus": other_cpu,
                # Nobody knows what a run read that was stopped before.
                "disk_read_bytes": None if resumed else disk_bytes_read(read_before),
                **({"resumed": True} if resumed else {}),
                "watched": "socket",
                "pinned_cpus": pinned,
                "host_env": host_environment(),
                "command": cmd,
            }
            if completed and args.lock:
                # Between turns the machine belonged to others, so only the turns count.
                turns = turn_totals(json.loads(tmp_out.read_text()))
                entry.update(shared=True, elapsed_s=turns["wall_s"], total_elapsed_s=round(elapsed, 2))
                if "other_cpu_s" in turns:
                    entry["other_busy_cpus"] = round(turns["other_cpu_s"] / max(turns["wall_s"], 1e-3), 4)
            if completed:
                tmp_out.replace(out)
                result = {"status": "ok", "result": out.name, "sha256": hashlib.sha256(out.read_bytes()).hexdigest()}
                if reason := disturbance(json.loads(out.read_text()), args.max_background_cpus):
                    entry.update(status="disturbed", error=reason)
                    error = reason
                    set_aside(out)
                elif measured(engine, threads, [{**entry, **result}]):
                    entry.update(result)
                else:
                    error = "the report is incomplete or of another setup"
                    set_aside(out)
            if "status" not in entry:
                entry.update({"status": "failed", "error": error} if error else {"status": "timeout"})
                entry.update(keep_failed(tmp_out, out))
            manifest["runs"] = [
                r for r in manifest["runs"] if (r["engine"], r["threads"]) != (engine, threads)
            ] + [entry]
            save_manifest()
            if error:
                # One engine that cannot run a query says nothing about the others.
                print(f"{engine} {threads}t failed: {error}", flush=True)
                failed.append(f"{engine} at {threads} threads")
            elif not completed:
                print(f"{engine} {threads}t timed out after {args.run_timeout}s; skipping lower threads", flush=True)
                break

    summary = summarize(args.out_dir)
    (args.out_dir / "summary.md").write_text(summary)
    print("\n" + summary, flush=True)
    top = max(thread_counts)
    if args.count_reads:
        count_reads(engines, top, args, cores[:top], manifest, save_manifest, engine_command)
    slowed = check_clients("clickbench", engines, top, args, cores[:top], manifest, save_manifest) if args.check_clients else []
    exit_with(failed, slowed)


if __name__ == "__main__":
    main()
