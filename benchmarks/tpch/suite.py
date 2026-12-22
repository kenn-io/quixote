"""Run the TPC-H comparison across engines and thread counts.

Usage:
  uv run --no-sync python benchmarks/tpch/suite.py \\
    --data-dir build/tpch-data/sf100 --out-dir build/tpch-results/sf100 \\
    --engines quixote,duckdb-metadata-cache,acero,datafusion --threads 64,32,16,8,4,2,1 --runs 3

Each engine runs in a fresh process for each thread count and writes JSON
results to `<engine>-<threads>t.json`. On Linux with
`numactl`, `--pin physical` (the default there) binds each run to the first N
physical cores of `--numa-node` and to that node's memory, so N threads means N
cores. `suite.json` records the commands and source revision and, for each
run, the host settings, the SHA-256 of its result file and how much CPU time
other processes used on the benchmark's cores. Rerunning with the same output
directory skips completed runs.

Quixote runs through `eval.py` in the project environment, so build and install
the package first ("Run it yourself" in docs/user/benchmarks.md lists the
commands). The other engines run as uv scripts with pinned versions.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import signal
import subprocess
import sys
import time

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import prepare_vortex
from benchmarks.engines import CONFIGURATIONS
from benchmarks.tpch import harness
from benchmarks.tpch.cpus import (
    allowed_cpus,
    background_cpus,
    busy_cpu_seconds,
    children_cpu_seconds,
    monitored_cpus,
    physical_cores,
    shared_machine,
    stop_children_too,
    turn_totals,
    wait_until_quiet,
    with_siblings,
)

ENGINES = ("quixote", "polars", "duckdb-metadata-cache", "acero", "datafusion")
QUIXOTE_ENGINES = ("quixote", "quixote-sql", "quixote-sql-vortex")
ALL_ENGINES = (*QUIXOTE_ENGINES, "polars", *CONFIGURATIONS, "chdb", "acero", "datafusion")


def _shown(path: Path) -> str:
    """A path relative to the checkout when inside it, so records hold no home directory."""
    path = path.resolve()
    return str(path.relative_to(REPO_ROOT)) if path.is_relative_to(REPO_ROOT) else str(path)


def engine_command(engine: str, args: argparse.Namespace, threads: int, out: Path) -> tuple[list[str], dict]:
    data = _shown(args.data_dir)
    common = ["--data-dir", data, "--threads", str(threads), "--runs", str(args.runs), "--out", _shown(out)]
    env: dict[str, str] = {}
    if engine in QUIXOTE_ENGINES:
        cmd = [
            "uv", "run", "--no-sync", "python", "benchmarks/tpch/eval.py",
            "--data-dir", data, "--mode", "benchmark", "--require-all",
            "--threads", str(threads), "--io-threads", str(args.io_threads), "--runs", str(args.runs),
            "--memory-limit", args.memory_limit, "--query-memory-limit", args.query_memory_limit,
            "--build-dir", _shown(args.build_dir), "--json-out", _shown(out),
        ]
        if engine != "quixote":
            cmd.extend(["--frontend", "sql"])
        if engine == "quixote-sql-vortex":
            cmd.extend(["--format", "vortex"])
    elif engine == "polars":
        cmd = ["uv", "run", "--no-project", "benchmarks/tpch/bench_polars.py", *common]
        env["POLARS_MAX_THREADS"] = str(threads)
    elif engine in CONFIGURATIONS:
        config = CONFIGURATIONS[engine]
        cmd = ["uv", "run", "--no-project", f"benchmarks/tpch/bench_{config.engine}.py", *common, *config.flags]
    elif engine == "chdb":
        cmd = ["uv", "run", "--no-project", "benchmarks/tpch/bench_chdb.py", *common]
    elif engine == "acero":
        cmd = ["uv", "run", "--no-project", "benchmarks/tpch/bench_acero.py", *common]
    elif engine == "datafusion":
        cmd = ["uv", "run", "--no-project", "benchmarks/tpch/bench_datafusion.py", *common]
        env["TOKIO_WORKER_THREADS"] = str(threads)
    else:
        raise ValueError(f"unknown engine {engine}")
    return cmd, env


def normalize_quixote(out: Path, args: argparse.Namespace, cpus: int | None, *, engine: str = "quixote") -> None:
    """Add the harness report fields to eval.py's output, keeping its own fields."""
    report = json.loads(out.read_text())
    import quixote

    report.update(
        engine=engine,
        version=quixote.__version__,
        runs=args.runs,
        host={**harness.host_info(), **({"visible_cpus": cpus} if cpus else {})},
        total_median_ms=round(sum(q["median_ms"] for q in report["queries"]), 3),
        settings={
            "io_threads": args.io_threads,
            "memory_limit": args.memory_limit,
            "query_memory_limit": args.query_memory_limit,
        },
    )
    out.write_text(json.dumps(report, indent=2) + "\n")


def default_build_dir() -> Path:
    """Locate the wheel build tree matching this interpreter, or fall back to build/dev."""
    wheel_root = REPO_ROOT / "build" / "wheel"
    bench_build = wheel_root / "tpch-bench"
    if (bench_build / "CMakeCache.txt").exists():
        return bench_build
    wheel_builds = sorted(p.parent for p in wheel_root.glob("*/CMakeCache.txt"))
    if len(wheel_builds) == 1:
        return wheel_builds[0]
    py_tag = f"cp{sys.version_info.major}{sys.version_info.minor}"
    matching = [p for p in wheel_builds if py_tag in p.name]
    if len(matching) == 1:
        return matching[0]
    return REPO_ROOT / "build" / "dev"


def source_revision() -> dict:
    def git(*cmd: str) -> str:
        return subprocess.run(["git", *cmd], cwd=REPO_ROOT, capture_output=True, text=True, check=True).stdout.strip()

    return {"commit": git("rev-parse", "HEAD"), "dirty": bool(git("status", "--porcelain", "--untracked-files=no"))}


def is_complete_report(path: Path, engine: str, threads: int) -> bool:
    """True when `path` holds a validated, normalized, 22/22 passing engine report."""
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
        or summary.get("passed") != 22
        or summary.get("failed") != 0
        or not isinstance(report.get("total_median_ms"), (int, float))
        or not report.get("version")
    ):
        return False
    if engine == "quixote-sql-vortex" and (report.get("frontend"), report.get("file_format")) != ("sql", "vortex"):
        return False
    if engine in QUIXOTE_ENGINES and summary.get("simd_ok") is not True:
        return False
    return True


def dataset_fingerprint(manifest: dict) -> str:
    """Stable hash of the dataset's table and golden-answer SHA-256 digests."""
    payload = {
        "scale": manifest.get("scale"),
        "row_group_size": manifest.get("row_group_size"),
        "tables": {k: v.get("sha256") for k, v in sorted((manifest.get("tables") or {}).items())},
        "queries": {k: v.get("sha256") for k, v in sorted((manifest.get("queries") or {}).items())},
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def validate_resume_manifest(existing: dict, expected: dict) -> None:
    """Reject resuming a non-empty suite directory with incompatible provenance."""
    if not existing.get("runs"):
        return
    checks = [
        ("data_scale", existing.get("data_scale"), expected["data_scale"]),
        ("dataset_sha256", existing.get("dataset_sha256"), expected["dataset_sha256"]),
        ("vortex_sha256", existing.get("vortex_sha256"), expected.get("vortex_sha256")),
        ("source", existing.get("source"), expected["source"]),
        ("host.cpu_model", (existing.get("host") or {}).get("cpu_model"), expected["host"].get("cpu_model")),
        ("pin", existing.get("pin"), expected["pin"]),
        ("numa_node", existing.get("numa_node"), expected["numa_node"]),
        ("timed_runs", existing.get("timed_runs"), expected["timed_runs"]),
        ("io_threads", existing.get("io_threads"), expected["io_threads"]),
        ("memory_limit", existing.get("memory_limit"), expected["memory_limit"]),
        ("query_memory_limit", existing.get("query_memory_limit"), expected["query_memory_limit"]),
    ]
    mismatches = [
        f"{label}: existing={old!r} vs current={new!r}"
        for label, old, new in checks
        if old != new
    ]
    if mismatches:
        raise ValueError(
            "cannot resume suite directory with different configuration ("
            + "; ".join(mismatches)
            + "); choose a new --out-dir"
        )


def host_environment() -> dict:
    """Kernel settings that change benchmark results, where the host exposes them."""
    files = {
        "cpu_governor": "/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor",
        "cpu_boost": "/sys/devices/system/cpu/cpufreq/boost",
        "smt": "/sys/devices/system/cpu/smt/control",
        "transparent_hugepages": "/sys/kernel/mm/transparent_hugepage/enabled",
    }
    found = {}
    for name, path in files.items():
        try:
            found[name] = Path(path).read_text().strip()
        except OSError:
            continue
    return found


def runner_environment() -> dict[str, str]:
    """This process's environment, without what another suite may have left for its runners."""
    return {k: v for k, v in os.environ.items() if not k.startswith("BENCHMARK_")}


def run_engine(cmd: list[str], env: dict, timeout: float | None, pass_fds: tuple[int, ...] = ()) -> bool:
    """Run one engine process tree to completion. False means it was stopped at `timeout`."""
    process = subprocess.Popen(cmd, cwd=REPO_ROOT, env=env, start_new_session=True, pass_fds=pass_fds)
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


def is_recorded_report(path: Path, engine: str, threads: int, manifest: dict) -> bool:
    """True when `path` is a complete report that the manifest records exactly once, unchanged."""
    if not is_complete_report(path, engine, threads):
        return False
    records = [r for r in manifest.get("runs", []) if r.get("result") == path.name]
    return (
        len(records) == 1
        and (records[0]["engine"], records[0]["threads"]) == (engine, threads)
        and records[0].get("sha256") == hashlib.sha256(path.read_bytes()).hexdigest()
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--engines", default=",".join(ENGINES))
    parser.add_argument("--threads", default="8", help="Comma-separated thread counts, run in this order")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--io-threads", type=int, default=8, help="Quixote I/O threads")
    parser.add_argument("--memory-limit", default="16 GiB", help="Quixote runtime memory limit")
    parser.add_argument("--query-memory-limit", default="8 GiB", help="Quixote per-query budget")
    parser.add_argument("--build-dir", type=Path, default=None,
                        help="Quixote build tree for eval.py's SIMD audit (default: the package build "
                             "under build/wheel, else build/dev)")
    has_numactl = sys.platform == "linux" and shutil.which("numactl") is not None
    parser.add_argument("--pin", choices=("physical", "none"), default="physical" if has_numactl else "none")
    parser.add_argument("--numa-node", type=int, default=0)
    parser.add_argument("--max-background-cpus", type=float, default=None,
                        help="Before each run, wait until other processes keep no more than this many of the "
                             "benchmark's CPUs busy, and stop if they still do after --settle-timeout")
    parser.add_argument("--settle-timeout", type=float, default=600.0, help="Seconds to wait for a quiet machine")
    parser.add_argument("--run-timeout", type=float, default=None,
                        help="Stop an engine run after this many seconds, record it as timed out and skip that "
                             "engine's lower thread counts")
    parser.add_argument("--lock", type=Path, default=None,
                        help="Share the machine: hold this lock file only while queries run, and let other "
                             "benchmarks that use it run between queries (not for the Quixote engines yet)")
    args = parser.parse_args()
    stop_children_too()
    if args.lock and args.run_timeout:
        parser.error("--run-timeout would count the time spent waiting for --lock")
    if args.max_background_cpus is not None and busy_cpu_seconds([]) is None:
        parser.error("--max-background-cpus needs /proc/stat to measure other processes, "
                     "and this system has none; run without the limit")

    args.data_dir = args.data_dir.resolve()
    if args.build_dir is None:
        args.build_dir = default_build_dir()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    thread_counts = [int(t) for t in args.threads.split(",") if t.strip()]
    if args.lock and (own := sorted(set(engines) & set(QUIXOTE_ENGINES))):
        parser.error(f"--lock does not work with {', '.join(own)}")
    cores = physical_cores(args.numa_node) if args.pin == "physical" else []
    if args.pin == "physical" and not cores:
        parser.error(f"NUMA node {args.numa_node} has no allowed physical cores")
    if cores and max(thread_counts) > len(cores):
        parser.error(f"NUMA node {args.numa_node} has {len(cores)} allowed physical cores")

    data_manifest = harness.load_manifest(args.data_dir)
    manifest_path = args.out_dir / "suite.json"
    manifest: dict = json.loads(manifest_path.read_text()) if manifest_path.exists() else {"runs": []}
    expected = {
        "data_scale": data_manifest["scale"],
        "dataset_sha256": dataset_fingerprint(data_manifest),
        **harness.dataset_origin(args.data_dir),
        "source": source_revision(),
        "host": harness.host_info(),
        "pin": args.pin,
        "numa_node": args.numa_node if args.pin == "physical" else None,
        "timed_runs": args.runs,
        "io_threads": args.io_threads,
        "memory_limit": args.memory_limit,
        "query_memory_limit": args.query_memory_limit,
    }
    if "quixote-sql-vortex" in engines:
        expected["vortex_sha256"] = prepare_vortex.verify(args.data_dir, check_parquet=True)
    try:
        validate_resume_manifest(manifest, expected)
    except ValueError as exc:
        parser.error(str(exc))
    manifest.update(expected)

    def save_manifest() -> None:
        tmp = manifest_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(manifest, indent=2) + "\n")
        tmp.replace(manifest_path)

    # An engine that timed out is not tried again at that thread count or below.
    timed_out = {r["engine"]: r["threads"] for r in manifest["runs"] if r.get("status") == "timed_out"}
    for threads in thread_counts:
        for engine in engines:
            if engine in timed_out and threads <= timed_out[engine]:
                at = "" if threads == timed_out[engine] else f" at {timed_out[engine]} threads"
                print(f"skip {engine} {threads}t (timed out{at})", flush=True)
                continue
            out = args.out_dir / f"{engine}-{threads}t.json"
            if out.exists():
                if is_recorded_report(out, engine, threads, manifest):
                    print(f"skip {out.name} (verified)", flush=True)
                    continue
                # An incomplete report, or one written just before an interruption
                # that suite.json never recorded, cannot be published. Run it again.
                failed_copy = out.with_name(f"{out.stem}.failed{out.suffix}")
                out.replace(failed_copy)
                print(f"retry {out.name} (incomplete or unrecorded report saved to {failed_copy.name})", flush=True)
            # The new run replaces any earlier record of this result.
            manifest["runs"] = [r for r in manifest["runs"] if r.get("result") != out.name]
            tmp_out = out.with_name(f"{out.stem}.tmp{out.suffix}")
            tmp_out.unlink(missing_ok=True)
            cmd, extra_env = engine_command(engine, args, threads, tmp_out)
            pinned = cores[:threads] if args.pin == "physical" else []
            if pinned:
                cpus = ",".join(str(c) for c in pinned)
                cmd = ["numactl", f"--physcpubind={cpus}", f"--membind={args.numa_node}", *cmd]
            watched = monitored_cpus(pinned)
            try:
                # With a lock, the runner waits for a quiet machine at the start of each turn.
                background = None if args.lock else wait_until_quiet(
                    watched, args.max_background_cpus, args.settle_timeout)
            except RuntimeError as exc:
                parser.exit(1, f"{engine} {threads}t: {exc}\n")
            print(f"== {engine} {threads}t: {' '.join(cmd)}", flush=True)
            load_before = os.getloadavg()
            started = time.time()
            busy_before, own_before = busy_cpu_seconds(watched), children_cpu_seconds()
            record = {
                "engine": engine,
                "threads": threads,
                "command": cmd,
                "env": extra_env,
                "cpus": pinned,
                # Other processes are measured on these CPUs, against this many CPUs of capacity.
                "monitored_cpus": watched,
                "capacity_cpus": len(pinned) or len(allowed_cpus()) or len(watched),
                # Settings can change between the runs of a resumed suite.
                "environment": host_environment(),
                "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
                "background_cpus_before": background,
            }
            try:
                with shared_machine(args.lock, args.max_background_cpus, args.settle_timeout) as (turn_env, lock_fd):
                    completed = run_engine(cmd, {**runner_environment(), **extra_env, **turn_env}, args.run_timeout,
                                           lock_fd)
                if not completed:
                    tmp_out.unlink(missing_ok=True)
                    print(f"{engine} {threads}t timed out after {args.run_timeout:g} s", flush=True)
                    timed_out[engine] = threads
                    manifest["runs"].append({**record, "status": "timed_out", "limit_s": args.run_timeout})
                    save_manifest()
                    continue
                if engine in QUIXOTE_ENGINES:
                    normalize_quixote(tmp_out, args, len(pinned) or None, engine=engine)
                if not is_complete_report(tmp_out, engine, threads):
                    raise RuntimeError(f"{engine} {threads}t produced an incomplete report")
                tmp_out.replace(out)
            except Exception:
                if tmp_out.exists():
                    tmp_out.replace(out.with_name(f"{out.stem}.failed{out.suffix}"))
                raise
            wall = time.time() - started
            record.update(
                result=out.name,
                sha256=hashlib.sha256(out.read_bytes()).hexdigest(),
                wall_s=round(wall, 1),
                loadavg_before=[round(x, 2) for x in load_before],
                loadavg_after=[round(x, 2) for x in os.getloadavg()],
            )
            busy_after = busy_cpu_seconds(watched)
            if busy_before is not None and busy_after is not None:
                # CPU time on the monitored CPUs that the benchmark's own processes did not use.
                own = children_cpu_seconds() - own_before
                busy = busy_after - busy_before
                record.update(benchmark_cpu_s=round(own, 1), other_cpu_s=round(max(0.0, busy - own), 1))
            if args.lock:
                # Between turns the machine belonged to others, so only the turns count.
                turns = turn_totals(json.loads(out.read_text()))
                record.update(shared=True, elapsed_s=record["wall_s"], wall_s=turns["wall_s"])
                if "other_cpu_s" in turns:
                    record.update(benchmark_cpu_s=turns["cpu_s"], other_cpu_s=turns["other_cpu_s"])
            manifest["runs"].append(record)
            save_manifest()


if __name__ == "__main__":
    main()
