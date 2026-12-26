"""Run the TPC-H comparison across engines and thread counts.

Usage:
  uv run --no-sync python benchmarks/tpch/suite.py \\
    --condition warm-session --data-dir build/tpch-data/sf100 --out-dir build/tpch-results/sf100 \\
    --engines quixote,duckdb-metadata-cache,acero,datafusion-pushdown --threads 64,32,16,8,4,2,1 --runs 3

`--condition` says what a time means, as docs/benchmarking.md defines it. In a warm
session, each engine runs in one process for each thread count, and every query once
untimed. For a first run, `benchmarks/first_run.py` starts a process for every query.
Results go to `<engine>-<threads>t-<condition>.json`. On Linux with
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
from collections.abc import Callable, Iterable
import dataclasses
import hashlib
import itertools
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import bench_client, file_reads, kept_queries, prepare_vortex
from benchmarks.conditions import FIRST_RUN, TITLES, WARM_SESSION, result_name
from benchmarks.engines import CONFIGURATIONS, ran_as_configured
from benchmarks.failures import total_ms
from benchmarks.first_run import disk_bytes_read
from benchmarks.tpch import harness
from benchmarks.tpch.spec import TPCH_SPECS
from benchmarks.tpch.cpus import (
    allowed_cpus,
    background_cpus,
    busiest_stretch,
    disturbed_queries,
    busy_cpu_seconds,
    children_cpu_seconds,
    socket_cpus,
    physical_cores,
    shared_machine,
    stop_children_too,
    turn_totals,
    wait_until_quiet,
    with_siblings,
)

ENGINES = ("quixote", "polars", "duckdb-metadata-cache", "acero", "datafusion-pushdown")
# How eval.py runs each Quixote engine. An opened scan keeps its Parquet footers in memory,
# as other engines do with a metadata cache. Only the last SQL one declares primary keys.
QUIXOTE_ENGINES = {
    "quixote": [],
    "quixote-sql": ["--frontend", "sql"],
    "quixote-sql-open": ["--frontend", "sql", "--open-scans"],
    "quixote-sql-open-keys": ["--frontend", "sql", "--open-scans", "--declare-primary-keys"],
    "quixote-sql-vortex": ["--frontend", "sql", "--format", "vortex"],
}
ALL_ENGINES = (*QUIXOTE_ENGINES, "polars", *CONFIGURATIONS, "acero")
# Controls of our own development. Nobody asked for their first run.
WARM_ONLY = ("acero", "quixote-sql-vortex")


def _shown(path: Path) -> str:
    """A path relative to the checkout when inside it, so records hold no home directory."""
    path = path.resolve()
    return str(path.relative_to(REPO_ROOT)) if path.is_relative_to(REPO_ROOT) else str(path)


def first_run_command(cmd: list[str], args: argparse.Namespace, queries: Iterable[int], out: Path) -> list[str]:
    """Start a runner once for every query and run (benchmarks/first_run.py)."""
    return ["uv", "run", "--no-project", "benchmarks/first_run.py", "--data-dir", _shown(args.data_dir),
            "--queries", ",".join(map(str, queries)), "--runs", str(args.runs), "--out", _shown(out), "--", *cmd]


def engine_command(engine: str, args: argparse.Namespace, threads: int, out: Path) -> tuple[list[str], dict]:
    data = _shown(args.data_dir)
    first_run = args.condition == FIRST_RUN
    repeats = [] if first_run else ["--runs", str(args.runs), "--out", _shown(out)]
    common = ["--data-dir", data, "--threads", str(threads), *repeats]
    env: dict[str, str] = {}
    if engine in QUIXOTE_ENGINES:
        cmd = [
            "uv", "run", "--no-sync", "python", "benchmarks/tpch/eval.py",
            "--data-dir", data, "--mode", "benchmark", "--require-all", *([] if first_run else ["--one-runtime"]),
            "--threads", str(threads), "--io-threads", str(args.io_threads), *repeats,
            "--memory-limit", args.memory_limit, "--query-memory-limit", args.query_memory_limit,
            "--build-dir", _shown(args.build_dir),
        ]
        cmd.extend(QUIXOTE_ENGINES[engine])
    elif engine == "polars":
        cmd = ["uv", "run", "--no-project", "benchmarks/tpch/bench_polars.py", *common]
        env["POLARS_MAX_THREADS"] = str(threads)
    elif engine in CONFIGURATIONS:
        config = CONFIGURATIONS[engine]
        cmd = ["uv", "run", "--no-project", f"benchmarks/tpch/bench_{config.engine}.py", *common,
               "--configuration", engine]
        if config.engine == "datafusion":
            env["TOKIO_WORKER_THREADS"] = str(threads)
    elif engine == "acero":
        cmd = ["uv", "run", "--no-project", "benchmarks/tpch/bench_acero.py", *common]
    else:
        raise ValueError(f"unknown engine {engine}")
    return first_run_command(cmd, args, sorted(TPCH_SPECS), out) if first_run else cmd, env


def check_quixote(args: argparse.Namespace, engine: str) -> dict:
    """What eval.py checks in every process, once for all processes of a first run: the files and the build."""
    from benchmarks.tpch import eval as quixote_eval

    quixote_eval.verify_manifest(args.data_dir)
    audit = dataclasses.asdict(quixote_eval.audit_build_simd(REPO_ROOT, args.build_dir))
    if not audit["ok"]:
        found = "; ".join([*audit["errors"], *audit["symmetry_gaps"]])[:500]
        raise subprocess.CalledProcessError(1, engine, stderr=f"the audit of the build's vector code failed: {found}")
    return audit


def normalize_quixote(out: Path, args: argparse.Namespace, cpus: int | None, *, engine: str = "quixote",
                      audit: dict | None = None) -> None:
    """Add the harness report fields to eval.py's output, keeping its own fields."""
    report = json.loads(out.read_text())
    import quixote

    report.update(
        engine=engine,
        version=quixote.__version__,
        runs=args.runs,
        host={**harness.host_info(), **({"visible_cpus": cpus} if cpus else {})},
        total_median_ms=total_ms(report["queries"]),
        settings={
            "io_threads": args.io_threads,
            "memory_limit": args.memory_limit,
            "query_memory_limit": args.query_memory_limit,
            "open_scans": report.get("open_scans"),
            "primary_keys": report.get("primary_keys"),
            "one_runtime": report.get("one_runtime"),
        },
    )
    if audit:
        report["simd"] = audit
        report["summary"].update(simd_ok=audit["ok"], simd_status=audit["status"])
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


def has_parts(report: dict) -> bool:
    """True when a first run says, for every query and process, how long registering and the query took."""
    return all(len(q.get(part) or []) == report.get("runs") == len(q.get("samples_ms") or [])
               for q in report["queries"] for part in ("register_ms", "query_ms"))


def is_complete_report(path: Path, engine: str, threads: int, condition: str) -> bool:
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
        or report.get("condition") != condition
        or summary.get("passed") != 22
        or summary.get("failed") != 0
        or not isinstance(report.get("total_median_ms"), (int, float))
        or not report.get("version")
    ):
        return False
    if engine in QUIXOTE_ENGINES and (
        report.get("frontend"), report.get("file_format"), report.get("open_scans"), report.get("primary_keys"),
        report.get("one_runtime"),
    ) != (
        "plans" if engine == "quixote" else "sql", "vortex" if engine.endswith("-vortex") else "parquet",
        "--open-scans" in QUIXOTE_ENGINES[engine], "--declare-primary-keys" in QUIXOTE_ENGINES[engine],
        condition == WARM_SESSION,
    ):
        return False
    if not ran_as_configured(engine, report):
        return False
    if engine in QUIXOTE_ENGINES and summary.get("simd_ok") is not True:
        return False
    return condition == WARM_SESSION or has_parts(report)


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
        ("condition", existing.get("condition"), expected["condition"]),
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


def file_system(path: Path, mounts: str | None = None) -> str | None:
    """The type of the file system that holds `path`, such as ext4, apfs or tmpfs."""
    if mounts is None:
        linux = Path("/proc/self/mounts")
        mounts = linux.read_text() if linux.exists() else subprocess.run(["mount"], capture_output=True, text=True).stdout
    path, found = path.resolve(), {}
    for line in mounts.splitlines():
        if match := re.match(r"\S+ on (.+) \((\w+)[,)]", line) or re.match(r"\S+ (/\S*) (\S+) ", line):
            found[Path(match[1])] = match[2]
    # Several file systems can be mounted at one place. The last one hides the others.
    return next((found[p] for p in (path, *path.parents) if p in found), None)


def clock_ranges(cpufreq: Path = Path("/sys/devices/system/cpu/cpufreq")) -> list[list[int]]:
    """The lowest and highest clock in MHz that the system allows for each kind of core, or nothing where Linux does not say."""
    found = set()
    for policy in cpufreq.glob("policy*"):
        try:
            low, high = (int((policy / f"cpuinfo_{end}_freq").read_text()) for end in ("min", "max"))
        except OSError:
            continue
        found.add((round(low / 1000), round(high / 1000)))
    return [list(pair) for pair in sorted(found)]


def host_environment() -> dict:
    """What changes benchmark results on this host: kernel settings, and where engines write temporary files."""
    files = {
        "cpu_governor": "/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor",
        "cpu_boost": "/sys/devices/system/cpu/cpufreq/boost",
        "cpu_clock_driver": "/sys/devices/system/cpu/cpu0/cpufreq/scaling_driver",
        "cpu_energy_preference": "/sys/devices/system/cpu/cpu0/cpufreq/energy_performance_preference",
        "smt": "/sys/devices/system/cpu/smt/control",
        "transparent_hugepages": "/sys/kernel/mm/transparent_hugepage/enabled",
    }
    found = {}
    for name, path in files.items():
        try:
            found[name] = Path(path).read_text().strip()
        except OSError:
            continue
    if ranges := clock_ranges():
        found["cpu_clock_ranges_mhz"] = ranges
    temporary = Path(runner_environment()["TMPDIR"])
    found["temporary_directory"] = _shown(temporary).replace(str(Path.home()), "~", 1)
    found["temporary_file_system"] = file_system(temporary)
    return found


def runner_environment() -> dict[str, str]:
    """This process's environment, without its virtual environment and what another suite may have left.

    An engine that runs out of memory writes temporary files. On many systems /tmp is itself in
    memory, so those files go into the build directory, unless the caller chose a place.
    """
    scratch = REPO_ROOT / "build" / "tmp"
    if "TMPDIR" not in os.environ:
        scratch.mkdir(parents=True, exist_ok=True)
    return {"TMPDIR": str(scratch),
            **{k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV" and not k.startswith("BENCHMARK_")}}


def run_engine(cmd: list[str], env: dict, timeout: float | None, pass_fds: tuple[int, ...] = ()) -> bool:
    """Run one engine process tree to completion. False means it was stopped at `timeout`.

    A failed engine raises an error whose `stderr` is what it said last.
    """
    with tempfile.TemporaryFile("w+", errors="replace") as said:
        process = subprocess.Popen(cmd, cwd=REPO_ROOT, env=env, start_new_session=True, pass_fds=pass_fds, stderr=said)
        try:
            code = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return False
        finally:
            if process.returncode is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
            said.seek(0)
            text = said.read()
            print(text, end="", file=sys.stderr, flush=True)
    if code:
        ended = f"stopped by signal {-code}" if code < 0 else f"exit code {code}"
        raise subprocess.CalledProcessError(code, cmd, stderr=": ".join(filter(None, [ended, last_words(text)])))
    return True


def last_words(text: str) -> str:
    """The error that a runner ended with, without the traceback before it and without this host's paths."""
    _, traceback, end = text.rstrip().rpartition("Traceback (most recent call last):\n")
    lines = end.splitlines()
    if traceback:
        # The frames are indented. So can be lines of the error, but not its first one.
        lines = list(itertools.dropwhile(lambda line: line.startswith("  "), lines))
    said = " ".join(line.strip() for line in lines[-8:])
    return said[-1000:].replace(f"{REPO_ROOT}/", "").replace(str(Path.home()), "~")


def set_aside(path: Path) -> None:
    """Keep a report that no longer counts, under a name that nothing takes for a result."""
    path.replace(path.with_name(f"{path.stem}.failed{path.suffix}"))


def keep_failed(report: Path, out: Path) -> dict:
    """Keep what a run measured before and after its query that failed, and return what suite.json says about it.

    A runner whose process died has written nothing.
    """
    if not report.exists():
        return {}
    kept = report.replace(out.with_name(f"{out.stem}.failed{out.suffix}"))
    return {"report": kept.name, "report_sha256": hashlib.sha256(kept.read_bytes()).hexdigest()}


def forget_outdated(out_dir: Path, manifest: dict, measured: Callable[[str, int], bool]) -> None:
    """Drop every result that this suite would measure differently, or that suite.json does not know.

    That covers all engines and thread counts in the directory, not only those of this call. One
    line of a chart could otherwise join results of two setups.
    """
    kept = {r["result"] for r in manifest["runs"] if r.get("result") and measured(r["engine"], r["threads"])}
    for path in sorted(p for p in out_dir.glob("*-*t*.json") if not p.stem.endswith((".failed", ".tmp"))):
        if path.name not in kept:
            set_aside(path)
            print(f"set aside {path.name} (incomplete, unrecorded or of another setup)", flush=True)
    manifest["runs"] = [r for r in manifest["runs"] if not r.get("result") or r["result"] in kept]


def write_manifest(path: Path, manifest: dict) -> None:
    """Save a sweep's record. A client check or read count stays only as long as the result it was made for."""
    results = {run["sha256"] for run in manifest["runs"] if "sha256" in run}
    for kind in ("client_checks", "file_reads"):
        checks = manifest.get(kind, {})
        for engine in [e for e, check in checks.items() if check.get("script_sha256") not in results]:
            del checks[engine]
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(manifest, indent=2) + "\n")
    tmp.replace(path)


def check_clients(benchmark: str, engines: list[str], threads: int, args: argparse.Namespace, pinned: list[int],
                  manifest: dict, save: Callable[[], None]) -> list[str]:
    """Time each engine through its own client too. Returns the engines that our script slows down."""
    checks = manifest.setdefault("client_checks", {})
    for engine in engines:
        if engine not in CONFIGURATIONS or CONFIGURATIONS[engine].engine not in bench_client.CLIENTS:
            continue
        ours = args.out_dir / result_name(engine, threads, args.condition)
        if not ours.exists():
            print(f"{engine} has no result at {threads} threads, so its client has nothing to be compared with", flush=True)
            continue
        digest = hashlib.sha256(ours.read_bytes()).hexdigest()
        if checks.get(engine, {}).get("script_sha256") == digest:
            continue
        # Not beside the engine reports, which the charts read.
        out = args.out_dir / "clients" / ours.name
        cmd = ["uv", "run", "--no-project", "benchmarks/bench_client.py", "--benchmark", benchmark,
               "--data-dir", _shown(args.data_dir), "--configuration", engine, "--threads", str(threads),
               "--runs", str(args.runs), "--out", _shown(out)]
        if args.queries:
            cmd.extend(["--queries", args.queries])
        if pinned:
            cmd = ["numactl", f"--physcpubind={','.join(map(str, pinned))}", f"--membind={args.numa_node}", *cmd]
        if not args.lock:
            wait_until_quiet(socket_cpus(pinned), args.max_background_cpus, args.settle_timeout)
        print(f"== {engine} {threads}t through its own client", flush=True)
        with shared_machine(args.lock, args.max_background_cpus, args.settle_timeout) as (turn_env, lock_fd):
            run_engine(cmd, {**runner_environment(), **turn_env}, None, lock_fd)
        raw = out.read_bytes()
        checks[engine] = {**bench_client.compare(benchmark, json.loads(ours.read_text()), json.loads(raw)),
                          "command": cmd, "script_sha256": digest,
                          "result": f"clients/{out.name}", "sha256": hashlib.sha256(raw).hexdigest()}
        save()
        print(f"{engine}: our script {checks[engine]['slower']:+.1%} against the client"
              + "".join(f"; {checks[engine][note]}" for note in ("explained", "question") if note in checks[engine]), flush=True)
    return [engine for engine in engines if not checks.get(engine, {"ok": True})["ok"]]


def count_reads(engines: list[str], threads: int, args: argparse.Namespace, pinned: list[int], manifest: dict,
                save: Callable[[], None], command: Callable[..., tuple[list[str], dict]]) -> None:
    """Run each engine once more under strace, and record how often it opens files and reads footers."""
    recorded = manifest.setdefault("file_reads", {})
    footers = file_reads.footer_starts((args.data_dir / "tables").rglob("*.parquet"))
    for engine in engines:
        if engine.startswith(file_reads.UNTRACED_ENGINES):
            continue
        timed = args.out_dir / result_name(engine, threads, args.condition)
        if not timed.exists():  # It failed or ran into the time limit, which strace has not.
            print(f"{engine} has no result at {threads} threads, so its reads are not counted", flush=True)
            continue
        digest = hashlib.sha256(timed.read_bytes()).hexdigest()
        if recorded.get(engine, {}).get("script_sha256") == digest:
            continue
        directory = args.out_dir / "reads"
        directory.mkdir(exist_ok=True)
        trace, report = directory / f"{engine}.trace", directory / f"{engine}.tmp.json"
        cmd, extra = command(engine, argparse.Namespace(**{**vars(args), "runs": 1}), threads, report)
        cmd = [*file_reads.STRACE, "-o", _shown(trace), *cmd]
        if pinned:
            cmd = ["numactl", f"--physcpubind={','.join(map(str, pinned))}", f"--membind={args.numa_node}", *cmd]
        env = {**runner_environment(), **extra, "BENCHMARK_COUNT_READS": "1"}
        print(f"== {engine} {threads}t under strace", flush=True)
        try:
            with shared_machine(args.lock, args.max_background_cpus, args.settle_timeout) as (turn_env, lock_fd):
                run_engine(cmd, {**env, **turn_env}, None, lock_fd)
            with trace.open(errors="replace") as lines:
                counts = file_reads.count(lines, footers)
            if set(counts) != {q["query"] for q in json.loads(report.read_text())["queries"]}:
                raise RuntimeError(f"{engine}: the trace does not show the start of every timed query")
        finally:
            trace.unlink(missing_ok=True)
            report.unlink(missing_ok=True)
        out = directory / f"{engine}.json"
        out.write_text(json.dumps(counts, indent=1) + "\n")
        recorded[engine] = {"threads": threads, "script_sha256": digest, **file_reads.summarize(counts), "result": f"reads/{out.name}",
                            "sha256": hashlib.sha256(out.read_bytes()).hexdigest()}
        save()
        print(f"{engine}: {recorded[engine]['most_footers']}", flush=True)


def is_recorded_report(path: Path, engine: str, threads: int, manifest: dict) -> bool:
    """True when `path` is a complete report that the manifest records exactly once, unchanged."""
    if not is_complete_report(path, engine, threads, manifest["condition"]):
        return False
    records = [r for r in manifest.get("runs", []) if r.get("result") == path.name]
    return (
        len(records) == 1
        and (records[0]["engine"], records[0]["threads"]) == (engine, threads)
        and records[0].get("sha256") == hashlib.sha256(path.read_bytes()).hexdigest()
    )


def disturbance(report: dict, limit: float | None) -> str:
    """What other programs did during this run, if it was more than `limit` CPUs over any 20 seconds, or twice that beside one query."""
    most = busiest_stretch(report)
    if limit is None or most is None:
        return ""
    if most > limit:
        return f"other programs kept {most:.2f} of the socket's CPUs busy over 20 seconds (limit {limit:g}); measure this again"
    if queries := disturbed_queries(report, limit):
        return f"other programs kept more than {2 * limit:g} of the socket's CPUs busy beside {', '.join(queries)}; measure this again"
    return ""


def exit_with(failed: list[str], slowed: list[str]) -> None:
    """End a suite with an error if a result is missing or cannot be used."""
    if failed or slowed:
        sys.exit("\n".join([*(f"{run} failed; see suite.json" for run in failed),
                            *(f"our script slows down {engine}; see client_checks in suite.json" for engine in slowed)]))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--condition", choices=tuple(TITLES), required=True,
                        help="What is timed: the first run of each query in a new process, or a warm session")
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--engines", default=",".join(ENGINES))
    parser.add_argument("--threads", default="8", help="Comma-separated thread counts, run in this order")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--io-threads", type=harness.io_threads, default="default", help="Quixote I/O threads")
    parser.add_argument("--memory-limit", default="default", help="Quixote runtime memory limit, such as '16 GiB'")
    parser.add_argument("--query-memory-limit", default="default", help="Quixote per-query budget")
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
                             "benchmarks that use it run between queries")
    parser.add_argument("--check-clients", action="store_true",
                        help="Also time DuckDB and DataFusion through their own clients at the highest thread count, "
                             "and fail if our scripts are slower (benchmarks/README.md)")
    parser.add_argument("--count-reads", action="store_true",
                        help="Also run each engine once under strace, and record how often a query opens a file "
                             "and reads its footer")
    args = parser.parse_args()
    args.queries = None
    stop_children_too()
    if args.lock and args.run_timeout:
        parser.error("--run-timeout would count the time spent waiting for --lock")
    if args.max_background_cpus is not None and busy_cpu_seconds([]) is None:
        parser.error("--max-background-cpus needs to measure other processes, and this system does not say what they use; "
                     "run without the limit")

    args.data_dir = args.data_dir.resolve()
    if args.build_dir is None:
        args.build_dir = default_build_dir()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    if args.condition == FIRST_RUN:
        if unsupported := [e for e in engines if e in WARM_ONLY]:
            parser.error(f"no first run for {', '.join(unsupported)}")
        if args.check_clients:
            parser.error("--check-clients compares warm sessions")
    thread_counts = [int(t) for t in args.threads.split(",") if t.strip()]
    cores = physical_cores(args.numa_node) if args.pin == "physical" else []
    if args.pin == "physical" and not cores:
        parser.error(f"NUMA node {args.numa_node} has no allowed physical cores")
    if cores and max(thread_counts) > len(cores):
        parser.error(f"NUMA node {args.numa_node} has {len(cores)} allowed physical cores")

    data_manifest = harness.load_manifest(args.data_dir)
    manifest_path = args.out_dir / "suite.json"
    manifest: dict = json.loads(manifest_path.read_text()) if manifest_path.exists() else {"runs": []}
    expected = {
        "condition": args.condition,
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
        write_manifest(manifest_path, manifest)

    forget_outdated(args.out_dir, manifest, lambda engine, threads: is_recorded_report(
        args.out_dir / result_name(engine, threads, args.condition), engine, threads, manifest))
    save_manifest()

    # An engine that timed out is not tried again at that thread count or below.
    timed_out = {r["engine"]: r["threads"] for r in manifest["runs"] if r.get("status") == "timed_out"}
    failed: list[str] = []
    for threads in thread_counts:
        for engine in engines:
            if engine in timed_out and threads <= timed_out[engine]:
                at = "" if threads == timed_out[engine] else f" at {timed_out[engine]} threads"
                print(f"skip {engine} {threads}t (timed out{at})", flush=True)
                continue
            out = args.out_dir / result_name(engine, threads, args.condition)
            if out.exists():
                print(f"skip {out.name} (verified)", flush=True)
                continue
            # The new run replaces the record of one that failed.
            manifest["runs"] = [r for r in manifest["runs"] if (r["engine"], r["threads"]) != (engine, threads)]
            tmp_out = out.with_name(f"{out.stem}.tmp{out.suffix}")
            tmp_out.unlink(missing_ok=True)
            cmd, extra_env = engine_command(engine, args, threads, tmp_out)
            pinned = cores[:threads] if args.pin == "physical" else []
            if pinned:
                cpus = ",".join(str(c) for c in pinned)
                cmd = ["numactl", f"--physcpubind={cpus}", f"--membind={args.numa_node}", *cmd]
            kept = kept_queries.of_run(out, engine, args.lock, {**expected, "environment": host_environment(), "command": cmd}) if args.condition == WARM_SESSION else None
            resumed = bool(kept_queries.KeptQueries(kept).records)
            keep = {kept_queries.VARIABLE: str(kept)} if kept else {}  # Not in the record: it is a path of this machine.
            watched = socket_cpus(pinned)
            try:
                # With a lock, the runner waits for a quiet machine at the start of each turn.
                background = None if args.lock else wait_until_quiet(
                    watched, args.max_background_cpus, args.settle_timeout)
            except RuntimeError as exc:
                parser.exit(1, f"{engine} {threads}t: {exc}\n")
            print(f"== {engine} {threads}t, {TITLES[args.condition].lower()}: {' '.join(cmd)}", flush=True)
            load_before = os.getloadavg()
            started = time.time()
            busy_before, own_before, read_before = busy_cpu_seconds(watched), children_cpu_seconds(), disk_bytes_read()
            audit = None
            record = {
                "engine": engine,
                "threads": threads,
                "command": cmd,
                "env": extra_env,
                "cpus": pinned,
                # Other processes are measured on these CPUs, against this many CPUs of capacity.
                "monitored_cpus": watched,
                "watched": "socket",
                "capacity_cpus": len(pinned) or len(allowed_cpus()) or len(watched),
                # Settings can change between the runs of a resumed suite.
                "environment": host_environment(),
                "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
                "background_cpus_before": background,
            }
            try:
                with shared_machine(args.lock, args.max_background_cpus, args.settle_timeout) as (turn_env, lock_fd):
                    if engine in QUIXOTE_ENGINES and args.condition == FIRST_RUN:
                        audit = check_quixote(args, engine)
                    completed = run_engine(cmd, {**runner_environment(), **extra_env, **turn_env, **keep}, args.run_timeout,
                                           lock_fd)
                if kept:
                    kept.unlink(missing_ok=True)  # Only a suite that was stopped leaves it.
                if not completed:
                    tmp_out.unlink(missing_ok=True)
                    print(f"{engine} {threads}t timed out after {args.run_timeout:g} s", flush=True)
                    timed_out[engine] = threads
                    manifest["runs"].append({**record, "status": "timed_out", "limit_s": args.run_timeout})
                    save_manifest()
                    continue
                if engine in QUIXOTE_ENGINES:
                    normalize_quixote(tmp_out, args, len(pinned) or None, engine=engine, audit=audit)
                if not is_complete_report(tmp_out, engine, threads, args.condition):
                    raise RuntimeError(f"{engine} {threads}t produced an incomplete report")
                tmp_out.replace(out)
                if reason := disturbance(json.loads(out.read_text()), args.max_background_cpus):
                    set_aside(out)
                    print(f"{engine} {threads}t set aside: {reason}", flush=True)
                    failed.append(f"{engine} at {threads} threads")
                    manifest["runs"].append({**record, "status": "disturbed", "error": reason})
                    save_manifest()
                    continue
            except subprocess.CalledProcessError as exc:
                if kept:
                    kept.unlink(missing_ok=True)
                if engine in QUIXOTE_ENGINES and tmp_out.exists():
                    normalize_quixote(tmp_out, args, len(pinned) or None, engine=engine, audit=audit)
                # One engine that cannot run a query says nothing about the others.
                print(f"{engine} {threads}t failed: {exc.stderr}", flush=True)
                failed.append(f"{engine} at {threads} threads")
                manifest["runs"].append({**record, "status": "failed", "error": exc.stderr, **keep_failed(tmp_out, out)})
                save_manifest()
                continue
            except Exception:
                if tmp_out.exists():
                    tmp_out.replace(out.with_name(f"{out.stem}.failed{out.suffix}"))
                raise
            wall = time.time() - started
            record.update(
                result=out.name,
                sha256=hashlib.sha256(out.read_bytes()).hexdigest(),
                wall_s=round(wall, 1),
                # Nobody knows what a run read that was stopped before.
                disk_read_bytes=None if resumed else disk_bytes_read(read_before),
                **({"resumed": True} if resumed else {}),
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
    top = max(thread_counts)
    if args.count_reads:
        count_reads(engines, top, args, cores[:top], manifest, save_manifest, engine_command)
    slowed = check_clients("tpch", engines, top, args, cores[:top], manifest, save_manifest) if args.check_clients else []
    exit_with(failed, slowed)


if __name__ == "__main__":
    main()
