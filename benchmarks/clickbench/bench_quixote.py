"""Benchmark Quixote SQL on prepared ClickBench Parquet or Vortex datasets.

Usage:
  uv run --no-sync python benchmarks/clickbench/bench_quixote.py \\
    --data-dir build/clickbench-data/partitioned --threads 64 --runs 3 \\
    --out quixote-sql-64t.json

Runs all 43 unmodified ClickBench SQL queries through Quixote's SQL frontend
over the dataset's files, checks the warmup result against DuckDB's
golden output, enforces clean memory accounting after every run, and records
wall time, CPU time, peak working memory, and spill volume per query.
"""
from __future__ import annotations

import argparse
import contextlib
from pathlib import Path
import statistics
import sys
import tempfile
import time

import pyarrow as pa

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import quixote as qe
from benchmarks import file_reads, first_run as first_runs, prepare_vortex
from benchmarks.clickbench import harness
from benchmarks.clickbench.spec import CLICKBENCH_SPECS, query_sql
from benchmarks.tpch.cpus import Turns
from benchmarks.tpch.harness import io_threads as io_threads_option, limits, naming_failure, unless_default


@contextlib.contextmanager
def _session(
    *,
    cpu_threads: int,
    io_threads: str | int,
    memory_limit: str,
    query_memory_limit: str,
    spill_dir: Path | None,
    max_spill_bytes: str | int,
):
    """A runtime and a session.

    A runtime without a directory writes no temporary files. With one, a limit of 0 means none.
    """
    if max_spill_bytes == "none":
        spill_dir, max_spill_bytes = None, 0
    with (
        qe.Runtime(
            cpu_threads=cpu_threads,
            io_threads=unless_default(io_threads),
            memory_limit=unless_default(memory_limit),
            spill_directory=spill_dir,
            max_spill_bytes=max_spill_bytes,
        ) as runtime,
        qe.Session(runtime, query_memory_limit=unless_default(query_memory_limit)) as session,
    ):
        yield runtime, session


def _register(session: qe.Session, hits_path: str | list[Path], open_scans: bool) -> float:
    """Make the table known, and return the milliseconds. An opened scan parses its footers here."""
    start = time.perf_counter()
    session.register("hits", session.scan_parquet(hits_path) if open_scans else hits_path)
    return (time.perf_counter() - start) * 1000.0


def _run_once(
    hits_path: str | list[Path],
    sql_text: str,
    *,
    cpu_threads: int,
    io_threads: int,
    memory_limit: str,
    query_memory_limit: str,
    spill_dir: Path | None,
    max_spill_bytes: str | int,
    open_scans: bool = False,
    query_name: str = "",
    opened: tuple[qe.Runtime, qe.Session] | None = None,
    profile: bool = False,
    first_run: bool = False,
) -> tuple[pa.Table, dict]:
    """Run a query in the caller's `opened` session, or in one of its own.

    A first run also times registering the table, which the caller has not done.

    The peaks are those of this query with `profile`, else those of the runtime since it began.
    """
    with contextlib.nullcontext(opened) if opened else _session(
        cpu_threads=cpu_threads, io_threads=io_threads, memory_limit=memory_limit,
        query_memory_limit=query_memory_limit, spill_dir=spill_dir, max_spill_bytes=max_spill_bytes,
    ) as (runtime, session):
        if not opened:
            _register(session, hits_path, open_scans)
        with (first_runs.timed if first_run else file_reads.marks)(query_name):
            register_ms = _register(session, hits_path, open_scans) if first_run else 0.0
            t0 = time.perf_counter()
            c0 = time.process_time()
            query = session.sql(sql_text)
            result = query.collect(profile=profile)
            table = pa.table(result)
            cpu_ms = (time.process_time() - c0) * 1000.0
            wall_ms = (time.perf_counter() - t0) * 1000.0
        query_profile = result.profile
        del result
        stats = runtime.stats()
        if stats["spilled_bytes"]:
            raise RuntimeError(f"live spill files after collect: {stats['spilled_bytes']} bytes")
        if stats["active_reserved_bytes"] != 0 or stats["working_live_bytes"] != 0:
            raise RuntimeError(
                f"memory accounting leak after collect: active_reserved={stats['active_reserved_bytes']} "
                f"working_live={stats['working_live_bytes']}"
            )
    names = ("peak_working_bytes", "peak_spilled_bytes", "total_spilled_bytes")
    return table, {"wall_ms": wall_ms, "register_ms": register_ms, "cpu_ms": cpu_ms,
                   **{n: getattr(query_profile, n) if query_profile else stats[n] for n in names}}


def run_benchmark(
    data_dir: Path,
    *,
    file_format: str = "parquet",
    query_ids: list[int] | None = None,
    threads: int = 8,
    io_threads: int = 4,
    runs: int = 3,
    warmup: bool = True,
    memory_limit: str = "64GiB",
    query_memory_limit: str = "16GiB",
    max_spill_bytes: str | int = "64GiB",
    spill_dir: Path | None = None,
    allow_failures: bool = False,
    open_scans: bool = False,
    one_runtime: bool = False,
    first_run: bool = False,
) -> dict:
    if runs < 1:
        raise ValueError(f"runs must be >= 1, got {runs}")
    if first_run:
        if one_runtime:
            raise ValueError("a first run has a runtime of its own")
        first_runs.check(True, query_ids or sorted(CLICKBENCH_SPECS), runs)
        warmup = False
    if one_runtime and not warmup:
        raise ValueError("one runtime for all queries needs the untimed first run")

    data_dir = data_dir.resolve()
    manifest = harness.load_manifest(data_dir)
    if file_format == "vortex":
        prepare_vortex.verify(data_dir)
        hits = [
            data_dir / "vortex" / Path(item["file"]).relative_to("tables").with_suffix(".vortex")
            for item in manifest["tables"]["hits"]["files"]
        ]
    elif file_format == "parquet":
        hits = harness.hits_parquet_glob(data_dir)
    else:
        raise ValueError(f"unknown file format {file_format!r}")
    if open_scans and file_format != "parquet":
        raise ValueError("opened scans need Parquet files")
    qids = query_ids if query_ids is not None else sorted(CLICKBENCH_SPECS)

    records: list[dict] = []
    with tempfile.TemporaryDirectory(prefix="clickbench-quixote-spill-") as tmp_spill:
        active_spill = (spill_dir or Path(tmp_spill)).resolve()
        active_spill.mkdir(parents=True, exist_ok=True)
        def measure(qid: int) -> dict:
            qname = f"Q{qid:02d}"
            sql_text = query_sql(qid)
            try:
                warm, first_sample = _run_once(
                    hits,
                    sql_text,
                    cpu_threads=threads,
                    io_threads=io_threads,
                    memory_limit=memory_limit,
                    query_memory_limit=query_memory_limit,
                    spill_dir=active_spill,
                    max_spill_bytes=max_spill_bytes,
                    open_scans=open_scans,
                    query_name=qname,
                    opened=opened,
                    profile=one_runtime,
                    first_run=first_run,
                )
                harness.verify_query(
                    data_dir,
                    qid,
                    warm,
                    manifest=manifest,
                    normalize=harness.normalize_sql_result,
                )

                if warmup:
                    samples = []
                    extra_runs = runs
                else:
                    samples = [first_sample]
                    extra_runs = max(0, runs - 1)
                for _ in range(extra_runs):
                    _, s = _run_once(
                        hits,
                        sql_text,
                        cpu_threads=threads,
                        io_threads=io_threads,
                        memory_limit=memory_limit,
                        query_memory_limit=query_memory_limit,
                        spill_dir=active_spill,
                        max_spill_bytes=max_spill_bytes,
                        open_scans=open_scans,
                        query_name=qname,
                        opened=opened,
                    )
                    samples.append(s)
                # The peaks of a runtime cover all its queries, so the untimed run brings a profile for its own.
                memory = [first_sample] if one_runtime else samples
                wall_list = [s["register_ms"] + s["wall_ms"] for s in samples]
                med = round(statistics.median(wall_list), 3)
                peak_w = max(s["peak_working_bytes"] for s in memory)
                peak_sp = max(s["peak_spilled_bytes"] for s in memory)
                tot_sp = max(s["total_spilled_bytes"] for s in memory)
                spill_note = f"  spill={tot_sp / 1024**2:.1f} MiB" if tot_sp else ""
                print(
                    f"{qname}: median={med:9.1f} ms  peak={peak_w / 1024**2:7.1f} MiB"
                    f"  rows={warm.num_rows}{spill_note}",
                    flush=True,
                )
                return {
                    "query": qname,
                    "status": "pass",
                    "rows": warm.num_rows,
                    "median_ms": med,
                    "min_ms": round(min(wall_list), 3),
                    "samples_ms": [round(x, 3) for x in wall_list],
                    **({"register_ms": [round(s["register_ms"], 3) for s in samples],
                        "query_ms": [round(s["wall_ms"], 3) for s in samples]} if first_run else {}),
                    "cpu_ms": round(statistics.median(s["cpu_ms"] for s in samples), 3),
                    "peak_working_bytes": peak_w,
                    "peak_spilled_bytes": peak_sp,
                    "total_spilled_bytes": tot_sp,
                }
            except Exception as exc:
                if not allow_failures:
                    raise
                print(f"{qname}: FAIL ({type(exc).__name__}: {exc})", flush=True)
                return {
                    "query": qname,
                    "status": "fail",
                    "error": f"{type(exc).__name__}: {exc}",
                }

        turns = Turns.from_environment()
        used: dict[str, int] = {}
        with _session(cpu_threads=threads, io_threads=io_threads, memory_limit=memory_limit,
                      query_memory_limit=query_memory_limit, spill_dir=active_spill,
                      max_spill_bytes=max_spill_bytes) if one_runtime or first_run else contextlib.nullcontext() as opened:
            if opened:
                used = limits(*opened)
                if not first_run:
                    _register(opened[1], hits, open_scans)
            for qid in qids:
                with turns.query(last=qid == qids[-1]) as turn, naming_failure(f"Q{qid:02d}"):
                    record = measure(qid)
                records.append({**record, "turn": turn} if turn else record)

    # A run without an untimed one before it, or with a runtime for each query, is neither condition.
    other = {} if first_run or (one_runtime and warmup) else {"condition": None}
    return {**harness.build_report(
        engine="quixote-sql-vortex" if file_format == "vortex" else "quixote-sql-open" if open_scans else "quixote-sql",
        version=qe.__version__,
        data_dir=data_dir,
        threads=threads,
        runs=runs,
        records=records,
        settings={
            "io_threads": io_threads,
            "memory_limit": memory_limit,
            "query_memory_limit": query_memory_limit,
            "max_spill_bytes": max_spill_bytes,
            "warmup": warmup,
            "open_scans": open_scans,
            "one_runtime": one_runtime,
        },
        first_run=first_run,
    ), **other, "limits": used}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--format", choices=("parquet", "vortex"), default="parquet")
    parser.add_argument("--open-scans", action="store_true",
                        help="Register an opened scan, whose footers stay in memory, and not the paths")
    parser.add_argument("--one-runtime", action="store_true",
                        help="Keep one runtime and one session with its table for all queries, as a program would")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--io-threads", type=io_threads_option, default=4, help="A number, or 'default'")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument(
        "--no-warmup",
        action="store_true",
        help="Count the initial verified run as the first timed run",
    )
    parser.add_argument("--queries", help="Comma-separated query numbers or ranges, e.g. 0-10,20,28")
    parser.add_argument("--memory-limit", default="64GiB", help="A size, or 'default' for the limit of a program that sets none")
    parser.add_argument("--query-memory-limit", default="16GiB", help="As --memory-limit, for one query")
    parser.add_argument("--max-spill-bytes", default="64GiB", help="A size, or 'none' to write no temporary files")
    parser.add_argument("--spill-dir", type=Path, help="Optional spill directory (default: temporary dir)")
    parser.add_argument("--allow-failures", action="store_true", help="Record failed queries instead of aborting")
    parser.add_argument("--require-all", action="store_true", help="Exit nonzero unless all selected queries pass")
    parser.add_argument("--out", type=Path)
    first_runs.add_option(parser)
    args = parser.parse_args()

    qids = harness.parse_queries(args.queries)
    report = run_benchmark(
        args.data_dir,
        file_format=args.format,
        query_ids=qids,
        threads=args.threads,
        io_threads=args.io_threads,
        runs=args.runs,
        warmup=not args.no_warmup,
        memory_limit=args.memory_limit,
        query_memory_limit=args.query_memory_limit,
        max_spill_bytes=args.max_spill_bytes,
        spill_dir=args.spill_dir,
        allow_failures=args.allow_failures,
        open_scans=args.open_scans,
        one_runtime=args.one_runtime,
        first_run=args.first_run,
    )
    harness.write_report(report, args.out)
    summary = report["summary"]
    if args.require_all and (summary["failed"] > 0 or summary["passed"] != summary["total"]):
        sys.exit(1)


if __name__ == "__main__":
    main()
