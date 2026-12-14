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
from benchmarks import prepare_vortex
from benchmarks.clickbench import harness
from benchmarks.clickbench.spec import CLICKBENCH_SPECS, query_sql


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
) -> tuple[pa.Table, dict]:
    with (
        qe.Runtime(
            cpu_threads=cpu_threads,
            io_threads=io_threads,
            memory_limit=memory_limit,
            spill_directory=spill_dir,
            max_spill_bytes=max_spill_bytes,
        ) as runtime,
        qe.Session(runtime, query_memory_limit=query_memory_limit) as session,
    ):
        session.register("hits", hits_path)
        t0 = time.perf_counter()
        c0 = time.process_time()
        query = session.sql(sql_text)
        result = query.collect()
        table = pa.table(result)
        cpu_ms = (time.process_time() - c0) * 1000.0
        wall_ms = (time.perf_counter() - t0) * 1000.0
        del result
        stats = runtime.stats()
        if stats["spilled_bytes"]:
            raise RuntimeError(f"live spill files after collect: {stats['spilled_bytes']} bytes")
        if stats["active_reserved_bytes"] != 0 or stats["working_live_bytes"] != 0:
            raise RuntimeError(
                f"memory accounting leak after collect: active_reserved={stats['active_reserved_bytes']} "
                f"working_live={stats['working_live_bytes']}"
            )
    return table, {
        "wall_ms": wall_ms,
        "cpu_ms": cpu_ms,
        "peak_working_bytes": stats["peak_working_bytes"],
        "peak_reserved_bytes": stats["peak_reserved_bytes"],
        "peak_spilled_bytes": stats["peak_spilled_bytes"],
        "total_spilled_bytes": stats["total_spilled_bytes"],
    }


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
) -> dict:
    if runs < 1:
        raise ValueError(f"runs must be >= 1, got {runs}")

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
    qids = query_ids if query_ids is not None else sorted(CLICKBENCH_SPECS)

    records: list[dict] = []
    with tempfile.TemporaryDirectory(prefix="clickbench-quixote-spill-") as tmp_spill:
        active_spill = spill_dir.resolve() if spill_dir else Path(tmp_spill)
        active_spill.mkdir(parents=True, exist_ok=True)
        for qid in qids:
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
                    )
                    samples.append(s)
                wall_list = [s["wall_ms"] for s in samples]
                med = round(statistics.median(wall_list), 3)
                peak_w = max(s["peak_working_bytes"] for s in samples)
                peak_sp = max(s["peak_spilled_bytes"] for s in samples)
                tot_sp = max(s["total_spilled_bytes"] for s in samples)
                records.append(
                    {
                        "query": qname,
                        "status": "pass",
                        "rows": warm.num_rows,
                        "median_ms": med,
                        "min_ms": round(min(wall_list), 3),
                        "samples_ms": [round(x, 3) for x in wall_list],
                        "cpu_ms": round(statistics.median(s["cpu_ms"] for s in samples), 3),
                        "peak_working_bytes": peak_w,
                        "peak_spilled_bytes": peak_sp,
                        "total_spilled_bytes": tot_sp,
                    }
                )
                spill_note = f"  spill={tot_sp / 1024**2:.1f} MiB" if tot_sp else ""
                print(
                    f"{qname}: median={med:9.1f} ms  peak={peak_w / 1024**2:7.1f} MiB"
                    f"  rows={warm.num_rows}{spill_note}",
                    flush=True,
                )
            except Exception as exc:
                if not allow_failures:
                    raise
                records.append(
                    {
                        "query": qname,
                        "status": "fail",
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                )
                print(f"{qname}: FAIL ({type(exc).__name__}: {exc})", flush=True)

    return harness.build_report(
        engine="quixote-sql-vortex" if file_format == "vortex" else "quixote-sql",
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
        },
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--format", choices=("parquet", "vortex"), default="parquet")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--io-threads", type=int, default=4)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument(
        "--no-warmup",
        action="store_true",
        help="Count the initial verified run as the first timed run",
    )
    parser.add_argument("--queries", help="Comma-separated query numbers or ranges, e.g. 0-10,20,28")
    parser.add_argument("--memory-limit", default="64GiB")
    parser.add_argument("--query-memory-limit", default="16GiB")
    parser.add_argument("--max-spill-bytes", default="64GiB")
    parser.add_argument("--spill-dir", type=Path, help="Optional spill directory (default: temporary dir)")
    parser.add_argument("--allow-failures", action="store_true", help="Record failed queries instead of aborting")
    parser.add_argument("--require-all", action="store_true", help="Exit nonzero unless all selected queries pass")
    parser.add_argument("--out", type=Path)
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
    )
    harness.write_report(report, args.out)
    summary = report["summary"]
    if args.require_all and (summary["failed"] > 0 or summary["passed"] != summary["total"]):
        sys.exit(1)


if __name__ == "__main__":
    main()
