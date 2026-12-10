"""Benchmark Quixote SQL on prepared ClickBench Parquet datasets.

Usage:
  uv run --no-sync python benchmarks/clickbench/bench_quixote.py \\
    --data-dir build/clickbench-data/partitioned --threads 64 --runs 3 \\
    --out quixote-sql-64t.json

Runs all 43 unmodified ClickBench SQL queries through Quixote's SQL frontend
over the dataset's Parquet files, checks the warmup result against DuckDB's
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
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import quixote as qe
from benchmarks.clickbench import harness
from benchmarks.clickbench.compare import compare_tables
from benchmarks.clickbench.spec import CLICKBENCH_SPECS, query_sql


def _run_once(
    hits_path: str,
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--io-threads", type=int, default=4)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--queries", help="Comma-separated query numbers or ranges, e.g. 0-10,20,28")
    parser.add_argument("--memory-limit", default="64GiB")
    parser.add_argument("--query-memory-limit", default="16GiB")
    parser.add_argument("--max-spill-bytes", default="64GiB")
    parser.add_argument("--spill-dir", type=Path, help="Optional spill directory (default: temporary dir)")
    parser.add_argument("--allow-failures", action="store_true", help="Record failed queries instead of aborting")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    hits_glob = harness.hits_parquet_glob(data_dir)
    qids = harness.parse_queries(args.queries)
    if qids is None:
        qids = sorted(CLICKBENCH_SPECS)

    records: list[dict] = []
    with tempfile.TemporaryDirectory(prefix="clickbench-quixote-spill-") as tmp_spill:
        spill_dir = args.spill_dir.resolve() if args.spill_dir else Path(tmp_spill)
        spill_dir.mkdir(parents=True, exist_ok=True)
        for qid in qids:
            qname = f"Q{qid:02d}"
            sql_text = query_sql(qid)
            try:
                warm, _ = _run_once(
                    hits_glob,
                    sql_text,
                    cpu_threads=args.threads,
                    io_threads=args.io_threads,
                    memory_limit=args.memory_limit,
                    query_memory_limit=args.query_memory_limit,
                    spill_dir=spill_dir,
                    max_spill_bytes=args.max_spill_bytes,
                )
                golden = pq.read_table(data_dir / "golden" / f"q{qid:02d}.parquet")
                actual = harness.normalize_sql_result(warm, golden)
                cmp = compare_tables(actual, golden, CLICKBENCH_SPECS[qid])
                if not cmp.ok:
                    raise RuntimeError(f"{qname} mismatch against golden output: {cmp.error}")

                samples = []
                for _ in range(args.runs):
                    _, s = _run_once(
                        hits_glob,
                        sql_text,
                        cpu_threads=args.threads,
                        io_threads=args.io_threads,
                        memory_limit=args.memory_limit,
                        query_memory_limit=args.query_memory_limit,
                        spill_dir=spill_dir,
                        max_spill_bytes=args.max_spill_bytes,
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
                if not args.allow_failures:
                    raise
                records.append(
                    {
                        "query": qname,
                        "status": "fail",
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                )
                print(f"{qname}: FAIL ({type(exc).__name__}: {exc})", flush=True)

    report = harness.build_report(
        engine="quixote-sql",
        version=qe.__version__,
        data_dir=data_dir,
        threads=args.threads,
        runs=args.runs,
        records=records,
        settings={
            "io_threads": args.io_threads,
            "memory_limit": args.memory_limit,
            "query_memory_limit": args.query_memory_limit,
            "max_spill_bytes": args.max_spill_bytes,
        },
    )
    harness.write_report(report, args.out)


if __name__ == "__main__":
    main()
