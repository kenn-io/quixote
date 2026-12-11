# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "datafusion==55.0.0",
#   "pyarrow==26.0.0",
# ]
# ///
"""Benchmark Apache DataFusion on prepared ClickBench Parquet datasets.

Usage:
  TOKIO_WORKER_THREADS=64 uv run --no-project benchmarks/clickbench/bench_datafusion.py \\
    --data-dir build/clickbench-data/partitioned --threads 64 --runs 3 \\
    --out datafusion-64t.json
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import sys

import datafusion
import pyarrow as pa

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.clickbench import harness
from benchmarks.clickbench.spec import query_sql


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--queries", help="Comma-separated query numbers or ranges, e.g. 0-10,20,28")
    parser.add_argument("--pushdown-filters", action="store_true")
    parser.add_argument("--allow-failures", action="store_true")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    cfg = datafusion.SessionConfig().with_target_partitions(args.threads)
    if args.pushdown_filters:
        cfg = cfg.set("datafusion.execution.parquet.pushdown_filters", "true")
        cfg = cfg.set("datafusion.execution.parquet.reorder_filters", "true")
    ctx = datafusion.SessionContext(cfg)
    hits_dir = data_dir / "tables" / "hits"
    table_target = str(hits_dir) if hits_dir.is_dir() else str(data_dir / "tables" / "hits.parquet")
    ctx.register_parquet("hits", table_target)

    def execute(qid: int) -> pa.Table:
        return ctx.sql(query_sql(qid)).to_arrow_table()

    records = harness.time_queries(
        data_dir,
        execute,
        runs=args.runs,
        queries=harness.parse_queries(args.queries),
        normalize=harness.normalize_sql_result,
        require_all=not args.allow_failures,
    )
    report = harness.build_report(
        engine="datafusion",
        version=datafusion.__version__,
        data_dir=data_dir,
        threads=args.threads,
        runs=args.runs,
        records=records,
        settings={
            "pushdown_filters": args.pushdown_filters,
            "tokio_worker_threads": os.environ.get("TOKIO_WORKER_THREADS"),
        },
    )
    harness.write_report(report, args.out)


if __name__ == "__main__":
    main()
