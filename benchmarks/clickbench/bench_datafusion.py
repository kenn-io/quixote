# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "datafusion==56.0.0",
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
import re
import sys

import datafusion
import pyarrow as pa

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import first_run
from benchmarks.clickbench import harness
from benchmarks.engines import CONFIGURATIONS, configurations_of
from benchmarks.clickbench.spec import query_sql


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--queries", help="Comma-separated query numbers or ranges, e.g. 0-10,20,28")
    parser.add_argument("--configuration", choices=configurations_of("datafusion"), default="datafusion",
                        help="Settings from benchmarks/engines.py")
    parser.add_argument("--allow-failures", action="store_true")
    parser.add_argument("--out", type=Path)
    first_run.add_option(parser)
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    cfg = datafusion.SessionConfig().with_target_partitions(args.threads)
    ctx = datafusion.SessionContext(cfg)
    options = CONFIGURATIONS[args.configuration].options
    for name, value in options.items():
        ctx.sql(f"SET {name} = {value}").collect()
    hits_dir = data_dir / "tables" / "hits"
    table_target = str(hits_dir) if hits_dir.is_dir() else str(data_dir / "tables" / "hits.parquet")

    def register() -> None:
        ctx.register_parquet("hits", table_target)

    def execute(qid: int) -> pa.Table:
        return ctx.sql(query_sql(qid)).to_arrow_table()

    records = harness.time_queries(
        data_dir,
        execute,
        register=register,
        first_run=args.first_run,
        runs=args.runs,
        queries=harness.parse_queries(args.queries),
        normalize=harness.normalize_sql_result,
        require_all=not args.allow_failures,
    )
    report = harness.build_report(
        engine=args.configuration,
        version=datafusion.__version__,
        data_dir=data_dir,
        threads=args.threads,
        runs=args.runs,
        records=records,
        first_run=args.first_run,
        settings={
            "options": options,
            # The package can contain a later version of the engine than its own number says.
            "library": re.search(r"\d+(?:\.\d+)+", ctx.sql("SELECT version()").to_arrow_table()[0][0].as_py())[0],
            "tokio_worker_threads": os.environ.get("TOKIO_WORKER_THREADS"),
        },
    )
    harness.write_report(report, args.out)


if __name__ == "__main__":
    main()
