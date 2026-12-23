# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "pyarrow==26.0.0",
# ]
# ///
"""Benchmark `clickhouse local` on prepared ClickBench Parquet datasets.

Usage:
  uv run --no-project benchmarks/clickbench/bench_clickhouse.py \\
    --data-dir build/clickbench-data/partitioned --threads 64 --runs 3 \\
    --out clickhouse-64t.json

Runs the same SQL as bench_chdb.py over the same view, checks every answer, and
reports the time that ClickHouse's own client measures. benchmarks/README.md
says how to get the client.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import clients, first_run
from benchmarks.clickbench import harness
from benchmarks.engines import CONFIGURATIONS, configurations_of
from benchmarks.tpch.cpus import stop_children_too
from benchmarks.clickbench.bench_chdb import chdb_query_sql


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--queries", help="Comma-separated query numbers or ranges, e.g. 0-10,20,28")
    parser.add_argument("--configuration", choices=configurations_of("clickhouse"), default="clickhouse-local",
                        help="Settings from benchmarks/engines.py")
    parser.add_argument("--client", type=Path, help="Path to the clickhouse binary")
    parser.add_argument("--allow-failures", action="store_true")
    parser.add_argument("--out", type=Path)
    first_run.add_option(parser)
    args = parser.parse_args()
    stop_children_too()

    data_dir = args.data_dir.resolve()
    local = clients.ClickHouse({"hits": harness.hits_parquet_glob(data_dir)}, args.threads,
                               CONFIGURATIONS[args.configuration].options, args.client)
    records = harness.time_queries(
        data_dir,
        measure=lambda qid, runs: local.measure(chdb_query_sql(qid), runs),
        measure_first=lambda qid: local.measure_first(chdb_query_sql(qid)),
        first_run=args.first_run,
        runs=args.runs,
        queries=harness.parse_queries(args.queries),
        normalize=harness.normalize_sql_result,
        require_all=not args.allow_failures,
    )
    report = harness.build_report(
        engine=args.configuration,
        version=local.version(),
        data_dir=data_dir,
        threads=args.threads,
        runs=args.runs,
        records=records,
        first_run=args.first_run,
        settings={"query_settings": local.settings, "options": CONFIGURATIONS[args.configuration].options},
    )
    harness.write_report(report, args.out)


if __name__ == "__main__":
    main()
