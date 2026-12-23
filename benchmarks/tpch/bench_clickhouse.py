# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "duckdb==2.0.1",
#   "pyarrow==26.0.0",
# ]
# ///
"""Benchmark `clickhouse local` on Quixote's generated TPC-H Parquet datasets.

Usage:
  uv run --no-project benchmarks/tpch/bench_clickhouse.py \\
    --data-dir build/tpch-data/sf1.0 --threads 8 --runs 5 --out clickhouse-sf1.json

Runs the same SQL as bench_chdb.py over the same views, checks every answer, and
reports the time that ClickHouse's own client measures. benchmarks/README.md
says how to get the client. DuckDB only provides the query text.
"""
from __future__ import annotations

import argparse
from collections.abc import Iterable
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import clickhouse, clients, first_run
from benchmarks.engines import CONFIGURATIONS, configurations_of
from benchmarks.tpch.cpus import stop_children_too
from benchmarks.tpch import harness
from benchmarks.tpch.spec import TPCH_SPECS, TPCH_TABLES


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--queries", help="Comma-separated query numbers, e.g. 1,6")
    parser.add_argument("--configuration", choices=configurations_of("clickhouse"), default="clickhouse-local",
                        help="Settings from benchmarks/engines.py")
    parser.add_argument("--client", type=Path, help="Path to the clickhouse binary")
    parser.add_argument("--out", type=Path)
    first_run.add_option(parser)
    args = parser.parse_args()
    stop_children_too()

    data_dir = args.data_dir.resolve()
    queries = clickhouse.tpch_queries()
    options = {"join_use_nulls": "1", **CONFIGURATIONS[args.configuration].options}

    def client(tables: Iterable[str]) -> clients.ClickHouse:
        views = {table: (data_dir / "tables" / f"{table}.parquet").as_posix() for table in tables}
        return clients.ClickHouse(views, args.threads, options, args.client)

    local = client(TPCH_TABLES)
    records = harness.time_queries(
        data_dir,
        measure=lambda qid, runs: local.measure(queries[qid], runs),
        measure_first=lambda qid: client(TPCH_SPECS[qid].tables).measure_first(queries[qid]),
        first_run=args.first_run,
        runs=args.runs,
        queries=harness.parse_queries(args.queries),
        normalize=harness.normalize_sql_result,
    )
    report = harness.build_report(
        engine=args.configuration,
        version=local.version(),
        data_dir=data_dir,
        threads=args.threads,
        runs=args.runs,
        records=records,
        first_run=args.first_run,
        settings={"query_settings": local.settings, "options": CONFIGURATIONS[args.configuration].options,
                  "q08_double_denominator": True},
    )
    harness.write_report(report, args.out)


if __name__ == "__main__":
    main()
