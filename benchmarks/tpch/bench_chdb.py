# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "chdb==4.6.0",
#   "chdb-core==26.12.0",
#   "duckdb==2.0.1",
#   "pyarrow==26.0.0",
# ]
# ///
"""Benchmark chDB (embedded ClickHouse) on Quixote's generated TPC-H Parquet datasets.

Usage:
  uv run --no-project benchmarks/tpch/bench_chdb.py \\
    --data-dir build/tpch-data/sf1.0 --threads 8 --runs 5 --out chdb-sf1.json

Executes DuckDB's bundled TPC-H Q01-Q22 SQL over ClickHouse views of the
dataset's Parquet files (`file(..., 'Parquet')`), materializes each result as
an Arrow table (`ArrowTable`), and checks it against the dataset's golden
output. Only one dialect adjustment is made: Q08 casts the final 2-row
denominator (`sum(volume)`) to `DOUBLE` because ClickHouse truncates
`Decimal(38, 4) / Decimal(38, 4)` to four decimal places.
"""
from __future__ import annotations

import argparse
from collections.abc import Sequence
import importlib.metadata
from pathlib import Path
import sys

from chdb import session as chdb_session

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import clickhouse, first_run
from benchmarks.engines import CONFIGURATIONS, configurations_of
from benchmarks.tpch import harness


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--configuration", choices=configurations_of("chdb"), default="chdb",
                        help="Settings from benchmarks/engines.py")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--queries", help="Comma-separated query numbers, e.g. 1,6")
    parser.add_argument("--out", type=Path)
    first_run.add_option(parser)
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    queries = clickhouse.tpch_queries()
    options = {"max_threads": args.threads, "join_use_nulls": "1", **CONFIGURATIONS[args.configuration].options}
    settings = ", ".join(f"{k} = {v}" for k, v in options.items())

    sess = chdb_session.Session()
    try:
        def register(tables: Sequence[str]) -> None:
            for table in tables:
                path = _sql_string((data_dir / "tables" / f"{table}.parquet").as_posix())
                sess.query(f"CREATE VIEW {table} AS SELECT * FROM file({path}, 'Parquet')")

        records = harness.time_queries(
            data_dir,
            lambda qid: sess.query(f"{queries[qid]} SETTINGS {settings}", "ArrowTable"),
            register=register,
            first_run=args.first_run,
            runs=args.runs,
            queries=harness.parse_queries(args.queries),
            normalize=harness.normalize_sql_result,
        )
    finally:
        sess.close()

    report = harness.build_report(
        engine=args.configuration,
        version=importlib.metadata.version("chdb"),
        data_dir=data_dir,
        threads=args.threads,
        runs=args.runs,
        records=records,
        first_run=args.first_run,
        settings={
            "chdb_core": importlib.metadata.version("chdb-core"),
            "query_settings": settings,
            "options": CONFIGURATIONS[args.configuration].options,
            "q08_double_denominator": True,
        },
    )
    harness.write_report(report, args.out)


if __name__ == "__main__":
    main()
