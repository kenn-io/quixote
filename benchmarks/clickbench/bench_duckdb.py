# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "duckdb==2.0.1",
#   "pyarrow==26.0.0",
# ]
# ///
"""Benchmark DuckDB on prepared ClickBench Parquet datasets.

Usage:
  uv run --no-project benchmarks/clickbench/bench_duckdb.py \\
    --data-dir build/clickbench-data/partitioned --threads 64 --runs 3 \\
    --out duckdb-64t.json
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
import tempfile

import duckdb
import pyarrow as pa

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import duckdb_client, first_run
from benchmarks.clickbench import harness
from benchmarks.engines import CONFIGURATIONS, configurations_of
from benchmarks.clickbench.spec import query_sql


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--queries", help="Comma-separated query numbers or ranges, e.g. 0-10,20,28")
    parser.add_argument("--memory-limit", help="DuckDB memory_limit, e.g. 64GB (default: DuckDB's own)")
    parser.add_argument("--configuration", choices=configurations_of("duckdb"), default="duckdb",
                        help="Settings from benchmarks/engines.py")
    parser.add_argument("--allow-failures", action="store_true")
    parser.add_argument("--out", type=Path)
    first_run.add_option(parser)
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    options = CONFIGURATIONS[args.configuration].options
    hits_glob = harness.hits_parquet_glob(data_dir).replace("'", "''")
    with tempfile.TemporaryDirectory(prefix="clickbench-duckdb-") as scratch:
        config = {"threads": str(args.threads), "temp_directory": scratch}
        if args.memory_limit:
            config["memory_limit"] = args.memory_limit
        with duckdb.connect(":memory:", config=config) as con:
            for name, value in options.items():
                con.execute(f"SET {name} = {value}")

            def register() -> None:
                con.execute(f"CREATE VIEW hits AS SELECT * FROM read_parquet('{hits_glob}')")

            def execute(qid: int) -> pa.Table:
                return duckdb_client.fetch(con, query_sql(qid, byte_length_fn="STRLEN"))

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
        version=duckdb.__version__,
        data_dir=data_dir,
        threads=args.threads,
        runs=args.runs,
        records=records,
        first_run=args.first_run,
        settings={"memory_limit": args.memory_limit, "options": options},
    )
    harness.write_report(report, args.out)


if __name__ == "__main__":
    main()
