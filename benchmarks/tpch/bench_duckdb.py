# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "duckdb==2.0.1",
#   "pyarrow==26.0.0",
# ]
# ///
"""Benchmark DuckDB on Quixote's generated TPC-H Parquet datasets.

Usage:
  uv run --no-project benchmarks/tpch/bench_duckdb.py \\
    --data-dir build/tpch-data/sf1.0 --threads 8 --runs 5 --out duckdb-sf1.json

Runs DuckDB's bundled TPC-H SQL over views of the dataset's Parquet files,
materializes each result as an Arrow table, and checks it against the golden
output. Unlike `generate.py --retime`, it leaves the dataset manifest unchanged.
"""
from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
import sys
import tempfile

import duckdb
import pyarrow as pa

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import duckdb_client, first_run
from benchmarks.engines import CONFIGURATIONS, configurations_of
from benchmarks.tpch import harness


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--queries", help="Comma-separated query numbers, e.g. 1,6")
    parser.add_argument("--memory-limit", help="DuckDB memory_limit, e.g. 64GB (default: DuckDB's own)")
    parser.add_argument("--configuration", choices=configurations_of("duckdb"), default="duckdb",
                        help="Settings from benchmarks/engines.py")
    parser.add_argument("--out", type=Path)
    first_run.add_option(parser)
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    options = CONFIGURATIONS[args.configuration].options
    with tempfile.TemporaryDirectory(prefix="tpch-duckdb-") as scratch:
        config = {"threads": str(args.threads), "temp_directory": scratch}
        if args.memory_limit:
            config["memory_limit"] = args.memory_limit
        with duckdb.connect(":memory:", config=config) as con:
            for name, value in options.items():
                con.execute(f"SET {name} = {value}")
            con.install_extension("tpch")
            con.load_extension("tpch")
            sql = dict(con.execute("SELECT query_nr, query FROM tpch_queries()").fetchall())

            def register(tables: Sequence[str]) -> None:
                for table in tables:
                    path = _sql_string((data_dir / "tables" / f"{table}.parquet").as_posix())
                    con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet({path})")

            def execute(qid: int) -> pa.Table:
                return duckdb_client.fetch(con, sql[qid])

            records = harness.time_queries(
                data_dir, execute, register=register, first_run=args.first_run, runs=args.runs, queries=harness.parse_queries(args.queries),
                normalize=harness.normalize_sql_result,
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
