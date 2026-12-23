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
from pathlib import Path
import sys
import tempfile
import warnings

import duckdb
import pyarrow as pa

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.tpch import harness
from benchmarks.tpch.spec import TPCH_TABLES


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


warnings.filterwarnings("ignore", message="Arrow output on a DB-API result")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--queries", help="Comma-separated query numbers, e.g. 1,6")
    parser.add_argument("--memory-limit", help="DuckDB memory_limit, e.g. 64GB (default: DuckDB's own)")
    parser.add_argument("--parquet-metadata-cache", action="store_true",
                        help="Set parquet_metadata_cache so repeated queries reuse Parquet footers")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    with tempfile.TemporaryDirectory(prefix="tpch-duckdb-") as scratch:
        config = {"threads": str(args.threads), "temp_directory": scratch,
                  "parquet_metadata_cache": args.parquet_metadata_cache}
        if args.memory_limit:
            config["memory_limit"] = args.memory_limit
        with duckdb.connect(":memory:", config=config) as con:
            con.install_extension("tpch")
            con.load_extension("tpch")
            sql = dict(con.execute("SELECT query_nr, query FROM tpch_queries()").fetchall())
            for table in TPCH_TABLES:
                path = _sql_string((data_dir / "tables" / f"{table}.parquet").as_posix())
                con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet({path})")

            def execute(qid: int) -> pa.Table:
                # con.sql() binds the query, and fetching from it binds it again, which
                # reads the footer of every table twice. The warning is about one extra
                # copy of the result.
                return con.execute(sql[qid]).to_arrow_table()

            records = harness.time_queries(
                data_dir, execute, runs=args.runs, queries=harness.parse_queries(args.queries),
                normalize=harness.normalize_sql_result,
            )
    report = harness.build_report(
        engine="duckdb-metadata-cache" if args.parquet_metadata_cache else "duckdb",
        version=duckdb.__version__,
        data_dir=data_dir,
        threads=args.threads,
        runs=args.runs,
        records=records,
        settings={"memory_limit": args.memory_limit,
                  "parquet_metadata_cache": args.parquet_metadata_cache},
    )
    harness.write_report(report, args.out)


if __name__ == "__main__":
    main()
