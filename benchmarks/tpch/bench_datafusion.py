# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "datafusion==56.0.0",
#   "duckdb==2.0.1",
#   "pyarrow==26.0.0",
# ]
# ///
"""Benchmark Apache DataFusion on Quixote's generated TPC-H Parquet datasets.

Usage:
  TOKIO_WORKER_THREADS=8 uv run --no-project benchmarks/tpch/bench_datafusion.py \\
    --data-dir build/tpch-data/sf1.0 --threads 8 --runs 5 --out datafusion-sf1.json

Executes the same TPC-H Q01-Q22 SQL text as the DuckDB runner (DuckDB is used
only to read its bundled query text) on the same Parquet files, and checks
every result against the dataset's golden output. `--threads` sets
`target_partitions`; set TOKIO_WORKER_THREADS to the same value.
"""
from __future__ import annotations

import argparse
from collections.abc import Sequence
import os
from pathlib import Path
import re
import sys

import datafusion
import duckdb
import pyarrow as pa

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import first_run
from benchmarks.engines import CONFIGURATIONS, configurations_of
from benchmarks.tpch import harness


def _load_tpch_queries() -> dict[int, str]:
    with duckdb.connect(":memory:") as con:
        con.install_extension("tpch")
        con.load_extension("tpch")
        return dict(con.execute("SELECT query_nr, query FROM tpch_queries()").fetchall())


def _execute(ctx: datafusion.SessionContext, stmts: list[str]) -> pa.Table:
    result: pa.Table | None = None
    for stmt in stmts:
        upper = stmt.upper()
        if upper.startswith("CREATE VIEW") or upper.startswith("DROP VIEW"):
            ctx.sql(stmt).collect()
        else:
            result = ctx.sql(stmt).to_arrow_table()
    if result is None:
        raise RuntimeError("query produced no result")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--queries", help="Comma-separated query numbers, e.g. 1,6")
    parser.add_argument("--configuration", choices=configurations_of("datafusion"), default="datafusion",
                        help="Settings from benchmarks/engines.py")
    parser.add_argument("--out", type=Path)
    first_run.add_option(parser)
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    cfg = datafusion.SessionConfig().with_target_partitions(args.threads)
    ctx = datafusion.SessionContext(cfg)
    options = CONFIGURATIONS[args.configuration].options
    for name, value in options.items():
        ctx.sql(f"SET {name} = {value}").collect()

    def register(tables: Sequence[str]) -> None:
        for table in tables:
            ctx.register_parquet(table, str(data_dir / "tables" / f"{table}.parquet"))

    queries = {
        qid: [s.strip() for s in text.strip().split(";") if s.strip()]
        for qid, text in _load_tpch_queries().items()
    }

    records = harness.time_queries(
        data_dir,
        lambda qid: _execute(ctx, queries[qid]),
        register=register,
        first_run=args.first_run,
        runs=args.runs,
        queries=harness.parse_queries(args.queries),
        normalize=harness.normalize_sql_result,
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
