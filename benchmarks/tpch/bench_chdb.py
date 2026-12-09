# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "chdb==4.5.1",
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
import importlib.metadata
from pathlib import Path
import sys

import chdb
from chdb import session as chdb_session
import duckdb
import pyarrow as pa

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.tpch import harness
from benchmarks.tpch.spec import TPCH_TABLES


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _load_tpch_queries() -> dict[int, list[str]]:
    with duckdb.connect(":memory:") as con:
        con.install_extension("tpch")
        con.load_extension("tpch")
        raw = dict(con.execute("SELECT query_nr, query FROM tpch_queries()").fetchall())
    # Q08 divides Decimal(38, 4) by Decimal(38, 4) over the two final output
    # rows; ClickHouse preserves scale 4 (0.0344 vs. 0.034435...), which
    # exceeds the 1e-5 relative tolerance. Casting the outer denominator to
    # DOUBLE keeps full precision without changing the query plan.
    q08 = raw[8].replace("/ sum(volume) AS mkt_share", "/ CAST(sum(volume) AS DOUBLE) AS mkt_share")
    if q08 == raw[8]:
        raise RuntimeError("failed to apply Q08 DOUBLE denominator cast to DuckDB tpch_queries() text")
    raw[8] = q08
    return {
        qid: [stmt.strip() for stmt in text.strip().split(";") if stmt.strip()]
        for qid, text in raw.items()
    }


def _execute(sess: chdb_session.Session, stmts: list[str], settings: str) -> pa.Table:
    result: pa.Table | None = None
    for stmt in stmts:
        upper = stmt.upper()
        if upper.startswith("CREATE VIEW") or upper.startswith("DROP VIEW"):
            sess.query(stmt)
        else:
            result = sess.query(f"{stmt} SETTINGS {settings}", "ArrowTable")
    if result is None:
        raise RuntimeError("query produced no result")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--queries", help="Comma-separated query numbers, e.g. 1,6")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    queries = _load_tpch_queries()
    settings = f"max_threads={args.threads}, join_use_nulls=1"

    sess = chdb_session.Session()
    try:
        for table in TPCH_TABLES:
            path = _sql_string((data_dir / "tables" / f"{table}.parquet").as_posix())
            sess.query(f"CREATE VIEW {table} AS SELECT * FROM file({path}, 'Parquet')")

        records = harness.time_queries(
            data_dir,
            lambda qid: _execute(sess, queries[qid], settings),
            runs=args.runs,
            queries=harness.parse_queries(args.queries),
            normalize=harness.normalize_sql_result,
        )
    finally:
        sess.close()

    report = harness.build_report(
        engine="chdb",
        version=importlib.metadata.version("chdb"),
        data_dir=data_dir,
        threads=args.threads,
        runs=args.runs,
        records=records,
        settings={
            "chdb_core": chdb.__version__,
            "max_threads": args.threads,
            "join_use_nulls": 1,
            "q08_double_denominator": True,
        },
    )
    harness.write_report(report, args.out)


if __name__ == "__main__":
    main()
