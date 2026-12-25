# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "chdb==4.6.0",
#   "chdb-core==26.12.0",
#   "pyarrow==26.0.0",
# ]
# ///
"""Benchmark chDB (embedded ClickHouse) on prepared ClickBench Parquet datasets.

Usage:
  uv run --no-project benchmarks/clickbench/bench_chdb.py \\
    --data-dir build/clickbench-data/partitioned --threads 64 --runs 3 \\
    --out chdb-64t.json
"""
from __future__ import annotations

import argparse
import importlib.metadata
from pathlib import Path
import sys

import pyarrow as pa

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import first_run
from benchmarks.clickbench import harness
from benchmarks.engines import CONFIGURATIONS, configurations_of
from benchmarks.clickbench.spec import query_sql


def chdb_query_sql(qid: int) -> str:
    """Adapt standard ClickBench SQL for two ClickHouse dialect differences.

    - Q03: ClickHouse accumulates `AVG(Int64)` into a 64-bit integer sum that
      silently wraps across 100M 64-bit `UserID` values; cast to `Float64`.
    - Q28: ClickHouse parses backslash escapes inside single-quoted literals
      (requiring `\\.` and `\\1`) and enables RE2 `dot_nl=true` by default;
      `[^\\n]*` matches standard non-newline `.` semantics without disabling
      ClickHouse's fast regex path.
    """
    sql = query_sql(qid)
    if qid == 3:
        adapted = sql.replace('AVG("UserID")', 'AVG(CAST("UserID" AS Float64))', 1)
        if adapted == sql:
            raise ValueError(f"expected AVG(\"UserID\") in ClickBench Q03: {sql}")
        return adapted
    if qid == 28:
        adapted = sql.replace(
            r"""'^https?://(?:www\.)?([^/]+)/.*$', '\1'""",
            r"""'^https?://(?:www\\.)?([^/]+)/[^\\n]*$', '\\1'""",
            1,
        )
        if adapted == sql:
            raise ValueError(f"expected Referer REGEXP_REPLACE pattern in ClickBench Q28: {sql}")
        return adapted
    return sql


def main() -> None:
    from chdb import session as chdb_session
    import pandas  # noqa: F401  chDB loads it with its first result, on the clock of a first run.
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--configuration", choices=configurations_of("chdb"), default="chdb",
                        help="Settings from benchmarks/engines.py")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--queries", help="Comma-separated query numbers or ranges, e.g. 0-10,20,28")
    parser.add_argument("--allow-failures", action="store_true")
    parser.add_argument("--out", type=Path)
    first_run.add_option(parser)
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    hits_glob = harness.hits_parquet_glob(data_dir).replace("'", "''")
    settings = ", ".join(f"{k} = {v}" for k, v in {"max_threads": args.threads, **CONFIGURATIONS[args.configuration].options}.items())

    sess = chdb_session.Session()
    try:
        def register() -> None:
            sess.query(f"CREATE VIEW hits AS SELECT * FROM file('{hits_glob}', 'Parquet')")

        def execute(qid: int) -> pa.Table:
            return sess.query(f"{chdb_query_sql(qid)} SETTINGS {settings}", "ArrowTable")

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
        settings={"chdb_core": importlib.metadata.version("chdb-core"), "query_settings": settings,
                  "options": CONFIGURATIONS[args.configuration].options},
    )
    harness.write_report(report, args.out)


if __name__ == "__main__":
    main()
