# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "duckdb==2.0.1",
#   "pyarrow==26.0.0",
# ]
# ///
"""Time DuckDB on the grouping and join questions of spec.py.

Usage:
  uv run --no-project benchmarks/dbops/bench_duckdb.py \\
    --data-dir /dev/shm/dbops/grouping-1e7-k100 --threads 8 --out duckdb-8t.json

Tables and answers are in memory: each answer becomes a temporary table, as in DuckDB's own
scripts for db-benchmark. With `--types own`, texts with few values are ENUMs, as there.
"""
from __future__ import annotations

from pathlib import Path
import sys

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.dbops import harness
from benchmarks.dbops.spec import Query


class DuckDB:
    def __init__(self, threads: int, types: str) -> None:
        self.types = types
        self.con = duckdb.connect(":memory:", config={"threads": str(threads)})

    def load(self, table: str, path: Path) -> None:
        source = "read_parquet('" + str(path).replace("'", "''") + "')"
        columns = "*"
        if self.types == harness.OWN:
            for name in harness.key_columns(table):
                self.con.execute(f"CREATE TYPE {table}_{name} AS ENUM "
                                 f"(SELECT DISTINCT {name} FROM {source} WHERE {name} IS NOT NULL ORDER BY 1)")
            casts = ", ".join(f"{name}::{table}_{name} AS {name}" for name in harness.key_columns(table))
            columns = f"* REPLACE ({casts})"
        self.con.execute(f"CREATE TABLE {table} AS SELECT {columns} FROM {source}")

    def run(self, query: Query) -> int:
        return self.con.execute(f"CREATE TEMP TABLE answer AS {query.sql}").fetchall()[0][0]

    def forget(self) -> None:
        self.con.execute("DROP TABLE IF EXISTS answer")

    def save(self, path: Path) -> None:
        # Parquet has no HUGEINT, the type of a sum of integers here, and DuckDB would write fractions.
        sums = [name for name, kind, *_ in self.con.execute("DESCRIBE answer").fetchall() if kind == "HUGEINT"]
        columns = f"* REPLACE ({', '.join(f'{name}::BIGINT AS {name}' for name in sums)})" if sums else "*"
        self.con.execute(f"COPY (SELECT {columns} FROM answer) TO '{path}' (FORMAT parquet)")


def main() -> None:
    args = harness.parser(__doc__).parse_args()
    harness.measure(DuckDB(args.threads, args.types), "duckdb", duckdb.__version__, args, {"answer": "temporary table"})


if __name__ == "__main__":
    main()
