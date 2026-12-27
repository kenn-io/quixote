# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "chdb==4.6.0",
#   "pyarrow==26.0.0",
# ]
# ///
"""Time chDB, ClickHouse in the process, on the grouping and join questions of spec.py.

Usage:
  uv run --no-project benchmarks/dbops/bench_chdb.py \\
    --data-dir /dev/shm/dbops/grouping-1e7-k100 --threads 8 --out chdb-8t.json

Each answer becomes a table of the Memory engine, as in chDB's own scripts for db-benchmark.
The tables are of that engine too, or with `--storage merge-tree` in ClickHouse's usual form,
which is on disk. With `--types own`, texts with few values are LowCardinality, as there.
"""
from __future__ import annotations

from pathlib import Path
import sys
import tempfile

import chdb
from chdb import session

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.dbops import harness
from benchmarks.dbops.spec import Query

# The exact functions of ClickHouse for what the SQL of the others means.
DIALECT = (("median(v3)", "quantileExactInclusive(0.5)(v3)"), ("stddev_samp(v3)", "stddevSamp(v3)"))
MEMORY, MERGE_TREE = "memory", "merge-tree"


class ChDB:
    def __init__(self, threads: int, types: str, storage: str, folder: str) -> None:
        self.types, self.storage = types, storage
        self.session = session.Session(folder)
        for setting in (f"max_threads = {threads}", f"max_insert_threads = {threads}", "join_use_nulls = 1"):
            self.session.query(f"SET {setting}")

    def load(self, table: str, path: Path) -> None:
        columns = "*"
        if self.types == harness.OWN:
            casts = ", ".join(f"CAST({name}, 'LowCardinality(Nullable(String))') AS {name}" for name in harness.key_columns(table))
            columns = f"* REPLACE ({casts})"
        engine = "Memory" if self.storage == MEMORY else "MergeTree ORDER BY tuple()"
        self.session.query(f"CREATE TABLE {table} ENGINE = {engine} AS SELECT {columns} FROM file('{path}', Parquet)")

    def run(self, query: Query) -> int:
        sql = query.sql
        for theirs, ours in DIALECT:
            sql = sql.replace(theirs, ours)
        self.session.query(f"CREATE TABLE answer ENGINE = Memory AS {sql}")
        # The engine knows this number without reading the table.
        return int(str(self.session.query("SELECT count() FROM answer")).strip())

    def forget(self) -> None:
        self.session.query("DROP TABLE IF EXISTS answer SYNC")

    def save(self, path: Path) -> None:
        self.session.query(f"SELECT * FROM answer INTO OUTFILE '{path}' TRUNCATE FORMAT Parquet")


def main() -> None:
    parser = harness.parser(__doc__)
    parser.add_argument("--storage", choices=(MEMORY, MERGE_TREE), default=MEMORY)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="dbops-chdb-") as folder:
        engine = ChDB(args.threads, args.types, args.storage, folder)
        harness.measure(engine, "chdb", chdb.__version__, args, {"answer": "table of the Memory engine", "storage": args.storage})


if __name__ == "__main__":
    main()
