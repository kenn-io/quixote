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

from benchmarks.dbops import clickhouse, harness
from benchmarks.dbops.clickhouse import MEMORY, MERGE_TREE
from benchmarks.dbops.spec import Query


class ChDB:
    def __init__(self, threads: int, types: str, storage: str, folder: str) -> None:
        self.types, self.storage = types, storage
        self.session = session.Session(folder)
        for setting in clickhouse.settings(threads):
            self.session.query(setting)

    def load(self, table: str, path: Path) -> None:
        self.session.query(clickhouse.load(table, path, self.types, self.storage))

    def run(self, query: Query) -> int:
        self.session.query(clickhouse.answer(query))
        # The engine knows this number without reading the table.
        return int(str(self.session.query("SELECT count() FROM answer")).strip())

    def forget(self) -> None:
        self.session.query(clickhouse.FORGET)

    def save(self, path: Path) -> None:
        self.session.query(clickhouse.save(path))


def main() -> None:
    parser = harness.parser(__doc__)
    parser.add_argument("--storage", choices=(MEMORY, MERGE_TREE), default=MEMORY)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="dbops-chdb-") as folder:
        engine = ChDB(args.threads, args.types, args.storage, folder)
        harness.measure(engine, "chdb", chdb.__version__, args, {"answer": "table of the Memory engine", "storage": args.storage})


if __name__ == "__main__":
    main()
