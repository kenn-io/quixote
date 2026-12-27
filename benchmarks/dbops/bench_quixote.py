"""Time Quixote on the grouping and join questions of spec.py.

Usage:
  uv run --no-sync python benchmarks/dbops/bench_quixote.py \\
    --data-dir /dev/shm/dbops/grouping-1e7-k100 --threads 8 --out quixote-8t.json

The tables are Quixote's own (`CREATE TABLE`), and an answer is what `collect()` returns.
"""
from __future__ import annotations

from pathlib import Path
import sys

import quixote as qe

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.dbops import harness
from benchmarks.dbops.spec import Query


class Quixote:
    def __init__(self, threads: int) -> None:
        self.runtime = qe.Runtime(cpu_threads=threads)
        self.session = qe.Session(self.runtime)
        self.answer: qe.Result | None = None

    def load(self, table: str, path: Path) -> None:
        self.session.execute(f"CREATE TABLE {table} AS SELECT * FROM source",
                             tables={"source": self.session.scan_parquet(path)})

    def run(self, query: Query) -> int:
        self.answer = self.session.sql(query.sql).collect()
        return self.answer.num_rows

    def forget(self) -> None:
        self.answer = None

    def save(self, path: Path) -> None:
        assert self.answer is not None
        self.session.from_arrow(self.answer.to_arrow()).write_parquet(path, overwrite=True)


def main() -> None:
    args = harness.parser(__doc__).parse_args()
    if args.types == harness.OWN:
        raise SystemExit("Quixote has no type of its own for texts with few values")
    engine = Quixote(args.threads)
    harness.measure(engine, "quixote", qe.__version__, args, {
        "answer": "result in memory", "memory_limit": engine.runtime.memory_limit,
        "query_memory_limit": engine.session.query_memory_limit})


if __name__ == "__main__":
    main()
