# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "datafusion==56.0.0",
#   "pyarrow==26.0.0",
# ]
# ///
"""Time DataFusion on the grouping and join questions of spec.py.

Usage:
  uv run --no-project benchmarks/dbops/bench_datafusion.py \\
    --data-dir /dev/shm/dbops/grouping-1e7-k100 --threads 8 --out datafusion-8t.json

Tables and answers are Arrow batches in memory. With `--types own`, texts are encoded with
a dictionary, as in DataFusion's own scripts for db-benchmark.
"""
from __future__ import annotations

import os
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.dbops import harness
from benchmarks.dbops.spec import Query


class DataFusion:
    def __init__(self, threads: int, types: str) -> None:
        import datafusion  # After TOKIO_WORKER_THREADS is set.
        self.version, self.threads, self.types = datafusion.__version__, threads, types
        self.context = datafusion.SessionContext(datafusion.SessionConfig().with_target_partitions(threads))
        self.answer: list | None = None

    def load(self, table: str, path: Path) -> None:
        import pyarrow.parquet as pq
        import pyarrow.types as kinds
        data = pq.read_table(path)
        if self.types == harness.OWN:
            for place, column in enumerate(data.schema):
                if kinds.is_string(column.type):
                    data = data.set_column(place, column.name, data[place].dictionary_encode())
            data = data.unify_dictionaries()
        # One part for each thread, or it scans the table with a single one.
        batches = data.to_batches(max_chunksize=1 << 16)
        parts = [batches[i::self.threads] for i in range(min(self.threads, len(batches)))]
        self.context.register_record_batches(table, parts)

    def run(self, query: Query) -> int:
        self.answer = self.context.sql(query.sql).collect()
        return sum(batch.num_rows for batch in self.answer)

    def forget(self) -> None:
        self.answer = None

    def save(self, path: Path) -> None:
        import pyarrow as pa
        import pyarrow.parquet as pq
        assert self.answer
        pq.write_table(pa.Table.from_batches(self.answer), path)


def main() -> None:
    args = harness.parser(__doc__).parse_args()
    os.environ["TOKIO_WORKER_THREADS"] = str(args.threads)
    engine = DataFusion(args.threads, args.types)
    harness.measure(engine, "datafusion", engine.version, args, {"answer": "Arrow batches in memory"})


if __name__ == "__main__":
    main()
