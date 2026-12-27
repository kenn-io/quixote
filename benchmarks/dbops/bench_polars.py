# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "polars==2.2.0",
# ]
# ///
"""Time Polars on the grouping and join questions of spec.py.

Usage:
  uv run --no-project benchmarks/dbops/bench_polars.py \\
    --data-dir /dev/shm/dbops/grouping-1e7-k100 --threads 8 --out polars-8t.json

The queries are written with expressions and run on the streaming engine, as in Polars' own
scripts for db-benchmark. Tables and answers are data frames in memory. With `--types own`,
the texts of the grouping table are Categoricals, as there.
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


class Polars:
    def __init__(self, types: str) -> None:
        import polars as pl  # After POLARS_MAX_THREADS is set.
        self.pl, self.types = pl, types
        self.tables: dict[str, pl.DataFrame] = {}
        self.answer: pl.DataFrame | None = None

    def load(self, table: str, path: Path) -> None:
        frame = self.pl.read_parquet(path)
        if self.types == harness.OWN:
            texts = [name for name, kind in frame.schema.items() if kind == self.pl.String]
            frame = frame.with_columns(self.pl.col(texts).cast(self.pl.Categorical))
        self.tables[table] = frame.rechunk()

    def plan(self, query: Query):
        pl, col = self.pl, self.pl.col
        t = {name: frame.lazy() for name, frame in self.tables.items()}
        if query.id.startswith("g"):
            g = t["g"]
            return {
                "g1": lambda: g.group_by("id1").agg(col("v1").sum()),
                "g2": lambda: g.group_by("id1", "id2").agg(col("v1").sum()),
                "g3": lambda: g.group_by("id3").agg(col("v1").sum(), col("v3").mean()),
                "g4": lambda: g.group_by("id4").agg(col("v1", "v2", "v3").mean()),
                "g5": lambda: g.group_by("id6").agg(col("v1", "v2", "v3").sum()),
                "g6": lambda: g.group_by("id4", "id5").agg(middle=col("v3").median(), deviation=col("v3").std()),
                "g7": lambda: g.group_by("id3").agg(span=col("v1").max() - col("v2").min()),
                "g8": lambda: g.drop_nulls("v3").group_by("id6").agg(col("v3").top_k(2)).explode("v3"),
                "g9": lambda: g.group_by("id2", "id4").agg(r2=pl.corr("v1", "v2") ** 2),
                "g10": lambda: g.group_by("id1", "id2", "id3", "id4", "id5", "id6").agg(col("v3").sum(), n=pl.len()),
            }[query.id]()
        other, key, how = {"j1": ("small", "id1", "inner"), "j2": ("medium", "id2", "inner"), "j3": ("medium", "id2", "left"),
                           "j4": ("medium", "id5", "inner"), "j5": ("big", "id3", "inner")}[query.id]
        names = [name for name in self.tables[other].columns if name not in (key, "v2")]
        right = t[other].rename({name: f"{other}_{name}" for name in names})
        if query.id == "j5":  # The key of the big table is an integer, and its text is asked for as well.
            right = right.select(key, *(f"big_id{i}" for i in (1, 2, 4, 5, 6)), "v2")
        joined = t["x"].join(right, on=key, how=how)
        return joined.select("id1", "id2", "id3", "id4", "id5", "id6", "v1",
                             *(f"{other}_{name}" for name in self.wanted(query, other)), "v2")

    @staticmethod
    def wanted(query: Query, other: str) -> list[str]:
        return [name.removeprefix(f"{other}_") for name in query.keys if name.startswith(f"{other}_")]

    def run(self, query: Query) -> int:
        self.answer = self.plan(query).collect(engine="streaming")
        return self.answer.height

    def forget(self) -> None:
        self.answer = None

    def save(self, path: Path) -> None:
        assert self.answer is not None
        frame = self.answer
        texts = [name for name, kind in frame.schema.items() if kind == self.pl.Categorical]
        frame.with_columns(self.pl.col(texts).cast(self.pl.String)).write_parquet(path)


def main() -> None:
    args = harness.parser(__doc__).parse_args()
    os.environ["POLARS_MAX_THREADS"] = str(args.threads)
    engine = Polars(args.types)
    harness.measure(engine, "polars", engine.pl.__version__, args, {"answer": "data frame in memory", "engine": "streaming"})


if __name__ == "__main__":
    main()
