"""Check the answers that the scripts here wrote with --answers against DuckDB.

Usage:
  uv run --no-sync python benchmarks/dbops/check.py \\
    --data-dir /dev/shm/dbops/grouping-1e7-k100 --answers /dev/shm/answers/quixote [--threads 8]

DuckDB answers each query again and compares. An answer can have as many rows as the
table, in any order, so nothing is sorted: both sides are reduced to a few numbers that
nearly every mistake changes. These are the number of rows, a sum of hashes over the keys,
integers and texts of each row, and for each fraction its sum, how many are not NULL, and a
sum with a weight that comes from the same row. So a value beside the wrong key counts
as a mistake too. NaN counts as NULL: for a deviation of one row, or a correlation with a
column that is constant, some engines answer the one and some the other. Polars says that
the sum of nothing but NULLs is 0. Give --empty-sum-is-zero for its answers.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import re
import sys
from typing import Any

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.dbops.harness import chosen_queries
from benchmarks.dbops.spec import ALL_DATA_SETS, Query

FRACTIONS = {"FLOAT", "DOUBLE"}
TOLERANCE = 1e-9  # Relative. The order in which threads add up fractions changes the last digits.


def fingerprint(con: duckdb.DuckDBPyConnection, source: str, columns: list[tuple[str, bool]]) -> list[Any]:
    """`columns` are the names on this side and whether each is a fraction, by place."""
    exact = [f'"{name}"' for name, fraction in columns if not fraction]
    row = f"hash({', '.join(f'{name}::VARCHAR' for name in exact)})" if exact else "0::UBIGINT"
    parts = ["count(*)", "sum(h::HUGEINT)"]
    for name, fraction in columns:
        if fraction:
            value = f'CASE WHEN isfinite("{name}") THEN "{name}"::DOUBLE END'  # DuckDB 2.0.1 finds no NaN with isnan() in a file with statistics.
            parts += [f"count({value})", f"sum({value})", f"sum({value} * (h % 1021))"]
    found = con.execute(f"SELECT {', '.join(parts)} FROM (SELECT *, {row} AS h FROM {source})").fetchone()
    assert found is not None
    return list(found)


def difference(con: duckdb.DuckDBPyConnection, query: Query, answer: str, empty_sum_is_zero: bool = False) -> str | None:
    """What is wrong with an answer, or None. The tables of the data set are views of `con`."""
    sql = re.sub(r"\bsum\((\w+)\)", r"coalesce(sum(\1), 0)", query.sql) if empty_sum_is_zero else query.sql
    expected = con.execute(f"DESCRIBE {sql}").fetchall()
    actual = con.execute(f"DESCRIBE SELECT * FROM {answer}").fetchall()
    if len(expected) != len(actual):
        return f"{len(actual)} columns, not {len(expected)}"
    fractions = [kind in FRACTIONS for _, kind, *_ in expected]
    for (name, kind, *_), (_, theirs, *_), fraction in zip(expected, actual, fractions):
        if fraction != (theirs in FRACTIONS) or (kind == "VARCHAR") != (theirs == "VARCHAR"):
            return f"column {name} is {theirs}, not {kind}"
    ours = fingerprint(con, f"({sql})", [(name, f) for (name, *_), f in zip(expected, fractions)])
    theirs = fingerprint(con, answer, [(name, f) for (name, *_), f in zip(actual, fractions)])
    if ours[0] != theirs[0]:
        return f"{theirs[0]} rows, not {ours[0]}"
    if ours[1] != theirs[1]:
        return "other keys, integers or texts"
    for a, b in zip(ours[2:], theirs[2:]):
        same = a == b if a is None or b is None or isinstance(a, int) else math.isclose(a, b, rel_tol=TOLERANCE, abs_tol=TOLERANCE)
        if not same:
            return f"other fractions: {b}, not {a}"
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--answers", type=Path, required=True)
    parser.add_argument("--queries")
    parser.add_argument("--empty-sum-is-zero", action="store_true")
    parser.add_argument("--threads", type=int, default=8)
    args = parser.parse_args()
    dataset = json.loads((args.data_dir / "manifest.json").read_text())["dataset"]
    wrong = 0
    with duckdb.connect(":memory:", config={"threads": str(args.threads)}) as con:
        for table in ALL_DATA_SETS[dataset].tables:
            con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{args.data_dir / table}.parquet')")
        for query in chosen_queries(dataset, args.queries):
            path = args.answers / f"{query.id}.parquet"
            problem = difference(con, query, f"read_parquet('{path}')", args.empty_sum_is_zero) if path.exists() else "no answer"
            wrong += problem is not None
            print(f"{query.id:>4} {problem or 'right'}", flush=True)
    raise SystemExit(1 if wrong else 0)


if __name__ == "__main__":
    main()
