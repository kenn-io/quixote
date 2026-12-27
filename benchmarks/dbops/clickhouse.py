"""What chDB and ClickHouse's own client share for the questions of spec.py."""
from __future__ import annotations

from pathlib import Path

from benchmarks.dbops import harness
from benchmarks.dbops.spec import Query

# The exact functions of ClickHouse for what the SQL of the others means.
DIALECT = (("median(v3)", "quantileExactInclusive(0.5)(v3)"), ("stddev_samp(v3)", "stddevSamp(v3)"))
MEMORY, MERGE_TREE = "memory", "merge-tree"
FORGET = "DROP TABLE IF EXISTS answer SYNC"


def settings(threads: int) -> list[str]:
    return [f"SET {setting}" for setting in (f"max_threads = {threads}", f"max_insert_threads = {threads}", "join_use_nulls = 1")]


def load(table: str, path: Path, types: str, storage: str) -> str:
    columns = "*"
    if types == harness.OWN:
        casts = ", ".join(f"CAST({name}, 'LowCardinality(Nullable(String))') AS {name}" for name in harness.key_columns(table))
        columns = f"* REPLACE ({casts})"
    engine = "Memory" if storage == MEMORY else "MergeTree ORDER BY tuple()"
    return f"CREATE TABLE {table} ENGINE = {engine} AS SELECT {columns} FROM file('{path}', Parquet)"


def answer(query: Query) -> str:
    sql = query.sql
    for theirs, ours in DIALECT:
        sql = sql.replace(theirs, ours)
    return f"CREATE TABLE answer ENGINE = Memory AS {sql}"


def save(path: Path) -> str:
    return f"SELECT * FROM answer INTO OUTFILE '{path}' TRUNCATE FORMAT Parquet"
