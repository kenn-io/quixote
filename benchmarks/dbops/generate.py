# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "numpy==2.5.5",
#   "pyarrow==26.0.0",
# ]
# ///
"""Generate the tables for the grouping and join questions of spec.py as Parquet files.

Usage:
  uv run --no-project benchmarks/dbops/generate.py --out-dir /dev/shm/dbops \\
    --rows 1e7 [--only grouping-1e7-k100,join-1e7] [--threads 8]

Every value follows from its column and its row number alone, so the same call gives the
same rows everywhere, with any number of threads and any version of numpy.
"""
from __future__ import annotations

import argparse
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import sys
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.dbops.spec import ALL_DATA_SETS, GROUPING, DataSet, data_sets

SEED = 20261227
BLOCK = 1 << 20  # Rows of a row group, and what one thread makes at a time.
FORMAT = 1  # Goes up with every change of the values.


def mix(x: np.ndarray) -> np.ndarray:
    """The last step of SplitMix64: spreads every bit of 64 over all the others."""
    x = (x ^ (x >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
    x = (x ^ (x >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
    return x ^ (x >> np.uint64(31))


class Column:
    """An endless column of random numbers, of which any part can be made on its own."""

    def __init__(self, *name: object) -> None:
        text = ":".join(map(str, (SEED, FORMAT, *name)))
        self.start = np.uint64(int.from_bytes(hashlib.sha256(text.encode()).digest()[:8], "little"))

    def bits(self, begin: int, count: int) -> np.ndarray:
        rows = np.arange(begin + 1, begin + count + 1, dtype=np.uint64)
        with np.errstate(over="ignore"):
            return mix(self.start + rows * np.uint64(0x9E3779B97F4A7C15))

    def integers(self, begin: int, count: int, largest: int) -> np.ndarray:
        """From 1 to `largest`, all equally likely but for less than one in a billion."""
        return ((self.bits(begin, count) >> np.uint64(32)) * np.uint64(largest) >> np.uint64(32)).astype(np.int32) + 1

    def fractions(self, begin: int, count: int) -> np.ndarray:
        return (self.bits(begin, count) >> np.uint64(11)) * 2.0**-53

    def order(self, count: int) -> np.ndarray:
        return np.argsort(self.bits(0, count), kind="stable")


def texts(numbers: np.ndarray, digits: int = 0) -> pa.Array:
    """`id` and the number, with zeros in front up to `digits`."""
    plain = pa.array(numbers).cast(pa.string())
    return pc.binary_join_element_wise("id", pc.utf8_lpad(plain, digits, "0") if digits else plain, "")


def masked(values: pa.Array | np.ndarray, missing: np.ndarray | None) -> pa.Array:
    array = values if isinstance(values, pa.Array) else pa.array(values)
    return array if missing is None else pc.if_else(pa.array(missing), None, array)


def grouping_columns(data: DataSet) -> dict[str, int]:
    many = data.rows // data.keys
    return {"id1": data.keys, "id2": data.keys, "id3": many, "id4": data.keys, "id5": data.keys, "id6": many}


def grouping_block(data: DataSet, hidden: dict[str, np.ndarray], begin: int, count: int) -> dict[str, np.ndarray]:
    """The numbers of some rows. A key that is NULL is 0."""
    out = {}
    for name, largest in grouping_columns(data).items():
        keys = Column(data.task, name).integers(begin, count, largest)
        if name in hidden:
            keys[hidden[name][keys]] = 0
        out[name] = keys
    out["v1"] = Column(data.task, "v1").integers(begin, count, 5)
    out["v2"] = Column(data.task, "v2").integers(begin, count, 15)
    out["v3"] = np.round(Column(data.task, "v3").fractions(begin, count) * 100, 6)
    if data.nulls:
        for name in ("v1", "v2", "v3"):
            out[f"{name} missing"] = Column(data.task, name, "missing").fractions(begin, count) < data.nulls / 100
    return out


def grouping_table(columns: dict[str, np.ndarray], nulls: bool) -> pa.Table:
    out = {}
    for name, digits in (("id1", 3), ("id2", 3), ("id3", 10), ("id4", 0), ("id5", 0), ("id6", 0)):
        keys = columns[name]
        out[name] = masked(texts(keys, digits) if digits else keys, keys == 0 if nulls else None)
    for name in ("v1", "v2", "v3"):
        out[name] = masked(columns[name], columns.get(f"{name} missing"))
    return pa.table(out)


def write_grouping(data: DataSet, path: Path, pool: ThreadPoolExecutor, threads: int) -> None:
    hidden = {}
    if data.nulls:  # As in the original, NULL replaces some of the keys everywhere, not some of the rows.
        for name, largest in grouping_columns(data).items():
            chosen = np.zeros(largest + 1, dtype=bool)
            chosen[Column(data.task, name, "hidden").order(largest)[:largest * data.nulls // 100] + 1] = True
            hidden[name] = chosen
    order = None
    if data.ordered:
        parts = list(pool.map(lambda block: grouping_block(data, hidden, *block), blocks_of(data.rows)))
        whole = {name: np.concatenate([part[name] for part in parts]) for name in parts[0]}
        order = np.lexsort([whole[f"id{i}"] for i in range(6, 0, -1)])

    def make(block: tuple[int, int]) -> pa.Table:
        begin, count = block
        if order is None:
            return grouping_table(grouping_block(data, hidden, begin, count), bool(data.nulls))
        rows = order[begin:begin + count]
        return grouping_table({name: values[rows] for name, values in whole.items()}, bool(data.nulls))

    write(path, pool, threads, make, data.rows)


def join_keys(data: DataSet) -> dict[str, tuple[np.ndarray, np.ndarray]]:
    """For each other table the keys that x has, and those of the table: nine of ten are the same.

    The numbers from 1 to 1.1 times the rows of the table are in a random order. The first 90 %
    go to both sides, the next 10 % only to x and the last 10 % only to the table.
    """
    found = {}
    for name, count in join_sizes(data).items():
        keys = (Column(data.task, name, "keys").order(count * 11 // 10) + 1).astype(np.int32)
        shared = count * 9 // 10
        found[name] = keys[:count], np.concatenate([keys[:shared], keys[count:]])
    return found


def join_sizes(data: DataSet) -> dict[str, int]:
    return {"small": max(10, data.rows // 1_000_000), "medium": max(10, data.rows // 1_000), "big": data.rows}


def join_blocks(columns: dict[str, np.ndarray], value: str, column: Column, missing: dict[str, Column], nulls: int):
    """What makes one block of a table: integer keys, the same keys as texts, and a random value."""
    def make(block: tuple[int, int]) -> pa.Table:
        begin, count = block
        out, as_text = {}, {}
        for name, values in columns.items():
            part = values[begin:begin + count]
            hidden = missing[name].fractions(begin, count) < nulls / 100 if name in missing else None
            out[name] = masked(part, hidden)
            as_text[f"id{int(name[2]) + 3}"] = masked(texts(part), hidden)
        return pa.table({**out, **as_text, value: np.round(column.fractions(begin, count) * 100, 6)})
    return make


def write_join(data: DataSet, folder: Path, pool: ThreadPoolExecutor, threads: int) -> None:
    keys = join_keys(data)
    x = {}
    for number, (name, count) in enumerate(join_sizes(data).items(), 1):
        used = keys[name][0]
        # Each key of the big table is in x once, in an order of its own. The others repeat at random.
        place = (Column(data.task, "x", name).order(count) if count == data.rows
                 else Column(data.task, "x", name).integers(0, data.rows, count) - 1)
        x[f"id{number}"] = used[place]
    if data.ordered:
        order = np.lexsort([x["id3"], x["id2"], x["id1"]])
        x = {name: values[order] for name, values in x.items()}
    # Only x has NULLs, each key of a row on its own.
    missing = {name: Column(data.task, "x", name, "missing") for name in x} if data.nulls else {}
    write(folder / "x.parquet", pool, threads,
          join_blocks(x, "v1", Column(data.task, "x", "v1"), missing, data.nulls), data.rows)
    for number, (name, count) in enumerate(join_sizes(data).items(), 1):
        columns = {}
        for other, their in enumerate(list(keys)[:number], 1):
            own = keys[their][1]
            columns[f"id{other}"] = own if other == number else own[
                Column(data.task, name, their).integers(0, count, len(own)) - 1]
        if data.ordered:
            order = np.argsort(columns[f"id{number}"], kind="stable")
            columns = {key: values[order] for key, values in columns.items()}
        write(folder / f"{name}.parquet", pool, threads,
              join_blocks(columns, "v2", Column(data.task, name, "v2"), {}, 0), count)


def blocks_of(rows: int) -> list[tuple[int, int]]:
    return [(begin, min(BLOCK, rows - begin)) for begin in range(0, rows, BLOCK)]


def write(path: Path, pool: ThreadPoolExecutor, threads: int, make: Callable[[tuple[int, int]], pa.Table], rows: int) -> None:
    """Makes the blocks at the same time and writes them in order, with few of them in memory."""
    blocks, writer = blocks_of(rows), None
    try:
        for start in range(0, len(blocks), 2 * threads):
            for table in pool.map(make, blocks[start:start + 2 * threads]):
                writer = writer or pq.ParquetWriter(path, table.schema, compression="zstd")
                writer.write_table(table, row_group_size=BLOCK)
    finally:
        if writer:
            writer.close()


def generate(data: DataSet, out_dir: Path, threads: int) -> None:
    folder = out_dir / data.name
    manifest = folder / "manifest.json"
    if manifest.exists() and json.loads(manifest.read_text())["format"] == FORMAT:
        print(f"{data.name}: there already")
        return
    folder.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(threads) as pool:
        if data.task == GROUPING:
            write_grouping(data, folder / "g.parquet", pool, threads)
        else:
            write_join(data, folder, pool, threads)
    files: dict[str, dict[str, Any]] = {}
    for name in data.tables:
        path = folder / f"{name}.parquet"
        with path.open("rb") as file:
            files[name] = {"file": path.name, "rows": pq.read_metadata(path).num_rows, "bytes": path.stat().st_size,
                           "sha256": hashlib.file_digest(file, "sha256").hexdigest()}
    manifest.write_text(json.dumps({"dataset": data.name, "format": FORMAT, "seed": SEED, "tables": files}, indent=2))
    print(f"{data.name}: {sum(f['bytes'] for f in files.values()) / 1e6:.0f} MB")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out-dir", type=Path, required=True, help="A folder in memory, such as /dev/shm/dbops")
    parser.add_argument("--rows", type=lambda text: int(float(text)), default=10_000_000)
    parser.add_argument("--only", help="Comma-separated names, for example grouping-1e7-k100,join-1e7")
    parser.add_argument("--threads", type=int, default=8)
    args = parser.parse_args()
    chosen = [ALL_DATA_SETS[name] for name in args.only.split(",")] if args.only else data_sets(args.rows)
    for data in chosen:
        generate(data, args.out_dir, args.threads)


if __name__ == "__main__":
    main()
