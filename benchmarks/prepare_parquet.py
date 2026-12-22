# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==2.1.0.dev2612211253", "pyarrow==26.0.0"]
# ///
"""Rewrite a prepared TPC-H or ClickBench dataset with DuckDB's Parquet writer.

    uv run --no-project benchmarks/prepare_parquet.py \\
        --data-dir build/tpch-data/sf100 --out-dir build/tpch-data/sf100-v2

The new directory is a complete dataset: every benchmark runner accepts it as
--data-dir. Rows keep their order, pages stay Zstd and row groups keep the
dataset's configured size. (Some groups of a generated TPC-H table are up to 3%
larger, and DuckDB can place those boundaries differently.) V2 replaces PLAIN with delta or BYTE_STREAM_SPLIT encodings
in columns that do not fit a dictionary. Use --parquet-version V1 for a control
from the same writer, which differs from V2 only in its encodings. The original
ClickBench files come from PyArrow, with other page sizes and dictionary limits
and with optional columns. DuckDB writes a column without nulls as required.

The writer is a DuckDB 2.1 prerelease. DuckDB 2.0 can pack INT32 deltas in 33
bits, which the Parquet format forbids. PyArrow refuses those pages, so the
check that every value survived also rejects such files.
"""
from __future__ import annotations

import argparse
from bisect import bisect_left, bisect_right
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import hashlib
from itertools import accumulate, pairwise
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory

import duckdb
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.prepare_vortex import _check_parquet, _inputs, _sha256


def _literal(path: Path) -> str:
    return "'" + path.as_posix().replace("'", "''") + "'"


def _row_group_starts(path: Path) -> list[int]:
    metadata = pq.read_metadata(path)
    return list(accumulate((metadata.row_group(g).num_rows for g in range(metadata.num_row_groups)), initial=0))


def _check_row_group(source: Path, old_starts: list[int], target: Path, group: int, start: int, stop: int) -> None:
    """Compare one rewritten row group with the same rows of the source."""
    first, last = bisect_right(old_starts, start) - 1, bisect_left(old_starts, stop)
    with pq.ParquetFile(source) as before, pq.ParquetFile(target) as after:
        old = before.read_row_groups(range(first, last), use_threads=False)
        new = after.read_row_group(group, use_threads=False)
    old = old.slice(start - old_starts[first], stop - start)
    # DuckDB writes a column without nulls as required, so compare types and values.
    if old.column_names != new.column_names or any(
        a.type != b.type or not a.equals(b) for a, b in zip(old.columns, new.columns)
    ):
        raise ValueError(f"values changed rewriting rows {start}-{stop} of {source.name}")


def _column_chunks(path: Path) -> dict[str, tuple[set[str], int]]:
    """Encodings and compressed bytes of each column, as the footer records them."""
    encodings, sizes = defaultdict(set), defaultdict(int)
    with pq.ParquetFile(path) as parquet:
        metadata = parquet.metadata
    for g in range(metadata.num_row_groups):
        group = metadata.row_group(g)
        for c in range(group.num_columns):
            chunk = group.column(c)
            encodings[chunk.path_in_schema].update(chunk.encodings)
            sizes[chunk.path_in_schema] += chunk.total_compressed_size
    return {name: (encodings[name], sizes[name]) for name in encodings}


def _layout(tables: Path, paths: list[Path]) -> dict[str, dict]:
    """Merge the footers of each table's files."""
    layout: dict[str, dict] = {}
    for path in paths:
        relative = path.relative_to(tables)
        table = relative.parts[0] if len(relative.parts) > 1 else relative.stem
        columns = layout.setdefault(table, {})
        for name, (encodings, size) in _column_chunks(path).items():
            column = columns.setdefault(name, {"encodings": [], "bytes": 0})
            column["encodings"] = sorted(encodings.union(column["encodings"]))
            column["bytes"] += size
    return layout


def rewrite(data_dir: Path, out_dir: Path, *, version: str = "V2", threads: int = 8,
            memory_limit: str | None = None) -> dict:
    if version not in ("V1", "V2"):
        raise ValueError("Parquet version must be V1 or V2")
    data_dir, out_dir = data_dir.resolve(), out_dir.resolve()
    if out_dir.exists():
        raise FileExistsError(f"{out_dir} already exists")
    if out_dir.is_relative_to(data_dir):
        raise ValueError("the output directory must be outside the dataset")
    raw = (data_dir / "manifest.json").read_bytes()
    manifest = json.loads(raw)
    size = manifest["row_group_size"]
    if type(size) is not int or size < 1:
        raise ValueError("row_group_size must be a positive integer")
    sources = _check_parquet(data_dir, _inputs(data_dir))
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".prepare-parquet-", dir=out_dir.parent) as scratch:
        stage = Path(scratch) / "dataset"
        targets = [stage / p.relative_to(data_dir) for p in sources]
        config = {"threads": str(threads), "temp_directory": str(Path(scratch) / "spill")}
        if memory_limit:
            config["memory_limit"] = memory_limit
        with duckdb.connect(":memory:", config=config) as con, \
                ThreadPoolExecutor(max_workers=threads) as pool:

            def write(source: Path, target: Path) -> None:
                target.parent.mkdir(parents=True, exist_ok=True)
                with con.cursor() as cursor:
                    cursor.execute(
                        f"COPY (SELECT * FROM read_parquet({_literal(source)})) TO {_literal(target)} "
                        f"(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE {size}, "
                        f"PARQUET_VERSION {version})")

            list(pool.map(write, sources, targets))
            checks = []
            for source, target in zip(sources, targets):
                old, new = _row_group_starts(source), _row_group_starts(target)
                sizes = [stop - start for start, stop in pairwise(new)]
                largest = max(stop - start for start, stop in pairwise(old))
                if new[-1] != old[-1] or max(sizes) > largest or min(sizes[:-1], default=size) < size:
                    raise ValueError(f"unexpected row groups rewriting {source.name}")
                checks += [pool.submit(_check_row_group, source, old, target, g, start, stop)
                           for g, (start, stop) in enumerate(pairwise(new))]
            for check in checks:
                check.result()
            hashes = dict(zip((p.relative_to(stage).as_posix() for p in targets), pool.map(_sha256, targets)))

        tables = manifest["tables"]
        for item in tables["hits"]["files"] if "hits" in tables else tables.values():
            item["sha256"] = hashes[item["file"]]
            if "bytes" in item:
                item["bytes"] = (stage / item["file"]).stat().st_size
        if "compression" in manifest:
            manifest["compression"] = "zstd"
        # Reference timings were measured on the original files.
        for query in manifest["queries"].values():
            for key in [k for k in query if k.startswith("duckdb_")]:
                del query[key]
        before, after = _layout(data_dir / "tables", sources), _layout(stage / "tables", targets)
        manifest["rewrite"] = {
            "source_manifest_sha256": hashlib.sha256(raw).hexdigest(),
            "writer": f"duckdb {duckdb.__version__}",
            "parquet_version": version,
            "columns": {table: {name: {"before": before[table][name], "after": column}
                                for name, column in columns.items()}
                        for table, columns in after.items()},
        }
        shutil.copytree(data_dir / "golden", stage / "golden")
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        stage.rename(out_dir)
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True, help="Prepared dataset to read; never modified")
    parser.add_argument("--out-dir", type=Path, required=True, help="New dataset directory; must not exist")
    parser.add_argument("--parquet-version", choices=("V1", "V2"), default="V2")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--memory-limit", help="DuckDB memory limit, e.g. 64GB")
    args = parser.parse_args()
    manifest = rewrite(args.data_dir, args.out_dir, version=args.parquet_version, threads=args.threads,
                       memory_limit=args.memory_limit)
    for table, columns in manifest["rewrite"]["columns"].items():
        for name, column in columns.items():
            old, new = column["before"], column["after"]
            print(f"{table}.{name}: {'/'.join(old['encodings'])} {old['bytes']:,} B -> "
                  f"{'/'.join(new['encodings'])} {new['bytes']:,} B")
    print(f"Wrote {args.out_dir}")


if __name__ == "__main__":
    main()
