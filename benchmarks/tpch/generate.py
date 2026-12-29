# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "duckdb==2.0.1",
#   "pyarrow==26.0.0",
# ]
# ///
"""Generate DuckDB TPC-H Parquet tables and golden Q01-Q22 reference outputs.

Usage:
  uv run --no-project --with duckdb==2.0.1 --with pyarrow==26.0.0 \\
    python benchmarks/tpch/generate.py build/tpch-data/sf0.01 --scale 0.01

This script only writes data and reference answers. To time DuckDB, run suite.py.
For a larger dataset, use e.g. --scale 10 --memory-limit 16GB. Allow disk space
under output_dir for DuckDB spill files as well as the finished dataset.
"""
from __future__ import annotations

import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys
import tempfile

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.tpch.spec import TPCH_SPECS, TPCH_TABLES


def sha256_file(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _sql_string_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _duckdb_config(scratch: str, threads: int, memory_limit: str | None) -> dict[str, str]:
    config = {
        "extension_directory": str(Path(scratch) / "extensions"),
        "temp_directory": str(Path(scratch) / "spill"),
        "autoload_known_extensions": "false",
        "autoinstall_known_extensions": "false",
        "threads": str(threads),
    }
    if memory_limit is not None:
        config["memory_limit"] = memory_limit
    return config


def write_tables_and_answers(output_dir: Path, scale: Decimal, config: dict[str, str], load_extension) -> dict:
    """Write the tables and DuckDB's answers to Q01-Q22 as Parquet, and return what a manifest says about them."""
    import duckdb

    tables_dir = output_dir / "tables"
    golden_dir = output_dir / "golden"
    tables_dir.mkdir(parents=True, exist_ok=True)
    golden_dir.mkdir(parents=True, exist_ok=True)

    row_group_size = 8192 if scale <= Decimal("0.01") else 65536
    table_info: dict[str, dict] = {}
    query_info: dict[str, dict] = {}

    with duckdb.connect(":memory:", config=config) as con:
        load_extension(con)
        con.execute("CALL dbgen(sf=?)", [float(scale)])

        for table in TPCH_TABLES:
            out_file = tables_dir / f"{table}.parquet"
            con.execute(
                f"COPY {table} TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE {row_group_size})",
                [str(out_file)],
            )
            rows = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            schema = [[r[0], r[1]] for r in con.execute(f"DESCRIBE {table}").fetchall()]
            table_info[table] = {
                "file": f"tables/{table}.parquet",
                "rows": rows,
                "bytes": out_file.stat().st_size,
                "sha256": sha256_file(out_file),
                "schema": schema,
            }

        queries = dict(
            con.execute("SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr").fetchall()
        )
        duckdb_engine = con.execute("SELECT * FROM pragma_version()").fetchall()

    # Execute every golden query directly over the written Parquet files so DuckDB
    # sees the exact same inputs and Parquet encodings as Quixote.
    with duckdb.connect(":memory:", config=config) as pq_con:
        for table in TPCH_TABLES:
            parquet_lit = _sql_string_literal((tables_dir / f"{table}.parquet").as_posix())
            pq_con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet({parquet_lit})")

        for qid in sorted(TPCH_SPECS):
            sql = queries[qid]
            golden_file = golden_dir / f"q{qid:02d}.parquet"
            pq_con.execute(
                f"COPY ({sql.strip().rstrip(';')}) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                [str(golden_file)],
            )
            golden_lit = _sql_string_literal(golden_file.as_posix())
            rel = pq_con.sql(f"SELECT * FROM read_parquet({golden_lit})")
            rows = pq_con.execute(
                f"SELECT count(*) FROM read_parquet({golden_lit})"
            ).fetchone()[0]
            schema = [[col, str(t)] for col, t in zip(rel.columns, rel.types)]
            query_info[f"Q{qid:02d}"] = {
                "query_id": qid,
                "file": f"golden/q{qid:02d}.parquet",
                "rows": rows,
                "bytes": golden_file.stat().st_size,
                "sha256": sha256_file(golden_file),
                "schema": schema,
            }

    return {
        "scale": str(scale),
        "row_group_size": row_group_size,
        "duckdb_package": duckdb.__version__,
        "duckdb_engine": duckdb_engine,
        "tables": table_info,
        "queries": query_info,
    }


def _install_extension(con) -> None:
    con.install_extension("tpch")
    con.load_extension("tpch")


def generate_dataset(
    output_dir: Path,
    scale: Decimal,
    *,
    threads: int = 4,
    memory_limit: str | None = None,
    force: bool = False,
) -> dict:
    output_dir = output_dir.resolve()
    manifest_path = output_dir / "manifest.json"
    if manifest_path.exists() and not force:
        raise FileExistsError(f"{manifest_path} already exists; pass --force to regenerate")

    output_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="tpch-duckdb-", dir=output_dir) as scratch:
        info = write_tables_and_answers(output_dir, scale, _duckdb_config(scratch, threads, memory_limit), _install_extension)
    # The keys in the order that readers of the file know.
    manifest = {"scale": info.pop("scale"), "row_group_size": info.pop("row_group_size"), "threads": threads,
                "duckdb_memory_limit": memory_limit, **info}
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_dir", type=Path)
    parser.add_argument("--scale", type=Decimal, default=Decimal("0.01"))
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory-limit", help="DuckDB memory limit for generation and reference runs, e.g. 16GB")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    if not args.scale.is_finite() or args.scale <= 0:
        parser.error("scale must be positive and finite")
    manifest = generate_dataset(
        args.output_dir,
        args.scale,
        threads=args.threads,
        memory_limit=args.memory_limit,
        force=args.force,
    )
    print(
        f"Generated TPC-H SF={manifest['scale']} in {args.output_dir} "
        f"(lineitem={manifest['tables']['lineitem']['rows']} rows, 22 golden outputs)"
    )


if __name__ == "__main__":
    main()
