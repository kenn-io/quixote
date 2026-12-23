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

DuckDB and PyArrow are used strictly to generate input data, golden answers, and
Arrow-materialized reference timings. For a larger dataset, use e.g. --scale 10
--memory-limit 16GB. Allow disk space under output_dir for DuckDB spill files
as well as the finished dataset.
"""
from __future__ import annotations

import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import statistics
import sys
import tempfile
import time
import warnings

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.tpch.spec import TPCH_SPECS, TPCH_TABLES

# As in bench_duckdb.py. The warning is about one extra copy of the result.
warnings.filterwarnings("ignore", message="Arrow output on a DB-API result")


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


def generate_dataset(
    output_dir: Path,
    scale: Decimal,
    *,
    threads: int = 4,
    memory_limit: str | None = None,
    timing_runs: int = 3,
    force: bool = False,
) -> dict:
    import duckdb

    output_dir = output_dir.resolve()
    manifest_path = output_dir / "manifest.json"
    if manifest_path.exists() and not force:
        raise FileExistsError(f"{manifest_path} already exists; pass --force to regenerate")

    tables_dir = output_dir / "tables"
    golden_dir = output_dir / "golden"
    tables_dir.mkdir(parents=True, exist_ok=True)
    golden_dir.mkdir(parents=True, exist_ok=True)

    row_group_size = 8192 if scale <= Decimal("0.01") else 65536
    table_info: dict[str, dict] = {}
    query_info: dict[str, dict] = {}

    with tempfile.TemporaryDirectory(prefix="tpch-duckdb-", dir=output_dir) as scratch:
        config = _duckdb_config(scratch, threads, memory_limit)
        with duckdb.connect(":memory:", config=config) as con:
            con.install_extension("tpch")
            con.load_extension("tpch")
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
                # Warmup + write golden output
                pq_con.execute(
                    f"COPY ({sql.strip().rstrip(';')}) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                    [str(golden_file)],
                )
                # Timed reference runs on the Parquet views (Arrow table materialization
                # matches Quixote's pa.table(query.collect()) boundary). Here and in
                # retime_dataset, con.sql() would plan the query twice inside the timer.
                samples_ms: list[float] = []
                for _ in range(timing_runs):
                    t0 = time.perf_counter()
                    result = pq_con.execute(sql).to_arrow_table()
                    samples_ms.append((time.perf_counter() - t0) * 1000.0)
                    del result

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
                    "duckdb_median_ms": round(statistics.median(samples_ms), 3),
                    "duckdb_min_ms": round(min(samples_ms), 3),
                    "duckdb_samples_ms": [round(s, 3) for s in samples_ms],
                }

    manifest = {
        "scale": str(scale),
        "row_group_size": row_group_size,
        "threads": threads,
        "duckdb_memory_limit": memory_limit,
        "duckdb_package": duckdb.__version__,
        "duckdb_engine": duckdb_engine,
        "tables": table_info,
        "queries": query_info,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def retime_dataset(
    output_dir: Path,
    *,
    threads: int = 4,
    memory_limit: str | None = None,
    timing_runs: int = 3,
) -> dict:
    """Re-measure DuckDB timings on an existing dataset without rewriting Parquet files."""
    if threads <= 0:
        raise ValueError("threads must be positive")
    if timing_runs <= 0:
        raise ValueError("timing_runs must be positive")

    output_dir = output_dir.resolve()
    manifest_path = output_dir / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"missing manifest: {manifest_path}")
    manifest = json.loads(manifest_path.read_text())

    tables_info = manifest.get("tables", {})
    table_paths: dict[str, Path] = {}
    for table in TPCH_TABLES:
        info = tables_info.get(table)
        if not info:
            raise ValueError(f"manifest missing table entry: {table}")
        table_path = (output_dir / info["file"]).resolve()
        try:
            table_path.relative_to(output_dir)
        except ValueError as exc:
            raise ValueError(f"table path escapes dataset dir: {info['file']}") from exc
        if not table_path.exists():
            raise FileNotFoundError(f"missing table file: {table_path}")
        actual_sha = sha256_file(table_path)
        if actual_sha != info["sha256"]:
            raise ValueError(f"corrupt table {table}")
        table_paths[table] = table_path

    queries_info = manifest.get("queries", {})
    for qid in sorted(TPCH_SPECS):
        qname = f"Q{qid:02d}"
        if qname not in queries_info:
            raise ValueError(f"manifest missing query entry: {qname}")

    import duckdb

    with tempfile.TemporaryDirectory(prefix="tpch-duckdb-", dir=output_dir) as scratch:
        config = _duckdb_config(scratch, threads, memory_limit)
        with duckdb.connect(":memory:", config=config) as con:
            con.install_extension("tpch")
            con.load_extension("tpch")
            queries = dict(
                con.execute("SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr").fetchall()
            )
            duckdb_engine = con.execute("SELECT * FROM pragma_version()").fetchall()

        with duckdb.connect(":memory:", config=config) as pq_con:
            for table in TPCH_TABLES:
                parquet_lit = _sql_string_literal(table_paths[table].as_posix())
                pq_con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet({parquet_lit})")

            for qid in sorted(TPCH_SPECS):
                qname = f"Q{qid:02d}"
                entry = queries_info[qname]
                sql = queries[qid]
                warm_tbl = pq_con.sql(sql).to_arrow_table()
                expected_rows = entry.get("rows")
                if expected_rows is not None and warm_tbl.num_rows != expected_rows:
                    raise ValueError(
                        f"{qname}: DuckDB {duckdb.__version__} returned {warm_tbl.num_rows} rows, "
                        f"expected {expected_rows}"
                    )
                samples_ms: list[float] = []
                for _ in range(timing_runs):
                    t0 = time.perf_counter()
                    result = pq_con.execute(sql).to_arrow_table()
                    samples_ms.append((time.perf_counter() - t0) * 1000.0)
                    del result
                entry["duckdb_median_ms"] = round(statistics.median(samples_ms), 3)
                entry["duckdb_min_ms"] = round(min(samples_ms), 3)
                entry["duckdb_samples_ms"] = [round(s, 3) for s in samples_ms]

    manifest["threads"] = threads
    manifest["duckdb_memory_limit"] = memory_limit
    manifest["duckdb_package"] = duckdb.__version__
    manifest["duckdb_engine"] = duckdb_engine
    tmp_path = manifest_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(manifest, indent=2) + "\n")
    tmp_path.replace(manifest_path)
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_dir", type=Path)
    parser.add_argument("--scale", type=Decimal, default=Decimal("0.01"))
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory-limit", help="DuckDB memory limit for generation and reference runs, e.g. 16GB")
    parser.add_argument("--timing-runs", type=int, default=3)
    parser.add_argument("--force", action="store_true")
    parser.add_argument(
        "--retime",
        action="store_true",
        help="Re-measure DuckDB timings on existing Parquet tables without regenerating data",
    )
    args = parser.parse_args()
    if args.retime:
        if args.force:
            parser.error("--retime cannot be combined with --force")
        manifest = retime_dataset(
            args.output_dir,
            threads=args.threads,
            memory_limit=args.memory_limit,
            timing_runs=args.timing_runs,
        )
        total_ms = sum(q["duckdb_median_ms"] for q in manifest["queries"].values())
        print(
            f"Retimed TPC-H SF={manifest['scale']} with DuckDB {manifest['duckdb_package']} "
            f"({manifest['threads']} threads, total={total_ms:.2f} ms) in {args.output_dir}"
        )
        return
    if not args.scale.is_finite() or args.scale <= 0:
        parser.error("scale must be positive and finite")
    manifest = generate_dataset(
        args.output_dir,
        args.scale,
        threads=args.threads,
        memory_limit=args.memory_limit,
        timing_runs=args.timing_runs,
        force=args.force,
    )
    print(
        f"Generated TPC-H SF={manifest['scale']} in {args.output_dir} "
        f"(lineitem={manifest['tables']['lineitem']['rows']} rows, 22 golden outputs)"
    )


if __name__ == "__main__":
    main()
