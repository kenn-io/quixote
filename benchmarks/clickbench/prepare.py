# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "duckdb==2.0.1",
#   "pyarrow==26.0.0",
# ]
# ///
"""Prepare typed ClickBench Parquet files and DuckDB golden answers.

Supports two modes:
  1. Synthetic small fixture for tests and local smoke checks:
     uv run --no-project benchmarks/clickbench/prepare.py build/clickbench-data/synth \\
       --synthetic-rows 4000 --partitions 4

  2. Official 100-file partitioned ClickBench dataset (~100M rows, ~14 GB raw):
     uv run --no-project benchmarks/clickbench/prepare.py build/clickbench-data/partitioned \\
       --raw-dir path/to/clickbench-raw --threads 32

Raw ClickBench Athena-compatible Parquet stores string columns as binary,
EventDate as uint16 days since epoch, and EventTime/ClientEventTime/LocalEventTime
as int64 Unix seconds. Normalization converts those columns once into typed
UTF-8 string, date32, and timestamp[us] Zstd Parquet files so every engine runs
identical standard SQL without dialect casts.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import hashlib
import json
from pathlib import Path
import random
import re
import shutil
import sys
import tempfile
import urllib.request

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.clickbench.compare import _key_tuple, _keys_equal, _rows_from_table, _type_family

from benchmarks.clickbench.spec import (
    CLICKBENCH_COLUMNS,
    CLICKBENCH_SPECS,
    DATE_COLUMNS,
    TIMESTAMP_COLUMNS,
    query_sql,
)

PARTITIONED_URL = "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{i}.parquet"


def _sha256_file(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _arrow_type(name: str) -> pa.DataType:
    if name == "int16":
        return pa.int16()
    if name == "int32":
        return pa.int32()
    if name == "int64":
        return pa.int64()
    if name == "string":
        return pa.string()
    if name == "date32":
        return pa.date32()
    if name == "timestamp[us]":
        return pa.timestamp("us")
    raise ValueError(f"unsupported Arrow type {name}")


def _binary_to_utf8(col: pa.ChunkedArray) -> pa.ChunkedArray:
    try:
        return pc.cast(col, pa.string(), safe=True)
    except pa.ArrowInvalid:
        # Rare invalid UTF-8 bytes in raw web captures: replace malformed sequences
        # deterministically so every engine sees valid UTF-8 strings.
        fixed_chunks = [
            pa.array(
                [None if v is None else v.decode("utf-8", errors="replace") for v in chunk.to_pylist()],
                type=pa.string(),
            )
            for chunk in col.chunks
        ]
        return pa.chunked_array(fixed_chunks, type=pa.string())


def _normalize_file(src: Path, dst: Path, *, row_group_size: int, compression: str) -> tuple[str, int, str]:
    tbl = pq.read_table(src)
    cols = []
    fields = []
    for col_name, type_name in CLICKBENCH_COLUMNS:
        col = tbl[col_name]
        target_type = _arrow_type(type_name)
        if col_name in DATE_COLUMNS:
            if not pa.types.is_date32(col.type):
                col = pc.cast(pc.cast(col, pa.int32()), pa.date32())
        elif col_name in TIMESTAMP_COLUMNS:
            if not pa.types.is_timestamp(col.type):
                col = pc.cast(pc.cast(col, pa.timestamp("s")), pa.timestamp("us"))
            elif col.type != pa.timestamp("us"):
                col = pc.cast(col, pa.timestamp("us"))
        elif type_name == "string":
            if pa.types.is_binary(col.type) or pa.types.is_large_binary(col.type):
                col = _binary_to_utf8(col)
            elif col.type != pa.string():
                col = pc.cast(col, pa.string())
        elif col.type != target_type:
            col = pc.cast(col, target_type)
        cols.append(col)
        fields.append(pa.field(col_name, target_type, nullable=tbl.schema.field(col_name).nullable))

    out_tbl = pa.table(cols, schema=pa.schema(fields))
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_suffix(".parquet.tmp")
    pq.write_table(out_tbl, tmp, compression=compression, row_group_size=row_group_size)
    tmp.replace(dst)
    return dst.name, out_tbl.num_rows, _sha256_file(dst)


def _download_raw_partitioned(raw_dir: Path, workers: int) -> list[Path]:
    raw_dir.mkdir(parents=True, exist_ok=True)

    def fetch(i: int) -> Path:
        dst = raw_dir / f"hits_{i}.parquet"
        if dst.exists() and dst.stat().st_size > 0:
            return dst
        tmp = dst.with_suffix(".parquet.tmp")
        req = urllib.request.Request(
            PARTITIONED_URL.format(i=i),
            headers={"User-Agent": "quixote-clickbench/1.0"},
        )
        with urllib.request.urlopen(req, timeout=120) as resp:
            content_length = resp.headers.get("Content-Length")
            expected_bytes = int(content_length) if content_length and content_length.strip().isdigit() else None
            written = 0
            with tmp.open("wb") as out:
                while True:
                    chunk = resp.read(1024 * 1024)
                    if not chunk:
                        break
                    out.write(chunk)
                    written += len(chunk)
            if expected_bytes is not None and written != expected_bytes:
                tmp.unlink(missing_ok=True)
                raise OSError(
                    f"incomplete download for {dst.name}: got {written} bytes, expected {expected_bytes}"
                )
            if written == 0:
                tmp.unlink(missing_ok=True)
                raise OSError(f"empty download for {dst.name}")
        tmp.replace(dst)
        return dst

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(fetch, range(100)))


def _generate_synthetic_partition(
    seed: int, n_rows: int, start_id: int, dst: Path, *, row_group_size: int, compression: str
) -> tuple[str, int, str]:
    rng = random.Random(seed)
    base_date = dt.date(2013, 7, 1)
    base_ts = dt.datetime(2013, 7, 14, 0, 0, 0)

    watch_ids = [start_id + i for i in range(n_rows)]
    user_ids = [
        435090932899640449 if (start_id + i) % 997 == 0 else 10_000 + rng.randrange(120)
        for i in range(n_rows)
    ]
    event_dates = [base_date + dt.timedelta(days=rng.randrange(31)) for _ in range(n_rows)]
    event_times = [base_ts + dt.timedelta(seconds=rng.randrange(48 * 3600)) for _ in range(n_rows)]
    counter_ids = [62 if i % 2 == 0 else 100 + rng.randrange(15) for i in range(n_rows)]
    client_ips = [1_000_000 + rng.randrange(80) for _ in range(n_rows)]
    region_ids = [rng.randrange(30) for _ in range(n_rows)]
    adv_ids = [0 if i % 3 == 0 else rng.randrange(1, 8) for i in range(n_rows)]
    search_engines = [0 if i % 4 == 0 else rng.randrange(1, 6) for i in range(n_rows)]
    res_widths = [rng.choice((1024, 1280, 1366, 1920, 2560)) for _ in range(n_rows)]
    win_widths = [rng.choice((1000, 1200, 1280, 1440, 1900)) for _ in range(n_rows)]
    win_heights = [rng.choice((600, 720, 800, 900, 1020)) for _ in range(n_rows)]
    is_refresh = [0 if i % 5 != 0 else 1 for i in range(n_rows)]
    dont_count = [0 if i % 7 != 0 else 1 for i in range(n_rows)]
    is_link = [1 if i % 3 != 0 else 0 for i in range(n_rows)]
    is_download = [0 if i % 11 != 0 else 1 for i in range(n_rows)]
    trafic_src = [rng.choice((-1, 0, 1, 6)) for _ in range(n_rows)]
    mobile_phone = [rng.randrange(6) for _ in range(n_rows)]
    mobile_models = [
        "" if i % 3 == 0 else f"Model-{rng.randrange(18)}" for i in range(n_rows)
    ]
    phrases = [
        "" if i % 4 == 0 else rng.choice((
            "arrow engine", "parquet sql", "привет мир", "duckdb bench",
            f"search term {rng.randrange(25)}",
        ))
        for i in range(n_rows)
    ]
    urls = [
        f"https://www.google.com/search?q={rng.randrange(20)}"
        if i % 5 == 0
        else (
            f"https://news.example{rng.randrange(12)}.org/article/{rng.randrange(40)}"
            if i % 9 != 0
            else ""
        )
        for i in range(n_rows)
    ]
    titles = [
        f"Google News {rng.randrange(15)}"
        if i % 4 == 0
        else f"Article {rng.randrange(30)} — привет"
        for i in range(n_rows)
    ]
    referers = [
        "" if i % 4 == 0 else f"https://www.ref{rng.randrange(15)}.example.com/p/{rng.randrange(10)}"
        for i in range(n_rows)
    ]
    ref_hashes = [
        3594120000172545465 if i % 3 == 0 else 1000 + rng.randrange(50) for i in range(n_rows)
    ]
    url_hashes = [
        2868770270353813622 if i % 3 == 0 else 2000 + rng.randrange(50) for i in range(n_rows)
    ]

    overrides = {
        "WatchID": watch_ids,
        "Title": titles,
        "EventTime": event_times,
        "EventDate": event_dates,
        "CounterID": counter_ids,
        "ClientIP": client_ips,
        "RegionID": region_ids,
        "UserID": user_ids,
        "URL": urls,
        "Referer": referers,
        "IsRefresh": is_refresh,
        "ResolutionWidth": res_widths,
        "MobilePhone": mobile_phone,
        "MobilePhoneModel": mobile_models,
        "TraficSourceID": trafic_src,
        "SearchEngineID": search_engines,
        "SearchPhrase": phrases,
        "AdvEngineID": adv_ids,
        "WindowClientWidth": win_widths,
        "WindowClientHeight": win_heights,
        "ClientEventTime": event_times,
        "IsLink": is_link,
        "IsDownload": is_download,
        "DontCountHits": dont_count,
        "LocalEventTime": event_times,
        "RefererHash": ref_hashes,
        "URLHash": url_hashes,
    }

    cols = []
    fields = []
    for col_name, type_name in CLICKBENCH_COLUMNS:
        target_type = _arrow_type(type_name)
        if col_name in overrides:
            arr = pa.array(overrides[col_name], type=target_type)
        elif type_name == "string":
            arr = pa.array([""] * n_rows, type=target_type)
        elif type_name in ("int16", "int32", "int64"):
            arr = pa.array([0] * n_rows, type=target_type)
        else:
            raise ValueError(f"missing synthetic generator for {col_name} ({type_name})")
        cols.append(arr)
        fields.append(pa.field(col_name, target_type, nullable=False))

    tbl = pa.table(cols, schema=pa.schema(fields))
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_suffix(".parquet.tmp")
    pq.write_table(tbl, tmp, compression=compression, row_group_size=row_group_size)
    tmp.replace(dst)
    return dst.name, n_rows, _sha256_file(dst)


_LIMIT_OFFSET_RE = re.compile(r"\s+LIMIT\s+\d+(?:\s+OFFSET\s+\d+)?\s*$", re.IGNORECASE)


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _sql_literal(val: object, fam: str) -> str:
    if val is None:
        return "NULL"
    if fam == "int":
        return str(int(val))
    if fam == "decimal":
        return str(val)
    if fam == "float":
        return repr(float(val))
    if fam == "bool":
        return "TRUE" if val else "FALSE"
    if fam == "date":
        return f"DATE '{val.isoformat()}'"
    if fam == "timestamp":
        return f"TIMESTAMP '{val.isoformat(sep=' ')}'"
    text = str(val).replace("'", "''")
    return f"'{text}'"


def _boundary_condition(
    table: pa.Table,
    order_by: tuple[tuple[int, bool], ...],
    key_vals: tuple,
    families: list[str],
) -> str:
    clauses: list[str] = []
    for (col_idx, _desc), val in zip(order_by, key_vals):
        col = _quote_ident(table.column_names[col_idx])
        fam = families[col_idx]
        if val is None:
            clauses.append(f"{col} IS NULL")
        elif fam == "float":
            lit = _sql_literal(val, fam)
            clauses.append(f"ABS(CAST({col} AS DOUBLE) - {lit}) <= 1e-5 * GREATEST(1.0, ABS({lit}))")
        else:
            clauses.append(f"{col} IS NOT DISTINCT FROM {_sql_literal(val, fam)}")
    return " AND ".join(clauses)


def _generate_goldens(out_dir: Path, *, threads: int) -> dict[str, dict]:
    golden_dir = out_dir / "golden"
    golden_dir.mkdir(parents=True, exist_ok=True)
    glob_path = (out_dir / "tables" / "hits" / "*.parquet").as_posix().replace("'", "''")
    queries_meta: dict[str, dict] = {}
    with tempfile.TemporaryDirectory(prefix="clickbench-golden-") as scratch:
        with duckdb.connect(":memory:", config={"threads": str(threads), "temp_directory": scratch}) as con:
            con.execute(f"CREATE VIEW hits AS SELECT * FROM read_parquet('{glob_path}')")
            for qid in sorted(CLICKBENCH_SPECS):
                spec = CLICKBENCH_SPECS[qid]
                sql = query_sql(qid, byte_length_fn="STRLEN")
                tbl = con.sql(sql).to_arrow_table()
                gpath = golden_dir / f"q{qid:02d}.parquet"
                pq.write_table(tbl, gpath)
                meta: dict = {
                    "file": str(gpath.relative_to(out_dir)),
                    "rows": tbl.num_rows,
                    "sha256": _sha256_file(gpath),
                }
                if spec.order_by_unprojected and spec.limit is not None:
                    ref_sql = (
                        'WITH ranked AS ('
                        '  SELECT "EventTime", "SearchPhrase", '
                        '         ROW_NUMBER() OVER (ORDER BY "EventTime" ASC) AS __rn '
                        '  FROM hits WHERE "SearchPhrase" <> \'\''
                        '), cutoff AS ('
                        f'  SELECT MAX("EventTime") AS max_t FROM ranked WHERE __rn <= {spec.limit}'
                        ') '
                        'SELECT "EventTime", "SearchPhrase" '
                        'FROM ranked, cutoff '
                        'WHERE "EventTime" <= cutoff.max_t '
                        'ORDER BY "EventTime" ASC'
                    )
                    ref_path = golden_dir / f"q{qid:02d}_ref.parquet"
                    ref_esc = ref_path.as_posix().replace("'", "''")
                    con.execute(f"COPY ({ref_sql}) TO '{ref_esc}' (FORMAT PARQUET, COMPRESSION ZSTD)")
                    meta["reference"] = str(ref_path.relative_to(out_dir))
                    meta["reference_sha256"] = _sha256_file(ref_path)
                elif spec.order_by and spec.limit is not None:
                    first_split = False
                    last_split = False
                    if tbl.num_rows > 0 and (spec.offset > 0 or tbl.num_rows == spec.limit):
                        base_sql = _LIMIT_OFFSET_RE.sub("", sql)
                        probe = con.sql(f"{base_sql} LIMIT {spec.offset + spec.limit + 1}").to_arrow_table()
                        families = [_type_family(probe.schema.field(i).type) for i in range(probe.num_columns)]
                        probe_rows = _rows_from_table(probe, families)
                        if spec.offset > 0 and len(probe_rows) > spec.offset:
                            prev_k = _key_tuple(probe_rows[spec.offset - 1], spec.order_by)
                            first_k = _key_tuple(probe_rows[spec.offset], spec.order_by)
                            first_split = _keys_equal(prev_k, first_k, spec.order_by, families)
                        if len(probe_rows) > spec.offset + spec.limit:
                            last_k = _key_tuple(probe_rows[spec.offset + spec.limit - 1], spec.order_by)
                            next_k = _key_tuple(probe_rows[spec.offset + spec.limit], spec.order_by)
                            last_split = _keys_equal(last_k, next_k, spec.order_by, families)
                        if first_split or last_split:
                            tbl_families = [_type_family(tbl.schema.field(i).type) for i in range(tbl.num_columns)]
                            tbl_rows = _rows_from_table(tbl, tbl_families)
                            conds: list[str] = []
                            if first_split:
                                c = _boundary_condition(
                                    tbl, spec.order_by, _key_tuple(tbl_rows[0], spec.order_by), tbl_families
                                )
                                conds.append(f"({c})")
                            if last_split:
                                fk = _key_tuple(tbl_rows[0], spec.order_by)
                                lk = _key_tuple(tbl_rows[-1], spec.order_by)
                                if not first_split or not _keys_equal(fk, lk, spec.order_by, tbl_families):
                                    c = _boundary_condition(tbl, spec.order_by, lk, tbl_families)
                                    conds.append(f"({c})")
                            ref_path = golden_dir / f"q{qid:02d}_ref.parquet"
                            ref_esc = ref_path.as_posix().replace("'", "''")
                            con.execute(
                                f"COPY (SELECT * FROM ({base_sql}) AS _q WHERE {' OR '.join(conds)}) "
                                f"TO '{ref_esc}' (FORMAT PARQUET, COMPRESSION ZSTD)"
                            )
                            meta["reference"] = str(ref_path.relative_to(out_dir))
                            meta["reference_sha256"] = _sha256_file(ref_path)
                    meta["first_split"] = first_split
                    meta["last_split"] = last_split
                queries_meta[f"Q{qid:02d}"] = meta
    return queries_meta


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("out_dir", type=Path, help="Output directory for typed Parquet files and goldens")
    parser.add_argument("--raw-dir", type=Path, help="Directory containing raw ClickBench hits_0..99.parquet")
    parser.add_argument("--download", action="store_true", help="Download raw hits_0..99.parquet into --raw-dir")
    parser.add_argument("--synthetic-rows", type=int, help="Generate a deterministic synthetic fixture with N rows")
    parser.add_argument("--partitions", type=int, default=4, help="Partition count for --synthetic-rows (default: 4)")
    parser.add_argument("--row-group-size", type=int, default=250_000, help="Parquet row group size (default: 250000)")
    parser.add_argument("--compression", default="zstd", help="Parquet compression codec (default: zstd)")
    parser.add_argument("--threads", type=int, default=8, help="Worker threads for conversion and golden generation")
    parser.add_argument("--seed", type=int, default=42, help="RNG seed for --synthetic-rows")
    parser.add_argument("--overwrite", action="store_true", help="Replace existing prepared tables, goldens, and manifest")
    args = parser.parse_args()

    out_dir = args.out_dir.resolve()
    existing = [p for p in out_dir.iterdir() if p.name != "raw"] if out_dir.exists() else []
    if existing and not args.overwrite:
        sys.exit(
            f"Refusing to prepare into nonempty directory {out_dir} "
            "(pass --overwrite to replace existing tables/goldens/manifest or choose a fresh directory)."
        )
    out_dir.mkdir(parents=True, exist_ok=True)

    stage = Path(tempfile.mkdtemp(prefix=".clickbench-prepare-", dir=out_dir))
    try:
        hits_dir = stage / "tables" / "hits"
        hits_dir.mkdir(parents=True, exist_ok=True)

        file_records: list[tuple[str, int, str]] = []
        if args.synthetic_rows is not None:
            if args.synthetic_rows < 1:
                sys.exit("--synthetic-rows must be positive")
            if args.partitions < 1:
                sys.exit("--partitions must be positive")
            per = args.synthetic_rows // args.partitions
            rem = args.synthetic_rows % args.partitions
            start_id = 1
            for i in range(args.partitions):
                n = per + (1 if i < rem else 0)
                if n == 0:
                    continue
                dst = hits_dir / f"hits_{i:02d}.parquet"
                rec = _generate_synthetic_partition(
                    args.seed + i, n, start_id, dst,
                    row_group_size=args.row_group_size, compression=args.compression,
                )
                file_records.append(rec)
                start_id += n
            dataset_name = f"synthetic-{args.synthetic_rows}"
        else:
            raw_dir = (args.raw_dir or out_dir / "raw").resolve()
            if args.download:
                print(f"Downloading 100 ClickBench partitions into {raw_dir}...", flush=True)
                raw_files = _download_raw_partitioned(raw_dir, min(args.threads, 16))
            else:
                raw_files = sorted(raw_dir.glob("hits_*.parquet"), key=lambda p: int(p.stem.split("_")[1]))
                if not raw_files:
                    sys.exit(f"No hits_*.parquet found in {raw_dir}. Pass --download or point --raw-dir at them.")
            print(f"Normalizing {len(raw_files)} ClickBench partitions into {hits_dir}...", flush=True)

            def convert_one(pair: tuple[int, Path]) -> tuple[str, int, str]:
                idx, src = pair
                dst = hits_dir / f"hits_{idx:02d}.parquet"
                return _normalize_file(
                    src, dst, row_group_size=args.row_group_size, compression=args.compression
                )

            with ThreadPoolExecutor(max_workers=min(args.threads, len(raw_files))) as pool:
                file_records = list(pool.map(convert_one, enumerate(raw_files)))
            dataset_name = f"partitioned-{len(raw_files)}"

        total_rows = sum(r[1] for r in file_records)
        print(f"Prepared {len(file_records)} partitions ({total_rows:,} rows). Generating DuckDB golden answers...", flush=True)
        queries_meta = _generate_goldens(stage, threads=args.threads)

        manifest = {
            "benchmark": "clickbench",
            "dataset": dataset_name,
            "rows": total_rows,
            "partitions": len(file_records),
            "row_group_size": args.row_group_size,
            "compression": args.compression,
            "duckdb_version": duckdb.__version__,
            "tables": {
                "hits": {
                    "glob": "tables/hits/*.parquet",
                    "files": [
                        {"file": f"tables/hits/{name}", "rows": rows, "sha256": digest}
                        for name, rows, digest in file_records
                    ],
                }
            },
            "queries": queries_meta,
        }
        manifest_tmp = stage / "manifest.json"
        manifest_tmp.write_text(json.dumps(manifest, indent=2) + "\n")

        # Promote staged artifacts cleanly so stale partitions or goldens never survive.
        for name in ("tables", "golden"):
            dst = out_dir / name
            if dst.exists():
                shutil.rmtree(dst)
            (stage / name).rename(dst)
        manifest_path = out_dir / "manifest.json"
        manifest_tmp.replace(manifest_path)
    finally:
        if stage.exists():
            shutil.rmtree(stage, ignore_errors=True)
    print(f"Wrote {manifest_path} ({len(queries_meta)} golden query answers).", flush=True)


if __name__ == "__main__":
    main()
