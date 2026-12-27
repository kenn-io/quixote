"""Check that TPC-H queries return the same results from Vortex as from Parquet.

Quixote converts the selected tables and executes each query on both formats.
The default runs Python plans. SQL uses DuckDB's TPC-H query text and the same
primary keys as the SQL benchmark. A mismatch or query error fails the run.

    uv run --no-sync python -m benchmarks.tpch.vortex_parity \\
        --parquet-dir build/tpch-data/sf1.0/tables --out-dir build/vortex-tpch-sf1 \\
        --frontend both
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

import pyarrow as pa
import quixote as qe

from benchmarks.tpch.compare import compare_tables
from benchmarks.tpch.harness import load_tpch_sql_queries, parse_queries
from benchmarks.tpch.queries import TPCH_QUERIES
from benchmarks.tpch.spec import TPCH_PRIMARY_KEYS, TPCH_SPECS


class VortexSession:
    """Session stand-in that serves scan_parquet(<name>.parquet) from <name>.vortex."""

    def __init__(self, session: qe.Session, vortex_dir: Path):
        self._session = session
        self._vortex_dir = vortex_dir

    def scan_parquet(self, path, *, columns=None):
        return self._session.scan_vortex(self._vortex_dir / (Path(path).stem + ".vortex"), columns=columns)

    def __getattr__(self, name):
        return getattr(self._session, name)


def convert(session: qe.Session, parquet_dir: Path, out_dir: Path, tables: set[str]) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    for name in sorted(tables):
        target = out_dir / f"{name}.vortex"
        session.scan_parquet(parquet_dir / f"{name}.parquet").write_vortex(target, overwrite=True)
        print(f"wrote {target}", flush=True)


def run_query(session: qe.Session, directory: Path, source: str, number: int,
              sql: str | None, profiles: Path | None) -> pa.Table:
    if sql is None:
        reader = session if source == "parquet" else VortexSession(session, directory)
        query = TPCH_QUERIES[number](reader, directory)
    else:
        for name in TPCH_SPECS[number].tables:
            session.register(name, directory / f"{name}.{source}", primary_key=list(TPCH_PRIMARY_KEYS[name]))
        query = session.sql(sql)
    result = query.collect(profile=profiles is not None)
    if profiles is not None:
        profile = result.profile
        if profile is None:
            raise RuntimeError("query completed without a profile")
        out = profiles / source
        out.mkdir(parents=True)
        (out / "profile.json").write_text(profile.to_json() + "\n")
    return pa.table(result)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--parquet-dir", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--frontend", choices=("plans", "sql", "both"), default="plans")
    parser.add_argument("--queries", type=parse_queries, default=sorted(TPCH_SPECS),
                        help="Comma-separated query numbers, e.g. 6,12,19")
    parser.add_argument("--profile-dir", type=Path, help="New directory for paired profile.json files")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--io-threads", type=int, default=4)
    parser.add_argument("--query-memory-limit", default="4 GiB")
    parser.add_argument("--runtime-memory-limit", default="12 GiB")
    parser.add_argument("--skip-convert", action="store_true", help="Reuse Vortex files in --out-dir")
    args = parser.parse_args()
    numbers = args.queries
    if not numbers or len(set(numbers)) != len(numbers) or not set(numbers) <= TPCH_SPECS.keys():
        parser.error("--queries must list distinct query numbers from 1 to 22")
    if min(args.threads, args.io_threads) <= 0:
        parser.error("thread counts must be positive")
    frontends = ("plans", "sql") if args.frontend == "both" else (args.frontend,)
    queries = load_tpch_sql_queries() if "sql" in frontends else {}
    if args.profile_dir is not None:
        if args.profile_dir.exists():
            parser.error("--profile-dir already exists")
        args.profile_dir.mkdir(parents=True)

    # Each query's Parquet result stays held while its Vortex run executes, so the
    # runtime limit must exceed one query's limit plus the held results.
    failures = 0
    with (
        qe.Runtime(cpu_threads=args.threads, io_threads=args.io_threads, memory_limit=args.runtime_memory_limit) as runtime,
        qe.Session(runtime, query_memory_limit=args.query_memory_limit) as parquet,
        qe.Session(runtime, query_memory_limit=args.query_memory_limit) as vortex,
    ):
        if not args.skip_convert:
            tables = {name for number in numbers for name in TPCH_SPECS[number].tables}
            convert(parquet, args.parquet_dir, args.out_dir, tables)
        for frontend in frontends:
            for number in numbers:
                label = f"{frontend} Q{number:02d}"
                sql = queries[number] if frontend == "sql" else None
                profiles = args.profile_dir / frontend / f"Q{number:02d}" if args.profile_dir else None
                try:
                    expected = run_query(parquet, args.parquet_dir, "parquet", number, sql, profiles)
                    actual = run_query(vortex, args.out_dir, "vortex", number, sql, profiles)
                    if actual.schema.types != expected.schema.types:
                        difference = f"types differ: Vortex {actual.schema.types}, Parquet {expected.schema.types}"
                    elif sql is None:
                        difference = None if actual.equals(expected) else "plan results differ"
                    else:
                        # SQL permits permutations within ties and roundoff in floating aggregates.
                        comparison = compare_tables(actual, expected, TPCH_SPECS[number])
                        difference = None if comparison.ok else comparison.error or "SQL results differ"
                except Exception as error:  # Report every query, then fail.
                    failures += 1
                    print(f"{label} ERROR {type(error).__name__}: {error}", flush=True)
                    continue
                if difference:
                    failures += 1
                    print(f"{label} DIFFERENT {difference}", flush=True)
                else:
                    print(f"{label} same rows={expected.num_rows}", flush=True)
    total = len(frontends) * len(numbers)
    print(f"{total - failures}/{total} queries matched")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
