"""Check that TPC-H queries return the same results from Vortex as from Parquet.

Converts each Parquet table with Quixote's own writer, then runs every registered
query twice through the same builder: once reading Parquet, once reading Vortex.
Requires a Quixote build with the optional Vortex component. Exits non-zero on
any difference.

    uv run --no-sync python -m benchmarks.tpch.vortex_parity \\
        --parquet-dir build/tpch-data/sf1.0/tables --out-dir build/vortex-tpch-sf1
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

import pyarrow as pa
import quixote as qe

from benchmarks.tpch.queries import TPCH_QUERIES


class VortexSession:
    """Session stand-in that serves scan_parquet(<name>.parquet) from <name>.vortex."""

    def __init__(self, session: qe.Session, vortex_dir: Path):
        self._session = session
        self._vortex_dir = vortex_dir

    def scan_parquet(self, path, *, columns=None):
        return self._session.scan_vortex(self._vortex_dir / (Path(path).stem + ".vortex"), columns=columns)

    def __getattr__(self, name):
        return getattr(self._session, name)


def convert(session: qe.Session, parquet_dir: Path, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    for table in sorted(parquet_dir.glob("*.parquet")):
        target = out_dir / (table.stem + ".vortex")
        session.scan_parquet(table).sink_vortex(target, overwrite=True)
        print(f"wrote {target}", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--parquet-dir", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--query-memory-limit", default="4 GiB")
    parser.add_argument("--runtime-memory-limit", default="12 GiB")
    parser.add_argument("--skip-convert", action="store_true")
    args = parser.parse_args()

    # Each query's Parquet result stays held while its Vortex run executes, so the
    # runtime limit must exceed one query's limit plus the held results.
    with qe.Runtime(cpu_threads=8, io_threads=4, memory_limit=args.runtime_memory_limit) as runtime:
        with qe.Session(runtime, query_memory_limit=args.query_memory_limit) as session:
            if not args.skip_convert:
                convert(session, args.parquet_dir, args.out_dir)
            vortex = VortexSession(session, args.out_dir)
            failures = []
            for number, build in sorted(TPCH_QUERIES.items()):
                try:
                    expected = pa.table(build(session, args.parquet_dir).collect())
                    actual = pa.table(build(vortex, args.parquet_dir).collect())
                except Exception as error:  # Report every query, then fail.
                    failures.append(number)
                    print(f"Q{number:02d} ERROR {type(error).__name__}: {error}", flush=True)
                    continue
                same = actual.equals(expected)
                if not same:
                    failures.append(number)
                print(f"Q{number:02d} {'same' if same else 'DIFFERENT'} rows={expected.num_rows}", flush=True)
    print(f"{len(TPCH_QUERIES) - len(failures)}/{len(TPCH_QUERIES)} queries matched")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
