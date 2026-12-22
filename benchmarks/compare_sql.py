"""Time single SQL statements in Quixote and DuckDB, on the same files and cores.

Usage:
  uv run --no-sync python benchmarks/compare_sql.py statements.sql \\
    --files v1=build/tpch-data/sf10 --files v2=build/tpch-data/sf10-v2 \\
    --threads 32 --out comparison.json

A comment line names each statement, and braces mark its tables:

  -- median by customer
  SELECT max(m) FROM (SELECT median(o_totalprice) AS m FROM {orders} GROUP BY o_custkey) t;

A folder of files holds each table as <table>.parquet or as Parquet files below
<table>/, directly or in its tables/ folder. Let a statement return few rows, so
that it times the engine and not the client.

Every engine, folder and round gets a process of its own, and the engines swap
places from round to round. In it, one connection or Runtime runs all statements.
Both engines keep Parquet footers between runs, and neither is told about keys.
Temporary files go to build/tmp, or to TMPDIR where that is set, because /tmp is
in memory on many systems. The script stops if two answers differ. It prints a
Markdown table and writes every run to --out.
"""
from __future__ import annotations

import argparse
from collections.abc import Callable, Iterator
from contextlib import contextmanager
import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import shutil
from statistics import median
import subprocess
import sys
import tempfile
import warnings

import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.engines import CONFIGURATIONS
from benchmarks.tpch import harness
from benchmarks.tpch.compare import compare_tables
from benchmarks.tpch.cpus import monitored_cpus, physical_cores, shared_machine, wait_until_quiet
from benchmarks.tpch.spec import QuerySpec

DUCKDB = CONFIGURATIONS["duckdb-metadata-cache"]
ENGINES = ("Quixote", "DuckDB")
STRAY_BYTES = 1 << 20  # A busy machine can page a little of a program back in while its tables stay in memory.


def read_statements(text: str) -> dict[str, str]:
    """The statements of a file by name."""
    statements: dict[str, str] = {}
    for name, body in re.findall(r"^--\s*(.+)\n((?:(?!--).*\n?)+)", text, re.MULTILINE):
        if name in statements:
            raise ValueError(f"two statements are called {name!r}")
        statements[name.strip()] = body.strip().rstrip(";")
    if not statements:
        raise ValueError("no statement follows a comment line that names it")
    return statements


def table_path(folder: Path, table: str) -> str:
    """The file of a table, or a pattern for its files."""
    root = (folder / "tables" if (folder / "tables").is_dir() else folder).resolve()
    single = root / f"{table}.parquet"
    if single.is_file():
        return str(single)
    if not any((root / table).rglob("*.parquet")):
        raise FileNotFoundError(f"no Parquet file for table {table} in {folder}")
    return f"{root / table}/**/*.parquet"


@contextmanager
def quixote(tables: dict[str, str], threads: int, scratch: Path) -> Iterator[Callable[[str], pa.Table]]:
    import quixote as qe

    with qe.Runtime(cpu_threads=threads, spill_directory=str(scratch)) as runtime, qe.Session(runtime) as session:
        for name, path in tables.items():
            session.register(name, session.scan_parquet(path))  # An open scan keeps its footers.
        yield lambda sql: pa.table(session.sql(sql).collect())


@contextmanager
def duckdb(tables: dict[str, str], threads: int, scratch: Path) -> Iterator[Callable[[str], pa.Table]]:
    import duckdb

    warnings.filterwarnings("ignore", message="Arrow output on a DB-API result")
    with duckdb.connect(config={"threads": str(threads), "temp_directory": str(scratch)}) as con:
        con.execute(f"SET {DUCKDB.settings}")
        for name, path in tables.items():
            quoted = "'" + path.replace("'", "''") + "'"
            con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet({quoted})")
        # Not con.sql(), which plans the statement and reads the footers twice.
        yield lambda sql: con.execute(sql).to_arrow_table()


def binary_id(engine: str) -> str:
    """Identifies the binary that ran, because an installed package can hide the one that was meant."""
    module = importlib.import_module({"Quixote": "quixote._native", "DuckDB": "_duckdb"}[engine])
    return hashlib.sha256(Path(module.__file__).read_bytes()).hexdigest()[:12]


def bytes_from_disk() -> int:
    """What this process has read from storage so far, or 0 where the system does not say."""
    try:
        return int(re.search(r"^read_bytes: (\d+)", Path("/proc/self/io").read_text(), re.MULTILINE)[1])
    except OSError:
        return 0


def run_engine(job: dict, out: Path) -> None:
    """Run every statement once to warm up and then `runs` times, in a process that does nothing else."""
    report: dict[str, dict] = {}
    with {"Quixote": quixote, "DuckDB": duckdb}[job["engine"]](job["tables"], job["threads"], out) as execute:
        for i, (name, sql) in enumerate(job["statements"].items()):
            pq.write_table(execute(sql), out / f"{i}.parquet")
            before = bytes_from_disk()
            report[name] = {"runs_ms": harness.time_runs(lambda: execute(sql), job["runs"]),
                            "read_from_disk": bytes_from_disk() - before}
        binary = binary_id(job["engine"])
    (out / "report.json").write_text(json.dumps({"binary": binary, "statements": report}))


def check_answer(name: str, actual: pa.Table, expected: pa.Table) -> None:
    """Raise unless both tables hold the same rows, in any order and under any column names."""
    names = [f"c{i}" for i in range(expected.num_columns)]
    floats = tuple(n for n, t in zip(names, expected.schema.types) if pa.types.is_floating(t))
    if actual.num_columns == expected.num_columns:
        actual, expected = actual.rename_columns(names), expected.rename_columns(names)
    result = compare_tables(actual, expected, QuerySpec(query_id=0, tables=(), order_by=(), float_columns=floats))
    if not result.ok:
        raise ValueError(f"{name}: the answers differ: {result.error}")


def spread(rounds: list[list[float]]) -> tuple[float, float, float]:
    """The median over rounds and the lowest and highest round. A round counts as the median of its runs."""
    each = [median(runs) for runs in rounds]
    return median(each), min(each), max(each)


def ratio(quixote: tuple[float, float, float], duckdb: tuple[float, float, float]) -> str:
    """How the medians relate, or `equal` where the ranges overlap."""
    if quixote[1] <= duckdb[2] and duckdb[1] <= quixote[2]:
        return "equal"
    return f"{quixote[0] / duckdb[0]:.2f}"


def markdown(record: dict) -> str:
    def cell(value: tuple[float, float, float]) -> str:
        digits = 0 if value[0] >= 100 else 1
        return f"{value[0]:.{digits}f} ({value[1]:.{digits}f} to {value[2]:.{digits}f})"

    lines = ["| Statement | Files | Quixote, ms | DuckDB, ms | Quixote / DuckDB |", "| --- | --- | ---: | ---: | ---: |"]
    for name in record["statements"]:
        for files in record["files"]:
            times = {engine: spread([r["statements"][name]["runs_ms"] for r in record["rounds"]
                                     if (r["engine"], r["files"]) == (engine, files)]) for engine in ENGINES}
            lines.append(f"| {name} | {files} | {cell(times['Quixote'])} | {cell(times['DuckDB'])} "
                         f"| {ratio(times['Quixote'], times['DuckDB'])} |")
    count = len({r["round"] for r in record["rounds"]})
    binaries = {r["engine"]: r["binary"] for r in record["rounds"]}
    lines += [
        "",
        f"Median over {count} rounds, with the lowest and highest round. A round is the median of {record['runs']} runs "
        "after one warm-up run. \"Equal\" means that the ranges overlap.",
        "",
        f"- Quixote {record['versions']['Quixote']} (binary {binaries['Quixote']}), with open scans that keep footers, and no declared keys",
        f"- DuckDB {record['versions']['DuckDB']}, with {DUCKDB.settings}",
        f"- {record['threads']} threads on {len(record['cpus']) or 'unpinned'} cores of {record['host']['cpu_model']}",
        *(f"- {label}: {text}" for label, text in record["files"].items()),
    ]
    background = [r["background_cpus"] for r in record["rounds"] if r["background_cpus"] is not None]
    if background:
        lines.append(f"- Other processes kept up to {max(background):.1f} of these cores busy when a run started")
    return "\n".join(lines)


def describe_files(folder: Path) -> str:
    """Scale, format and writer of a prepared dataset, or only that it is not one."""
    if not (folder / "manifest.json").is_file():
        return "Parquet files without a manifest"
    manifest = json.loads((folder / "manifest.json").read_text())
    rewrite = manifest.get("rewrite")
    written = f"rewritten as {rewrite['parquet_version']} by {rewrite['writer']}" if rewrite \
        else f"written by DuckDB {manifest['duckdb_package']}" if "duckdb_package" in manifest else "as published"
    scale = f"scale {manifest['scale']}, " if "scale" in manifest else ""
    return scale + written


def versions(quixote_revision: str | None) -> dict[str, str]:
    from importlib.metadata import version

    if quixote_revision is None:
        git = subprocess.run(["git", "-C", str(REPO_ROOT), "describe", "--always", "--dirty", "--exclude", "*"],
                             capture_output=True, text=True)
        quixote_revision = git.stdout.strip() or "of unknown revision"
    return {"Quixote": quixote_revision, "DuckDB": version("duckdb")}


def named_folder(text: str) -> tuple[str, Path]:
    label, _, folder = text.partition("=")
    if not folder or not Path(folder).is_dir():
        raise argparse.ArgumentTypeError(f"expected LABEL=FOLDER, got {text!r}")
    return label, Path(folder)


def main() -> None:
    if sys.argv[1:2] == ["--run-engine"]:
        return run_engine(json.loads(Path(sys.argv[2]).read_text()), Path(sys.argv[2]).parent)
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("statements", type=Path)
    parser.add_argument("--files", type=named_folder, action="append", required=True, metavar="LABEL=FOLDER")
    parser.add_argument("--threads", type=int, required=True)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--numa-node", type=int, default=0, help="Pin to the first cores of this node (Linux)")
    parser.add_argument("--quixote-revision", help="Default: the commit of this checkout")
    parser.add_argument("--max-background-cpus", type=float, help="Wait until other processes use at most this many")
    parser.add_argument("--lock", type=Path, help="Hold this file's lock during each round")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.rounds < 3 or args.runs < 1:
        parser.error("a comparison needs at least 3 rounds and 1 run")

    statements = read_statements(args.statements.read_text())
    tables = sorted({table for sql in statements.values() for table in re.findall(r"\{(\w+)\}", sql)})
    plain = {name: re.sub(r"\{(\w+)\}", r"\1", sql) for name, sql in statements.items()}
    pinned = shutil.which("numactl") is not None
    cpus = physical_cores(args.numa_node)[:args.threads] if pinned else []
    if pinned and len(cpus) < args.threads:
        parser.error(f"node {args.numa_node} has {len(cpus)} cores")
    record = {
        "statements": statements, "files": {label: describe_files(folder) for label, folder in args.files},
        "threads": args.threads, "runs": args.runs, "cpus": cpus, "host": harness.host_info(),
        "versions": versions(args.quixote_revision), "duckdb_settings": DUCKDB.settings, "rounds": [],
    }
    answers: dict[str, pa.Table] = {}
    temporary = Path(os.environ.get("TMPDIR") or REPO_ROOT / "build" / "tmp")
    temporary.mkdir(parents=True, exist_ok=True)

    def run(engine: str, folder: Path) -> dict:
        with tempfile.TemporaryDirectory(prefix="compare-sql-", dir=temporary) as scratch:
            job = Path(scratch) / "job.json"
            job.write_text(json.dumps({
                "engine": engine, "statements": plain, "threads": args.threads, "runs": args.runs,
                "tables": {table: table_path(folder, table) for table in tables}}))
            # Not for long, because others may be waiting for the lock.
            background = wait_until_quiet(monitored_cpus(cpus), args.max_background_cpus, 120)
            command = [sys.executable, __file__, "--run-engine", str(job)]
            if cpus:
                command = ["numactl", f"--physcpubind={','.join(map(str, cpus))}", f"--membind={args.numa_node}", *command]
            subprocess.run(command, check=True)
            report = json.loads((Path(scratch) / "report.json").read_text())
            for i, name in enumerate(statements):
                answer = pq.read_table(Path(scratch) / f"{i}.parquet")
                check_answer(name, answer, answers.setdefault(name, answer))
                if report["statements"][name]["read_from_disk"] > STRAY_BYTES:
                    raise RuntimeError(f"{name}: {engine} read from disk during the timed runs")
        return {"background_cpus": background, **report}

    for number in range(1, args.rounds + 1):
        with shared_machine(args.lock, None, 0):  # So that both engines meet the same conditions.
            for label, folder in args.files:
                for engine in ENGINES if number % 2 else reversed(ENGINES):
                    record["rounds"].append({"round": number, "files": label, "engine": engine, **run(engine, folder)})
                    args.out.write_text(json.dumps(record, indent=1))
    print(markdown(record))


if __name__ == "__main__":
    main()
