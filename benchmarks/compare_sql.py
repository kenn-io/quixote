"""Time single SQL statements in Quixote and DuckDB, on the same files and cores, in a warm session.

Usage:
  uv run --no-sync python benchmarks/compare_sql.py statements.sql \\
    --files v1=build/tpch-data/sf10 --files v2=build/tpch-data/sf10-v2 \\
    --threads 32 --out comparison.json

A comment line names each statement:

  -- median by customer
  SELECT max(m) FROM (SELECT median(o_totalprice) AS m FROM orders GROUP BY o_custkey) t;

A statement can use every table of a folder. That is <table>.parquet, or the Parquet
files below <table>/, directly in the folder or in its tables/ folder. Let a statement return few rows and
no lists or structs, so that it times the engine and not the client.

Every engine, folder and round gets a process of its own, and the engines swap
places from round to round. In it, one connection or Runtime runs all statements,
each of them once before its timed runs. So this is a warm session: the files are in
the page cache, and an engine can use what it keeps between queries. The first run
of a statement in a new process takes longer, and this script does not report it.
Both engines keep Parquet footers between runs, and neither is told about keys.
All else is as in a program that sets nothing, so DuckDB can write temporary
files and Quixote cannot. DuckDB's go to build/tmp, or to TMPDIR where that is
set, because /tmp is in memory on many systems. The script stops if two answers
differ. It prints a Markdown table and writes every run to --out.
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
from benchmarks.tpch.cpus import busy_cpu_seconds, monitored_cpus, physical_cores, shared_machine, wait_until_quiet
from benchmarks.tpch.spec import QuerySpec

DUCKDB = CONFIGURATIONS["duckdb-metadata-cache"]
ENGINES = ("Quixote", "DuckDB")
STRAY_BYTES = 1 << 20  # A busy machine can page a little of a program back in while its tables stay in memory.


def read_statements(text: str) -> dict[str, str]:
    """The statements of a file by name."""
    lines: dict[str, list[str]] = {}
    name = None
    for line in text.splitlines():
        if line.startswith("--"):
            name = line[2:].strip()
            if not name or name in lines:
                raise ValueError(f"every statement needs a name of its own, got {name!r}")
            lines[name] = []
        elif name is not None:
            lines[name].append(line)
        elif line.strip():
            raise ValueError(f"no comment line names the statement at {line!r}")
    statements = {name: "\n".join(body).strip().rstrip(";") for name, body in lines.items()}
    if not statements or not all(statements.values()):
        raise ValueError("every comment line at the start of a line names the statement that follows it")
    return statements


def find_tables(folder: Path) -> dict[str, str]:
    """The file of each table in a folder, or a pattern for its files."""
    root = (folder / "tables" if (folder / "tables").is_dir() else folder).resolve()
    tables = {}
    for entry in sorted(root.iterdir()):
        if entry.is_file() and entry.suffix == ".parquet":
            tables[entry.stem] = str(entry)
        elif entry.is_dir() and any(entry.rglob("*.parquet")):
            tables[entry.name] = f"{entry}/**/*.parquet"
    if not tables:
        raise FileNotFoundError(f"no Parquet files in {root}")
    return tables


@contextmanager
def quixote(tables: dict[str, str], threads: int, _scratch: Path) -> Iterator[Callable[[str], pa.Table]]:
    import quixote as qe

    # A spill directory changes some plans even where nothing is spilled, and is off by default.
    with qe.Runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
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
            name, path = name.replace('"', '""'), path.replace("'", "''")
            con.execute(f"CREATE VIEW \"{name}\" AS SELECT * FROM read_parquet('{path}')")
        # Not con.sql(), which plans the statement and reads the footers twice.
        yield lambda sql: con.execute(sql).to_arrow_table()


def loaded_engine(engine: str) -> dict[str, str]:
    """Version and hash of the binary that runs here. An installed package can hide the build that was meant."""
    package, native = {"Quixote": ("quixote", "quixote._native"), "DuckDB": ("duckdb", "_duckdb")}[engine]
    binary = Path(importlib.import_module(native).__file__).read_bytes()
    return {"version": importlib.import_module(package).__version__, "binary": hashlib.sha256(binary).hexdigest()[:12]}


def require_plain(name: str, answer: pa.Table) -> None:
    """Raise if an answer holds nested values, which the comparison of answers cannot take."""
    for field in answer.schema:
        if pa.types.is_nested(field.type):
            raise ValueError(f"{name}: column {field.name} is a {field.type}. Return numbers or text instead, "
                             "such as the length of a list or one field of a struct")


def bytes_from_disk() -> int | None:
    """What this process has read from storage so far, or None where the system does not say, as on macOS."""
    try:
        return int(re.search(r"^read_bytes: (\d+)", Path("/proc/self/io").read_text(), re.MULTILINE)[1])
    except OSError:
        return None


def run_engine(job: dict, out: Path) -> None:
    """Run every statement once to warm up and then `runs` times, in a process that does nothing else."""
    report: dict[str, dict] = {}
    with {"Quixote": quixote, "DuckDB": duckdb}[job["engine"]](job["tables"], job["threads"], out) as execute:
        for i, (name, sql) in enumerate(job["statements"].items()):
            answer = execute(sql)
            require_plain(name, answer)
            pq.write_table(answer, out / f"{i}.parquet")
            before = bytes_from_disk()
            runs_ms = harness.time_runs(lambda: execute(sql), job["runs"])
            report[name] = {"runs_ms": runs_ms, "read_from_disk": None if before is None else bytes_from_disk() - before}
        loaded = loaded_engine(job["engine"])
    (out / "report.json").write_text(json.dumps({**loaded, "statements": report}))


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
    ran = {r["engine"]: f"{r['engine']} {r['version']}, binary {r['binary']}" for r in record["rounds"]}
    stated = f", stated to be {record['quixote_revision']}" if record["quixote_revision"] else ""
    lines += [
        "",
        f"Warm session. Median over {count} rounds, with the lowest and highest round. A round is the median of "
        f"{record['runs']} runs after one warm-up run. \"Equal\" means that the ranges overlap.",
        "",
        f"- {ran['Quixote']}{stated}, with open scans that keep footers, no declared keys and no spill directory",
        f"- {ran['DuckDB']}, with {DUCKDB.settings}",
        f"- {record['threads']} threads on {len(record['cpus']) or 'unpinned'} cores of {record['host']['cpu_model']}",
        *(f"- {label}: {text}" for label, text in record["files"].items()),
    ]
    if any(s["read_from_disk"] is None for r in record["rounds"] for s in r["statements"].values()):
        lines.append("- This system does not say what a process reads from storage, so timed runs may have read from it")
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
    parser.add_argument("--quixote-revision", help="What Quixote was built from. Reported as your statement, because "
                        "the binary does not say")
    parser.add_argument("--max-background-cpus", type=float, help="Wait until other processes use at most this many")
    parser.add_argument("--lock", type=Path, help="Hold this file's lock during each round")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.rounds < 3 or args.runs < 1 or args.threads < 1:
        parser.error("a comparison needs at least 3 rounds, 1 run and 1 thread")
    if len({label for label, _ in args.files}) < len(args.files):
        parser.error("every --files needs a label of its own")
    if args.max_background_cpus is not None and busy_cpu_seconds([]) is None:
        parser.error("--max-background-cpus needs /proc/stat to measure other processes, "
                     "and this system has none; run without the limit")

    statements = read_statements(args.statements.read_text())
    tables = {label: find_tables(folder) for label, folder in args.files}
    pinned = shutil.which("numactl") is not None
    cpus = physical_cores(args.numa_node)[:args.threads] if pinned else []
    if pinned and len(cpus) < args.threads:
        parser.error(f"node {args.numa_node} has {len(cpus)} cores")
    record = {
        "statements": statements, "files": {label: describe_files(folder) for label, folder in args.files},
        "threads": args.threads, "runs": args.runs, "cpus": cpus, "host": harness.host_info(),
        "quixote_revision": args.quixote_revision, "duckdb_settings": DUCKDB.settings, "rounds": [],
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    answers: dict[str, pa.Table] = {}
    temporary = Path(os.environ.get("TMPDIR") or REPO_ROOT / "build" / "tmp")
    temporary.mkdir(parents=True, exist_ok=True)

    def run(engine: str, files: str) -> dict:
        with tempfile.TemporaryDirectory(prefix="compare-sql-", dir=temporary) as scratch:
            job = Path(scratch) / "job.json"
            job.write_text(json.dumps({
                "engine": engine, "statements": statements, "threads": args.threads, "runs": args.runs,
                "tables": tables[files]}))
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
                if (report["statements"][name]["read_from_disk"] or 0) > STRAY_BYTES:
                    raise RuntimeError(f"{name}: {engine} read from disk during the timed runs")
        return {"background_cpus": background, **report}

    for number in range(1, args.rounds + 1):
        with shared_machine(args.lock, None, 0):  # So that both engines meet the same conditions.
            for files in tables:
                for engine in ENGINES if number % 2 else reversed(ENGINES):
                    record["rounds"].append({"round": number, "files": files, "engine": engine, **run(engine, files)})
                    if len({r["binary"] for r in record["rounds"] if r["engine"] == engine}) > 1:
                        raise RuntimeError(f"the binary of {engine} changed during the comparison")
                    args.out.write_text(json.dumps(record, indent=1))
    print(markdown(record))


if __name__ == "__main__":
    main()
