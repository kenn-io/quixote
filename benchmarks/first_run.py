"""Time the first run of each query: a new process for every one, with the files in the page cache.

Usage:
  uv run --no-project benchmarks/first_run.py --data-dir build/tpch-data/sf10 --queries 1,6 --runs 3 \\
    --out duckdb-first-run.json -- uv run --no-project benchmarks/tpch/bench_duckdb.py \\
    --data-dir build/tpch-data/sf10 --threads 8

Starts the runner after `--` once for each query and run, with `--first-run`, `--queries` and
`--out`, and merges what the processes report. The runner starts its engine, and only then starts
the clock: it registers the tables of the query, runs the query, and reports both times. All
queries take their turn before one runs again. The suites use this with --condition first-run.
"""
from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
import ctypes
import json
import mmap
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys
import tempfile
import time
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import file_reads
from benchmarks.conditions import FIRST_RUN
from benchmarks.failures import in_seconds, say_failures, total_ms
from benchmarks.tpch.cpus import Turns, stop_children_too


def add_option(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--first-run", action="store_true",
                        help="Time registering the tables and the first run of the one query in --queries "
                             "(benchmarks/first_run.py starts a process for each query)")


def check(first_run: bool, queries: list[int], runs: int) -> None:
    if first_run and (len(queries), runs) != (1, 1):
        raise ValueError("a first run is one run of one query in a new process: name it with --queries and pass --runs 1")


def times(register_ms: float, query_ms: float) -> dict:
    """What a runner reports for one first run. The sum counts, because engines read footers at different moments."""
    total = round(register_ms + query_ms, 3)
    return {"median_ms": total, "min_ms": total, "samples_ms": [total],
            "register_ms": [round(register_ms, 3)], "query_ms": [round(query_ms, 3)]}


@contextmanager
def timed(query: str) -> Iterator[None]:
    """Enclose what the clock of a first run sees. Fails if that loads Python modules.

    chDB loads pandas with its first result. Where Python could not store compiled modules, that took a
    second for every query, and looked like a slow engine.
    """
    before = set(sys.modules)
    with file_reads.marks(query):
        yield
    if loaded := Counter(name.partition(".")[0] for name in sys.modules.keys() - before):
        raise RuntimeError(f"{query}: the clock saw Python load {loaded.total()} modules, most of them from "
                           f"{loaded.most_common(1)[0][0]}. The runner has to import it before.")


def measure(query: str, register: Callable[[], None], execute: Callable[[], Any]) -> tuple[Any, dict]:
    """Register the tables and run the query, both timed."""
    with timed(query):
        start = time.perf_counter()
        register()
        registered = time.perf_counter()
        result = execute()
        end = time.perf_counter()
    return result, times((registered - start) * 1000.0, (end - registered) * 1000.0)


_ABSENT = bytes(state & 1 ^ 1 for state in range(256))  # mincore sets the lowest bit of a page that is in memory.


def read_missing(paths: Iterable[Path]) -> int:
    """Read what the page cache lacks of these files. Returns those bytes."""
    libc, page, read = ctypes.CDLL(None, use_errno=True), mmap.PAGESIZE, 0
    for path in paths:
        size = path.stat().st_size
        if not size:
            continue
        with path.open("rb", buffering=0) as file, mmap.mmap(file.fileno(), size, access=mmap.ACCESS_COPY) as mapped:
            start = ctypes.c_char.from_buffer(mapped)
            present = ctypes.create_string_buffer((size + page - 1) // page)
            failed = libc.mincore(ctypes.c_void_p(ctypes.addressof(start)), ctypes.c_size_t(size), present)
            del start  # Else the mapping could not be closed.
            if failed:
                raise OSError(ctypes.get_errno(), f"cannot tell what the page cache holds of {path}")
            for gap in re.finditer(b"\1+", present.raw[:(size + page - 1) // page].translate(_ABSENT)):
                for offset in range(gap.start() * page, min(gap.end() * page, size), 1 << 24):
                    read += len(os.pread(file.fileno(), min(1 << 24, gap.end() * page - offset), offset))
    return read


def merge(reports: list[dict], runs: int) -> dict:
    """One report for a whole suite from the reports of its processes, each of which ran one query once."""
    by_query: dict[str, list[dict]] = {}
    for report in reports:
        (record,) = report["queries"]
        by_query.setdefault(record["query"], []).append(record)
        for field in ("engine", "version", "threads", "settings", "condition"):
            if report.get(field) != reports[0].get(field):
                raise ValueError(f"processes of one first run differ in {field}: {reports[0].get(field)!r} and {report.get(field)!r}")
    queries = []
    for name, records in by_query.items():
        if failed := [r for r in records if r["status"] != "pass"]:
            queries.append({"query": name, "status": "fail", "error": failed[0]["error"]})
            continue
        if len(records) != runs:
            raise ValueError(f"{name} needs {runs} processes with a correct answer")
        samples = [s for r in records for s in r["samples_ms"]]
        turns = [r["turn"] for r in records if r.get("turn")]
        queries.append({
            **records[0],
            "median_ms": round(statistics.median(samples), 3), "min_ms": min(samples), "samples_ms": samples,
            **{field: [t for r in records for t in r[field]] for field in ("register_ms", "query_ms")},
            **{field: max(r[field] for r in records) for field in records[0] if field.startswith(("peak_", "total_spilled"))},
            **({"cpu_ms": round(statistics.median(r["cpu_ms"] for r in records), 3)} if "cpu_ms" in records[0] else {}),
            "disk_read_bytes": [r["disk_read_bytes"] for r in records],
            **({"turn": {k: round(sum(t[k] for t in turns), 3) for k in turns[0]}} if turns else {}),
        })
    in_order = [{"query": r["queries"][0]["query"], **r["queries"][0]["turn"]} for r in reports if r["queries"][0].get("turn")]
    return {**reports[0], "runs": runs, "queries": queries, **({"turns": in_order} if in_order else {}),
            "total_median_ms": total_ms(queries),
            "summary": {**reports[0]["summary"], "passed": sum(q["status"] == "pass" for q in queries),
                        "failed": sum(q["status"] != "pass" for q in queries), "total": len(queries)}}


def disk_bytes_read(since: int | None = 0) -> int | None:
    """Bytes that the processes we waited for have read from a disk, after `since`. None where the system does not say.

    macOS counts how often a process read, and not how much.
    """
    import resource  # Not on Windows, where the runners work and the suites do not.

    if sys.platform != "linux" or since is None:
        return None
    return resource.getrusage(resource.RUSAGE_CHILDREN).ru_inblock * 512 - since


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--queries", required=True, help="Comma-separated query numbers")
    parser.add_argument("--runs", type=int, default=3, help="Processes for each query")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("command", nargs="+", help="The runner and its options, after --")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be at least 1")
    stop_children_too()
    queries = [int(q) for q in args.queries.split(",")]
    files = sorted((args.data_dir / "tables").rglob("*.parquet"))
    order = [(run, query) for run in range(args.runs) for query in queries]
    turns, reports = Turns.from_environment(), []
    # The lock is ours, so that one turn can hold several processes. They must not wait for it.
    environment = {k: v for k, v in os.environ.items()
                   if k != "VIRTUAL_ENV" and (not k.startswith("BENCHMARK_") or k == "BENCHMARK_COUNT_READS")}
    with tempfile.TemporaryDirectory(prefix="first-run-") as scratch:
        out = Path(scratch) / "report.json"
        for step in order:
            out.unlink(missing_ok=True)
            with turns.query(last=step == order[-1]) as turn:
                read_missing(files)
                before = disk_bytes_read()
                command = [*args.command, "--first-run", "--runs", "1", "--queries", str(step[1]), "--out", str(out)]
                done = subprocess.run(command, env=environment, capture_output=True, text=True)
                disk = disk_bytes_read(before)
            report = json.loads(out.read_text()) if out.exists() else {}
            # A query that failed is in the report, and the others go on.
            if not report or done.returncode and all(q["status"] == "pass" for q in report["queries"]):
                print(done.stdout[-2000:], done.stderr, file=sys.stderr)
                sys.exit(f"The first run of query {step[1]} failed.")
            if report.get("condition") != FIRST_RUN or len(report["queries"]) != 1:
                sys.exit(f"{args.command} did not report the first run of one query")
            report["queries"][0].update(disk_read_bytes=disk, **({"turn": turn} if turn else {}))
            reports.append(report)
    merged = merge(reports, args.runs)
    for query in merged["queries"]:
        print(f"{query['query']}: " + (f"median={query['median_ms']:9.1f} ms, of it {statistics.median(query['register_ms']):.1f} ms to register  rows={query['rows']}"
                                       if query["status"] == "pass" else f"FAIL ({query['error']})"), flush=True)
    print(f"{merged.get('engine', 'quixote')} first run {merged['threads']}t: {len(merged['queries'])} queries, "
          f"total={in_seconds(merged['total_median_ms'])}", flush=True)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.out.with_suffix(args.out.suffix + ".tmp")
    temporary.write_text(json.dumps(merged, indent=2) + "\n")
    temporary.replace(args.out)
    if say_failures(merged["queries"]):
        sys.exit(1)


if __name__ == "__main__":
    main()
