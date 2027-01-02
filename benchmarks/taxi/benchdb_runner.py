"""BenchDB runner for the taxi benchmark: a billion trips in the files as the city publishes them.

  corpus  Put the files into --output and check them. See prepare.py.
  build   Compile Quixote and stage the Python package, as the runners of TPC-H and ClickBench do.
  run     Run each query of queries.py, compare its answer with answers.json, and write time, CPU
          time, memory and bytes on disk to --results-dir/taxi.json.

Each query gets a runtime of its own and runs several times in a row, most of them first without a
clock. So a query pays neither for reading files that another one has pushed out of the page cache,
nor for memory that another one has kept. The fastest run counts, here as in BenchDB. A wrong answer
ends the run without results.

Linux only, because the peak of the memory comes from /proc.
"""
from __future__ import annotations

import argparse
import gc
import json
import os
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.taxi import answers, prepare
from benchmarks.taxi.queries import (
    QUERIES,
    QUERY_MEMORY_LIMIT,
    SETTINGS,
    Query,
    quoted,
    trips_view,
)
from benchmarks.tpch.benchdb_runner import (
    _env_path,
    _import_staged_quixote,
    _pin_cpus,
    cmd_build,
)

ROWS_AT_ONCE = 1 << 20  # When a written file is read back.


@dataclass(frozen=True)
class Run:
    time: float  # Seconds.
    cpu: float  # Seconds of all threads.
    memory: int  # The most that the process had in memory, in bytes.
    disk: int  # What the query wrote beside its result, in bytes.


def _peak_memory() -> int:
    status = Path("/proc/self/status").read_text(encoding="ascii")
    return next(int(line.split()[1]) for line in status.splitlines() if line.startswith("VmHWM:")) * 1024


def _measure(runtime, execute) -> tuple[Run, object]:
    gc.collect()
    Path("/proc/self/clear_refs").write_text("5", encoding="ascii")  # Forgets the peak so far.
    disk, cpu, start = runtime.stats()["total_spilled_bytes"], time.process_time(), time.perf_counter()
    result = execute()
    seconds, cpu = time.perf_counter() - start, time.process_time() - cpu
    stats = runtime.stats()
    if stats["spilled_bytes"]:
        raise RuntimeError(f"{stats['spilled_bytes']} bytes are still on disk after the query")
    return Run(seconds, cpu, _peak_memory(), stats["total_spilled_bytes"] - disk), result


def _read_back(path: Path, sorted_by: tuple[str, ...]) -> dict:
    """What a written file has in it, read with PyArrow. Fails if its rows are not in order."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    columns = ["total_amount", "tpep_pickup_datetime", "tpep_dropoff_datetime"]
    rows, total, first, last, before = 0, 0.0, [], [], None
    with pq.ParquetFile(path) as file:
        for batch in file.iter_batches(batch_size=ROWS_AT_ONCE, columns=list(dict.fromkeys([*columns, *sorted_by]))):
            rows += batch.num_rows
            total += pc.sum(batch["total_amount"]).as_py() or 0.0
            first.append(pc.min(batch["tpep_pickup_datetime"]).as_py())
            last.append(pc.max(batch["tpep_dropoff_datetime"]).as_py())
            if sorted_by:
                keys = pa.table({name: batch[name] for name in sorted_by})
                joined = keys if before is None else pa.concat_tables([before, keys])
                if not _in_order(joined):
                    raise RuntimeError(f"{path.name} is not sorted by {', '.join(sorted_by)}")
                before = keys.slice(keys.num_rows - 1)
    return answers.as_answer(
        pa.table({"rows": [rows], "total": [total], "first": [min(first)], "last": [max(last)]})
    )


def _in_order(keys) -> bool:
    import pyarrow.compute as pc

    decided = None  # Where an earlier column already puts a row behind the one before it.
    for name in keys.column_names:
        column = keys[name].combine_chunks()
        above, below = column.slice(0, len(column) - 1), column.slice(1)
        backwards = pc.less(below, above)
        if decided is not None:
            backwards = pc.and_not(backwards, decided)
        if pc.any(backwards).as_py():
            return False
        ahead = pc.greater(below, above)
        decided = ahead if decided is None else pc.or_(decided, ahead)
    return True


def _run_query(qe, query: Query, corpus: Path, scratch: Path, threads: int, want: dict) -> list[Run]:
    import pyarrow as pa
    import pyarrow.csv

    runs = []
    with (
        tempfile.TemporaryDirectory(prefix="taxi-", dir=scratch) as directory,
        qe.Runtime(cpu_threads=threads, spill_directory=directory, **SETTINGS) as runtime,
        qe.Session(runtime, query_memory_limit=QUERY_MEMORY_LIMIT) as session,
    ):
        session.register("zones", pa.csv.read_csv(corpus / prepare.ZONES))
        session.execute(trips_view(corpus))
        out = Path(directory) / "out.parquet"
        for _ in range(query.warm_runs + query.timed_runs):
            if query.writes:
                run, _ = _measure(runtime, lambda: session.execute(query.sql.format(out=quoted(out))))
                got = _read_back(out, query.sorted_by)
                out.unlink()
            else:
                run, table = _measure(runtime, lambda: pa.table(session.sql(query.sql).collect()))
                got = answers.as_answer(table)
                del table
            if wrong := answers.difference(got, want):
                raise RuntimeError(f"wrong answer to {query.name}: {wrong}")
            runs.append(run)
    return runs[query.warm_runs :]


def _record(name: str, unit: str, data: list) -> dict:
    return {"tags": {"name": f"taxi-{name}"}, "stats": {"data": data, "unit": unit, "iterations": len(data)}}


def records(runs: dict[str, list[Run]]) -> list[dict]:
    """The results for BenchDB. A total is the sum of the least values, and only for all queries together."""
    result, by_name = [], {query.name: query for query in QUERIES}
    for name, measured in runs.items():
        result.append(_record(f"time-{name}", "s", [run.time for run in measured]))
        result.append(_record(f"cpu-{name}", "s", [run.cpu for run in measured]))
        result.append(_record(f"memory-{name}", "B", [run.memory for run in measured]))
        if by_name[name].records_disk:
            result.append(_record(f"disk-{name}", "B", [run.disk for run in measured]))
    if runs.keys() == by_name.keys():
        for kind, unit in (("time", "s"), ("cpu", "s"), ("disk", "B")):
            total = sum(min(getattr(run, kind) for run in measured) for measured in runs.values())
            result.append(_record(f"{kind}-total", unit, [total]))
    return result


def cmd_corpus(args: argparse.Namespace) -> None:
    output = args.output or _env_path("BENCHDB_CORPUS_OUT")
    prepare.prepare(output, prepare.FILES, raw_dir=args.raw_dir, source=args.source, pause=args.pause)


def cmd_run(args: argparse.Namespace) -> None:
    build_out = (args.build_out or _env_path("BENCHDB_BUILD_OUT")).resolve()
    corpus = (args.corpus_dir or _env_path("BENCHDB_CORPUS_DIR")).resolve()
    results = (args.results_dir or _env_path("BENCHDB_RESULTS_DIR")).resolve()
    scratch = (args.scratch_dir or _env_path("BENCHDB_SCRATCH_DIR", Path(tempfile.gettempdir()))).resolve()
    names = args.queries.split(",") if args.queries else [query.name for query in QUERIES]
    if unknown := set(names) - {query.name for query in QUERIES}:
        raise SystemExit(f"unknown queries: {', '.join(sorted(unknown))}")
    pinned = _pin_cpus(args.cpu_list or os.environ.get("BENCHDB_CPU_LIST", ""))
    threads = args.threads or len(pinned) or len(os.sched_getaffinity(0))
    qe = _import_staged_quixote(build_out / "python")
    if wrong := prepare.damaged(corpus, prepare.FILES):
        raise SystemExit(f"{corpus} does not have the files of files.json: {', '.join(wrong)}")
    right = json.loads(answers.ANSWERS.read_text(encoding="utf-8"))
    scratch.mkdir(parents=True, exist_ok=True)
    runs = {}
    print(f"{threads} threads, {QUERY_MEMORY_LIMIT} for a query. The least of all runs with a clock")
    for query in (query for query in QUERIES if query.name in names):
        runs[query.name] = measured = _run_query(qe, query, corpus, scratch, threads, right[query.name])
        least = Run(*(min(getattr(run, kind) for run in measured) for kind in Run.__annotations__))
        print(
            f"{query.name:16s} {least.time:7.2f} s {least.cpu:7.1f} s CPU"
            f" {least.memory / 1e9:5.1f} GB of memory {least.disk / 1e9:5.1f} GB on disk",
            flush=True,
        )
    results.mkdir(parents=True, exist_ok=True)
    (results / "taxi.json").write_text(json.dumps(records(runs), indent=2) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    phases = parser.add_subparsers(dest="phase", required=True)

    corpus = phases.add_parser("corpus")
    corpus.add_argument("--output", type=Path)
    corpus.add_argument("--raw-dir", type=Path)
    corpus.add_argument("--from", dest="source", metavar="URL")
    corpus.add_argument("--pause", type=float, default=6, help="seconds after each file from --from")
    corpus.set_defaults(func=cmd_corpus)

    build = phases.add_parser("build")
    build.add_argument("--worktree", type=Path)
    build.add_argument("--build-out", type=Path)
    build.add_argument("--scratch-dir", type=Path)
    build.add_argument("--runtime-dir", type=Path)
    build.add_argument("--jobs", type=int, default=0)
    build.set_defaults(func=cmd_build)

    run = phases.add_parser("run")
    run.add_argument("--build-out", type=Path)
    run.add_argument("--corpus-dir", type=Path)
    run.add_argument("--results-dir", type=Path)
    run.add_argument("--scratch-dir", type=Path)
    run.add_argument("--cpu-list", default="")
    run.add_argument("--threads", type=int, default=0, help="one for each CPU that the process may use")
    run.add_argument("--queries", help="names from queries.py, separated by commas")
    run.set_defaults(func=cmd_run)

    args = parser.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
