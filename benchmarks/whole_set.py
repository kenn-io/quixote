"""One complete set of measurements: what it holds, and the command that measures it on this machine.

  uv run --no-sync python benchmarks/whole_set.py --out build/sweeps/2026-12 \
    --release ../quixote-0.5.1 --lock build/machine.lock

`--release` is a checkout of the last release with the benchmark scripts of this one. Each
checkout keeps its own results, in the same place, so no result names a directory outside of it.
It takes hours. Stop it when you like and start it again with the same command: nothing
that is complete runs twice. `--missing` only lists what a set still needs.

It starts with a trial of a few minutes on the smallest data, and measures the set only if
that is complete and the script that writes the page accepts it.

A set has three parts: the other engines, the release of Quixote and one commit of main.
`--part` measures some of them, so the first two need not wait for the commit. A suite
goes on only at the commit where it began. So leave this checkout where it is until the
set is complete, and name another one with `--main` when the commit of main is there.

scripts/publish_benchmarks.py writes no page from a set in which anything is missing.
docs/benchmarking.md explains the rules.
"""
from __future__ import annotations

import argparse
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
import json
import os
from pathlib import Path
import platform
import subprocess
import sys

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.conditions import FIRST_RUN, WARM_SESSION, result_name  # noqa: E402
from benchmarks.engines import CONFIGURATIONS, WITH_CLIENT  # noqa: E402
from benchmarks.file_reads import UNTRACED_ENGINES  # noqa: E402
from benchmarks.first_run import read_missing  # noqa: E402
from benchmarks.tpch.cpus import physical_cores, shared_machine, stop_children_too  # noqa: E402

# If the rounds of an engine differ by more than this, it needs another one.
ROUND_MARGIN = 0.05
MOST_ROUNDS = 5
TIMED_RUNS = 3  # Of each query, in every round.

OTHERS, RELEASE, MAIN = PARTS = ("others", "release", "main")
QUIXOTE = ("quixote-sql-open", "quixote-sql", "quixote-sql-open-keys", "quixote")
TPCH_ONLY = {"quixote", "quixote-sql-open-keys", "polars"}
# At every thread count, each engine runs as the page shows it.
SHOWN = ("quixote-sql-open", "quixote", "duckdb-metadata-cache", "clickhouse-local", "chdb", "datafusion-pushdown", "polars")
# At the highest one, these show what remembered footers and declared keys change.
COMPARED = ("quixote-sql", "quixote-sql-open-keys", "duckdb")
# The other defaults that we changed, one round for the table of settings.
DEFAULTS = ("datafusion",)


@dataclass(frozen=True)
class Machine:
    name: str
    label: str
    threads: tuple[int, ...]  # The highest first. Only that one has first runs.
    data: tuple[str, ...]
    background_cpus: float  # What other programs may use.


# By CPU model and the number of CPUs that the system shows.
MACHINES = {
    ("AMD EPYC 7763 64-Core Processor", 256): Machine("epyc-7763", "AMD EPYC 7763", (64, 32, 16, 8), ("tpch-100", "clickbench"), 0.5),
    ("AMD Ryzen AI 9 HX 370 w/ Radeon 890M", 24): Machine(
        "ryzen-ai-9-hx-370", "AMD Ryzen AI 9 HX 370", (12, 8), ("tpch-100", "clickbench", "tpch-10", "tpch-1"), 0.5),
    ("arm", 18): Machine("m5max", "Apple M5 Max", (18,), ("tpch-100", "clickbench", "tpch-10", "tpch-1"), 2.5),
}


@dataclass(frozen=True)
class Cell:
    """One total of the page: the rounds of one engine."""
    data: str
    files: str  # v1 or v2
    condition: str
    engine: str
    threads: int
    part: str
    rounds: int  # At least this many.

    def __str__(self) -> str:
        return f"{self.data} {self.files} {self.condition}: {self.engine}{f' ({self.part})' if self.part != OTHERS else ''} at {self.threads} threads"


def cells(machine: Machine) -> list[Cell]:
    """Everything that a complete set has from one machine."""
    top, found = machine.threads[0], []
    for data in machine.data:
        for files in ("v1", "v2"):
            for condition in (WARM_SESSION, FIRST_RUN):
                for engine in (*SHOWN, *COMPARED, *DEFAULTS):
                    if engine in TPCH_ONLY and data == "clickbench":
                        continue
                    if engine in DEFAULTS and (condition, files) != (WARM_SESSION, "v1"):
                        continue
                    for threads in machine.threads if condition == WARM_SESSION and engine in SHOWN else (top,):
                        rounds = 1 if engine in DEFAULTS else 3 if threads == top else 2
                        # What declared keys change is a question about main only.
                        parts = (OTHERS,) if engine not in QUIXOTE else (MAIN,) if engine == "quixote-sql-open-keys" else (MAIN, RELEASE)
                        found += [Cell(data, files, condition, engine, threads, part, rounds) for part in parts]
    return found


def trial(wanted: list[Cell]) -> list[Cell]:
    """One round with the smallest data, to find out in minutes whether every engine and every check works here.

    That is TPC-H SF 1, also on a machine whose set does not have it.
    """
    top = max(cell.threads for cell in wanted)
    return list(dict.fromkeys(replace(cell, data="tpch-1", files="v1", threads=top, rounds=1) for cell in wanted))


def rounds_needed(cell: Cell, totals: Iterable[float]) -> int:
    """One more round than planned if those that we have disagree."""
    totals = list(totals)
    disagree = len(totals) > 1 and max(totals) / min(totals) - 1 > ROUND_MARGIN
    return cell.rounds + (1 if disagree else 0)


def directory(out: Path, cell: Cell, number: int) -> Path:
    """Where one round of a cell goes. A suite writes one directory for one condition, one set of files and one commit."""
    return out / cell.condition / f"{cell.data}-{cell.files}" / f"{cell.part}-round-{number}"


def measured(checkouts: dict[str, Path], out: Path, cell: Cell) -> list[float]:
    """The totals of the rounds that are complete, from the checkout of the release or this one."""
    found = []
    for number in range(1, MOST_ROUNDS + 1):
        path = checkouts[cell.part] / directory(out, cell, number) / "suite.json"
        runs = json.loads(path.read_text())["runs"] if path.exists() else []
        name = result_name(cell.engine, cell.threads, cell.condition)
        if any(run.get("result") == name for run in runs) and (path.parent / name).exists():
            found.append(json.loads((path.parent / name).read_text())["total_median_ms"])
    return found


def data_directory(data: str, files: str) -> Path:
    """Where a checkout keeps the files, as benchmarks/README.md makes them."""
    name = "clickbench-data/partitioned" if data == "clickbench" else f"tpch-data/sf{data.removeprefix('tpch-')}"
    return Path("build") / (name + ("-v2" if files == "v2" else ""))


def commands(todo: list[Cell], number: int, out: Path, lock: Path, machine: Machine, runs: int = TIMED_RUNS) -> list[tuple[str, list[str]]]:
    """One round of these cells: for each suite the part that it belongs to, and its command."""
    by_threads: dict[tuple, list[Cell]] = {}
    for cell in todo:
        by_threads.setdefault((cell.data, cell.files, cell.condition, cell.part, cell.threads), []).append(cell)
    # One command for all thread counts at which the same engines run.
    groups: dict[tuple, list[Cell]] = {}
    for (*sweep, _), group in by_threads.items():
        groups.setdefault((*sweep, tuple(cell.engine for cell in group)), []).append(group[0])
    found = []
    for (data, files, condition, part, engines), group in groups.items():
        suite = data.split("-")[0]
        command = ["uv", "run", "--no-sync", "python", f"benchmarks/{suite}/suite.py", "--condition", condition,
                   "--data-dir", str(data_directory(data, files)), "--out-dir", str(directory(out, group[0], number)),
                   "--engines", ",".join(engines if number % 2 else reversed(engines)),
                   "--threads", ",".join(str(cell.threads) for cell in group), "--runs", str(runs),
                   "--max-background-cpus", str(machine.background_cpus), "--lock", str(lock)]
        if (number, files, group[0].threads) == (1, "v1", machine.threads[0]) and platform.system() == "Linux":
            # The clients run on Linux only: one machine is enough to see whether a script is fair. So does strace.
            command += ["--check-clients"] * (condition == WARM_SESSION and part == OTHERS) + ["--count-reads"]
        found.append((part, command))
    # Every other round goes backwards, so that a slow hour does not always meet the same engine.
    return found if number % 2 else found[::-1]


def parquet_files(checkout: Path) -> dict[Path, list[Path]]:
    """The Parquet files of each data set in a checkout."""
    sets = [path for kind in ("tpch-data", "clickbench-data") for path in sorted((checkout / "build" / kind).glob("*"))]
    return {path: sorted((path / "tables").rglob("*.parquet")) for path in sets}


@contextmanager
def beside_the_benchmark() -> Iterator[None]:
    """Run this process on the socket that the suites use, so that the files it reads go into the memory there."""
    if platform.system() != "Linux":
        yield
        return
    allowed = os.sched_getaffinity(0)
    os.sched_setaffinity(0, physical_cores(0) or allowed)
    try:
        yield
    finally:
        os.sched_setaffinity(0, allowed)  # Else the suites would see a smaller machine.


def hold_in_memory(files: list[Path], others: list[Path], memory: int) -> int:
    """Read these files into the page cache, and return the bytes that were not there.

    Where the files of all data sets do not fit, the system tends to keep the ones that a long run has
    used, and to drop the new ones again and again. So it has to let go of the others first.
    """
    mine = {(path.stat().st_dev, path.stat().st_ino) for path in files}
    others = [path for path in others if (path.stat().st_dev, path.stat().st_ino) not in mine]
    if hasattr(os, "posix_fadvise") and sum(path.stat().st_size for path in (*files, *others)) > memory / 2:
        for path in others:
            with path.open("rb") as file:
                os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    return read_missing(files)


def missing(checkouts: dict[str, Path], out: Path, wanted: list[Cell]) -> list[str]:
    """What a set still needs, in words."""
    found = []
    for cell in wanted:
        totals = measured(checkouts, out, cell)
        if (needed := rounds_needed(cell, totals)) > len(totals):
            found.append(f"{cell} has {len(totals)} of {needed} rounds")
    return found


def unchecked(checkouts: dict[str, Path], out: Path, wanted: list[Cell], machine: Machine, runs: int = TIMED_RUNS) -> list[str]:
    """Which checks beside the results of the first round are missing or bad. One run on small data says little about 5%, so there they only have to be made."""
    found = []
    for cell in wanted if platform.system() == "Linux" else ():
        if (cell.files, cell.threads) != ("v1", machine.threads[0]):
            continue
        path = checkouts[cell.part] / directory(out, cell, 1) / "suite.json"
        suite = json.loads(path.read_text()) if path.exists() else {}
        if not cell.engine.startswith(UNTRACED_ENGINES) and cell.engine not in suite.get("file_reads", {}):
            found.append(f"{cell}: nobody counted its reads")
        if cell.condition == WARM_SESSION and cell.engine in CONFIGURATIONS and CONFIGURATIONS[cell.engine].engine in WITH_CLIENT:
            check = suite.get("client_checks", {}).get(cell.engine)
            if check is None:
                found.append(f"{cell}: nobody compared our script with its own client")
            elif runs >= TIMED_RUNS and (not check["ok"] or "question" in check):
                found.append(f"{cell}: our script and its own client differ by {check['slower']:+.1%}; find out why")
    return found


def run_suite(command: list[str], checkout: Path) -> bool:
    """Whether a suite ended well. If this command has to stop, the suite stops first, and with it the engine."""
    suite = subprocess.Popen(command, cwd=checkout)
    try:
        return not suite.wait()
    finally:
        if suite.returncode is None:
            suite.terminate()
            suite.wait()


def measure(wanted: list[Cell], checkouts: dict[str, Path], out: Path, lock: Path, machine: Machine, runs: int = TIMED_RUNS) -> list[str]:
    """Run the suites until these cells are complete. Returns what is still missing."""
    memory = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    for number in range(1, MOST_ROUNDS + 1):
        todo = [cell for cell in wanted if number <= cell.rounds or number <= rounds_needed(cell, measured(checkouts, out, cell))]
        for part, command in commands(todo, number, out, lock.resolve(), machine, runs):
            sets = parquet_files(checkouts[part])
            data = checkouts[part] / command[command.index("--data-dir") + 1]
            with shared_machine(lock, None, 600.0), beside_the_benchmark():
                read = hold_in_memory(sets.pop(data), [path for files in sets.values() for path in files], memory)
            print(f"== read {read / 1e9:.1f} GB of {data.name} that were not in memory", flush=True)
            # A suite sets a result aside if the machine was busy. The second time it runs only what is missing.
            for _ in range(2):
                print("== " + " ".join(command[4:]), flush=True)
                if run_suite(command, checkouts[part]):
                    break
    return missing(checkouts, out, wanted) + unchecked(checkouts, out, wanted, machine, runs)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, required=True, help="Directory in each checkout for this set")
    parser.add_argument("--release", type=Path, help="Checkout of the last release with these benchmark scripts")
    parser.add_argument("--main", type=Path, default=REPO_ROOT, help="Checkout of the commit of main to measure, if it is not this one")
    parser.add_argument("--lock", type=Path, required=True, help="Lock file that all benchmarks on this machine share")
    parser.add_argument("--condition", choices=(WARM_SESSION, FIRST_RUN), help="Measure only one of the two conditions now")
    parser.add_argument("--part", choices=PARTS, action="append", help="Measure only this part now (repeatable)")
    parser.add_argument("--threads", type=int, action="append", help="Measure only this thread count now (repeatable)")
    parser.add_argument("--missing", action="store_true", help="Only list what the set still needs")
    args = parser.parse_args()
    stop_children_too()
    from benchmarks.tpch.harness import host_info  # Not above: it needs PyArrow, and the documentation build reads this file without it.

    out, host, checkouts = args.out, host_info(), {OTHERS: REPO_ROOT, MAIN: args.main.resolve(), RELEASE: args.release and args.release.resolve()}
    parts = args.part or PARTS
    if out.is_absolute():
        parser.error("--out is a path inside of the checkout, such as build/sweeps/2026-12")
    machine = MACHINES.get((host["cpu_model"], host["visible_cpus"]))
    if machine is None:
        parser.error(f"this machine is not in MACHINES: {host['cpu_model']!r}, {host['visible_cpus']} CPUs")
    if RELEASE in parts and not args.release:
        parser.error("the release needs --release with its checkout")
    wanted = [cell for cell in cells(machine) if args.condition in (None, cell.condition) and cell.part in parts
              and cell.threads in (args.threads or machine.threads)]
    if not wanted:
        parser.error("no part of the set on this machine fits these options")
    if args.missing:
        print("\n".join(missing(checkouts, out, wanted) + unchecked(checkouts, out, wanted, machine) or ["nothing"]))
        return
    small = trial(wanted)
    for part, data in dict.fromkeys((cell.part, data_directory(cell.data, cell.files)) for cell in (*small, *wanted)):
        if not parquet_files(checkouts[part]).get(checkouts[part] / data):
            parser.error(f"{checkouts[part] / data} has no files")
    # Beside the set, which must not count it.
    aside = out.with_name(f"{out.name}-trial")
    lacking = measure(small, checkouts, aside, args.lock, machine, runs=1)
    results = [str(path) for part in dict.fromkeys(cell.part for cell in small) if (path := checkouts[part] / aside).exists()]
    check = ["uv", "run", "--no-sync", "python", "scripts/publish_benchmarks.py", "accept", *dict.fromkeys(results)]
    if lacking or not run_suite(check, REPO_ROOT):
        sys.exit("\n".join([*lacking, "The trial failed, so nothing else was measured."]))
    print("== The trial is complete, and the page script accepts it.", flush=True)
    if lacking := measure(wanted, checkouts, out, args.lock, machine):
        sys.exit("\n".join([*lacking, "This is not complete."]))
    print("The set is complete." if wanted == cells(machine) else "This part of the set is complete.")


if __name__ == "__main__":
    main()
