"""Run the grouping and join questions of spec.py with every engine, in rounds.

Usage:
  uv run --no-sync python benchmarks/dbops/suite.py --data-dir /dev/shm/dbops --rows 1e7 \\
    --out-dir build/dbops-results --threads 64 --rounds 3

A round asks every engine all questions about every data set, one engine after the other, and
starts with another engine each time. Each engine runs once with the plain types and once with
those of its makers, where it has some. Results go to
`round-<n>/<data set>/<engine>-<types>-<threads>t.json`, and a second call goes on where the
first one stopped. The first round writes the answers as well, and check.py compares them;
that takes no time from any query.

On Linux with `numactl`, each engine is bound to the first cores of `--numa-node` and to the
memory beside them. `suite.py --report DIR` prints the tables of results that are there.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import json
from pathlib import Path
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.dbops.harness import OWN, PLAIN
from benchmarks.dbops.spec import ALL_DATA_SETS, QUERIES, data_sets
from benchmarks.tpch.cpus import busy_cpu_seconds, children_cpu_seconds, physical_cores, shared_machine, socket_cpus, stop_children_too
from benchmarks.tpch.suite import host_environment, run_engine, runner_environment, source_revision

IN_PROJECT, ALONE = ["uv", "run", "--no-sync", "python"], ["uv", "run", "--no-project"]
# How to run each engine, and whether its makers chose other types for db-benchmark.
DEVELOPMENT = REPO_ROOT / "build" / "duckdb-dev" / "bin" / "python"
ENGINES = {
    "quixote": (IN_PROJECT, False),
    "duckdb": (ALONE, True),
    "duckdb-dev": ([str(DEVELOPMENT)], True),
    "datafusion": (ALONE, True),
    "polars": (ALONE, True),
    "chdb": (ALONE, True),
    "clickhouse": (IN_PROJECT, True),
}
NAMES = {"quixote": "Quixote", "duckdb": "DuckDB", "duckdb-dev": "DuckDB, development build", "datafusion": "DataFusion", "polars": "Polars",
         "chdb": "chDB", "clickhouse": "ClickHouse local"}


def result_path(out_dir: Path, number: int, data: str, engine: str, types: str, threads: int) -> Path:
    return out_dir / f"round-{number}" / data / f"{engine}-{types}-{threads}t.json"


def check(data_dir: Path, answers: Path, engine: str, threads: int) -> str:
    """`right`, or what check.py found."""
    done = subprocess.run([*IN_PROJECT, "benchmarks/dbops/check.py", "--data-dir", str(data_dir), "--answers", str(answers),
                           "--threads", str(threads), *(["--empty-sum-is-zero"] if engine == "polars" else [])],
                          cwd=REPO_ROOT, env=runner_environment(), capture_output=True, text=True)
    wrong = [line.strip() for line in done.stdout.splitlines() if not line.endswith(" right")]
    return "right" if done.returncode == 0 else "; ".join(wrong) or done.stderr[-500:]


def run_one(args: argparse.Namespace, data: str, engine: str, types: str, threads: int, out: Path, answers: Path | None) -> str | None:
    """Runs one engine on one data set. Returns why there is no result, or None."""
    how, _ = ENGINES[engine]
    command = [*how, f"benchmarks/dbops/bench_{engine.removesuffix('-dev')}.py", "--data-dir", str(args.data_dir / data), "--threads", str(threads),
               "--runs", str(args.runs), "--types", types, "--out", str(out.with_suffix(".tmp"))]
    if answers:
        command += ["--answers", str(answers)]
    pinned = physical_cores(args.numa_node)[:threads] if args.pin else []
    if pinned:
        command = ["numactl", f"--physcpubind={','.join(map(str, pinned))}", f"--membind={args.numa_node}", *command]
    watched = socket_cpus(pinned)
    out.parent.mkdir(parents=True, exist_ok=True)
    with shared_machine(args.lock, None, 0) as (_, lock):
        busy, own, began = busy_cpu_seconds(watched), children_cpu_seconds(), time.monotonic()
        try:
            finished = run_engine(command, runner_environment(), args.run_timeout, lock)
        except subprocess.CalledProcessError as error:
            return error.stderr
        elapsed, after = time.monotonic() - began, busy_cpu_seconds(watched)
    if not finished:
        return f"stopped after {args.run_timeout} seconds"
    report = json.loads(out.with_suffix(".tmp").read_text())
    others = None if busy is None or after is None else max(0.0, after - busy - (children_cpu_seconds() - own)) / elapsed
    report |= {"command": command, "elapsed_s": round(elapsed, 2), "other_busy_cpus": None if others is None else round(others, 3)}
    out.with_suffix(".tmp").write_text(json.dumps(report, indent=2) + "\n")
    return None


def report_tables(out_dir: Path) -> str:
    """For each data set and number of threads: the median over the rounds, in milliseconds."""
    found: dict[tuple[str, int], dict[tuple[str, str], list[dict]]] = defaultdict(lambda: defaultdict(list))
    for path in sorted(out_dir.glob("round-*/*/*.json")):
        result = json.loads(path.read_text())
        engine = path.name.removesuffix(f"-{result['types']}-{result['threads']}t.json")
        found[result["dataset"], result["threads"]][engine, result["types"]].append(result)
    places = {name: place for place, name in enumerate(ALL_DATA_SETS)}
    lines = []
    for (data, threads), rows in sorted(found.items(), key=lambda item: (places[item[0][0]], -item[0][1])):
        queries = [q for q in QUERIES if q.startswith(ALL_DATA_SETS[data].task[0])]
        lines += [f"### {data}, {threads} threads, ms", "", "| Engine | Rounds | " + " | ".join(queries) + " | Sum | Loading |",
                  "|---|---:|" + "---:|" * (len(queries) + 2)]
        for engine, types in sorted(rows, key=lambda row: (list(ENGINES).index(row[0]), row[1] == OWN)):
            results = rows[engine, types]
            cells: list[float | None] = []
            for query in queries:
                times = [entry["median_ms"] for result in results for entry in result["queries"] if entry["query"] == query and "error" not in entry]
                cells.append(statistics.median(times) if len(times) == len(results) else None)
            total = None if None in cells else sum(cell for cell in cells if cell is not None)
            loading = statistics.median(sum(result["load_ms"].values()) for result in results)
            shown = ["failed" if cell is None else f"{cell:,.0f}" for cell in (*cells, total)]
            version = "/".join(sorted({result["version"] for result in results}))
            lines.append(f"| {NAMES[engine]} {version}{', own types' * (types == OWN)} | {len(results)} | " + " | ".join(shown) + f" | {loading:,.0f} |")
        lines.append("")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--report", type=Path, metavar="DIR", help="Only print the tables of these results")
    parser.add_argument("--data-dir", type=Path, help="The folder of generate.py")
    parser.add_argument("--rows", default="1e7", help="Sizes, comma-separated: 1e7,1e8")
    parser.add_argument("--sets", help="Only these data sets, comma-separated")
    parser.add_argument("--engines", default=",".join(name for name in ENGINES if name != "duckdb-dev"),
                        help="Add duckdb-dev for a development build of DuckDB in build/duckdb-dev")
    parser.add_argument("--types", choices=("both", PLAIN, OWN), default="both")
    parser.add_argument("--threads", default="8", help="Comma-separated")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--runs", type=int, default=3, help="Timed runs of each query after its first one")
    parser.add_argument("--run-timeout", type=float, default=1800, help="Seconds for one engine and data set")
    parser.add_argument("--out-dir", type=Path)
    parser.add_argument("--numa-node", type=int, default=0)
    parser.add_argument("--no-pin", dest="pin", action="store_false")
    parser.add_argument("--lock", type=Path, help="A file to lock while an engine runs, if others measure here too")
    args = parser.parse_args()
    if args.report:
        print(report_tables(args.report))
        return
    if not args.data_dir or not args.out_dir:
        parser.error("--data-dir and --out-dir are needed")
    engines, threads = args.engines.split(","), [int(count) for count in args.threads.split(",")]
    if unknown := set(engines) - set(ENGINES):
        parser.error(f"unknown engines: {', '.join(sorted(unknown))}")
    chosen = args.sets.split(",") if args.sets else [data.name for rows in args.rows.split(",") for data in data_sets(int(float(rows)))]
    if "duckdb-dev" in engines and not DEVELOPMENT.exists():
        parser.error("no build/duckdb-dev; benchmarks/README.md says how to make it")
    if missing := [data for data in chosen if not (args.data_dir / data / "manifest.json").exists()]:
        parser.error(f"no data for {', '.join(missing)}; run generate.py first")
    args.pin = args.pin and shutil.which("numactl") is not None
    if args.pin and len(physical_cores(args.numa_node)) < max(threads):
        parser.error(f"NUMA node {args.numa_node} has only {len(physical_cores(args.numa_node))} cores for this process")
    stop_children_too()
    args.data_dir, args.out_dir = args.data_dir.resolve(), args.out_dir.resolve()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    (args.out_dir / "suite.json").write_text(json.dumps(
        {"benchmark": "dbops", "source": source_revision(), "host": host_environment(), "pinned": args.pin, "runs": args.runs}, indent=2) + "\n")

    kinds = [(engine, types) for engine in engines for types in (PLAIN, OWN)
             if args.types in ("both", types) and (types == PLAIN or ENGINES[engine][1])]
    failed = []
    for number in range(1, args.rounds + 1):
        turn = (number - 1) * len(kinds) // args.rounds
        for count in threads:
            for data in chosen:
                for engine, types in kinds[turn:] + kinds[:turn]:
                    out = result_path(args.out_dir, number, data, engine, types, count)
                    if out.exists():
                        continue
                    print(f"\n==> round {number}, {data}, {engine}, {types} types, {count} threads", flush=True)
                    with tempfile.TemporaryDirectory(prefix="dbops-answers-", dir=args.data_dir) as folder:
                        wanted = Path(folder) if number == 1 and count == threads[0] else None
                        problem = run_one(args, data, engine, types, count, out, wanted)
                        if not problem and wanted:
                            verdict = check(args.data_dir / data, wanted, engine, count)
                            print(f"answers: {verdict}", flush=True)
                            problem = None if verdict == "right" else f"wrong answers: {verdict}"
                    if problem:
                        failed.append(f"round {number}, {data}, {engine}, {types} types, {count} threads: {problem}")
                        out.with_suffix(".tmp").unlink(missing_ok=True)
                        print(failed[-1], file=sys.stderr, flush=True)
                    else:
                        out.with_suffix(".tmp").rename(out)
    (args.out_dir / "tables.md").write_text(report_tables(args.out_dir))
    print(f"\nTables: {args.out_dir / 'tables.md'}")
    if failed:
        raise SystemExit("Without a result:\n" + "\n".join(failed))


if __name__ == "__main__":
    main()
