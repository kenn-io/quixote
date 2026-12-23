# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "duckdb==2.0.1",
#   "duckdb-cli==2.0.1",
#   "pyarrow==26.0.0",
# ]
# ///
"""Time DuckDB or DataFusion through its own command-line client.

Usage:
  uv run --no-project benchmarks/bench_client.py --benchmark tpch \\
    --data-dir build/tpch-data/sf1.0 --configuration duckdb-metadata-cache \\
    --threads 8 --runs 3 --out duckdb-client.json

The suites run this beside our Python script for the same configuration and
compare the two (`--check-clients`). It checks every answer as well.

If our script is too slow, `--plain` times the same queries with the engine's Python
package and nothing of ours (plain_datafusion.py), and shows whether our script is
the cause. If it is not, the numbers go into EXPLAINED below.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import importlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys

import pyarrow as pa

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import clients
from benchmarks.engines import CONFIGURATIONS
from benchmarks.tpch.cpus import stop_children_too

# A total may be this much slower through our script than through the client, and a
# query of 100 ms or more this much. For DuckDB and DataFusion we measured at most
# 2% and 19% at 64 threads.
TOTAL_MARGIN, QUERY_MARGIN, SHORTEST_MS = 0.05, 0.30, 100.0
CLIENTS = {"duckdb": clients.DuckDB, "datafusion": clients.DataFusion}
PLAIN = {"datafusion": "benchmarks/plain_datafusion.py"}


@dataclass(frozen=True)
class Explanation:
    """Why our script and the client differ although the script is not the cause: seconds for the whole suite."""
    script_s: float
    client_s: float
    plain_s: float  # The Python package with nothing of ours (--plain).
    where: str
    why: str
    limit: float = TOTAL_MARGIN  # How much slower our script may be. Close to what was measured, so that a new mistake still shows.

    def __str__(self) -> str:
        return (f"the Python package takes as long without our script: script {self.script_s:.2f} s, plain package "
                f"{self.plain_s:.2f} s, client {self.client_s:.2f} s ({self.where}). {self.why}")


# DataFusion's Python package stays on version 2 of the memory allocator mimalloc, and the client has a newer
# one. We built the client with version 2 and changed nothing else. ClickBench Q34 then took 0.88 s, as from
# Python, and not 0.78 s. TPC-H Q6 took 0.98 s and not 1.27 s; from Python it takes 0.80 s. The plans, the
# settings and the bytes read are the same.
MIMALLOC = "The two contain different versions of the memory allocator."

# By benchmark, engine and version. The next version has to pass or be explained again.
EXPLAINED = {
    ("clickbench", "datafusion", "56.0.0"): Explanation(
        script_s=10.82, client_s=10.30, plain_s=10.81, where="with filter pushdown, 64 threads, EPYC 7763", why=MIMALLOC, limit=0.07),
    ("tpch", "datafusion", "56.0.0"): Explanation(
        script_s=26.94, client_s=31.32, plain_s=26.88, where="SF 100 with filter pushdown, 64 threads, EPYC 7763", why=MIMALLOC),
}


def compare(benchmark: str, ours: dict, client: dict) -> dict:
    """What a suite records about one engine: both totals, and which queries our script slows down."""
    # A Python package can contain a later version of the engine than its own number says.
    library = ours.get("settings", {}).get("library", ours["version"])
    if library != client["version"]:
        raise ValueError(f"{ours['engine']}: our script runs version {library}, but the client is {client['version']}")
    if any(q["status"] != "pass" for report in (ours, client) for q in report["queries"]):
        raise ValueError(f"{ours['engine']}: a query failed, so there is nothing to compare")
    theirs = {q["query"]: q["median_ms"] for q in client["queries"]}
    mine = {q["query"]: q["median_ms"] for q in ours["queries"]}
    if set(mine) != set(theirs):
        raise ValueError(f"{ours['engine']}: the script and the client ran different queries")
    if not sum(theirs.values()):
        raise ValueError(f"{ours['engine']}: the client measured no time at all; use more data")
    slower = sum(mine.values()) / sum(theirs.values()) - 1.0
    queries = sorted(q for q, ms in theirs.items() if ms >= SHORTEST_MS and mine[q] / ms - 1.0 > QUERY_MARGIN)
    family = CONFIGURATIONS[ours["engine"]].engine
    explained = EXPLAINED.get((benchmark, family, library)) if abs(slower) > TOTAL_MARGIN else None
    # A client that is much slower than our script may run something else, and would not show a slow script.
    question = slower < -TOTAL_MARGIN and not explained
    return {
        "engine": ours["engine"],
        "threads": ours["threads"],
        "version": ours["version"],
        "client_version": client["version"],
        "script_ms": round(sum(mine.values()), 1),
        "client_ms": round(sum(theirs.values()), 1),
        "slower": round(slower, 4),
        "slow_queries": queries,
        **({"explained": str(explained), "limit": explained.limit} if explained else {}),
        **({"question": "why is the client so much slower? It may run with other settings, or be built in another way"} if question else {}),
        "ok": slower <= (explained.limit if explained else TOTAL_MARGIN) and not queries,
    }


def time_plain(engine: str, tables: dict[str, str], queries: dict[int, str], options: dict[str, str],
               threads: int, runs: int) -> dict:
    """The times of the engine's Python package in a program that contains nothing of ours."""
    job = {"threads": threads, "runs": runs, "options": options, "tables": tables,
           "queries": {f"Q{qid:02d}": sql.strip().rstrip(";") for qid, sql in queries.items()}}
    done = subprocess.run(["uv", "run", "--no-project", PLAIN[engine]], cwd=REPO_ROOT, input=json.dumps(job), text=True,
                          stdout=subprocess.PIPE, check=True, env={**os.environ, "TOKIO_WORKER_THREADS": str(threads)})
    result = json.loads(done.stdout)
    medians = {query: statistics.median(samples) for query, samples in result["samples_ms"].items()}
    return {"engine": f"{engine} (Python package, nothing of ours)", "version": result["version"], "threads": threads, "runs": runs,
            "answers": "not checked", "options": options, "total_median_ms": round(sum(medians.values()), 3),
            "queries": [{"query": query, "median_ms": round(ms, 3), "samples_ms": [round(x, 3) for x in result["samples_ms"][query]]}
                        for query, ms in medians.items()]}


def normalize(actual: pa.Table, expected: pa.Table, normalize_sql_result) -> pa.Table:
    """Undo what saving an answer to a Parquet file changed, then compare as usual."""
    if not actual.num_columns:
        return expected.schema.empty_table()
    for i, field in enumerate(expected.schema):
        # DuckDB writes a 128-bit integer as a double.
        if pa.types.is_decimal(field.type) and pa.types.is_floating(actual.schema.field(i).type):
            actual = actual.set_column(i, actual.schema.field(i).name, actual.column(i).cast(field.type))
    return normalize_sql_result(actual, expected)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--benchmark", choices=("tpch", "clickbench"), required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--configuration", required=True,
                        choices=[name for name, c in CONFIGURATIONS.items() if c.engine in CLIENTS])
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--queries", help="Comma-separated query numbers")
    parser.add_argument("--client", type=Path, help="Path to the client")
    parser.add_argument("--plain", action="store_true", help="Time the engine's Python package without our script, not the client")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    stop_children_too()

    harness = importlib.import_module(f"benchmarks.{args.benchmark}.harness")
    configuration = CONFIGURATIONS[args.configuration]
    data_dir = args.data_dir.resolve()
    if args.benchmark == "tpch":
        from benchmarks.tpch.spec import TPCH_TABLES

        queries = harness.load_tpch_sql_queries()
        tables = {name: (data_dir / "tables" / f"{name}.parquet").as_posix() for name in TPCH_TABLES}
    else:
        from benchmarks.clickbench.spec import CLICKBENCH_SPECS, query_sql

        length = {"byte_length_fn": "STRLEN"} if configuration.engine == "duckdb" else {}
        queries = {qid: query_sql(qid, **length) for qid in CLICKBENCH_SPECS}
        files = harness.hits_parquet_glob(data_dir)
        # DataFusion takes the directory, as in bench_datafusion.py.
        tables = {"hits": files if configuration.engine == "duckdb" else files.removesuffix("*.parquet")}
    if args.plain:
        if configuration.engine not in PLAIN:
            parser.error(f"--plain knows {', '.join(PLAIN)}")
        chosen = harness.parse_queries(args.queries) or sorted(queries)
        report = time_plain(configuration.engine, tables, {qid: queries[qid] for qid in chosen}, configuration.options, args.threads, args.runs)
        print(f"{report['engine']} {report['version']} {args.threads}t: total={report['total_median_ms'] / 1e3:.2f} s")
        if args.out:
            args.out.write_text(json.dumps(report, indent=2) + "\n")
        return
    client = CLIENTS[configuration.engine](tables, args.threads, configuration.options, args.client)
    records = harness.time_queries(
        data_dir,
        measure=lambda qid, runs: client.measure(queries[qid].strip().rstrip(";"), runs),
        runs=args.runs,
        queries=harness.parse_queries(args.queries),
        normalize=lambda actual, expected: normalize(actual, expected, harness.normalize_sql_result),
    )
    harness.write_report(harness.build_report(
        engine=f"{args.configuration}-client", version=client.version(), data_dir=data_dir, threads=args.threads,
        runs=args.runs, records=records, settings={"options": configuration.options}), args.out)


if __name__ == "__main__":
    main()
