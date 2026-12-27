"""Time five queries over tables of 1,000 and 100 rows, their planning and their running apart.

What such a query costs is what every query costs. A benchmark with large tables does not show it: when the running of
these five took half as long again as before, TPC-H and ClickBench stayed the same.

The bot in tpch/pr_smoke.py runs this for base and head in turns. By hand, with the Python of an installed build:
    python benchmarks/small_queries.py --threads 1 8
It prints JSON: for each number of threads and each query, the median microseconds of both parts. A wrong answer ends it.
"""
from __future__ import annotations

import argparse
import json
import statistics
import time

import pyarrow as pa
import quixote as qe

QUERIES = {
    "SELECT 1": "SELECT 1 AS x",
    "one row": "SELECT v FROM t WHERE k = 500",
    "group": "SELECT s, count(*) AS c, sum(v) AS a FROM t GROUP BY s",
    "join": "SELECT count(*) AS c FROM t JOIN u ON t.k = u.k WHERE u.w < 50",
    "top 10": "SELECT k, v FROM t ORDER BY v DESC, k LIMIT 10",
}
# In any order. `v` is 7 * k % 100, and `s` is the letter n with k % 50.
ANSWERS = {
    "SELECT 1": [(1,)],
    "one row": [(0,)],
    "group": sorted((f"n{i}", 20, 10 * (7 * i % 100 + (7 * i + 50) % 100)) for i in range(50)),
    "join": [(50,)],
    "top 10": [(k, 99) for k in range(57, 1000, 100)],
}


def measure(threads: int, runs: int) -> dict[str, dict[str, float]]:
    out = {}
    with qe.Runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
        rows = range(1000)
        session.register("t", pa.table({"k": rows, "v": [i * 7 % 100 for i in rows], "s": [f"n{i % 50}" for i in rows]}))
        session.register("u", pa.table({"k": range(0, 1000, 10), "w": range(100)}))
        for name, sql in QUERIES.items():
            table = pa.table(session.sql(sql).collect())
            if sorted(zip(*(column.to_pylist() for column in table.columns))) != ANSWERS[name]:
                raise SystemExit(f"wrong answer to {sql!r} with {threads} threads: {table.to_pylist()}")
            plan, run = [], []
            for _ in range(runs):
                start = time.perf_counter()
                query = session.sql(sql)
                planned = time.perf_counter()
                query.collect()
                run.append(time.perf_counter() - planned)
                plan.append(planned - start)
            out[name] = {"plan": statistics.median(plan) * 1e6, "run": statistics.median(run) * 1e6}
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--threads", type=int, nargs="+", default=[1, 8])
    parser.add_argument("--runs", type=int, default=300, help="of each query with each number of threads")
    args = parser.parse_args()
    print(json.dumps({threads: measure(threads, args.runs) for threads in args.threads}))


if __name__ == "__main__":
    main()
