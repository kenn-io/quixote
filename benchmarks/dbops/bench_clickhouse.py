"""Time `clickhouse local` on the grouping and join questions of spec.py.

Usage:
  uv run --no-sync python benchmarks/dbops/bench_clickhouse.py \\
    --data-dir /dev/shm/dbops/grouping-1e7-k100 --threads 8 --out clickhouse-8t.json

One process loads the tables and answers all queries, with the same statements as
bench_chdb.py. The times are those that ClickHouse's own client prints, in whole
milliseconds. benchmarks/README.md says how to get the client.
"""
from __future__ import annotations

import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks import clients
from benchmarks.dbops import clickhouse, harness
from benchmarks.dbops.clickhouse import MEMORY, MERGE_TREE
from benchmarks.dbops.spec import ALL_DATA_SETS


def main() -> None:
    parser = harness.parser(__doc__)
    parser.add_argument("--storage", choices=(MEMORY, MERGE_TREE), default=MEMORY)
    parser.add_argument("--client", type=Path, help="Path to the clickhouse binary")
    args = parser.parse_args()
    client = clients.ClickHouse({}, args.threads, path=args.client)
    data = ALL_DATA_SETS[json.loads((args.data_dir / "manifest.json").read_text())["dataset"]]
    queries = harness.chosen_queries(data.name, args.queries)
    if args.answers:
        args.answers.mkdir(parents=True, exist_ok=True)

    script = clickhouse.settings(args.threads)
    loading = [clickhouse.load(table, (args.data_dir / f"{table}.parquet").resolve(), args.types, args.storage) for table in data.tables]
    script += loading
    for query in queries:
        script += [clickhouse.FORGET, clickhouse.answer(query)] * (args.runs + 1)
        script.append("SELECT count() FROM answer")
        if args.answers:
            script.append(clickhouse.save((args.answers / f"{query.id}.parquet").resolve()))
    with tempfile.TemporaryDirectory(prefix="dbops-clickhouse-") as folder:
        file = Path(folder) / "script.sql"
        file.write_text(";\n".join(script) + ";\n")
        done = subprocess.run(client.command(file, Path(folder)), capture_output=True, text=True, env=client.environment())
    times = [float(seconds) * 1e3 for seconds in re.findall(client.seconds, done.stderr)]
    if done.returncode or len(times) != len(script):
        raise SystemExit(f"clickhouse local failed ({done.returncode}): {done.stderr[-2000:]}")

    spent = dict(zip(range(len(script)), times))
    start = len(clickhouse.settings(args.threads))
    loaded = {table: spent[start + i] for i, table in enumerate(data.tables)}
    place, answers = start + len(loading), []
    for query, rows in zip(queries, map(int, done.stdout.split())):
        runs = [spent[place + 2 * i + 1] for i in range(args.runs + 1)]
        answers.append({"query": query.id, **harness.times_of(runs, rows)})
        place += 2 * (args.runs + 1) + 1 + bool(args.answers)
    harness.write_report(args, "clickhouse-local", client.version(),
                         {"answer": "table of the Memory engine", "storage": args.storage}, loaded, answers)


if __name__ == "__main__":
    main()
