"""What the scripts of all engines share: loading, the clock, and the report."""
from __future__ import annotations

import argparse
from collections.abc import Sequence
import gc
import json
from pathlib import Path
import statistics
import sys
import time
from typing import Any, Protocol

from benchmarks.dbops.spec import ALL_DATA_SETS, Query, queries_of

PLAIN, OWN = "plain", "own"  # The same types for every engine, or those that its makers chose for this benchmark.
FEW_TEXTS = {"g": ("id1", "id2"), "x": ("id4", "id5"), "small": ("id4",), "medium": ("id4", "id5"), "big": ("id4", "id5")}


class Engine(Protocol):
    def load(self, table: str, path: Path) -> None:
        """Puts a table into the memory of the engine."""

    def run(self, query: Query) -> int:
        """Answers a query, keeps the whole answer in memory and says how many rows it has."""

    def forget(self) -> None:
        """Lets go of the last answer. No clock runs."""

    def save(self, path: Path) -> None:
        """Writes the last answer as a Parquet file, for check.py. No clock runs."""


def parser(description: str | None) -> argparse.ArgumentParser:
    out = argparse.ArgumentParser(description=description, formatter_class=argparse.RawDescriptionHelpFormatter)
    out.add_argument("--data-dir", type=Path, required=True, help="One data set of generate.py, such as .../grouping-1e7-k100")
    out.add_argument("--threads", type=int, default=8)
    out.add_argument("--runs", type=int, default=3, help="Timed runs of each query after its first one")
    out.add_argument("--queries", help="Comma-separated, for example g1,g8")
    out.add_argument("--types", choices=(PLAIN, OWN), default=PLAIN)
    out.add_argument("--answers", type=Path, help="Write the answers into this folder, for check.py")
    out.add_argument("--out", type=Path)
    return out


def chosen_queries(dataset: str, names: str | None) -> Sequence[Query]:
    queries = queries_of(ALL_DATA_SETS[dataset].task)
    if names is None:
        return queries
    wanted = names.split(",")
    if unknown := set(wanted) - {q.id for q in queries}:
        raise SystemExit(f"{dataset} has no queries {', '.join(sorted(unknown))}")
    return [q for q in queries if q.id in wanted]


def measure(engine: Engine, name: str, version: str, args: argparse.Namespace, settings: dict[str, Any]) -> None:
    manifest = json.loads((args.data_dir / "manifest.json").read_text())
    data = ALL_DATA_SETS[manifest["dataset"]]
    loaded, answers = {}, []
    for table in data.tables:
        began = time.perf_counter()
        engine.load(table, args.data_dir / f"{table}.parquet")
        loaded[table] = (time.perf_counter() - began) * 1e3
    for query in chosen_queries(data.name, args.queries):
        entry: dict[str, Any] = {"query": query.id}
        times = []
        try:
            for _ in range(args.runs + 1):
                engine.forget()
                gc.collect()
                began = time.perf_counter()
                rows = engine.run(query)
                times.append((time.perf_counter() - began) * 1e3)
                if entry.setdefault("rows", rows) != rows:
                    raise RuntimeError(f"{entry['rows']} rows at first and {rows} later")
            entry |= times_of(times, rows)
            if args.answers:
                args.answers.mkdir(parents=True, exist_ok=True)
                engine.save(args.answers / f"{query.id}.parquet")
        except Exception as error:  # One query that fails leaves the others their times.
            entry["error"] = f"{type(error).__name__}: {str(error).splitlines()[0][:300]}"
        answers.append(entry)
    write_report(args, name, version, settings, loaded, answers)


def times_of(times: list[float], rows: int) -> dict[str, Any]:
    """The first run of a query, and the later ones, in milliseconds."""
    return {"rows": rows, "first_ms": times[0], "runs_ms": times[1:], "median_ms": statistics.median(times[1:] or times)}


def write_report(args: argparse.Namespace, name: str, version: str, settings: dict[str, Any],
                 loaded: dict[str, float], answers: list[dict[str, Any]]) -> None:
    manifest = json.loads((args.data_dir / "manifest.json").read_text())
    for entry in answers:
        shown = entry.get("error") or f"{entry['median_ms']:9.1f} ms, first {entry['first_ms']:9.1f} ms, {entry['rows']:,} rows"
        print(f"{entry['query']:>4} {shown}", file=sys.stderr, flush=True)
    failed = [entry["query"] for entry in answers if "error" in entry]
    report = {
        "benchmark": "dbops", "dataset": manifest["dataset"], "tables": manifest["tables"], "engine": name, "version": version,
        "threads": args.threads, "types": args.types, "runs": args.runs, "settings": settings,
        "load_ms": loaded, "queries": answers, "failed": failed,
        "total_median_ms": None if failed else sum(entry["median_ms"] for entry in answers),
    }
    text = json.dumps(report, indent=2)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n")
    else:
        print(text)


def key_columns(table: str) -> tuple[str, ...]:
    """The texts of a table that take few values. Makers often give them a type of their own."""
    return FEW_TEXTS[table]
