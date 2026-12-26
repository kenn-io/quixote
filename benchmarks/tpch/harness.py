"""Shared timing, verification and report format for the TPC-H engine runners.

Each runner supplies one callable per query that executes it and returns a
`pyarrow.Table`. The harness checks the first (warmup) result against the
dataset's golden output, then times `runs` further executions. Reports use one
JSON shape so `suite.py` and the chart renderer can read every engine alike.
"""
from __future__ import annotations

from collections.abc import Callable, Sequence
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq

from benchmarks import file_reads, first_run as first_runs
from benchmarks.conditions import FIRST_RUN, WARM_SESSION
from benchmarks.failures import failure, in_seconds, say_failures, total_ms
from benchmarks.kept_queries import KeptQueries
from benchmarks.tpch.compare import compare_tables
from benchmarks.tpch.cpus import Turns
from benchmarks.tpch.spec import TPCH_SPECS, TPCH_TABLES

Normalizer = Callable[[pa.Table, pa.Table], pa.Table]


def load_tpch_sql_queries() -> dict[int, str]:
    import duckdb

    with duckdb.connect(":memory:", config={"threads": "1"}) as con:
        try:
            con.load_extension("tpch")
        except duckdb.Error:
            con.install_extension("tpch")
            con.load_extension("tpch")
        queries = dict(con.execute("SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr").fetchall())
    if set(queries) != set(range(1, 23)):
        raise RuntimeError(f"expected 22 TPC-H SQL queries from DuckDB, got {sorted(queries)}")
    return queries


def normalize_sql_result(actual: pa.Table, expected: pa.Table) -> pa.Table:
    """Align SQL engine output types and generated aggregate names with the golden file.

    DuckDB returns HUGEINT sums as decimal(38, 0) where the golden Parquet stores
    DOUBLE, DataFusion returns Utf8View strings, and DataFusion names unaliased
    aggregates with table qualifiers. Applied after timing, before comparison.
    """
    cols = []
    names = []
    for i in range(actual.num_columns):
        col = actual.column(i)
        exp_field = expected.schema.field(i)
        if pa.types.is_string_view(col.type):
            col = col.cast(pa.string())
        elif (pa.types.is_decimal(col.type) or pa.types.is_integer(col.type)) and pa.types.is_floating(
            exp_field.type
        ):
            col = col.cast(exp_field.type)
        cols.append(col)
        name = actual.schema.field(i).name
        if name != exp_field.name and "(" in name and "(" in exp_field.name:
            name = exp_field.name
        names.append(name)
    return pa.table(cols, names=names)


def load_manifest(data_dir: Path) -> dict:
    return json.loads((data_dir / "manifest.json").read_text())


def dataset_origin(data_dir: Path) -> dict:
    """Which table files a dataset has, and which dataset prepare_parquet.py made them from.

    Two machines can hold the same table files with other reference answers, because
    an answer written twice is not the same file. So this hash covers the tables only.
    """
    raw = (data_dir / "manifest.json").read_bytes()
    manifest = json.loads(raw)
    rewrite, tables = manifest.get("rewrite"), manifest.get("tables") or {}
    files = tables["hits"]["files"] if "hits" in tables else tables.values()
    names = sorted((f["file"], f["sha256"]) for f in files)
    return {
        "files_sha256": hashlib.sha256(json.dumps(names).encode()).hexdigest(),
        "manifest_sha256": hashlib.sha256(raw).hexdigest(),
        "rewrite": {k: rewrite[k] for k in ("source_manifest_sha256", "writer", "parquet_version")} if rewrite else None,
    }


def cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or platform.machine()


def visible_cpus() -> int:
    if hasattr(os, "sched_getaffinity"):
        return len(os.sched_getaffinity(0))
    return os.cpu_count() or 0


def host_info() -> dict:
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_model": cpu_model(),
        "visible_cpus": visible_cpus(),
        "python": platform.python_version(),
    }


def time_runs(execute: Callable[[], pa.Table], runs: int, query: str = "") -> list[float]:
    """Milliseconds until each result is complete. Freeing the result is not timed."""
    samples_ms: list[float] = []
    for _ in range(runs):
        with file_reads.marks(query):
            t0 = time.perf_counter()
            result = execute()
            samples_ms.append((time.perf_counter() - t0) * 1000.0)
        del result
    return samples_ms


def warm_times(samples_ms: list[float]) -> dict:
    """What a runner reports for the timed runs of one query in a warm session."""
    return {"median_ms": round(statistics.median(samples_ms), 3), "min_ms": round(min(samples_ms), 3),
            "samples_ms": [round(s, 3) for s in samples_ms]}


def unless_default(value: str | int) -> str | int | None:
    """A setting of a Quixote runtime. "default" is what a program gets that does not name it."""
    return None if value == "default" else value


def io_threads(text: str) -> str | int:
    """The --io-threads option: a number, or "default"."""
    return text if text == "default" else int(text)


def limits(runtime, session) -> dict[str, int]:
    """What the settings of a Quixote runtime came to on this host."""
    return {"io_threads": runtime.io_threads, "memory_limit_bytes": runtime.memory_limit,
            "query_memory_limit_bytes": session.query_memory_limit}


def time_queries(
    data_dir: Path,
    execute: Callable[[int], pa.Table] | None = None,
    *,
    runs: int,
    register: Callable[[Sequence[str]], None] | None = None,
    first_run: bool = False,
    measure: Callable[[int, int], tuple[pa.Table, list[float]]] | None = None,
    measure_first: Callable[[int], tuple[pa.Table, dict]] | None = None,
    queries: list[int] | None = None,
    normalize: Normalizer | None = None,
    rel_tol: float = 1e-5,
    abs_tol: float = 1e-5,
) -> list[dict]:
    """Verify then time each query. One that fails or has a wrong answer gets a record with the error, and the next one runs.

    `register(tables)` makes tables known to the engine. In a warm session that is all of
    them, before any timer starts. A `first_run` is one query: the clock covers registering
    its tables and running it, and the answer is checked afterwards.

    Clients that time themselves pass `measure(query, runs)` in place of `execute`. It
    returns the first answer and the milliseconds of the runs after it. For a first run
    `measure_first(query)` returns the answer and `first_run.times`.
    """
    if runs < 1:
        raise ValueError("runs must be at least 1")
    records: list[dict] = []
    turns = Turns.from_environment()
    selected = queries or sorted(TPCH_SPECS)
    first_runs.check(first_run, selected, runs)
    register = register or (lambda tables: None)
    if not first_run:
        register(TPCH_TABLES)
    kept = KeptQueries.from_environment()
    for qid in selected:
        qname = f"Q{qid:02d}"
        if qname in kept.records:
            records.append(kept.records[qname])
            continue
        golden = pq.read_table(data_dir / "golden" / f"q{qid:02d}.parquet")
        # A machine that is never quiet ends the run. Only a query's own failure is recorded.
        failed: dict = {}
        with turns.query(last=qid == selected[-1]) as turn:
            try:
                if not first_run:
                    answer, samples_ms = measure(qid, runs) if measure else (execute(qid), [])
                elif measure_first:
                    answer, times = measure_first(qid)
                else:
                    answer, times = first_runs.measure(qname, lambda: register(TPCH_SPECS[qid].tables), lambda: execute(qid))
                actual = normalize(answer, golden) if normalize else answer
                cmp = compare_tables(actual, golden, TPCH_SPECS[qid], rel_tol=rel_tol, abs_tol=abs_tol)
                if not cmp.ok:
                    raise RuntimeError(f"{qname} mismatch against golden output: {cmp.error}")
                if not first_run:
                    samples_ms = samples_ms or time_runs(lambda: execute(qid), runs, qname)
                    times = warm_times(samples_ms)
            except Exception as exc:
                failed = failure(qname, exc)
        if failed:
            records.append({**failed, **({"turn": turn} if turn else {})})
            continue
        records.append({"query": qname, "status": "pass", "rows": answer.num_rows, **times, **({"turn": turn} if turn else {})})
        kept.add(records[-1])
        print(f"{qname}: median={times['median_ms']:9.1f} ms  rows={answer.num_rows}", flush=True)
    return records


def build_report(
    *,
    engine: str,
    version: str,
    data_dir: Path,
    threads: int,
    runs: int,
    records: list[dict],
    settings: dict | None = None,
    first_run: bool = False,
) -> dict:
    manifest = load_manifest(data_dir)
    return {
        "condition": FIRST_RUN if first_run else WARM_SESSION,
        "engine": engine,
        "version": version,
        "scale": manifest["scale"],
        "threads": threads,
        "runs": runs,
        "settings": settings or {},
        "host": host_info(),
        "total_median_ms": total_ms(records),
        "summary": {"passed": sum(r["status"] == "pass" for r in records), "failed": sum(r["status"] != "pass" for r in records), "total": len(records)},
        "queries": records,
    }


def write_report(report: dict, out: Path | None) -> None:
    """Write the report, and then end with an error if a query failed."""
    print(
        f"{report['engine']} {report['version']} SF={report['scale']} "
        f"{report['threads']}t: {report['summary']['passed']}/{report['summary']['total']} "
        f"passed, total={in_seconds(report['total_median_ms'])}",
        flush=True,
    )
    if out:
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_suffix(out.suffix + ".tmp")
        tmp.write_text(json.dumps(report, indent=2) + "\n")
        tmp.replace(out)
    if say_failures(report["queries"]):
        sys.exit(1)


def parse_queries(text: str | None) -> list[int] | None:
    if not text:
        return None
    return [int(q) for q in text.split(",") if q.strip()]
