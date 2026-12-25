"""Shared timing, verification, and JSON report format for ClickBench runners."""
from __future__ import annotations

from collections.abc import Callable
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from benchmarks import first_run as first_runs
from benchmarks.clickbench.compare import compare_tables
from benchmarks.clickbench.spec import CLICKBENCH_SPECS
from benchmarks.conditions import FIRST_RUN, WARM_SESSION
from benchmarks.kept_queries import KeptQueries
from benchmarks.tpch.cpus import Turns
from benchmarks.tpch.harness import host_info, naming_failure, time_runs, warm_times

Normalizer = Callable[[pa.Table, pa.Table], pa.Table]


def normalize_sql_result(actual: pa.Table, expected: pa.Table) -> pa.Table:
    """Align SQL engine Arrow types (e.g., Utf8View, HUGEINT decimals) before comparison."""
    cols = []
    names = []
    for i in range(actual.num_columns):
        col = actual.column(i)
        exp_field = expected.schema.field(i)
        if pa.types.is_string_view(col.type) or pa.types.is_large_string(col.type):
            col = col.cast(pa.string())
        elif pa.types.is_binary(col.type) and pa.types.is_string(exp_field.type):
            col = col.cast(pa.string())
        elif (pa.types.is_decimal(col.type) or pa.types.is_integer(col.type)) and pa.types.is_floating(
            exp_field.type
        ):
            col = col.cast(exp_field.type)
        elif pa.types.is_timestamp(col.type) and pa.types.is_timestamp(exp_field.type):
            if col.type != exp_field.type:
                col = col.cast(exp_field.type)
        cols.append(col)
        names.append(actual.schema.field(i).name)
    return pa.table(cols, names=names)


def load_manifest(data_dir: Path) -> dict:
    return json.loads((data_dir / "manifest.json").read_text())


def hits_parquet_files(data_dir: Path) -> list[Path]:
    hits_dir = data_dir / "tables" / "hits"
    files = sorted(hits_dir.glob("*.parquet"))
    if not files:
        single = data_dir / "tables" / "hits.parquet"
        if single.exists():
            return [single]
        raise FileNotFoundError(f"no hits Parquet files found in {hits_dir} or {single}")
    return files


def hits_parquet_glob(data_dir: Path) -> str:
    hits_dir = data_dir / "tables" / "hits"
    if hits_dir.is_dir() and any(hits_dir.glob("*.parquet")):
        return (hits_dir / "*.parquet").as_posix()
    single = data_dir / "tables" / "hits.parquet"
    if single.exists():
        return single.as_posix()
    raise FileNotFoundError(f"no hits Parquet files found in {data_dir}")


def parse_queries(text: str | None) -> list[int] | None:
    if not text:
        return None
    out: list[int] = []
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        if part.upper().startswith("Q"):
            part = part[1:]
        if "-" in part:
            lo, hi = part.split("-", 1)
            out.extend(range(int(lo), int(hi) + 1))
        else:
            out.append(int(part))
    return out


def verify_query(
    data_dir: Path,
    qid: int,
    warm: pa.Table,
    *,
    manifest: dict | None = None,
    normalize: Normalizer | None = None,
    rel_tol: float = 1e-5,
    abs_tol: float = 1e-5,
) -> None:
    """Validate a query result against its prepared golden and tie-group reference."""
    qname = f"Q{qid:02d}"
    golden = pq.read_table(data_dir / "golden" / f"q{qid:02d}.parquet")
    actual = normalize(warm, golden) if normalize else warm
    meta = (manifest or {}).get("queries", {}).get(qname, {})
    ref_path: Path | None = None
    ref_rel = meta.get("reference")
    if ref_rel:
        candidate = data_dir / ref_rel
        if candidate.exists():
            ref_path = candidate
    boundary_splits = None
    if "first_split" in meta and "last_split" in meta:
        boundary_splits = (bool(meta["first_split"]), bool(meta["last_split"]))
    cmp = compare_tables(
        actual,
        golden,
        CLICKBENCH_SPECS[qid],
        rel_tol=rel_tol,
        abs_tol=abs_tol,
        reference_path=ref_path,
        boundary_splits=boundary_splits,
    )
    if not cmp.ok:
        raise RuntimeError(f"{qname} mismatch against golden output: {cmp.error}")


def time_queries(
    data_dir: Path,
    execute: Callable[[int], pa.Table] | None = None,
    *,
    runs: int,
    register: Callable[[], None] | None = None,
    first_run: bool = False,
    measure: Callable[[int, int], tuple[pa.Table, list[float]]] | None = None,
    measure_first: Callable[[int], tuple[pa.Table, dict]] | None = None,
    queries: list[int] | None = None,
    normalize: Normalizer | None = None,
    rel_tol: float = 1e-5,
    abs_tol: float = 1e-5,
    require_all: bool = True,
) -> list[dict]:
    """Verify then time each query; raise on mismatch when require_all is True.

    `register`, `first_run` and the two `measure` are as in the TPC-H harness.
    """
    if runs < 1:
        raise ValueError("runs must be at least 1")
    manifest = load_manifest(data_dir)
    records: list[dict] = []
    turns = Turns.from_environment()
    selected = queries if queries is not None else sorted(CLICKBENCH_SPECS)
    first_runs.check(first_run, selected, runs)
    register = register or (lambda: None)
    if not first_run:
        register()
    kept = KeptQueries.from_environment()
    for qid in selected:
        qname = f"Q{qid:02d}"
        if qname in kept.records:
            records.append(kept.records[qname])
            continue
        failure = ""
        # A machine that is never quiet ends the run. Only a query's own failure may be recorded.
        with turns.query(last=qid == selected[-1]) as turn, naming_failure(qname):
            try:
                if not first_run:
                    answer, samples_ms = measure(qid, runs) if measure else (execute(qid), [])
                elif measure_first:
                    answer, times = measure_first(qid)
                else:
                    answer, times = first_runs.measure(qname, register, lambda: execute(qid))
                verify_query(
                    data_dir,
                    qid,
                    answer,
                    manifest=manifest,
                    normalize=normalize,
                    rel_tol=rel_tol,
                    abs_tol=abs_tol,
                )
                if not first_run:
                    samples_ms = samples_ms or time_runs(lambda: execute(qid), runs, qname)
                    times = warm_times(samples_ms)
            except Exception as exc:
                if require_all:
                    raise
                failure = f"{type(exc).__name__}: {exc}"
        if not failure:
            records.append({"query": qname, "status": "pass", "rows": answer.num_rows, **times,
                            **({"turn": turn} if turn else {})})
            kept.add(records[-1])
            print(f"{qname}: median={times['median_ms']:9.1f} ms  rows={answer.num_rows}", flush=True)
        else:
            records.append(
                {
                    "query": qname,
                    "status": "fail",
                    "error": failure,
                    **({"turn": turn} if turn else {}),
                }
            )
            print(f"{qname}: FAIL ({failure})", flush=True)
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
    passed = sum(1 for r in records if r["status"] == "pass")
    failed = len(records) - passed
    total_ms = round(sum(r["median_ms"] for r in records if r["status"] == "pass"), 3)
    return {
        "benchmark": "clickbench",
        "condition": FIRST_RUN if first_run else WARM_SESSION,
        "engine": engine,
        "version": version,
        "dataset": manifest.get("dataset", "unknown"),
        "rows": manifest.get("rows"),
        "partitions": manifest.get("partitions"),
        "threads": threads,
        "runs": runs,
        "settings": settings or {},
        "host": host_info(),
        "total_median_ms": total_ms,
        "summary": {"passed": passed, "failed": failed, "total": len(records)},
        "queries": records,
    }


def write_report(report: dict, out: Path | None) -> None:
    print(
        f"{report['engine']} {report['version']} ClickBench ({report['dataset']}, "
        f"{report['rows']} rows) {report['threads']}t: "
        f"{report['summary']['passed']}/{report['summary']['total']} passed, "
        f"total={report['total_median_ms'] / 1000:.2f} s",
        flush=True,
    )
    if out:
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_suffix(out.suffix + ".tmp")
        tmp.write_text(json.dumps(report, indent=2) + "\n")
        tmp.replace(out)
