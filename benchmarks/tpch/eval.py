"""Run the Quixote TPC-H correctness, performance, and SIMD eval suite.

Usage:
  uv run --no-sync python benchmarks/tpch/eval.py \\
    --data-dir build/tpch-data/sf0.01 --mode correctness --build-dir build/dev
  uv run --no-sync python benchmarks/tpch/eval.py \\
    --data-dir build/tpch-data/sf0.1 --mode benchmark --runs 5 --threads 4 --build-dir build/dev

For larger datasets, set --memory-limit and --query-memory-limit to suit the host.
Peak MiB shows the largest working-memory charge among the reported runs, or with
--one-runtime that of the untimed first run.
"""
from __future__ import annotations

import argparse
import contextlib
from dataclasses import asdict, dataclass, replace
import hashlib
import json
from pathlib import Path
import statistics
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import quixote as qe
from benchmarks import file_reads, first_run as first_runs, prepare_vortex
from benchmarks.conditions import FIRST_RUN, WARM_SESSION
from benchmarks.tpch import harness
from benchmarks.tpch.compare import compare_tables
from benchmarks.tpch.cpus import Turns
from benchmarks.tpch.queries import TPCH_QUERIES
from benchmarks.tpch.simd_audit import audit_build_simd
from benchmarks.tpch.spec import TPCH_PRIMARY_KEYS, TPCH_SPECS, TPCH_TABLES


@dataclass
class QuerySample:
    wall_ms: float
    cpu_ms: float
    peak_working_bytes: int
    peak_reserved_bytes: int
    peak_spilled_bytes: int
    total_spilled_bytes: int
    register_ms: float = 0.0  # Only a first run times it.


@dataclass
class QueryEvalRecord:
    query: str
    status: str  # "pass" | "fail" | "unimplemented"
    rows: int | None = None
    median_ms: float | None = None
    samples_ms: list[float] | None = None
    register_ms: list[float] | None = None  # The two parts of a first run.
    query_ms: list[float] | None = None
    min_ms: float | None = None
    cpu_ms: float | None = None
    peak_working_bytes: int | None = None
    peak_reserved_bytes: int | None = None
    peak_spilled_bytes: int | None = None
    total_spilled_bytes: int | None = None
    duckdb_ms: float | None = None
    duckdb_threads: int | None = None
    ratio_vs_duckdb: float | None = None
    turn: dict | None = None  # What the machine did during this query, if it is shared.
    error: str | None = None


def _sha256_file(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def verify_manifest(data_dir: Path, *, required_tables: tuple[str, ...] = TPCH_TABLES) -> dict:
    manifest_path = data_dir / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"missing manifest.json in {data_dir}")
    manifest = json.loads(manifest_path.read_text())
    tables_meta = manifest.get("tables", {})
    for name in required_tables:
        if name not in tables_meta:
            raise ValueError(f"manifest missing required table {name}")
    for name, info in tables_meta.items():
        path = (data_dir / info["file"]).resolve()
        if not path.exists():
            raise FileNotFoundError(f"missing table {name}")
        digest = _sha256_file(path)
        if digest != info["sha256"]:
            raise ValueError(f"corrupt table {name}")
    for qname, info in manifest.get("queries", {}).items():
        path = (data_dir / info["file"]).resolve()
        if not path.exists():
            raise FileNotFoundError(f"missing reference result {qname}")
        digest = _sha256_file(path)
        if digest != info["sha256"]:
            raise ValueError(f"corrupt reference result {qname}")
    return manifest


def _verified_table_paths(data_dir: Path, manifest: dict, table_names: tuple[str, ...]) -> set[Path]:
    tables_meta = manifest.get("tables", {})
    allowed: set[Path] = set()
    for name in table_names:
        info = tables_meta.get(name)
        if info is None or "file" not in info:
            raise ValueError(f"manifest missing required table {name}")
        expected_path = (data_dir / "tables" / f"{name}.parquet").resolve()
        manifest_path = (data_dir / info["file"]).resolve()
        if manifest_path != expected_path:
            raise ValueError(f"manifest path mismatch for table {name}")
        allowed.add(manifest_path)
    return allowed


def _make_audited_context(
    inner_session: qe.Session, allowed_paths: set[Path]
):
    """Build an unforgeable session/query capability pair backed by closure state.

    Builders never receive a reference to the raw quixote.Session or raw quixote.Query.
    Every returned query handle carries only an opaque token mapped inside this closure.
    """
    allowed = frozenset(allowed_paths)
    queries_by_token: dict[object, qe.Query] = {}
    grouped_by_token: dict[object, qe.GroupedQuery] = {}
    scanned_paths: list[Path] = []

    def _wrap_query(q: qe.Query) -> _TrackedQuery:
        token = object()
        queries_by_token[token] = q
        return _TrackedQuery(token)

    def _wrap_grouped(g: qe.GroupedQuery) -> _TrackedGroupedQuery:
        token = object()
        grouped_by_token[token] = g
        return _TrackedGroupedQuery(token)

    class _TrackedGroupedQuery:
        __slots__ = ("_tok",)

        def __init__(self, tok: object) -> None:
            object.__setattr__(self, "_tok", tok)

        def __setattr__(self, name: str, value: object) -> None:
            raise AttributeError("_TrackedGroupedQuery is immutable")

        def agg(self, *expressions) -> _TrackedQuery:
            return _wrap_query(grouped_by_token[self._tok].agg(*expressions))

    class _TrackedQuery:
        __slots__ = ("_tok",)

        def __init__(self, tok: object) -> None:
            object.__setattr__(self, "_tok", tok)

        def __setattr__(self, name: str, value: object) -> None:
            raise AttributeError("_TrackedQuery is immutable")

        @property
        def schema(self):
            return queries_by_token[self._tok].schema

        def filter(self, predicate) -> _TrackedQuery:
            return _wrap_query(queries_by_token[self._tok].filter(predicate))

        def select(self, *expressions) -> _TrackedQuery:
            return _wrap_query(queries_by_token[self._tok].select(*expressions))

        def group_by(self, *keys) -> _TrackedGroupedQuery:
            return _wrap_grouped(queries_by_token[self._tok].group_by(*keys))

        def limit(self, n: int) -> _TrackedQuery:
            return _wrap_query(queries_by_token[self._tok].limit(n))

        def sort(self, *by, descending=False, nulls_first=False) -> _TrackedQuery:
            return _wrap_query(
                queries_by_token[self._tok].sort(
                    *by, descending=descending, nulls_first=nulls_first
                )
            )

        def join(self, other, *args, **kwargs) -> _TrackedQuery:
            if not isinstance(other, _TrackedQuery) or other._tok not in queries_by_token:
                raise PermissionError(
                    "join right-hand query must originate from the same audited session"
                )
            return _wrap_query(
                queries_by_token[self._tok].join(queries_by_token[other._tok], *args, **kwargs)
            )

        def explain(self) -> str:
            return queries_by_token[self._tok].explain()

    class _AuditedSession:
        __slots__ = ()

        def __setattr__(self, name: str, value: object) -> None:
            raise AttributeError("_AuditedSession is immutable")

        def scan_parquet(self, path: str | Path, *, columns=None) -> _TrackedQuery:
            resolved = Path(path).resolve()
            if resolved not in allowed:
                raise PermissionError(
                    f"disallowed scan path {resolved}; expected one of "
                    f"{sorted(p.name for p in allowed)} in the verified tables directory"
                )
            scanned_paths.append(resolved)
            return _wrap_query(inner_session.scan_parquet(resolved, columns=columns))

        def from_arrow(self, *_args, **_kwargs):
            raise PermissionError(
                "session.from_arrow() is forbidden in TPC-H eval queries; scan the Parquet tables"
            )

    def resolve_query(handle: object) -> qe.Query:
        if not isinstance(handle, _TrackedQuery) or handle._tok not in queries_by_token:
            raise PermissionError(
                "query builder must return a query constructed from the audited session's scan_parquet()"
            )
        if not scanned_paths or any(p not in allowed for p in scanned_paths):
            raise PermissionError("query builder did not scan verified input tables exclusively")
        native = queries_by_token[handle._tok]
        plan_text = native.explain()
        if "stream ->" in plan_text or "table ->" in plan_text:
            raise PermissionError(
                f"query plan contains non-Parquet source: {plan_text!r}"
            )
        return native

    return _AuditedSession(), resolve_query


@contextlib.contextmanager
def _session(opened: tuple[qe.Runtime, qe.Session] | None, *, cpu_threads: int, io_threads: str | int, memory_limit: str,
             query_memory_limit: str, spill_dir: Path | None, max_spill_bytes: str | int):
    """The runtime and session that the caller keeps open for all queries, or new ones for a single run."""
    if opened:
        yield opened
        return
    with (
        qe.Runtime(
            cpu_threads=cpu_threads,
            io_threads=harness.unless_default(io_threads),
            memory_limit=harness.unless_default(memory_limit),
            spill_directory=spill_dir,
            max_spill_bytes=max_spill_bytes,
        ) as runtime,
        qe.Session(runtime, query_memory_limit=harness.unless_default(query_memory_limit)) as session,
    ):
        yield runtime, session


def _register(session: qe.Session, table_names: tuple[str, ...], tables_dir: Path, allowed_paths: set[Path], *,
              file_format: str, open_scans: bool, primary_keys: bool) -> None:
    for name in table_names:
        resolved = (tables_dir / f"{name}.{file_format}").resolve()
        if resolved not in allowed_paths:
            raise PermissionError(
                f"disallowed table path {resolved}; expected one of "
                f"{sorted(p.name for p in allowed_paths)} in the verified tables directory"
            )
        # An opened scan has parsed its footers before the timer starts.
        session.register(name, session.scan_parquet(resolved) if open_scans else resolved,
                         primary_key=list(TPCH_PRIMARY_KEYS[name]) if primary_keys else None)


def _sample(wall_ms: float, cpu_ms: float, runtime: qe.Runtime, profile: qe.QueryProfile | None) -> QuerySample:
    """Check what a query leaves behind. The peaks are its own with a profile, else the runtime's since it began."""
    stats = runtime.stats()
    if stats["spilled_bytes"]:
        raise RuntimeError(f"live spill files after collect: {stats['spilled_bytes']} bytes")
    if stats["active_reserved_bytes"] != 0 or stats["working_live_bytes"] != 0:
        raise RuntimeError(
            f"memory accounting leak after collect: active_reserved={stats['active_reserved_bytes']} "
            f"working_live={stats['working_live_bytes']}"
        )
    if profile:
        stats = profile.to_dict()
    return QuerySample(wall_ms, cpu_ms, stats["peak_working_bytes"], stats["peak_reserved_bytes"],
                       stats["peak_spilled_bytes"], stats["total_spilled_bytes"])


def _execute_query(
    builder,
    tables_dir: Path,
    allowed_paths: set[Path],
    *,
    cpu_threads: int,
    io_threads: int,
    memory_limit: str,
    query_memory_limit: str,
    spill_dir: Path | None = None,
    max_spill_bytes: str | int = 0,
    profile: bool = False,
    query_name: str = "",
    opened: tuple[qe.Runtime, qe.Session] | None = None,
) -> tuple[pa.Table, QuerySample]:
    with _session(opened, cpu_threads=cpu_threads, io_threads=io_threads, memory_limit=memory_limit,
                  query_memory_limit=query_memory_limit, spill_dir=spill_dir, max_spill_bytes=max_spill_bytes) as (runtime, session):
        audited, resolve_query = _make_audited_context(session, allowed_paths)
        with file_reads.marks(query_name):
            t0 = time.perf_counter()
            c0 = time.process_time()
            handle = builder(audited, tables_dir)
            inner = resolve_query(handle)
            result = inner.collect(profile=True) if profile else inner.collect()
            table = pa.table(result)
            cpu_ms = (time.process_time() - c0) * 1000.0
            wall_ms = (time.perf_counter() - t0) * 1000.0
        query_profile = result.profile
        del result
        return table, _sample(wall_ms, cpu_ms, runtime, query_profile)


def _execute_sql_query(
    sql_text: str,
    table_names: tuple[str, ...],
    tables_dir: Path,
    allowed_paths: set[Path],
    *,
    file_format: str,
    cpu_threads: int,
    io_threads: int,
    memory_limit: str,
    query_memory_limit: str,
    spill_dir: Path | None = None,
    max_spill_bytes: str | int = 0,
    profile: bool = False,
    query_name: str = "",
    open_scans: bool = False,
    primary_keys: bool = False,
    opened: tuple[qe.Runtime, qe.Session] | None = None,
    first_run: bool = False,
) -> tuple[pa.Table, QuerySample]:
    with _session(opened, cpu_threads=cpu_threads, io_threads=io_threads, memory_limit=memory_limit,
                  query_memory_limit=query_memory_limit, spill_dir=spill_dir, max_spill_bytes=max_spill_bytes) as (runtime, session):
        def register() -> float:
            start = time.perf_counter()
            _register(session, table_names, tables_dir, allowed_paths, file_format=file_format, open_scans=open_scans,
                      primary_keys=primary_keys)
            return (time.perf_counter() - start) * 1000.0

        register_ms = 0.0
        if not opened:
            register()
        with file_reads.marks(query_name):
            if first_run:
                register_ms = register()
            t0 = time.perf_counter()
            c0 = time.process_time()
            query = session.sql(sql_text)
            result = query.collect(profile=True) if profile else query.collect()
            table = pa.table(result)
            cpu_ms = (time.process_time() - c0) * 1000.0
            wall_ms = (time.perf_counter() - t0) * 1000.0
        query_profile = result.profile
        del result
        plan_text = query.explain()
        if "stream ->" in plan_text or "table ->" in plan_text:
            raise PermissionError(f"query plan contains non-file source: {plan_text!r}")
        return table, replace(_sample(wall_ms, cpu_ms, runtime, query_profile), register_ms=register_ms)


def run_eval(
    data_dir: Path,
    *,
    mode: str = "correctness",
    frontend: str = "plans",
    file_format: str = "parquet",
    query_ids: list[int] | None = None,
    threads: int = 4,
    io_threads: int = 2,
    runs: int = 3,
    warmup: bool = True,
    memory_limit: str = "2 GiB",
    query_memory_limit: str = "1 GiB",
    spill_dir: Path | None = None,
    max_spill_bytes: str | int = 0,
    profile: bool = False,
    open_scans: bool = False,
    primary_keys: bool = False,
    one_runtime: bool = False,
    first_run: bool = False,
    build_dir: Path | None = None,
    source_root: Path | None = None,
    skip_hash_check: bool = False,
) -> dict:
    if frontend not in ("plans", "sql"):
        raise ValueError(f"unknown frontend {frontend!r}; expected 'plans' or 'sql'")
    if file_format not in ("parquet", "vortex") or (file_format == "vortex" and frontend != "sql"):
        raise ValueError("expected Parquet or, for the SQL frontend, Vortex")
    if open_scans and (frontend != "sql" or file_format != "parquet"):
        raise ValueError("opened scans need the SQL frontend on Parquet files")
    if primary_keys and frontend != "sql":
        raise ValueError("declared primary keys need the SQL frontend")
    if one_runtime and (mode != "benchmark" or not warmup):
        raise ValueError("one runtime for all queries needs benchmark mode with its untimed first run")
    if first_run and (mode != "benchmark" or one_runtime or not query_ids):
        raise ValueError("a first run needs benchmark mode, one query and a runtime of its own")
    if first_run:
        first_runs.check(True, query_ids, runs)
        warmup, skip_hash_check = False, True
    if mode == "benchmark" and runs < 1:
        raise ValueError(f"runs must be >= 1 in benchmark mode, got {runs}")
    data_dir = data_dir.resolve()
    selected = query_ids if query_ids is not None else sorted(TPCH_SPECS)
    required_tables = tuple(sorted({t for qid in selected for t in TPCH_SPECS[qid].tables}))
    manifest = (
        json.loads((data_dir / "manifest.json").read_text())
        if skip_hash_check
        else verify_manifest(data_dir, required_tables=required_tables)
    )
    tables_dir = data_dir / ("vortex" if file_format == "vortex" else "tables")
    if file_format == "vortex":
        prepare_vortex.verify(data_dir)
    duckdb_threads = None if first_run else manifest.get("threads")
    sql_queries = harness.load_tpch_sql_queries() if frontend == "sql" else {}

    def verified_paths(names: tuple[str, ...]) -> set[Path]:
        paths = _verified_table_paths(data_dir, manifest, names)
        return {(tables_dir / f"{path.stem}.vortex").resolve() for path in paths} if file_format == "vortex" else paths

    records: list[QueryEvalRecord] = []
    def evaluate(qid: int) -> QueryEvalRecord:
        qname = f"Q{qid:02d}"
        spec = TPCH_SPECS[qid]
        builder = TPCH_QUERIES[qid]
        golden_info = manifest["queries"][qname]
        golden_table = pq.read_table(data_dir / golden_info["file"])
        # The data set has warm times of DuckDB, which no first run may be compared with.
        duckdb_ms = None if first_run else golden_info.get("duckdb_median_ms")
        allowed_paths = verified_paths(spec.tables)

        def _run_once(run_threads: int, run_io_threads: int, profile: bool = profile) -> tuple[pa.Table, QuerySample]:
            if frontend == "sql":
                return _execute_sql_query(
                    sql_queries[qid],
                    spec.tables,
                    tables_dir,
                    allowed_paths,
                    file_format=file_format,
                    cpu_threads=run_threads,
                    io_threads=run_io_threads,
                    memory_limit=memory_limit,
                    query_memory_limit=query_memory_limit,
                    spill_dir=spill_dir,
                    max_spill_bytes=max_spill_bytes,
                    profile=profile,
                    query_name=qname,
                    open_scans=open_scans,
                    primary_keys=primary_keys,
                    opened=opened,
                    first_run=first_run,
                )
            return _execute_query(
                builder,
                tables_dir,
                allowed_paths,
                cpu_threads=run_threads,
                io_threads=run_io_threads,
                memory_limit=memory_limit,
                query_memory_limit=query_memory_limit,
                spill_dir=spill_dir,
                max_spill_bytes=max_spill_bytes,
                profile=profile,
                query_name=qname,
                opened=opened,
            )

        def _compare(actual: pa.Table):
            if frontend == "sql":
                actual = harness.normalize_sql_result(actual, golden_table)
            return compare_tables(actual, golden_table, spec)

        try:
            # The peaks of a runtime cover all its queries, so the untimed run brings a profile for its own.
            table, sample = _run_once(threads, io_threads, profile or one_runtime)
            cmp_res = _compare(table)
            del table
            if not cmp_res.ok:
                return QueryEvalRecord(
                    query=qname,
                    status="fail",
                    rows=cmp_res.rows,
                    duckdb_ms=duckdb_ms,
                    duckdb_threads=duckdb_threads,
                    error=cmp_res.error,
                )

            if mode == "correctness" and threads > 1:
                table_1t, _ = _run_once(1, 1)
                cmp_1t = _compare(table_1t)
                del table_1t
                if not cmp_1t.ok:
                    return QueryEvalRecord(
                        query=qname,
                        status="fail",
                        rows=cmp_1t.rows,
                        duckdb_ms=duckdb_ms,
                        duckdb_threads=duckdb_threads,
                        error=f"1-thread mismatch: {cmp_1t.error}",
                    )

            samples = memory = [sample]
            if mode == "benchmark":
                if warmup:
                    samples = []
                    extra_runs = runs
                else:
                    extra_runs = max(0, runs - 1)
                for _ in range(extra_runs):
                    t_res, sample = _run_once(threads, io_threads)
                    c_chk = _compare(t_res)
                    del t_res
                    if not c_chk.ok:
                        raise RuntimeError(f"non-deterministic failure on timed run: {c_chk.error}")
                    samples.append(sample)

            if not one_runtime:
                memory = samples
            wall_samples = [s.register_ms + s.wall_ms for s in samples]
            med_ms = round(statistics.median(wall_samples), 3)
            min_ms = round(min(wall_samples), 3)
            med_cpu = round(statistics.median(s.cpu_ms for s in samples), 3)
            # Only report a Quixote/DuckDB ratio when thread counts match.
            ratio = (
                round(med_ms / duckdb_ms, 3)
                if (duckdb_ms and duckdb_ms > 0 and duckdb_threads == threads)
                else None
            )
            return QueryEvalRecord(
                query=qname,
                status="pass",
                rows=cmp_res.rows,
                median_ms=med_ms,
                samples_ms=[round(ms, 3) for ms in wall_samples],
                register_ms=[round(s.register_ms, 3) for s in samples] if first_run else None,
                query_ms=[round(s.wall_ms, 3) for s in samples] if first_run else None,
                min_ms=min_ms,
                cpu_ms=med_cpu,
                peak_working_bytes=max(s.peak_working_bytes for s in memory),
                peak_spilled_bytes=max(s.peak_spilled_bytes for s in memory),
                total_spilled_bytes=max(s.total_spilled_bytes for s in memory),
                peak_reserved_bytes=max(s.peak_reserved_bytes for s in memory),
                duckdb_ms=duckdb_ms,
                duckdb_threads=duckdb_threads,
                ratio_vs_duckdb=ratio,
            )
        except NotImplementedError as exc:
            return QueryEvalRecord(
                query=qname,
                status="unimplemented",
                duckdb_ms=duckdb_ms,
                duckdb_threads=duckdb_threads,
                error=str(exc),
            )
        except Exception as exc:
            return QueryEvalRecord(
                query=qname,
                status="fail",
                duckdb_ms=duckdb_ms,
                duckdb_threads=duckdb_threads,
                error=f"{type(exc).__name__}: {exc}",
            )

    turns = Turns.from_environment()
    used: dict[str, int] = {}
    with contextlib.ExitStack() as stack:
        opened = None
        if one_runtime or first_run:
            opened = stack.enter_context(_session(None, cpu_threads=threads, io_threads=io_threads, memory_limit=memory_limit,
                                                  query_memory_limit=query_memory_limit, spill_dir=spill_dir,
                                                  max_spill_bytes=max_spill_bytes))
            used = harness.limits(*opened)
            if frontend == "sql" and not first_run:
                _register(opened[1], required_tables, tables_dir, verified_paths(required_tables), file_format=file_format,
                          open_scans=open_scans, primary_keys=primary_keys)
        for qid in selected:
            with turns.query(last=qid == selected[-1]) as turn:
                record = evaluate(qid)
            record.turn = turn or None
            records.append(record)

    # suite.py checks the files and audits the build once for all processes of a first run.
    simd_report = None if first_run else asdict(audit_build_simd(source_root or REPO_ROOT, build_dir))
    passed = sum(1 for r in records if r.status == "pass")
    failed = sum(1 for r in records if r.status == "fail")
    unimpl = sum(1 for r in records if r.status == "unimplemented")
    return {
        "condition": FIRST_RUN if first_run else WARM_SESSION if one_runtime else None,
        "scale": manifest["scale"],
        "mode": mode,
        "frontend": frontend,
        "file_format": file_format,
        "open_scans": open_scans,
        "primary_keys": primary_keys,
        "one_runtime": one_runtime,
        "profile": profile,
        "memory_limit": memory_limit,
        "query_memory_limit": query_memory_limit,
        "limits": used,
        "spill_dir": str(spill_dir) if spill_dir is not None else None,
        "max_spill_bytes": max_spill_bytes,
        "threads": threads,
        "io_threads": io_threads,
        "duckdb_threads": duckdb_threads,
        "duckdb_package": manifest.get("duckdb_package"),
        "summary": {
            "passed": passed,
            "failed": failed,
            "unimplemented": unimpl,
            "total": len(records),
            "simd_ok": simd_report and simd_report["ok"],
            "simd_status": simd_report["status"] if simd_report else "not audited",
        },
        "simd": simd_report,
        "queries": [asdict(r) for r in records],
    }


def _print_report(report: dict) -> None:
    s = report["summary"]
    simd_label = s["simd_status"].upper()
    ddb_t = report.get("duckdb_threads")
    ddb_pkg = report.get("duckdb_package")
    ddb_parts: list[str] = []
    if ddb_pkg:
        ddb_parts.append(f"duckdb={ddb_pkg}")
    if ddb_t is not None:
        ddb_parts.append(f"duckdb_threads={ddb_t}")
    thread_note = (", " + ", ".join(ddb_parts)) if ddb_parts else ""
    frontend = report.get("frontend", "plans")
    frontend_note = f", frontend={frontend}" if frontend != "plans" else ""
    print(
        f"TPC-H Eval (SF={report['scale']}, mode={report['mode']}{frontend_note}, "
        f"threads={report['threads']}{thread_note}): "
        f"{s['passed']}/{s['total']} passed, {s['failed']} failed, {s['unimplemented']} unimplemented | "
        f"SIMD audit: {simd_label}"
    )
    print(f"{'Query':<6} {'Status':<14} {'Rows':>6} {'Med ms':>9} {'CPU ms':>9} {'Peak MiB':>9} {'DuckDB':>9} {'Ratio':>7}  Detail")
    for r in report["queries"]:
        rows = "-" if r["rows"] is None else str(r["rows"])
        med = "-" if r["median_ms"] is None else f"{r['median_ms']:.2f}"
        cpu = "-" if r["cpu_ms"] is None else f"{r['cpu_ms']:.2f}"
        ddb = "-" if r["duckdb_ms"] is None else f"{r['duckdb_ms']:.2f}"
        rat = "-" if r["ratio_vs_duckdb"] is None else f"{r['ratio_vs_duckdb']:.2f}x"
        peak = "-" if r["peak_working_bytes"] is None else f"{r['peak_working_bytes'] / 1024**2:.2f}"
        detail = r["error"] or ""
        if r.get("total_spilled_bytes"):
            detail = f"spill {r['total_spilled_bytes']:,} bytes written, {r['peak_spilled_bytes']:,} peak"
        print(f"{r['query']:<6} {r['status']:<14} {rows:>6} {med:>9} {cpu:>9} {peak:>9} {ddb:>9} {rat:>7}  {detail}")
    simd = report["simd"]
    if simd and not simd["ok"]:
        print("\nSIMD audit issues:")
        for gap in simd["symmetry_gaps"]:
            print(f"  - symmetry: {gap}")
        for err in simd["errors"]:
            print(f"  - error: {err}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--mode", choices=("correctness", "benchmark"), default="correctness")
    parser.add_argument("--frontend", choices=("plans", "sql"), default="plans",
                        help="Run hand-written physical plans or DuckDB's unmodified TPC-H SQL")
    parser.add_argument("--format", choices=("parquet", "vortex"), default="parquet")
    parser.add_argument("--open-scans", action="store_true",
                        help="Register opened Parquet scans, whose footers stay in memory, and not paths (SQL only)")
    parser.add_argument("--declare-primary-keys", action="store_true",
                        help="Tell Quixote the primary keys of the TPC-H specification, which the files do not state "
                             "and Quixote does not check (SQL only)")
    parser.add_argument("--one-runtime", action="store_true",
                        help="Keep one runtime and one session with its tables for all queries, as a program would "
                             "(benchmark mode only)")
    parser.add_argument("--queries", type=str, default="", help="Comma-separated query numbers, e.g. 1,6")
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--io-threads", type=harness.io_threads, default=2, help="A number, or 'default'")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument(
        "--no-warmup",
        action="store_true",
        help="Count the initial correctness run as the first timed run in benchmark mode",
    )
    parser.add_argument("--memory-limit", default="2 GiB", help="Quixote runtime memory limit, or 'default'")
    parser.add_argument("--query-memory-limit", default="1 GiB", help="Working memory budget per query, or 'default'")
    parser.add_argument("--spill-dir", type=Path, help="Directory for temporary files")
    parser.add_argument("--max-spill-bytes", help="Maximum live spill size, e.g. 16 GiB")
    parser.add_argument("--profile", action="store_true", help="Collect an operator profile during each query")
    parser.add_argument("--build-dir", type=Path, default=None)
    parser.add_argument("--source-root", type=Path, default=None, help="Source tree matching --build-dir for SIMD audit")
    parser.add_argument("--skip-hash-check", action="store_true")
    parser.add_argument("--json-out", "--out", type=Path, default=None)
    parser.add_argument("--require-all", action="store_true", help="Exit nonzero unless all selected queries pass")
    first_runs.add_option(parser)
    args = parser.parse_args()

    qids = [int(x.strip()) for x in args.queries.split(",") if x.strip()] or None
    spill_limit = args.max_spill_bytes or "0"
    report = run_eval(
        args.data_dir,
        mode=args.mode,
        frontend=args.frontend,
        file_format=args.format,
        query_ids=qids,
        threads=args.threads,
        io_threads=args.io_threads,
        runs=args.runs,
        warmup=not args.no_warmup,
        memory_limit=args.memory_limit,
        query_memory_limit=args.query_memory_limit,
        build_dir=args.build_dir,
        source_root=args.source_root,
        profile=args.profile,
        open_scans=args.open_scans,
        primary_keys=args.declare_primary_keys,
        one_runtime=args.one_runtime,
        first_run=args.first_run,
        spill_dir=args.spill_dir,
        max_spill_bytes=int(spill_limit) if spill_limit.isdecimal() else spill_limit,
        skip_hash_check=args.skip_hash_check,
    )
    _print_report(report)
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report, indent=2) + "\n")
    s = report["summary"]
    for q in report["queries"]:
        if q["status"] != "pass":
            print(f"{q['error']}\nQuery {q['query']} failed.", file=sys.stderr)
    unsafe = s["simd_ok"] is False
    if unsafe:
        print(f"SIMD audit: {s['simd_status']}", file=sys.stderr)
    if s["failed"] > 0 or unsafe:
        sys.exit(1)
    if args.require_all and s["passed"] != s["total"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
