"""Three-phase BenchDB runner for Quixote TPC-H.

Phases:
  corpus  Generate deterministic TPC-H Parquet tables and Q01-Q22 golden files
          into --output (or $BENCHDB_CORPUS_OUT).
  build   Configure and compile Quixote's C++20/nanobind extension with
          `-O2 -g0 -DNDEBUG`, verify SIMD emission, and stage the Python
          package under --build-out/python/quixote (or $BENCHDB_BUILD_OUT).
  run     Execute audited Q01-Q22 runs across configured scales against
          --corpus-dir (or $BENCHDB_CORPUS_DIR) and write BenchDB-compatible
          JSON results into --results-dir/tpch.json (or $BENCHDB_RESULTS_DIR).
"""
from __future__ import annotations

import argparse
import contextlib
from decimal import Decimal
import hashlib
import importlib
import importlib.machinery
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

BUILD_RELEASE_FLAGS = "-O2 -g0 -DNDEBUG"

TPCH_TABLES = (
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier",
)

DEFAULT_CORPUS_SCALES = "sf1:1,sf10:10,sf100:100"
DEFAULT_RUN_SCALES = "sf1,sf10,sf100"

MEMORY_LIMITS = {
    "sf1": ("8 GiB", "4 GiB"),
    "sf10": ("16 GiB", "8 GiB"),
    "sf100": ("48 GiB", "32 GiB"),
}


def _env_path(name: str, fallback: Path | None = None) -> Path:
    raw = os.environ.get(name, "").strip()
    if raw:
        return Path(raw)
    if fallback is not None:
        return fallback
    raise SystemExit(f"required environment variable {name} is not set")


def _parse_scale_specs(spec_text: str) -> list[tuple[str, str]]:
    specs: list[tuple[str, str]] = []
    seen: set[str] = set()
    for raw_item in spec_text.split(","):
        item = raw_item.strip()
        if not item:
            continue
        if ":" in item:
            slot, scale_text = item.split(":", 1)
        else:
            slot = item
            scale_text = item.removeprefix("sf")
        slot = slot.strip()
        scale_text = scale_text.strip()
        if not slot or not scale_text:
            raise ValueError(f"invalid scale specification: {item!r}")
        if slot in seen:
            raise ValueError(f"duplicate scale slot: {slot!r}")
        if Decimal(scale_text) <= 0:
            raise ValueError(f"scale must be positive: {scale_text!r}")
        seen.add(slot)
        specs.append((slot, scale_text))
    if not specs:
        raise ValueError("at least one scale specification is required")
    return specs


def _parse_cpu_list(spec: str) -> list[int]:
    cpus: list[int] = []
    for raw_part in spec.split(","):
        part = raw_part.strip()
        if not part:
            continue
        if "-" in part:
            start_s, end_s = part.split("-", 1)
            start, end = int(start_s.strip()), int(end_s.strip())
            if end < start:
                raise ValueError(f"invalid CPU range: {part!r}")
            cpus.extend(range(start, end + 1))
        else:
            cpus.append(int(part))
    return sorted(set(cpus))


def _pin_cpus(spec: str) -> list[int]:
    if not spec.strip():
        return []
    cpus = _parse_cpu_list(spec)
    if cpus and hasattr(os, "sched_setaffinity"):
        os.sched_setaffinity(0, set(cpus))
        if hasattr(os, "sched_getaffinity"):
            return sorted(os.sched_getaffinity(0))
    return cpus


def _sha256_file(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def _sql_string_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _runtime_prefix(explicit: Path | None = None) -> Path | None:
    if explicit is not None:
        return explicit.resolve()
    raw = os.environ.get("BENCHDB_RUNTIME_DIR", "").strip()
    if raw:
        return Path(raw).resolve()
    candidates: list[Path] = []
    for candidate in (
        Path(sys.prefix),
        Path(sys.executable).parent.parent,
        Path(sys.executable).resolve().parents[1],
    ):
        resolved = candidate.resolve()
        if resolved not in candidates:
            candidates.append(resolved)
    for prefix in candidates:
        if (
            (prefix / "share" / "duckdb" / "extensions").is_dir()
            or (prefix / "bin" / "cmake").is_file()
            or (prefix / "bin" / "ninja").is_file()
        ):
            return prefix
    return None


def _duckdb_extension_dir(scratch: Path, runtime_dir: Path | None = None) -> Path:
    prefix = _runtime_prefix(runtime_dir)
    if prefix is not None:
        bundled = prefix / "share" / "duckdb" / "extensions"
        if bundled.is_dir():
            return bundled
    return scratch / "extensions"


def _duckdb_config(
    scratch: Path,
    memory_limit: str | None,
    runtime_dir: Path | None = None,
) -> dict[str, str]:
    config = {
        "extension_directory": str(_duckdb_extension_dir(scratch, runtime_dir)),
        "temp_directory": str(scratch / "spill"),
        "autoload_known_extensions": "false",
        "autoinstall_known_extensions": "false",
        "threads": "1",
    }
    if memory_limit:
        config["memory_limit"] = memory_limit
    return config


def _load_tpch_extension(con) -> None:
    import duckdb

    try:
        con.load_extension("tpch")
    except duckdb.Error:
        con.install_extension("tpch")
        con.load_extension("tpch")


def _generate_scale(
    output_dir: Path,
    scale_text: str,
    *,
    memory_limit: str | None,
    runtime_dir: Path | None = None,
) -> dict:
    import duckdb

    scale = Decimal(scale_text)
    if scale <= 0:
        raise ValueError(f"scale must be positive: {scale_text}")

    tables_dir = output_dir / "tables"
    golden_dir = output_dir / "golden"
    tables_dir.mkdir(parents=True, exist_ok=True)
    golden_dir.mkdir(parents=True, exist_ok=True)

    row_group_size = 8192 if scale <= Decimal("0.01") else 65536
    table_info: dict[str, dict] = {}
    query_info: dict[str, dict] = {}

    with tempfile.TemporaryDirectory(prefix="tpch-duckdb-", dir=output_dir) as scratch_str:
        scratch = Path(scratch_str)
        # Keep DuckDB strictly single-threaded across dbgen, Parquet table writes,
        # and golden reference queries so every generated file is byte-deterministic.
        config = _duckdb_config(scratch, memory_limit, runtime_dir)
        with duckdb.connect(":memory:", config=config) as con:
            _load_tpch_extension(con)
            con.execute("CALL dbgen(sf=?)", [float(scale)])
            for table in TPCH_TABLES:
                out_file = tables_dir / f"{table}.parquet"
                con.execute(
                    f"COPY {table} TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE {row_group_size})",
                    [str(out_file)],
                )
                rows = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                schema = [[r[0], r[1]] for r in con.execute(f"DESCRIBE {table}").fetchall()]
                table_info[table] = {
                    "file": f"tables/{table}.parquet",
                    "rows": rows,
                    "bytes": out_file.stat().st_size,
                    "sha256": _sha256_file(out_file),
                    "schema": schema,
                }
            queries = dict(
                con.execute("SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr").fetchall()
            )
            duckdb_engine = con.execute("SELECT * FROM pragma_version()").fetchall()

        with duckdb.connect(":memory:", config=config) as pq_con:
            for table in TPCH_TABLES:
                parquet_lit = _sql_string_literal((tables_dir / f"{table}.parquet").as_posix())
                pq_con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet({parquet_lit})")

            for qid in range(1, 23):
                sql = queries[qid]
                golden_file = golden_dir / f"q{qid:02d}.parquet"
                pq_con.execute(
                    f"COPY ({sql.strip().rstrip(';')}) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                    [str(golden_file)],
                )
                golden_lit = _sql_string_literal(golden_file.as_posix())
                rel = pq_con.sql(f"SELECT * FROM read_parquet({golden_lit})")
                rows = pq_con.execute(
                    f"SELECT count(*) FROM read_parquet({golden_lit})"
                ).fetchone()[0]
                schema = [[col, str(t)] for col, t in zip(rel.columns, rel.types)]
                query_info[f"Q{qid:02d}"] = {
                    "query_id": qid,
                    "file": f"golden/q{qid:02d}.parquet",
                    "rows": rows,
                    "bytes": golden_file.stat().st_size,
                    "sha256": _sha256_file(golden_file),
                    "schema": schema,
                }

    dataset = {
        "scale": str(scale),
        "row_group_size": row_group_size,
        "duckdb_package": duckdb.__version__,
        "duckdb_engine": duckdb_engine,
        "tables": table_info,
        "queries": query_info,
    }
    (output_dir / "dataset.json").write_text(
        json.dumps(dataset, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return dataset


def cmd_corpus(args: argparse.Namespace) -> None:
    output_root = (args.output or _env_path("BENCHDB_CORPUS_OUT")).resolve()
    output_root.mkdir(parents=True, exist_ok=True)
    specs = _parse_scale_specs(args.scales)
    memory_limit = args.memory_limit.strip() or None

    runtime_dir = getattr(args, "runtime_dir", None)
    generated_by_scale: dict[str, Path] = {}
    for slot, scale_text in specs:
        slot_dir = output_root / slot
        if scale_text in generated_by_scale:
            shutil.copytree(generated_by_scale[scale_text], slot_dir)
            continue
        _generate_scale(
            slot_dir,
            scale_text,
            memory_limit=memory_limit,
            runtime_dir=runtime_dir,
        )
        generated_by_scale[scale_text] = slot_dir


def _resolve_tool(name: str, runtime_dir: Path | None = None) -> str:
    prefix = _runtime_prefix(runtime_dir)
    if prefix is not None:
        candidate = prefix / "bin" / name
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    resolved = shutil.which(name)
    if resolved:
        return resolved
    raise RuntimeError(f"required build tool {name!r} not found")


def _find_native_module(build_dir: Path) -> Path:
    matches = sorted(
        entry
        for entry in build_dir.iterdir()
        if entry.is_file()
        and entry.name.startswith("_native.")
        and entry.suffix in (".so", ".pyd", ".dylib")
    )
    if len(matches) != 1:
        raise RuntimeError(
            f"expected exactly one compiled _native extension in {build_dir}, found {len(matches)}"
        )
    return matches[0]


def cmd_build(args: argparse.Namespace) -> None:
    from benchmarks.tpch.simd_audit import audit_build_simd

    worktree = (args.worktree or _env_path("BENCHDB_WORKTREE", REPO_ROOT)).resolve()
    build_out = (args.build_out or _env_path("BENCHDB_BUILD_OUT")).resolve()
    scratch_dir = (args.scratch_dir or _env_path("BENCHDB_SCRATCH_DIR")).resolve()

    runtime_dir = getattr(args, "runtime_dir", None)
    cmake_bin = _resolve_tool("cmake", runtime_dir)
    ninja_bin = _resolve_tool("ninja", runtime_dir)
    cmake_dir = scratch_dir / "cmake-build"
    cmake_dir.mkdir(parents=True, exist_ok=True)

    configure_cmd = [
        cmake_bin,
        "-S",
        str(worktree),
        "-B",
        str(cmake_dir),
        "-G",
        "Ninja",
        "-DCMAKE_BUILD_TYPE=Release",
        "-DCMAKE_C_COMPILER=gcc",
        "-DCMAKE_CXX_COMPILER=g++",
        f"-DCMAKE_C_FLAGS_RELEASE={BUILD_RELEASE_FLAGS}",
        f"-DCMAKE_CXX_FLAGS_RELEASE={BUILD_RELEASE_FLAGS}",
        "-DQUIXOTE_BUILD_PYTHON=ON",
        "-DQUIXOTE_BUILD_PARQUET=ON",
        "-DBUILD_TESTING=OFF",
        f"-DPython_EXECUTABLE={sys.executable}",
        f"-DCMAKE_MAKE_PROGRAM={ninja_bin}",
    ]
    subprocess.run(configure_cmd, check=True)

    build_cmd = [cmake_bin, "--build", str(cmake_dir), "--target", "_native"]
    if args.jobs > 0:
        build_cmd.extend(["--parallel", str(args.jobs)])
    subprocess.run(build_cmd, check=True)

    audit = audit_build_simd(worktree, cmake_dir)
    if not audit.ok or audit.status != "pass":
        raise RuntimeError(
            f"SIMD audit failed (status={audit.status!r}, errors={audit.errors}, "
            f"symmetry_gaps={audit.symmetry_gaps})"
        )

    native_module = _find_native_module(cmake_dir)
    pkg_dst = build_out / "python" / "quixote"
    if pkg_dst.exists():
        shutil.rmtree(pkg_dst)
    pkg_dst.mkdir(parents=True, exist_ok=True)

    pkg_src = worktree / "python" / "quixote"
    for src_file in sorted(pkg_src.rglob("*.py")):
        if "__pycache__" in src_file.parts:
            continue
        rel = src_file.relative_to(pkg_src)
        target = pkg_dst / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src_file, target)

    shutil.copy2(native_module, pkg_dst / native_module.name)


def _verified_table_paths(slot_dir: Path, dataset: dict, table_names: tuple[str, ...]) -> set[Path]:
    tables_meta = dataset.get("tables", {})
    allowed: set[Path] = set()
    for name in table_names:
        info = tables_meta.get(name)
        if info is None or "file" not in info:
            raise ValueError(f"dataset missing required table {name}")
        expected_path = (slot_dir / "tables" / f"{name}.parquet").resolve()
        manifest_path = (slot_dir / info["file"]).resolve()
        if manifest_path != expected_path:
            raise ValueError(f"dataset path mismatch for table {name}")
        allowed.add(manifest_path)
    return allowed


def _memory_limits_for(slot: str, scale_text: str) -> tuple[str, str]:
    if Decimal(scale_text) <= Decimal("0.1"):
        return ("2 GiB", "1 GiB")
    return MEMORY_LIMITS.get(slot, ("16 GiB", "8 GiB"))


def _make_audited_context(qe, inner_session, allowed_paths: set[Path]):
    allowed = frozenset(allowed_paths)
    queries_by_token: dict[object, object] = {}
    grouped_by_token: dict[object, object] = {}
    scanned_paths: list[Path] = []

    def _wrap_query(q):
        token = object()
        queries_by_token[token] = q
        return _TrackedQuery(token)

    def _wrap_grouped(g):
        token = object()
        grouped_by_token[token] = g
        return _TrackedGroupedQuery(token)

    class _TrackedGroupedQuery:
        __slots__ = ("_tok",)

        def __init__(self, tok: object) -> None:
            object.__setattr__(self, "_tok", tok)

        def __setattr__(self, name: str, value: object) -> None:
            raise AttributeError("_TrackedGroupedQuery is immutable")

        def agg(self, *expressions):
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

        def filter(self, predicate):
            return _wrap_query(queries_by_token[self._tok].filter(predicate))

        def select(self, *expressions):
            return _wrap_query(queries_by_token[self._tok].select(*expressions))

        def group_by(self, *keys):
            return _wrap_grouped(queries_by_token[self._tok].group_by(*keys))

        def limit(self, n: int):
            return _wrap_query(queries_by_token[self._tok].limit(n))

        def sort(self, *by, descending=False, nulls_first=False):
            return _wrap_query(
                queries_by_token[self._tok].sort(
                    *by, descending=descending, nulls_first=nulls_first
                )
            )

        def join(self, other, *args, **kwargs):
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

        def scan_parquet(self, path: str | Path, *, columns=None):
            resolved = Path(path).resolve()
            if resolved not in allowed:
                raise PermissionError(
                    f"disallowed scan path {resolved}; expected verified TPC-H table"
                )
            scanned_paths.append(resolved)
            return _wrap_query(inner_session.scan_parquet(resolved, columns=columns))

        def from_arrow(self, *_args, **_kwargs):
            raise PermissionError("session.from_arrow() is forbidden in TPC-H benchmarks")

    def resolve_query(handle: object):
        if not isinstance(handle, _TrackedQuery) or handle._tok not in queries_by_token:
            raise PermissionError(
                "query builder must return a query constructed from audited scan_parquet()"
            )
        if not scanned_paths or any(p not in allowed for p in scanned_paths):
            raise PermissionError("query builder did not scan verified input tables exclusively")
        native = queries_by_token[handle._tok]
        plan_text = native.explain()
        if "stream ->" in plan_text or "table ->" in plan_text:
            raise PermissionError(f"query plan contains non-Parquet source: {plan_text!r}")
        return native

    return _AuditedSession(), resolve_query


@contextlib.contextmanager
def _runtime_session(
    qe,
    opened: tuple[object, object] | None,
    *,
    cpu_threads: int,
    io_threads: int,
    memory_limit: str,
    query_memory_limit: str,
):
    if opened is not None:
        yield opened
        return
    with (
        qe.Runtime(
            cpu_threads=cpu_threads,
            io_threads=io_threads,
            memory_limit=memory_limit,
        ) as runtime,
        qe.Session(runtime, query_memory_limit=query_memory_limit) as session,
    ):
        yield runtime, session


def _execute_query(
    qe,
    pa,
    builder,
    tables_dir: Path,
    allowed_paths: set[Path],
    *,
    cpu_threads: int,
    io_threads: int,
    memory_limit: str,
    query_memory_limit: str,
    opened: tuple[object, object] | None = None,
):
    with _runtime_session(
        qe,
        opened,
        cpu_threads=cpu_threads,
        io_threads=io_threads,
        memory_limit=memory_limit,
        query_memory_limit=query_memory_limit,
    ) as (runtime, session):
        audited, resolve_query = _make_audited_context(qe, session, allowed_paths)
        t0 = time.perf_counter()
        handle = builder(audited, tables_dir)
        inner = resolve_query(handle)
        result = inner.collect()
        table = pa.table(result)
        wall_s = time.perf_counter() - t0
        del result
        stats = runtime.stats()
        if stats["spilled_bytes"] or stats["total_spilled_bytes"]:
            raise RuntimeError(
                "disk spill observed during zero-spill benchmark: "
                f"spilled_bytes={stats['spilled_bytes']} "
                f"total_spilled_bytes={stats['total_spilled_bytes']}"
            )
        if stats["active_reserved_bytes"] != 0 or stats["working_live_bytes"] != 0:
            raise RuntimeError(
                "memory accounting leak after collect: "
                f"active_reserved={stats['active_reserved_bytes']} "
                f"working_live={stats['working_live_bytes']}"
            )
    return table, wall_s


def _verify_scale_corpus(slot_dir: Path, dataset: dict) -> None:
    """Verify every TPC-H table and golden Parquet file against dataset.json SHA-256."""
    tables_meta = dataset.get("tables")
    if not isinstance(tables_meta, dict):
        raise ValueError(f"{slot_dir}: dataset.json missing tables metadata")
    for name in TPCH_TABLES:
        info = tables_meta.get(name)
        if not isinstance(info, dict) or not info.get("file") or not info.get("sha256"):
            raise ValueError(f"{slot_dir}: dataset.json missing file or sha256 for table {name}")
        expected_path = (slot_dir / "tables" / f"{name}.parquet").resolve()
        manifest_path = (slot_dir / info["file"]).resolve()
        if manifest_path != expected_path:
            raise ValueError(f"{slot_dir}: dataset path mismatch for table {name}")
        if not manifest_path.is_file():
            raise ValueError(f"{slot_dir}: missing table file {manifest_path}")
        actual_sha = _sha256_file(manifest_path)
        if actual_sha != info["sha256"]:
            raise ValueError(
                f"{slot_dir}: table {name} sha256 mismatch: expected {info['sha256']}, got {actual_sha}"
            )

    queries_meta = dataset.get("queries")
    if not isinstance(queries_meta, dict):
        raise ValueError(f"{slot_dir}: dataset.json missing queries metadata")
    for qid in range(1, 23):
        key = f"Q{qid:02d}"
        qinfo = queries_meta.get(key)
        if not isinstance(qinfo, dict) or not qinfo.get("file") or not qinfo.get("sha256"):
            raise ValueError(f"{slot_dir}: dataset.json missing file or sha256 for {key}")
        expected_path = (slot_dir / "golden" / f"q{qid:02d}.parquet").resolve()
        manifest_path = (slot_dir / qinfo["file"]).resolve()
        if manifest_path != expected_path:
            raise ValueError(f"{slot_dir}: dataset path mismatch for {key}")
        if not manifest_path.is_file():
            raise ValueError(f"{slot_dir}: missing golden file {manifest_path}")
        actual_sha = _sha256_file(manifest_path)
        if actual_sha != qinfo["sha256"]:
            raise ValueError(
                f"{slot_dir}: golden {key} sha256 mismatch: expected {qinfo['sha256']}, got {actual_sha}"
            )


def _import_staged_quixote(staged_python: Path):
    """Import quixote and quixote._native strictly from the Phase B staged directory."""
    staged_root = staged_python.resolve()
    staged_pkg = (staged_root / "quixote").resolve()
    if not staged_pkg.is_dir():
        raise RuntimeError(f"staged quixote package missing under {staged_root}")

    for mod_name in [name for name in sys.modules if name == "quixote" or name.startswith("quixote.")]:
        del sys.modules[mod_name]

    staged_str = str(staged_root)
    sys.path = [staged_str, *[entry for entry in sys.path if entry != staged_str]]

    standard_finders = (
        importlib.machinery.BuiltinImporter,
        importlib.machinery.FrozenImporter,
        importlib.machinery.PathFinder,
    )
    saved_meta_path = list(sys.meta_path)
    isolated_meta_path = [finder for finder in saved_meta_path if finder in standard_finders]
    if importlib.machinery.PathFinder not in isolated_meta_path:
        isolated_meta_path.append(importlib.machinery.PathFinder)
    try:
        sys.meta_path = isolated_meta_path
        importlib.invalidate_caches()
        qe = importlib.import_module("quixote")
        native = importlib.import_module("quixote._native")
    finally:
        sys.meta_path = saved_meta_path

    for label, mod in (("quixote", qe), ("quixote._native", native)):
        mod_file = getattr(mod, "__file__", None)
        if not mod_file:
            raise RuntimeError(f"{label} loaded without __file__; expected path under {staged_pkg}")
        resolved = Path(mod_file).resolve()
        if not resolved.is_relative_to(staged_pkg):
            raise RuntimeError(
                f"{label} loaded from {resolved}, outside staged package {staged_pkg}"
            )
    return qe


def cmd_run(args: argparse.Namespace) -> None:
    build_out = (args.build_out or _env_path("BENCHDB_BUILD_OUT")).resolve()
    corpus_dir = (args.corpus_dir or _env_path("BENCHDB_CORPUS_DIR")).resolve()
    results_dir = (args.results_dir or _env_path("BENCHDB_RESULTS_DIR")).resolve()

    cpu_spec = getattr(args, "cpu_list", "") or os.environ.get("BENCHDB_CPU_LIST", "")
    pinned = _pin_cpus(cpu_spec)
    cpu_threads = args.threads
    if cpu_threads <= 0:
        if pinned:
            cpu_threads = len(pinned)
        elif hasattr(os, "sched_getaffinity"):
            cpu_threads = len(os.sched_getaffinity(0))
        else:
            cpu_threads = os.cpu_count() or 1

    # Import Quixote strictly from the Phase B staged output so Phase C never
    # loads an ambient or editable-installed host package.
    qe = _import_staged_quixote(build_out / "python")

    import pyarrow as pa
    import pyarrow.parquet as pq

    from benchmarks.tpch.compare import compare_tables
    from benchmarks.tpch.queries import TPCH_QUERIES
    from benchmarks.tpch.spec import TPCH_SPECS

    scales = [s.strip() for s in args.scales.split(",") if s.strip()]
    if not scales:
        raise ValueError("at least one scale slot is required")

    results_dir.mkdir(parents=True, exist_ok=True)

    records: list[dict] = []
    for slot in scales:
        slot_dir = corpus_dir / slot
        dataset = json.loads((slot_dir / "dataset.json").read_text(encoding="utf-8"))
        _verify_scale_corpus(slot_dir, dataset)
        tables_dir = slot_dir / "tables"
        default_limits = _memory_limits_for(slot, str(dataset["scale"]))
        memory_limit = args.memory_limit or default_limits[0]
        query_memory_limit = args.query_memory_limit or default_limits[1]

        goldens = {}
        allowed_by_query: dict[int, set[Path]] = {}
        for qid in range(1, 23):
            spec = TPCH_SPECS[qid]
            allowed_by_query[qid] = _verified_table_paths(slot_dir, dataset, spec.tables)
            goldens[qid] = pq.read_table(slot_dir / "golden" / f"q{qid:02d}.parquet")

        # Keep one Runtime and Session per scale so kept pages are reused across
        # queries instead of being unmapped and faulted again on every query.
        with (
            qe.Runtime(
                cpu_threads=cpu_threads,
                io_threads=args.io_threads,
                memory_limit=memory_limit,
            ) as runtime,
            qe.Session(runtime, query_memory_limit=query_memory_limit) as session,
        ):
            opened = (runtime, session)
            # Validated warmup pass (warms OS page cache and verifies answers).
            for qid in range(1, 23):
                spec = TPCH_SPECS[qid]
                table, _ = _execute_query(
                    qe,
                    pa,
                    TPCH_QUERIES[qid],
                    tables_dir,
                    allowed_by_query[qid],
                    cpu_threads=cpu_threads,
                    io_threads=args.io_threads,
                    memory_limit=memory_limit,
                    query_memory_limit=query_memory_limit,
                    opened=opened,
                )
                cmp = compare_tables(table, goldens[qid], spec)
                del table
                if not cmp.ok:
                    raise RuntimeError(f"{slot} Q{qid:02d} warmup mismatch: {cmp.error}")

            per_query_samples: dict[int, list[float]] = {qid: [] for qid in range(1, 23)}
            total_samples: list[float] = []
            for iteration in range(1, args.iterations + 1):
                iter_total = 0.0
                for qid in range(1, 23):
                    spec = TPCH_SPECS[qid]
                    table, wall_s = _execute_query(
                        qe,
                        pa,
                        TPCH_QUERIES[qid],
                        tables_dir,
                        allowed_by_query[qid],
                        cpu_threads=cpu_threads,
                        io_threads=args.io_threads,
                        memory_limit=memory_limit,
                        query_memory_limit=query_memory_limit,
                        opened=opened,
                    )
                    cmp = compare_tables(table, goldens[qid], spec)
                    del table
                    if not cmp.ok:
                        raise RuntimeError(
                            f"{slot} Q{qid:02d} iteration {iteration} mismatch: {cmp.error}"
                        )
                    per_query_samples[qid].append(wall_s)
                    iter_total += wall_s
                total_samples.append(iter_total)

        for qid in range(1, 23):
            records.append(
                {
                    "tags": {"name": f"tpch-{slot}-q{qid:02d}"},
                    "stats": {
                        "data": per_query_samples[qid],
                        "unit": "s",
                        "iterations": args.iterations,
                    },
                }
            )
        records.append(
            {
                "tags": {"name": f"tpch-{slot}-total"},
                "stats": {
                    "data": total_samples,
                    "unit": "s",
                    "iterations": args.iterations,
                },
            }
        )

    out_path = results_dir / "tpch.json"
    out_path.write_text(json.dumps(records, indent=2) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="phase", required=True)

    corpus_parser = subparsers.add_parser("corpus", help="Phase A: generate TPC-H corpus")
    corpus_parser.add_argument("--output", type=Path, default=None)
    corpus_parser.add_argument("--runtime-dir", type=Path, default=None)
    corpus_parser.add_argument("--scales", default=DEFAULT_CORPUS_SCALES)
    corpus_parser.add_argument("--memory-limit", default="")
    corpus_parser.set_defaults(func=cmd_corpus)

    build_parser = subparsers.add_parser("build", help="Phase B: compile and stage Quixote")
    build_parser.add_argument("--worktree", type=Path, default=None)
    build_parser.add_argument("--build-out", type=Path, default=None)
    build_parser.add_argument("--scratch-dir", type=Path, default=None)
    build_parser.add_argument("--runtime-dir", type=Path, default=None)
    build_parser.add_argument("--jobs", type=int, default=0)
    build_parser.set_defaults(func=cmd_build)

    run_parser = subparsers.add_parser("run", help="Phase C: measure audited TPC-H queries")
    run_parser.add_argument("--build-out", type=Path, default=None)
    run_parser.add_argument("--corpus-dir", type=Path, default=None)
    run_parser.add_argument("--results-dir", type=Path, default=None)
    run_parser.add_argument("--scratch-dir", type=Path, default=None)
    run_parser.add_argument("--cpu-list", default="")
    run_parser.add_argument("--scales", default=DEFAULT_RUN_SCALES)
    run_parser.add_argument("--iterations", type=int, default=3)
    run_parser.add_argument("--threads", type=int, default=0)
    run_parser.add_argument("--io-threads", type=int, default=2)
    run_parser.add_argument("--memory-limit", default="", help="Runtime limit for every scale (default: by scale)")
    run_parser.add_argument("--query-memory-limit", default="", help="Query limit for every scale (default: by scale)")
    run_parser.set_defaults(func=cmd_run)

    args = parser.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
