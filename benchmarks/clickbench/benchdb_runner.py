"""Three-phase BenchDB runner for Quixote ClickBench.

Phases:
  corpus  Prepare typed ClickBench Parquet tables and DuckDB golden answers into
          --output (or $BENCHDB_CORPUS_OUT; synthetic fixture or raw partitions).
  build   Configure and compile Quixote's C++20/nanobind extension with
          `-O2 -g0 -DNDEBUG`, verify SIMD emission, and stage the Python
          package under --build-out/python/quixote (or $BENCHDB_BUILD_OUT).
  run     Verify corpus SHA-256 digests, run validated warmup + timed iterations
          of ClickBench Q00-Q42 against --corpus-dir (or $BENCHDB_CORPUS_DIR),
          and write BenchDB-compatible JSON results into
          --results-dir/clickbench.json (or $BENCHDB_RESULTS_DIR).
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.tpch.benchdb_runner import (
    _env_path,
    _import_staged_quixote,
    _pin_cpus,
    _sha256_file,
    cmd_build,
)

DEFAULT_MEMORY_LIMIT = "48 GiB"
DEFAULT_QUERY_MEMORY_LIMIT = "16 GiB"
DEFAULT_MAX_SPILL_BYTES = "64 GiB"


def _verify_clickbench_corpus(
    corpus_dir: Path,
    manifest: dict,
    *,
    query_ids: list[int] | None = None,
) -> str:
    """Verify ClickBench partition, golden, and reference SHA-256 digests."""
    if manifest.get("benchmark") != "clickbench":
        raise ValueError(f"{corpus_dir}: manifest benchmark mismatch: {manifest.get('benchmark')!r}")

    tables = manifest.get("tables")
    hits_meta = tables.get("hits") if isinstance(tables, dict) else None
    files_meta = hits_meta.get("files") if isinstance(hits_meta, dict) else None
    if not isinstance(files_meta, list) or not files_meta:
        raise ValueError(f"{corpus_dir}: manifest missing tables.hits.files")

    hits_root = (corpus_dir / "tables" / "hits").resolve()
    if not hits_root.is_dir():
        raise ValueError(f"{corpus_dir}: missing hits partition directory {hits_root}")

    expected_partition_names: set[str] = set()
    for entry in files_meta:
        if not isinstance(entry, dict) or not entry.get("file") or not entry.get("sha256"):
            raise ValueError(f"{corpus_dir}: malformed partition entry in manifest: {entry!r}")
        rel = str(entry["file"])
        raw_path = corpus_dir / rel
        resolved = raw_path.resolve()
        if (
            raw_path.parent.resolve() != hits_root
            or resolved.parent != hits_root
            or raw_path.suffix != ".parquet"
            or resolved.suffix != ".parquet"
        ):
            raise ValueError(f"{corpus_dir}: partition path outside tables/hits: {rel!r}")
        if not resolved.is_file():
            raise ValueError(f"{corpus_dir}: missing partition file {resolved}")
        actual_sha = _sha256_file(resolved)
        if actual_sha != entry["sha256"]:
            raise ValueError(
                f"{corpus_dir}: partition {raw_path.name} sha256 mismatch: "
                f"expected {entry['sha256']}, got {actual_sha}"
            )
        expected_partition_names.add(raw_path.name)

    actual_partition_names = {p.name for p in hits_root.glob("*.parquet")}
    unexpected = sorted(actual_partition_names - expected_partition_names)
    if unexpected:
        raise ValueError(f"{corpus_dir}: unexpected unverified parquet files in tables/hits: {unexpected}")

    queries_meta = manifest.get("queries")
    if not isinstance(queries_meta, dict):
        raise ValueError(f"{corpus_dir}: manifest missing queries metadata")

    golden_root = (corpus_dir / "golden").resolve()
    selected = query_ids if query_ids is not None else list(range(43))
    for qid in selected:
        qname = f"Q{qid:02d}"
        qinfo = queries_meta.get(qname)
        if not isinstance(qinfo, dict) or not qinfo.get("file") or not qinfo.get("sha256"):
            raise ValueError(f"{corpus_dir}: manifest missing file or sha256 for {qname}")
        expected_golden = (golden_root / f"q{qid:02d}.parquet").resolve()
        manifest_golden = (corpus_dir / str(qinfo["file"])).resolve()
        if manifest_golden != expected_golden:
            raise ValueError(f"{corpus_dir}: golden path mismatch for {qname}")
        if not manifest_golden.is_file():
            raise ValueError(f"{corpus_dir}: missing golden file {manifest_golden}")
        actual_sha = _sha256_file(manifest_golden)
        if actual_sha != qinfo["sha256"]:
            raise ValueError(
                f"{corpus_dir}: golden {qname} sha256 mismatch: "
                f"expected {qinfo['sha256']}, got {actual_sha}"
            )

        ref_rel = qinfo.get("reference")
        if ref_rel:
            ref_sha = qinfo.get("reference_sha256")
            if not ref_sha:
                raise ValueError(f"{corpus_dir}: manifest missing reference_sha256 for {qname}")
            ref_path = (corpus_dir / str(ref_rel)).resolve()
            if not ref_path.is_relative_to(golden_root) or not ref_path.is_file():
                raise ValueError(f"{corpus_dir}: invalid reference path for {qname}: {ref_rel!r}")
            actual_ref_sha = _sha256_file(ref_path)
            if actual_ref_sha != ref_sha:
                raise ValueError(
                    f"{corpus_dir}: reference {qname} sha256 mismatch: "
                    f"expected {ref_sha}, got {actual_ref_sha}"
                )

    return (hits_root / "*.parquet").as_posix()


@contextlib.contextmanager
def _sql_session(
    qe,
    opened: tuple[object, object] | None,
    *,
    hits_glob: str,
    cpu_threads: int,
    io_threads: int,
    memory_limit: str,
    query_memory_limit: str,
    spill_dir: Path,
    max_spill_bytes: str | int,
):
    if opened is not None:
        yield opened
        return
    with (
        qe.Runtime(
            cpu_threads=cpu_threads,
            io_threads=io_threads,
            memory_limit=memory_limit,
            spill_directory=spill_dir,
            max_spill_bytes=max_spill_bytes,
        ) as runtime,
        qe.Session(runtime, query_memory_limit=query_memory_limit) as session,
    ):
        session.register("hits", hits_glob)
        yield runtime, session


def _execute_sql_query(
    qe,
    pa,
    hits_glob: str,
    sql_text: str,
    *,
    cpu_threads: int,
    io_threads: int,
    memory_limit: str,
    query_memory_limit: str,
    spill_dir: Path,
    max_spill_bytes: str | int,
    opened: tuple[object, object] | None = None,
):
    with _sql_session(
        qe,
        opened,
        hits_glob=hits_glob,
        cpu_threads=cpu_threads,
        io_threads=io_threads,
        memory_limit=memory_limit,
        query_memory_limit=query_memory_limit,
        spill_dir=spill_dir,
        max_spill_bytes=max_spill_bytes,
    ) as (runtime, session):
        t0 = time.perf_counter()
        query = session.sql(sql_text)
        result = query.collect()
        table = pa.table(result)
        wall_s = time.perf_counter() - t0
        del result
        plan_text = query.explain()
        if "stream ->" in plan_text or "table ->" in plan_text:
            raise PermissionError(f"query plan contains non-Parquet source: {plan_text!r}")
        stats = runtime.stats()
        if stats["spilled_bytes"]:
            raise RuntimeError(f"live spill files after collect: {stats['spilled_bytes']} bytes")
        if stats["active_reserved_bytes"] != 0 or stats["working_live_bytes"] != 0:
            raise RuntimeError(
                "memory accounting leak after collect: "
                f"active_reserved={stats['active_reserved_bytes']} "
                f"working_live={stats['working_live_bytes']}"
            )
    return table, wall_s


def cmd_corpus(args: argparse.Namespace) -> None:
    output_root = (args.output or _env_path("BENCHDB_CORPUS_OUT")).resolve()
    prepare_script = REPO_ROOT / "benchmarks" / "clickbench" / "prepare.py"
    cmd = [
        sys.executable,
        str(prepare_script),
        str(output_root),
        "--threads",
        str(args.threads),
        "--seed",
        str(args.seed),
    ]
    if args.synthetic_rows is not None:
        cmd.extend(["--synthetic-rows", str(args.synthetic_rows), "--partitions", str(args.partitions)])
    else:
        if args.raw_dir is not None:
            cmd.extend(["--raw-dir", str(args.raw_dir.resolve())])
        if args.download:
            cmd.append("--download")
    if args.overwrite:
        cmd.append("--overwrite")
    subprocess.run(cmd, check=True)


def cmd_run(args: argparse.Namespace) -> None:
    if args.iterations < 1:
        raise ValueError(f"iterations must be >= 1, got {args.iterations}")

    build_out = (args.build_out or _env_path("BENCHDB_BUILD_OUT")).resolve()
    corpus_dir = (args.corpus_dir or _env_path("BENCHDB_CORPUS_DIR")).resolve()
    results_dir = (args.results_dir or _env_path("BENCHDB_RESULTS_DIR")).resolve()
    scratch_base = (args.scratch_dir or _env_path("BENCHDB_SCRATCH_DIR", Path(tempfile.gettempdir()))).resolve()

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

    from benchmarks.clickbench import harness
    from benchmarks.clickbench.spec import CLICKBENCH_SPECS, query_sql

    manifest = harness.load_manifest(corpus_dir)
    qids = harness.parse_queries(args.queries)
    if qids is None:
        qids = sorted(CLICKBENCH_SPECS)
    else:
        qids = list(dict.fromkeys(qids))
    if not qids:
        raise ValueError("at least one ClickBench query is required")

    hits_glob = _verify_clickbench_corpus(corpus_dir, manifest, query_ids=qids)

    results_dir.mkdir(parents=True, exist_ok=True)
    scratch_base.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="clickbench-spill-", dir=scratch_base) as spill_str:
        spill_dir = Path(spill_str)

        # Keep one Runtime and Session for the run so kept pages are reused across
        # queries instead of being unmapped and faulted again on every query.
        with (
            qe.Runtime(
                cpu_threads=cpu_threads,
                io_threads=args.io_threads,
                memory_limit=args.memory_limit,
                spill_directory=spill_dir,
                max_spill_bytes=args.max_spill_bytes,
            ) as runtime,
            qe.Session(runtime, query_memory_limit=args.query_memory_limit) as session,
        ):
            session.register("hits", hits_glob)
            opened = (runtime, session)
            # Validated warmup pass (warms OS page cache and verifies answers).
            for qid in qids:
                table, _ = _execute_sql_query(
                    qe,
                    pa,
                    hits_glob,
                    query_sql(qid),
                    cpu_threads=cpu_threads,
                    io_threads=args.io_threads,
                    memory_limit=args.memory_limit,
                    query_memory_limit=args.query_memory_limit,
                    spill_dir=spill_dir,
                    max_spill_bytes=args.max_spill_bytes,
                    opened=opened,
                )
                harness.verify_query(
                    corpus_dir,
                    qid,
                    table,
                    manifest=manifest,
                    normalize=harness.normalize_sql_result,
                )
                del table

            per_query_samples: dict[int, list[float]] = {qid: [] for qid in qids}
            total_samples: list[float] = []
            for _iteration in range(1, args.iterations + 1):
                iter_total = 0.0
                for qid in qids:
                    table, wall_s = _execute_sql_query(
                        qe,
                        pa,
                        hits_glob,
                        query_sql(qid),
                        cpu_threads=cpu_threads,
                        io_threads=args.io_threads,
                        memory_limit=args.memory_limit,
                        query_memory_limit=args.query_memory_limit,
                        spill_dir=spill_dir,
                        max_spill_bytes=args.max_spill_bytes,
                        opened=opened,
                    )
                    harness.verify_query(
                        corpus_dir,
                        qid,
                        table,
                        manifest=manifest,
                        normalize=harness.normalize_sql_result,
                    )
                    del table
                    per_query_samples[qid].append(wall_s)
                    iter_total += wall_s
                total_samples.append(iter_total)

    records: list[dict] = []
    for qid in qids:
        records.append(
            {
                "tags": {"name": f"clickbench-q{qid:02d}"},
                "stats": {
                    "data": per_query_samples[qid],
                    "unit": "s",
                    "iterations": args.iterations,
                },
            }
        )
    if set(qids) == set(CLICKBENCH_SPECS):
        records.append(
            {
                "tags": {"name": "clickbench-total"},
                "stats": {
                    "data": total_samples,
                    "unit": "s",
                    "iterations": args.iterations,
                },
            }
        )

    out_path = results_dir / "clickbench.json"
    out_path.write_text(json.dumps(records, indent=2) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="phase", required=True)

    corpus_parser = subparsers.add_parser("corpus", help="Phase A: prepare ClickBench corpus")
    corpus_parser.add_argument("--output", type=Path, default=None)
    corpus_parser.add_argument("--raw-dir", type=Path, default=None)
    corpus_parser.add_argument("--download", action="store_true")
    corpus_parser.add_argument("--synthetic-rows", type=int, default=None)
    corpus_parser.add_argument("--partitions", type=int, default=4)
    corpus_parser.add_argument("--threads", type=int, default=8)
    corpus_parser.add_argument("--seed", type=int, default=42)
    corpus_parser.add_argument("--overwrite", action="store_true")
    corpus_parser.set_defaults(func=cmd_corpus)

    build_parser = subparsers.add_parser("build", help="Phase B: compile and stage Quixote")
    build_parser.add_argument("--worktree", type=Path, default=None)
    build_parser.add_argument("--build-out", type=Path, default=None)
    build_parser.add_argument("--scratch-dir", type=Path, default=None)
    build_parser.add_argument("--runtime-dir", type=Path, default=None)
    build_parser.add_argument("--jobs", type=int, default=0)
    build_parser.set_defaults(func=cmd_build)

    run_parser = subparsers.add_parser("run", help="Phase C: measure audited ClickBench SQL queries")
    run_parser.add_argument("--build-out", type=Path, default=None)
    run_parser.add_argument("--corpus-dir", type=Path, default=None)
    run_parser.add_argument("--results-dir", type=Path, default=None)
    run_parser.add_argument("--scratch-dir", type=Path, default=None)
    run_parser.add_argument("--cpu-list", default="")
    run_parser.add_argument("--queries", default=None)
    run_parser.add_argument("--iterations", type=int, default=3)
    run_parser.add_argument("--threads", type=int, default=0)
    run_parser.add_argument("--io-threads", type=int, default=8)
    run_parser.add_argument("--memory-limit", default=DEFAULT_MEMORY_LIMIT)
    run_parser.add_argument("--query-memory-limit", default=DEFAULT_QUERY_MEMORY_LIMIT)
    run_parser.add_argument("--max-spill-bytes", default=DEFAULT_MAX_SPILL_BYTES)
    run_parser.set_defaults(func=cmd_run)

    args = parser.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
