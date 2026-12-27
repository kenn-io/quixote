"""Capture a Quixote query profile or compare two profile bundles."""
from __future__ import annotations

import argparse
import ctypes
from ctypes.util import find_library
import hashlib
from importlib import import_module
import inspect
import json
import os
from pathlib import Path
import platform
import runpy
import shutil
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[2]
MIB = 2**20
if __name__ == "__main__":
    # The script name also names a standard library module used by cProfile.
    sys.path[0] = str(ROOT)


def compare(base, head, markdown):
    metrics = (
        ("Wall ms", "wall_ns", 1e6), ("CPU ms", "cpu_ns", 1e6),
        ("Rows in", "rows_in", 1), ("Rows out", "rows_out", 1),
        ("I/O MiB", "io_bytes", MIB), ("Groups skipped", "row_groups_pruned", 1),
        ("Pages skipped", "pages_pruned", 1), ("Build ms", "build_ns", 1e6),
        ("Probe ms", "probe_ns", 1e6), ("Spill write MiB", "spill_bytes_written", MIB),
        ("Spill read MiB", "spill_bytes_read", MIB), ("Spill ms", "spill_ns", 1e6),
        ("Peak MiB", "peak_working_bytes", MIB),
    )

    def operators(path):
        profile = json.loads((path / "profile.json").read_text())
        return {(op["id"], op["name"], op["detail"], op["parent_id"]): op
                for op in profile["operators"]}

    before, after = operators(base), operators(head)
    rows = [["Operator", "CPU delta %", *(label for label, _, _ in metrics)]]
    for key in sorted(before.keys() | after.keys(), key=lambda k: (k[:3], str(k[3]))):
        old, new = before.get(key, {}), after.get(key, {})
        name = f"{key[0]} {key[1]}"
        if not old or not new:
            name += " (added)" if new else " (removed)"
        cpu = old.get("cpu_ns", 0)
        percent = f"{100 * (new.get('cpu_ns', 0) - cpu) / cpu:+.1f}" if cpu else "n/a"
        row = [name, percent]
        for _, field, divisor in metrics:
            delta = (new[field] if new else 0) - (old[field] if old else 0)
            row.append(f"{delta:+d}" if divisor == 1 else f"{delta/divisor:+.2f}")
        rows.append(row)
    if markdown:
        rows.insert(1, ["---"] * len(rows[0]))
        print("\n".join("| " + " | ".join(row) + " |" for row in rows))
    else:
        widths = [max(map(len, col)) for col in zip(*rows)]
        for row in rows:
            print("  ".join(value.ljust(w) for value, w in zip(row, widths)).rstrip())


def native_image():
    return Path(inspect.getfile(import_module("quixote._native"))).resolve()


def sample_linux(query, path):
    lib = ctypes.CDLL(os.environ["QUIXOTE_PROFILER_LIBRARY"])
    lib.ProfilerStart.argtypes = [ctypes.c_char_p]
    if not lib.ProfilerStart(os.fsencode(path)):
        raise RuntimeError("gperftools could not start CPU sampling")
    try:
        return query.collect(profile=True)
    finally:
        lib.ProfilerStop()


def capture(args, query_id, out, *, linux_sampling=False, replay=False):
    import pyarrow as pa
    import pyarrow.parquet as pq
    import quixote as qe
    from benchmarks.tpch.audited import make_audited_context
    from benchmarks.tpch.eval import _verified_table_paths
    from benchmarks.tpch.queries import TPCH_QUERIES
    from benchmarks.tpch.compare import compare_tables
    from benchmarks.tpch.spec import TPCH_SPECS

    limit = args.memory_limit_gib * 2**30
    golden = None
    if args.spill_dir:
        args.spill_dir.mkdir(parents=True, exist_ok=True)
    with qe.Runtime(cpu_threads=args.threads, io_threads=args.io_threads, memory_limit=limit,
                    spill_directory=args.spill_dir) as rt, qe.Session(rt, query_memory_limit=limit) as session:
        if args.script:
            script = args.script.resolve()
            sys.path.insert(0, str(script.parent))
            try:
                builder = runpy.run_path(str(script)).get("query")
                if not callable(builder):
                    raise ValueError(f"{script.name} must define query(session)")
                query = builder(session)
            finally:
                sys.path.pop(0)
            name = script.name
        else:
            name = f"Q{query_id:02d}"
            data = args.data_dir or ROOT / "build/tpch-data" / f"sf{args.scale}.0"
            manifest = json.loads((data / "manifest.json").read_text())
            if float(manifest["scale"]) != args.scale:
                raise ValueError(f"requested SF {args.scale}, manifest describes SF {manifest['scale']}")
            spec = TPCH_SPECS[query_id]
            paths = _verified_table_paths(data, manifest, spec.tables)
            audited, resolve = make_audited_context(session, frozenset(paths))
            query = resolve(TPCH_QUERIES[query_id](audited, data / "tables"))
            golden = pq.read_table(data / manifest["queries"][name]["file"])
        if not isinstance(query, qe.Query):
            raise ValueError("query(session) must return a Quixote Query")
        start = time.perf_counter_ns()
        result = sample_linux(query, out / "cpu.prof") if linux_sampling else query.collect(profile=True)
        wall_ns = time.perf_counter_ns() - start
        table = pa.table(result)
        if golden is not None:
            match = compare_tables(table, golden, TPCH_SPECS[query_id])
            if not match.ok:
                raise ValueError(f"{name} golden mismatch: {match.error}")
        if replay:
            return
        profile = result.profile
        if profile is None:
            raise RuntimeError("query completed without a profile")
        for filename, export in (("profile.json", profile.to_json), ("otel.json", profile.to_otel_json),
                                 ("trace.json", profile.to_chrome_trace_json)):
            (out / filename).write_text(export() + "\n")
        # The Python operators property serializes the full native snapshot again.
        with (out / "profile.json").open() as file:
            counters = json.load(file)
        ops = sorted(counters["operators"], key=lambda op: -op["cpu_ns"])[:5]
        total = counters["total_cpu_ns"]
        lines = [profile.summary().rstrip(), f"Peak working memory {profile.peak_working_bytes/MIB:.2f} MiB",
                 "", "Top CPU operators (% of total query CPU)"]
        for op in ops:
            share = 100 * op["cpu_ns"] / total if total else 0
            lines.append(f"{share:6.2f}  {op['id']} {op['name']}  {op['detail']}")
        (out / "summary.txt").write_text("\n".join(lines) + "\n")
        with native_image().open("rb") as image:
            image_hash = hashlib.file_digest(image, "sha256").hexdigest()
        sha = subprocess.check_output(["git", "-C", ROOT, "rev-parse", "HEAD"], text=True).strip()
        dirty = subprocess.check_output(["git", "-C", ROOT, "status", "--porcelain"], text=True)
        metadata = dict(git_sha=sha, git_dirty=bool(dirty), native_sha256=image_hash, host=platform.node(), arch=platform.machine(),
                        os=platform.system(), query=name, scale=None if args.script else args.scale,
                        threads=args.threads, io_threads=args.io_threads, memory_limit_bytes=limit,
                        spill_enabled=args.spill_dir is not None, collect_wall_ns=wall_ns,
                        total_wall_ms=profile.total_wall_ms, total_cpu_ms=profile.total_cpu_ms, rows=table.num_rows,
                        golden=None if golden is None else dict(rows=golden.num_rows, matched=True))
        if linux_sampling:
            metadata["cpu_sampling"] = {"tool": "gperftools", "scope": "collect"}
        elif args.cpu_profile and sys.platform == "darwin":
            metadata["cpu_sampling"] = {"tool": "xctrace", "scope": "whole-process replay"}
        else:
            metadata["cpu_sampling"] = None
        (out / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")


def cpu_capture(args, query_id, out):
    child = [sys.executable, str(Path(__file__).resolve()), "--worker", "--out", str(out.resolve()),
             "--threads", str(args.threads), "--io-threads", str(args.io_threads),
             "--memory-limit-gib", str(args.memory_limit_gib)]
    if args.spill_dir:
        child.extend(["--spill-dir", str(args.spill_dir.resolve())])
    if args.script:
        child.extend(["--script", str(args.script.resolve())])
    else:
        child.extend(["--scale", str(args.scale), "--query", f"Q{query_id:02d}"])
        if args.data_dir:
            child.extend(["--data-dir", str(args.data_dir.resolve())])
    if sys.platform == "darwin":
        if not shutil.which("xcrun"):
            raise ValueError("install Xcode with xctrace to capture a Time Profiler recording")
        capture(args, query_id, out)
        recording = str(out / "cpu.trace")
        launch_env = []
        for name in ("PYTHONPATH", "DYLD_LIBRARY_PATH", "DYLD_FALLBACK_LIBRARY_PATH"):
            if name in os.environ:
                launch_env.extend(["--env", f"{name}={os.environ[name]}"])
        subprocess.run(["xcrun", "xctrace", "record", "--template", "Time Profiler", "--output",
                        recording, *launch_env, "--launch", "--", *child], check=True)
        export = ["xcrun", "xctrace", "export", "--input", recording]
        toc, samples = out / "toc.xml", out / "samples.xml"
        subprocess.run([*export, "--toc", "--output", toc], check=True)
        subprocess.run([*export, "--xpath", '/trace-toc/run[@number="1"]/data/table[@schema="time-profile"]',
                        "--output", samples], check=True)
        report = json.loads(subprocess.check_output([sys.executable, ROOT / "scripts/cpu_profile.py",
                                                     toc, samples]))
        (out / "xctrace_top.txt").write_text("\n".join(
            f"{item['percent']:6.2f}%  {item['function']}" for item in report["self"]) + "\n")
        return
    if not sys.platform.startswith("linux"):
        raise ValueError("CPU sampling requires Linux or macOS")

    lib = os.environ.get("QUIXOTE_PROFILER_LIBRARY") or find_library("profiler")
    if not lib:
        raise ValueError("install gperftools development files or set QUIXOTE_PROFILER_LIBRARY")
    try:
        ctypes.CDLL(lib).ProfilerStart
    except (AttributeError, OSError) as error:
        raise ValueError(f"cannot load gperftools from {lib}; check QUIXOTE_PROFILER_LIBRARY") from error
    pprof = next(([p] for p in ("pprof", "google-pprof") if shutil.which(p)), None)
    if not pprof and shutil.which("go"):
        pprof = ["go", "tool", "pprof"]
    if not pprof:
        raise ValueError("install pprof, google-pprof or Go and add it to PATH")
    if not shutil.which("readelf"):
        raise ValueError("install binutils to inspect the native module's line symbols")
    sections = subprocess.check_output(["readelf", "--wide", "--sections", native_image()], text=True)
    if ".debug_line " not in sections:
        raise ValueError("the loaded Quixote module lacks line symbols; stage the profile preset build")
    # Register threads before Quixote creates its CPU and I/O pools.
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        shim = str(Path(tmp) / "register.so")
        library = Path(lib)
        link = str(library.resolve()) if library.is_file() else f"-l:{lib}"
        cmd = [os.environ.get("CC", "cc"), "-std=c11", "-O2", "-shared", "-fPIC", "-pthread",
               str(ROOT / "benchmarks/experiments/allocation_cost/profiler_threads.c"), "-ldl", link, "-o", shim]
        if library.is_absolute():
            cmd.extend(["-I", str(library.parent.parent / "include"), f"-Wl,-rpath,{library.parent}"])
        if subprocess.run(cmd).returncode:
            raise ValueError("install a C compiler and the gperftools headers to register profiler threads")
        env = dict(os.environ, CPUPROFILE_PER_THREAD_TIMERS="1", QUIXOTE_PROFILER_LIBRARY=lib,
                   LD_PRELOAD=":".join(filter(None, (shim, lib, os.environ.get("LD_PRELOAD")))))
        env.pop("CPUPROFILE", None)
        subprocess.run(child, env=env, check=True)
    for filename, flags in (("pprof_top_self.txt", []), ("pprof_top_cum.txt", ["-cum"])):
        with (out / filename).open("w") as report:
            subprocess.run([*pprof, "-text", "-nodecount=30", *flags, str(Path(sys.executable).resolve()),
                            str(out / "cpu.prof")], stdout=report, check=True)


def query_ids(value):
    if value.lower() == "all":
        return list(range(1, 23))
    values = value.upper().split(",")
    accepted = {f"Q{i:02d}": i for i in range(1, 23)}
    if len(set(values)) != len(values) or any(q not in accepted for q in values):
        raise argparse.ArgumentTypeError("use distinct query names Q01 through Q22, or all")
    return [accepted[q] for q in values]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--query", type=query_ids, help="Q09,Q21 or all")
    mode.add_argument("--script", type=Path, help="Python file defining query(session)")
    mode.add_argument("--compare", nargs=2, type=Path, metavar=("BASE", "HEAD"))
    parser.add_argument("--format", choices=("markdown", "text"), default="text")
    parser.add_argument("--scale", type=int, choices=(1, 10, 100), default=1)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--io-threads", type=int, default=2)
    parser.add_argument("--memory-limit-gib", type=int, default=8)
    parser.add_argument("--spill-dir", type=Path)
    parser.add_argument("--data-dir", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--cpu-profile", action="store_true")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    try:
        if args.compare:
            compare(*args.compare, args.format == "markdown")
            return
        if min(args.threads, args.io_threads, args.memory_limit_gib) <= 0:
            raise ValueError("thread counts and memory limit must be positive")
        if args.out is None:
            raise ValueError("capture requires --out DIR")
        ids = args.query or [None]
        if args.worker:
            capture(args, ids[0], args.out, linux_sampling=sys.platform.startswith("linux"),
                    replay=sys.platform == "darwin")
            return
        for query_id in ids:
            target = args.out if len(ids) == 1 else args.out / f"Q{query_id:02d}"
            if target.exists() and (not target.is_dir() or any(target.iterdir())):
                raise ValueError(f"output directory already contains files: {target}")
            target.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
                out = Path(tmp) / "bundle"
                out.mkdir()
                (cpu_capture if args.cpu_profile else capture)(args, query_id, out)
                out.rename(target)
            print(target)
    except (ValueError, RuntimeError, KeyError, OSError, subprocess.CalledProcessError) as err:
        parser.exit(1, f"profile: {err}\n")


if __name__ == "__main__":
    main()
