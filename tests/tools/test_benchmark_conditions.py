"""A first run and a warm session are measured, named and kept apart as docs/benchmarking.md says."""
from __future__ import annotations

import argparse
import datetime as dt
from decimal import Decimal
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))

from benchmarks import clients, conditions, first_run, kept_queries
from benchmarks.engines import DUCKDB_DEV
from benchmarks.tpch import cpus

FIRST, WARM = conditions.FIRST_RUN, conditions.WARM_SESSION


def test_reports_without_a_condition_or_with_two_are_refused():
    assert conditions.result_name("duckdb", 64, FIRST) == "duckdb-64t-first-run.json"
    assert conditions.shared_condition([("a", {"condition": WARM}), ("b", {"condition": WARM})]) == WARM
    for unnamed in ({}, {"condition": None}, {"condition": "cold"}):
        with pytest.raises(ValueError, match="old.json does not say whether it is a first run or a warm session"):
            conditions.shared_condition([("new.json", {"condition": WARM}), ("old.json", unnamed)])
    with pytest.raises(ValueError, match="one table cannot show both conditions: a is a first run, b is a warm session"):
        conditions.shared_condition([("a", {"condition": FIRST}), ("b", {"condition": WARM})])


@pytest.fixture
def small_data(tmp_path: Path) -> Path:
    """A TPC-H data set with the answer of Q6, which reads one table, and of Q14, which reads two."""
    for name in ("tables", "golden"):
        (tmp_path / name).mkdir()
    pq.write_table(pa.table({"x": range(100_000)}), tmp_path / "tables" / "lineitem.parquet")
    pq.write_table(pa.table({"revenue": [1.5]}), tmp_path / "golden" / "q06.parquet")
    pq.write_table(pa.table({"promo_revenue": [2.5]}), tmp_path / "golden" / "q14.parquet")
    (tmp_path / "manifest.json").write_text(json.dumps({"scale": "small"}))
    return tmp_path


def test_a_first_run_registers_the_tables_of_the_query_on_the_clock(small_data: Path, monkeypatch):
    from benchmarks.tpch import harness

    calls, clock = [], iter([10.0, 10.5, 12.5])
    monkeypatch.setattr(first_run.time, "perf_counter", lambda: calls.append("clock") or next(clock))
    execute = lambda qid: calls.append(f"Q{qid}") or pa.table({"promo_revenue": [2.5]})
    register = lambda tables: calls.append(tuple(sorted(tables)))
    (record,) = harness.time_queries(small_data, execute, register=register, first_run=True, runs=1, queries=[14])
    # The clock covers both parts and nothing else, and the answer comes from the timed run.
    assert calls == ["clock", ("lineitem", "part"), "clock", "Q14", "clock"]
    assert (record["register_ms"], record["query_ms"], record["samples_ms"], record["median_ms"]) == ([500.0], [2000.0], [2500.0], 2500.0)
    for queries, runs in (([6, 14], 1), ([6], 3)):
        with pytest.raises(ValueError, match="one run of one query"):
            harness.time_queries(small_data, execute, register=register, first_run=True, runs=runs, queries=queries)


def test_a_first_run_fails_if_python_loads_modules_on_the_clock(tmp_path: Path, monkeypatch):
    (tmp_path / "loaded_with_the_first_result").mkdir()
    for name in ("__init__", "part"):
        (tmp_path / "loaded_with_the_first_result" / f"{name}.py").touch()
    monkeypatch.syspath_prepend(tmp_path)
    execute = lambda: __import__("loaded_with_the_first_result.part")
    with pytest.raises(RuntimeError, match="Q14: the clock saw Python load 2 modules, most of them from loaded_with_the_first_result"):
        first_run.measure("Q14", lambda: None, execute)
    # Now they are loaded, as if the runner had imported them.
    assert first_run.measure("Q14", lambda: None, execute)[1]["median_ms"] >= 0


@pytest.mark.parametrize("frontend", ["plans", "sql"])
def test_a_first_run_of_quixote_fails_if_python_loads_modules_on_the_clock(frontend: str, tmp_path: Path, monkeypatch):
    evaluate = pytest.importorskip("benchmarks.tpch.eval")
    if not os.getenv("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    money = pa.decimal128(15, 2)
    for name in ("tables", "golden"):
        (tmp_path / name).mkdir()
    pq.write_table(pa.table({"l_shipdate": [dt.date(1994, 6, 1)], "l_quantity": pa.array([Decimal(1)], money),
                             "l_extendedprice": pa.array([Decimal(100)], money), "l_discount": pa.array([Decimal("0.06")], money)}),
                   tmp_path / "tables" / "lineitem.parquet")
    pq.write_table(pa.table({"revenue": pa.array([Decimal(6)], pa.decimal128(38, 4))}), tmp_path / "golden" / "q06.parquet")
    (tmp_path / "manifest.json").write_text(json.dumps({"scale": "small", "tables": {"lineitem": {"file": "tables/lineitem.parquet"}},
                                                        "queries": {"Q06": {"file": "golden/q06.parquet"}}}))
    # DuckDB would have to download the extension that has the official text.
    monkeypatch.setattr(evaluate.harness, "load_tpch_sql_queries", lambda: {6: "SELECT sum(l_extendedprice * l_discount) AS revenue FROM lineitem"})
    (tmp_path / f"loaded_by_{frontend}.py").touch()
    monkeypatch.syspath_prepend(tmp_path)
    collect = evaluate.qe.Query.collect
    monkeypatch.setattr(evaluate.qe.Query, "collect", lambda *args, **kwargs: __import__(f"loaded_by_{frontend}") and collect(*args, **kwargs))
    # The second run finds the module loaded, as if the runner had imported it.
    for status, error in (("fail", f"RuntimeError: Q06: the clock saw Python load 1 modules, most of them from loaded_by_{frontend}."), ("pass", None)):
        (record,) = evaluate.run_eval(tmp_path, mode="benchmark", frontend=frontend, query_ids=[6], threads=1, runs=1, first_run=True)["queries"]
        assert record["status"] == status and (record["error"] or "").startswith(error or "")


def test_a_first_run_with_a_wrong_answer_does_not_count(small_data: Path):
    from benchmarks.tpch import harness

    (record,) = harness.time_queries(small_data, lambda qid: pa.table({"promo_revenue": [2.6]}), first_run=True, runs=1, queries=[14])
    assert record["status"] == "fail" and "Q14 mismatch" in record["error"] and "median_ms" not in record


def test_a_warm_session_registers_every_table_before_it_runs_anything(small_data: Path):
    from benchmarks.tpch import harness
    from benchmarks.tpch.spec import TPCH_TABLES

    calls = []
    (record,) = harness.time_queries(small_data, lambda qid: calls.append(qid) or pa.table({"revenue": [1.5]}),
                                     register=lambda tables: calls.append(tuple(tables)), runs=3, queries=[6])
    assert calls == [tuple(TPCH_TABLES), 6, 6, 6, 6] and len(record["samples_ms"]) == 3 and "register_ms" not in record


RUNNER = """
import argparse, json, os, pathlib, sys
parser = argparse.ArgumentParser(); parser.add_argument("--first-run", action="store_true")
for name in ("--runs", "--queries", "--out", "--log", "--break", "--fail"): parser.add_argument(name)
args = parser.parse_args(); log = pathlib.Path(args.log)
with log.open("a") as file: print(args.queries, args.runs, args.first_run, os.getpid(), "BENCHMARK_LOCK_FD" in os.environ, file=file)
if vars(args)["break"] == args.queries: sys.exit("cannot run it")
if args.fail == args.queries:
    json.dump({"condition": "first-run", "engine": "e", "version": "1", "threads": 8, "settings": {}, "summary": {"simd_ok": None}, "queries": [
        {"query": f"Q{args.queries}", "status": "fail", "error": "MemoryError: too large"}]}, open(args.out, "w"))
    sys.exit("too large")
n = len(log.read_text().splitlines()); q = int(args.queries)
json.dump({"condition": "first-run", "engine": "e", "version": "1", "threads": 8, "settings": {}, "summary": {"simd_ok": None}, "queries": [
    {"query": f"Q{q:02d}", "status": "pass", "rows": 1, "samples_ms": [n + 0.5], "register_ms": [0.5], "query_ms": [float(n)], "median_ms": n + 0.5,
     "min_ms": n + 0.5, "peak_working_bytes": n}]}, open(args.out, "w"))
"""


def _drive(tmp_path: Path, data: Path, *options: str) -> subprocess.CompletedProcess:
    (tmp_path / "runner.py").write_text(RUNNER)
    return subprocess.run([sys.executable, "benchmarks/first_run.py", "--data-dir", str(data), "--queries", "6,14", "--runs", "3",
                           "--out", str(tmp_path / "report.json"), "--", sys.executable, str(tmp_path / "runner.py"),
                           "--log", str(tmp_path / "log"), *options], cwd=REPO_ROOT, capture_output=True, text=True)


def test_every_query_and_run_gets_a_process_of_its_own(small_data: Path):
    done = _drive(small_data, small_data)
    assert done.returncode == 0, done.stderr
    started = [line.split() for line in (small_data / "log").read_text().splitlines()]
    assert [s[0] for s in started] == ["6", "14"] * 3 and len({s[3] for s in started}) == 6
    assert all(s[1:3] == ["1", "True"] for s in started)
    report = json.loads((small_data / "report.json").read_text())
    q6, q14 = report["queries"]
    assert (report["condition"], report["runs"], report["summary"]["passed"], report["summary"]["simd_ok"]) == (FIRST, 3, 2, None)
    # The processes 1, 3 and 5 ran Q6. The median is over them, and the peak is their largest.
    assert (q6["samples_ms"], q6["median_ms"], q6["query_ms"], q6["peak_working_bytes"]) == ([1.5, 3.5, 5.5], 3.5, [1.0, 3.0, 5.0], 5)
    assert report["total_median_ms"] == q6["median_ms"] + q14["median_ms"] and len(q6["disk_read_bytes"]) == 3


def test_a_first_run_that_fails_leaves_the_others_their_times(small_data: Path):
    done = _drive(small_data, small_data, "--fail", "14")
    assert done.returncode == 1 and done.stderr.splitlines()[-2:] == ["MemoryError: too large", "Query Q14 failed."]
    report = json.loads((small_data / "report.json").read_text())
    q6, q14 = report["queries"]
    assert q6["status"] == "pass" and len(q6["samples_ms"]) == 3
    assert q14 == {"query": "Q14", "status": "fail", "error": "MemoryError: too large"}
    assert report["total_median_ms"] is None and (report["summary"]["passed"], report["summary"]["failed"]) == (1, 1)


def test_a_process_that_dies_ends_the_first_runs(small_data: Path):
    done = _drive(small_data, small_data, "--break", "14")
    assert done.returncode and "cannot run it" in done.stderr and "The first run of query 14 failed." in done.stderr
    assert not (small_data / "report.json").exists()


def test_processes_that_are_not_alike_are_not_merged():
    def report(**changes):
        times = first_run.times(1.0, 2.0)
        return {"condition": FIRST, "engine": "e", "version": "1", "threads": 8, "settings": {}, "summary": {},
                "queries": [{"query": "Q06", "status": "pass", "rows": 1, "disk_read_bytes": 0, **times}], **changes}

    assert first_run.merge([report(), report()], 2)["queries"][0]["samples_ms"] == [3.0, 3.0]
    with pytest.raises(ValueError, match="differ in version"):
        first_run.merge([report(), report(version="2")], 2)
    with pytest.raises(ValueError, match="Q06 needs 3 processes"):
        first_run.merge([report(), report()], 3)


@pytest.mark.skipif(sys.platform != "linux", reason="only Linux can drop a file from the page cache")
def test_missing_parts_of_a_file_are_read_before_a_process_starts(small_data: Path):
    import os

    path = small_data / "tables" / "lineitem.parquet"
    path.write_bytes(os.urandom(5 * 4096 + 7))

    def in_memory() -> int:
        """The bytes of the file that the page cache holds, as the system says."""
        said = subprocess.run([shutil.which("fincore") or pytest.skip("needs fincore"), "--bytes", "--noheadings", "--output", "RES",
                               str(path)], capture_output=True, text=True, check=True)
        return int(said.stdout)

    first_run.read_missing([path])
    assert first_run.read_missing([path]) == 0
    with path.open("rb") as file:
        os.fsync(file.fileno())
        os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    if in_memory():
        pytest.skip("this file system keeps the file in memory")
    assert first_run.read_missing([path]) == path.stat().st_size
    assert in_memory() >= path.stat().st_size and first_run.read_missing([path]) == 0


def test_a_quixote_build_without_its_vector_code_fails_like_any_other_engine(tmp_path: Path, monkeypatch):
    evaluate = pytest.importorskip("benchmarks.tpch.eval")
    from benchmarks.tpch import simd_audit, suite

    broken = simd_audit.SimdAuditReport(ok=False, status="fail", platform_arch="x86_64", avx2_objects={}, baseline_leaks={},
                                        symmetry_gaps=[], neon_objects={}, errors=["no AVX2 object"])
    monkeypatch.setattr(evaluate, "verify_manifest", lambda data_dir: {})
    monkeypatch.setattr(evaluate, "audit_build_simd", lambda root, build: broken)
    # The suite records this error for the engine and goes on with the next one.
    with pytest.raises(subprocess.CalledProcessError) as failure:
        suite.check_quixote(argparse.Namespace(data_dir=tmp_path, build_dir=tmp_path), "quixote")
    assert "no AVX2 object" in failure.value.stderr


def _turns(*pairs: tuple[float, float]) -> dict:
    return {"queries": [{"turn": {"wall_s": wall, "cpu_s": 1.0, "other_cpu_s": other}} for wall, other in pairs]}


def test_a_program_that_starts_late_in_a_run_is_noticed():
    from benchmarks.tpch import suite

    late = _turns(*[(5.0, 0.0)] * 40, *[(5.0, 10.0)] * 4)
    assert cpus.busiest_stretch(late) == 2.0  # The mean over the whole run is 0.18.
    assert "2.00 of the socket's CPUs" in suite.disturbance(late, 0.5) and not suite.disturbance(late, None)
    # Two busy queries with a quiet one between them: every 20 seconds have 0.5, and all 30 seconds have more.
    assert cpus.busiest_stretch(_turns((100.0, 0.0), (10.0, 10.0), (10.0, 0.0), (10.0, 10.0), (100.0, 0.0))) == 0.667
    # One short query says little, but the 20 seconds around it do. A long query is a stretch of its own.
    assert cpus.busiest_stretch(_turns((9.0, 0.0), (1.0, 4.0), (10.0, 0.0), (10.0, 0.0))) == 0.2
    assert cpus.busiest_stretch(_turns((40.0, 4.0), (1.0, 0.5))) == pytest.approx(0.11, abs=0.001)
    assert cpus.busiest_stretch(_turns((2.0, 1.0), (3.0, 1.0))) == 0.4  # A run of less than 20 seconds counts as a whole.
    assert cpus.busiest_stretch({"queries": [{"query": "Q01"}]}) is None
    # The processes of first runs took turns, so their order is not that of the queries.
    assert cpus.busiest_stretch({"turns": [{"wall_s": 20.0, "other_cpu_s": 30.0}], "queries": []}) == 1.5


def test_the_load_of_others_on_macos_comes_from_their_processes(tmp_path: Path, monkeypatch):
    me = os.getpid()
    listed = iter([
        f"1 0 10:00.00\n{me} 1 1:00.00\n70 {me} 0:05.00\n71 70 0:01.00\n80 1 1:02:03.50\n81 1 0:09.00\n",
        # Ours worked on, 80 used 2.5 s, 81 ended, and 82 is new.
        f"1 0 10:00.00\n{me} 1 1:30.00\n70 {me} 0:25.00\n71 70 0:11.00\n80 1 1:02:06.00\n82 1 0:00.40\n"])
    monkeypatch.setattr(cpus.sys, "platform", "darwin")
    monkeypatch.setattr(cpus.subprocess, "run", lambda *args, **kwargs: argparse.Namespace(stdout=next(listed)))
    monkeypatch.setattr(cpus, "socket_cpus", lambda pinned: [])
    with (tmp_path / "lock").open("a") as file, cpus.Turns(file).query(last=True) as usage:
        pass
    assert usage["other_cpu_s"] == 2.9


def test_a_burst_beside_a_single_query_is_noticed():
    from benchmarks.tpch import suite

    def report(wall: float, other: float) -> dict:
        quiet = {"wall_s": 10.0, "cpu_s": 1.0, "other_cpu_s": 0.0}
        return {"queries": [{"query": "Q01", "turn": quiet}, {"query": "Q02", "turn": {"wall_s": wall, "cpu_s": 1.0, "other_cpu_s": other}},
                            {"query": "Q03", "turn": quiet}]}

    # Five processors for one second are 0.24 over the 21 seconds around them.
    assert cpus.busiest_stretch(report(1.0, 5.0)) < 0.5
    assert "more than 1 of the socket's CPUs busy beside Q02" in suite.disturbance(report(1.0, 5.0), 0.5)
    # The limit of a laptop is higher, and without one nothing counts.
    assert not suite.disturbance(report(1.0, 5.0), 2.5) and not suite.disturbance(report(1.0, 5.0), None)
    # Beside a query of 20 ms the record can be that wrong without any other program.
    assert not suite.disturbance(report(0.02, 0.15), 0.5)
    # First runs of one query are several processes.
    first = {"queries": [], "turns": [{"query": "Q07", "wall_s": 1.0, "other_cpu_s": 0.0}, {"query": "Q07", "wall_s": 1.0, "other_cpu_s": 2.0}]}
    assert cpus.disturbed_queries(first, 0.5) == ["Q07"]


@pytest.mark.parametrize("benchmark", ["tpch", "clickbench"])
def test_a_suite_starts_first_runs_through_the_driver(benchmark: str, tmp_path: Path):
    import importlib

    suite = importlib.import_module(f"benchmarks.{benchmark}.suite")
    args = argparse.Namespace(condition=FIRST, data_dir=tmp_path, runs=3, io_threads="default", memory_limit="default",
                              query_memory_limit="default", max_spill_bytes="none", build_dir=tmp_path, queries=None)
    count = {"tpch": 22, "clickbench": 43}[benchmark]
    for engine in ("duckdb", "duckdb-dev", "quixote-sql-open"):
        cmd, _ = suite.engine_command(engine, args, 8, tmp_path / "out.json")
        driver, runner = cmd[:cmd.index("--")], cmd[cmd.index("--") + 1:]
        assert "benchmarks/first_run.py" in driver and driver[driver.index("--runs") + 1] == "3"
        assert len(driver[driver.index("--queries") + 1].split(",")) == count
        # The driver gives each process its query and its file. A runtime for the whole suite would not be a first run.
        assert not {"--runs", "--queries", "--out", "--one-runtime"} & set(runner)
        args.condition = WARM
        warm, _ = suite.engine_command(engine, args, 8, tmp_path / "out.json")
        assert "benchmarks/first_run.py" not in warm and ("--one-runtime" in warm) == (engine == "quixote-sql-open")
        # Only the development build replaces the version that the script pins.
        for command in (runner, warm):
            assert [word for word in command if word.startswith("duckdb==")] == ([DUCKDB_DEV] if engine == "duckdb-dev" else [])
        args.condition = FIRST


@pytest.mark.parametrize("benchmark", ["tpch", "clickbench"])
def test_a_query_that_fails_costs_the_total_and_not_the_times_of_the_others(benchmark: str, tmp_path: Path, monkeypatch, capsys):
    import importlib

    harness = importlib.import_module(f"benchmarks.{benchmark}.harness")
    answer = pa.table({"x": [1]})
    monkeypatch.setattr(harness, "load_manifest", lambda data_dir: {"scale": "1"})
    if benchmark == "tpch":
        monkeypatch.setattr(harness.pq, "read_table", lambda path: answer)
        monkeypatch.setattr(harness, "compare_tables", lambda *args, **kwargs: argparse.Namespace(ok=True))
    else:
        monkeypatch.setattr(harness, "verify_query", lambda *args, **kwargs: None)

    def measure(qid: int, runs: int) -> tuple[pa.Table, list[float]]:
        if qid == 5:
            raise MemoryError("the limit is 1 GiB")
        return answer, [float(qid)] * runs

    records = harness.time_queries(tmp_path, measure=measure, runs=3, queries=[4, 5, 6])
    report = harness.build_report(engine="fake", version="1", data_dir=tmp_path, threads=2, runs=3, records=records)
    with pytest.raises(SystemExit) as ended:
        harness.write_report(report, tmp_path / "fake.json")
    assert ended.value.code == 1 and capsys.readouterr().err == "MemoryError: the limit is 1 GiB\nQuery Q05 failed.\n"
    written = json.loads((tmp_path / "fake.json").read_text())
    assert [(q["query"], q["status"], q.get("median_ms")) for q in written["queries"]] == [("Q04", "pass", 4.0), ("Q05", "fail", None), ("Q06", "pass", 6.0)]
    assert written["queries"][1]["error"] == "MemoryError: the limit is 1 GiB"
    assert written["total_median_ms"] is None and written["summary"] == {"passed": 2, "failed": 1, "total": 3}


@pytest.mark.parametrize("benchmark", ["tpch", "clickbench"])
def test_a_stopped_run_of_clickhouse_goes_on_with_the_next_query(benchmark: str, tmp_path: Path, monkeypatch):
    import importlib

    harness = importlib.import_module(f"benchmarks.{benchmark}.harness")
    answer, ran = pa.table({"x": [1]}), []
    kept = kept_queries.of_run(tmp_path / "clickhouse-local-12t-warm-session.json", "clickhouse-local", tmp_path / "lock", {})
    monkeypatch.setenv(kept_queries.VARIABLE, str(kept))
    if benchmark == "tpch":
        monkeypatch.setattr(harness.pq, "read_table", lambda path: answer)
        monkeypatch.setattr(harness, "compare_tables", lambda *args, **kwargs: argparse.Namespace(ok=True))
    else:
        monkeypatch.setattr(harness, "load_manifest", lambda data_dir: {})
        monkeypatch.setattr(harness, "verify_query", lambda *args, **kwargs: None)

    def run(stop_at: int | None = None) -> list[dict]:
        def measure(qid: int, runs: int) -> tuple[pa.Table, list[float]]:
            ran.append(qid)
            if qid == stop_at:
                raise SystemExit("stopped")
            return answer, [float(len(ran))] * runs
        return harness.time_queries(tmp_path, measure=measure, runs=3, queries=[4, 5, 6, 7])

    for stop_at in (5, 7):
        with pytest.raises(SystemExit):
            run(stop_at)
    records = run()
    # Only the query that was stopped ran again. All others kept the times of the process that measured them.
    assert ran == [4, 5, 5, 6, 7, 7]
    assert [(r["query"], r["samples_ms"]) for r in records] == [("Q04", [1.0] * 3), ("Q05", [3.0] * 3), ("Q06", [4.0] * 3), ("Q07", [6.0] * 3)]


@pytest.mark.parametrize("benchmark", ["tpch", "clickbench"])
def test_only_a_stopped_suite_keeps_queries_and_only_of_clickhouse(benchmark: str, tmp_path: Path, monkeypatch):
    import importlib

    suite = importlib.import_module(f"benchmarks.{benchmark}.suite")
    data, out, seen = tmp_path / "data", tmp_path / "out", []
    data.mkdir()
    (data / "manifest.json").write_text(json.dumps({"scale": "small", "dataset": "small", "rows": 1, "partitions": 1, "queries": {},
                                                    "tables": {"lineitem": {"file": "tables/lineitem.parquet", "sha256": "0"}}}))
    monkeypatch.setattr(suite, "source_revision", lambda: {"commit": "0" * 40, "dirty": False})

    def start(engine: str = "clickhouse-local", condition: str = WARM, ends: BaseException = SystemExit("stopped"), lock: bool = True):
        def run(cmd, env, timeout, lock_fd=()):
            path = Path(env[kept_queries.VARIABLE]) if kept_queries.VARIABLE in env else None
            seen.append(path and list(kept_queries.KeptQueries(path).records))
            if path:
                kept_queries.KeptQueries(path).add({"query": f"Q{len(seen)}"})
            raise ends
        monkeypatch.setattr(suite, "run_engine", run)
        monkeypatch.setattr(sys, "argv", ["suite.py", "--condition", condition, "--data-dir", str(data), "--out-dir", str(out / condition), "--engines", engine,
                                          "--threads", "1", "--runs", "3", "--pin", "none", *(["--lock", str(tmp_path / "lock")] if lock else [])])
        with pytest.raises(SystemExit):
            suite.main()

    start()
    start()
    assert seen == [[], ["Q1"]]
    # After a failure it begins again. That one is on record, without the name of the file, which is a path of this machine.
    start(ends=subprocess.CalledProcessError(1, "clickhouse", stderr="Query Q05 failed."))
    start()
    assert seen[2:] == [["Q1", "Q2"], []] and ".kept" not in (out / WARM / "suite.json").read_text()
    # Without the lock no query has its own record of other programs. First runs and other engines keep nothing.
    start(lock=False)
    start(condition=FIRST)
    start(engine="chdb")
    assert seen[4:] == [None, None, None]


def test_kept_queries_count_only_for_the_same_setup(tmp_path: Path, monkeypatch):
    from benchmarks.tpch import suite

    data, seen = tmp_path / "data", []
    data.mkdir()
    (data / "manifest.json").write_text(json.dumps({"scale": "small", "queries": {}, "tables": {}}))
    monkeypatch.setattr(suite, "source_revision", lambda: {"commit": commit, "dirty": False})

    def run(cmd, env, timeout, lock_fd=()):
        kept = kept_queries.KeptQueries(Path(env[kept_queries.VARIABLE]))
        seen.append(list(kept.records))
        kept.add({"query": f"Q{len(seen)}"})
        raise SystemExit("stopped")

    monkeypatch.setattr(suite, "run_engine", run)
    monkeypatch.setattr(clients, "BUILD_DIR", tmp_path)
    for commit, runs, program, temporary in (("a", 3, "1", "x"), ("a", 3, "1", "x"), ("a", 5, "1", "x"), ("b", 5, "1", "x"), ("b", 5, "22", "x"),
                                             ("b", 5, "22", "y"), ("b", 5, "22", "y")):
        if not (client := tmp_path / "clickhouse").exists() or client.read_text() != program:
            client.write_text(program)
        (tmp_path / temporary).mkdir(exist_ok=True)
        monkeypatch.setenv("TMPDIR", str(tmp_path / temporary))
        monkeypatch.setattr(sys, "argv", ["suite.py", "--condition", WARM, "--data-dir", str(data), "--out-dir", str(tmp_path / "out"), "--engines",
                                          "clickhouse-local", "--threads", "1", "--runs", str(runs), "--pin", "none", "--lock", str(tmp_path / "lock")])
        with pytest.raises(SystemExit):
            suite.main()
    assert seen == [[], ["Q1"], [], [], [], [], ["Q6"]]
    # The same number of other cores.
    monkeypatch.setattr(suite, "physical_cores", lambda node: cores)
    for cores in ([0, 1], [0, 1], [2, 3]):
        sys.argv[sys.argv.index("--pin") + 1] = "physical"
        with pytest.raises(SystemExit):
            suite.main()
    assert seen[7:] == [[], ["Q8"], []]
    # Without a binding the engine runs on the CPUs that the suite may use.
    sys.argv[sys.argv.index("--pin") + 1] = "none"
    for allowed in ([0, 1], [0, 1], [2, 3]):
        monkeypatch.setattr(kept_queries, "allowed_cpus", lambda: allowed)
        with pytest.raises(SystemExit):
            suite.main()
    assert seen[10:] == [[], ["Q11"], []]


def test_a_suite_needs_a_condition_and_keeps_to_it(tmp_path: Path):
    from benchmarks.tpch import suite

    for script in ("benchmarks/tpch/suite.py", "benchmarks/clickbench/suite.py"):
        done = subprocess.run([sys.executable, script, "--data-dir", str(tmp_path), "--out-dir", str(tmp_path / "out")],
                              cwd=REPO_ROOT, capture_output=True, text=True)
        assert done.returncode == 2 and "--condition" in done.stderr
    expected = dict.fromkeys(("data_scale", "dataset_sha256", "source", "pin", "numa_node", "timed_runs", "io_threads", "memory_limit",
                              "query_memory_limit"))
    with pytest.raises(ValueError, match="condition: existing='warm-session' vs current='first-run'"):
        suite.validate_resume_manifest({**expected, "condition": WARM, "runs": [{}]}, {**expected, "condition": FIRST, "host": {}})


def test_a_first_run_must_say_how_long_each_part_took(tmp_path: Path):
    from benchmarks.tpch import suite

    parts = {"samples_ms": [3.0] * 3, "register_ms": [1.0] * 3, "query_ms": [2.0] * 3}
    report = {"condition": FIRST, "engine": "duckdb", "version": "1", "threads": 8, "runs": 3, "total_median_ms": 66.0,
              "settings": {"options": {}}, "summary": {"passed": 22, "failed": 0}, "queries": [dict(parts) for _ in range(22)]}
    path = tmp_path / "duckdb-8t-first-run.json"

    def complete(condition: str = FIRST) -> bool:
        path.write_text(json.dumps(report))
        return suite.is_complete_report(path, "duckdb", 8, condition)

    assert complete() and not complete(WARM)
    report["queries"][7]["register_ms"] = [1.0] * 2
    assert not complete()


def test_a_chart_names_its_condition_and_refuses_unnamed_and_mixed_results(tmp_path: Path):
    sys.path[:0] = [str(REPO_ROOT / "scripts"), str(REPO_ROOT / "tests" / "tools")]
    import publish_benchmarks as publish
    from test_tpch_suite import _rewrite, _scaling_dir

    def sweep(name: str, engine: str, condition: str | None) -> Path:
        """As the suite wrote it, or with another condition in the suite's record, in the report and in its name."""
        directory = _scaling_dir(tmp_path, name, "a" * 40, "CPU", [(engine, 8, 30.0)])
        if condition != WARM:
            import hashlib
            old, new = directory / f"{engine}-8t-{WARM}.json", directory / f"{engine}-8t{'-' + condition if condition else ''}.json"
            old.rename(new)
            _rewrite(new, lambda r: r.update(condition=condition))
            _rewrite(directory / "suite.json", lambda s: s.update(condition=condition, data_scale="1") or s["runs"][0].update(
                result=new.name, sha256=hashlib.sha256(new.read_bytes()).hexdigest()))
        _rewrite(directory / "suite.json", lambda s: s.update(data_scale="1"))
        return directory

    # A result that was set aside leaves no file. The line must not go straight across its thread count.
    gap = _scaling_dir(tmp_path, "gap", "a" * 40, "CPU", [("duckdb", 16, 20.0), ("duckdb", 4, 60.0), ("acero", 4, 90.0)])
    _rewrite(gap / "suite.json", lambda s: s.update(data_scale="1") or s["runs"].append({"engine": "duckdb", "threads": 8, "status": "disturbed", "error": "busy"}))
    with pytest.raises(ValueError, match="duckdb at 8 threads: disturbed .busy."):
        publish.local_chart(gap, "light")
    assert "DuckDB" not in publish.local_chart(gap, "light", ["acero"])

    warm, first = sweep("warm", "duckdb", WARM), sweep("first", "duckdb", FIRST)
    assert "Warm session" in publish.local_chart(warm, "light") and "First run" in publish.local_chart(first, "light")
    with pytest.raises(ValueError, match="does not say whether it is a first run or a warm session"):
        publish.local_chart(sweep("unnamed", "duckdb", None), "light")
    # A report of the other condition cannot hide under a right name.
    _rewrite(warm / f"duckdb-8t-{WARM}.json", lambda r: r.update(condition=FIRST))
    with pytest.raises(ValueError, match="cannot show both conditions"):
        publish.local_chart(warm, "light")


def test_disk_reads_are_unknown_where_the_system_counts_something_else(monkeypatch):
    monkeypatch.setattr(sys, "platform", "darwin")
    before = first_run.disk_bytes_read()
    assert before is None and first_run.disk_bytes_read(before) is None


def test_the_runners_load_where_python_has_no_posix_modules():
    # As on Windows, where the runners work and the suites do not. CI runs no tests of the tools there.
    code = ("import sys; sys.modules.update(resource=None, fcntl=None); "
            "import benchmarks.first_run, benchmarks.clients, benchmarks.tpch.harness, benchmarks.clickbench.harness")
    done = subprocess.run([sys.executable, "-c", code], cwd=REPO_ROOT, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr


@pytest.mark.skipif(not __import__("os").getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("options", [{"frontend": "plans"}, {"frontend": "sql"}, {"frontend": "sql", "open_scans": True}])
def test_a_first_run_of_quixote_times_registering_and_the_query(tmp_path: Path, options: dict):
    import datetime as dt
    from decimal import Decimal

    from benchmarks.tpch.eval import run_eval

    for name in ("tables", "golden"):
        (tmp_path / name).mkdir()
    pq.write_table(pa.table({"l_shipdate": [dt.date(1994, 5, 1)], "l_quantity": [Decimal("2.00")],
                             "l_extendedprice": [Decimal("100.00")], "l_discount": [Decimal("0.06")]}), tmp_path / "tables" / "lineitem.parquet")
    pq.write_table(pa.table({"revenue": [Decimal("6.0000")]}), tmp_path / "golden" / "q06.parquet")
    (tmp_path / "manifest.json").write_text(json.dumps({
        "scale": "tiny", "threads": 2, "tables": {"lineitem": {"file": "tables/lineitem.parquet"}},
        "queries": {"Q06": {"file": "golden/q06.parquet"}}}))
    report = run_eval(tmp_path, mode="benchmark", query_ids=[6], runs=1, threads=2, first_run=True, **options)
    (record,) = report["queries"]
    assert (record["status"], report["condition"]) == ("pass", FIRST)
    assert record["samples_ms"] == pytest.approx([record["register_ms"][0] + record["query_ms"][0]], abs=0.002)
    # Hand-written plans open their files in the query.
    assert (record["register_ms"][0] > 0) == (options["frontend"] == "sql")
