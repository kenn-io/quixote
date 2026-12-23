"""Behavior of the shared TPC-H runner harness and suite core selection."""
from contextlib import contextmanager
from decimal import Decimal
import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from benchmarks.engines import CONFIGURATIONS  # noqa: E402
from benchmarks.tpch import cpus, harness  # noqa: E402


def _dataset(tmp_path: Path, golden: "pa.Table") -> Path:
    (tmp_path / "golden").mkdir()
    pq.write_table(golden, tmp_path / "golden" / "q06.parquet")
    (tmp_path / "manifest.json").write_text(json.dumps({"scale": "fixture"}))
    return tmp_path


def _revenue(value: str) -> "pa.Table":
    return pa.table({"revenue": pa.array([Decimal(value)], pa.decimal128(38, 4))})


def test_time_queries_times_only_verified_results(tmp_path: Path):
    data_dir = _dataset(tmp_path, _revenue("123.4500"))
    calls = []

    def execute(qid: int):
        calls.append(qid)
        return _revenue("123.45")

    records = harness.time_queries(data_dir, execute, runs=3, queries=[6])
    assert calls == [6, 6, 6, 6]  # one verified warmup plus three timed runs
    assert records[0]["query"] == "Q06"
    assert len(records[0]["samples_ms"]) == 3
    report = harness.build_report(engine="e", version="1", data_dir=data_dir, threads=2, runs=3, records=records)
    assert report["summary"] == {"passed": 1, "failed": 0, "total": 1}


def test_time_queries_rejects_wrong_answer_before_timing(tmp_path: Path):
    data_dir = _dataset(tmp_path, _revenue("123.4500"))
    calls = []

    def execute(qid: int):
        calls.append(qid)
        return _revenue("123.46")

    with pytest.raises(RuntimeError, match="Q06 mismatch"):
        harness.time_queries(data_dir, execute, runs=3, queries=[6])
    assert calls == [6]


def _held(lock: Path) -> bool:
    fcntl = pytest.importorskip("fcntl")
    with lock.open() as other:
        try:
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False


@contextmanager
def _taken(lock: Path):
    """The lock as a suite hands it to a runner."""
    fcntl = pytest.importorskip("fcntl")
    with lock.open("a") as file:
        fcntl.flock(file, fcntl.LOCK_EX)
        yield file


def test_a_runner_holds_the_shared_machine_only_while_queries_run(tmp_path: Path):
    lock = tmp_path / "machine.lock"
    during, after = [], []
    with _taken(lock) as file:
        turns = cpus.Turns(file, min_s=0.0, pause_s=0.0)
        for last in (False, False, True):
            with turns.query(last=last):
                during.append(_held(lock))
            after.append(_held(lock))
    # After the last query the machine stays ours until the engine has ended.
    assert (during, after) == ([True] * 3, [False, False, True])
    assert not _held(lock)

    with _taken(lock) as file:  # Short queries share one turn, and a failed one does not end it.
        turns = cpus.Turns(file, min_s=3600.0)
        with pytest.raises(RuntimeError, match="wrong answer"), turns.query() as turn:
            raise RuntimeError("wrong answer")
        assert _held(lock) and turn["wall_s"] >= 0.0


def test_a_turn_starts_only_on_a_quiet_machine(tmp_path: Path, monkeypatch):
    lock = tmp_path / "machine.lock"
    waiting = []
    monkeypatch.setattr(cpus.time, "sleep", lambda _s: waiting.append(_held(lock)))
    # The end of the engine before us costs a few seconds, and not our place in the queue. Others may
    # run while we wait for longer than that.
    for busy_seconds, waits in ((2, []), (6, [False]), (11, [False, False])):
        waiting.clear()
        load = iter([9.0] * busy_seconds + [0.5])
        monkeypatch.setattr(cpus, "background_cpus", lambda _cpus: next(load))
        with _taken(lock) as file, cpus.Turns(file, limit=0.5).query():
            assert _held(lock)
        assert waiting == waits

    monkeypatch.setattr(cpus, "background_cpus", lambda _cpus: 9.0)
    with _taken(lock) as file, pytest.raises(RuntimeError, match="keep 9.0 of the benchmark's CPUs busy"):
        with cpus.Turns(file, limit=0.5, settle_timeout=5.0).query():
            pytest.fail("ran on a busy machine")
    assert not _held(lock)


def test_the_lock_covers_an_engine_from_start_to_end(tmp_path: Path):
    pytest.importorskip("fcntl")
    lock = tmp_path / "machine.lock"
    # Another program tries to take the lock, and says whether it could. An error is not an answer.
    other = ("import fcntl, sys\n"
             "try: fcntl.flock(open(sys.argv[1]), fcntl.LOCK_EX | fcntl.LOCK_NB); print('free')\n"
             "except BlockingIOError: print('taken')\n")
    script = (
        "import subprocess, sys\n"
        "from benchmarks.tpch.cpus import Turns\n"
        f"look = lambda: subprocess.run([sys.executable, '-c', {other!r}, {str(lock)!r}], capture_output=True, text=True, check=True).stdout.strip()\n"
        "turns = Turns.from_environment()\n"
        "turns.min_s = turns.pause_s = 0.0\n"
        "seen = [look()]\n"
        "for last in (False, True):\n"
        "    with turns.query(last=last): pass\n"
        "    seen.append(look())\n"
        "print(*seen)\n"
    )
    with cpus.shared_machine(lock, None, 5.0) as (env, files):
        done = subprocess.run([sys.executable, "-c", script], cwd=REPO_ROOT, env={**os.environ, **env}, pass_fds=files,
                              capture_output=True, text=True, check=True)
        assert done.stdout.strip() == "taken free taken"
    assert not _held(lock)


def test_a_shared_run_counts_only_its_own_turns(tmp_path: Path, monkeypatch):
    lock = tmp_path / "machine.lock"
    data_dir = _dataset(tmp_path, _revenue("123.4500"))
    # CPU seconds of the machine and of our process, before and after each of two queries.
    machine, own = iter((100.0, 107.0, 900.0, 910.0)), iter((10.0, 15.0, 15.0, 24.0))
    monkeypatch.setattr(cpus, "busy_cpu_seconds", lambda _cpus: next(machine))
    monkeypatch.setattr(cpus.time, "process_time", lambda: next(own))
    with cpus.shared_machine(lock, None, 5.0) as (env, _files):
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        records = harness.time_queries(data_dir, lambda _qid: _revenue("123.45"), runs=1, queries=[6, 6])
    totals = cpus.turn_totals({"condition": "warm-session", "engine": "e", "queries": records})
    assert (totals["cpu_s"], totals["other_cpu_s"]) == (14.0, 3.0)
    with pytest.raises(ValueError, match="e: not every query took its turn"):
        cpus.turn_totals({"condition": "warm-session", "engine": "e", "queries": [*records, {"query": "Q07"}]})


def test_normalize_sql_result_matches_golden_float_counts():
    expected = pa.table({"l_shipmode": ["MAIL"], "high_line_count": pa.array([6202.0])})
    hugeint = pa.table({"l_shipmode": ["MAIL"], "high_line_count": pa.array([Decimal(6202)], pa.decimal128(38, 0))})
    normalized = harness.normalize_sql_result(hugeint, expected)
    assert normalized.schema == expected.schema
    assert normalized.equals(expected)


def test_physical_cores_takes_one_cpu_per_core_on_the_node(tmp_path: Path, monkeypatch):
    # Node 0 holds cores 0-1 with SMT siblings 4-5; node 1 holds cores 2-3 with 6-7.
    nodes = {0: "0-1,4-5", 1: "2-3,6-7"}
    for node, cpu_list in nodes.items():
        path = tmp_path / "node" / f"node{node}"
        path.mkdir(parents=True)
        (path / "cpulist").write_text(cpu_list + "\n")
    for cpu in range(8):
        topo = tmp_path / "cpu" / f"cpu{cpu}" / "topology"
        topo.mkdir(parents=True)
        core = cpu % 4
        (topo / "thread_siblings_list").write_text(f"{core},{core + 4}\n")
    monkeypatch.setattr(cpus, "SYSFS", tmp_path)
    monkeypatch.setattr(cpus, "_allowed_cpus", lambda: set(range(8)))
    assert cpus.physical_cores(0) == [0, 1]
    assert cpus.physical_cores(1) == [2, 3]

    # When a cpuset excludes CPU 0, core 0 falls back to its allowed sibling 4.
    monkeypatch.setattr(cpus, "_allowed_cpus", lambda: {1, 4, 5})
    assert cpus.physical_cores(0) == [1, 4]
    assert cpus.physical_cores(1) == []


def test_suite_is_complete_report_rejects_failed_or_unnormalized(tmp_path: Path):
    from benchmarks.tpch import suite

    valid = tmp_path / "quixote-8t-warm-session.json"
    valid.write_text(json.dumps({
        "condition": "warm-session", "engine": "quixote",
        "frontend": "plans",
        "file_format": "parquet",
        "open_scans": False,
        "primary_keys": False,
        "one_runtime": True,
        "version": "0.1.0a1",
        "threads": 8,
        "total_median_ms": 46191.4,
        "summary": {"passed": 22, "failed": 0, "total": 22, "simd_ok": True},
    }))
    assert suite.is_complete_report(valid, "quixote", 8, "warm-session")
    assert not suite.is_complete_report(valid, "quixote", 16, "warm-session")

    failed_simd = tmp_path / "quixote-simd-fail.json"
    failed_simd.write_text(json.dumps({
        "condition": "warm-session", "engine": "quixote",
        "version": "0.1.0a1",
        "threads": 8,
        "total_median_ms": 46191.4,
        "summary": {"passed": 22, "failed": 0, "total": 22, "simd_ok": False},
    }))
    assert not suite.is_complete_report(failed_simd, "quixote", 8, "warm-session")

    raw_eval = tmp_path / "quixote-raw.json"
    raw_eval.write_text(json.dumps({
        "threads": 8,
        "summary": {"passed": 21, "failed": 1, "total": 22, "simd_ok": True},
    }))
    assert not suite.is_complete_report(raw_eval, "quixote", 8, "warm-session")


def test_a_report_must_come_from_the_configuration_it_is_named_after(tmp_path: Path):
    from benchmarks.tpch.suite import is_complete_report

    path = tmp_path / "report.json"
    report = {"threads": 8, "version": "1", "total_median_ms": 1.0, "open_scans": True, "primary_keys": False, "one_runtime": True,
              "frontend": "sql", "file_format": "parquet", "summary": {"passed": 22, "failed": 0, "simd_ok": True}}
    accepted = {}
    for engine in ("quixote-sql-open", "quixote-sql-open-keys"):
        for keys in (False, True):
            path.write_text(json.dumps({**report, "condition": "warm-session", "engine": engine, "primary_keys": keys}))
            accepted[engine, keys] = is_complete_report(path, engine, 8, "warm-session")
    assert accepted == {("quixote-sql-open", False): True, ("quixote-sql-open", True): False,
                        ("quixote-sql-open-keys", False): False, ("quixote-sql-open-keys", True): True}
    for change in ({"open_scans": False}, {"frontend": "plans"}, {"one_runtime": False}, {"one_runtime": None}):
        path.write_text(json.dumps({**report, "condition": "warm-session", "engine": "quixote-sql-open", **change}))
        assert not is_complete_report(path, "quixote-sql-open", 8, "warm-session")
    # Before the reports named these settings, the SQL runner declared primary keys.
    path.write_text(json.dumps({k: v for k, v in {**report, "condition": "warm-session", "engine": "quixote-sql"}.items() if k not in ("open_scans", "primary_keys")}))
    assert not is_complete_report(path, "quixote-sql", 8, "warm-session")


def test_a_report_with_older_settings_of_an_engine_is_measured_again(tmp_path: Path):
    from benchmarks.tpch.suite import is_complete_report

    directory = _scaling_dir(tmp_path, "sweep", "a" * 40, "CPU", [("duckdb-metadata-cache", 8, 30.0)])
    path = directory / "duckdb-metadata-cache-8t-warm-session.json"
    assert is_complete_report(path, "duckdb-metadata-cache", 8, "warm-session")
    _rewrite(path, lambda r: r["settings"].update(options={"parquet_metadata_cache": "false"}))
    assert not is_complete_report(path, "duckdb-metadata-cache", 8, "warm-session")


def test_cpu_time_of_an_engines_own_client_is_not_noise():
    before = cpus._own_cpu_seconds()
    subprocess.run([sys.executable, "-c", "import time\nwhile time.process_time() < 0.05: pass"], check=True)
    assert cpus._own_cpu_seconds() - before >= 0.05


def test_suite_validate_resume_manifest_rejects_mixed_provenance():
    from benchmarks.tpch import suite

    base = {
        "data_scale": "100",
        "dataset_sha256": suite.dataset_fingerprint({"scale": "100", "tables": {"lineitem": {"sha256": "111"}}}),
        "source": {"commit": "aaaa", "dirty": False},
        "host": {"cpu_model": "Test CPU"},
        "pin": "physical",
        "numa_node": 0,
        "condition": "warm-session", "timed_runs": 3,
        "io_threads": 8,
        "memory_limit": "16 GiB",
        "query_memory_limit": "8 GiB",
        "runs": [{"condition": "warm-session", "engine": "quixote", "threads": 64}],
    }
    suite.validate_resume_manifest(base, {k: v for k, v in base.items() if k != "runs"})

    for field, new_val in [
        ("source", {"commit": "bbbb", "dirty": False}),
        ("data_scale", "10"),
        ("vortex_sha256", "c" * 64),
        ("dataset_sha256", suite.dataset_fingerprint({"scale": "100", "tables": {"lineitem": {"sha256": "222"}}})),
        ("io_threads", 2),
        ("memory_limit", "32 GiB"),
        ("query_memory_limit", "4 GiB"),
    ]:
        changed = {**base, field: new_val}
        with pytest.raises(ValueError, match=field):
            suite.validate_resume_manifest(base, {k: v for k, v in changed.items() if k != "runs"})


def test_render_scaling_svg_handles_single_thread_count():
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    data = {
        "suite": {
            "condition": "warm-session",
            "source": {"commit": "0123456789abcdef", "dirty": False},
            "host": {"cpu_model": "Test CPU"},
            "pin": "none",
        },
        "totals": {"quixote": {8: 46.2}, "duckdb": {8: 77.8}},
        "versions": {"quixote": "0.1.0a1", "duckdb": "2.0.1"},
    }
    svg = charts.render_scaling_svg(data, "light")
    assert svg.startswith("<svg ") and "Quixote" in svg and "46.2s" in svg


def test_default_thread_counts_halve_down_from_the_core_count():
    assert cpus.default_thread_counts(64) == [64, 32, 16, 8, 4, 2, 1]
    assert cpus.default_thread_counts(10) == [10, 8, 4, 2, 1]
    assert cpus.default_thread_counts(1) == [1]


def test_summary_lists_each_engine_total_by_thread_count(tmp_path: Path):
    from benchmarks.tpch import run

    suite_info = {"data_scale": "1", "condition": "warm-session", "timed_runs": 1, "pin": "none",
                  "source": {"commit": "0123456789abcdef", "dirty": False},
                  "host": {"cpu_model": "Test CPU"}}
    (tmp_path / "suite.json").write_text(json.dumps(suite_info))
    for engine, threads, ms in [("quixote", 2, 500.0), ("quixote", 1, 900.0), ("duckdb", 2, 800.0)]:
        report = {"condition": "warm-session", "engine": engine, "threads": threads, "total_median_ms": ms}
        (tmp_path / f"{engine}-{threads}t-warm-session.json").write_text(json.dumps(report))
    lines = run.summarize(tmp_path).splitlines()
    assert "| Threads | Quixote | DuckDB |" in lines
    assert "| 2 | 0.50 | 0.80 |" in lines
    assert "| 1 | 0.90 |  |" in lines
    assert "1 timed run per query" in lines[2]


def test_run_refuses_two_configurations_before_it_measures(monkeypatch, capsys):
    from benchmarks.tpch import run

    monkeypatch.setattr(run, "run", lambda cmd: pytest.fail(f"started {cmd}"))
    monkeypatch.setattr(run, "stop_children_too", lambda: None)
    monkeypatch.setattr(sys, "argv", ["run.py", "--engines", "quixote, duckdb,duckdb-metadata-cache"])
    with pytest.raises(SystemExit):
        run.main()
    assert "choose one of duckdb, duckdb-metadata-cache" in capsys.readouterr().err


def test_run_resolves_relative_paths_from_caller_cwd(tmp_path: Path, monkeypatch):
    from benchmarks.tpch import run

    sub = tmp_path / "subdir"
    sub.mkdir()
    monkeypatch.chdir(sub)
    commands: list[list[str]] = []

    def fake_run(cmd: list[str]) -> None:
        commands.append(cmd)
        if any("suite.py" in arg for arg in cmd):
            out_dir = Path(cmd[cmd.index("--out-dir") + 1])
            out_dir.mkdir(parents=True, exist_ok=True)
            (out_dir / "suite.json").write_text(json.dumps({
                "data_scale": "1",
                "condition": "warm-session", "timed_runs": 1,
                "pin": "none",
                "source": {"commit": "0123456789abcdef", "dirty": False},
                "host": {"cpu_model": "Test CPU"},
            }))
            (out_dir / "quixote-1t-warm-session.json").write_text(json.dumps({
                "condition": "warm-session", "engine": "quixote",
                "threads": 1,
                "total_median_ms": 100.0,
            }))

    monkeypatch.setattr(run, "run", fake_run)
    monkeypatch.setattr(run, "core_count", lambda: 1)
    monkeypatch.setattr(sys, "argv", [
        "run.py", "--skip-build", "--scale", "1", "--threads", "1", "--engines", "quixote",
        "--runs", "1", "--data-dir", "rel-data", "--out-dir", "rel-out",
    ])
    run.main()

    expected_data = (sub / "rel-data").resolve()
    expected_out = (sub / "rel-out").resolve()
    assert commands[0][commands[0].index("benchmarks/tpch/generate.py") + 1] == str(expected_data)
    assert commands[1][commands[1].index("--data-dir") + 1] == str(expected_data)
    assert commands[1][commands[1].index("--out-dir") + 1] == str(expected_out)
    assert (expected_out / "summary.md").exists()


def test_run_passes_explicit_build_dir_to_pip_and_suite(tmp_path: Path, monkeypatch):
    from benchmarks.tpch import run

    monkeypatch.chdir(tmp_path)
    commands: list[list[str]] = []

    def fake_run(cmd: list[str]) -> None:
        commands.append(cmd)
        if any("suite.py" in arg for arg in cmd):
            out_dir = Path(cmd[cmd.index("--out-dir") + 1])
            out_dir.mkdir(parents=True, exist_ok=True)
            (out_dir / "suite.json").write_text(json.dumps({
                "data_scale": "1",
                "condition": "warm-session", "timed_runs": 1,
                "pin": "none",
                "source": {"commit": "0123456789abcdef", "dirty": False},
                "host": {"cpu_model": "Test CPU"},
            }))
            (out_dir / "quixote-1t-warm-session.json").write_text(json.dumps({
                "condition": "warm-session", "engine": "quixote",
                "threads": 1,
                "total_median_ms": 100.0,
            }))

    monkeypatch.setattr(run, "run", fake_run)
    monkeypatch.setattr(run, "check_tools", lambda: [])
    monkeypatch.setattr(run, "core_count", lambda: 1)
    monkeypatch.setattr(sys, "argv", [
        "run.py", "--scale", "1", "--threads", "1", "--engines", "quixote",
        "--runs", "1", "--data-dir", "data", "--out-dir", "out",
    ])
    run.main()

    expected_build = (run.REPO_ROOT / "build" / "wheel" / "tpch-bench").resolve()
    pip_cmd = next(c for c in commands if c[:2] == ["uv", "pip"])
    suite_cmd = next(c for c in commands if any("suite.py" in arg for arg in c))
    assert f"build-dir={expected_build}" in pip_cmd
    assert suite_cmd[suite_cmd.index("--build-dir") + 1] == str(expected_build)


def _scaling_dir(root: Path, name: str, commit: str, cpu: str, reports: list[tuple[str, int, float]]) -> Path:
    """A results directory shaped like suite.py output: one recorded, hashed report per run."""
    directory = root / name
    directory.mkdir()
    suite_info = {"source": {"commit": commit, "dirty": False}, "host": {"cpu_model": cpu},
                  "pin": "physical", "dataset_sha256": "d" * 64, "condition": "warm-session", "timed_runs": 3, "runs": []}
    for engine, threads, seconds in reports:
        each = seconds * 1000 / 22
        options = CONFIGURATIONS[engine].options if engine in CONFIGURATIONS else {}
        report = {"condition": "warm-session", "engine": engine, "threads": threads, "version": "1", "runs": 3, "settings": {"options": options},
                  "frontend": "plans" if engine == "quixote" else "sql", "file_format": "parquet",
                  "open_scans": "-open" in engine, "primary_keys": engine.endswith("-keys"), "one_runtime": True,
                  "total_median_ms": seconds * 1000, "summary": {"passed": 22, "failed": 0, "total": 22},
                  "queries": [{"query": f"Q{n:02d}", "status": "pass", "median_ms": each, "samples_ms": [each] * 3}
                              for n in range(1, 23)]}
        path = directory / f"{engine}-{threads}t-warm-session.json"
        path.write_text(json.dumps(report))
        suite_info["runs"].append({"condition": "warm-session", "engine": engine, "threads": threads, "result": path.name,
                                   "cpus": list(range(threads)), "wall_s": seconds * 4,
                                   "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                                   "started_utc": "2026-12-04T10:00:00Z", "other_cpu_s": 0.0})
    (directory / "suite.json").write_text(json.dumps(suite_info))
    return directory


def _rewrite(path: Path, change) -> None:
    value = json.loads(path.read_text())
    change(value)
    path.write_text(json.dumps(value))


def _edit_report(directory: Path, name: str, change) -> None:
    """Change a report and record the new file, as if the suite had measured it that way."""
    _rewrite(directory / name, change)
    digest = hashlib.sha256((directory / name).read_bytes()).hexdigest()
    _rewrite(directory / "suite.json",
             lambda m: next(r for r in m["runs"] if r["result"] == name).update(sha256=digest))


def test_load_scaling_reads_one_sweep_and_names_its_commit(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    sweep = _scaling_dir(tmp_path, "sweep", "b" * 40, "CPU",
                         [("quixote", 8, 20.0), ("quixote", 4, 36.0), ("duckdb", 8, 30.0)])
    data = charts.load_scaling(sweep)
    assert data["totals"] == {"duckdb": {8: 30.0}, "quixote": {8: 20.0, 4: 36.0}}
    svg = charts.render_scaling_svg(data, "light")
    assert "Quixote bbbbbbb" in svg
    assert "median of 3 timed runs" in svg and "2026-12-04" in svg
    # How it was measured, how quiet the machine was and what was built each get a line:
    # on one line they ran past the edge of the image.
    notes = [line for line in svg.splitlines()
             if "Measured by" in line or "other processes" in line or "Quixote bbbbbbb" in line]
    assert len(notes) == 3


def test_a_chart_shows_one_named_configuration_of_an_engine(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    both = _scaling_dir(tmp_path, "both", "a" * 40, "cpu", [
        ("duckdb", 8, 90.0), ("duckdb", 64, 24.0), ("duckdb-metadata-cache", 8, 85.0), ("duckdb-metadata-cache", 64, 18.0),
    ])
    with pytest.raises(ValueError, match="duckdb and duckdb-metadata-cache; leave out all but one"):
        charts.load_scaling(both)
    for left_out, totals, settings in (("duckdb", {8: 85.0, 64: 18.0}, "parquet_metadata_cache = true"),
                                       ("duckdb-metadata-cache", {8: 90.0, 64: 24.0}, "default settings")):
        data = charts.load_scaling(both, exclude_engines={left_out})
        assert data["totals"] == {"duckdb": totals}
        assert f"DuckDB 1 ({settings})" in charts.render_scaling_svg(data, "light")


def test_a_chart_leaves_no_engine_out_silently(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    directory = _scaling_dir(tmp_path, "new", "a" * 40, "cpu", [("duckdb", 64, 24.0), ("clickhouse-local", 64, 31.0), ("quixote-sql-open", 64, 11.0)])
    with pytest.raises(ValueError, match="no line for clickhouse"):
        charts.load_scaling(directory)
    data = charts.load_scaling(directory, exclude_engines={"clickhouse-local"})
    assert data["totals"] == {"duckdb": {64: 24.0}, "quixote-sql": {64: 11.0}}
    assert "Quixote SQL aaaaaaa (opened scans)" in charts.render_scaling_svg(data, "light")


def test_a_chart_names_the_settings_that_a_result_was_measured_with(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    sweep = _scaling_dir(tmp_path, "sweep", "a" * 40, "cpu", [("duckdb-metadata-cache", 64, 24.0), ("duckdb-metadata-cache", 8, 90.0)])
    measured = [f"duckdb-metadata-cache-{n}t-warm-session.json" for n in (64, 8)]
    # An older sweep, before engines.py changed: its caption says what it used.
    for name in measured:
        _edit_report(sweep, name, lambda r: r.update(settings={"options": {"older_option": "7"}}))
    assert "DuckDB 1 (older_option = 7)" in charts.render_scaling_svg(charts.load_scaling(sweep), "light")
    for name in measured:
        _edit_report(sweep, name, lambda r: r.pop("settings"))
    assert "DuckDB 1 (settings not recorded)" in charts.render_scaling_svg(charts.load_scaling(sweep), "light")
    _edit_report(sweep, measured[0], lambda r: r.update(settings={"options": {}}))
    with pytest.raises(ValueError, match="other settings at some thread counts"):
        charts.load_scaling(sweep)


def test_a_chart_names_the_files_that_were_read(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    directory = _scaling_dir(tmp_path, "v2", "a" * 40, "cpu", [("duckdb", 64, 24.0)])
    assert "published Parquet files" in charts.render_scaling_svg(charts.load_scaling(directory), "light")
    rewrite = {"source_manifest_sha256": "0" * 64, "writer": "duckdb 2.1", "parquet_version": "V2"}
    _rewrite(directory / "suite.json", lambda suite: suite.update(rewrite=rewrite))
    assert "Parquet V2 files by duckdb 2.1" in charts.render_scaling_svg(charts.load_scaling(directory), "light")


def test_a_chart_needs_every_engine_that_failed_to_be_left_out(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    cpu = "AMD EPYC 7763 64-Core Processor"
    sweep = _scaling_dir(tmp_path, "sweep", "a" * 40, cpu, [("quixote", 64, 10.0), ("quixote", 32, 18.0), ("duckdb", 32, 30.0)])
    failed = {"condition": "warm-session", "engine": "duckdb", "threads": 64, "status": "failed", "error": "stopped by signal 9"}
    _rewrite(sweep / "suite.json", lambda s: s["runs"].append(failed))
    with pytest.raises(ValueError, match="duckdb failed at 64 threads .stopped by signal 9."):
        charts.load_scaling(sweep)
    assert set(charts.load_scaling(sweep, exclude_engines={"duckdb"})["totals"]) == {"quixote"}
    # The same for results that come from an earlier sweep.
    ours = _scaling_dir(tmp_path, "ours", "b" * 40, cpu, [("quixote", 64, 9.0)])
    with pytest.raises(ValueError, match="duckdb failed at 64 threads"):
        charts.load_scaling(ours, baseline_dir=sweep)


def test_load_scaling_draws_only_what_the_suite_recorded(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    def fresh(name: str) -> Path:
        return _scaling_dir(tmp_path, name, "a" * 40, "CPU", [("quixote", 8, 50.0)])

    # A report holding only a total, as a hand-written placeholder would.
    bare = fresh("bare")
    (bare / "duckdb-8t-warm-session.json").write_text(json.dumps(
        {"condition": "warm-session", "engine": "duckdb", "threads": 8, "version": "x", "total_median_ms": 1.0, "summary": {"passed": 22}}))
    with pytest.raises(ValueError, match="does not record this run"):
        charts.load_scaling(bare)

    edited = fresh("edited")
    _rewrite(edited / "quixote-8t-warm-session.json", lambda r: r.update(total_median_ms=1000.0))
    with pytest.raises(ValueError, match="differ from what the suite recorded"):
        charts.load_scaling(edited)

    unhashed = fresh("unhashed")
    _rewrite(unhashed / "suite.json", lambda m: m["runs"][0].pop("sha256"))
    with pytest.raises(ValueError, match="recorded no hash"):
        charts.load_scaling(unhashed)
    # An early sweep that recorded no hashes can still be looked at, but not published.
    assert charts.load_scaling(unhashed, publication=False)["totals"] == {"quixote": {8: 50.0}}

    inconsistent = fresh("inconsistent")
    _edit_report(inconsistent, "quixote-8t-warm-session.json", lambda r: r.update(total_median_ms=1000.0))
    with pytest.raises(ValueError, match="sum of its query medians"):
        charts.load_scaling(inconsistent)

    failed = fresh("failed")
    _edit_report(failed, "quixote-8t-warm-session.json", lambda r: r["queries"][3].update(status="fail"))
    with pytest.raises(ValueError, match="not all 22 queries passed"):
        charts.load_scaling(failed)

    dirty = fresh("dirty")
    _rewrite(dirty / "suite.json", lambda m: m["source"].update(dirty=True))
    with pytest.raises(ValueError, match="clean, committed source tree"):
        charts.load_scaling(dirty)

    # A recorded run whose report is gone would leave a gap for the line to cross.
    gap = _scaling_dir(tmp_path, "gap", "a" * 40, "CPU", [("quixote", 8, 50.0), ("quixote", 4, 90.0), ("quixote", 2, 170.0)])
    (gap / "quixote-4t-warm-session.json").unlink()
    with pytest.raises(ValueError, match="records quixote-4t-warm-session.json, which is missing"):
        charts.load_scaling(gap)

    empty = tmp_path / "empty"
    empty.mkdir()
    (empty / "suite.json").write_text((dirty / "suite.json").read_text().replace('"dirty": true', '"dirty": false'))
    with pytest.raises(ValueError, match="no engine reports"):
        charts.load_scaling(empty)


def test_busy_cpu_seconds_sums_the_named_cpus(tmp_path: Path):
    from benchmarks.tpch import suite

    stat = tmp_path / "stat"
    stat.write_text(
        "cpu  900 0 900 5000 0 0 0 0 0 0\n"
        "cpu0 100 10 50 9000 5 3 2 1 0 0\n"
        "cpu1 400 0 200 8000 0 0 0 0 0 0\n"
        "cpu10 7 0 0 100 0 0 0 0 0 0\n"
        "intr 12345\n"
    )
    tick = os.sysconf("SC_CLK_TCK")
    assert suite.busy_cpu_seconds([0], stat) == pytest.approx(166 / tick)
    assert suite.busy_cpu_seconds([1, 10], stat) == pytest.approx(607 / tick)
    assert suite.busy_cpu_seconds([], stat) == pytest.approx(773 / tick)
    assert suite.busy_cpu_seconds([0], tmp_path / "missing") is None


def test_macos_says_only_what_all_cpus_did(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(cpus.sys, "platform", "darwin")
    monkeypatch.setattr(cpus, "_macos_ticks", lambda: [500, 200, 100])
    assert cpus.busy_cpu_seconds([], tmp_path / "missing") == pytest.approx(800 / os.sysconf("SC_CLK_TCK"))
    assert cpus.busy_cpu_seconds([0], tmp_path / "missing") is None


@pytest.mark.skipif(sys.platform != "darwin", reason="asks the macOS kernel")
def test_the_macos_kernel_counts_a_busy_program():
    before, own = cpus.busy_cpu_seconds([]), cpus.time.process_time()
    while cpus.time.process_time() < own + 1.0:
        pass
    assert before is not None and cpus.busy_cpu_seconds([]) > before


def test_a_result_records_the_clock_range_of_every_kind_of_core(tmp_path: Path):
    from benchmarks.tpch import suite

    assert suite.clock_ranges(tmp_path / "missing") == []
    # Two fast cores and a slow one, as in processors with two kinds of cores.
    for name, low, high in (("policy0", 605264, 5157895), ("policy1", 605264, 5157895), ("policy10", 605264, 3289474)):
        (tmp_path / name).mkdir()
        (tmp_path / name / "cpuinfo_min_freq").write_text(f"{low}\n")
        (tmp_path / name / "cpuinfo_max_freq").write_text(f"{high}\n")
    (tmp_path / "policy11").mkdir()  # A core that is switched off has no files.
    assert suite.clock_ranges(tmp_path) == [[605, 3289], [605, 5158]]


def test_temporary_files_do_not_go_into_memory(tmp_path: Path, monkeypatch):
    from benchmarks.tpch import suite

    monkeypatch.setattr(suite, "REPO_ROOT", tmp_path)
    monkeypatch.delenv("TMPDIR", raising=False)
    monkeypatch.setenv("BENCHMARK_LOCK_FD", "7")
    # What an engine's runner gets when it asks for a temporary directory.
    made = subprocess.run([sys.executable, "-c", "import tempfile; print(tempfile.mkdtemp())"], env=suite.runner_environment(),
                          capture_output=True, text=True, check=True).stdout.strip()
    assert Path(made).parent == tmp_path / "build" / "tmp" and "BENCHMARK_LOCK_FD" not in suite.runner_environment()
    assert suite.host_environment()["temporary_directory"] == "build/tmp"
    monkeypatch.setenv("TMPDIR", "/chosen")
    assert suite.runner_environment()["TMPDIR"] == "/chosen"


@pytest.mark.parametrize("mounts", [
    "/dev/sda2 / ext4 rw 0 0\ntmpfs /tmp tmpfs rw 0 0\n/dev/sdb1 /tmp/disk xfs rw 0 0\n",
    "/dev/disk3s1 on / (ext4, sealed, local)\ntmpfs on /tmp (tmpfs)\n/dev/disk4 on /tmp/disk (xfs, local)\n",
])
def test_the_file_system_of_a_directory_is_that_of_its_nearest_mount(mounts: str, monkeypatch):
    from benchmarks.tpch import suite

    monkeypatch.setattr(Path, "resolve", lambda self: self)  # /tmp is a link on macOS.
    places = ("/tmp/engine", "/tmp/disk/engine", "/tmpfiles", "/srv/build")
    assert [suite.file_system(Path(p), mounts) for p in places] == ["tmpfs", "xfs", "ext4", "ext4"]


def test_run_engine_stops_a_run_at_its_time_limit(tmp_path: Path):
    from benchmarks.tpch import suite

    pid_file = tmp_path / "pid"
    slow = [sys.executable, "-c",
            f"import os, time, pathlib; pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid())); time.sleep(60)"]
    started = time.monotonic()
    assert suite.run_engine(slow, dict(os.environ), timeout=1.0) is False
    assert time.monotonic() - started < 30
    # The child was killed and reaped before run_engine returned, so its PID is gone.
    with pytest.raises(ProcessLookupError):
        os.kill(int(pid_file.read_text()), 0)
    assert suite.run_engine([sys.executable, "-c", "pass"], dict(os.environ), timeout=30) is True


@pytest.mark.parametrize("code, expected", [
    ("import sys; print('Installed 3 packages', file=sys.stderr); sys.exit(3)", "exit code 3: Installed 3 packages"),
    ("import os; os.kill(os.getpid(), 9)", "stopped by signal 9"),
    # Lines of an error can be indented like the frames of the traceback before it.
    ("raise ValueError('Catalog Error: no such table\\nLINE 1: from x\\n             ^')",
     "exit code 1: ValueError: Catalog Error: no such table LINE 1: from x ^"),
    ("try: 1 / 0\nexcept ZeroDivisionError as e: raise KeyError('second') from e", "exit code 1: KeyError: 'second'"),
])
@pytest.mark.skipif(sys.platform == "win32", reason="needs POSIX signals")
def test_a_failed_engine_is_recorded_with_what_it_said_last(code: str, expected: str):
    from benchmarks.tpch import suite

    with pytest.raises(subprocess.CalledProcessError) as error:
        suite.run_engine([sys.executable, "-c", code], dict(os.environ), timeout=30)
    assert error.value.stderr == expected


CHECKS = ("client_checks", "file_reads")
FAILING_RUNNER = """
import sys
sys.path.insert(0, {root!r})
from benchmarks.tpch.harness import naming_failure
def query():
    raise ValueError("cannot read {root}/x.parquet")
with naming_failure("Q02"):
    query()
"""


@pytest.fixture(params=["tpch", "clickbench"])
def small_suite(request, tmp_path: Path, monkeypatch):
    """Runs a suite whose engines write a complete report at once, or fail if they are in `broken`."""
    from benchmarks.clickbench import suite as clickbench
    from benchmarks.engines import CONFIGURATIONS
    from benchmarks.tpch import suite as tpch

    suite = {"tpch": tpch, "clickbench": clickbench}[request.param]
    data, out = tmp_path / "data", tmp_path / "out"
    data.mkdir()
    (data / "manifest.json").write_text(json.dumps({"scale": "1", "dataset": "small", "rows": 1, "partitions": 1, "tables": {}, "queries": {}}))
    ran: list[tuple[str, int]] = []
    broken: set[str] = set()

    def command(engine: str, _args, threads: int, path: Path) -> tuple[list[str], dict]:
        ran.append((engine, threads))
        passed = 22 if suite is tpch else 1
        report = {"condition": "warm-session", "engine": engine, "version": "1", "threads": threads, "runs": 1, "total_median_ms": 1.0, "dataset": "small", "rows": 1,
                  "queries": [{"query": "Q00", "status": "pass", "median_ms": 1.0}],
                  "summary": {"passed": passed, "failed": 0, "total": passed},
                  "settings": {"options": CONFIGURATIONS[engine].options}}
        code = FAILING_RUNNER.format(root=str(REPO_ROOT)) if engine in broken else \
            f"import pathlib; pathlib.Path({str(path)!r}).write_text({json.dumps(report)!r})"
        return [sys.executable, "-c", code], {}

    def run(engines: str, threads: str) -> dict:
        ran.clear()
        queries = ["--queries", "0"] if suite is clickbench else []
        monkeypatch.setattr(sys, "argv", ["suite.py", "--condition", "warm-session", "--data-dir", str(data), "--out-dir", str(out), "--engines", engines,
                                          "--threads", threads, "--runs", "1", "--pin", "none", *queries])
        suite.main()
        return json.loads((out / "suite.json").read_text())

    monkeypatch.setattr(suite, "engine_command", command)
    return argparse.Namespace(run=run, out=out, ran=ran, broken=broken)


def test_an_engine_that_fails_is_recorded_and_the_next_one_runs(small_suite):
    manifest = small_suite.run("chdb,duckdb", "1")
    # Both were checked. Then chDB's result is damaged, and measuring it again fails.
    manifest.update({kind: {r["engine"]: {"ok": True, "script_sha256": r["sha256"]} for r in manifest["runs"]} for kind in CHECKS})
    (small_suite.out / "suite.json").write_text(json.dumps(manifest))
    (small_suite.out / "chdb-1t-warm-session.json").write_text("{}")
    small_suite.broken.add("chdb")
    for _ in range(2):
        with pytest.raises(SystemExit, match="chdb at 1 threads failed"):
            small_suite.run("chdb,duckdb,datafusion", "1")
        manifest = json.loads((small_suite.out / "suite.json").read_text())
        runs = {r["engine"]: r for r in manifest["runs"]}
        assert len(manifest["runs"]) == 3 and set(runs) == {"chdb", "duckdb", "datafusion"}
        assert runs["chdb"]["status"] == "failed" and "result" not in runs["chdb"]
        assert runs["chdb"]["error"] == "exit code 1: ValueError: cannot read x.parquet Query Q02 failed."
        assert sorted(p.name for p in small_suite.out.glob("*t-warm-session.json")) == ["datafusion-1t-warm-session.json", "duckdb-1t-warm-session.json"]
        assert {kind: set(manifest[kind]) for kind in CHECKS} == dict.fromkeys(CHECKS, {"duckdb"})
    assert small_suite.ran == [("chdb", 1)]  # Nothing else was missing the second time.


def test_a_resumed_sweep_keeps_no_result_of_another_setup(small_suite, monkeypatch):
    from dataclasses import replace

    from benchmarks.engines import CONFIGURATIONS

    now = CONFIGURATIONS["duckdb-metadata-cache"]
    monkeypatch.setitem(CONFIGURATIONS, "duckdb-metadata-cache", replace(now, options={"older": "setting"}))
    small_suite.run("duckdb,duckdb-metadata-cache", "2,1")
    monkeypatch.setitem(CONFIGURATIONS, "duckdb-metadata-cache", now)
    manifest = small_suite.run("duckdb-metadata-cache", "2")
    # The result at 1 thread is not measured again here, but it must not stand beside the new one.
    assert small_suite.ran == [("duckdb-metadata-cache", 2)]
    assert sorted((r["engine"], r["threads"]) for r in manifest["runs"]) == [("duckdb", 1), ("duckdb", 2), ("duckdb-metadata-cache", 2)]
    assert not (small_suite.out / "duckdb-metadata-cache-1t-warm-session.json").exists()


@pytest.mark.skipif(sys.platform == "win32", reason="needs POSIX signals and process groups")
@pytest.mark.parametrize("request_to_stop", ["SIGTERM", "SIGHUP"])
def test_a_stopped_suite_stops_its_engine(tmp_path: Path, request_to_stop: str):
    started = tmp_path / "started"
    os.mkfifo(started)
    engine = f"import os, signal; f = open({str(started)!r}, 'w'); print(os.getpid(), file=f); f.close(); signal.pause()"
    script = (
        "import sys\n"
        "from benchmarks.tpch import suite\n"
        "from benchmarks.tpch.cpus import stop_children_too\n"
        "stop_children_too()\n"
        f"suite.run_engine([sys.executable, '-c', {engine!r}], {{}}, None)\n"
    )
    process = subprocess.Popen([sys.executable, "-c", script], cwd=REPO_ROOT)
    pid = int(started.read_text())
    process.send_signal(getattr(signal, request_to_stop))
    assert process.wait() != 0
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        return  # The suite waited for its engine to end before it left.
    pytest.fail("the engine outlived the suite")


def test_monitored_cpus_include_the_other_threads_of_pinned_cores(tmp_path: Path, monkeypatch):
    for cpu in range(8):
        topo = tmp_path / "cpu" / f"cpu{cpu}" / "topology"
        topo.mkdir(parents=True)
        (topo / "thread_siblings_list").write_text(f"{cpu % 4},{cpu % 4 + 4}\n")
    monkeypatch.setattr(cpus, "SYSFS", tmp_path)
    monkeypatch.setattr(cpus, "_allowed_cpus", lambda: {0, 1, 2, 5})
    assert cpus.monitored_cpus([0, 1]) == [0, 1, 4, 5]
    # An unpinned run can land on any allowed CPU. Load on the other thread of
    # such a core slows it too, even where the process may not run there.
    assert cpus.monitored_cpus([]) == [0, 1, 2, 4, 5, 6]
    # Without packages a suite watches those. With them it watches all of the socket, and not the other one.
    assert cpus.socket_cpus([0]) == [0, 4]
    for cpu in range(8):
        (tmp_path / "cpu" / f"cpu{cpu}" / "topology" / "physical_package_id").write_text(f"{cpu % 4 // 2}\n")
    assert cpus.socket_cpus([0]) == [0, 1, 4, 5] and cpus.socket_cpus([1, 2]) == list(range(8))


@pytest.mark.parametrize("watched, others, refused", [
    ("socket", 0.4, ""), ("socket", 0.6, "used 0.6 CPUs of the socket"),
    # Older suites watched only the cores of the run. There the limit is a share of them.
    (None, 0.1, ""), (None, 0.4, "used 5.0% of the benchmark's cores"),
])
def test_other_processes_may_use_little_of_the_measured_socket(tmp_path: Path, watched: str | None, others: float, refused: str):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    sweep = _scaling_dir(tmp_path, "sweep", "a" * 40, "cpu", [("duckdb", 8, 30.0)])
    _rewrite(sweep / "suite.json", lambda s: s["runs"][0].update(watched=watched, wall_s=100.0, other_cpu_s=100.0 * others))
    if refused:
        with pytest.raises(ValueError, match=refused):
            charts.load_scaling(sweep)
    else:
        assert charts.load_scaling(sweep)["totals"] == {"duckdb": {8: 30.0}}


def test_resume_reruns_reports_the_manifest_does_not_record_once(tmp_path: Path):
    from benchmarks.tpch import suite

    directory = _scaling_dir(tmp_path, "sweep", "a" * 40, "CPU", [("duckdb", 8, 30.0)])
    report = directory / "duckdb-8t-warm-session.json"
    manifest = json.loads((directory / "suite.json").read_text())
    assert suite.is_recorded_report(report, "duckdb", 8, manifest)
    # Written just before an interruption: complete, but suite.json never recorded it.
    assert not suite.is_recorded_report(report, "duckdb", 8, {"condition": "warm-session", "runs": []})
    assert not suite.is_recorded_report(report, "duckdb", 8, {"condition": "warm-session", "runs": manifest["runs"] * 2})
    _rewrite(report, lambda r: r.update(version="2"))
    assert not suite.is_recorded_report(report, "duckdb", 8, manifest)


def test_engines_at_one_core_count_must_share_the_same_cpus(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    sweep = _scaling_dir(tmp_path, "sweep", "a" * 40, "CPU", [("quixote", 8, 50.0), ("duckdb", 8, 30.0)])
    assert set(charts.load_scaling(sweep)["totals"]) == {"quixote", "duckdb"}
    _rewrite(sweep / "suite.json", lambda m: m["runs"][0].update(cpus=list(range(8, 16))))
    with pytest.raises(ValueError, match="different CPUs"):
        charts.load_scaling(sweep)


def test_a_noisy_run_is_refused_for_publication_but_drawn_for_its_owner(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    noisy = _scaling_dir(tmp_path, "noisy", "a" * 40, "CPU", [("quixote", 8, 50.0)])
    # 16 logical CPUs were monitored for a run on 8 physical cores.
    _rewrite(noisy / "suite.json", lambda m: m["runs"][0].update(
        other_cpu_s=200.0 * 8 * 0.05, capacity_cpus=8, monitored_cpus=list(range(16))))
    with pytest.raises(ValueError, match="other processes used 5.0%"):
        charts.load_scaling(noisy)
    data = charts.load_scaling(noisy, publication=False)
    assert "other processes used at most 5.0% of those cores" in charts.render_scaling_svg(data, "light")

    # A run from before the suite measured other processes cannot show that the machine was quiet.
    unmeasured = _scaling_dir(tmp_path, "unmeasured", "a" * 40, "CPU", [("quixote", 8, 50.0)])
    _rewrite(unmeasured / "suite.json", lambda m: m["runs"][0].pop("other_cpu_s"))
    with pytest.raises(ValueError, match="did not measure what other processes used"):
        charts.load_scaling(unmeasured)
    local = charts.load_scaling(unmeasured, publication=False)
    assert local["totals"] == {"quixote": {8: 50.0}}
    assert "other processes not measured" in charts.render_scaling_svg(local, "light")


def test_a_local_chart_draws_uncommitted_source_and_says_so(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    dirty = _scaling_dir(tmp_path, "dirty", "a" * 40, "CPU", [("quixote", 8, 50.0), ("quixote", 4, 90.0)])
    _rewrite(dirty / "suite.json", lambda m: m["source"].update(dirty=True))
    with pytest.raises(ValueError, match="clean, committed source tree"):
        charts.load_scaling(dirty)
    svg = charts.render_scaling_svg(charts.load_scaling(dirty, publication=False), "light")
    assert "Quixote aaaaaaa with uncommitted changes" in svg


def test_the_chart_names_the_scale_and_engines_that_were_measured(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    small = _scaling_dir(tmp_path, "sf10", "a" * 40, "CPU", [("quixote", 8, 5.0), ("quixote", 4, 9.0), ("duckdb", 8, 7.0)])
    _rewrite(small / "suite.json", lambda m: m.update(data_scale="10"))
    svg = charts.render_scaling_svg(charts.load_scaling(small), "light")
    assert "TPC-H SF 10 total time by core count" in svg and "SF 100" not in svg
    assert 'aria-label="TPC-H SF 10 total time from 4 to 8 cores for Quixote plans and DuckDB"' in svg


def test_one_line_cannot_mix_engine_versions(tmp_path: Path):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    sweep = _scaling_dir(tmp_path, "sweep", "a" * 40, "CPU", [("duckdb", 8, 50.0), ("duckdb", 4, 90.0)])
    assert charts.load_scaling(sweep)["totals"] == {"duckdb": {8: 50.0, 4: 90.0}}
    _edit_report(sweep, "duckdb-8t-warm-session.json", lambda r: r.update(version="2"))
    with pytest.raises(ValueError, match="duckdb 2 differs from 1"):
        charts.load_scaling(sweep)


def test_a_background_limit_is_refused_where_it_cannot_be_measured(tmp_path: Path, monkeypatch, capsys):
    from benchmarks.tpch import suite

    # As on macOS, which has no /proc/stat.
    monkeypatch.setattr(suite, "busy_cpu_seconds", lambda cpus: None)
    monkeypatch.setattr(sys, "argv", ["suite.py", "--condition", "warm-session", "--data-dir", str(tmp_path / "data"),
                                      "--out-dir", str(tmp_path / "out"), "--max-background-cpus", "0.5"])
    with pytest.raises(SystemExit):
        suite.main()
    assert "--max-background-cpus needs to measure other processes" in capsys.readouterr().err
    assert not (tmp_path / "out").exists()


def test_load_scaling_overlays_quixote_onto_verified_competitor_baseline(tmp_path: Path, monkeypatch):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    baseline = _scaling_dir(
        tmp_path, "baseline", "a" * 40, "AMD EPYC 7763 64-Core Processor",
        [("quixote", 8, 50.0), ("quixote", 1, 300.0), ("duckdb", 8, 30.0), ("acero", 8, 60.0)],
    )
    # Mark baseline's old quixote run noisy; it must not block overlaying a fresh clean quixote sweep.
    _rewrite(baseline / "suite.json", lambda m: next(
        r for r in m["runs"] if r["engine"] == "quixote" and r["threads"] == 8
    ).update(other_cpu_s=999.0))
    primary = _scaling_dir(
        tmp_path, "primary", "b" * 40, "AMD EPYC 7763 64-Core Processor",
        [("quixote", 8, 22.0), ("quixote", 4, 40.0)],
    )
    _rewrite(primary / "suite.json", lambda m: [r.update(started_utc="2026-12-05T10:00:00Z") for r in m["runs"]])

    data = charts.load_scaling(primary, baseline_dir=baseline)
    # Never mixes old baseline quixote (1t) with new primary quixote (4t, 8t).
    assert data["totals"] == {"quixote": {8: 22.0, 4: 40.0}, "duckdb": {8: 30.0}, "acero": {8: 60.0}}
    assert data["commits"] == {"quixote": "b" * 40, "duckdb": "a" * 40, "acero": "a" * 40}
    svg = charts.render_scaling_svg(data, "light")
    assert "Quixote bbbbbbb" in svg and "2026-12-04 to 2026-12-05" in svg and "22.0s" in svg

    # CLI renders light and dark scaling SVGs cleanly from --scaling-dir + --baseline-dir.
    out_dir = tmp_path / "assets"
    monkeypatch.setattr(sys, "argv", [
        "render_benchmark_charts.py", "--scaling-dir", str(primary),
        "--baseline-dir", str(baseline), "--out-dir", str(out_dir),
    ])
    charts.main()
    assert (out_dir / "tpch-scaling-light.svg").exists() and (out_dir / "tpch-scaling-dark.svg").exists()


def test_load_scaling_rejects_incompatible_or_noisy_baseline(tmp_path: Path, monkeypatch, capsys):
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    primary = _scaling_dir(tmp_path, "primary", "b" * 40, "Threadripper 5995WX", [("quixote", 8, 20.0)])

    wrong_cpu = _scaling_dir(tmp_path, "wrong_cpu", "a" * 40, "EPYC 7763", [("duckdb", 8, 30.0)])
    with pytest.raises(ValueError, match="host.cpu_model"):
        charts.load_scaling(primary, baseline_dir=wrong_cpu)

    wrong_data = _scaling_dir(tmp_path, "wrong_data", "a" * 40, "Threadripper 5995WX", [("duckdb", 8, 30.0)])
    _rewrite(wrong_data / "suite.json", lambda m: m.update(dataset_sha256="e" * 64))
    with pytest.raises(ValueError, match="dataset_sha256"):
        charts.load_scaling(primary, baseline_dir=wrong_data)

    wrong_cpus = _scaling_dir(tmp_path, "wrong_cpus", "a" * 40, "Threadripper 5995WX", [("duckdb", 8, 30.0)])
    _rewrite(wrong_cpus / "suite.json", lambda m: m["runs"][0].update(cpus=list(range(8, 16))))
    with pytest.raises(ValueError, match="different CPUs"):
        charts.load_scaling(primary, baseline_dir=wrong_cpus)

    noisy_competitor = _scaling_dir(tmp_path, "noisy_comp", "a" * 40, "Threadripper 5995WX", [("duckdb", 8, 30.0)])
    _rewrite(noisy_competitor / "suite.json", lambda m: m["runs"][0].update(other_cpu_s=50.0))
    with pytest.raises(ValueError, match="other processes used"):
        charts.load_scaling(primary, baseline_dir=noisy_competitor)

    empty_baseline = _scaling_dir(tmp_path, "empty_baseline", "a" * 40, "Threadripper 5995WX", [])
    with pytest.raises(ValueError, match="no engine reports"):
        charts.load_scaling(primary, baseline_dir=empty_baseline)

    # A valid baseline whose only engines are already supplied still checks compatibility
    # and succeeds without overriding primary or earlier baseline results.
    redundant = _scaling_dir(tmp_path, "quixote_only", "a" * 40, "Threadripper 5995WX", [("quixote", 8, 30.0)])
    kept = charts.load_scaling(primary, baseline_dir=redundant)
    assert kept["totals"] == {"quixote": {8: 20.0}}

    redundant_wrong_cpu = _scaling_dir(tmp_path, "quixote_wrong_cpu", "a" * 40, "EPYC 7763", [("quixote", 8, 30.0)])
    with pytest.raises(ValueError, match="host.cpu_model"):
        charts.load_scaling(primary, baseline_dir=redundant_wrong_cpu)

    # Multi-baseline overlay tolerates an overlapping baseline and keeps the first source per engine.
    duck = _scaling_dir(tmp_path, "duck_first", "c" * 40, "Threadripper 5995WX", [("duckdb", 8, 28.0)])
    duck_dup = _scaling_dir(tmp_path, "duck_dup", "d" * 40, "Threadripper 5995WX", [("duckdb", 8, 99.0)])
    merged = charts.load_scaling(primary, baseline_dir=[duck, duck_dup])
    assert merged["totals"] == {"quixote": {8: 20.0}, "duckdb": {8: 28.0}}

    # A missing non-excluded report in a baseline is still rejected.
    missing_comp = _scaling_dir(tmp_path, "missing_comp", "a" * 40, "Threadripper 5995WX", [("duckdb", 8, 30.0)])
    (missing_comp / "duckdb-8t-warm-session.json").unlink()
    with pytest.raises(ValueError, match="records duckdb-8t-warm-session.json, which is missing"):
        charts.load_scaling(primary, baseline_dir=missing_comp)

    monkeypatch.setattr(sys, "argv", ["render_benchmark_charts.py", "--baseline-dir", str(wrong_cpu)])
    with pytest.raises(SystemExit) as exc:
        charts.main()
    assert exc.value.code == 2
    assert "--baseline-dir requires --scaling-dir" in capsys.readouterr().err


def test_quixote_sql_suite_command_normalization_and_scaling_overlay(tmp_path: Path):
    import argparse
    from benchmarks.tpch import run as bench_run
    from benchmarks.tpch import suite

    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    args = argparse.Namespace(
        condition="warm-session",
        data_dir=tmp_path / "data",
        runs=3,
        io_threads=8,
        memory_limit="16 GiB",
        query_memory_limit="8 GiB",
        build_dir=tmp_path / "build",
    )
    out = tmp_path / "quixote-sql-8t-warm-session.json"
    cmd, env = suite.engine_command("quixote-sql", args, 8, out)
    assert "--frontend" in cmd and cmd[cmd.index("--frontend") + 1] == "sql"
    assert env == {}

    # is_complete_report enforces simd_ok on quixote-sql just like quixote.
    good = _scaling_dir(tmp_path, "sql_check", "b" * 40, "AMD EPYC 7763 64-Core Processor", [("quixote-sql", 8, 42.0)])
    sql_report = good / "quixote-sql-8t-warm-session.json"
    _rewrite(sql_report, lambda r: r["summary"].update(simd_ok=True))
    assert suite.is_complete_report(sql_report, "quixote-sql", 8, "warm-session")
    _rewrite(sql_report, lambda r: r["summary"].update(simd_ok=False))
    assert not suite.is_complete_report(sql_report, "quixote-sql", 8, "warm-session")

    # Overlay both quixote (plans) and quixote-sql onto a verified static competitor baseline.
    baseline = _scaling_dir(
        tmp_path, "baseline", "a" * 40, "AMD EPYC 7763 64-Core Processor",
        [("quixote", 8, 50.0), ("duckdb", 8, 30.0), ("acero", 8, 60.0), ("datafusion", 8, 55.0)],
    )
    primary = _scaling_dir(
        tmp_path, "primary", "c" * 40, "AMD EPYC 7763 64-Core Processor",
        [("quixote", 8, 22.0), ("quixote-sql", 8, 35.0)],
    )
    data = charts.load_scaling(primary, baseline_dir=baseline)
    assert set(data["totals"]) == {"quixote", "quixote-sql", "duckdb", "acero", "datafusion"}
    for mode in ("light", "dark"):
        svg = charts.render_scaling_svg(data, mode)
        assert "Quixote SQL" in svg and "35.0s" in svg and "22.0s" in svg
        assert "Quixote ccccccc" in svg
        assert "Quixote &amp; Acero: hand-written plans · Quixote SQL, DuckDB &amp; DataFusion: SQL" in svg

    # Overlay a quixote-sql-only sweep (with uncommitted changes) onto a baseline that
    # has quixote (plans) from another commit: footer must show both revisions and warning.
    sql_only = _scaling_dir(
        tmp_path, "sql_only", "d" * 40, "AMD EPYC 7763 64-Core Processor",
        [("quixote-sql", 8, 34.0)],
    )
    _rewrite(sql_only / "suite.json", lambda m: m["source"].update(dirty=True))
    mixed = charts.load_scaling(sql_only, publication=False, baseline_dir=baseline)
    mixed_svg = charts.render_scaling_svg(mixed, "light")
    assert "Quixote aaaaaaa · Quixote SQL ddddddd with uncommitted changes" in mixed_svg

    # run.summarize renders the Quixote (SQL) column when present.
    _rewrite(primary / "suite.json", lambda m: m.update(data_scale="100"))
    summary = bench_run.summarize(primary)
    assert "| Threads | Quixote | Quixote (SQL) |" in summary
    assert "| 8 | 22.00 | 35.00 |" in summary


def test_polars_suite_command_multi_baseline_overlay_and_scaling_svg(tmp_path: Path, monkeypatch):
    import argparse
    from benchmarks.tpch import run as bench_run
    from benchmarks.tpch import suite

    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    args = argparse.Namespace(
        condition="warm-session",
        data_dir=tmp_path / "data",
        runs=3,
        io_threads=8,
        memory_limit="16 GiB",
        query_memory_limit="8 GiB",
        build_dir=tmp_path / "build",
    )
    out = tmp_path / "polars-8t-warm-session.json"
    cmd, env = suite.engine_command("polars", args, 8, out)
    assert "benchmarks/tpch/bench_polars.py" in cmd
    assert env == {"POLARS_MAX_THREADS": "8"}

    competitors = _scaling_dir(
        tmp_path, "competitors", "a" * 40, "AMD EPYC 7763 64-Core Processor",
        [("quixote", 8, 50.0), ("duckdb", 8, 30.0), ("acero", 8, 60.0), ("datafusion", 8, 55.0)],
    )
    polars_sweep = _scaling_dir(
        tmp_path, "polars_sweep", "b" * 40, "AMD EPYC 7763 64-Core Processor",
        [("polars", 8, 25.0)],
    )
    _edit_report(polars_sweep, "polars-8t-warm-session.json", lambda r: r.update(version="2.2.0"))
    primary = _scaling_dir(
        tmp_path, "primary", "c" * 40, "AMD EPYC 7763 64-Core Processor",
        [("quixote", 8, 12.5)],
    )

    data = charts.load_scaling(primary, baseline_dir=[polars_sweep, competitors])
    assert set(data["totals"]) == {"quixote", "polars", "duckdb", "acero", "datafusion"}
    assert data["versions"]["polars"] == "2.2.0"
    for mode in ("light", "dark"):
        svg = charts.render_scaling_svg(data, mode)
        assert "Polars" in svg and "25.0s" in svg and "Polars 2.2.0" in svg
        assert "Quixote, Polars &amp; Acero: hand-written plans · DuckDB &amp; DataFusion: SQL" in svg

    # CLI accepts repeatable --baseline-dir flags.
    out_dir = tmp_path / "assets"
    monkeypatch.setattr(sys, "argv", [
        "render_benchmark_charts.py", "--scaling-dir", str(primary),
        "--baseline-dir", str(polars_sweep),
        "--baseline-dir", str(competitors),
        "--out-dir", str(out_dir),
    ])
    charts.main()
    light = (out_dir / "tpch-scaling-light.svg").read_text()
    assert "Polars 2.2.0" in light and "25.0s" in light

    # run.summarize renders the Polars column when present.
    _rewrite(polars_sweep / "suite.json", lambda m: m.update(data_scale="100"))
    summary = bench_run.summarize(polars_sweep)
    assert "| Threads | Polars |" in summary
    assert "| 8 | 25.00 |" in summary


def test_polars_ungrouped_aggregates_return_sql_null_on_empty_qualifying_input(tmp_path: Path):
    import datetime as dt

    pl = pytest.importorskip("polars")
    from benchmarks.tpch import bench_polars

    tables = tmp_path / "tables"
    tables.mkdir()
    dec15 = pa.decimal128(15, 2)

    # Empty qualifying input: rows exist in the tables, but none satisfy Q06/Q14/Q17/Q19 filters.
    pq.write_table(
        pa.table({
            "l_partkey": pa.array([1], pa.int64()),
            "l_quantity": pa.array([Decimal("50.00")], dec15),
            "l_extendedprice": pa.array([Decimal("100.00")], dec15),
            "l_discount": pa.array([Decimal("0.01")], dec15),
            "l_shipdate": pa.array([dt.date(1992, 1, 1)], pa.date32()),
            "l_shipmode": pa.array(["TRUCK"], pa.string()),
            "l_shipinstruct": pa.array(["NONE"], pa.string()),
        }),
        tables / "lineitem.parquet",
    )
    pq.write_table(
        pa.table({
            "p_partkey": pa.array([1], pa.int64()),
            "p_brand": pa.array(["Brand#99"], pa.string()),
            "p_type": pa.array(["STANDARD"], pa.string()),
            "p_size": pa.array([40], pa.int32()),
            "p_container": pa.array(["JUMBO DRUM"], pa.string()),
        }),
        tables / "part.parquet",
    )

    builders = bench_polars._build_queries(pl, tables)
    for qid, col_name, is_decimal in [
        (6, "revenue", True),
        (14, "promo_revenue", False),
        (17, "avg_yearly", False),
        (19, "revenue", True),
    ]:
        out = builders[qid]().collect(engine="auto").to_arrow()
        assert out.num_rows == 1, f"Q{qid:02d} should emit one row for ungrouped aggregate"
        assert out.column_names == [col_name]
        assert out.column(0).to_pylist() == [None], f"Q{qid:02d} should return SQL NULL, got {out.column(0).to_pylist()}"
        if is_decimal:
            assert pa.types.is_decimal(out.schema.field(0).type)
        else:
            assert pa.types.is_floating(out.schema.field(0).type)

    # Populated qualifying input preserves exact decimal and float answers.
    pq.write_table(
        pa.table({
            "l_partkey": pa.array([1, 1, 2], pa.int64()),
            "l_quantity": pa.array([Decimal("1.00"), Decimal("19.00"), Decimal("5.00")], dec15),
            "l_extendedprice": pa.array([Decimal("100.00"), Decimal("200.00"), Decimal("50.00")], dec15),
            "l_discount": pa.array([Decimal("0.06"), Decimal("0.06"), Decimal("0.05")], dec15),
            "l_shipdate": pa.array([dt.date(1994, 6, 1), dt.date(1995, 9, 15), dt.date(1995, 9, 20)], pa.date32()),
            "l_shipmode": pa.array(["AIR", "AIR", "AIR"], pa.string()),
            "l_shipinstruct": pa.array(["DELIVER IN PERSON"] * 3, pa.string()),
        }),
        tables / "lineitem.parquet",
    )
    pq.write_table(
        pa.table({
            "p_partkey": pa.array([1, 2], pa.int64()),
            "p_brand": pa.array(["Brand#23", "Brand#12"], pa.string()),
            "p_type": pa.array(["PROMO BRUSHED", "STANDARD"], pa.string()),
            "p_size": pa.array([5, 3], pa.int32()),
            "p_container": pa.array(["MED BOX", "SM CASE"], pa.string()),
        }),
        tables / "part.parquet",
    )

    q06_out = builders[6]().collect(engine="auto").to_arrow()
    assert q06_out.column("revenue").to_pylist() == [Decimal("6.0000")]

    q14_out = builders[14]().collect(engine="auto").to_arrow()
    # Part 1 (PROMO): 200 * 0.94 = 188.0; Part 2 (non-PROMO): 50 * 0.95 = 47.5 -> 188 / 235.5 * 100
    assert q14_out.column("promo_revenue").to_pylist()[0] == pytest.approx(100.0 * 188.0 / 235.5)

    q17_out = builders[17]().collect(engine="auto").to_arrow()
    # Part 1 avg_qty = 10.0, 0.2 * avg = 2.0 -> row with qty 1.0 qualifies (price 100.0 / 7.0)
    assert q17_out.column("avg_yearly").to_pylist()[0] == pytest.approx(100.0 / 7.0)

    q19_out = builders[19]().collect(engine="auto").to_arrow()
    # Part 1 Brand#23 qty=19 (in 10..20): 200*0.94=188; Part 2 Brand#12 qty=5 (in 1..11): 50*0.95=47.5
    assert q19_out.column("revenue").to_pylist() == [Decimal("235.5000")]


def test_render_headline_and_per_query_comparison_svgs(tmp_path: Path, monkeypatch):
    import render_benchmark_charts as charts

    competitors = _scaling_dir(
        tmp_path, "competitors", "a" * 40, "AMD EPYC 7763 64-Core Processor",
        [("duckdb", 64, 30.0), ("datafusion", 64, 52.0), ("acero", 64, 100.0)],
    )
    polars_sweep = _scaling_dir(
        tmp_path, "polars", "b" * 40, "AMD EPYC 7763 64-Core Processor",
        [("polars", 64, 16.0)],
    )
    _edit_report(polars_sweep, "polars-64t-warm-session.json", lambda r: r.update(version="2.2.0"))
    primary = _scaling_dir(
        tmp_path, "primary", "c" * 40, "AMD EPYC 7763 64-Core Processor",
        [("quixote", 64, 12.0), ("quixote-sql", 64, 18.0)],
    )
    # Give Q10 a slower SQL time than DuckDB so the "all except Q10" note is exercised.
    def _bump_q10(report: dict) -> None:
        for q in report["queries"]:
            if q["query"] == "Q10":
                q["median_ms"] = 2000.0
                q["peak_working_bytes"] = 5 * 1024**3
            else:
                q["median_ms"] = 761.9047619
                q["peak_working_bytes"] = 512 * 1024**2
        report["total_median_ms"] = sum(q["median_ms"] for q in report["queries"])

    _edit_report(primary, "quixote-sql-64t-warm-session.json", _bump_q10)
    _edit_report(
        primary,
        "quixote-64t-warm-session.json",
        lambda r: [q.update(peak_working_bytes=2 * 1024**3) for q in r["queries"]],
    )

    out_dir = tmp_path / "assets"
    monkeypatch.setattr(sys, "argv", [
        "render_benchmark_charts.py", "--scaling-dir", str(primary),
        "--baseline-dir", str(polars_sweep),
        "--baseline-dir", str(competitors),
        "--out-dir", str(out_dir),
    ])
    charts.main()

    import xml.etree.ElementTree as ET

    for mode in ("light", "dark"):
        summary = (out_dir / f"tpch-64c-summary-{mode}.svg").read_text()
        ET.fromstring(summary)
        assert "UNMODIFIED SQL" in summary and "HAND-WRITTEN PLANS" in summary
        assert "Quixote SQL" in summary and "5.0 GiB peak" in summary
        assert "Quixote plans" in summary and "2.0 GiB peak" in summary
        assert "Polars 2.2.0" in summary and "DuckDB" in summary

        queries = (out_dir / f"tpch-64c-queries-{mode}.svg").read_text()
        ET.fromstring(queries)
        assert "plans vs. SQL (64 cores)" in queries
        assert "beats DuckDB on 21/22 queries (all except Q10)" in queries
        for i in range(1, 23):
            assert f">Q{i:02d}<" in queries

    # Missing quixote-sql raises clearly when calling per-query comparison directly.
    only_plans = charts.load_scaling(
        _scaling_dir(tmp_path, "plans_only", "d" * 40, "AMD EPYC 7763 64-Core Processor", [("quixote", 8, 12.0)])
    )
    with pytest.raises(ValueError, match="quixote, quixote-sql, and duckdb"):
        charts.render_per_query_comparison_svg(only_plans, "light")


def test_chdb_suite_command_and_exclude_engine_rendering(tmp_path: Path, monkeypatch, capsys):
    import argparse
    import xml.etree.ElementTree as ET
    from benchmarks.tpch import run as bench_run
    from benchmarks.tpch import suite

    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    args = argparse.Namespace(
        condition="warm-session",
        data_dir=tmp_path / "data",
        runs=3,
        io_threads=8,
        memory_limit="16 GiB",
        query_memory_limit="8 GiB",
        build_dir=tmp_path / "build",
    )
    out = tmp_path / "chdb-8t-warm-session.json"
    cmd, env = suite.engine_command("chdb", args, 8, out)
    assert "benchmarks/tpch/bench_chdb.py" in cmd
    assert env == {}

    competitors = _scaling_dir(
        tmp_path, "competitors", "a" * 40, "AMD EPYC 7763 64-Core Processor",
        [("duckdb", 64, 30.0), ("datafusion", 64, 52.0), ("acero", 64, 100.0)],
    )
    chdb_sweep = _scaling_dir(
        tmp_path, "chdb_sweep", "b" * 40, "AMD EPYC 7763 64-Core Processor",
        [("chdb", 64, 54.0)],
    )
    _edit_report(chdb_sweep, "chdb-64t-warm-session.json", lambda r: r.update(version="4.5.1"))
    polars_sweep = _scaling_dir(
        tmp_path, "polars_sweep", "c" * 40, "AMD EPYC 7763 64-Core Processor",
        [("polars", 64, 16.0)],
    )
    _edit_report(polars_sweep, "polars-64t-warm-session.json", lambda r: r.update(version="2.2.0"))
    primary = _scaling_dir(
        tmp_path, "primary", "d" * 40, "AMD EPYC 7763 64-Core Processor",
        [("quixote", 64, 12.0), ("quixote-sql", 64, 16.2)],
    )

    out_dir = tmp_path / "assets"
    monkeypatch.setattr(sys, "argv", [
        "render_benchmark_charts.py", "--scaling-dir", str(primary),
        "--baseline-dir", str(polars_sweep),
        "--baseline-dir", str(chdb_sweep),
        "--baseline-dir", str(competitors),
        "--exclude-engine", "acero",
        "--out-dir", str(out_dir),
    ])
    charts.main()

    for mode in ("light", "dark"):
        scaling = (out_dir / f"tpch-scaling-{mode}.svg").read_text()
        ET.fromstring(scaling)
        assert "chDB" in scaling and "chDB 4.5.1" in scaling and "54.0s" in scaling
        assert "Acero" not in scaling

        summary = (out_dir / f"tpch-64c-summary-{mode}.svg").read_text()
        ET.fromstring(summary)
        assert "chDB 4.5.1" in summary and "54.00 s" in summary
        assert "Acero" not in summary

    # run.summarize includes the chDB column when present.
    _rewrite(chdb_sweep / "suite.json", lambda m: m.update(data_scale="100"))
    summary_md = bench_run.summarize(chdb_sweep)
    assert "| Threads | chDB |" in summary_md
    assert "| 64 | 54.00 |" in summary_md

    # --exclude-engine requires --scaling-dir.
    monkeypatch.setattr(sys, "argv", ["render_benchmark_charts.py", "--exclude-engine", "acero"])
    with pytest.raises(SystemExit) as exc:
        charts.main()
    assert exc.value.code == 2
    assert "--exclude-engine requires --scaling-dir" in capsys.readouterr().err


def test_headline_and_per_query_captions_reflect_recorded_pinning_and_memory_budget(tmp_path: Path):
    import xml.etree.ElementTree as ET

    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import render_benchmark_charts as charts

    # Unpinned run with non-default query memory limit (32 GiB): must neither claim
    # pinned physical cores nor hardcode an 8 GiB/query budget.
    unpinned = _scaling_dir(
        tmp_path, "unpinned", "a" * 40, "Apple M4",
        [("quixote", 8, 12.0), ("quixote-sql", 8, 16.0), ("duckdb", 8, 30.0)],
    )
    _rewrite(unpinned / "suite.json", lambda m: m.update(pin="none"))
    for name in ("quixote-8t-warm-session.json", "quixote-sql-8t-warm-session.json"):
        _edit_report(unpinned, name, lambda r: r.update(query_memory_limit="32 GiB"))

    data = charts.load_scaling(unpinned)
    summary_svg = charts.render_headline_bar_svg(data, "light", threads=8)
    queries_svg = charts.render_per_query_comparison_svg(data, "light", threads=8)
    ET.fromstring(summary_svg)
    ET.fromstring(queries_svg)

    assert "pinned physical core" not in summary_svg
    assert "8 GiB/query budget" not in summary_svg
    assert "(32 GiB/query budget)" in summary_svg

    assert "pinned physical cores" not in queries_svg
    assert "8 threads" in queries_svg
    assert "8 GiB/query budget" not in queries_svg
    assert "(32 GiB/query budget)" in queries_svg

    # Missing query_memory_limit omits any budget claim instead of fabricating one.
    no_budget = _scaling_dir(
        tmp_path, "no_budget", "b" * 40, "AMD EPYC 7763 64-Core Processor",
        [("quixote", 8, 12.0), ("quixote-sql", 8, 16.0), ("duckdb", 8, 30.0)],
    )
    nb_data = charts.load_scaling(no_budget)
    nb_summary = charts.render_headline_bar_svg(nb_data, "dark", threads=8)
    nb_queries = charts.render_per_query_comparison_svg(nb_data, "dark", threads=8)
    ET.fromstring(nb_summary)
    ET.fromstring(nb_queries)
    assert "budget" not in nb_summary and "one thread per pinned physical core" in nb_summary
    assert "budget" not in nb_queries and "8 pinned physical cores" in nb_queries

    # Distinct budgets across plans and SQL are reported separately.
    _edit_report(no_budget, "quixote-8t-warm-session.json", lambda r: r.update(query_memory_limit="8 GiB"))
    _edit_report(no_budget, "quixote-sql-8t-warm-session.json", lambda r: r.update(query_memory_limit="16 GiB"))
    split_data = charts.load_scaling(no_budget)
    assert "(plans 8 GiB, SQL 16 GiB/query budget)" in charts.render_headline_bar_svg(split_data, "light", threads=8)
    assert "(plans 8 GiB, SQL 16 GiB/query budget)" in charts.render_per_query_comparison_svg(split_data, "light", threads=8)
