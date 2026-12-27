"""A set of measurements is complete, or there is no page."""
from __future__ import annotations

import contextlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from benchmarks import first_run, whole_set
from benchmarks.conditions import FIRST_RUN, WARM_SESSION, result_name
from benchmarks.whole_set import MAIN, OTHERS, RELEASE, Cell, Machine

SMALL = Machine("small", "Small", (8, 2), ("tpch-1", "clickbench"), 0.5)


def test_a_set_has_three_rounds_of_every_engine_in_both_conditions():
    cells = whole_set.cells(SMALL)
    assert len(set(cells)) == len(cells)
    top = {(c.data, c.files, c.condition, c.engine, c.part) for c in cells if c.threads == 8 and c.rounds == 3}
    for condition in (FIRST_RUN, WARM_SESSION):
        for files in ("v1", "v2"):
            assert {(e, r) for d, f, c, e, r in top if (d, f, c) == ("tpch-1", files, condition)} == {
                ("duckdb", OTHERS), ("duckdb-metadata-cache", OTHERS), ("duckdb-dev-metadata-cache", OTHERS), ("clickhouse-local", OTHERS), ("chdb", OTHERS),
                ("datafusion-pushdown", OTHERS), ("polars", OTHERS), ("quixote-sql-open-keys", MAIN),
                ("quixote-sql-open", MAIN), ("quixote-sql", MAIN), ("quixote", MAIN),
                ("quixote-sql-open", RELEASE), ("quixote-sql", RELEASE), ("quixote", RELEASE)}
            assert {e for d, f, c, e, _ in top if (d, f, c) == ("clickbench", files, condition)} == {
                "duckdb", "duckdb-metadata-cache", "duckdb-dev-metadata-cache", "clickhouse-local", "chdb", "datafusion-pushdown", "quixote-sql-open",
                "quixote-sql"}
    fewer = [c for c in cells if c.threads == 2]
    assert fewer and all((c.condition, c.rounds) == (WARM_SESSION, 2) for c in fewer)


OUT = Path("build/set")


def _suites(cells: list[Cell], number: int) -> list[tuple[str, dict[str, str], list[str]]]:
    found = []
    for part, command in whole_set.commands(cells, number, OUT, Path("/lock"), SMALL):
        words = command[5:]
        flags = [w for w in words if w in ("--check-clients", "--count-reads")]
        words = [w for w in words if w not in flags]
        found.append((part, dict(zip(words[::2], words[1::2])), flags))
    return found


def test_the_commands_of_a_round_measure_every_cell_once():
    cells = whole_set.cells(SMALL)
    for number in (1, 2):
        ran = [(Path(o["--out-dir"]).parts[-2], o["--condition"], engine, int(threads), part)
               for part, o, _ in _suites(cells, number) for engine in o["--engines"].split(",") for threads in o["--threads"].split(",")]
        assert sorted(ran) == sorted((f"{c.data}-{c.files}", c.condition, c.engine, c.threads, c.part) for c in cells)
    first, second = _suites(cells, 1), _suites(cells, 2)
    assert first[0][1]["--data-dir"] == second[-1][1]["--data-dir"] != second[0][1]["--data-dir"]
    assert first[0][1]["--engines"].split(",") == second[-1][1]["--engines"].split(",")[::-1]
    # Each directory holds one round of one checkout, because a suite refuses two sources in one directory.
    assert len({(r, o["--out-dir"]) for r, o, _ in first + second}) == len({o["--out-dir"] for _, o, _ in first + second})


def test_clients_are_compared_in_a_warm_session(monkeypatch):
    monkeypatch.setattr(whole_set.platform, "system", lambda: "Linux")
    flags = {(o["--condition"], o["--data-dir"], part): f for part, o, f in _suites(whole_set.cells(SMALL), 1) if f}
    assert flags == {(condition, data, part): ["--check-clients", "--count-reads"] if (condition, part) == (WARM_SESSION, OTHERS) else ["--count-reads"]
                     for part in (OTHERS, MAIN, RELEASE) for condition in (WARM_SESSION, FIRST_RUN) for data in ("build/tpch-data/sf1", "build/clickbench-data/partitioned")}
    assert not any(f for *_, f in _suites(whole_set.cells(SMALL), 2))
    assert not any(f for *_, f in _suites([c for c in whole_set.cells(SMALL) if c.threads == 2], 1))
    monkeypatch.setattr(whole_set.platform, "system", lambda: "Darwin")
    assert not any(f for *_, f in _suites(whole_set.cells(SMALL), 1))


def _finish(checkout: Path, cell: Cell, number: int, total: float) -> None:
    """What a suite leaves behind for one finished result."""
    target = checkout / whole_set.directory(OUT, cell, number)
    target.mkdir(parents=True, exist_ok=True)
    name, path = result_name(cell.engine, cell.threads, cell.condition), target / "suite.json"
    (target / name).write_text(json.dumps({"total_median_ms": total}))
    runs = json.loads(path.read_text())["runs"] if path.exists() else []
    path.write_text(json.dumps({"runs": [*runs, {"engine": cell.engine, "result": name}]}))


def test_rounds_that_disagree_need_another_one(tmp_path: Path):
    cell = Cell("tpch-1", "v1", FIRST_RUN, "duckdb", 8, OTHERS, 2)
    _finish(tmp_path, cell, 1, 100.0)
    assert whole_set.missing({OTHERS: tmp_path}, OUT, [cell]) == ["tpch-1 v1 first-run: duckdb at 8 threads has 1 of 2 rounds"]
    _finish(tmp_path, cell, 2, 106.0)
    assert whole_set.missing({OTHERS: tmp_path}, OUT, [cell]) == ["tpch-1 v1 first-run: duckdb at 8 threads has 2 of 3 rounds"]
    _finish(tmp_path, cell, 3, 103.0)
    assert whole_set.missing({OTHERS: tmp_path}, OUT, [cell]) == []


def test_a_disturbed_result_does_not_count(tmp_path: Path):
    cell = Cell("tpch-1", "v1", WARM_SESSION, "quixote-sql-open", 8, RELEASE, 1)
    target = tmp_path / whole_set.directory(OUT, cell, 1)
    target.mkdir(parents=True)
    (target / "suite.json").write_text(json.dumps({"runs": [{"engine": cell.engine, "status": "disturbed"}]}))
    assert whole_set.missing({RELEASE: tmp_path}, OUT, [cell]) == ["tpch-1 v1 warm-session: quixote-sql-open (release) at 8 threads has 0 of 1 rounds"]


class Suites:
    """Stands in for the suites and the page script: writes what they would, unless `fails` says no."""

    def __init__(self, tmp_path: Path, monkeypatch, machine: Machine, fails=lambda number, command: False):
        self.main, self.release, self.machine, self.fails, self.calls = tmp_path / "main", tmp_path / "release", machine, fails, []
        monkeypatch.setattr(whole_set, "MACHINES", {("cpu", 8): machine})
        monkeypatch.setattr(whole_set, "REPO_ROOT", self.main)
        monkeypatch.setattr("benchmarks.tpch.harness.host_info", lambda: {"cpu_model": "cpu", "visible_cpus": 8})
        monkeypatch.setattr(whole_set, "run_suite", self.run)
        monkeypatch.setattr(whole_set, "stop_children_too", lambda: None)
        monkeypatch.setattr(whole_set.platform, "system", lambda: "Linux")
        monkeypatch.setattr(whole_set, "beside_the_benchmark", contextlib.nullcontext)
        self.checks = {"ok": True, "slower": 0.01}  # What a suite says about our script and an engine's own client.
        self.arguments = ["whole_set.py", "--out", str(OUT), "--release", str(self.release), "--lock", str(tmp_path / "lock")]
        self.monkeypatch = monkeypatch
        for checkout in (self.main, self.release):
            for cell in (*whole_set.cells(machine), *whole_set.trial(whole_set.cells(machine))):
                tables = checkout / whole_set.data_directory(cell.data, cell.files) / "tables"
                tables.mkdir(parents=True, exist_ok=True)
                (tables / "a.parquet").touch()

    def start(self, *more: str) -> None:
        self.monkeypatch.setattr(sys, "argv", [*self.arguments, *more])
        whole_set.main()

    def ran(self) -> list[dict[str, str]]:
        """The options of every suite that was started."""
        return [option for _, _, option in self.calls if "--engines" in option]

    def run(self, command: list[str], cwd: Path) -> bool:
        option = dict(zip(command, command[1:]))
        self.calls.append((cwd, command, option))
        if self.fails(len(self.calls), command):
            return False
        for engine in option.get("--engines", "").split(",") if "--engines" in option else ():
            for threads in option["--threads"].split(","):
                target = cwd / option["--out-dir"]
                target.mkdir(parents=True, exist_ok=True)
                name, path = result_name(engine, int(threads), option["--condition"]), target / "suite.json"
                (target / name).write_text(json.dumps({"total_median_ms": 100.0}))
                suite = json.loads(path.read_text()) if path.exists() else {"runs": [], "client_checks": {}, "file_reads": {}}
                suite["runs"].append({"engine": engine, "result": name})
                if "--check-clients" in command and engine.startswith(("duckdb", "datafusion")) and self.checks:
                    suite["client_checks"][engine] = self.checks
                if "--count-reads" in command and engine.startswith(("duckdb", "datafusion", "quixote")):
                    suite["file_reads"][engine] = {}
                path.write_text(json.dumps(suite))
        return True


CLICKBENCH = Machine("one", "One", (8, 4, 2), ("clickbench",), 0.5)


@pytest.mark.parametrize("fails", ["never", "once", "after the trial"])
def test_the_command_repeats_what_failed_and_says_what_is_missing(tmp_path: Path, monkeypatch, capsys, fails: str):
    suites = Suites(tmp_path, monkeypatch, CLICKBENCH, lambda number, command: {
        "never": False, "once": number == 1, "after the trial": "--runs" in command and command[command.index("--runs") + 1] == "3"}[fails])
    if fails == "after the trial":
        with pytest.raises(SystemExit, match="This is not complete"):
            suites.start()
    else:
        suites.start()
        assert capsys.readouterr().out.endswith("The set is complete.\n")
    assert {cwd for cwd, *_ in suites.calls} == {suites.main, suites.release}
    suites.start("--missing")
    assert ("nothing" in capsys.readouterr().out) == (fails != "after the trial")


def test_a_part_can_be_measured_alone(tmp_path: Path, monkeypatch, capsys):
    suites = Suites(tmp_path, monkeypatch, CLICKBENCH)
    suites.start("--part", "others", "--condition", "first-run")
    assert capsys.readouterr().out.endswith("This part of the set is complete.\n")
    assert suites.ran() and not any("quixote" in o["--engines"] or o["--condition"] != FIRST_RUN for o in suites.ran())
    suites.calls.clear()
    suites.start("--part", "others", "--threads", "8", "--threads", "2")
    assert {o["--threads"] for o in suites.ran() if o["--condition"] == WARM_SESSION} == {"8", "2"}
    with pytest.raises(SystemExit):
        suites.start("--threads", "3")
    assert "no part of the set" in capsys.readouterr().err
    suites.arguments = [a for a in suites.arguments if a not in ("--release", str(suites.release))]
    with pytest.raises(SystemExit):
        suites.start()
    assert "the release needs --release" in capsys.readouterr().err


@pytest.mark.parametrize("machine", [SMALL, CLICKBENCH], ids=["with SF 1", "without SF 1"])
def test_a_set_starts_with_a_trial_that_the_page_script_accepts(tmp_path: Path, monkeypatch, machine: Machine):
    suites = Suites(tmp_path, monkeypatch, machine)
    suites.start()
    accepted = next(i for i, (_, command, _) in enumerate(suites.calls) if "accept" in command)
    before, after = suites.calls[:accepted], suites.calls[accepted + 1:]
    assert {(o["--data-dir"], o["--runs"], o["--threads"]) for *_, o in before} == {("build/tpch-data/sf1", "1", "8")}
    assert {o["--condition"] for *_, o in before} == {FIRST_RUN, WARM_SESSION} and {cwd for cwd, *_ in before} == {suites.main, suites.release}
    assert suites.calls[accepted][1][-2:] == [str(checkout / "build/set-trial") for checkout in (suites.main, suites.release)]
    engines = {(cwd, engine) for cwd, _, o in after for engine in o["--engines"].split(",")}
    assert {(cwd, engine) for cwd, _, o in before for engine in o["--engines"].split(",")} == engines
    # The set does not count the trial.
    assert after and all(o["--runs"] == "3" and "trial" not in o["--out-dir"] for *_, o in after)


@pytest.mark.parametrize("broken", ["accept", "chdb"])
def test_nothing_else_is_measured_after_a_failed_trial(tmp_path: Path, monkeypatch, broken: str):
    suites = Suites(tmp_path, monkeypatch, SMALL, lambda _number, command: any(broken in word for word in command))
    with pytest.raises(SystemExit, match="The trial failed, so nothing else was measured") as stopped:
        suites.start()
    assert ("chdb at 8 threads has 0 of 1 rounds" in str(stopped.value)) == (broken == "chdb")
    assert all(o.get("--runs", "1") == "1" for *_, o in suites.calls)


def test_main_can_come_from_another_checkout(tmp_path: Path, monkeypatch):
    # A suite goes on only at the commit where it began, so the other engines stay where they are.
    suites, chosen = Suites(tmp_path, monkeypatch, SMALL), tmp_path / "chosen"
    shutil.copytree(suites.main, chosen)
    suites.start("--main", str(chosen))
    ours = {cwd: {engine for c, _, o in suites.calls if c == cwd and "--engines" in o for engine in o["--engines"].split(",")}
            for cwd in (suites.main, chosen, suites.release)}
    assert "quixote-sql-open-keys" in ours[chosen] and all("quixote" in engine for engine in ours[chosen] | ours[suites.release])
    assert "duckdb" in ours[suites.main] and not any("quixote" in engine for engine in ours[suites.main])


@pytest.mark.parametrize("checks, stops, message", [
    (None, "trial", "duckdb at 8 threads: nobody compared our script with its own client"),
    ({"ok": False, "slower": 0.08}, "set", r"duckdb at 8 threads: our script and its own client differ by \+8.0%; find out why"),
    ({"ok": True, "slower": -0.12, "question": "why?"}, "set", r"differ by -12.0%; find out why"),
    ({"ok": True, "slower": -0.12, "explained": "Another allocator."}, None, ""),
])
def test_our_scripts_are_compared_with_the_clients_of_the_engines(tmp_path: Path, monkeypatch, checks: dict | None, stops: str | None, message: str):
    suites = Suites(tmp_path, monkeypatch, SMALL)
    suites.checks = checks
    if stops:
        with pytest.raises(SystemExit, match=message) as stopped:
            suites.start()
        assert str(stopped.value).endswith("The trial failed, so nothing else was measured." if stops == "trial" else "This is not complete.")
    else:
        suites.start()
    # With one run on small data, only the comparison itself is needed.
    assert any(o["--runs"] == "3" for o in suites.ran()) == (stops != "trial")


def test_a_trial_needs_the_counts_of_reads(tmp_path: Path, monkeypatch):
    suites = Suites(tmp_path, monkeypatch, SMALL)
    monkeypatch.setattr(whole_set, "run_suite", lambda command, cwd: suites.run([word for word in command if word != "--count-reads"], cwd))
    with pytest.raises(SystemExit, match="quixote-sql-open .main. at 8 threads: nobody counted its reads"):
        suites.start()


@pytest.mark.skipif(sys.platform == "win32", reason="needs POSIX signals")
@pytest.mark.parametrize("request_to_stop", ["SIGTERM", "SIGHUP"])
def test_a_suite_ends_before_the_command_that_started_it(tmp_path: Path, request_to_stop: str):
    started, ended = tmp_path / "started", tmp_path / "ended"
    os.mkfifo(started)
    # Like a suite: when it has to stop, it first cleans up behind its engine. The signal can come before it waits,
    # and signal.pause() would then wait for another one. The pipe keeps it.
    suite = ("import os, pathlib, signal; from benchmarks.tpch.cpus import stop_children_too; stop_children_too()\n"
             "stopped, stop = os.pipe(); os.set_blocking(stop, False); signal.set_wakeup_fd(stop)\n"
             f"try:\n    f = open({str(started)!r}, 'w'); print(os.getpid(), file=f); f.close(); os.read(stopped, 1)\n"
             f"finally:\n    pathlib.Path({str(ended)!r}).touch()\n")
    code = ("import sys; from pathlib import Path; from benchmarks import whole_set; from benchmarks.tpch.cpus import stop_children_too\n"
            f"stop_children_too(); whole_set.run_suite([sys.executable, '-c', {suite!r}], Path({str(ROOT)!r}))")
    command = subprocess.Popen([sys.executable, "-c", code], cwd=ROOT)
    pid = int(started.read_text())
    command.send_signal(getattr(signal, request_to_stop))
    assert command.wait() != 0 and ended.exists()
    with pytest.raises(ProcessLookupError):
        os.kill(pid, signal.SIGKILL)


def test_missing_files_stop_the_command_before_it_measures(tmp_path: Path, monkeypatch, capsys):
    suites = Suites(tmp_path, monkeypatch, SMALL)
    (suites.release / "build/clickbench-data/partitioned-v2/tables/a.parquet").unlink()
    with pytest.raises(SystemExit):
        suites.start()
    assert "partitioned-v2 has no files" in capsys.readouterr().err and not suites.calls


@pytest.mark.skipif(not hasattr(os, "posix_fadvise"), reason="the system cannot let go of a file")
def test_a_machine_with_little_memory_lets_go_of_the_other_files(tmp_path: Path):
    ours, link, other = tmp_path / "ours.parquet", tmp_path / "link.parquet", tmp_path / "other.parquet"
    for path in (ours, other):
        path.write_bytes(b"x" * (1 << 20))
        with path.open("rb") as file:
            os.fsync(file.fileno())  # Only then can the system drop it.
    with other.open("rb") as file:
        os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    if not first_run.read_missing([other]):
        pytest.skip("this file system keeps its files in memory")
    link.hardlink_to(ours)
    assert whole_set.hold_in_memory([ours], [other], memory=5 << 20) == 0
    assert first_run.read_missing([ours, other]) == 0  # All of them fit.
    assert whole_set.hold_in_memory([ours], [link, other], memory=3 << 20) == 0
    assert first_run.read_missing([ours]) == 0
    assert first_run.read_missing([other]) == other.stat().st_size


@pytest.mark.skipif(sys.platform != "linux", reason="only Linux can bind a process")
def test_files_are_read_on_the_socket_of_the_suites(monkeypatch):
    before = os.sched_getaffinity(0)
    monkeypatch.setattr(whole_set, "physical_cores", lambda node: [min(before)] if node == 0 else [])
    with pytest.raises(RuntimeError), whole_set.beside_the_benchmark():
        assert os.sched_getaffinity(0) == {min(before)}
        raise RuntimeError
    assert os.sched_getaffinity(0) == before


def test_the_files_of_each_data_set_are_found(tmp_path: Path):
    for name in ("tpch-data/sf1", "tpch-data/sf1-v2", "clickbench-data/partitioned"):
        (tmp_path / "build" / name / "tables" / "hits").mkdir(parents=True)
        (tmp_path / "build" / name / "tables" / "hits" / "a.parquet").touch()
    found = whole_set.parquet_files(tmp_path)
    assert {path.relative_to(tmp_path / "build").as_posix(): [f.name for f in files] for path, files in found.items()} == {
        "tpch-data/sf1": ["a.parquet"], "tpch-data/sf1-v2": ["a.parquet"], "clickbench-data/partitioned": ["a.parquet"]}
