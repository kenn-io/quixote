"""A set of measurements is complete, or there is no page."""
from __future__ import annotations

import json
import os
from pathlib import Path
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
                ("duckdb", OTHERS), ("duckdb-metadata-cache", OTHERS), ("clickhouse-local", OTHERS), ("chdb", OTHERS),
                ("datafusion-pushdown", OTHERS), ("polars", OTHERS), ("quixote-sql-open-keys", MAIN),
                ("quixote-sql-open", MAIN), ("quixote-sql", MAIN), ("quixote", MAIN),
                ("quixote-sql-open", RELEASE), ("quixote-sql", RELEASE), ("quixote", RELEASE)}
            assert {e for d, f, c, e, _ in top if (d, f, c) == ("clickbench", files, condition)} == {
                "duckdb", "duckdb-metadata-cache", "clickhouse-local", "chdb", "datafusion-pushdown", "quixote-sql-open", "quixote-sql"}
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


@pytest.mark.parametrize("fails", [0, 1, 9])
def test_the_command_repeats_what_failed_and_says_what_is_missing(tmp_path: Path, monkeypatch, capsys, fails: int):
    """A stand-in for the suites writes what they would, but the first `fails` calls end with an error."""
    machine = Machine("one", "One", (8,), ("clickbench",), 0.5)
    monkeypatch.setattr(whole_set, "MACHINES", {("cpu", 8): machine})
    monkeypatch.setattr(whole_set, "host_info", lambda: {"cpu_model": "cpu", "visible_cpus": 8})
    monkeypatch.setattr(whole_set, "REPO_ROOT", tmp_path / "main")
    release, calls, by_directory = tmp_path / "release", [], {}
    for cell in whole_set.cells(machine):
        for number in range(1, 6):
            by_directory.setdefault((release if cell.part == RELEASE else tmp_path / "main", str(whole_set.directory(OUT, cell, number))), []).append((cell, number))

    def suite(command: list[str], cwd: Path) -> subprocess.CompletedProcess:
        calls.append(cwd)
        if len(calls) <= fails:
            return subprocess.CompletedProcess(command, 1)
        option = dict(zip(command, command[1:]))
        for cell, number in by_directory[cwd, option["--out-dir"]]:
            if cell.engine in option["--engines"].split(","):
                _finish(cwd, cell, number, 100.0)
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(whole_set.subprocess, "run", suite)
    monkeypatch.setattr(sys, "argv", ["whole_set.py", "--out", str(OUT), "--release", str(release), "--lock", str(tmp_path / "lock")])
    if fails > 1:
        with pytest.raises(SystemExit, match="This is not complete"):
            whole_set.main()
    else:
        whole_set.main()
        assert capsys.readouterr().out.endswith("The set is complete.\n")
    assert set(calls) == {release, tmp_path / "main"}


def test_a_part_can_be_measured_alone(tmp_path: Path, monkeypatch, capsys):
    machine, ran = Machine("one", "One", (8, 4, 2), ("clickbench",), 0.5), []
    monkeypatch.setattr(whole_set, "MACHINES", {("cpu", 8): machine})
    monkeypatch.setattr(whole_set, "host_info", lambda: {"cpu_model": "cpu", "visible_cpus": 8})
    monkeypatch.setattr(whole_set.subprocess, "run", lambda command, cwd: ran.append(dict(zip(command, command[1:]))) or subprocess.CompletedProcess(command, 0))
    monkeypatch.setattr(whole_set, "measured", lambda checkouts, out, cell: [1.0] * cell.rounds)
    monkeypatch.setattr(sys, "argv", ["whole_set.py", "--out", str(OUT), "--lock", str(tmp_path / "lock"), "--part", "others", "--condition", "first-run"])
    whole_set.main()
    assert capsys.readouterr().out.endswith("This part of the set is complete.\n")
    assert ran and not any("quixote" in o["--engines"] or o["--condition"] != FIRST_RUN for o in ran)
    ran.clear()
    monkeypatch.setattr(sys, "argv", ["whole_set.py", "--out", str(OUT), "--lock", str(tmp_path / "lock"), "--part", "others", "--threads", "8", "--threads", "2"])
    whole_set.main()
    assert {o["--threads"] for o in ran if o["--condition"] == WARM_SESSION} == {"8", "2"}
    monkeypatch.setattr(sys, "argv", ["whole_set.py", "--out", str(OUT), "--lock", str(tmp_path / "lock")])
    with pytest.raises(SystemExit):
        whole_set.main()
    assert "the release needs --release" in capsys.readouterr().err


def _in_memory(path: Path) -> bool:
    return first_run.read_missing([path]) == 0


@pytest.mark.skipif(not hasattr(os, "posix_fadvise"), reason="the system cannot let go of a file")
def test_a_machine_with_little_memory_lets_go_of_the_other_files(tmp_path: Path):
    ours, link, other = tmp_path / "ours.parquet", tmp_path / "link.parquet", tmp_path / "other.parquet"
    for path in (ours, other):
        path.write_bytes(b"x" * (1 << 20))
        with path.open("rb") as file:
            os.fsync(file.fileno())  # Only then can the system drop it.
    link.hardlink_to(ours)
    assert whole_set.hold_in_memory([ours], [other], memory=5 << 20) == 0
    assert _in_memory(ours) and _in_memory(other)
    whole_set.hold_in_memory([ours], [link, other], memory=3 << 20)
    kept = _in_memory(ours)
    if _in_memory(other):
        pytest.skip("this file system keeps its files in memory")
    assert kept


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
