"""A set of measurements is complete, or there is no page."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from benchmarks import whole_set
from benchmarks.conditions import FIRST_RUN, WARM_SESSION, result_name
from benchmarks.whole_set import Cell, Machine

SMALL = Machine("small", "Small", (8, 2), ("tpch-1", "clickbench"), 0.5)


def test_a_set_has_three_rounds_of_every_engine_in_both_conditions():
    cells = whole_set.cells(SMALL)
    assert len(set(cells)) == len(cells)
    top = {(c.data, c.files, c.condition, c.engine, c.release) for c in cells if c.threads == 8 and c.rounds == 3}
    for condition in (FIRST_RUN, WARM_SESSION):
        for files in ("v1", "v2"):
            assert {(e, r) for d, f, c, e, r in top if (d, f, c) == ("tpch-1", files, condition)} == {
                ("duckdb", False), ("duckdb-metadata-cache", False), ("clickhouse-local", False), ("chdb", False),
                ("datafusion-pushdown", False), ("polars", False), ("quixote-sql-open-keys", False),
                ("quixote-sql-open", False), ("quixote-sql", False), ("quixote", False),
                ("quixote-sql-open", True), ("quixote-sql", True), ("quixote", True)}
            assert {e for d, f, c, e, _ in top if (d, f, c) == ("clickbench", files, condition)} == {
                "duckdb", "duckdb-metadata-cache", "clickhouse-local", "chdb", "datafusion-pushdown", "quixote-sql-open", "quixote-sql"}
    fewer = [c for c in cells if c.threads == 2]
    assert fewer and all((c.condition, c.rounds) == (WARM_SESSION, 2) for c in fewer)


OUT = Path("build/set")


def _suites(cells: list[Cell], number: int) -> list[tuple[bool, dict[str, str], list[str]]]:
    found = []
    for release, command in whole_set.commands(cells, number, OUT, Path("/lock"), 0.5):
        words = command[5:]
        flags = [w for w in words if w in ("--check-clients", "--count-reads")]
        words = [w for w in words if w not in flags]
        found.append((release, dict(zip(words[::2], words[1::2])), flags))
    return found


def test_the_commands_of_a_round_measure_every_cell_once():
    cells = whole_set.cells(SMALL)
    for number in (1, 2):
        ran = [(Path(o["--out-dir"]).parts[-2], o["--condition"], engine, int(threads), release)
               for release, o, _ in _suites(cells, number) for engine in o["--engines"].split(",") for threads in o["--threads"].split(",")]
        assert sorted(ran) == sorted((f"{c.data}-{c.files}", c.condition, c.engine, c.threads, c.release) for c in cells)
    first, second = _suites(cells, 1), _suites(cells, 2)
    assert first[0][1]["--data-dir"] == second[-1][1]["--data-dir"] != second[0][1]["--data-dir"]
    assert first[0][1]["--engines"].split(",") == second[-1][1]["--engines"].split(",")[::-1]
    # Each directory holds one round of one checkout, because a suite refuses two sources in one directory.
    assert len({(r, o["--out-dir"]) for r, o, _ in first + second}) == len({o["--out-dir"] for _, o, _ in first + second})


def test_clients_are_compared_in_a_warm_session(monkeypatch):
    monkeypatch.setattr(whole_set.platform, "system", lambda: "Linux")
    flags = {(o["--condition"], o["--data-dir"], release): f for release, o, f in _suites(whole_set.cells(SMALL), 1) if f}
    assert flags == {(condition, data, False): ["--check-clients", "--count-reads"] if condition == WARM_SESSION else ["--count-reads"]
                     for condition in (WARM_SESSION, FIRST_RUN) for data in ("build/tpch-data/sf1", "build/clickbench-data/partitioned")}
    assert not any(f for *_, f in _suites(whole_set.cells(SMALL), 2))


def _finish(checkout: Path, cell: Cell, number: int, total: float) -> None:
    """What a suite leaves behind for one finished result."""
    target = checkout / whole_set.directory(OUT, cell, number)
    target.mkdir(parents=True, exist_ok=True)
    name, path = result_name(cell.engine, cell.threads, cell.condition), target / "suite.json"
    (target / name).write_text(json.dumps({"total_median_ms": total}))
    runs = json.loads(path.read_text())["runs"] if path.exists() else []
    path.write_text(json.dumps({"runs": [*runs, {"engine": cell.engine, "result": name}]}))


def test_rounds_that_disagree_need_another_one(tmp_path: Path):
    cell = Cell("tpch-1", "v1", FIRST_RUN, "duckdb", 8, False, 2)
    _finish(tmp_path, cell, 1, 100.0)
    assert whole_set.missing({False: tmp_path}, OUT, [cell]) == ["tpch-1 v1 first-run: duckdb at 8 threads has 1 of 2 rounds"]
    _finish(tmp_path, cell, 2, 106.0)
    assert whole_set.missing({False: tmp_path}, OUT, [cell]) == ["tpch-1 v1 first-run: duckdb at 8 threads has 2 of 3 rounds"]
    _finish(tmp_path, cell, 3, 103.0)
    assert whole_set.missing({False: tmp_path}, OUT, [cell]) == []


def test_a_disturbed_result_does_not_count(tmp_path: Path):
    cell = Cell("tpch-1", "v1", WARM_SESSION, "quixote-sql-open", 8, True, 1)
    target = tmp_path / whole_set.directory(OUT, cell, 1)
    target.mkdir(parents=True)
    (target / "suite.json").write_text(json.dumps({"runs": [{"engine": cell.engine, "status": "disturbed"}]}))
    assert whole_set.missing({True: tmp_path}, OUT, [cell]) == ["tpch-1 v1 warm-session: quixote-sql-open (release) at 8 threads has 0 of 1 rounds"]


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
            by_directory.setdefault((release if cell.release else tmp_path / "main", str(whole_set.directory(OUT, cell, number))), []).append((cell, number))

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
    monkeypatch.setattr(sys, "argv", ["whole_set.py", "--out", str(OUT), "--release", str(release), "--lock", "/lock"])
    if fails > 1:
        with pytest.raises(SystemExit, match="The set is not complete"):
            whole_set.main()
    else:
        whole_set.main()
        assert capsys.readouterr().out.endswith("The set is complete.\n")
    assert set(calls) == {release, tmp_path / "main"}
