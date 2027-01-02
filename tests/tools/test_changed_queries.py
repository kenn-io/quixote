"""What scripts/release/changed_queries.py says about two releases, and the tables that it makes."""
from decimal import Decimal
import importlib.util
from pathlib import Path
import subprocess
import sys

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/release/changed_queries.py"
spec = importlib.util.spec_from_file_location("changed_queries", SCRIPT)
changed_queries = importlib.util.module_from_spec(spec)
spec.loader.exec_module(changed_queries)


@pytest.mark.parametrize(("old", "new", "says"), [
    ([(100, 100)], [(125, 125)], False),
    ([(100, 100)], [(140, 140)], True),
    # More time alone can come from other work on the machine, and more processor time alone from more threads.
    ([(100, 100)], [(140, 100)], False),
    ([(100, 100)], [(100, 140)], False),
    # The times of very short queries say little.
    ([(2, 2)], [(4, 4)], False),
    # One good run is enough.
    ([(100, 100), (100, 100)], [(200, 200), (90, 90)], False),
])
def test_when_a_query_is_slower(old, new, says):
    assert changed_queries.slower(old, new) is says


def test_ways_of_asking_that_do_not_agree():
    answers = {"IN": [[["7"]], [["7"]]], "EXISTS": [[["8"]], [["8"]]], "= ANY": []}
    found = changed_queries.disagreement(answers, set())
    assert len(found) == 1 and "IN" in found[0] and "EXISTS" in found[0] and "ANY" not in found[0]
    # NOT IN asks for something else than the others if a key can be NULL. They are still compared with each other.
    assert changed_queries.disagreement(answers, {"EXISTS"}) == []
    assert changed_queries.disagreement({**answers, "JOIN": [[["9"]]]}, {"EXISTS"}) != []


def test_an_answer_that_changes_from_run_to_run():
    found = changed_queries.unsteady({"IN": [[["7"]], [["8"]], [["7"]]], "EXISTS": [[["7"]], [["7"]]]})
    assert len(found) == 1 and found[0].startswith("IN")


class Played:
    """Two releases that say what a test wants. The first process gives the first list, and the one for a second look the next."""

    processes: list = []
    names = ["0.1", "0.2"]

    def __init__(self, *_):
        self.answers = Played.processes.pop(0)

    def ask(self, sql):
        return self.answers[sql]

    def close(self):
        pass


def same(answer, ms=100):
    return [(ms, ms, answer)] * 3


@pytest.mark.parametrize(("first", "second", "says"), [
    # Slower in both looks.
    (((same("7"), same("7", 200)), [None, None]), ((same("7"), same("7", 200)), [None, None]), ["slower"]),
    (((same("7"), same("7", 200)), [None, None]), ((same("7"), same("7", 101)), [None, None]), []),
    # What goes wrong in the second look counts as well.
    (((same("7"), same("7", 200)), [None, None]), ((same("7"), []), [None, "MemoryError: no room"]), ["REFUSED"]),
    (((same("7"), same("7", 200)), [None, None]), ((same("7"), same("8", 101)), [None, None]), ["WRONG"]),
    # An old release whose answer changes has no right one to compare with.
    ((([(100, 100, "7"), (100, 100, "8"), (100, 100, "7")], same("7")), [None, None]), None, ["WRONG"]),
    # It may not know the query at all.
    ((([], same("7")), ["ValueError: unknown function", None]), None, []),
])
def test_what_both_looks_say(monkeypatch, tmp_path, first, second, says):
    monkeypatch.setattr(changed_queries, "questions", lambda: {"a question": {"IN": "Q"}})
    monkeypatch.setattr(changed_queries, "Releases", Played)
    Played.processes = [{"Q": first}, {"Q": second}]
    _, found, _, _ = changed_queries.compare(("old", "new"), tmp_path, "as they are", 8)
    assert [line.split()[0] for line in found] == says


def test_a_release_whose_process_ends(tmp_path):
    """The new release ends at a query without a word. That is an error of this query, and the next one is asked in a new process."""
    answers = """#!{python}
import json, os, sys
print(json.dumps("{name}"), flush=True)
for line in sys.stdin:
    if "{name}" == "0.2" and json.loads(line) == "CRASH":
        os._exit(7)
    print(json.dumps(([(100, 100, [["7"]])], None)), flush=True)
"""
    pythons = []
    for name in ("0.1", "0.2"):
        pythons.append(tmp_path / name)
        pythons[-1].write_text(answers.format(python=sys.executable, name=name))
        pythons[-1].chmod(0o755)
    releases = changed_queries.Releases(tuple(map(str, pythons)), tmp_path, 1)
    assert releases.names == ["0.1", "0.2"]
    (old, new), errors = releases.ask("CRASH")
    assert old == [[100, 100, [["7"]]]] and new == [] and errors == [None, "the process ended with 7"]
    runs, errors = releases.ask("another")
    assert runs[0] == runs[1] != [] and errors == [None, None]
    releases.close()


def test_the_same_number_in_different_types_is_the_same_answer():
    assert changed_queries.plain(100) == changed_queries.plain(Decimal("100.00")) == changed_queries.plain(100.0) == "100"
    assert changed_queries.plain(0.1 + 0.2) == changed_queries.plain(0.3) == changed_queries.plain(Decimal("0.3"))
    assert changed_queries.plain(None) is None


def test_tables_without_which_nothing_can_run(tmp_path):
    result = subprocess.run([sys.executable, "-I", SCRIPT, "no-python", "no-python", tmp_path], capture_output=True, text=True)
    assert result.returncode == 2 and "lineitem" in result.stderr and "generate.py" in result.stderr


def test_each_form_of_the_tables_keeps_the_partners_of_a_join(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pytest.importorskip("numpy")
    import pyarrow.parquet as pq

    source, folder = tmp_path / "source", tmp_path / "forms"
    source.mkdir()
    folder.mkdir()
    rows = 400
    for name, columns in changed_queries.COLUMNS.items():
        # Each key of the lines is one of 1 to 4, and the other tables have a row for each of these.
        here = rows if name == "lineitem" else 4
        pq.write_table(pa.table({column: [i % 4 + 1 for i in range(here)] for column in columns}), source / f"{name}.parquet")
    changed_queries.make(source, folder)

    def column(form, table, name):
        return pq.read_table(folder / form / f"{table}.parquet")[name]

    for form in changed_queries.FORMS:
        parts, lines = column(form, "part", "p_partkey").to_pylist(), column(form, "lineitem", "l_partkey").to_pylist()
        assert len(lines) == rows and None not in parts and set(lines) - {None} == set(parts)
    assert sorted(column("keys with gaps", "orders", "o_orderkey").to_pylist()) == [1000, 2000, 3000, 4000]
    assert column("DECIMAL keys", "orders", "o_orderkey").type == pa.decimal128(38, 0)
    assert column("as they are", "lineitem", "l_partkey").null_count == 0 < column("1 % NULLs", "lineitem", "l_partkey").null_count < rows / 10
    plain, mixed = (column(form, "lineitem", "l_partkey").to_pylist() for form in ("as they are", "random order"))
    assert plain != mixed and sorted(plain) == sorted(mixed)
