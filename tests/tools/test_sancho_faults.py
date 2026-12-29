"""Whatever goes wrong in the engine at a random program of Sancho is reported, and nothing that comes later loses it."""
from collections import Counter
import os
from pathlib import Path
import sys

import pytest

pytest.importorskip("duckdb")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sancho_slow"))
from random_programs import faults, random_anywhere, write_file  # noqa: E402

pytestmark = pytest.mark.skipif(os.name == "nt", reason="needs a script that the system starts by its first line")
# Speaks as the test program does. The first word of a program says what happens at it.
SQLTEST = """#!{python}
import json, pathlib, sys
SAYS = {{
    "answer": "a.test:1  this has to fail, and it did not",
    "data": "a.test:1  the error message does not contain: no\\n\\n    Invalid: Sancho error at line 1, column 1: a sum does not fit",
    "internal": "a.test:1  expected an error of the kind Invalid, got Internal\\n\\n    Internal: Sancho error at line 1, column 1: this is a fault",
    "foreign": "a.test:1  the error message does not contain: no\\n\\n    Invalid: there is no column c9",
    "passes": "",
}}
*more, path = sys.argv[1:]
once = pathlib.Path(__file__).with_name("once")
for path in sorted(pathlib.Path(path).iterdir()) if pathlib.Path(path).is_dir() else [pathlib.Path(path)]:
    programs = [text.split("\\n----")[0] for text in path.read_text().split("program error Invalid\\n")[1:]]
    words = [program.split()[0] for program in programs]
    if more == ["--list"]:
        if "list" in words:
            sys.exit(139)
        for program, word in zip(programs, words):
            print(json.dumps({{"program": True, "sql": program, **({{"refused": "Sancho error at line 1, column 1: no"}} if word == "refused" else {{"refused": "bad"}} if word == "bad" else {{"core": []}})}}))
        continue
    if "ends" in words or "once" in words and not once.exists():
        once.touch()
        sys.exit(139)
    print("\\n".join(SAYS.get(word, SAYS["answer"]) for word in words[:{shown}]))
sys.exit(more != ["--list"])
"""


def speaking(folder: Path, shown: int = 10) -> Path:
    path = folder / "sqltest"
    path.write_text(SQLTEST.format(python=sys.executable, shown=shown), encoding="utf-8")
    path.chmod(0o755)
    return path


def batch(size: int = 30, **wrong: int) -> list[str]:
    ordinary = {0: "answer", 1: "refused", 2: "answer", 3: "data", 4: "answer"}
    words = [ordinary[at % 5] for at in range(size)]
    for word, at in wrong.items():
        words[at] = word
    return [f"{word} {at}" for at, word in enumerate(words)]


@pytest.mark.parametrize("wrong", [{}, {"internal": 0}, {"internal": 14, "foreign": 29}, {"ends": 27}, {"list": 13}, {"bad": 22, "passes": 23}])
def test_each_program_is_accounted_for(tmp_path, wrong):
    found = faults(speaking(tmp_path), tmp_path / "programs.test", batch(**wrong), [])
    assert sorted(found) == sorted(f"{word} {at}" for word, at in wrong.items())
    assert [path.name for path in tmp_path.iterdir() if path.is_dir()] == []


def test_a_fault_that_does_not_come_again(tmp_path):
    programs = batch(once=17)
    assert "once 17" in faults(speaking(tmp_path), tmp_path / "programs.test", programs, [])


def test_failures_that_are_not_shown(tmp_path):
    assert faults(speaking(tmp_path, shown=5), tmp_path / "programs.test", batch(), [])


def test_each_find_is_reported_as_it_was_found(tmp_path, monkeypatch, capsys):
    """Also one that would not come into the file, and if the script itself stops later."""
    texts = iter(batch(21, internal=4, foreign=9, ends=17))
    monkeypatch.setattr(random_anywhere, "a_program", lambda *_: next(texts))
    assert write_file(speaking(tmp_path), tmp_path / "anywhere_0.test", "seed", 1, Counter()) == 3
    shown = capsys.readouterr().err
    assert all(program in shown for program in ("internal 4", "foreign 9", "ends 17"))

    texts = iter(batch(21, internal=4))
    monkeypatch.setattr("random_programs.with_long_lengths", None)
    monkeypatch.setattr("random_programs.cores", None)
    with pytest.raises(TypeError):
        write_file(speaking(tmp_path), tmp_path / "anywhere_1.test", "seed", 1, Counter())
    assert "internal 4" in capsys.readouterr().err
