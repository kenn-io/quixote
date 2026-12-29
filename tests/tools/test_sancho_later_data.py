"""The random programs of Sancho notice a checker that is wrong about when a row is known, or about the order of the rows."""
import os
from pathlib import Path
import subprocess
import sys

import pytest

pytest.importorskip("duckdb")

ROOT = Path(__file__).resolve().parents[2]
SQLTEST = Path(os.environ.get("QUIXOTE_TEST_EXTENSION_DIR", ROOT / "build/dev")) / "sqltest"
# Passes on what the real checker says about each table that is no input, but for one word.
WRONG = """#!{python}
import json, os, subprocess, sys
if "--list" not in sys.argv:
    os.execv({sqltest!r}, [{sqltest!r}, *sys.argv[1:]])
for line in subprocess.run([{sqltest!r}, *sys.argv[1:]], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8").stdout.splitlines():
    test = json.loads(line)
    for table in test.get("core") or []:
        for part in [table, *table["columns"]]:
            if table["kind"] != "input":
                part.pop({word!r}, None)
    print(json.dumps(test))
"""


@pytest.mark.skipif(not SQLTEST.exists() or os.name == "nt", reason="needs the test program, and a script that the system starts by its first line")
@pytest.mark.parametrize("word, message", [("nothing", None), ("delay", "the rows that are known by"), ("hindsight", "the rows that are known by"), ("sorted", "by the program it is True")])
def test_later_data(tmp_path, word, message):
    checker = tmp_path / "sqltest"
    checker.write_text(WRONG.format(python=sys.executable, sqltest=str(SQLTEST), word=word), encoding="utf-8")
    checker.chmod(0o755)
    ran = subprocess.run([sys.executable, ROOT / "tests/sancho_slow/random_programs.py", "--files", "12", checker, tmp_path / "out"], capture_output=True, text=True, encoding="utf-8")
    assert (ran.returncode != 0) == bool(message), ran.stdout + ran.stderr
    assert not message or message in ran.stderr
