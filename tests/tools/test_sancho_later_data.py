"""The random programs of Sancho notice a checker that is wrong about when a row is known."""
import os
from pathlib import Path
import subprocess
import sys

import pytest

pytest.importorskip("duckdb")

ROOT = Path(__file__).resolve().parents[2]
SQLTEST = Path(os.environ.get("QUIXOTE_TEST_EXTENSION_DIR", ROOT / "build/dev")) / "sqltest"
# Passes on what the real checker says, but for lookups that find the last row of all.
WRONG = """#!{python}
import json, subprocess, sys
for line in subprocess.run([{sqltest!r}, *sys.argv[1:]], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8").stdout.splitlines():
    test = json.loads(line)
    for step in [step for table in test.get("core") or [] for step in table.get("steps", []) if "lookup" in step]:
        step["lookup"]["upper"] = {{"op": "literal", "type": "instant", "optional": False, "text": "4102444800000000000"}}
    print(json.dumps(test))
"""


@pytest.mark.skipif(not SQLTEST.exists() or os.name == "nt", reason="needs the test program, and a script that the system starts by its first line")
@pytest.mark.parametrize("wrong", [False, True])
def test_later_data(tmp_path, wrong):
    checker = SQLTEST
    if wrong:
        checker = tmp_path / "sqltest"
        checker.write_text(WRONG.format(python=sys.executable, sqltest=str(SQLTEST)), encoding="utf-8")
        checker.chmod(0o755)
    ran = subprocess.run([sys.executable, ROOT / "tests/sancho_slow/random_programs.py", checker, tmp_path / "out"], capture_output=True, text=True, encoding="utf-8")
    assert (ran.returncode != 0) == wrong, ran.stdout + ran.stderr
    assert ("programs look ahead" in ran.stderr) == wrong
