"""The random programs of Sancho notice every program at which the engine itself is at fault."""
import os
from pathlib import Path
import sys

import pytest

pytest.importorskip("duckdb")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sancho_slow"))
from random_programs import ends_the_process  # noqa: E402

# Like the test program, it shows ten failures of a file. A program with `fault` is accepted, and then the engine has an internal error.
SQLTEST = """#!{python}
import json, pathlib, sys
*more, path = sys.argv[1:]
paths = sorted(pathlib.Path(path).iterdir()) if pathlib.Path(path).is_dir() else [pathlib.Path(path)]
for path in paths:
    programs = [text.split("\\n----")[0] for text in path.read_text().split("program error Invalid\\n")[1:]]
    if more == ["--list"]:
        print("\\n".join(json.dumps({{"program": True, "sql": program}} | ({{"refused": "no"}} if "refused" in program else {{"core": []}})) for program in programs))
    else:
        print("\\n".join("expected an error of the kind Invalid, got Internal" if "fault" in program else "this has to fail, and it did not" for program in programs[:10]))
sys.exit(more != ["--list"])
"""


@pytest.mark.skipif(os.name == "nt", reason="needs a script that the system starts by its first line")
@pytest.mark.parametrize("wrong", [[], [0], [14], [29], [3, 14, 27, 28]])
def test_a_fault_behind_ordinary_failures(tmp_path, wrong):
    sqltest = tmp_path / "sqltest"
    sqltest.write_text(SQLTEST.format(python=sys.executable), encoding="utf-8")
    sqltest.chmod(0o755)
    programs = [f"{'fault' if at in wrong else 'refused' if at % 5 == 1 else 'fine'} {at}" for at in range(30)]
    assert ends_the_process(sqltest, tmp_path / "programs.test", programs, []) == [programs[at] for at in wrong]
