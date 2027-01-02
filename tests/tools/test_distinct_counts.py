"""What scripts/release/distinct_counts.py says about the runs of two releases."""
import importlib.util
from pathlib import Path
import subprocess
import sys

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/release/distinct_counts.py"
spec = importlib.util.spec_from_file_location("distinct_counts", SCRIPT)
distinct_counts = importlib.util.module_from_spec(spec)
spec.loader.exec_module(distinct_counts)

REFUSED = distinct_counts.REFUSED


@pytest.mark.parametrize(("old", "new", "says"), [
    ([(100, 100, 7)], [(110, 110, 7)], ""),
    ([(100, 100, 7)], [(150, 150, 7)], "slower"),
    # More time alone can come from other work on the machine.
    ([(100, 100, 7)], [(150, 100, 7)], ""),
    ([(1, 1, 7)], [(2, 2, 7)], ""),
    # One good try is enough.
    ([(100, 100, 7), (100, 100, 7)], [(150, 150, 7), (90, 90, 7)], ""),
    # A wrong answer counts in any run, and also if the release is faster.
    ([(100, 100, 7), (100, 100, 7)], [(50, 50, 8), (50, 50, 7)], "WRONG"),
    ([(100, 100, 7)], [(50, 50, 7), (1, 1, REFUSED)], "REFUSED"),
    ([(100, 100, 7), (1, 1, REFUSED)], [(100, 100, 7), (1, 1, REFUSED)], ""),
    # How fast a release refuses says nothing.
    ([(1, 1, REFUSED)], [(100, 100, 7)], ""),
    ([(1, 1, REFUSED)], [(100, 100, REFUSED)], ""),
    ([(100, 100, 7), (1, 1, REFUSED)], [(110, 110, 7)], ""),
])
def test_what_is_wrong_with_a_release(old, new, says):
    assert distinct_counts.judge(old, new) == says


def test_an_unknown_group_is_an_error_before_anything_runs():
    result = subprocess.run([sys.executable, "-I", SCRIPT, "no-python", "no-python", "memroy"], capture_output=True, text=True)
    assert result.returncode == 1 and "memroy" in result.stderr and "memory" in result.stderr


def release(path: Path, runs: str) -> Path:
    """A program that answers each case as the worker of a release does, with the runs that this expression over the case gives."""
    path.write_text(f"#!{sys.executable}\nimport json, sys\nprint(json.dumps(sys.argv[1]), flush=True)\n"
                    f"for line in sys.stdin:\n    case = json.loads(line)\n    print(json.dumps(({runs}, 0)), flush=True)\n")
    path.chmod(0o755)
    return path


def test_a_case_that_only_waits_is_named_but_is_not_slower(tmp_path):
    old = release(tmp_path / "old", "[(100, 100, 7)]")
    new = release(tmp_path / "new", "[(500 if case[:4] == ['12', 20000, 'random', 4] else 90, 90, 7)]")
    result = subprocess.run([sys.executable, "-I", SCRIPT, old, new, "memory"], capture_output=True, text=True)
    assert result.returncode == 0 and result.stderr == "" and "\nslower" not in result.stdout
    worst = next(line for line in result.stdout.splitlines() if "by its time alone" in line)
    assert "5.00 times as long, 100 and 500 ms: 12 letters    20,000 different, random" in worst and " 4 threads" in worst


def test_a_slower_case_ends_with_an_error(tmp_path):
    old = release(tmp_path / "old", "[(100, 100, 7)]")
    new = release(tmp_path / "new", "[(500, 500, 7) if case[0] == 'number' else (90, 90, 7)]")
    result = subprocess.run([sys.executable, "-I", SCRIPT, old, new, "disk"], capture_output=True, text=True)
    slower = [line for line in result.stdout.splitlines() if line.startswith("slower")]
    assert result.returncode == 1 and len(slower) == 48 and all("number" in line and "and a directory" in line for line in slower)
