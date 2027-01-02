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
