"""A run of the tests in several processes fails when a test fails and when a process does not end well."""
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

BAD = """
import atexit, os

def test_bad():
    if os.environ["END"] == "test fails": assert False
    if os.environ["END"] == "crash in a test": os.abort()
    if os.environ["END"] == "crash at the end": atexit.register(os.abort)
"""


@pytest.mark.parametrize("end, code, message", [
    ("good", 0, "3 passed"),
    ("test fails", 1, "1 failed, 2 passed"),
    ("crash in a test", 3, "crashed while running 'test_bad.py::test_bad'"),
    ("crash at the end", 3, "processes of this run ended with an error"),
])
def test_a_run_reports_how_its_processes_end(tmp_path, end, code, message):
    shutil.copy(Path(__file__).parents[1] / "conftest.py", tmp_path)
    (tmp_path / "test_bad.py").write_text(BAD)
    (tmp_path / "test_good.py").write_text("def test_one(): pass\ndef test_two(): pass\n")
    run = subprocess.run([sys.executable, "-m", "pytest", "-n", "2", "--dist", "loadfile", "--max-worker-restart", "0", "-p", "no:cacheprovider"],
                         cwd=tmp_path, env={**os.environ, "END": end}, capture_output=True, text=True)
    assert run.returncode == code, run.stdout + run.stderr
    assert message in run.stdout + run.stderr
