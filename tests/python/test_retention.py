from pathlib import Path
import subprocess
import sys


def test_retained_output_exceeds_both_limits():
    child = subprocess.run([sys.executable, str(Path(__file__).with_name("retention_child.py"))], text=True, capture_output=True, timeout=20)
    assert (child.returncode, child.stdout.split()) == (0, ["list", "pyarrow", "polars", "OK"]), child.stdout + child.stderr
    assert "leaked" not in child.stderr
