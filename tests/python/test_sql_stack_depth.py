"""SQL that nests deeply runs or raises an error; it never overflows the stack of a thread."""
import importlib.util
import subprocess
import sys
from pathlib import Path


def test_deep_sql_on_a_small_stack():
    child = subprocess.run([sys.executable, str(Path(__file__).with_name("stack_depth_child.py"))], capture_output=True, text=True)
    apis = ["session"] + ["adbc"] * bool(importlib.util.find_spec("adbc_driver_manager"))
    assert (child.returncode, child.stdout.split()) == (0, [*apis, "done"]), child.stderr[-2000:]
