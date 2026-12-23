"""SQL that nests deeply runs or raises an error; it never overflows the stack of a thread."""
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize("api", ["session", "adbc"])
def test_deep_sql_on_a_small_stack(api):
    # 512 KiB is what macOS gives a thread that a program starts; Windows gives 1 MiB.
    if api == "adbc":
        pytest.importorskip("adbc_driver_manager.dbapi")
    child = subprocess.run([sys.executable, str(Path(__file__).with_name("stack_depth_child.py")), api, "512"],
                           capture_output=True, text=True)
    assert (child.returncode, child.stdout.strip()) == (0, "done"), child.stderr[-2000:]
