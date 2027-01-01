"""A program can have the ADBC driver of another build in it, such as one from a driver registry, and then import quixote. Each
keeps to its own engine, whichever comes first."""
import os
from pathlib import Path
import subprocess
import sys

import pytest

CHILD = """
import sys
from adbc_driver_manager import dbapi

def driver(path):
    with dbapi.connect(driver=path, entrypoint="AdbcDriverInit", autocommit=True) as connection, connection.cursor() as cursor:
        cursor.execute("SELECT count(*) AS n, sum(i) AS s FROM range(1000) t(i) WHERE i % 3 = 0")
        rows = cursor.fetchall()
        try: cursor.execute("SELECT x FROM nowhere")
        except dbapi.Error as error: assert "nowhere" in str(error)
        else: raise AssertionError("no error")
    return rows

def module():
    import quixote as qe
    try: qe.sql("SELECT x FROM nowhere")
    except ValueError as error: assert "nowhere" in str(error)
    else: raise AssertionError("no error")
    return qe.sql("SELECT count(*) AS n, sum(i) AS s FROM range(1000) t(i) WHERE i % 3 = 0").collect().rows()

other = lambda: driver(sys.argv[2])
steps = [other, module] if sys.argv[1] == "driver first" else [module, other]
for step in steps * 2:
    assert step() == [(334, 166833)]
import quixote.adbc
assert driver(str(quixote.adbc.driver_path())) == [(334, 166833)]
"""


@pytest.mark.parametrize("order", ["driver first", "module first"])
def test_the_driver_of_another_build_in_the_same_process(order):
    name = {"win32": "quixote_adbc.dll", "darwin": "libquixote_adbc.dylib"}.get(sys.platform, "libquixote_adbc.so")
    path = Path(os.environ.get("QUIXOTE_TEST_EXTENSION_DIR", Path(__file__).resolve().parents[2] / "build" / "dev")) / name
    if not path.exists():
        pytest.skip("requires the driver of the C++ library")
    subprocess.run([sys.executable, "-c", CHILD, order, str(path)], check=True, timeout=60)
