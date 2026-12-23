"""Leaked objects are reported to our tests, which check for the word "leaked", and not to users."""
import os
import subprocess
import sys

import pytest

PROGRAMS = {
    "leak on purpose": 'ctypes.pythonapi.Py_IncRef(ctypes.py_object(qe.col("x")))',
    # The generator refers to this module's variables, and the batch keeps the generator.
    "loop left early": """
def rows():
    for _ in range(6): yield batch
with qe.Runtime(cpu_threads=2, memory_limit="64 MiB") as runtime, qe.Session(runtime) as session:
    with session.from_arrow(pa.RecordBatchReader.from_batches(batch.schema, rows())).stream() as stream:
        for first in stream: break""",
}


@pytest.mark.parametrize("name", PROGRAMS)
@pytest.mark.parametrize("wanted", [True, False])
def test_leaks_are_reported_only_to_tests(name, wanted):
    env = {key: value for key, value in os.environ.items() if key != "QUIXOTE_TEST_LEAK_WARNINGS"}
    if wanted: env["QUIXOTE_TEST_LEAK_WARNINGS"] = os.environ["QUIXOTE_TEST_LEAK_WARNINGS"]
    program = 'import ctypes, pyarrow as pa, quixote as qe\nbatch = pa.record_batch({"x": [1]})\n' + PROGRAMS[name]
    child = subprocess.run([sys.executable, "-c", program], env=env, capture_output=True, text=True, timeout=30)
    assert (child.returncode, child.stdout) == (0, "")
    if wanted: assert "nanobind: leaked" in child.stderr
    else: assert child.stderr == ""
