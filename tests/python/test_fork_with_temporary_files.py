"""A process forks while one of its queries has temporary files, and the child lets go of everything that it has inherited."""
import os
import subprocess
import sys

import pytest

PROGRAM = """
import gc, multiprocessing, os, resource, sys
import quixote as qe

# A grouping that goes to disk has sixteen files or more. So most of them are parts of a single one with this limit.
resource.setrlimit(resource.RLIMIT_NOFILE, (48, resource.getrlimit(resource.RLIMIT_NOFILE)[1]))


def child():
    global batches, stream, query, session, runtime
    del batches, stream, query, session, runtime
    gc.collect()


with qe.Runtime(cpu_threads=2, memory_limit="256 MiB", spill_directory=sys.argv[1]) as runtime, qe.Session(runtime, query_memory_limit="6 MiB") as session:
    query = session.sql("SELECT range * 7919 % 300007 AS g, count(*) AS n, max('text ' || range) AS t FROM range(600000) GROUP BY g")
    stream = query.stream()
    batches = iter(stream)
    rows = next(batches).num_rows
    assert runtime.stats()["spilled_bytes"] > 0, "nothing is on disk"
    process = multiprocessing.get_context("fork").Process(target=child)
    process.start()
    process.join(30)
    assert process.exitcode == 0, process.exitcode
    assert runtime.stats()["spilled_bytes"] > 0, "nothing was left to read"
    for batch in batches:
        rows += batch.num_rows
    assert rows == 300007, rows
"""


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires POSIX fork")
def test_a_child_changes_no_temporary_file_of_its_parent(tmp_path):
    done = subprocess.run([sys.executable, "-W", "ignore", "-c", PROGRAM, os.path.realpath(tmp_path)], capture_output=True, text=True, timeout=60, check=False)
    assert done.returncode == 0, done.stderr
