"""How programs end, and what a forked child inherits, while the engine's threads use Python objects."""
import os
import subprocess
import sys

import pytest

PRELUDE = '''
import atexit, itertools, os, signal, sys, threading

# Handlers from before the import run after Quixote's own.
after_exit = []
atexit.register(lambda: [handler() for handler in after_exit])
# So do these fork hooks, which wait for a lock like the one of logging. The last one runs first.
fork_lock, forking = threading.Lock(), threading.Event()
if hasattr(os, "fork"):
    for hook in (fork_lock.release, fork_lock.acquire, forking.set): os.register_at_fork(before=hook)

import pyarrow as pa
import quixote as qe

batch = pa.record_batch({"x": pa.array(range(1_000))})
runtime = qe.Runtime(cpu_executor=os.environ.get("QUIXOTE_TEST_CPU_EXECUTOR", "thread_pool"),
                     cpu_threads=2, io_threads=1, memory_limit="64 MiB")
session = qe.Session(runtime)

def reader(batches): return pa.RecordBatchReader.from_batches(batch.schema, batches)
def stream(batches): return session.from_arrow(reader(batches)).select((qe.col("x") + 1).alias("y")).stream()

class Blocked:
    """Returns some batches and then never again, like a reader that waits for the network."""
    def __init__(self, batches): self.left, self.inside = batches, threading.Event()
    def __iter__(self): return self
    def __next__(self):
        self.left -= 1
        if self.left >= 0: return batch
        self.inside.set()
        threading.Event().wait()

def in_daemon(function): threading.Thread(target=function, daemon=True).start()
'''

# Everything is released in order: Python reports no leak and no error.
CLEAN = {
    "query over a batch": 'query = qe.from_arrow(batch).filter(qe.col("x") < 512)',
    "query over a reader": 'query = qe.from_arrow(reader([batch] * 4)).filter(qe.col("x") < 512)',
    "stream": "open_stream = stream(itertools.repeat(batch)); first = next(open_stream)",
    "unread stream": "open_stream = stream(itertools.repeat(batch))",
    "stream in another library":
        "exported = pa.RecordBatchReader.from_stream(stream(itertools.repeat(batch))); first = exported.read_next_batch()",
}
# Threads still have objects, or are in a source that does not return. The program must end all the same.
BUSY = {
    "daemon thread streams": """
going = threading.Event()
def consume():
    for n, _ in enumerate(stream(itertools.repeat(batch))):
        if n == 5: going.set()
in_daemon(consume)
going.wait()""",
    "daemon thread collects": """
class Endless(Blocked):
    def __next__(self):
        self.left -= 1
        if self.left == 0: self.inside.set()
        return batch
source = Endless(5)
in_daemon(lambda: session.from_arrow(reader(source)).filter(qe.col("x") < 0).collect())
source.inside.wait()""",
    "blocked source in a daemon thread": """
source = Blocked(3)
in_daemon(lambda: session.from_arrow(reader(source)).filter(qe.col("x") < 0).collect())
source.inside.wait()""",
    "blocked source in the default session": """
source = Blocked(3)
in_daemon(lambda: qe.from_arrow(reader(source)).filter(qe.col("x") < 0).collect())
source.inside.wait()""",
    "blocked source of an open stream": """
source = Blocked(1)
open_stream = stream(source)
next(open_stream)
source.inside.wait()""",
    "blocked source that returns during the shutdown": """
class Late:
    # Python deletes the module's variables after it has begun to shut down.
    def __init__(self): self.go = threading.Event()
    def __del__(self): self.go.set()
late = Late()
class Returning(Blocked):
    def __init__(self, go): super().__init__(1); self.go = go
    def __next__(self):
        self.left -= 1
        if self.left < 0:
            self.inside.set()
            self.go.wait()
        return batch
source = Returning(late.go)
open_stream = stream(source)
next(open_stream)
source.inside.wait()""",
    "blocked source of a stream that a generator closes": """
source = Blocked(1)
def rows():
    with stream(source) as open_stream: yield from open_stream
generator = rows()
next(generator)
source.inside.wait()""",
    "blocked source of a stream in another library": """
source = Blocked(1)
exported = pa.RecordBatchReader.from_stream(stream(source))
exported.read_next_batch()
source.inside.wait()""",
    "blocked source next to a busy runtime": """
source = Blocked(1)
open_stream = stream(source)
next(open_stream)
source.inside.wait()
other = qe.Session(qe.Runtime(cpu_threads=2, io_threads=1, memory_limit="64 MiB"))
going = threading.Event()
def consume():
    for n, _ in enumerate(other.from_arrow(reader(itertools.repeat(batch))).stream()):
        if n == 5: going.set()
in_daemon(consume)
going.wait()""",
    "daemon threads start new queries": """
going = threading.Event()
def consume():
    for n in itertools.count():
        try:
            for _ in stream([batch] * 4): pass
        except Exception: pass
        if n == 5: going.set()
in_daemon(consume); in_daemon(consume)
going.wait()""",
    # IDLE does this before it ends.
    "exit handlers are deleted": """
assert qe.from_arrow(reader([batch] * 3)).collect().num_rows == 3 * batch.num_rows
atexit._clear()""",
}


def run(program):
    return subprocess.run([sys.executable, "-W", "ignore", "-c", PRELUDE + program + '\nprint("END", flush=True)\n'],
                          capture_output=True, text=True, timeout=30)


@pytest.mark.parametrize("name", CLEAN)
def test_program_ends_in_order(name):
    child = run(CLEAN[name])
    assert (child.returncode, child.stdout, child.stderr) == (0, "END\n", "")


@pytest.mark.parametrize("name", BUSY)
def test_program_ends_while_threads_are_busy(name):
    child = run(BUSY[name])
    assert (child.returncode, child.stdout) == (0, "END\n"), child.stderr


def test_exit_handlers_can_still_run_queries():
    child = run("""
def later():
    table = pa.table(session.from_arrow(reader([batch] * 3)).select((qe.col("x") + 1).alias("y")).collect())
    assert table.num_rows == 3 * batch.num_rows
    assert qe.sql("SELECT 1 AS a").to_arrow().to_pydict() == {"a": [1]}
    global left_open
    left_open = stream([batch] * 100)
    next(left_open)
    print("LATER", flush=True)
after_exit.append(later)
open_stream = stream(itertools.repeat(batch))
next(open_stream)""")
    assert (child.returncode, child.stdout, child.stderr) == (0, "END\nLATER\n", "")


def test_exit_handlers_do_not_wait_for_a_blocked_source():
    # A worker never comes back, so whatever would wait for it fails or leaves things where they are.
    child = run("""
source = Blocked(1)
open_stream = stream(source)
next(open_stream)
source.inside.wait()
exported = pa.RecordBatchReader.from_stream(stream([batch] * 100))
dropped = stream([batch] * 100)
def later():
    global dropped
    for wait in (lambda: next(open_stream), lambda: next(open_stream), exported.read_next_batch, lambda: session.sql("SELECT 1 AS a").collect(),
                 lambda: session.execute("SELECT 1 AS a"), lambda: next(session.sql("SELECT 1 AS a").stream())):
        try: wait()
        except (qe.CancelledError, OSError) as error: print(type(error).__name__, flush=True)
    exported.close()
    open_stream.close()
    del dropped
    session.close()
    runtime.close()
    print("CLOSED", flush=True)
after_exit.append(later)""")
    errors = ["CancelledError", "CancelledError", "OSError", "CancelledError", "CancelledError", "CancelledError"]
    assert (child.returncode, child.stdout.split()) == (0, ["END", *errors, "CLOSED"]), child.stderr


def test_ordinary_threads_of_exit_handlers_can_run_queries():
    child = run("""
def work(): print("ROWS", qe.from_arrow(reader([batch] * 3)).collect().num_rows, flush=True)
def later():
    thread = threading.Thread(target=work, daemon=False)
    thread.start()
    thread.join()
after_exit.append(later)""")
    assert (child.returncode, child.stdout, child.stderr) == (0, "END\nROWS 3000\n", "")


def test_ordinary_threads_finish_their_queries():
    # Python joins these threads before it runs the exit handlers, so nothing is cancelled under them.
    child = run("""
open_stream = stream([batch] * 100)
first = next(open_stream)
def work():
    threading.main_thread().join()  # The script has ended.
    rows = first.num_rows + sum(b.num_rows for b in open_stream)
    print("ROWS", rows + qe.from_arrow(reader([batch] * 3)).collect().num_rows, flush=True)
threading.Thread(target=work).start()""")
    assert (child.returncode, child.stdout, child.stderr) == (0, "END\nROWS 103000\n", "")


def test_daemon_thread_ends_silently_when_the_program_does():
    # A traceback could stop half-way, with stderr locked, and Python would then abort.
    child = run("""
going = threading.Event()
def consume():
    try:
        for n, _ in enumerate(stream(itertools.repeat(batch))):
            if n == 5: going.set()
    except BaseException as error:
        print(type(error).__name__, flush=True)
        raise
thread = threading.Thread(target=consume, daemon=True)
thread.start()
after_exit.append(thread.join)
going.wait()""")
    assert (child.returncode, child.stdout, child.stderr) == (0, "END\nSystemExit\n", "")


def test_query_during_shutdown_fails_instead_of_waiting():
    # Python deletes the module's variables after it has begun to shut down. No worker can read the source any more.
    child = run("""
class Late:
    def __init__(self): self.source, self.session, self.write = reader([batch] * 3), session, os.write
    def __del__(self):
        try: self.session.from_arrow(self.source).collect()
        except Exception as error: self.write(1, str(error).encode())
late = Late()""")
    assert child.returncode == 0, child.stderr
    assert child.stdout == "END\nPython is shutting down"


FORKS = {
    # This thread does not give the GIL away on its own, so a worker waits for it when the process forks.
    "worker waits for the GIL": """
sys.setswitchinterval(1000)
for _ in range(10):
    open_stream = stream(itertools.repeat(batch))
    next(open_stream)
    for _ in range(100_000): pass
    ends(os.fork())
    open_stream.close()""",
    "worker is in a blocked source": """
source = Blocked(1)
open_stream = stream(source)
next(open_stream)
source.inside.wait()
ends(os.fork())""",
    # The child deletes the objects of the threads that it does not have.
    "another thread has a stream": """
going = threading.Event()
def consume():
    open_stream = stream(itertools.repeat(batch))
    next(open_stream)
    going.set()
    threading.Event().wait()
in_daemon(consume)
going.wait()
for _ in range(3): ends(os.fork())""",
    "fork hook of another library waits for the engine": """
held = threading.Event()
def other():
    with fork_lock:
        held.set()
        forking.wait()
        assert session.from_arrow(reader([batch] * 3)).collect().num_rows == 3 * batch.num_rows
thread = threading.Thread(target=other)
thread.start()
held.wait()
ends(os.fork())
thread.join()""",
    # One of them can hold the lock that a statement needs first, and the child does not have that thread.
    "other threads cancel": """
def cancel():
    while True: session.cancel()
for _ in range(3): in_daemon(cancel)
for _ in range(20):
    child = os.fork()
    if child == 0:
        signal.alarm(20)
        try: session.sql("SELECT 1")
        except ValueError as error: os._exit(0 if "after fork" in str(error) else 2)
        os._exit(3)
    assert os.waitpid(child, 0)[1] == 0""",
    "source forks": """
class Forking(Blocked):
    def __next__(self):
        child = os.fork()
        if child == 0: os._exit(0)
        assert os.waitpid(child, 0)[1] == 0
        self.left -= 1
        if self.left < 0: raise StopIteration
        return batch
assert sum(b.num_rows for b in stream(Forking(3))) == 3 * batch.num_rows""",
}
ENDS = """
def ends(child):
    if child == 0:
        signal.alarm(20)  # Ends a child that waits for a thread it does not have.
        sys.exit(0)
    assert os.waitpid(child, 0)[1] == 0
"""


# Not a skipped test elsewhere: the checks of the wheels know every skip by its name.
if hasattr(os, "fork"):
    @pytest.mark.parametrize("name", FORKS)
    def test_forked_child_ends(name):
        child = run(ENDS + FORKS[name])
        assert (child.returncode, child.stdout) == (0, "END\n"), child.stderr
