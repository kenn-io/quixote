"""How programs end, and what a forked child inherits, while the engine's threads use Python objects.

Each test starts one program, which has several situations in it. It prints the name of each before the next one begins.
"""
import os
import subprocess
import sys

PRELUDE = '''
import atexit, ctypes, itertools, os, signal, sys, threading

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

executor = os.environ.get("QUIXOTE_TEST_CPU_EXECUTOR", "thread_pool")
# A source that does not return holds the only thread that reads. So each part of a program has a session and a runtime of its own.
def new_runtime():
    return qe.Runtime(cpu_executor=executor, cpu_threads=2, io_threads=1, memory_limit="64 MiB")
def new_session(): return qe.Session(new_runtime())
def reader(batches): return pa.RecordBatchReader.from_batches(batch.schema, batches)
def stream(batches, session=None):
    return (session or new_session()).from_arrow(reader(batches)).select((qe.col("x") + 1).alias("y")).stream()
def endless(session=None): return stream(itertools.repeat(batch), session)

class Blocked:
    """Returns some batches and then never again, like a reader that waits for the network."""
    def __init__(self, batches): self.left, self.inside = batches, threading.Event()
    def __iter__(self): return self
    def __next__(self):
        self.left -= 1
        if self.left >= 0: return batch
        self.inside.set()
        threading.Event().wait()

def in_daemon(function):
    thread = threading.Thread(target=function, daemon=True)
    thread.start()
    return thread

def ends(child):
    if child == 0:
        signal.alarm(20)  # Ends a child that waits for a thread it does not have.
        # oneTBB itself does so where its library ends: for a lock that a worker held when the process forked. So the child leaves right before
        # the libraries end. By then Python has run all exit handlers and deleted all objects. `_exit` gets the exit code from `on_exit`.
        libc = ctypes.CDLL(None)
        if executor == "tbb" and hasattr(libc, "on_exit"): assert libc.on_exit(libc._exit, None) == 0
        sys.exit(0)
    assert os.waitpid(child, 0)[1] == 0
'''


def run(program):
    """The exit code, the printed lines and the errors. The lines tell how far a program came that did not end."""
    try:
        child = subprocess.run([sys.executable, "-W", "ignore", "-c", PRELUDE + program + '\nprint("END", flush=True)\n'],
                               capture_output=True, text=True, timeout=30)
    except subprocess.TimeoutExpired as late:
        printed, errors = (text.decode() if isinstance(text, bytes) else text or "" for text in (late.stdout, late.stderr))
        return "did not end", printed.splitlines(), errors
    return child.returncode, child.stdout.splitlines(), child.stderr


def test_program_ends_in_order():
    # Everything is released in order: Python reports no leak and no error.
    assert run("""
batch_query = qe.from_arrow(batch).filter(qe.col("x") < 512)
reader_query = qe.from_arrow(reader([batch] * 4)).filter(qe.col("x") < 512)
begun = endless()
first = next(begun)
unread = endless()
exported = pa.RecordBatchReader.from_stream(endless())
first_exported = exported.read_next_batch()

# Python deletes the module's variables after it has begun to shut down. No worker can read the source any more, so the
# query fails and does not wait.
class Late:
    def __init__(self): self.source, self.session, self.write = reader([batch] * 3), new_session(), os.write
    def __del__(self):
        try: self.session.from_arrow(self.source).collect()
        except Exception as error: self.write(1, str(error).encode())
late = Late()""") == (0, ["END", "Python is shutting down"], "")


def test_program_ends_while_threads_are_busy():
    code, printed, errors = run("""
going = [threading.Event() for _ in range(4)]
def streams():
    for n, _ in enumerate(endless()):
        if n == 5: going[0].set()
def collects():
    def batches():
        for n in itertools.count():
            if n == 5: going[1].set()
            yield batch
    new_session().from_arrow(reader(batches())).filter(qe.col("x") < 0).collect()
shared = new_session()
def starts_queries(event):
    for n in itertools.count():
        try:
            for _ in stream([batch] * 4, shared): pass
        except Exception: pass
        if n == 5: event.set()
in_daemon(streams)
in_daemon(collects)
in_daemon(lambda: starts_queries(going[2]))
in_daemon(lambda: starts_queries(going[3]))
for event in going: event.wait()""")
    assert (code, printed) == (0, ["END"]), errors


def test_program_ends_without_the_exit_handlers():
    # IDLE does this before it ends.
    code, printed, errors = run("""
assert qe.from_arrow(reader([batch] * 3)).collect().num_rows == 3 * batch.num_rows
atexit._clear()""")
    assert (code, printed) == (0, ["END"]), errors


def test_program_ends_while_sources_do_not_return():
    # The program waits one second for all of them together. Whatever would wait for one after that fails, or leaves
    # things where they are.
    code, printed, errors = run("""
def blocked_stream(source=None, session=None):
    source = source or Blocked(1)
    opened = stream(source, session)
    next(opened)
    source.inside.wait()
    return opened

for each in new_session(), qe.default_session():
    source = Blocked(3)
    in_daemon(lambda each=each, source=source: each.from_arrow(reader(source)).filter(qe.col("x") < 0).collect())
    source.inside.wait()
print("COLLECT", flush=True)

runtime = new_runtime()
session = qe.Session(runtime)
open_stream = blocked_stream(session=session)
print("STREAM", flush=True)

# This one returns during the shutdown.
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
returning = blocked_stream(Returning(late.go))
print("RETURNING", flush=True)

in_generator = Blocked(1)
def rows():
    with stream(in_generator) as opened: yield from opened
generator = rows()
next(generator)
in_generator.inside.wait()
print("GENERATOR", flush=True)

in_library = Blocked(1)
library = pa.RecordBatchReader.from_stream(stream(in_library))
library.read_next_batch()
in_library.inside.wait()
print("LIBRARY", flush=True)

going = threading.Event()
def consume():
    for n, _ in enumerate(endless()):
        if n == 5: going.set()
in_daemon(consume)
going.wait()
print("BUSY", flush=True)

if hasattr(os, "fork"):
    ends(os.fork())
print("FORK", flush=True)

# The exit handler uses the runtime of the open stream above.
exported = pa.RecordBatchReader.from_stream(stream([batch] * 100, session))
dropped = stream([batch] * 100, session)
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
    waits = ["CancelledError", "CancelledError", "OSError", "CancelledError", "CancelledError", "CancelledError"]
    assert (code, printed) == (0, ["COLLECT", "STREAM", "RETURNING", "GENERATOR", "LIBRARY", "BUSY", "FORK", "END", *waits, "CLOSED"]), errors


def test_threads_and_exit_handlers_finish_their_queries():
    # Python joins ordinary threads before it runs the exit handlers, so nothing is cancelled under them. The query of a
    # daemon thread is. That one ends without a traceback, which could stop half-way with stderr locked, and Python would
    # then abort.
    assert run("""
rest = stream([batch] * 100)
first = next(rest)
def work():
    threading.main_thread().join()  # The script has ended.
    print("THREAD", first.num_rows + sum(b.num_rows for b in rest) + qe.from_arrow(reader([batch] * 3)).collect().num_rows, flush=True)
threading.Thread(target=work).start()

going = threading.Event()
def consume():
    try:
        for n, _ in enumerate(endless()):
            if n == 5: going.set()
    except BaseException as error:
        print(type(error).__name__, flush=True)
        raise
after_exit.append(in_daemon(consume).join)
going.wait()

session = new_session()
open_stream = endless(session)
next(open_stream)
def later():
    table = pa.table(session.from_arrow(reader([batch] * 3)).select((qe.col("x") + 1).alias("y")).collect())
    assert table.num_rows == 3 * batch.num_rows
    assert qe.sql("SELECT 1 AS a").to_arrow().to_pydict() == {"a": [1]}
    thread = threading.Thread(target=lambda: print("HANDLER", qe.from_arrow(reader([batch] * 3)).collect().num_rows, flush=True), daemon=False)
    thread.start()
    thread.join()
    global left_open
    left_open = stream([batch] * 100, session)
    next(left_open)
    print("LATER", flush=True)
after_exit.append(later)""") == (0, ["END", "THREAD 103000", "SystemExit", "HANDLER 3000", "LATER"], "")


# Not a skipped test elsewhere: the checks of the wheels know every skip by its name.
if hasattr(os, "fork"):
    def test_forked_children_end():
        code, printed, errors = run("""
# The source forks.
class Forking(Blocked):
    def __next__(self):
        child = os.fork()
        if child == 0: os._exit(0)
        assert os.waitpid(child, 0)[1] == 0
        self.left -= 1
        if self.left < 0: raise StopIteration
        return batch
assert sum(b.num_rows for b in stream(Forking(3))) == 3 * batch.num_rows
print("SOURCE", flush=True)

# This thread does not give the GIL away on its own, so a worker waits for it when the process forks.
interval = sys.getswitchinterval()
sys.setswitchinterval(1000)
for _ in range(10):
    open_stream = endless()
    next(open_stream)
    for _ in range(100_000): pass
    ends(os.fork())
    open_stream.close()
sys.setswitchinterval(interval)
print("GIL", flush=True)

# The fork hook of another library waits for the engine.
held = threading.Event()
def other():
    with fork_lock:
        held.set()
        forking.wait()
        assert new_session().from_arrow(reader([batch] * 3)).collect().num_rows == 3 * batch.num_rows
forking.clear()
thread = threading.Thread(target=other)
thread.start()
held.wait()
ends(os.fork())
thread.join()
print("HOOK", flush=True)

# The child deletes the objects of the threads that it does not have.
going = threading.Event()
def consume():
    open_stream = endless()
    next(open_stream)
    going.set()
    threading.Event().wait()
in_daemon(consume)
going.wait()
for _ in range(3): ends(os.fork())
print("STREAM", flush=True)

# One of these can hold the lock that a statement needs first, and the child does not have that thread.
session = new_session()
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
    assert os.waitpid(child, 0)[1] == 0
print("CANCEL", flush=True)""")
        assert (code, printed) == (0, ["SOURCE", "GIL", "HOOK", "STREAM", "CANCEL", "END"]), errors
