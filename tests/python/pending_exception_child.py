"""Drop a query that owns a Python-backed producer while an exception is pending."""
import threading

import pyarrow as pa
import quixote as qe
from runtime_factory import make_runtime
import _quixote_test as support

released = threading.Event()


class Producer:
    def __arrow_c_stream__(self, requested_schema=None):
        return support.stream(pa.schema([("x", pa.int64())]), lambda: None, released.set)


def interrupt():
    raise KeyboardInterrupt


def unreachable(query, _):
    raise AssertionError("the second argument should have raised")


with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
    try:
        # The query exists only on the evaluation stack when interrupt() raises,
        # so the interpreter drops it while KeyboardInterrupt is pending. Ctrl-C
        # between a call returning and its result being stored does the same.
        unreachable(session.from_arrow(Producer()), interrupt())
    except KeyboardInterrupt:
        assert released.is_set()
        print("INTERRUPT_KEPT_AND_RELEASED", flush=True)
    else:
        raise AssertionError("KeyboardInterrupt was lost")
