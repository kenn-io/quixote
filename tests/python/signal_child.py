"""Real SIGINT subprocess; stdin gates settlement of the accepted callback."""
import signal
import sys
import threading

import pyarrow as pa
import quixote as qe
from runtime_factory import make_runtime
import _quixote_test as support

settle, released, ready_sent = threading.Event(), threading.Event(), threading.Event()
empty = pa.record_batch({"x": pa.array([], pa.int64())})


def interrupted(signum, frame):
    print("SIGNAL", flush=True)
    raise KeyboardInterrupt


def pull():
    if ready_sent.is_set():
        # Stay open until cancellation unwinds; returning EOF here lets
        # sink_parquet finish and publish if settlement beats Wait()'s Close().
        return empty
    ready_sent.set()
    print("READY", flush=True)
    assert settle.wait(30)
    return pa.record_batch({"x": [5]})


class Producer:
    def __arrow_c_stream__(self, requested_schema=None):
        return support.stream(pa.schema([("x", pa.int64())]), pull, released.set)


def accept_settlement():
    if sys.argv[2] == "1":
        assert sys.stdin.readline().strip() == "cancel"
        session.cancel()
        print("CANCEL_REQUESTED", flush=True)
    assert sys.stdin.readline().strip() == "settle"
    settle.set()


signal.signal(signal.SIGINT, interrupted)
helper = threading.Thread(target=accept_settlement, daemon=True)
with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
    helper.start()
    query = session.from_arrow(Producer())
    stream = None
    try:
        if sys.argv[1] == "collect":
            query.collect(max_contexts=int(sys.argv[3]))
        elif sys.argv[1] == "sink":
            query.sink_parquet(sys.argv[4], max_contexts=int(sys.argv[3]))
        else:
            stream = query.stream(max_contexts=int(sys.argv[3]))
            next(stream)
    except KeyboardInterrupt:
        assert released.is_set()
        assert runtime.stats()["active_reserved_bytes"] == 0
        print("CANCELLED_AND_RELEASED", flush=True)
    else:
        raise AssertionError("SIGINT did not reach the waiting Python caller")
    finally:
        if stream is not None:
            stream.close()
helper.join(5)
