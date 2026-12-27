"""Real SIGINTs, one for each way to run a query. stdin says when the accepted callback may return."""
import itertools
import signal
import sys
import threading

import pyarrow as pa
import quixote as qe
from runtime_factory import make_runtime
import _quixote_test as support

empty = pa.record_batch({"x": pa.array([], pa.int64())})


def interrupted(signum, frame):
    print("SIGNAL", flush=True)
    raise KeyboardInterrupt


def interrupt(operation, cancel_first, contexts, path):
    settle, released, ready_sent = threading.Event(), threading.Event(), threading.Event()

    def pull():
        if ready_sent.is_set():
            # Stay open until cancellation unwinds; returning EOF here lets
            # write_parquet finish and publish if settlement beats Wait()'s Close().
            return empty
        ready_sent.set()
        print("READY", operation, cancel_first, contexts, flush=True)
        assert settle.wait(30)
        return pa.record_batch({"x": [5]})

    class Producer:
        def __arrow_c_stream__(self, requested_schema=None):
            return support.stream(pa.schema([("x", pa.int64())]), pull, released.set)

    def accept_settlement():
        if cancel_first:
            assert sys.stdin.readline().strip() == "cancel"
            session.cancel()
            print("CANCEL_REQUESTED", flush=True)
        assert sys.stdin.readline().strip() == "settle"
        settle.set()

    helper = threading.Thread(target=accept_settlement, daemon=True)
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        helper.start()
        query = session.from_arrow(Producer())
        stream = None
        try:
            if operation == "collect":
                query.collect(max_contexts=contexts)
            elif operation == "sink":
                query.write_parquet(path, max_contexts=contexts)
            else:
                stream = query.stream(max_contexts=contexts)
                next(stream)
        except KeyboardInterrupt:
            assert released.is_set()
            assert runtime.stats()["active_reserved_bytes"] == 0
        else:
            raise AssertionError("SIGINT did not reach the waiting Python caller")
        finally:
            if stream is not None:
                stream.close()
    helper.join(5)
    print("CANCELLED_AND_RELEASED", flush=True)


signal.signal(signal.SIGINT, interrupted)
for case in itertools.product(sys.argv[2:], (False, True), (1, 4)):
    interrupt(*case, sys.argv[1])
