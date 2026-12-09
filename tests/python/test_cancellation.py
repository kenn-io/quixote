import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import threading

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime
import _quixote_test as support


@pytest.mark.parametrize("operation", ["collect", pytest.param("sink", marks=pytest.mark.skipif(
    not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component"))])
@pytest.mark.parametrize("settlement", ["batch", "eof", "error"])
def test_cancel_background_python_producer(tmp_path, operation, settlement):
    entered, settle, released = threading.Event(), threading.Event(), threading.Event()
    errors = []

    def pull():
        entered.set()
        assert settle.wait(5)
        if settlement == "error":
            raise ValueError("producer failed after cancellation")
        if settlement == "eof":
            return None
        return pa.record_batch({"x": [5]})

    class Producer:
        def __arrow_c_stream__(self, requested_schema=None):
            return support.stream(pa.schema([("x", pa.int64())]), pull, released.set)

    with make_runtime(cpu_threads=1, io_threads=1) as runtime:
        with qe.Session(runtime) as session, qe.Session(runtime) as other:
            query = session.from_arrow(Producer())

            def run():
                try:
                    if operation == "sink":
                        query.sink_parquet(tmp_path / "cancelled.parquet")
                    else:
                        query.collect()
                except BaseException as error:
                    errors.append(error)

            worker = threading.Thread(target=run)
            worker.start()
            try:
                assert entered.wait(5)
                session.cancel()
            finally:
                settle.set()
                worker.join(5)
            assert not worker.is_alive()
            assert len(errors) == 1 and isinstance(errors[0], qe.CancelledError)
            assert released.is_set()
            assert runtime.stats()["active_reserved_bytes"] == 0
            assert not list(tmp_path.iterdir())
            assert pa.table(other.from_arrow(pa.record_batch({"x": [7]})).collect()).to_pydict() == {"x": [7]}


@pytest.mark.skipif(sys.platform == "win32", reason="sends SIGINT and polls pipes with select(), which are POSIX-only")
@pytest.mark.parametrize("operation", ["collect", "next", pytest.param("sink", marks=pytest.mark.skipif(
    not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component"))])
@pytest.mark.parametrize("cancel_first", [False, True])
@pytest.mark.parametrize("contexts", [1, 4])
def test_sigint_while_python_producer_needs_gil(tmp_path, operation, cancel_first, contexts):
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [env.get("PYTHONPATH"), str(Path(support.__file__).parent)]))
    child = subprocess.Popen([sys.executable, str(Path(__file__).with_name("signal_child.py")), operation, str(int(cancel_first)), str(contexts), str(tmp_path / "cancelled.parquet")],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             text=True, env=env)
    try:
        assert select.select([child.stdout], [], [], 10)[0], "producer did not start"
        assert child.stdout.readline().strip() == "READY"
        if cancel_first:
            child.stdin.write("cancel\n")
            child.stdin.flush()
            assert select.select([child.stdout], [], [], 10)[0], "cancellation did not return"
            assert child.stdout.readline().strip() == "CANCEL_REQUESTED"
        child.send_signal(signal.SIGINT)
        # The child signal handler acknowledges delivery before we let the
        # accepted callback settle. No sleep guesses at when execution started.
        assert select.select([child.stdout], [], [], 10)[0], "signal was not polled"
        assert child.stdout.readline().strip() == "SIGNAL"
        out, err = child.communicate("settle\n", timeout=10)
        assert child.returncode == 0, err
        assert out.strip() == "CANCELLED_AND_RELEASED"
        assert "leaked" not in err
        assert not list(tmp_path.iterdir())
    finally:
        if child.poll() is None:
            child.kill()
            child.communicate()
