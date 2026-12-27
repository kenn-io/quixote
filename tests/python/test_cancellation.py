import itertools
import os
from pathlib import Path
import queue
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
                        query.write_parquet(tmp_path / "cancelled.parquet")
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


@pytest.mark.skipif(sys.platform == "win32", reason="sends SIGINT, which is POSIX-only")
def test_sigint_while_python_producer_needs_gil(tmp_path, capfd):
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [env.get("PYTHONPATH"), str(Path(support.__file__).parent)]))
    operations = ["collect", "next"] + ["sink"] * bool(os.environ.get("QUIXOTE_TEST_PARQUET"))
    # Its errors go where those of this test go, so a failure shows them.
    child = subprocess.Popen([sys.executable, str(Path(__file__).with_name("signal_child.py")), str(tmp_path / "cancelled.parquet"), *operations],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
    lines, printed = queue.Queue(), []

    def read():
        for line in child.stdout:
            lines.put(line.strip())
        lines.put("END")

    def expect(line):
        try:
            printed.append(lines.get(timeout=10))
        except queue.Empty:
            pytest.fail(f"no {line} after {printed}")
        assert printed[-1] == line, printed

    def tell(line):
        child.stdin.write(line + "\n")
        child.stdin.flush()

    reader = threading.Thread(target=read)
    reader.start()
    try:
        for operation, cancel_first, contexts in itertools.product(operations, (False, True), (1, 4)):
            expect(f"READY {operation} {cancel_first} {contexts}")
            if cancel_first:
                tell("cancel")
                expect("CANCEL_REQUESTED")
            child.send_signal(signal.SIGINT)
            # The child signal handler acknowledges delivery before we let the
            # accepted callback settle. No sleep guesses at when execution started.
            expect("SIGNAL")
            tell("settle")
            expect("CANCELLED_AND_RELEASED")
            assert not list(tmp_path.iterdir())
        expect("END")
        assert child.wait(10) == 0
        assert "leaked" not in capfd.readouterr().err
    finally:
        child.kill()
        child.wait()
        reader.join()
        child.stdin.close()
        child.stdout.close()
