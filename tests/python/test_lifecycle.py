import gc
import os
from pathlib import Path
import queue
import subprocess
import sys
import threading

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime
import _quixote_test as support

MiB = 1024**2


class Producer:
    """A real C stream whose foreign callbacks need Python's GIL."""
    def __init__(self, pull):
        self.pull = pull
        self.calls = 0
        self.releases = 0
        self.released = threading.Event()

    def _next(self):
        self.calls += 1
        return self.pull()

    def _release(self):
        self.releases += 1
        self.released.set()

    def __arrow_c_stream__(self, requested_schema=None):
        return support.stream(pa.schema([("x", pa.int64())]), self._next, self._release)


@pytest.mark.parametrize("io_threads", [1, 2])
def test_nested_collect_rejects_without_starting_the_child(io_threads):
    with make_runtime(cpu_threads=1, io_threads=io_threads) as runtime:
        with qe.Session(runtime) as session, qe.Session(runtime) as other:
            child_batches = iter([pa.record_batch({"x": [7]})])
            child = Producer(lambda: next(child_batches, None))
            query = other.from_arrow(child)
            parent_batches = iter([pa.record_batch({"x": [11]})])

            def pull():
                batch = next(parent_batches, None)
                if batch is not None:
                    with pytest.raises(ValueError, match="external thread"):
                        query.collect()
                    assert child.calls == 0
                return batch

            parent = Producer(pull)
            assert pa.table(session.from_arrow(parent).collect()).to_pydict() == {"x": [11]}
            assert child.calls == 0
            assert runtime.stats()["active_reserved_bytes"] == 0
            assert pa.table(query.collect()).to_pydict() == {"x": [7]}
            assert child.calls == 2
            assert parent.releases == child.releases == 1
            assert runtime.stats()["working_live_bytes"] == 0
            assert runtime.stats()["active_reserved_bytes"] == 0


def test_held_result_fails_immediately_then_release_on_other_thread_allows_retry():
    with make_runtime(memory_limit=MiB) as runtime, qe.Session(runtime, query_memory_limit=768 * 1024) as session:
        query = session.from_arrow(pa.record_batch({"x": range(65536)})).select((qe.col("x") + 1).alias("x"))
        owners = queue.Queue()
        owners.put(query.collect())
        owned, release = threading.Event(), threading.Event()

        def consumer():
            result = owners.get()
            owned.set()
            assert release.wait(5)
            assert pa.table(result)["x"].to_pylist() == list(range(1, 65537))
            del result

        thread = threading.Thread(target=consumer)
        thread.start()
        try:
            assert owned.wait(5)
            held = runtime.stats()["held_bytes"]
            assert held > MiB - 768 * 1024
            with pytest.raises(qe.ResourceLimitError) as failure:
                query.collect()
            for item in [f"Q={768 * 1024}", f"H={held}", f"R={MiB}"]:
                assert item in str(failure.value)
            assert runtime.stats()["active_reserved_bytes"] == 0
        finally:
            release.set()
            thread.join(5)
        assert not thread.is_alive()
        assert runtime.stats()["held_bytes"] == 0
        result = query.collect()
        assert pa.table(result)["x"].to_pylist() == list(range(1, 65537))


def test_smaller_budget_passes_queued_query_without_consuming_its_source():
    entered, settle = threading.Event(), threading.Event()

    def blocked_pull():
        entered.set()
        assert settle.wait(5)
        return None

    active_source = Producer(blocked_pull)
    batches = iter([pa.record_batch({"x": [17]})])
    queued_source = Producer(lambda: next(batches, None))
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit=4 * MiB) as runtime:
        with qe.Session(runtime, query_memory_limit=3 * MiB) as session:
            active = session.from_arrow(active_source).stream()
            queued = None
            try:
                assert entered.wait(5)
                queued = session.from_arrow(queued_source).stream(memory_limit=2 * MiB)
                assert runtime.stats()["active_reserved_bytes"] == 3 * MiB
                assert queued_source.calls == 0
                # It uses the same CPU pool, but neither the occupied I/O slot
                # nor the oldest non-fitting reservation prevents this query.
                small = session.from_arrow(pa.record_batch({"x": [3]})).collect(memory_limit=512 * 1024)
                assert pa.table(small).to_pydict() == {"x": [3]}
                assert queued_source.calls == 0
                del small
                settle.set()
                active.close()
                assert pa.record_batch(next(queued)).to_pydict() == {"x": [17]}
                assert list(queued) == []
                assert queued_source.releases == 1
            finally:
                settle.set()
                active.close()
                if queued is not None:
                    queued.close()
            assert runtime.stats()["active_reserved_bytes"] == 0


def test_stream_handoff_rejects_now_infeasible_queued_query_and_preserves_retry():
    entered, settle = threading.Event(), threading.Event()
    batches = iter([pa.record_batch({"x": range(32768)})])

    def pull():
        entered.set()
        assert settle.wait(5)
        return next(batches, None)

    source = Producer(pull)
    waiting_batches = iter([pa.record_batch({"x": [23]})])
    waiting_source = Producer(lambda: next(waiting_batches, None))
    with make_runtime(cpu_threads=1, io_threads=1, memory_limit=4 * MiB) as runtime:
        with qe.Session(runtime, query_memory_limit=3 * MiB) as session:
            active = session.from_arrow(source).select((qe.col("x") + 1).alias("x")).stream()
            queued = None
            try:
                assert entered.wait(5)
                waiting_query = session.from_arrow(waiting_source)
                queued = waiting_query.stream(memory_limit=4 * MiB)
                assert runtime.stats()["active_reserved_bytes"] == 3 * MiB
                assert waiting_source.calls == 0
                settle.set()
                held = next(active)
                with pytest.raises(qe.ResourceLimitError) as failure:
                    next(queued)
                assert "caller-held results" in str(failure.value)
                assert f"Q={4 * MiB}" in str(failure.value)
                assert waiting_source.calls == 0 and waiting_source.releases == 0
                values = pa.record_batch(held)[0].to_pylist()
                assert values and values == list(range(1, len(values) + 1))
                active.close()
                del held
                assert runtime.stats()["held_bytes"] == 0
                assert pa.table(waiting_query.collect(memory_limit=4 * MiB)).to_pydict() == {"x": [23]}
                assert waiting_source.releases == 1
            finally:
                settle.set()
                active.close()
                if queued is not None:
                    queued.close()
            assert runtime.stats()["active_reserved_bytes"] == 0


def test_aliases_and_slices_keep_one_payload_until_final_release():
    runtime = make_runtime(memory_limit=4 * MiB)
    session = qe.Session(runtime, query_memory_limit=MiB)
    original = session.from_arrow(pa.record_batch({"x": range(32768)})).select((qe.col("x") + 1).alias("x")).collect()
    before = runtime.stats()["held_bytes"]
    aliased = session.from_arrow(original).select(qe.col("x").alias("a"), qe.col("x").alias("b")).collect()
    # Additional descriptors are charged, but a second payload is not.
    assert 0 <= runtime.stats()["held_bytes"] - before < 4096
    arrow = pa.table(aliased)
    assert arrow["a"].chunk(0).buffers()[1].address == arrow["b"].chunk(0).buffers()[1].address
    payload = arrow["a"].chunk(0).buffers()[1].size
    first = arrow["a"].chunk(0).slice(10, 2)
    last = arrow["b"].chunk(0).slice(20, 2)
    del original, aliased, arrow
    session.close()
    runtime.close()
    retained = runtime.stats()["held_bytes"]
    assert payload and retained >= payload
    assert first.to_pylist() == [11, 12]
    assert last.to_pylist() == [21, 22]
    del first
    gc.collect()
    assert runtime.stats()["held_bytes"] == retained
    del last
    gc.collect()
    assert runtime.stats()["held_bytes"] == 0


def test_failure_after_delivered_batches_keeps_values_and_first_python_error():
    class InputFailure(Exception):
        pass

    error = InputFailure("failed on third pull")
    batches = iter([pa.record_batch({"x": [1, None]}), pa.record_batch({"x": [7, 9]})])

    def pull():
        batch = next(batches, None)
        if batch is None:
            raise error
        return batch

    source = Producer(pull)
    runtime = make_runtime()
    session = qe.Session(runtime)
    stream = session.from_arrow(source).select((qe.col("x") + 1).alias("x")).stream()
    first, second = next(stream), next(stream)
    with pytest.raises(InputFailure) as failure:
        next(stream)
    assert failure.value is error
    session.cancel()
    stream.close()
    assert source.calls == 3 and source.releases == 1
    session.close()
    runtime.close()
    assert pa.record_batch(first).to_pydict() == {"x": [2, None]}
    assert pa.record_batch(second).to_pydict() == {"x": [8, 10]}
    del first, second
    gc.collect()
    assert runtime.stats()["held_bytes"] == 0


def test_early_close_drains_python_callback_and_retains_delivered_batch():
    entered, settle, closed = threading.Event(), threading.Event(), threading.Event()
    pulls = iter([pa.record_batch({"x": [1, None]}), pa.record_batch({"x": [7, 9]})])
    calls = 0

    def pull():
        nonlocal calls
        calls += 1
        if calls == 2:
            entered.set()
            assert settle.wait(5)
        return next(pulls, None)

    source = Producer(pull)
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        stream = session.from_arrow(source).select((qe.col("x") + 1).alias("x")).stream()
        retained = next(stream)
        assert entered.wait(5)
        errors = []

        def close():
            try:
                stream.close()
            except BaseException as error:
                errors.append(error)
            finally:
                closed.set()

        thread = threading.Thread(target=close)
        thread.start()
        try:
            session.cancel()
            assert not closed.is_set()
            assert source.releases == 0
        finally:
            settle.set()
            thread.join(5)
        assert closed.is_set() and not errors
        assert source.calls == 2 and source.releases == 1
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert runtime.stats()["working_live_bytes"] == 0
    assert pa.record_batch(retained).to_pydict() == {"x": [2, None]}
    del retained
    gc.collect()
    assert runtime.stats()["held_bytes"] == 0


def test_producer_released_under_pending_exception_keeps_the_exception():
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [env.get("PYTHONPATH"), str(Path(support.__file__).parent)]))
    child = subprocess.run([sys.executable, str(Path(__file__).with_name("pending_exception_child.py"))],
                           text=True, capture_output=True, timeout=30, env=env)
    assert child.returncode == 0, child.stdout + child.stderr
    assert child.stdout.strip() == "INTERRUPT_KEPT_AND_RELEASED"
    assert "Exception ignored" not in child.stderr and "leaked" not in child.stderr
