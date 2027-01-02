"""Ergonomic defaults, shared default runtime/session, conversions, and ADBC defaults."""
import os
import subprocess
import sys

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe

MiB = 1024**2


def env_without_settings():
    kept = lambda k: k != "PYTHONPATH" and (not k.startswith("QUIXOTE_") or k.startswith("QUIXOTE_TEST_"))
    return {k: v for k, v in os.environ.items() if kept(k)}


def test_runtime_host_defaults_and_derived_io_threads():
    with qe.Runtime() as rt:
        assert rt.cpu_threads >= 1
        if hasattr(os, "sched_getaffinity"):
            assert rt.cpu_threads <= len(os.sched_getaffinity(0))
        assert rt.io_threads == min(rt.cpu_threads, 8)
        assert rt.memory_limit > 0
        assert f"cpu_threads={rt.cpu_threads}" in repr(rt)
        assert f"io_threads={rt.io_threads}" in repr(rt)
        assert f"memory_limit={rt.memory_limit}" in repr(rt)

    with qe.Runtime(cpu_threads=2) as small:
        assert small.cpu_threads == 2
        assert small.io_threads == 2

    with qe.Runtime(cpu_threads=12) as wide:
        assert wide.cpu_threads == 12
        assert wide.io_threads == 8

    with qe.Runtime(cpu_threads=4, io_threads=1, memory_limit="16 MiB") as explicit:
        assert explicit.cpu_threads == 4
        assert explicit.io_threads == 1
        assert explicit.memory_limit == 16 * MiB


def test_session_defaults_and_shared_default_runtime():
    with qe.Runtime(cpu_threads=1, io_threads=1, memory_limit="64 MiB") as rt:
        with qe.Session(rt) as s:
            assert s.query_memory_limit == 15 * MiB
            assert s.runtime.memory_limit == 64 * MiB
            assert "query_memory_limit=" in repr(s)
            out = s.sql("SELECT 42 AS answer").to_arrow()
            assert out.to_pydict() == {"answer": [42]}

    bad_runtime: object = "not-a-runtime"
    with pytest.raises(TypeError, match="Runtime"):
        qe.Session(bad_runtime)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]

    # Session() attaches to the shared default Runtime with an isolated catalog.
    with qe.Session() as s1, qe.Session() as s2:
        assert s1.query_memory_limit == s1.runtime.memory_limit // 64 * 15
        s1.register("only_in_s1", pa.table({"x": [1, 2, 3]}))
        assert "only_in_s1" in s1.tables()
        assert "only_in_s1" not in s2.tables()

        baseline = s2.runtime.stats()["held_bytes"]
        retained = s1.from_arrow(pa.record_batch({"x": range(16_384)})).select((qe.col("x") + 1).alias("y")).collect()
        assert s2.runtime.stats()["held_bytes"] > baseline
        del retained

    # Closing s1 must not close the shared default runtime; a new Session() still runs.
    with qe.Session() as s3:
        assert s3.sql("SELECT 7 AS v").to_arrow().to_pydict() == {"v": [7]}


def test_default_quarter_ratio_allows_nested_collect_during_open_stream():
    with qe.Runtime(cpu_threads=1, io_threads=1, memory_limit="8 MiB") as rt, qe.Session(rt) as session:
        assert session.query_memory_limit == 8 * MiB // 64 * 15
        chunks = [pa.record_batch({"x": pa.array(range(i * 32_768, (i + 1) * 32_768), type=pa.int64())})
                  for i in range(8)]
        reader = pa.RecordBatchReader.from_batches(chunks[0].schema, chunks)
        stream = session.from_arrow(reader).select((qe.col("x") + 1).alias("y")).stream()
        try:
            first = next(stream)
            assert first.num_rows == 32_768
            stats = rt.stats()
            assert stats["held_bytes"] > 0
            assert stats["active_reserved_bytes"] >= session.query_memory_limit
            nested = session.from_arrow(pa.record_batch({"k": [1, 2, 3]})).collect()
            assert nested.to_arrow().to_pydict() == {"k": [1, 2, 3]}
        finally:
            stream.close()


def test_top_level_convenience_workflow(tmp_path):
    qe.close_default_session()
    try:
        orders = pa.table({
            "region": ["east", "west", "east", "north"],
            "amount": pa.array([120, 75, 30, 200], type=pa.int64()),
        })
        qe.register("orders", orders)
        assert "orders" in qe.tables()
        assert qe.execute("CREATE VIEW large_orders AS SELECT * FROM orders WHERE amount >= 50") is None
        res = qe.sql("""
            SELECT region, sum(amount) AS total, count(*) AS n
            FROM large_orders
            GROUP BY region
            ORDER BY total DESC
        """).to_arrow()
        assert res.to_pydict() == {
            "region": ["north", "east", "west"],
            "total": [200, 120, 75],
            "n": [1, 1, 1],
        }

        # Top-level from_arrow queries share the default session and can join.
        left = qe.from_arrow(pa.record_batch({"k": [1, 2], "a": [10, 20]}))
        right = qe.from_arrow(pa.record_batch({"k": [2, 3], "b": [200, 300]}))
        joined = left.join(right, on="k").to_arrow()
        assert joined.to_pydict() == {"k": [2], "a": [20], "b": [200]}

        if os.environ.get("QUIXOTE_TEST_PARQUET"):
            path = tmp_path / "sample.parquet"
            pq.write_table(orders, path)
            scanned = qe.scan_parquet(path).filter(qe.col("amount") >= 100).sort("amount").to_arrow()
            assert scanned.to_pydict() == {"region": ["east", "north"], "amount": [120, 200]}

        assert qe.unregister("orders") is True
        assert qe.unregister("orders") is False
    finally:
        qe.close_default_session()
    assert qe.tables() == []


def test_set_default_session_routes_top_level_calls():
    bad_session: object = "bad"
    with pytest.raises(TypeError, match="Session"):
        qe.set_default_session(bad_session)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]

    with qe.Runtime(cpu_threads=1, io_threads=1, memory_limit="8 MiB") as rt, qe.Session(rt) as custom:
        qe.set_default_session(custom)
        try:
            assert qe.default_session() is custom
            qe.register("custom_tbl", pa.table({"v": [9]}))
            assert "custom_tbl" in custom.tables()
            assert qe.sql("SELECT v FROM custom_tbl").to_arrow().to_pydict() == {"v": [9]}
        finally:
            qe.set_default_session(None)
    # After clearing, a fresh default session is created lazily on the default runtime.
    assert qe.sql("SELECT 1 AS ok").to_arrow().to_pydict() == {"ok": [1]}
    qe.close_default_session()


def test_result_batch_query_interop_and_empty_truthiness():
    with qe.Runtime(cpu_threads=1, io_threads=1, memory_limit="8 MiB") as rt, qe.Session(rt) as session:
        q = session.from_arrow(pa.record_batch({"a": [1, 2], "b": ["x", "y"]}))
        assert q.schema.names == ("a", "b")
        assert "Query(schema=[a: int64, b: utf8])" == repr(q)

        res = q.collect()
        assert repr(res) == "    a  b\nint64  utf8\n-----  ----\n    1  x\n    2  y\n2 rows"
        arrow_tbl = res.to_arrow()
        assert isinstance(arrow_tbl, pa.Table)
        assert arrow_tbl.to_pydict() == {"a": [1, 2], "b": ["x", "y"]}

        polars_df = res.to_polars()
        assert isinstance(polars_df, pl.DataFrame)
        assert polars_df.to_dict(as_series=False) == {"a": [1, 2], "b": ["x", "y"]}

        assert q.to_arrow().equals(arrow_tbl)
        assert q.to_polars().equals(polars_df)

        batch = next(iter(res.iter_batches()))
        assert repr(batch) == "Batch(num_rows=2, schema=[a: int64, b: utf8])"
        arrow_batch = batch.to_arrow()
        assert isinstance(arrow_batch, pa.RecordBatch)
        assert arrow_batch.to_pydict() == {"a": [1, 2], "b": ["x", "y"]}

        # Empty Result must stay truthy so `if session.execute(...)` distinguishes 0-row SELECT from None DDL.
        empty = session.execute("SELECT 1 AS x WHERE FALSE")
        assert empty is not None
        assert empty.num_rows == 0
        assert bool(empty) is True

        # Query.to_arrow preserves ResourceLimitError rather than wrapping it in ArrowMemoryError.
        big = session.from_arrow(pa.record_batch({"x": range(32_768)})).select((qe.col("x") + 1).alias("y"))
        with pytest.raises(qe.ResourceLimitError):
            big.to_arrow(memory_limit="16 KiB")


def test_to_arrow_and_to_polars_fail_before_execution_when_dependency_missing(monkeypatch):
    with qe.Runtime(cpu_threads=1, io_threads=1, memory_limit="8 MiB") as rt, qe.Session(rt) as session:
        # Dividing by zero would fail with ValueError if execution started.
        bad = session.sql("SELECT 1 % 0 AS boom")
        monkeypatch.setitem(sys.modules, "pyarrow", None)
        with pytest.raises(ImportError, match="pyarrow"):
            bad.to_arrow()
        monkeypatch.setitem(sys.modules, "polars", None)
        with pytest.raises(ImportError, match="polars"):
            bad.to_polars()


def test_import_is_lazy_and_atexit_reports_no_leaks():
    program = """
import quixote as qe
assert qe._default_runtime is None
assert qe._default_session is None
import pyarrow as pa
qe.register("t", pa.table({"x": [1, 2, 3]}))
out = qe.sql("SELECT sum(x) AS s FROM t").to_arrow()
assert out.to_pydict() == {"s": [6]}
with qe.Session() as s:
    assert s.sql("SELECT 10 AS v").to_arrow().to_pydict() == {"v": [10]}
print("LAZY_AND_CLEAN_EXIT_OK")
"""
    env = env_without_settings()
    child = subprocess.run([sys.executable, "-I", "-c", program], env=env, capture_output=True, text=True, timeout=20)
    assert child.returncode == 0, child.stdout + child.stderr
    assert child.stdout.strip() == "LAZY_AND_CLEAN_EXIT_OK"
    assert "leaked" not in child.stderr


def test_env_var_overrides_default_runtime_and_session():
    program = """
import quixote as qe
rt = qe.default_runtime()
s = qe.default_session()
assert rt.cpu_threads == 2
assert rt.io_threads == 1
assert rt.memory_limit == 32 * 1024 * 1024
assert s.query_memory_limit == 1 * 1024 * 1024
# An isolated Session() on the default runtime also inherits QUIXOTE_QUERY_MEMORY_LIMIT.
with qe.Session() as isolated:
    assert isolated.query_memory_limit == 1 * 1024 * 1024
# Explicit query_memory_limit takes precedence over the env var.
with qe.Session(query_memory_limit="2 MiB") as overridden:
    assert overridden.query_memory_limit == 2 * 1024 * 1024
# An explicit Runtime derives its own query budget, 15/64, without reading the env var.
with qe.Runtime(cpu_threads=1, io_threads=1, memory_limit="16 MiB") as explicit_rt:
    with qe.Session(explicit_rt) as explicit_s:
        assert explicit_s.query_memory_limit == 16 * 1024 * 1024 // 64 * 15
assert qe.sql("SELECT 5 AS n").to_arrow().to_pydict() == {"n": [5]}
print("ENV_OK")
"""
    env = env_without_settings()
    env.update({
        "QUIXOTE_CPU_THREADS": "2",
        "QUIXOTE_IO_THREADS": "1",
        "QUIXOTE_MEMORY_LIMIT": "32 MiB",
        "QUIXOTE_QUERY_MEMORY_LIMIT": "1 MiB",
    })
    child = subprocess.run([sys.executable, "-I", "-c", program], env=env, capture_output=True, text=True, timeout=20)
    assert child.returncode == 0, child.stdout + child.stderr
    assert child.stdout.strip() == "ENV_OK"
    assert "leaked" not in child.stderr

    bad_env = dict(env, QUIXOTE_CPU_THREADS="0")
    bad = subprocess.run([sys.executable, "-I", "-c", "import quixote as qe; qe.default_runtime()"],
                         env=bad_env, capture_output=True, text=True, timeout=20)
    assert bad.returncode != 0
    assert "QUIXOTE_CPU_THREADS" in bad.stderr


def test_replacing_caller_supplied_default_session_releases_outside_lock():
    import gc

    reentered = []

    class OnRelease:
        def __del__(self):
            # Re-entering default_session() must not deadlock on _state_lock.
            reentered.append(qe.default_session().sql("SELECT 11 AS v").to_arrow().to_pydict())

    def make_reader():
        guard = OnRelease()
        batch = pa.record_batch({"x": pa.array([1], type=pa.int64())})

        def batches():
            _ = guard
            yield batch

        return pa.RecordBatchReader.from_batches(batch.schema, batches())

    with qe.Runtime(cpu_threads=1, io_threads=1, memory_limit="8 MiB") as rt:
        custom = qe.Session(rt)
        custom.register("held_stream", custom.from_arrow(make_reader()))
        qe.set_default_session(custom)
        del custom
        qe.set_default_session(None)
        gc.collect()
    assert reentered == [{"v": [11]}]
    qe.close_default_session()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires POSIX fork")
def test_fork_after_default_session_runs_cleanly_in_child():
    program = """
import os, sys
import pyarrow as pa
import quixote as qe

assert qe.sql("SELECT 1 AS x").to_arrow().to_pydict() == {"x": [1]}

# Keep a retained Result, an explicit Runtime, and an active unfinished stream open across fork().
retained_result = qe.sql("SELECT 42 AS keep").collect()
explicit_rt = qe.Runtime(cpu_threads=2, io_threads=1, memory_limit="8 MiB")
explicit_session = qe.Session(explicit_rt)
explicit_retained = explicit_session.from_arrow(
    pa.record_batch({"v": pa.array(range(8192), type=pa.int64())})
).select((qe.col("v") + 1).alias("w")).collect()

chunks = [pa.record_batch({"x": pa.array(range(i * 32_768, (i + 1) * 32_768), type=pa.int64())})
          for i in range(8)]
reader = pa.RecordBatchReader.from_batches(chunks[0].schema, chunks)
open_stream = qe.from_arrow(reader).select((qe.col("x") + 1).alias("y")).stream()
first = next(open_stream)
assert first.num_rows == 32_768

pid = os.fork()
if pid == 0:
    # Closing inherited runtimes/streams and then releasing retained results/batches must not crash or hang.
    try:
        next(open_stream)
        raise AssertionError("expected post-fork stream pull to fail")
    except ValueError as exc:
        assert "fork" in str(exc)
    try:
        explicit_rt.stats()
        raise AssertionError("expected post-fork runtime.stats() to fail")
    except ValueError as exc:
        assert "fork" in str(exc)
    try:
        explicit_session.sql("SELECT 1 AS a").stream(profile=True)
        raise AssertionError("expected post-fork stream(profile=True) to fail")
    except ValueError as exc:
        assert "fork" in str(exc)
    open_stream.close()
    del open_stream
    explicit_rt.close()
    explicit_session.close()
    del first, retained_result, explicit_retained, explicit_session, explicit_rt
    assert qe.sql("SELECT 2 AS y").to_arrow().to_pydict() == {"y": [2]}
    with qe.Session() as s:
        assert s.sql("SELECT 3 AS z").to_arrow().to_pydict() == {"z": [3]}
    sys.exit(0)
_, status = os.waitpid(pid, 0)
assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, status
remaining = sum(batch.num_rows for batch in open_stream)
open_stream.close()
assert first.num_rows + remaining == 8 * 32_768
assert retained_result.to_arrow().to_pydict() == {"keep": [42]}
assert explicit_retained.num_rows == 8192
del explicit_retained
explicit_session.close()
explicit_rt.close()
assert qe.sql("SELECT 4 AS w").to_arrow().to_pydict() == {"w": [4]}
print("FORK_OK")
"""
    env = env_without_settings()
    env["QUIXOTE_CPU_THREADS"] = "2"
    child = subprocess.run([sys.executable, "-I", "-c", program], env=env, capture_output=True, text=True, timeout=20)
    assert child.returncode == 0, child.stdout + child.stderr
    assert child.stdout.strip() == "FORK_OK"
    assert "leaked" not in child.stderr


def test_adbc_uses_host_defaults_and_exposes_options():
    adbc_driver_manager = pytest.importorskip("adbc_driver_manager")
    import quixote.adbc as qadbc

    with qe.Runtime() as host_rt:
        expected_cpu = host_rt.cpu_threads
        expected_io = host_rt.io_threads
        expected_mem = host_rt.memory_limit

    with adbc_driver_manager.AdbcDatabase(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as db:
        assert db.get_option_int("quixote.cpu_threads") == expected_cpu
        assert db.get_option_int("quixote.io_threads") == expected_io
        assert db.get_option_int("quixote.memory_limit") == expected_mem
        assert db.get_option_int("quixote.query_memory_limit") == expected_mem // 64 * 15
        assert db.get_option("quixote.cpu_threads") == str(expected_cpu)

    with adbc_driver_manager.AdbcDatabase(
        driver=str(qadbc.driver_path()),
        entrypoint="AdbcDriverInit",
        **{"quixote.cpu_threads": "2", "quixote.memory_limit": str(64 * MiB)},
    ) as db:
        assert db.get_option_int("quixote.cpu_threads") == 2
        assert db.get_option_int("quixote.io_threads") == 2
        assert db.get_option_int("quixote.memory_limit") == 64 * MiB
        assert db.get_option_int("quixote.query_memory_limit") == 15 * MiB
