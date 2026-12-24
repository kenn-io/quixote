"""Streaming concatenation through the public query API."""
from decimal import Decimal
import os
import sys
from threading import Event

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("workers", [1, 4])
def test_union_types_schema_and_order(workers):
    types = [pa.int32(), pa.int64(), pa.float32(), pa.float64(), pa.bool_(), pa.binary(), pa.string(),
             pa.date32(), pa.timestamp("us"), pa.timestamp("us", tz="UTC"), pa.decimal128(9, 2)]
    values = [1, -7, -0.25, 0.5, False, b"\x00", "雪", 100, 123, 456, Decimal("1.23")]
    left = pa.schema([pa.field(str(i), t, nullable=False, metadata={"unit": "first"})
                      for i, t in enumerate(types)], metadata={"side": "first"})
    right = pa.schema([(f"r{i}", t) for i, t in enumerate(types)])
    # Few rows would run on one thread. The parts have to come one after the other also from several.
    rows = 25_000
    one = pa.record_batch([[v] * rows for v in values], schema=left)
    two = pa.record_batch([[v] + [None] * rows + [v] for v in values], schema=right).slice(1)
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        a, b = session.from_arrow(one), session.from_arrow(two)
        query = qe.union_all(iter([a.filter(qe.lit(False)), a, b, a]))
        assert "union all" in query.explain()
        with query.stream() as stream:
            retained = [pa.record_batch(batch) for batch in stream]
        out = pa.Table.from_batches(retained)
    expected = pa.schema([f.with_nullable(True) for f in left], metadata=left.metadata)
    assert out.schema.equals(expected, check_metadata=True)
    assert all(batch.schema.equals(expected, check_metadata=True) for batch in retained)
    for i, column in enumerate(out.columns):
        value = one[i][0].as_py()
        assert column.to_pylist() == [value] * rows + [None] * rows + [value] * (1 + rows)


def test_union_bind_errors():
    with make_runtime() as runtime, qe.Session(runtime) as session, qe.Session(runtime) as other:
        def column(t):
            return session.from_arrow(pa.record_batch({"v": pa.array([], type=t)}))

        for a, b in [(pa.int64(), pa.int32()), (pa.decimal128(8, 2), pa.decimal128(9, 2)),
                     (pa.decimal128(9, 1), pa.decimal128(9, 2)),
                     (pa.timestamp("us"), pa.timestamp("us", tz="UTC"))]:
            with pytest.raises(ValueError, match="type"):
                column(a).union_all(column(b))
        q = column(pa.int64())
        with pytest.raises(ValueError, match="column"):
            q.union_all(q.select("v", qe.lit(1).alias("x")))
        with pytest.raises(ValueError, match="session"):
            q.union_all(other.from_arrow(pa.record_batch({"v": [1]})))
        with pytest.raises(ValueError, match="at least one"):
            qe.union_all(iter([]))
        with pytest.raises(TypeError):
            qe.union_all([object()])
        assert qe.union_all([q]).collect().num_rows == 0


def test_union_composes_and_replays_shared_source():
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        times = 20_000  # each value, so that several threads run the union
        q = session.from_arrow(pa.table({"v": [3, 2, 1] * times}))
        both = q.filter(qe.col("v") > 1).union_all(q.filter(qe.col("v") < 3))
        out = both.group_by("v").agg(qe.count_rows().alias("n")).sort("v").window(
            qe.row_number().alias("r"), order_by="v")
        assert pa.table(out.collect()).to_pydict() == {"v": [1, 2, 3], "n": [times, 2 * times, times], "r": [1, 2, 3]}
        a = session.from_arrow(pa.record_batch({"v": [1, 2]}))
        b = a.union_all(a.limit(1))
        joined = b.join(b, "v").select("v_right").sort("v_right")
        assert pa.table(joined.collect())[0].to_pylist() == [1, 1, 1, 1, 2]


def test_join_streams_repeated_union_branch_before_source_eof():
    batch = pa.record_batch({"v": [-1, 7]})
    allow_eof = Event()

    def batches():
        yield batch
        if not allow_eof.wait(timeout=10):
            raise RuntimeError("first joined batch did not arrive before source EOF")

    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        reader = pa.RecordBatchReader.from_batches(batch.schema, batches())
        q = session.from_arrow(reader).filter(qe.col("v") >= 0)
        right = session.from_arrow(pa.record_batch({"v": [-1, 7], "label": ["skip", "hit"]}))
        joined = q.union_all(q).join(right, "v")
        expected = {"v": [7], "v_right": [7], "label": ["hit"]}
        with joined.stream() as stream:
            try:
                assert pa.record_batch(next(stream)).to_pydict() == expected
            finally:
                allow_eof.set()
            assert [pa.record_batch(b).to_pydict() for b in stream] == [expected]


def test_limited_branch_can_replay_while_shared_source_waits_for_eof():
    batch = pa.record_batch({"v": [11]})
    allow_eof = Event()

    def batches():
        yield batch
        if not allow_eof.wait(timeout=5):
            raise RuntimeError("cached row did not reach the second branch")

    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.RecordBatchReader.from_batches(batch.schema, batches()))
        with q.limit(1).union_all(q).stream() as stream:
            try:
                for _ in range(2):
                    assert pa.record_batch(next(stream)).to_pydict() == {"v": [11]}
            finally:
                allow_eof.set()
            assert list(stream) == []


@pytest.mark.skipif(os.environ.get("QUIXOTE_TEST_PARQUET") != "1", reason="needs Parquet")
def test_union_files_and_memory_to_parquet(tmp_path):
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        queries = []
        for i, strings in enumerate([[], ["a", "雪"], ["雪", None]]):
            path = tmp_path / f"{i}.parquet"
            pq.write_table(pa.table({"s": pa.array(strings, pa.string())}), path,
                           use_dictionary=True, compression="zstd", row_group_size=1)
            queries.append(session.scan_parquet(path))
        queries.insert(2, session.from_arrow(pa.record_batch({"s": ["middle"]})))
        output = tmp_path / "result.parquet"
        qe.union_all(queries).write_parquet(output)
        assert pq.read_table(output).to_pydict() == {"s": ["a", "雪", "middle", "雪", None]}


def test_shared_source_replay_budget_and_partial_reader():
    batch = pa.record_batch({"v": range(4096)})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        def shared(n):
            reader = pa.RecordBatchReader.from_batches(batch.schema, (batch for _ in range(n)))
            return session.from_arrow(reader)

        q = shared(3)
        actual = pa.table(q.limit(1).union_all(q).limit(4100).collect())
        assert actual[0].to_pylist() == [0, *range(4096), 0, 1, 2]
        q = shared(100)
        with pytest.raises(qe.ResourceLimitError):
            with q.union_all(q).stream(memory_limit="512 KiB") as stream:
                for _ in stream:
                    pass
        assert runtime.stats()["active_reserved_bytes"] == 0


def test_union_stream_budget_and_cancel():
    with make_runtime(cpu_threads=1, memory_limit="2 MiB") as runtime:
        with qe.Session(runtime, query_memory_limit="2 MiB") as session:
            q = session.from_arrow(pa.record_batch({"v": range(32768)})).select((qe.col("v") + 1).alias("v"))
            both = qe.union_all(q for _ in range(12))
            with pytest.raises(qe.ResourceLimitError):
                both.collect(memory_limit=4096)
            with both.stream() as stream:
                retained = list(stream)
            assert sum(b.num_rows for b in retained) == 12 * 32768
            assert runtime.stats()["held_bytes"] > 2 * 1024**2
            del retained
            with both.stream() as stream:
                first = next(stream)
                session.cancel()
                with pytest.raises(qe.CancelledError):
                    next(stream)
            assert pa.record_batch(first)[0][0].as_py() == 1
            assert runtime.stats()["working_live_bytes"] == 0


def test_shared_large_source_batch_can_stop_after_one_row():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        batch = pa.record_batch({"v": range(1_000_000)})
        q = session.from_arrow(pa.RecordBatchReader.from_batches(batch.schema, [batch]))
        assert pa.table(q.union_all(q).limit(1).collect(memory_limit="2 MiB"))[0].to_pylist() == [0]


def test_filtered_limit_leaves_next_stream_reusable():
    batch = pa.record_batch({"v": [0, 1, 2]})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        first = session.from_arrow(batch)
        later = session.from_arrow(pa.RecordBatchReader.from_batches(batch.schema, [batch]))
        selected = first.union_all(later).filter(qe.col("v") > 0).select((qe.col("v") + 4).alias("x"))
        assert pa.table(selected.limit(2).collect()).to_pydict() == {"x": [5, 6]}
        assert later.collect().num_rows == 3


def test_union_after_window_sort_and_join():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"v": [3, 1, 1]}))
        ordered = q.window(qe.row_number().alias("n"), order_by="v").sort("n").select("v")
        matched = q.join(q.limit(1), "v").select("v")
        assert pa.table(ordered.union_all(matched).collect()).to_pydict() == {"v": [1, 1, 3, 3]}


def test_limited_replay_releases_budget_for_next_sort():
    batch = pa.record_batch({"v": range(4096)})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        stream = session.from_arrow(pa.RecordBatchReader.from_batches(batch.schema, [batch] * 16))
        tail = session.from_arrow(pa.record_batch({"v": range(30000)})).sort("v")
        combined = qe.union_all([stream, stream.limit(1), tail])
        # Measured needs: 985 KiB on Linux, 1113 KiB on Windows (MSVC's standard library).
        limit = "1152 KiB" if sys.platform == "win32" else "1 MiB"
        result = combined.select(qe.count_rows()).collect(memory_limit=limit)
        assert pa.table(result)[0][0].as_py() == 4096 * 16 + 1 + 30000


def test_limited_windows_share_one_working_memory_grant():
    batch = pa.record_batch({"v": range(100_000)})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime, query_memory_limit="2 MiB") as session:
        rows = session.from_arrow(batch)

        def first_row(offset):
            projected = rows.select((qe.col("v") + offset).alias("v"))
            return projected.window(qe.count_rows().alias("n")).limit(1)

        result = first_row(1).union_all(first_row(2)).collect()
        assert pa.table(result).to_pydict() == {"v": [1, 2], "n": [100_000, 100_000]}
        assert runtime.stats()["working_live_bytes"] == 0
