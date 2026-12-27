"""Binary set operations over Arrow arrays and one-shot streams. The answers of SQL are in tests/sql_templates/set_operations.py."""
from threading import Event

import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


MODES = [("intersect", False), ("intersect", True), ("except_", False), ("except_", True)]


def operation(left, right, name, keep_duplicates):
    return getattr(left, name)(right, all=keep_duplicates)


def check_sql(db, left, right, result, name, keep_duplicates):
    db.register("lhs", left)
    db.register("rhs", right)
    db.register("actual", result)
    sql = name.rstrip("_") + (" all" if keep_duplicates else "")
    expected = f"(from lhs {sql} from rhs)"
    assert not db.sql(f"from actual except all {expected}").fetchall()
    assert not db.sql(f"{expected} except all from actual").fetchall()


@pytest.mark.parametrize(("name", "keep"), MODES)
def test_shared_streams_and_zero_columns(name, keep):
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as s, duckdb.connect() as db:
        left = pa.record_batch({"v": [1, 1, 1, 2, None] * 14_000})  # work for several threads
        def query(batch):
            return s.from_arrow(pa.RecordBatchReader.from_batches(batch.schema, [batch]))

        shared = query(left)
        check_sql(db, left, left, pa.table(operation(shared, shared, name, keep).collect()), name, keep)
        shared = query(left)
        right = shared.limit(2)
        result = operation(shared, right, name, keep).limit(1).collect()
        assert result.num_rows == 1
        q = s.from_arrow(left).select()
        expected = (2 if keep else 1) if name == "intersect" else (left.num_rows - 2 if keep else 0)
        result = operation(q, q.limit(2), name, keep).collect()
        assert result.num_rows == expected
        assert len(result.schema.fields) == 0


@pytest.mark.parametrize("name", ["intersect", "except_"])
def test_set_schema(name):
    schema = pa.schema([pa.field("l", pa.int64(), nullable=False, metadata={"unit": "id"})],
                       metadata={"table": "first"})
    left = pa.record_batch([[1]], schema)
    with make_runtime() as rt, qe.Session(rt) as s, qe.Session(rt) as second:
        q = s.from_arrow(left)
        right = s.from_arrow(pa.record_batch({"r": [1, None]}))
        result = pa.table(getattr(q, name)(right).collect())
        assert result.schema.equals(pa.schema([schema[0].with_nullable(True)], metadata=schema.metadata),
                                    check_metadata=True)
        with pytest.raises(TypeError):
            getattr(q, name)(right, True)
        with pytest.raises(ValueError, match="session"):
            getattr(q, name)(second.from_arrow(left))
        with pytest.raises(ValueError, match="column"):
            getattr(q, name)(right.select())
        for a, b in [(pa.int64(), pa.uint64()), (pa.decimal128(9, 1), pa.decimal128(9, 2)),
                     (pa.decimal128(9, 2), pa.decimal128(8, 2)),
                     (pa.timestamp("us"), pa.timestamp("us", tz="UTC"))]:
            def column(t):
                return s.from_arrow(pa.record_batch({"v": pa.array([], t)}))
            with pytest.raises(ValueError, match="type"):
                getattr(column(a), name)(column(b))


@pytest.mark.parametrize(("name", "keep"), MODES)
@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string()])
def test_spilled_multiplicities(tmp_path, name, keep, dtype):
    n = 70001
    left = pa.record_batch({"x": pa.array([str(i % n) for i in range(2*n+3)], dtype)})
    right = pa.record_batch({"x": pa.array([str(i) for i in range(0, n, 2)] * 3, dtype)})
    with make_runtime(cpu_threads=2, spill_directory=tmp_path) as rt, qe.Session(rt) as s, duckdb.connect() as db:
        q = operation(s.from_arrow(left), s.from_arrow(right), name, keep)
        with q.stream(memory_limit="6 MiB") as stream:
            result = pa.RecordBatchReader.from_stream(stream).read_all()
        check_sql(db, left, right, result, name, keep)
        assert rt.stats()["spilled_bytes"] == 0 < rt.stats()["total_spilled_bytes"]
        assert not list(tmp_path.iterdir())
    with make_runtime() as rt, qe.Session(rt) as s:
        with pytest.raises(qe.ResourceLimitError):
            operation(s.from_arrow(left), s.from_arrow(right), name, keep).collect(memory_limit="1 MiB")


def test_cancel_while_spilling(tmp_path):
    entered, release = Event(), Event()
    schema = pa.schema([("x", pa.int64())])
    with make_runtime(cpu_threads=1, spill_directory=tmp_path) as rt, qe.Session(rt) as s:
        def batches():
            for start in range(0, 500000, 4096):
                yield pa.record_batch([range(start, start + 4096)], schema)
                if rt.stats()["spilled_bytes"]:
                    entered.set()
                    assert release.wait(15)
                    return

        left = s.from_arrow(pa.record_batch([range(16)], schema))
        right = s.from_arrow(pa.RecordBatchReader.from_batches(schema, batches()))
        with left.except_(right, all=True).stream(memory_limit="4 MiB") as stream:
            try:
                assert entered.wait(15)
                s.cancel()
            finally:
                release.set()
            with pytest.raises(qe.CancelledError):
                next(stream)
        assert rt.stats()["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("spill", [False, True])
def test_except_streams_interned_keys_within_budget(tmp_path, spill):
    schema = pa.schema([("id", pa.int64()), ("text", pa.string())])
    text = "x" * (64 << 10)
    strings = pa.array([text] * 8)
    batches = (pa.record_batch([range(start, start + 8), strings], schema)
               for start in range(0, 2000, 8))
    with make_runtime(cpu_threads=1, memory_limit="64 MiB", spill_directory=tmp_path if spill else None) as rt:
        with qe.Session(rt, query_memory_limit="64 MiB") as s:
            left = s.from_arrow(pa.RecordBatchReader.from_batches(schema, batches))
            empty = s.from_arrow(pa.Table.from_batches([], schema=schema))
            ids = []
            with left.except_(empty).stream(max_contexts=1) as stream:
                for batch in pa.RecordBatchReader.from_stream(stream):
                    ids.extend(batch.column(0).to_pylist())
                    assert batch.column(1).unique().to_pylist() == [text]
            assert sorted(ids) == list(range(2000))


def test_repetitions_across_batches_and_nested_plans():
    with make_runtime(cpu_threads=4) as rt, qe.Session(rt) as s:
        left = s.from_arrow(pa.record_batch({"v": ["long" * 100] * 70_003}))
        right = left.limit(60_701)
        for q, expected in [(left.intersect(right, all=True), 60_701), (left.except_(right, all=True), 9302)]:
            with q.stream(memory_limit="4 MiB") as stream:
                sizes = [b.num_rows for b in stream]
            assert len(sizes) > 1 and sum(sizes) == expected
            assert q.limit(17).collect(memory_limit="4 MiB").num_rows == 17
        source = s.from_arrow(pa.record_batch({"v": [1, 1, 2, 2, 2]}))
        shared = source.filter(qe.col("v") > 0)
        nested = shared.except_(shared.limit(1), all=True).intersect(shared, all=True)
        result = nested.join(shared.distinct(), on="v").select("v").sort("v").collect()
        assert pa.table(result)[0].to_pylist() == [1, 2, 2, 2]
