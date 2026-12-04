import gc
import pyarrow as pa
import polars as pl
import pytest
import quixote as qe
from runtime_factory import make_runtime


class Capsules:
    def __init__(self, pair):
        self.pair = pair

    def __arrow_c_array__(self, requested_schema=None):
        return self.pair


def test_capsules_once_and_rejection_preserves_owner():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        capsules = Capsules(pa.array([2, None, 7], type=pa.int64()).__arrow_c_array__())
        q = session.from_arrow(capsules)
        with pytest.raises(ValueError):
            session.from_arrow(capsules)
        assert pa.table(q.collect()).to_pydict() == {"value": [2, None, 7]}
        unsupported = Capsules(pa.array([pa.MonthDayNano([1, 2, 3])], type=pa.month_day_nano_interval()).__arrow_c_array__())
        with pytest.raises(NotImplementedError):
            session.from_arrow(unsupported)
        # Rejected import did not consume either capsule.
        assert pa.Array._import_from_c_capsule(*unsupported.pair).to_pylist() == [pa.MonthDayNano([1, 2, 3])]


def test_result_readers_and_stream_cursor_transfer():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"x": [4, None, 8]})).select((qe.col("x") + 2).alias("x"))
        result = q.collect()
        assert pa.table(result).to_pydict() == {"x": [6, None, 10]}
        assert pa.table(result).to_pydict() == {"x": [6, None, 10]}
        assert pl.from_arrow(result).to_list() == [{"x": 6}, {"x": None}, {"x": 10}]
        assert pl.DataFrame(result).to_dict(as_series=False) == {"x": [6, None, 10]}
        stream = q.stream()
        reader = pa.RecordBatchReader.from_stream(stream)
        with pytest.raises(ValueError):
            next(stream)
        with pytest.raises(ValueError):
            stream.__arrow_c_stream__()
        assert reader.read_all().to_pydict() == {"x": [6, None, 10]}
        reader.close()


def test_rejected_requested_schema_does_not_consume_cursor():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"x": [9]}))
        stream = q.stream()
        requested = pa.schema([("different", pa.string())]).__arrow_c_schema__()
        with pytest.raises(NotImplementedError):
            stream.__arrow_c_stream__(requested)
        assert pa.record_batch(next(stream)).to_pydict() == {"x": [9]}
        stream.close()
        result = q.collect()
        with pytest.raises(NotImplementedError):
            result.__arrow_c_stream__(requested)
        assert pa.table(result).to_pydict() == {"x": [9]}


def test_opaque_stream_is_one_shot():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        reader = pa.RecordBatchReader.from_batches(pa.schema([("x", pa.int64())]),
                                                  [pa.record_batch({"x": [3, 5]})])
        q = session.from_arrow(reader)
        assert pa.table(q.collect()).to_pydict() == {"x": [3, 5]}
        with pytest.raises(ValueError):
            q.collect()


def test_python_owner_retained_until_last_output():
    import weakref

    class Producer:
        def __arrow_c_array__(self, requested_schema=None):
            return pa.record_batch({"x": [2, None, 7]}).__arrow_c_array__()

    with make_runtime() as runtime, qe.Session(runtime) as session:
        producer = Producer()
        owner = weakref.ref(producer)
        q = session.from_arrow(producer)
        output = q.collect()
        del producer, q
        gc.collect()
        assert owner() is not None
        assert pa.table(output).to_pydict() == {"x": [2, None, 7]}
    del output
    gc.collect()
    assert owner() is None


def test_query_retains_session_and_runtime():
    runtime = make_runtime()
    session = qe.Session(runtime)
    query = session.from_arrow(pa.record_batch({"x": [3]}))
    del session, runtime
    gc.collect()
    assert pa.table(query.collect()).to_pydict() == {"x": [3]}
    cursor = query.stream().__arrow_c_stream__()
    del query
    gc.collect()
    reader = pa.RecordBatchReader._import_from_c_capsule(cursor)
    assert reader.read_all().to_pydict() == {"x": [3]}
    reader.close()
