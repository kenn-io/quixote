import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def test_budget_failure_and_retry():
    with make_runtime(memory_limit="64 KiB") as runtime, qe.Session(runtime, query_memory_limit="32 KiB") as session:
        q = session.from_arrow(pa.record_batch({"x": list(range(8192))})).select(qe.col("x") + 1)
        with pytest.raises(qe.ResourceLimitError) as failure:
            q.collect()
        assert isinstance(failure.value, MemoryError)
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
        small = session.from_arrow(pa.record_batch({"x": [2]}))
        assert pa.table(small.collect()).to_pydict() == {"x": [2]}


def test_binding_errors():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.record_batch({"x": [1], "b": [True]}))
        with pytest.raises(ValueError):
            q.select(qe.col("missing"))
        with pytest.raises(TypeError):
            q.select(qe.col("x") + qe.col("b"))
        with pytest.raises(NotImplementedError):
            session.from_arrow(pa.array([1], type=pa.duration("ms")))


# A row that fails names the operator that failed on it, wherever the expression is
# used: selected, filtered on, aggregated or grouped by, alone or inside another.
FAILURES = [
    ("SELECT a % b AS r FROM t", "invalid modulo"),
    ("SELECT a FROM t WHERE a % b = 0", "invalid modulo"),
    ("SELECT sum(a % b) AS r FROM t", "invalid modulo"),
    ("SELECT a % b AS k, count(*) AS n FROM t GROUP BY 1", "invalid modulo"),
    ("SELECT concat(s, CAST(a % b AS VARCHAR)) AS r FROM t", "invalid modulo"),
    ("SELECT CAST(s AS INT) AS r FROM t", "invalid cast: a string cannot be converted"),
    ("SELECT a FROM t WHERE CAST(s AS INT) > 0", "invalid cast"),
    ("SELECT a FROM t WHERE CAST(f AS INT) > 0", "cast overflow: a value does not fit int32"),
    ("SELECT max(CAST(f AS BIGINT) + a) AS r FROM t", "cast overflow: a value does not fit int64"),
    ("SELECT a FROM t WHERE d * d > 0", "decimal arithmetic overflow"),
    ("SELECT sum(d * d) AS r FROM t", "decimal arithmetic overflow"),
    # One expression, so that the whole of it is evaluated on the failed row. The guarded
    # modulo fails on the same row as the cast and is discarded: the cast is named.
    ("SELECT (CASE WHEN b = 0 THEN 0 ELSE a % b END >= 0 AND CAST(s AS INT) > 0) AS r FROM t", "invalid cast"),
    # Of two failures on different rows, the first row's is reported, whichever is written first.
    ("SELECT (CAST(s AS INT) > 0 AND a % (b - 1) = 0) AS r FROM t", "invalid modulo"),
    # Both branches fail on the row where b is 0. The branch that was taken is named.
    ("SELECT CASE b WHEN 0 THEN a % b ELSE CAST(s AS BIGINT) END AS r FROM t", "invalid modulo"),
    ("SELECT CASE b WHEN 0 THEN CAST(s AS BIGINT) ELSE a % b END AS r FROM t", "invalid cast"),
    ("SELECT CASE WHEN b = 0 THEN a % b ELSE CAST(s AS BIGINT) END AS r FROM t", "invalid modulo"),
    ("SELECT CASE WHEN b <> 0 THEN a % b ELSE CAST(s AS BIGINT) END AS r FROM t", "invalid cast"),
    ("SELECT coalesce(a % b, CAST(s AS BIGINT)) AS r FROM t", "invalid modulo"),
    # The WHEN value fails, so no branch is taken; the ELSE fails on the same row and is not used.
    ("SELECT CASE a WHEN CAST(s AS BIGINT) THEN 1 ELSE a % b END AS r FROM t", "invalid cast"),
    ("SELECT CASE WHEN CAST(s AS BIGINT) > 0 THEN 1 ELSE a % b END AS r FROM t", "invalid cast"),
    # A conditional sum beside its total takes a path of its own.
    ("SELECT sum(CASE WHEN CAST(s AS INT) > 0 THEN e ELSE 0 END) AS x, sum(e) AS y FROM t", "invalid cast"),
    ("SELECT sum(CASE WHEN a % b = 0 THEN e ELSE 0 END) AS x, sum(e) AS y FROM t", "invalid modulo"),
]


@pytest.mark.parametrize(("sql", "message"), FAILURES)
def test_failed_row_names_the_operator_that_failed(sql, message):
    from decimal import Decimal
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({
            "a": [10, 20, 30], "b": [1, 0, 2], "s": ["1", "x", "3"], "f": [1.5, 1e30, 2.0],
            "d": pa.array([Decimal("1"), Decimal("9" * 30), Decimal("2")], pa.decimal128(38, 0)),
            "e": pa.array([Decimal("1.50"), Decimal("2.25"), Decimal("3.00")], pa.decimal128(12, 2))}))
        with pytest.raises(ValueError, match=message):
            session.sql(sql).collect()
        assert pa.table(session.sql("SELECT CASE WHEN b = 0 THEN 0 ELSE a % b END AS r FROM t").collect()
                        ).to_pydict() == {"r": [0, 0, 0]}


def test_real_pmr_upstream_failure():
    import _quixote_test as support

    with pytest.raises(qe.ResourceLimitError):
        support.allocate(False)
    with pytest.raises(MemoryError) as failure:
        support.allocate(True)
    assert type(failure.value) is MemoryError


def test_python_producer_exception_survives_worker():
    import _quixote_test as support

    class ProducerFailure(Exception):
        pass

    error = ProducerFailure("producer marker")
    released = []

    def pull():
        raise error

    class Producer:
        def __arrow_c_stream__(self, requested_schema=None):
            return support.stream(pa.schema([("x", pa.int64())]), pull, lambda: released.append(True))

    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(Producer())
        with pytest.raises(ProducerFailure) as failure:
            q.collect()
        assert failure.value is error
        assert released == [True]
        assert runtime.stats()["active_reserved_bytes"] == 0


def test_failed_producer_does_not_retain_its_traceback():
    import gc
    import weakref
    import _quixote_test as support

    def run():
        error = RuntimeError("original producer failure")

        def pull():
            raise error

        class Producer:
            def __arrow_c_stream__(self, requested_schema=None):
                return support.stream(pa.schema([("x", pa.int64())]), pull, lambda: None)

        producer = Producer()
        owner = weakref.ref(producer)
        with make_runtime() as runtime, qe.Session(runtime) as session:
            query = session.from_arrow(producer)
            with pytest.raises(RuntimeError, match="original producer failure"):
                query.collect()
        return owner

    owner = run()
    gc.collect()
    assert owner() is None


def test_failed_stream_releases_python_traceback():
    import gc
    import weakref
    import _quixote_test as support

    def run():
        error = RuntimeError("stream producer failure")

        def pull():
            raise error

        class Producer:
            def __arrow_c_stream__(self, requested_schema=None):
                return support.stream(pa.schema([("x", pa.int64())]), pull, lambda: None)

        producer = Producer()
        owner = weakref.ref(producer)
        with make_runtime() as runtime, qe.Session(runtime) as session:
            stream = session.from_arrow(producer).stream()
            with pytest.raises(RuntimeError, match="stream producer failure"):
                next(stream)
        return owner

    owner = run()
    gc.collect()
    assert owner() is None
