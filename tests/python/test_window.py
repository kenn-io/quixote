"""Windows in Python: how to name the functions, the order and the frame, and what is refused. tests/sql_templates/windows.py checks the answers."""
from datetime import date, timedelta
import os

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def rows():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        yield session.from_arrow(pa.table({"id": [0, 1, 2, 3, 4], "p": [1, 1, 1, 2, 2], "k": [1, 2, 2, 5, None], "v": [10, None, 30, 40, 50]}))


def run(query, *names):
    return {name: column.to_pylist() for name, column in zip(names, query.sort("id").select(*names).to_arrow().columns)}


def test_every_function(rows):
    v = qe.col("v")
    calls = {
        "row_number": (qe.row_number(), [1, 2, 3, 1, 2]), "rank": (qe.rank(), [1, 2, 2, 1, 2]), "dense_rank": (qe.dense_rank(), [1, 2, 2, 1, 2]),
        "count_rows": (qe.count_rows(), [1, 3, 3, 1, 2]), "sum": (v.sum(), [10, 40, 40, 40, 90]), "count": (v.count(), [1, 2, 2, 1, 2]), "avg": (v.avg(), [10, 20, 20, 40, 45]),
        "min": (v.min(), [10, 10, 10, 40, 40]), "max": (v.max(), [10, 30, 30, 40, 50]), "lag": (v.lag(), [None, 10, None, None, 40]),
        "lag by two": (v.lag(2, -1), [-1, -1, 10, -1, -1]), "lag of values": (v.lag(ignore_nulls=True), [None, 10, 10, None, 40]),
        "lead": (v.lead(default=0), [None, 30, 0, 50, 0]), "lead of values": (v.lead(ignore_nulls=True), [30, 30, None, 50, None]),
        "first_value": (v.first_value(), [10, 10, 10, 40, 40]), "last_value": (v.last_value(), [10, 30, 30, 40, 50]), "nth_value": (v.nth_value(2), [None, None, None, None, 50]),
        "second value": (v.nth_value(2, ignore_nulls=True), [None, 30, 30, None, 50]), "last value": (v.last_value(ignore_nulls=True), [10, 30, 30, 40, 50])}
    result = rows.window(*(call.alias(name) for name, (call, _) in calls.items()), partition_by="p", order_by="k")
    assert run(result, *calls) == {name: want for name, (_, want) in calls.items()}


def test_partitions_and_orders(rows):
    total = qe.col("v").sum().alias("s")
    for keys, want in [({}, [130] * 5), ({"partition_by": "p"}, [40, 40, 40, 90, 90]), ({"partition_by": ["p", "k"]}, [10, 30, 30, 40, 50]), ({"order_by": "id"}, [10, 10, 40, 80, 130]),
                       ({"order_by": ["p", qe.SortKey("id", descending=True)]}, [40, 30, 30, 130, 90]), ({"order_by": qe.SortKey("k", nulls_first=True)}, [60, 90, 90, 130, 50])]:
        assert run(rows.window(total, **keys), "s") == {"s": want}, keys


def test_frames(rows):
    count, total = qe.count_rows().alias("n"), qe.col("v").sum().alias("s")
    for frame, n, s in [
            (qe.rows_between(-1, 0), [1, 2, 2, 2, 2], [10, 10, 30, 70, 90]), (qe.rows_between(None, None), [5] * 5, [130] * 5), (qe.rows_between(1, None), [4, 3, 2, 1, 0], [120, 120, 90, 50, None]),
            (qe.rows_between(-1, 1, exclude="current_row"), [1, 2, 2, 2, 1], [None, 40, 40, 80, 40]), (qe.groups_between(-1, 0), [1, 3, 3, 3, 2], [10, 40, 40, 70, 90]),
            (qe.groups_between(0, 0, exclude="group"), [0] * 5, [None] * 5), (qe.groups_between(0, 0, exclude="ties"), [1] * 5, [10, None, 30, 40, 50]),
            (qe.range_between(-3, 0), [1, 3, 3, 3, 1], [10, 40, 40, 70, 50]), (qe.range_between(None, 0, exclude="following"), [1, 2, 3, 4, 5], [10, 10, 40, 80, 130]),
            (qe.range_between(0, None, exclude="preceding"), [4, 3, 2, 1, 0], [120, 120, 90, 50, None])]:
        assert run(rows.window(count, total, order_by="k", frame=frame), "n", "s") == {"n": n, "s": s}
    days = qe.from_arrow(pa.table({"id": range(3), "d": [date(2024, 1, 31), date(2024, 2, 29), date(2024, 3, 31)]}))
    for distance, want in [(timedelta(days=-30), [1, 2, 1]), ((-1, "month"), [1, 2, 2])]:
        assert run(days.window(count, order_by="d", frame=qe.range_between(distance, 0)), "n") == {"n": want}
    # A nanosecond less than the distance leaves out what lies exactly that far back, in any unit.
    for unit, second in [("ms", 1000), ("us", 10**6), ("ns", 10**9)]:
        ticks = qe.from_arrow(pa.table({"id": range(6), "t": pa.array([0, 1, second, second, second + 1, 2 * second], pa.timestamp(unit))}))
        for distance, want in [((-10**9, "nanosecond"), [1, 2, 3, 4, 4, 4]), ((1 - 10**9, "nanosecond"), [1, 2, 2, 3, 3, 2])]:
            assert run(ticks.window(count, order_by="t", frame=qe.range_between(distance, 0, exclude="following")), "n") == {"n": want}, unit
    with pytest.raises(ValueError, match="exclude"):
        qe.rows_between(0, 0, exclude="nothing")
    with pytest.raises(TypeError, match="interval"):
        qe.range_between((1, "day", 2), 0)


def test_validation_empty_stream_budget_and_cancel(tmp_path):
    t = pa.record_batch({"v": range(80000)})
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(t)
        for expr in [qe.rank(), qe.col("v").alias("x"), qe.rank().alias("v")]:
            with pytest.raises(ValueError):
                q.window(expr)
        with pytest.raises(ValueError):
            q.window(qe.col("v").lag(-1).alias("bad"))
        w = qe.count_rows().alias("n")
        assert q.limit(0).window(w).collect().num_rows == 0
        starts = range(0, 32768, 256)

        def streamed_input(offsets):
            batches = (pa.record_batch({"v": range(i, i + 256)}) for i in offsets)
            return session.from_arrow(pa.RecordBatchReader.from_batches(t.schema, batches))

        options = {"memory_limit": "64 KiB", "max_contexts": 1}
        with streamed_input(starts).stream(**options) as stream:
            assert sum(batch.num_rows for batch in stream) == 32768

        # Each batch fits. The unordered window runs out of space retaining
        # its input before reaching EOF or producing its first output batch.
        unread = iter(starts)
        with streamed_input(unread).window(w).stream(**options) as stream:
            with pytest.raises(qe.ResourceLimitError):
                next(stream)
        assert 256 < next(unread, 32768) < 32768
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0
        retry = streamed_input(starts).window(w).limit(1).collect(memory_limit="1 MiB", max_contexts=1)
        assert pa.table(retry).to_pydict() == {"v": [0], "n": [32768]}
        with q.window(w).stream() as stream:
            first = next(stream)
            assert 0 < first.num_rows <= 4096
            session.cancel()
            with pytest.raises(qe.CancelledError):
                list(stream)
        assert runtime.stats()["working_live_bytes"] == 0
        if not os.environ.get("QUIXOTE_TEST_PARQUET"):
            return
        path = tmp_path / "window.parquet"
        q.window(w).filter(qe.col("n") == 80000).limit(2).write_parquet(path)
        assert pq.read_table(path).to_pydict() == {"v": [0, 1], "n": [80000, 80000]}


def test_bind_errors_do_not_consume_source():
    t = pa.table({"k": [1], "v": [2]})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(t)
        n = qe.row_number().alias("n")
        for expressions, keys in [([], {}), ([n, n], {}), ([n], {"partition_by": ["absent"]}),
                                   ([n], {"order_by": ["absent"]}), ([qe.col("absent").sum().alias("s")], {})]:
            with pytest.raises(ValueError):
                q.window(*expressions, **keys)
        with pytest.raises(TypeError):
            q.window(qe.col("v").lead(default="two").alias("next"))
        with pytest.raises(ValueError):
            q.select(qe.row_number())
        assert pa.table(q.window(n).collect()).to_pydict() == {"k": [1], "v": [2], "n": [1]}


def test_a_window_over_rows_without_columns():
    # The filter takes a field out of a struct below the limit, so the steps above get other columns, and one of them has none.
    t = pa.table({"shop": [{"size": i % 4, "note": "x"} for i in range(9)]})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        rows = session.from_arrow(t).limit(7).filter(qe.col("shop").struct_field("size") > 1).select()
        for function in (qe.row_number(), qe.count_rows()):
            assert sorted(pa.table(rows.window(function.alias("n")).collect())["n"].to_pylist()) in ([1, 2, 3], [3, 3, 3])
        assert pa.table(rows.window(qe.row_number().alias("n"), qe.count_rows().alias("c")).filter(qe.col("n") > 1).collect()).to_pydict() == {"n": [2, 3], "c": [3, 3]}


def test_bound_parameters_as_frame_offsets():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", pa.table({"id": [1, 2, 3, 9], "x": [0.5, 1.0, 1.5, 4.0]}))
        rows = "SELECT sum(id) OVER (ORDER BY id ROWS BETWEEN ? PRECEDING AND ? FOLLOWING) FROM t ORDER BY id"
        assert [field.type for field in cur.adbc_prepare(rows)] == [pa.int64(), pa.int64()]
        cur.execute(rows, parameters=(1, 1))
        assert [row[0] for row in cur.fetchall()] == [3, 6, 14, 12]
        distance = "SELECT count(*) OVER (ORDER BY x RANGE ? PRECEDING) FROM t ORDER BY id"
        assert [field.type for field in cur.adbc_prepare(distance)] == [pa.float64()]
        cur.execute(distance, parameters=(0.5,))
        assert cur.fetchall() == [(1,), (2,), (2,), (1,)]
        cur.adbc_ingest("small", pa.table({"u": pa.array([10, 12, 15, 20], pa.uint8())}))
        unsigned = "SELECT count(*) OVER (ORDER BY u RANGE ? PRECEDING), nth_value(u, ?) OVER (ORDER BY u) FROM small ORDER BY u"
        assert [field.type for field in cur.adbc_prepare(unsigned)] == [pa.uint8(), pa.int64()]
        cur.execute(unsigned, parameters=pa.record_batch({"0": pa.array([3], pa.uint8()), "1": pa.array([2], pa.int64())}))
        assert cur.fetchall() == [(1, None), (2, 12), (2, 12), (1, 12)]
        for offset in (None, -1):
            with pytest.raises(adbc_dbapi.Error, match="window frame offset must not be"):
                cur.execute(rows, parameters=(offset, 1))


@pytest.mark.parametrize("sizes", [[70_000], [3] * 5_000 + [50_000] + [7] * 1_000, [4_095, 4_097, 40_000, 1]])
def test_large_batches_have_the_rows_of_small_ones(sizes):
    """A window that gives only numbers hands on more rows in one batch than one with texts, with any number of threads."""
    keys = [key for key, size in enumerate(sizes) for _ in range(size)]
    rows = len(keys)
    order = pc.sort_indices(pc.random(rows, initializer=1))
    values = [None if i % 11 == 0 else i * 7919 % 10_007 for i in range(rows)]
    table = pa.table({"p": keys, "o": range(rows), "v": values, "t": [str(i % 13) for i in range(rows)]}).take(order)
    v, most = qe.col("v"), {}
    whole = [v.sum().alias("s"), v.min().alias("lo"), qe.count_rows().alias("n")]
    running = [v.sum().alias("s"), qe.row_number().alias("n"), v.lag(3).alias("before"), v.max().alias("hi")]
    for functions, order_by in [(whole, []), (running, ["o"]), ([*running, qe.col("t").lag(1).alias("text")], ["o"])]:
        answers = []
        for workers in 1, 8:
            with make_runtime(memory_limit="2 GiB", cpu_threads=workers) as runtime, qe.Session(runtime) as session:
                with session.from_arrow(table).window(*functions, partition_by=["p"], order_by=order_by).stream() as stream:
                    batches = [pa.record_batch(batch) for batch in stream]
            most[len(functions), workers] = max(batch.num_rows for batch in batches)
            answers.append(pa.Table.from_batches(batches).sort_by([("p", "ascending"), ("o", "ascending")]).combine_chunks())
        assert answers[0].equals(answers[1])
    # A batch with texts can take much memory, so it stays small.
    assert most[3, 8] > 4096 and most[4, 8] > 4096 and most[4, 1] > 4096 and most[5, 8] == most[5, 1] == 4096
