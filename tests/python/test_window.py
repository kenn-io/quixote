"""Compare ordered peer frames and partition navigation to SQL."""
from datetime import date
from decimal import Decimal

import os

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("workers", [1, 8])
@pytest.mark.parametrize("key", [
    pa.array([1, 1, None, None, 2, 1], pa.int32()),
    pa.array(["é", "é", None, None, "", "é"]),
    pa.array([float("nan"), float("nan"), None, None, -0., 0.]),
    pa.array([True, True, None, None, False, True]),
    pa.array([date(2001, 1, 1)] * 2 + [None, None] + [date(2001, 1, 1)] * 2),
    pa.array([Decimal("1.25")] * 2 + [None, None, Decimal("-1.25"), Decimal("1.25")]),
])
def test_peer_frame(workers, key):
    t = pa.table({"id": range(6), "k": key, "p": [0, 0, 1, 1, 0, 0],
                  "o": [2, 2, None, None, 3, 1], "v": [10, None, 5, None, 3, 7]})
    v = qe.col("v")
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        result = session.from_arrow(t).window(
            qe.rank().alias("r"), qe.dense_rank().alias("d"), qe.count_rows().alias("n"),
            v.sum().alias("s"), v.count().alias("c"), v.avg().alias("a"),
            v.min().alias("lo"), v.max().alias("hi"),
            partition_by=["p", "k"], order_by=[qe.SortKey("o", descending=True, nulls_first=True), "p"])
        actual = pa.table(result.sort("id").select("r", "d", "n", "s", "c", "a", "lo", "hi").collect())
    with duckdb.connect(config={"threads": 1}) as db:
        expected = db.sql("""select rank() over w r, dense_rank() over w d,
          count(*) over w n, sum(v) over w s, count(v) over w c, avg(v) over w a,
          min(v) over w lo, max(v) over w hi from t
          window w as (partition by p,k order by o desc nulls first,p) order by id""").to_arrow_table()
    assert actual.to_pydict() == expected.to_pydict()


@pytest.mark.parametrize("offset", [0, 1, 3])
def test_navigation_and_chained_partition(offset):
    t = pa.table({"id": range(7), "p": [1, None, 1, None, 1, 2, 1],
                  "v": ["a", "b", None, "ß", "x", None, ""]})
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(t).window(qe.row_number().alias("n"),
            qe.col("v").lag(offset, default="missing").alias("before"),
            qe.col("v").lead(offset).alias("after"), partition_by=["p"], order_by=["id"])
        actual = pa.table(query.window(qe.col("n").max().alias("total"), partition_by=["p"])
                          .sort("id").select("n", "before", "after", "total").collect())
    with duckdb.connect(config={"threads": 1}) as db:
        expected = db.sql(f"""select n, b as before, a as after, max(n) over(partition by p) total from
          (select *, row_number() over w n, lag(v,{offset},'missing') over w b, lead(v,{offset}) over w a
           from t window w as (partition by p order by id)) order by id""").to_arrow_table()
    assert actual.to_pydict() == expected.to_pydict()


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


@pytest.mark.parametrize("values,dtype,fallback", [
    ([1, None, -4], pa.int32(), 9),
    ([1 << 62, None, 1 << 62], pa.int64(), -1),
    ([True, None, False], pa.bool_(), True),
    ([1.25, None, -3.75], pa.float32(), 2.0),
    ([1.25, None, -3.75], pa.float64(), 2.0),
    ([date(2002, 3, 4), None, date(2003, 2, 1)], pa.date32(), date(1999, 1, 1)),
    ([Decimal("1.25"), None, Decimal("-3.75")], pa.decimal128(20, 2), Decimal("2")),
    (["É", None, ""], pa.string(), "ñ"),
])
def test_typed_navigation_and_extrema(values, dtype, fallback):
    t = pa.table({"id": range(3), "v": pa.array(values, dtype)})
    v = qe.col("v")
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(t).window(v.lag(default=fallback).alias("previous"),
            v.lead(default=fallback).alias("next"), order_by="id")
        actual = pa.table(q.window(v.min().alias("low"), v.max().alias("high")).sort("id").collect())
    assert actual["previous"].type == actual["next"].type == dtype
    with duckdb.connect(config={"threads": 1}) as db:
        expected = db.execute("""select lag(v,1,?) over w, lead(v,1,?) over w,
          min(v) over(), max(v) over() from t window w as (order by id) order by id""",
          [fallback, fallback]).fetchall()
    assert list(zip(*(actual[c].to_pylist() for c in ("previous", "next", "low", "high")))) == expected


@pytest.mark.parametrize("ordered", [False, True])
def test_large_frame_crosses_batches_and_batches_remain_readable(ordered):
    size = 70001
    t = pa.record_batch({"id": range(size), "k": [0, 0, 0] + [1] * (size - 4) + [2]})
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(t).window(qe.col("id").lag(32770, default=-1).alias("prev"),
            (qe.col("id") + 1).sum().alias("s"), qe.col("id").avg().alias("a"),
            order_by="k" if ordered else None)
        with q.stream() as stream:
            batches = [pa.record_batch(b) for b in stream]
    assert max(b.num_rows for b in batches) <= 4096
    actual = pa.Table.from_batches(batches).select(["prev", "s", "a"])
    with duckdb.connect(config={"threads": 1}) as db:
        frame = "order by k" if ordered else ""
        expected = db.sql(f"""select lag(id,32770,-1) over(order by id) prev,
          sum(id+1) over w s, avg(id) over w a from t window w as ({frame}) order by id""").to_arrow_table()
    assert actual.column_names == expected.column_names
    assert all(actual[name].equals(expected[name]) for name in actual.column_names)


def test_wide_integer_sums_and_null_frames():
    t = pa.table({"id": [0, 1, 2, 3], "v": [None, 2**62, 2**62, None]})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(t).window(qe.col("v").sum().alias("s"),
            qe.col("v").avg().alias("a"), qe.col("v").count().alias("c"), order_by="id")
        actual = pa.table(q.select("s", "a", "c").collect())
    with duckdb.connect(config={"threads": 1}) as db:
        expected = db.sql("""select sum(v) over w s, avg(v) over w a, count(v) over w c
          from t window w as (order by id) order by id""").to_arrow_table()
    assert actual.column_names == expected.column_names
    assert all(actual[name].equals(expected[name]) for name in actual.column_names)


def test_boolean_sum_and_rounded_decimal_default():
    t = pa.table({"flag": [True, False, None], "d": pa.array([Decimal("0.50")] * 3, pa.decimal128(5, 2))})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        actual = pa.table(session.from_arrow(t).window(qe.col("flag").sum().alias("yes"),
            qe.col("d").lag(default=Decimal("-1.235")).alias("prev")).select("yes", "prev").collect())
    with duckdb.connect(config={"threads": 1}) as db:
        expected = db.sql("select sum(flag) over() yes, lag(d,1,-1.235) over() prev from t").to_arrow_table()
    assert actual.to_pydict() == expected.to_pydict()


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


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_decimal_scan_and_null_peers(tmp_path):
    path = tmp_path / "decimals.parquet"
    t = pa.table({"id": range(6), "d": pa.array(
        [Decimal("1.20"), None, Decimal("-0.40"), Decimal("1.20"), None, None], pa.decimal128(9, 2)),
        "k": [1, 2, 1, 1, 2, 2]})
    pq.write_table(t, path, store_decimal_as_integer=True, use_dictionary=False)
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        d = qe.col("d")
        q = session.scan_parquet(path).window(d.sum().alias("s"), d.avg().alias("a"),
            d.min().alias("lo"), d.max().alias("hi"), partition_by="k", order_by="d")
        actual = pa.table(q.sort("id").select("s", "a", "lo", "hi").collect())
    with duckdb.connect(config={"threads": 1}) as db:
        expected = db.sql("""select sum(d) over w s, avg(d) over w a,
          min(d) over w lo, max(d) over w hi from t window w as(partition by k order by d)
          order by id""").to_arrow_table()
    assert actual.to_pydict() == expected.to_pydict()


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("frame", [None, qe.rows_between(None, None)], ids=["all", "unbounded"])
@pytest.mark.parametrize("numbers", [
    ["999999999.999", "1.000"], ["-999999999.999", "-2.500"], [None, "-999999999.999", "-2.500", "123456.789"],
    ["1.000", "999999999.999", None, "-999999999.999", "-1.000"],
], ids=str)
def test_extremes_of_decimals_that_a_file_holds_in_several_widths(tmp_path, numbers, frame):
    """A row group with small numbers holds them in four bytes, one with large ones in eight."""
    values = [None if n is None else Decimal(n) for n in numbers]
    path = tmp_path / "numbers.parquet"
    pq.write_table(pa.table({"x": pa.array(values, pa.decimal128(12, 3))}), path, row_group_size=1)
    result = qe.scan_parquet(str(path)).window(
        qe.col("x").min().alias("least"), qe.col("x").max().alias("most"), frame=frame).collect().to_arrow()
    there = [value for value in values if value is not None]
    assert result["least"].to_pylist() == [min(there)] * len(values)
    assert result["most"].to_pylist() == [max(there)] * len(values)


def test_nan_signed_zero_and_null_order_peers():
    t = pa.table({"id": range(8), "v": [float("nan"), -0., None, 4., float("nan"), 0., None, 4.]})
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime) as session:
        actual = pa.table(session.from_arrow(t).window(qe.rank().alias("r"), qe.dense_rank().alias("d"),
            qe.count_rows().alias("n"), order_by=qe.SortKey("v", descending=True, nulls_first=True))
            .sort("id").select("r", "d", "n").collect())
    with duckdb.connect(config={"threads": 1}) as db:
        expected = db.sql("""select rank() over w r, dense_rank() over w d, count(*) over w n
            from t window w as(order by v desc nulls first) order by id""").to_arrow_table()
    assert actual.to_pydict() == expected.to_pydict()


def _coded(dtype, codes):
    """Values of `dtype` for small integer codes, equal exactly where DuckDB calls the values peers."""
    import datetime

    def value(code):
        if code is None:
            return None
        if pa.types.is_boolean(dtype):
            return code % 2 == 0
        if pa.types.is_floating(dtype):
            return [float("nan"), -0.0, 0.0][code] if code < 3 else (code - 20) * 0.5
        if pa.types.is_unsigned_integer(dtype):
            return code * ((1 << (dtype.bit_width - 6)) + 1)
        if pa.types.is_integer(dtype):
            return (code - 20) * (1 << (dtype.bit_width - 7)) + code % 3
        if pa.types.is_date(dtype):
            return date(2000, 1, 1) + datetime.timedelta(days=40 * code)
        if pa.types.is_timestamp(dtype):
            return datetime.datetime(2000, 1, 1) + datetime.timedelta(hours=1000 * code, microseconds=code)
        if pa.types.is_decimal(dtype):
            return Decimal(code - 20).scaleb(dtype.precision - dtype.scale - 3) + Decimal(code) / 4
        text = ["", "é", "e"][code] if code < 3 else f"k{code:03d}" * (1 + code % 4)
        return text.encode() if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype) else text
    return pa.array([value(code) for code in codes], dtype)


@pytest.mark.parametrize("dtype", [
    pa.int8(), pa.int16(), pa.int32(), pa.int64(), pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64(),
    pa.float32(), pa.float64(), pa.bool_(), pa.date32(), pa.timestamp("us"),
    pa.decimal128(9, 2), pa.decimal128(38, 4), pa.string(), pa.large_string(), pa.binary(),
], ids=str)
def test_partitions_and_peers_of_every_key_type_across_batches(dtype):
    import random
    rng = random.Random(7)
    rows = 9000
    # A few partition values give runs longer than a batch. Many order values put a change, or a null
    # beside a value, at most positions of a batch.
    partition = [rng.choice([None, 3, 4, 5]) for _ in range(rows)]
    order = [rng.choice([None] * 3 + list(range(40))) for _ in range(rows)]
    t = pa.table({"id": range(rows), "p": _coded(dtype, partition), "o": _coded(dtype, order)})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        result = session.from_arrow(t).window(
            qe.rank().alias("r"), qe.dense_rank().alias("d"), qe.count_rows().alias("n"),
            qe.col("id").sum().alias("s"), partition_by=["p"], order_by=[qe.SortKey("o", nulls_first=True)])
        actual = pa.table(result.sort("id").select("r", "d", "n", "s").collect())
    with duckdb.connect(config={"threads": 1}) as db:
        expected = db.sql("""select rank() over w r, dense_rank() over w d, count(*) over w n, sum(id) over w s
          from t window w as (partition by p order by o nulls first) order by id""").to_arrow_table()
    assert actual.to_pydict() == expected.to_pydict()


@pytest.mark.parametrize("shift", [0, 1])
@pytest.mark.parametrize("nulls", ["required", "none", "one"])
def test_peer_pairs_at_every_position_of_several_batches(shift, nulls):
    import random
    # Peers come in pairs, so a group starts at every other row: at the first row of a batch for one
    # shift, and at its second row for the other. A required column reaches the window with no validity.
    ids = list(range(70000))
    random.Random(3).shuffle(ids)
    keys = pa.array([None if nulls == "one" and i == 0 else (i + shift) // 2 for i in ids], pa.int64())
    t = pa.table([pa.array(ids), keys], schema=pa.schema([
        pa.field("id", pa.int64()), pa.field("k", pa.int64(), nullable=nulls != "required")]))
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        result = session.from_arrow(t).window(
            qe.rank().alias("r"), qe.dense_rank().alias("d"), qe.count_rows().alias("n"),
            order_by=[qe.SortKey("k", nulls_first=True)])
        actual = pa.table(result.sort("id").select("r", "d", "n").collect())
    with duckdb.connect(config={"threads": 1}) as db:
        expected = db.sql("""select rank() over w r, dense_rank() over w d, count(*) over w n
          from t window w as (order by k nulls first) order by id""").to_arrow_table()
    assert actual.to_pydict() == expected.to_pydict()


@pytest.mark.parametrize("sizes", [[70_000], [3] * 5_000 + [50_000] + [7] * 1_000, [4_095, 4_097, 40_000, 1]])
def test_large_batches_have_the_rows_of_small_ones(sizes):
    """Several threads hand on more rows of numbers in one batch than one thread does."""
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
    assert most[3, 8] > 4096 and most[4, 8] > 4096 and most[5, 8] == most[4, 1] == 4096


def test_many_partitions_and_multi_batch_partition_stream():
    import random
    rng = random.Random(19)
    # Partition 0 spans 9,000 rows (> 2 window quanta), followed by 2,500 smaller
    # partitions (15 rows each, 46,500 rows total) exercising batch retirement and
    # peer/partition table compaction across multi-batch streaming channels.
    parts = [0] * 9000 + [1 + i // 15 for i in range(2500 * 15)]
    n = len(parts)
    ids = list(range(n))
    orders = [i // 3 for i in range(n)]
    vals = [None if i % 11 == 0 else rng.randint(-500, 500) for i in range(n)]
    strs = [None if i % 13 == 0 else f"v{i % 97:03d}" for i in range(n)]
    t = pa.table({
        "id": pa.array(ids, pa.int64()),
        "p": pa.array(parts, pa.int64()),
        "o": pa.array(orders, pa.int64()),
        "v": pa.array(vals, pa.int64()),
        "s": pa.array(strs, pa.string()),
    })
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        v = qe.col("v")
        s = qe.col("s")
        q = session.from_arrow(t).window(
            qe.row_number().alias("rn"),
            qe.rank().alias("rk"),
            qe.dense_rank().alias("dr"),
            qe.count_rows().alias("cr"),
            v.sum().alias("sv"),
            v.avg().alias("av"),
            v.count().alias("cv"),
            v.min().alias("minv"),
            v.max().alias("maxv"),
            s.min().alias("mins"),
            s.max().alias("maxs"),
            v.lag(5000, default=-999).alias("lagv"),
            v.lead(5000, default=-888).alias("leadv"),
            s.lag(2, default="d").alias("lags"),
            s.lead(2, default="d").alias("leads"),
            partition_by=["p"],
            order_by=["o"],
        ).sort("id").select("rn", "rk", "dr", "cr", "sv", "av", "cv", "minv", "maxv",
                            "mins", "maxs", "lagv", "leadv", "lags", "leads")
        actual = pa.table(q.collect())
    with duckdb.connect(config={"threads": 1}) as db:
        expected = db.sql("""
            SELECT row_number() OVER w AS rn, rank() OVER w AS rk, dense_rank() OVER w AS dr,
                   count(*) OVER w AS cr, sum(v) OVER w AS sv, avg(v) OVER w AS av,
                   count(v) OVER w AS cv, min(v) OVER w AS minv, max(v) OVER w AS maxv,
                   min(s) OVER w AS mins, max(s) OVER w AS maxs,
                   lag(v, 5000, -999) OVER w AS lagv, lead(v, 5000, -888) OVER w AS leadv,
                   lag(s, 2, 'd') OVER w AS lags, lead(s, 2, 'd') OVER w AS leads
            FROM t WINDOW w AS (PARTITION BY p ORDER BY o) ORDER BY id
        """).to_arrow_table()
    assert actual.column_names == expected.column_names
    for name in actual.column_names:
        assert actual[name].equals(expected[name]), f"mismatch on column {name}"
