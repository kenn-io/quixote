"""Statistical and arbitrary-value reductions on Arrow inputs."""
from decimal import Decimal
import math

import duckdb
import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


NUMBERS = [pa.int8(), pa.int16(), pa.int32(), pa.int64(), pa.uint8(), pa.uint16(),
           pa.uint32(), pa.uint64(), pa.float32(), pa.float64(), pa.decimal128(15, 2)]
STATISTICS = ("stddev_samp", "stddev_pop", "var_samp", "var_pop")


@pytest.fixture
def session():
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        yield session


@pytest.mark.parametrize("dtype", NUMBERS, ids=str)
def test_statistics_against_duckdb(session, dtype):
    values = [9, None, 4, 4, 10, None, None, 7]
    if pa.types.is_decimal(dtype):
        values = [None if x is None else Decimal(x).scaleb(-2) for x in values]
    data = pa.table({"k": [0, 0, 0, 0, 0, 1, 1, 2], "v": pa.array(values, dtype)})
    x = qe.col("v")
    aggregates = [getattr(x, f)().alias(f) for f in STATISTICS]
    aggregates.extend([x.sum().alias("s"), x.avg().alias("a"), x.count().alias("n")])
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("t", data)
        for grouped in (False, True):
            q = session.from_arrow(data)
            sql = ", ".join(f"{f}(v)" for f in (*STATISTICS, "sum", "avg", "count"))
            if grouped:
                q = q.group_by("k").agg(*aggregates, x.count_distinct().alias("d"))
                expected = db.execute(f"select k, {sql}, count(distinct v) from t group by k order by k").fetchall()
                result = pa.table(q.collect()).sort_by("k")
            else:
                result = pa.table(q.select(*aggregates).collect())
                expected = db.execute(f"select {sql} from t").fetchall()
            for name in STATISTICS:
                assert result.schema.field(name).type == pa.float64()
                assert result.schema.field(name).nullable
            for row, reference in zip(result.to_pylist(), expected, strict=True):
                for value, want in zip(row.values(), reference, strict=True):
                    if want is None:
                        assert value is None
                    else:
                        assert value == pytest.approx(want)


@pytest.mark.parametrize("values", [[], [None], [float("nan")], [float("inf")], [-float("inf")],
                                    [float("nan"), 1], [1, float("inf")], [-float("inf"), 1]])
def test_statistics_nonfinite_and_empty(session, values):
    data = pa.table({"v": pa.array(values, pa.float64())})
    x = qe.col("v")
    result = pa.table(session.from_arrow(data).select(
        x.stddev(), x.stddev_pop(), x.variance(), x.var_pop()).collect())
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("t", data)
        expected, = db.execute("select stddev_samp(v), stddev_pop(v), var_samp(v), var_pop(v) from t").fetchall()
    for got, want in zip(result.to_pylist()[0].values(), expected, strict=True):
        if want is not None and math.isnan(want):
            assert math.isnan(got)
        else:
            assert got == want


@pytest.mark.parametrize("left,right", [
    (math.inf, 1.), (1., -math.inf), (math.inf, -math.inf), (-math.inf, -math.inf),
    (1e308, -1e308), (1e200, 0.),
])
@pytest.mark.parametrize("contexts", [1, 2])
def test_undefined_statistics_across_workers(session, left, right, contexts):
    # Each 32K-row morsel has exactly one non-null observation.
    padding = [None] * 32767
    batch = pa.record_batch({"v": [left, *padding, right, *padding]})
    stats = [getattr(qe.col("v"), name)().alias(name) for name in STATISTICS]
    row, = pa.table(session.from_arrow(batch).select(*stats).collect(max_contexts=contexts)).to_pylist()
    for name in STATISTICS:
        assert math.isnan(row[name]), (name, row[name])


def test_nonfinite_statistics_across_spill_runs(tmp_path):
    # The first observations spill before any key recurs, even with one worker.
    n = 32768
    first = [math.inf, -math.inf, math.inf, -math.inf, math.inf, -math.inf, math.nan]
    second = [3., 3., -math.inf, -math.inf, None, None, None]
    batches = [pa.record_batch({"k": range(n), "v": values + [1.] * (n - len(values))})
               for values in (first, second)]
    stats = [getattr(qe.col("v"), name)().alias(name) for name in STATISTICS]
    with make_runtime(cpu_threads=1, spill_directory=tmp_path) as rt, qe.Session(rt) as s:
        groups = s.from_arrow(pa.Table.from_batches(batches)).group_by("k").agg(*stats)
        result = pa.table(groups.stream(max_contexts=1, memory_limit="4 MiB")).sort_by("k")
        assert rt.stats()["spilled_bytes"] == 0 < rt.stats()["total_spilled_bytes"]
    assert result.num_rows == n
    for name in STATISTICS:
        values = result[name].slice(0, len(first)).to_pylist()
        assert all(math.isnan(x) for x in values[:4]), (name, values)
        assert values[4:] == ([None] * 3 if name.endswith("_samp") else [0.] * 3)


@pytest.mark.parametrize("contexts", [1, 4])
def test_large_offset_across_morsels(session, contexts):
    # Constant morsels force the merge to account for differences between means.
    n = 32768
    data = pa.Table.from_batches([pa.record_batch({"k": [1] * n, "x": [10**9 + d] * n})
                                  for d in (1, 2, 3)])
    x = qe.col("x")
    for grouped in (False, True):
        q = session.from_arrow(data)
        agg = q.group_by("k").agg if grouped else q.select
        result = pa.table(agg(x.var_pop(), x.variance(), x.stddev_pop(), x.stddev()).collect(max_contexts=contexts))
        row = list(result.to_pylist()[0].values())[int(grouped):]
        # A serial online mean rounds at the input scale over 98,304 updates.
        # DuckDB's single-thread var_pop on these rows is 0.6666689540960341.
        expected = [2/3, 2*n/(3*n-1), math.sqrt(2/3), math.sqrt(2*n/(3*n-1))]
        assert row == pytest.approx(expected, abs=32*math.ulp(1e9), rel=0)


@pytest.mark.parametrize("dtype,value", [
    *((t, 19) for t in NUMBERS[:-1]), (pa.uint64(), 2**64-1),
    (pa.decimal128(26, 3), Decimal("1234567890123456789012.345")), (pa.bool_(), False),
    (pa.date32(), 7), (pa.timestamp("us"), -9876), (pa.timestamp("us", tz="UTC"), 9876),
    (pa.string(), "été"), (pa.binary(), b"\x00\xff")], ids=str)
def test_any_value_and_null_if_preserve_arrow_types(session, dtype, value):
    arr = pa.array([None, value, value, None], dtype)
    data = pa.table({"k": [0, 0, 0, 1], "x": arr, "y": pa.array([value, value, None, None], dtype)})
    q = session.from_arrow(data.to_batches()[0])
    x = qe.col("x")
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("t", data)
        ref = db.execute("select nullif(x,y) from t").fetchall()
    result = pa.table(q.select(qe.null_if(x, qe.col("y"))).collect())
    assert result.column(0).type == dtype
    assert result.column(0).to_pylist() == [r[0] for r in ref]
    sample = pa.table(q.select(x.any_value()).collect()).column(0)
    assert sample.combine_chunks().equals(arr.slice(1, 1))
    grouped = pa.table(q.group_by("k").agg(x.any_value().alias("pick")).collect()).sort_by("k")
    assert grouped["pick"].combine_chunks().equals(arr.slice(2))


def test_grouped_any_value_is_nullable_only_when_its_input_is(session):
    schema = pa.schema([pa.field("k", pa.int64(), nullable=False), pa.field("text", pa.string(), nullable=False),
                        pa.field("n", pa.int64(), nullable=False), pa.field("maybe", pa.string()),
                        pa.field("pair", pa.struct([("a", pa.int64())]), nullable=False)])
    data = pa.table({"k": [1, 1, 2], "text": ["a", "a", "b"], "n": [7, 7, 8], "maybe": [None, None, "c"],
                     "pair": [{"a": 1}, {"a": 1}, {"a": 2}]}, schema=schema)
    picks = [qe.col(name).any_value().alias(name) for name in ("text", "n", "maybe", "pair")]
    grouped = pa.table(session.from_arrow(data).group_by("k").agg(*picks).collect()).sort_by("k")
    assert {f.name: f.nullable for f in grouped.schema} == {
        "k": False, "text": False, "n": False, "maybe": True, "pair": False}
    assert grouped.to_pydict() == {"k": [1, 2], "text": ["a", "b"], "n": [7, 8], "maybe": [None, "c"],
                                   "pair": [{"a": 1}, {"a": 2}]}
    # A value computed from the pick sees the same nullability.
    shown = pa.table(session.from_arrow(data).group_by("k").agg(*picks).select(
        qe.col("text").concat(qe.col("text")).alias("twice")).collect())
    assert not shown.schema.field("twice").nullable and sorted(shown["twice"].to_pylist()) == ["aa", "bb"]
    # Without a group there is one row even for no input, so the pick can be null.
    alone = pa.table(session.from_arrow(data.slice(0, 0)).select(qe.col("text").any_value().alias("text")).collect())
    assert alone.schema.field("text").nullable and alone.to_pydict() == {"text": [None]}


def test_any_value_spill_preserves_each_type(tmp_path):
    n = 6000
    types = [*NUMBERS, pa.bool_(), pa.date32(), pa.timestamp("us", tz="UTC"), pa.string(), pa.binary()]
    def value(dtype):
        if pa.types.is_boolean(dtype):
            return False
        if pa.types.is_string(dtype):
            return "é🌍"
        if pa.types.is_binary(dtype):
            return b"\xff\x00"
        if pa.types.is_decimal(dtype):
            return Decimal("1234567890123.45")
        if dtype == pa.uint64():
            return 2**64 - 1
        return 37

    keys = pa.array(range(n))
    nulls = {"k": keys}
    present = {"k": keys}
    for i, dtype in enumerate(types):
        nulls[f"v{i}"] = pa.nulls(n, dtype)
        present[f"v{i}"] = pa.array([value(dtype)] * n, dtype)
    data = pa.Table.from_batches([pa.record_batch(nulls), pa.record_batch(present)])
    with make_runtime(cpu_threads=2, spill_directory=tmp_path) as rt, qe.Session(rt) as s:
        q = s.from_arrow(data).group_by("k").agg(*(qe.col(k).any_value().alias(k) for k in present if k != "k"))
        actual = pa.table(q.stream(max_contexts=2, memory_limit="6 MiB")).sort_by("k")
        assert actual.equals(pa.table(present))
        assert rt.stats()["spilled_bytes"] == 0 < rt.stats()["total_spilled_bytes"]
