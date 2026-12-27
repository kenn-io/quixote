"""Fixed-width integers at the Arrow, expression and relational boundaries."""
from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest
import quixote as qe

TYPES = [pa.int8(), pa.int16(), pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64()]


def bounds(t):
    n = t.bit_width
    return (0, 2**n - 1) if pa.types.is_unsigned_integer(t) else (-2**(n-1), 2**(n-1)-1)


@pytest.fixture
def session():
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as s:
        yield s


@pytest.mark.parametrize("t", TYPES, ids=str)
def test_arrow_integer(session, t):
    lo, hi = bounds(t)
    values = pa.array([0, hi, None, lo, hi // 2 + 1], t)
    for a in (values.slice(1), values.slice(2, 0)):
        q = session.from_arrow(pa.record_batch({"x": a}))
        assert q.schema.fields[0].type == getattr(qe.Type, str(t))
        out = pa.table(q.stream())[0]
        assert out.combine_chunks().equals(a)
        if len(a):
            assert out.chunk(0).buffers()[1].address == a.buffers()[1].address


@pytest.mark.parametrize("t", TYPES, ids=str)
def test_integer_kernels(session, t):
    lo, hi = bounds(t)
    x = qe.col("x")
    lit = getattr(qe, "lit_" + str(t))
    q = session.from_arrow(pa.record_batch({"x": pa.array([hi, lo, None], t)}))
    def run(expr):
        return pa.table(q.select(expr).collect())[0].combine_chunks()
    assert run(x + lit(1)).equals(pa.array([lo, lo+1, None], t))
    assert run(x - lit(1)).equals(pa.array([hi-1, hi, None], t))
    assert run(x * lit(2)).equals(pa.array([-2 if lo else hi-1, 0, None], t))
    assert run(x / lit(1)).equals(pa.array([float(hi), float(lo), None], pa.float64()))
    assert run(x.is_in([hi, None])).to_pylist() == [True, None, None]
    assert run(x.is_null()).to_pylist() == [False, False, True]
    assert run(x.is_not_null()).to_pylist() == [True, True, False]
    assert run(x.floor()).equals(run(x.ceil())) and run(x.ceil()).equals(run(x))
    if lo:
        assert run(-x).equals(pa.array([-hi, lo, None], t))
        with pytest.raises(ValueError):
            run(x.abs())
    else:
        assert run(x.abs()).equals(run(x))
        with pytest.raises(TypeError, match="unsigned"):
            q.select(-x)
    for via in (qe.Type.utf8, qe.Type.decimal128(38, 0)):
        assert run(x.cast(via).cast(getattr(qe.Type, str(t)))).equals(run(x))
    assert run(x.cast(qe.Type.boolean)).to_pylist() == [bool(hi), bool(lo), None]
    assert run(x.cast(qe.Type.boolean).cast(getattr(qe.Type, str(t)))).equals(
        pa.array([1, int(bool(lo)), None], t))
    for floating in (qe.lit_float32(3.75), qe.lit(3.75)):
        assert run(floating.cast(getattr(qe.Type, str(t)))).equals(pa.array([4] * 3, t))
        assert run(floating.cast(getattr(qe.Type, str(t)), rounding="truncate")).equals(pa.array([3] * 3, t))
    for bad in (str(lo-1), str(hi+1), "1x"):
        with pytest.raises(ValueError):
            run(qe.lit(bad).cast(getattr(qe.Type, str(t))))


@pytest.mark.parametrize("t", TYPES, ids=str)
def test_integer_relations(session, t):
    lo, hi = bounds(t)
    half = hi // 2 + (t != pa.uint64())  # Two of them have to fit into a sum.
    table = pa.table({"x": pa.array([half, lo, None, hi, half], t), "i": range(5)})
    q = session.from_arrow(table.to_batches()[0])
    x = qe.col("x")
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("t", table)
        groups = q.group_by("x").agg(x.min().alias("lo"), x.max().alias("hi"),
                                     x.avg().alias("a"), x.count().alias("n")).sort("x")
        rows = pa.table(groups.collect())
        assert list(zip(*(a.to_pylist() for a in rows.columns), strict=True)) == db.sql(
            "select x,min(x),max(x),avg(x),count(x) from t group by x order by x").fetchall()
        assert pa.table(q.group_by().agg(x.count_distinct()).collect())[0].to_pylist() == [3]
        # All rows are too much for a UInt64.
        few = 3 if t == pa.uint64() else 5
        total = pa.table(q.filter(qe.col("i") < few).select(x.sum()).collect())[0]
        assert total.type == (pa.uint64() if lo == 0 else pa.int64())
        assert total.to_pylist() == [sum(v for v in table[0].to_pylist()[:few] if v is not None)]
        for desc in (False, True):
            for first in (False, True):
                clauses = ("desc" if desc else "asc") + (" nulls first" if first else " nulls last")
                got = q.sort(qe.SortKey("x", descending=desc, nulls_first=first)).limit(3, 1)
                assert pa.table(got.collect())["x"].to_pylist() == [v for v, in db.sql(
                    f"select x from t order by x {clauses} limit 3 offset 1").fetchall()]
        win = q.window(x.sum().alias("s"), x.lag().alias("prev"), x.lead().alias("next"),
                       qe.rank().alias("r"), qe.dense_rank().alias("d"), qe.row_number().alias("n"),
                       partition_by="x", order_by="i")
        rows = pa.table(win.sort("i").collect())
        assert rows["s"].type == total.type
        assert list(zip(*(a.to_pylist() for a in rows.columns[2:]), strict=True)) == db.sql(
            "select sum(x) over w,lag(x) over w,lead(x) over w,rank() over w,dense_rank() over w,"
            "row_number() over w from t window w as (partition by x order by i) order by i").fetchall()
        right = session.from_arrow(pa.record_batch({"x": pa.array([hi, half], t)}))
        for how, ids in [("inner",[0,3,4]), ("left",range(5)), ("semi",[0,3,4]), ("anti",[1,2]),
                         ("right",[0,3,4]), ("full",range(5)), ("cross",list(range(5))*2)]:
            joined = q.join(right, on=None if how == "cross" else "x", how=how)
            assert sorted(pa.table(joined.collect())["i"].to_pylist()) == sorted(ids)
    assert pa.table(qe.union_all([q, q]).stream())[0].to_pylist() == table[0].to_pylist()*2


def test_promotion_and_full_width(session):
    q = session.from_arrow(pa.record_batch({"x": [0]}))
    def run(expr):
        return pa.table(q.select(expr).collect())[0]
    for a, b, t in [(qe.lit_int8(-1), qe.lit_uint8(255), pa.int16()),
                    (qe.lit_int16(-1), qe.lit_uint16(65535), pa.int32()),
                    (qe.lit(1).cast(qe.Type.int32), qe.lit_uint32(2**32-1), pa.int64()),
                    (qe.lit_uint8(1), qe.lit_uint32(0), pa.uint32())]:
        for lhs, rhs in [(a,b), (b,a)]:
            assert run(lhs+rhs).type == run(qe.coalesce(lhs,rhs,lhs)).type == t
            assert run(qe.if_else(True,lhs,rhs)).type == t
            assert run(lhs+qe.lit_float32(1)).type == pa.float64()
    high = qe.lit_uint64(2**64-1)
    assert run(high.cast(qe.Type.decimal128(38,0)))[0].as_py() == Decimal(2**64-1)
    for condition, expected in [(True, Decimal(2**64 - 1)), (False, Decimal("-1.25"))]:
        value = run(qe.if_else(condition, high, qe.lit(Decimal("-1.25"))))
        assert value.type == pa.decimal128(22, 2) and value.to_pylist() == [expected]
    assert run(high > qe.lit(-1)).to_pylist() == [True]
    assert run(high == qe.lit(-1)).to_pylist() == [False]
    for expr in (high + qe.lit(1), qe.coalesce(high,1), qe.if_else(True,high,1)):
        with pytest.raises(TypeError, match="cast"):
            q.select(expr)
    assert run(qe.lit(42)).type == pa.int64()
    q = session.from_arrow(pa.record_batch({
        "u": pa.array([2**64 - 1, 2**63, 0, 17, None], pa.uint64()),
        "s": pa.array([-1, 2**63 - 1, -1, 17, 0], pa.int64()),
    }))
    assert run(qe.col("s") < qe.col("u")).to_pylist() == [True, True, True, False, None]
    assert run(qe.col("u") <= qe.col("s")).to_pylist() == [False, False, False, True, None]


@pytest.mark.parametrize("source", [pa.int32(), pa.int64(), *TYPES], ids=str)
def test_integer_cast_ranges(session, source):
    lo, hi = bounds(source)
    values = [lo, hi, 0, 1]
    for t in [pa.int32(), pa.int64(), *TYPES]:
        low, high = bounds(t)
        for v in values:
            x = qe.col("x").cast(getattr(qe.Type, str(t)))
            q = session.from_arrow(pa.record_batch({"x": pa.array([None, v], source)})).select(x)
            if low <= v <= high:
                assert pa.table(q.collect())[0].combine_chunks().equals(pa.array([None, v], t))
            else:
                with pytest.raises(ValueError, match="overflow"):
                    q.collect()


@pytest.mark.parametrize("t", TYPES, ids=str)
def test_integer_comparisons(session, t):
    lo, hi = bounds(t)
    pivot = hi // 2 + 1
    a = [lo, hi, pivot, None, pivot-1]
    b = [hi, lo, pivot, pivot, None]
    q = session.from_arrow(pa.record_batch({"a": pa.array(a, t), "b": pa.array(b, t)}))
    x, y = qe.col("a"), qe.col("b")
    import operator
    for op in (operator.eq, operator.ne, operator.lt, operator.le, operator.gt, operator.ge):
        want = [None if v is None or w is None else op(v, w) for v, w in zip(a, b, strict=True)]
        assert pa.table(q.select(op(x, y)).collect())[0].to_pylist() == want
        assert pa.table(q.filter(op(x, y)).collect())[0].to_pylist() == [v for v, keep in zip(a, want) if keep]


def test_float_decimal_unsigned_boundaries(session):
    from math import nextafter
    q = session.from_arrow(pa.record_batch({"n": [1]}))
    below = nextafter(float(2**64), 0.)
    for value in [below, float(2**63), Decimal(2**64 - 1)]:
        expr = qe.lit(value).cast(qe.Type.uint64)
        assert pa.table(q.select(expr).collect())[0].to_pylist() == [int(value)]
    for value in [float(2**64), float("inf"), float("nan"), Decimal(2**64), -1, "-1"]:
        with pytest.raises(ValueError):
            q.select(qe.lit(value).cast(qe.Type.uint64)).collect()
    for t, arrow_t in [(qe.Type.float32, pa.float32()), (qe.Type.float64, pa.float64())]:
        expr = qe.lit_uint64(2**64 - 1).cast(t)
        assert pa.table(q.select(expr).collect())[0].combine_chunks().equals(pa.array([float(2**64)], arrow_t))
