"""Binary32 storage, arithmetic and query results at the Arrow boundary."""
import math
import os
import random
import struct
from decimal import Decimal, ROUND_HALF_UP, localcontext

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe


def bits(value):
    return None if value is None else struct.pack("=f", value)


def nearest_float32(value):
    """Choose the closest binary32 value to an exact finite Decimal."""
    sign = int(value.is_signed()) << 31
    magnitude = abs(value)
    if magnitude >= 2**128 - 2**103:
        return struct.pack("=I", sign | 0x7f800000)
    # A binary64 approximation locates the neighbors. Exact distances and
    # the low significand bit decide the result, including midpoint ties.
    center, = struct.unpack("=I", bits(float(min(magnitude, 2**128 - 2**104))))

    def distance(word):
        candidate, = struct.unpack("=f", struct.pack("=I", word))
        return abs(Decimal.from_float(candidate) - magnitude), word % 2
    neighbors = range(max(0, center - 1), min(0x7f7fffff, center + 1) + 1)
    return struct.pack("=I", sign | min(neighbors, key=distance))


@pytest.fixture
def session():
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        yield session


def test_arrow_and_literals(session):
    values = pa.array([42, None, -0., 2**-149, math.inf, math.nan], pa.float32())
    for arr in [values.slice(1), values.slice(3, 0)]:
        batch = pa.record_batch({"x": arr})
        q = session.from_arrow(batch)
        assert q.schema.fields[0].type == qe.Type.float32 == qe.Type.float32
        out = pa.table(q.stream())
        assert out[0].type == pa.float32()
        assert list(map(bits, out[0].to_pylist())) == list(map(bits, arr.to_pylist()))
        if len(arr):
            assert out[0].chunk(0).buffers()[1].address == arr.buffers()[1].address
    q = session.from_arrow(pa.record_batch({"id": [0]}))
    out = pa.table(q.select(qe.lit_float32(16777217).alias("f"), qe.lit(1.5).alias("d")).collect())
    assert out.schema.types == [pa.float32(), pa.float64()]
    assert out.to_pylist() == [{"f": 16777216., "d": 1.5}]


def test_arithmetic_and_cast(session):
    q = session.from_arrow(pa.record_batch({"x": pa.array([-1.5, 0., None], pa.float32())}))
    x, y = qe.col("x"), qe.lit_float32(2)
    tests = [(x + y, .5), (x - y, -3.5), (x * y, -3.), (x / y, -.75), (-x, 1.5),
             (x.abs(), 1.5), (x.floor(), -2.), (x.ceil(), -1.),
             (qe.if_else(x < y, x, y), -1.5), (qe.coalesce(x, y), -1.5)]
    for expr, expected in tests:
        out = pa.table(q.select(expr).collect())[0]
        assert out.type == pa.float32() and out[0].as_py() == expected
    for rhs in [qe.lit(2), qe.lit(2).cast(qe.Type.int32), qe.lit(2.), qe.lit(Decimal("2.0"))]:
        for expr in [rhs + x, x + rhs]:
            out = pa.table(q.select(expr).collect())[0]
            assert out.type == pa.float64() and out.to_pylist() == [.5, 2., None]
    for args, expected in [([x, 3, Decimal("2.5")], [-1.5, 0., 3.]),
                           ([qe.lit(2).cast(qe.Type.int32), 3, x], [2.] * 3)]:
        out = pa.table(q.select(qe.coalesce(*args)).collect())[0]
        assert out.type == pa.float64() and out.to_pylist() == expected
    for expr, expected in [(x < y, True), (x <= y, True), (x > y, False), (x >= y, False),
                           (x == y, False), (x != y, True)]:
        assert pa.table(q.select(expr).collect())[0].to_pylist() == [expected, expected, None]
    for target, expected in [(qe.Type.int32, -2), (qe.Type.int64, -2), (qe.Type.boolean, True),
                             (qe.Type.decimal128(6, 2), Decimal("-1.50")), (qe.Type.utf8, "-1.5")]:
        cast = x.cast(target)
        out = pa.table(q.select(cast.alias("v"), cast.cast(qe.Type.float32).alias("f")).collect())
        assert out[0][0].as_py() == expected and out[1].type == pa.float32()
        assert out[1][0].as_py() == float(expected)
        assert out[0][2].as_py() is None
    for value in [math.nan, math.inf, 2**63]:
        with pytest.raises(ValueError):
            q.select(qe.lit_float32(value).cast(qe.Type.int64)).collect()


def test_round_exact_binary32(session):
    rng = random.Random(7319)
    sample = [struct.unpack("=f", struct.pack("=I", rng.getrandbits(32)))[0] for _ in range(256)]
    values = pa.array([-0., 1.25, -1.25, 2.675, 2**-149, -2**-127, 16777215,
                       float(2**63), 3.342e38, None, math.nan, math.inf, -math.inf, *sample], pa.float32())
    q = session.from_arrow(pa.record_batch({"x": values}))
    with localcontext() as ctx:
        ctx.prec = 205
        for digits in [-40, -38, -17, -1, 0, 1, 2, 9, 38, 45, 100]:
            result = pa.table(q.select(qe.col("x").round(digits)).collect())[0]
            assert result.type == pa.float32()
            for v, r in zip(values.to_pylist(), result.to_pylist(), strict=True):
                if v is not None and math.isfinite(v):
                    rounded = Decimal.from_float(v).quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP)
                    assert bits(r) == nearest_float32(rounded)
                else:
                    assert bits(r) == bits(v)


def test_group_and_join(session):
    data = pa.table({"x": pa.array([-0., 0., math.nan, math.nan, None, -1.], pa.float32()),
                     "id": list(range(6))})
    q = session.from_arrow(data.to_batches()[0])
    x = qe.col("x")
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("t", data)
        groups = q.group_by("x").agg(qe.count_rows().alias("n")).sort("x")
        actual = pa.table(groups.collect())
        assert actual[1].to_pylist() == [n for _, n in db.sql("select x,count(*) from t group by x order by x").fetchall()]
        assert [bits(v) for v in actual[0].to_pylist()] == list(map(bits, [-1., 0., math.nan, None]))
    assert pa.table(q.group_by().agg(x.count_distinct()).collect())[0][0].as_py() == 3
    right = session.from_arrow(pa.record_batch({"x": pa.array([0., math.nan], pa.float32())}))
    for how, ids in [("inner", [0, 1, 2, 3]), ("semi", [0, 1, 2, 3]), ("anti", [4, 5]),
                     ("left", list(range(6))), ("right", [0, 1, 2, 3]),
                     ("full", list(range(6))), ("cross", sorted(list(range(6)) * 2))]:
        joined = q.join(right, on=None if how == "cross" else "x", how=how)
        assert sorted(pa.table(joined.collect())["id"].to_pylist()) == ids


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("codec", ["uncompressed", "snappy", "zstd", "gzip", "lz4"])
@pytest.mark.parametrize("dictionary", [False, True])
def test_parquet(session, tmp_path, codec, dictionary):
    values = [-0., 0., math.nan, None] * 32 + [-math.inf, math.inf, 2**-149, None] * 32
    unique = pa.array(range(len(values)), pa.float32())
    table = pa.table({"x": pa.array(values, pa.float32()), "unique_value": unique})
    src, dst = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pq.write_table(table, src, compression="none" if codec == "uncompressed" else codec,
                   use_dictionary=dictionary, version="1.0" if dictionary else "2.6",
                   row_group_size=128, data_page_size=64)
    encodings = pq.read_metadata(src).row_group(0).column(0).encodings
    assert ("PLAIN_DICTIONARY" if dictionary else "PLAIN") in encodings
    session.scan_parquet(src).write_parquet(dst, compression=codec, row_group_rows=128, page_rows=32)
    with duckdb.connect(config={"threads": 1}) as db:
        for t in (pa.table(session.scan_parquet(dst).collect()), pq.read_table(dst), db.read_parquet(str(dst)).to_arrow_table()):
            assert t[0].type == pa.float32()
            assert list(map(bits, t[0].to_pylist())) == list(map(bits, values))
            assert t[1].combine_chunks().equals(unique)
    footer = pq.read_metadata(dst)
    assert footer.num_row_groups == 2
    for i in range(footer.num_row_groups):
        plain = footer.row_group(i).column(1)
        assert plain.physical_type == "FLOAT" and not plain.has_dictionary_page
        assert ("PLAIN" if codec == "uncompressed" else "BYTE_STREAM_SPLIT") in plain.encodings
        assert plain.statistics.min == i * 128 and plain.statistics.max == (i + 1) * 128 - 1
    chunk = footer.row_group(0).column(0)
    assert chunk.physical_type == "FLOAT" and "RLE_DICTIONARY" in chunk.encodings
    assert chunk.statistics.null_count == 32
    assert bits(chunk.statistics.min) == bits(-0.) and bits(chunk.statistics.max) == bits(0.)


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_group_pruning(session, tmp_path):
    path = tmp_path / "bounds.parquet"
    values = [-2., -1., 0., -0., math.nan, None, None, None]
    q = session.from_arrow(pa.record_batch({"x": pa.array(values, pa.float32())}))
    q.write_parquet(path, row_group_rows=2, page_rows=1)
    footer = pq.read_metadata(path)
    for i in [2, 3]:
        assert not footer.row_group(i).column(0).statistics.has_min_max
    x = qe.col("x")
    # A numeric bound cannot rule out NaNs, which sort after every number.
    above = session.scan_parquet(path).filter(x > 0.)
    assert list(map(bits, pa.table(above.collect())[0].to_pylist())) == [bits(math.nan)]
    with path.open("r+b") as file:
        for i in [0, 2, 3]:
            file.seek(footer.row_group(i).column(0).data_page_offset)
            file.write(b"\xff" * 8)
    scan = session.scan_parquet(path)
    for predicate in [x == -0., x == qe.lit_float32(0), (x >= 0.) & (x <= 0.)]:
        assert list(map(bits, pa.table(scan.filter(predicate).collect())[0].to_pylist())) == list(map(bits, [0., -0.]))
    with pytest.raises(ValueError):
        scan.collect()


def test_aggregates_and_window_peers(session):
    x = qe.col("x")
    vals = [2.**24, 1., -(2.**24), None, None]
    batch = pa.record_batch({"k": pa.array([0., -0., 0., None, None], pa.float32()),
                             "x": pa.array(vals, pa.float32())})
    q = session.from_arrow(batch)
    aggs = [x.sum().alias("s"), x.avg().alias("a"), x.min().alias("lo"), x.max().alias("hi"), x.count().alias("n")]
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("t", batch)
        for group in [False, True]:
            result = pa.table((q.group_by("k").agg(*aggs).sort("k") if group else q.select(*aggs)).collect())
            expected = db.sql("select " + ("k, " if group else "") + "sum(x),avg(x),min(x),max(x),count(x) from t" +
                              (" group by k order by k" if group else "")).fetchall()
            assert list(zip(*(a.to_pylist() for a in result.columns), strict=True)) == expected
            assert result["s"].type == result["a"].type == pa.float64()
            assert result["lo"].type == result["hi"].type == pa.float32()
        win = q.window(qe.row_number().alias("n"), qe.rank().alias("r"), qe.dense_rank().alias("d"),
                       x.lag(default=-1.).alias("prev"), x.sum().alias("s"), partition_by="k", order_by="x")
        got = pa.table(win.collect())
        db.register("actual", got)
        expected = "select *, row_number() over w, rank() over w, dense_rank() over w, lag(x,1,-1) over w, sum(x) over w from t window w as (partition by k order by x)"
        assert not db.sql(f"({expected}) except all from actual").fetchall()
    with pytest.raises(ValueError):
        q.select(qe.lit("invalid").cast(qe.Type.float32)).collect()


@pytest.mark.parametrize("desc,first", [(False, True), (False, False), (True, True), (True, False)])
def test_topk(session, desc, first):
    vals = [math.nan, None, -0., 0., -math.inf, math.inf, -2., math.nan, 3.]
    batch = pa.record_batch({"x": pa.array(vals, pa.float32()), "i": range(len(vals))})
    q = session.from_arrow(batch).sort(qe.SortKey("x", descending=desc, nulls_first=first)).limit(5, 2)
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("t", batch)
        order = ("desc" if desc else "asc") + (" nulls first" if first else " nulls last")
        assert pa.table(q.collect())["i"].to_pylist() == [i for i, in db.sql(
            f"select i from t order by x {order}, i limit 5 offset 2").fetchall()]


def test_cast_midpoint_and_overflow(session):
    # Just above the midpoint between 1.0 and the next representable Float32.
    above = Decimal("1.0000000596046447753906250000000000001")
    q = session.from_arrow(pa.record_batch({"x": pa.array([above], pa.decimal128(38, 37))}))
    assert bits(pa.table(q.select(qe.col("x").cast(qe.Type.float32)).collect())[0][0].as_py()) == bits(1 + 2.**-23)
    with pytest.raises(ValueError):
        q.select(qe.lit(1e300).cast(qe.Type.float32)).collect()


def test_scaled_decimal_from_float(session):
    target = qe.Type.decimal128(38, 30)
    values = pa.array([1.25, -19.75, 2.**-42, 2.**-149, None], pa.float32())
    q = session.from_arrow(pa.record_batch({"x": values}))
    with localcontext() as ctx:
        ctx.prec = 180
        expected = [None if v is None else Decimal.from_float(v).quantize(Decimal("1e-30"), rounding="ROUND_DOWN")
                    for v in values.to_pylist()]
    assert pa.table(q.select(qe.col("x").cast(target)).collect())[0].to_pylist() == expected


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_full_precision_decimal_to_float32(session, tmp_path):
    maximum = Decimal("9" * 37 + ".9")
    values = [maximum.copy_negate(), Decimal(0), None, maximum]
    table = pa.table({"value": pa.array(values, pa.decimal128(38, 1))})
    path = tmp_path / "decimals.parquet"
    pq.write_table(table, path)
    for query in [session.from_arrow(table), session.scan_parquet(path)]:
        result = pa.table(query.select(qe.col("value").cast(qe.Type.float32)).collect())[0]
        assert result.type == pa.float32()
        assert result.combine_chunks().view(pa.uint32()).to_pylist() == [0xfcf0bdc2, 0, None, 0x7cf0bdc2]


def test_text_cast(session):
    values = [" +1.25 ", "-0", "1e-100", "-inf", "nan", None]
    q = session.from_arrow(pa.record_batch({"s": values}))
    out = pa.table(q.select(qe.col("s").cast(qe.Type.float32)).collect())[0]
    assert list(map(bits, out.to_pylist())) == list(map(bits, [1.25, -0., 0., -math.inf, math.nan, None]))
    for text in ["", " ", "3.5junk", "3\x00", "1e80"]:
        with pytest.raises(ValueError):
            q.select(qe.lit(text).cast(qe.Type.float32)).collect()
