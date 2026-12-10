"""Strict binary operators across nullable numeric, boolean and date inputs."""
from datetime import date
from decimal import Decimal, ROUND_HALF_UP, localcontext
import math
import os

import pyarrow as pa
import pytest
import quixote as qe

from runtime_factory import make_runtime


@pytest.mark.parametrize("contexts", [1, 4])
def test_subtraction_and_inequality_with_slices_tails_and_reductions(contexts):
    low, high = -(2**63), 2**63 - 1
    pattern = pa.record_batch({
        "x": pa.array([low, high, 0, None, 7], pa.int64()),
        "y": pa.array([1, -1, low, 5, None], pa.int64()),
        "b": pa.array([True, False, None, True, False]),
        "d": pa.array([-1, 0, 1, None, 2], pa.date32()),
    })
    # A sliced input crosses the 32K morsel boundary and ends on a partial bitmap.
    batch = pa.concat_batches([pattern] * 6555).slice(3)
    with make_runtime(cpu_threads=4, memory_limit="32 MiB") as runtime, qe.Session(
        runtime, query_memory_limit="16 MiB"
    ) as session:
        query = session.from_arrow(batch)
        expressions = [
            (qe.col("x") - qe.col("y")).alias("difference"),
            (10 - qe.col("x")).alias("reverse"),
            (qe.col("x") != qe.col("y")).alias("different"),
            (qe.col("b") != True).alias("flag"),
            (qe.col("d") != date(1970, 1, 1)).alias("day"),
        ]
        projected = query.select(*expressions)
        expected = {
            "difference": ([high, low, low, None, None] * 6555)[3:],
            "reverse": ([low + 10, 11 - 2**63, 10, None, 3] * 6555)[3:],
            "different": ([True, True, True, None, None] * 6555)[3:],
            "flag": ([False, True, None, False, True] * 6555)[3:],
            "day": ([True, False, True, None, True] * 6555)[3:],
        }
        assert pa.table(projected.collect(max_contexts=contexts)).to_pydict() == expected
        with projected.stream(max_contexts=contexts) as stream:
            held = list(stream)
        assert pa.Table.from_batches([pa.record_batch(b) for b in held]).to_pydict() == expected
        summary = query.filter(qe.col("x") != qe.col("y")).select(
            (qe.col("x") - qe.col("y")).count().alias("n"), qe.count_rows().alias("rows")
        ).collect(max_contexts=contexts)
        assert pa.table(summary).to_pydict() == {"n": [19662], "rows": [19662]}


def test_decimal_subtraction_precision_scale_and_cancellation():
    batch = pa.record_batch({"d": pa.array(
        [Decimal("1.23"), Decimal("-2.34"), None, Decimal("0.00")], pa.decimal128(7, 2)
    )})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(batch)
        projected = query.select(
            (qe.col("d") - Decimal("0.23")).alias("same"),
            (qe.col("d") - Decimal("0.001")).alias("scaled"),
            (Decimal("2.0") - qe.col("d")).alias("reverse"),
            (qe.col("d") != Decimal("1.230")).alias("different"),
        )
        assert projected.schema.fields[0].type == qe.Type.decimal128(8, 2)
        assert projected.schema.fields[1].type == qe.Type.decimal128(9, 3)
        assert pa.table(projected.collect()).to_pydict() == {
            "same": [Decimal("1.00"), Decimal("-2.57"), None, Decimal("-0.23")],
            "scaled": [Decimal("1.229"), Decimal("-2.341"), None, Decimal("-0.001")],
            "reverse": [Decimal("0.77"), Decimal("4.34"), None, Decimal("2.00")],
            "different": [False, True, None, True],
        }
        large = qe.lit(Decimal("18000000000000000000000000000000000000"))
        smaller = qe.lit(Decimal("9000000000000000000000000000000000000.0"))
        answer = query.select((large - smaller).alias("value")).collect()
        assert pa.table(answer).to_pydict() == {"value": [
            Decimal("9000000000000000000000000000000000000.0")
        ] * 4}


def test_checked_subtraction_ignores_null_and_filtered_rows():
    maximum = Decimal("99999999999999999999999999999999999999")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        batch = pa.record_batch({"d": pa.array([maximum, Decimal("1")], pa.decimal128(38, 0)),
                                 "x": [0, 1]})
        query = session.from_arrow(batch)
        with pytest.raises(ValueError, match="overflow"):
            query.select(qe.col("d") - Decimal("-1")).collect()
        result = query.filter(qe.col("x") != 0).select(qe.col("d") - Decimal("-1")).collect()
        assert pa.table(result).column(0).to_pylist() == [Decimal("2")]
        nulls = session.from_arrow(pa.record_batch({
            "d": pa.array([None, None], pa.decimal128(38, 0))}))
        overflow = qe.lit(maximum) - Decimal("-1")
        output = nulls.select(
            (overflow - qe.col("d")).alias("left"),
            (qe.col("d") - overflow).alias("right"),
            (overflow != qe.col("d")).alias("different"),
        ).collect()
        assert pa.table(output).to_pydict() == {
            "left": [None, None], "right": [None, None], "different": [None, None]}
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


def test_binding_rejects_implicit_casts_and_truth_testing():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.record_batch({"x": [1], "b": [True],
            "d": pa.array([0], pa.date32())}))
        for expression in [qe.col("b") - True, qe.col("d") - date(1970, 1, 1),
                           qe.col("x") - Decimal("1"), qe.col("x") != True]:
            with pytest.raises(TypeError):
                query.select(expression)
        with pytest.raises(TypeError, match="truth value"):
            bool(qe.col("x") != 0)


def test_empty_and_all_null_subtraction():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        for values, expected in [([], []), ([None, None], [None, None])]:
            query = session.from_arrow(pa.record_batch({"x": pa.array(values, pa.int64())}))
            result = query.select((qe.col("x") - 1).alias("x"),
                                  (qe.col("x") != 1).alias("b")).collect()
            assert pa.table(result).to_pydict() == {"x": expected, "b": expected}


def test_subtraction_composes_with_grouping_and_inequality_filter():
    batch = pa.record_batch({"key": [1, 1, 2, 2, None, None],
                             "x": [3, None, 10, 11, 4, 5], "y": [1, 9, 2, None, 4, 6]})
    with make_runtime() as runtime, qe.Session(runtime) as session:
        result = session.from_arrow(batch).filter(qe.col("x") != qe.col("y")).group_by("key").agg(
            (qe.col("x") - qe.col("y")).sum().alias("total"), qe.count_rows().alias("rows")
        ).collect()
    rows = {row["key"]: (row["total"], row["rows"]) for row in pa.table(result).to_pylist()}
    assert rows == {1: (2, 1), 2: (8, 1), None: (-1, 1)}


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
def test_parquet_narrow_decimal_subtraction_and_inequality(tmp_path):
    import pyarrow.parquet as pq

    path = tmp_path / "decimals.parquet"
    table = pa.table({"x": pa.array([Decimal("1.23"), None, Decimal("-4.56")], pa.decimal128(7, 2)),
                      "y": pa.array([Decimal("0.123"), Decimal("2.000"), Decimal("-4.560")], pa.decimal128(16, 3))})
    pq.write_table(table, path, compression="zstd", use_dictionary=True)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(path).filter(qe.col("x") != qe.col("y")).select(
            (qe.col("x") - qe.col("y")).alias("difference"))
        assert pa.table(query.collect()).to_pydict() == {"difference": [Decimal("1.107")]}


@pytest.mark.parametrize("dtype,first,second", [
    (pa.int32(), 1, -2), (pa.int64(), -3, 4), (pa.float64(), 1.25, -0.5),
    (pa.bool_(), False, True), (pa.date32(), -1, 1),
    (pa.decimal128(9, 2), Decimal("-3.10"), Decimal("2.99")),
    (pa.string(), "", "雪"), (pa.binary(), b"", b"\xff\x00"),
    (pa.timestamp("us"), -1, 5), (pa.timestamp("us", "UTC"), 7, -8),
])
def test_coalesce_strict_types_nullability_and_order(dtype, first, second):
    schema = pa.schema([pa.field("a", dtype), pa.field("b", dtype),
                        pa.field("c", dtype, nullable=False)])
    data = pa.record_batch([[None, first, None, None], [None, second, second, None],
                            [first, first, first, first]], schema=schema).slice(1)
    a, b, c = (qe.col(name) for name in schema.names)
    with make_runtime() as rt, qe.Session(rt) as s:
        query = s.from_arrow(data).select(qe.coalesce(a, b).alias("ab"), qe.coalesce(a, b, c).alias("abc"))
        assert [field.nullable for field in query.schema.fields] == [True, False]
        result = pa.table(query.collect())
        assert result[0].combine_chunks().equals(pa.array([first, second, None], dtype))
        assert result[1].combine_chunks().equals(pa.array([first, second, first], dtype))


def test_coalesce_rejects_mixed_types_and_ignores_unused_errors():
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(pa.record_batch({"x": [-(1 << 63), 9], "b": [1, None]}))
        x, b = qe.col("x"), qe.col("b")
        assert pa.table(q.select(qe.coalesce(b, x.abs())).collect())[0].to_pylist() == [1, 9]
        for args in [(), (x,)]:
            with pytest.raises(ValueError):
                qe.coalesce(*args)
        assert pa.table(q.select(qe.coalesce(x, x.cast(qe.Type.int32))).collect())[0].type == pa.int64()
        assert pa.table(q.select(qe.coalesce(x, 1.0)).collect())[0].type == pa.float64()
        for expr in [qe.coalesce(Decimal("1.10"), Decimal("1.1")),
                     qe.coalesce(x.cast(qe.Type.timestamp("us")), x.cast(qe.Type.timestamp("us", tz="UTC")))]:
            with pytest.raises(TypeError):
                q.select(expr)


@pytest.mark.parametrize("dtype", [pa.float64(), pa.decimal128(7, 3)])
def test_scalar_math_matches_duckdb(dtype):
    import duckdb

    numbers = ["-125.500", "-1.250", "-0.500", "0.000", "0.500", "1.250", "125.500"]
    values = [Decimal(n) for n in numbers] if pa.types.is_decimal(dtype) else [float(n) for n in numbers]
    batch = pa.record_batch({"v": pa.array([None, *values, None], dtype)}).slice(1)
    with make_runtime() as rt, qe.Session(rt) as s, duckdb.connect() as db:
        db.register("numbers", batch)
        v = qe.col("v")
        exprs = [v.abs(), v.floor(), v.ceil(), v.round()]
        sql = ["abs(v)", "floor(v)", "ceil(v)", "round(v)"]
        precisions = [-100, -2, -1, 1, 6]
        if pa.types.is_decimal(dtype):
            precisions.append(100)  # DuckDB 2.0.1 changes the Float64 value 125.5 here.
        for digits in precisions:
            exprs.append(v.round(digits=digits))
            sql.append(f"round(v, {digits})")
        actual = pa.table(s.from_arrow(batch).select(*exprs).collect())
        expected = db.sql("select " + ", ".join(sql) + " from numbers").to_arrow_table()
        for a, b in zip(actual.columns, expected.columns, strict=True):
            assert a.to_pylist() == b.to_pylist()
            if pa.types.is_decimal(dtype):
                assert a.type.scale == b.type.scale


@pytest.mark.parametrize("dtype,bits", [(pa.int32(), 32), (pa.int64(), 64)])
def test_checked_abs_boundary_and_selected_rows(dtype, bits):
    minimum = -(1 << (bits - 1))
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(pa.record_batch({"v": pa.array([minimum, minimum + 1, None], dtype)}))
        v = qe.col("v")
        with pytest.raises(ValueError, match="overflow"):
            q.select(v.abs()).collect()
        assert pa.table(q.limit(2, 1).select(v.abs()).collect())[0].to_pylist() == [-minimum - 1, None]
        with pytest.raises(TypeError):
            q.select(v.is_null().abs())


def test_decimal_round_extreme_digits_and_precision():
    high = Decimal("9" * 38)
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(pa.record_batch({"v": pa.array([high, high.copy_negate(), None], pa.decimal128(38, 0))}))
        v = qe.col("v")
        for digits in [-1, -38]:
            with pytest.raises(ValueError, match="overflow"):
                q.select(v.round(digits)).collect()
        out = pa.table(q.select(v.round(-(1 << 31)).alias("zero"), v.round((1 << 31) - 1).alias("same"),
                                v.abs().alias("magnitude")).collect())
        assert out.to_pydict() == {"zero": [0, 0, None], "same": [high, high.copy_negate(), None],
                                   "magnitude": [high, high, None]}


def test_round_requires_signed_integer_digits():
    for bad in [True, False, 1.5, "1", 1 << 31, -(1 << 31) - 1]:
        with pytest.raises((TypeError, OverflowError)):
            qe.col("v").round(bad)
        with pytest.raises((TypeError, OverflowError)):
            qe.col("v").trunc(bad)


def test_python_math_expressions():
    batch = pa.record_batch({
        "i": pa.array([7, -7, 0, 123, None], pa.int64()),
        "d": pa.array([4.0, -3.78, 0.0, float("nan"), None], pa.float64()),
        "dec": pa.array([Decimal("7.50"), Decimal("-7.50"), Decimal("0.00"), Decimal("123.45"), None], pa.decimal128(10, 2)),
    })
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(batch)
        res = pa.table(q.select(
            qe.col("d").sqrt().alias("sqrt"),
            qe.col("i").power(2).alias("pow"),
            qe.col("d").exp().alias("exp"),
            qe.col("d").ln().alias("ln"),
            qe.col("d").log10().alias("log10"),
            qe.col("d").log2().alias("log2"),
            qe.col("i").sign().alias("sgn_i"),
            qe.col("d").sign().alias("sgn_d"),
            qe.col("dec").sign().alias("sgn_dec"),
            qe.col("d").trunc().alias("trunc_d0"),
            qe.col("d").trunc(1).alias("trunc_d1"),
            qe.col("i").trunc(-1).alias("trunc_i"),
            qe.col("dec").trunc(1).alias("trunc_dec"),
            qe.col("i").int_divide(2).alias("idiv"),
            (qe.col("dec") % qe.lit(Decimal("2.00"))).alias("dec_mod"),
        ).collect()).to_pydict()
        assert res["sqrt"][0] == 2.0 and math.isnan(res["sqrt"][1]) and res["sqrt"][2] == 0.0 and res["sqrt"][4] is None
        assert res["pow"] == [49.0, 49.0, 0.0, 15129.0, None]
        assert res["exp"][2] == 1.0 and math.isnan(res["exp"][3]) and res["exp"][4] is None
        assert math.isclose(res["ln"][0], math.log(4.0)) and math.isnan(res["ln"][1]) and res["ln"][2] == float("-inf")
        assert math.isclose(res["log10"][0], math.log10(4.0)) and res["log10"][2] == float("-inf")
        assert res["log2"][0] == 2.0 and res["log2"][2] == float("-inf")
        assert res["sgn_i"] == [1, -1, 0, 1, None]
        assert res["sgn_d"] == [1, -1, 0, 0, None]
        assert res["sgn_dec"] == [1, -1, 0, 1, None]
        assert res["trunc_d0"][:3] == [4.0, -3.0, 0.0] and math.isnan(res["trunc_d0"][3]) and res["trunc_d0"][4] is None
        assert res["trunc_d1"][:3] == [4.0, -3.7, 0.0] and res["trunc_d1"][4] is None
        assert res["trunc_i"] == [0, 0, 0, 120, None]
        assert res["trunc_dec"] == [Decimal("7.5"), Decimal("-7.5"), Decimal("0.0"), Decimal("123.4"), None]
        assert res["idiv"] == [3, -3, 0, 61, None]
        assert res["dec_mod"] == [Decimal("1.50"), Decimal("-1.50"), Decimal("0.00"), Decimal("1.45"), None]

        # Non-numeric types fail at bind time.
        str_q = s.from_arrow(pa.record_batch({"s": pa.array(["a"])}))
        for expr in [
            qe.col("s").sqrt(), qe.col("s").ln(), qe.col("s").log10(), qe.col("s").log2(),
            qe.col("s").exp(), qe.col("s").sign(), qe.col("s").trunc(),
            qe.col("s").power(2), qe.col("s").int_divide(2),
        ]:
            with pytest.raises(TypeError):
                str_q.select(expr).collect()


def test_python_greatest_and_least():
    batch = pa.record_batch({
        "a": pa.array([1, None, None, 10], pa.int32()),
        "b": pa.array([5, 2, None, 4], pa.int64()),
        "c": pa.array([3.5, float("nan"), None, -1.0], pa.float64()),
        "s1": pa.array(["b", None, None, "z"], pa.string()),
        "s2": pa.array(["a", "m", None, "y"], pa.string()),
        "d1": pa.array([Decimal("1.5"), None, None, Decimal("-2.0")], pa.decimal128(4, 1)),
        "d2": pa.array([Decimal("1.25"), Decimal("0.50"), None, Decimal("-2.50")], pa.decimal128(5, 2)),
        "b1": pa.array([True, False, None, False]),
        "b2": pa.array([False, True, None, False]),
    })
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(batch)
        res = pa.table(q.select(
            qe.greatest(qe.col("a"), qe.col("b")).alias("gi"),
            qe.least(qe.col("a"), qe.col("b")).alias("li"),
            qe.greatest(qe.col("a"), qe.col("c")).alias("gf"),
            qe.least(qe.col("a"), qe.col("c")).alias("lf"),
            qe.greatest(qe.col("s1"), qe.col("s2")).alias("gs"),
            qe.least(qe.col("s1"), qe.col("s2")).alias("ls"),
            qe.greatest(qe.col("d1"), qe.col("d2")).alias("gd"),
            qe.least(qe.col("d1"), qe.col("d2")).alias("ld"),
            qe.greatest(qe.col("b1"), qe.col("b2")).alias("gb"),
            qe.least(qe.col("b1"), qe.col("b2")).alias("lb"),
        ).collect()).to_pydict()
        assert res["gi"] == [5, 2, None, 10]
        assert res["li"] == [1, 2, None, 4]
        assert res["gf"][0] == 3.5 and math.isnan(res["gf"][1]) and res["gf"][2] is None and res["gf"][3] == 10.0
        assert res["lf"][0] == 1.0 and math.isnan(res["lf"][1]) and res["lf"][2] is None and res["lf"][3] == -1.0
        assert res["gs"] == ["b", "m", None, "z"]
        assert res["ls"] == ["a", "m", None, "y"]
        assert res["gd"] == [Decimal("1.50"), Decimal("0.50"), None, Decimal("-2.00")]
        assert res["ld"] == [Decimal("1.25"), Decimal("0.50"), None, Decimal("-2.50")]
        assert res["gb"] == [True, True, None, False]
        assert res["lb"] == [False, False, None, False]

        with pytest.raises((TypeError, ValueError)):
            qe.greatest(qe.col("a"))
        with pytest.raises((TypeError, ValueError)):
            qe.least(qe.col("a"))
        with pytest.raises(TypeError):
            q.select(qe.greatest(qe.col("a"), qe.col("s1"))).collect()
        nested_q = s.from_arrow(pa.record_batch({"x": pa.array([[1], [2]]), "y": pa.array([[3], [4]])}))
        with pytest.raises(TypeError):
            nested_q.select(qe.greatest(qe.col("x"), qe.col("y"))).collect()


@pytest.mark.parametrize("digits", [309, 314, 323])
def test_round_subnormal_float64(digits):
    # Construct each input directly from decimal text, including subnormals.
    small = max(float(f"1e-{digits + 1}"), math.ulp(0.0))
    halfway = float(f"8e-{digits + 1}")
    unit = float(f"1e-{digits}")
    values = [small, -small, halfway, -halfway, 1.0, 1e308, float("inf"), float("-inf"), float("nan"), None]
    with make_runtime() as rt, qe.Session(rt) as session:
        query = session.from_arrow(pa.record_batch({"x": pa.array(values, pa.float64())}))
        actual = pa.table(query.select(qe.col("x").round(digits)).collect())[0].to_pylist()
    assert actual[:8] == [0.0, -0.0, unit, -unit, 1.0, 1e308, float("inf"), float("-inf")]
    assert math.copysign(1.0, actual[1]) == -1.0
    assert math.isnan(actual[8]) and actual[9] is None



@pytest.mark.parametrize("digits,value,expected", [
    (309, 1.6044497325619615e-294, 1.604449732561961e-294),
    (314, 3.717224755468287e-299, 3.717224755468287e-299),
    (323, 4.3052648789141413e-308, 4.305264878914141e-308),
])
def test_round_preserves_precision_near_float64_decimal_boundary(digits, value, expected):
    with make_runtime() as rt, qe.Session(rt) as session:
        q = session.from_arrow(pa.record_batch({"x": [value, -value]}))
        assert pa.table(q.select(qe.col("x").round(digits)).collect())[0].to_pylist() == [expected, -expected]


@pytest.mark.parametrize("digits", [-309, -308, -17, -2, -1, 0, 1, 2, 15, 22, 23, 100, 308])
def test_round_float64_exact_value_and_neighbors(digits):
    magnitudes = [
        9007199254740991.0, 4503599627370495.5, 2251799813685247.75,
        562949953421312.125, 70368744177664.0625,
        math.nextafter(450359962737049.25, 0.0), 450359962737049.25,
        math.nextafter(450359962737049.25, math.inf),
        math.nextafter(1.25, 0.0), 1.25, math.nextafter(1.25, math.inf),
        2.675, 0.15, 0.0, 99.5, 125.5, 995.0, 150.0, 1.25e17,
        math.nextafter(1e308, 0.0), math.nextafter(math.inf, 0.0),
    ]
    values = [signed for x in magnitudes for signed in (x, -x)]
    with localcontext() as ctx:
        ctx.prec = 1000
        quantum = Decimal(1).scaleb(-digits)
        expected = [float(Decimal.from_float(x).quantize(quantum, rounding=ROUND_HALF_UP))
                    for x in values]
    with make_runtime() as rt, qe.Session(rt) as session:
        q = session.from_arrow(pa.record_batch({"x": values + [math.inf, -math.inf, math.nan, None]}))
        actual = pa.table(q.select(qe.col("x").round(digits)).collect())[0].to_pylist()
    for x, result, want in zip(values, actual[:-4], expected, strict=True):
        assert result.hex() == want.hex(), (x, digits, result, want)
    assert actual[-4:-2] == [math.inf, -math.inf]
    assert math.isnan(actual[-2]) and actual[-1] is None


@pytest.mark.parametrize("dtype", [pa.int8(), pa.int16(), pa.int32(), pa.int64(),
                                   pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64()])
def test_integer_modulo_boundaries_and_null_divisor(dtype):
    signed = pa.types.is_signed_integer(dtype)
    extreme = -(1 << (dtype.bit_width-1)) if signed else (1 << dtype.bit_width)-1
    nums = [extreme, -7 if signed else 7, 7, None, 1]
    divs = [-1 if signed else 2, 3, -3 if signed else 3, 0, None]
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(pa.table({"a": pa.array(nums, dtype), "b": pa.array(divs, dtype)}))
        a, b = qe.col("a"), qe.col("b")
        projected = pa.table(q.select((a % b).alias("op"), a.modulo(b).alias("fn")).collect())
        want = pa.array([0 if signed else 1, -1 if signed else 1, 1, None, None], dtype)
        assert all(column.combine_chunks().equals(want) for column in projected.columns)
        small = s.from_arrow(pa.record_batch({"x": [3, -3]}))
        assert pa.table(small.select(7 % qe.col("x")).collect())[0].to_pylist() == [1, 1]
        with pytest.raises(ValueError, match="division by zero"):
            small.select(qe.col("x") % 0).collect()


def test_float_modulo_and_null_if_promotion():
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(pa.table({"a": pa.array([-5.5, float("nan"), -0., 4.], pa.float32()),
                                   "b": pa.array([2., float("nan"), 0., None], pa.float32())}))
        a, b = qe.col("a"), qe.col("b")
        table = pa.table(q.select((a % b).alias("r"), (a % 2).alias("d"),
                                  qe.null_if(a, b).alias("n"), qe.null_if(a, 4).alias("p")).collect())
        assert table["r"].type == pa.float32() and table["d"].type == pa.float64()
        remainder = table["r"].to_pylist()
        assert remainder[0] == -1.5 and all(math.isnan(v) for v in remainder[1:3]) and remainder[3] is None
        assert table["n"].to_pylist() == [-5.5, None, None, 4.]
        assert table["p"].type == pa.float64() and table["p"].to_pylist()[-1] is None


def test_replace_and_split_part_duckdb():
    import duckdb
    data = pa.table({"v": ["aaaaa", "étéé", "😀😀b😀", "", None, "a\x00b"]})
    v = qe.col("v")
    with make_runtime() as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1}) as db:
        db.register("t", data)
        q = s.from_arrow(data.to_batches()[0])
        for delim in ("aa", "é", "😀", "", "\x00"):
            for new in ("x", "", "😀🌍"):
                want = db.execute("select replace(v, ?, ?) from t", [delim, new]).fetchall()
                assert pa.table(q.select(v.replace(delim, new)).collect())[0].to_pylist() == [r[0] for r in want]
            for i in (-5, -2, -1, 0, 1, 2, 5):
                want = db.execute("select split_part(v, ?, ?) from t", [delim, i]).fetchall()
                result = pa.table(q.select(v.split_part(delim, i)).collect())[0]
                assert result.to_pylist() == [r[0] for r in want]
        assert pa.table(q.select(v.split_part("a", -(2**63))).collect())[0].to_pylist() == [""]*4 + [None, ""]
        masked = pa.table(q.select(qe.null_if(v, "a\x00b")).collect())[0]
        assert masked.to_pylist() == ["aaaaa", "étéé", "😀😀b😀", "", None, None]


def test_modulo_errors_only_on_selected_valid_rows():
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(pa.record_batch({"a": [5, None, 7], "b": [0, 0, 2], "use": [False, True, True]}))
        rem = qe.col("a") % qe.col("b")
        result = pa.table(q.select(qe.if_else(qe.col("use"), rem, 42)).collect())
        assert result[0].to_pylist() == [42, None, 1]
        assert pa.table(q.filter(qe.col("use")).select(rem).collect())[0].to_pylist() == [None, 1]


def test_null_if_compares_decimals_before_rescaling():
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(pa.record_batch({"v": pa.array([Decimal("1.20"), Decimal("-3.45"), None],
                                                          pa.decimal128(7, 2))}))
        result = pa.table(q.select(qe.null_if(qe.col("v"), Decimal("1.200"))).collect())[0]
        assert result.type == pa.decimal128(8, 3)
        assert result.to_pylist() == [None, Decimal("-3.450"), None]
        mixed = pa.table(q.select(qe.col("v") % 2.0).collect())[0]
        assert mixed.type == pa.float64()
        assert mixed.to_pylist() == pytest.approx([1.2, -1.45, None])


# A function that builds a string for each row keeps the row's storage for the next
# batch. A batch of long strings, then short ones, then a different number of rows
# must not leave any of an earlier batch's bytes in a later result.
@pytest.mark.parametrize("contexts", [1, 4])
def test_built_strings_do_not_keep_bytes_of_an_earlier_batch(contexts):
    import re
    def batch(first, rows, length):
        s = [None if i % 11 == 3 else ("Ab" * length + str(i))[:length + (i % 5)] for i in range(first, first + rows)]
        return pa.record_batch({
            "id": pa.array(range(first, first + rows), pa.int64()),
            "s": pa.array(s, pa.string()),
            "t": pa.array([None if i % 7 == 2 else "x" * (i % 3) for i in range(first, first + rows)], pa.string()),
            "n": pa.array([i * 7919 % 100003 - 50000 for i in range(first, first + rows)], pa.int64()),
        })
    # Long strings (over a kilobyte in some rows), then short, then long again in fewer rows.
    batches = [batch(0, 4000, 700), batch(4000, 5000, 3), batch(9000, 700, 40), batch(9700, 3000, 0)]
    table = pa.Table.from_batches(batches)
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        session.register("src", table)
        got = pa.table(session.sql(
            "SELECT id, upper(s) AS u, lower(s) AS l, replace(s, 'b', 'xyz') AS r, "
            "regexp_replace(s, 'A+', '', 'g') AS g, s || t AS c, concat_ws('-', s, t) AS w, "
            "CAST(n AS VARCHAR) AS f FROM src WHERE id % 3 <> 1 ORDER BY id").collect()).to_pylist()
    rows = [row for row in table.to_pylist() if row["id"] % 3 != 1]
    assert len(got) == len(rows)
    for out, row in zip(got, rows):
        s, t = row["s"], row["t"]
        assert out["id"] == row["id"]
        assert out["u"] == (None if s is None else s.upper())
        assert out["l"] == (None if s is None else s.lower())
        assert out["r"] == (None if s is None else s.replace("b", "xyz"))
        assert out["g"] == (None if s is None else re.sub("A+", "", s))
        assert out["c"] == (None if s is None or t is None else s + t)
        assert out["w"] == "-".join(part for part in (s, t) if part is not None)
        assert out["f"] == str(row["n"])
