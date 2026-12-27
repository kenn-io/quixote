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
    low, high = -(2**63) + 1, 2**63 - 2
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
            (-1 - qe.col("x")).alias("reverse"),
            (qe.col("x") != qe.col("y")).alias("different"),
            (qe.col("b") != True).alias("flag"),
            (qe.col("d") != date(1970, 1, 1)).alias("day"),
        ]
        projected = query.select(*expressions)
        expected = {
            "difference": ([low - 1, high + 1, -low, None, None] * 6555)[3:],
            "reverse": ([-1 - low, -1 - high, -1, None, -8] * 6555)[3:],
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


def test_round_keeps_the_type_of_an_integer():
    batch = pa.record_batch({"b": pa.array([2**53 + 1, -15, None], pa.int64()), "u": pa.array([249, 5, None], pa.uint8())})
    b, u = qe.col("b"), qe.col("u")
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(batch)
        result = pa.table(q.select(b.round(), b.round(2).alias("same"), b.round(-1).alias("tens"), u.round(-1).alias("small")).collect())
        assert result == pa.table({"round(b, 0)": batch["b"], "same": batch["b"], "tens": pa.array([2**53 - 2, -20, None], pa.int64()),
                                   "small": pa.array([250, 10, None], pa.uint8())})
        with pytest.raises(ValueError, match="round overflow: a result does not fit uint8"):
            q.select(u.round(-1).round(-2)).collect()  # 249, 250, 300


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
        nested_q = s.from_arrow(pa.table({"x": pa.array([[1], [4]]), "y": pa.array([[3], [2, 5]]), "n": [1, 2]}))
        with pytest.raises(TypeError):
            nested_q.select(qe.greatest(qe.col("x"), qe.col("n")))
        assert pa.table(nested_q.select(qe.greatest(qe.col("x"), qe.col("y")).alias("g")).collect())["g"].to_pylist() == [[3], [4]]


def test_python_try_cast():
    schema = pa.schema([
        pa.field("i", pa.int64(), nullable=False),
        pa.field("d", pa.float64(), nullable=True),
        pa.field("dec", pa.decimal128(6, 2), nullable=True),
        pa.field("s", pa.string(), nullable=True),
        pa.field("ls", pa.large_string(), nullable=True),
    ])
    batch = pa.record_batch([
        pa.array([10, 1000, -1, 127], pa.int64()),
        pa.array([3.7, float("nan"), float("inf"), 1e300], pa.float64()),
        pa.array([Decimal("12.34"), Decimal("999.99"), Decimal("-5.00"), None], pa.decimal128(6, 2)),
        pa.array(["42", "2.5", "999", None], pa.string()),
        pa.array(["1.5", "bad", "1e100", None], pa.large_string()),
    ], schema=schema)
    with make_runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(batch)
        res = pa.table(q.select(
            qe.col("i").try_cast(qe.Type.int8).alias("i_i8"),
            qe.col("i").try_cast(qe.Type.uint8).alias("i_u8"),
            qe.col("d").try_cast(qe.Type.int64).alias("d_i64"),
            qe.col("d").try_cast(qe.Type.float32).alias("d_f32"),
            qe.col("dec").try_cast(qe.Type.decimal128(4, 2)).alias("dec_narrow"),
            qe.col("s").try_cast(qe.Type.int8).alias("s_i8"),
            qe.col("ls").try_cast(qe.Type.float32).alias("ls_f32"),
        ).collect())
        assert res.schema.field("i_i8").nullable
        d = res.to_pydict()
        assert d["i_i8"] == [10, None, -1, 127]
        assert d["i_u8"] == [10, None, None, 127]
        # An integer from text needs whole digits ("2.5" -> None).
        assert d["d_i64"] == [4, None, None, None]
        assert abs(d["d_f32"][0] - 3.7) < 1e-6 and math.isnan(d["d_f32"][1]) and math.isinf(d["d_f32"][2]) and d["d_f32"][3] is None
        assert d["dec_narrow"] == [Decimal("12.34"), None, Decimal("-5.00"), None]
        assert d["s_i8"] == [42, None, None, None]
        assert d["ls_f32"] == [1.5, None, None, None]

        # Sliced batch with offset > 0 preserves validity alignment.
        sliced = pa.table(s.from_arrow(batch.slice(1)).select(
            qe.col("i").try_cast(qe.Type.int8).alias("i_i8"),
            qe.col("s").try_cast(qe.Type.int8).alias("s_i8"),
        ).collect()).to_pydict()
        assert sliced == {"i_i8": [None, -1, 127], "s_i8": [None, None, None]}

        # Inner expression errors propagate through try_cast.
        with pytest.raises(ValueError):
            q.select((qe.col("i") % 0).try_cast(qe.Type.int8)).collect()


def test_casts_round_as_in_sql_or_truncate():
    table = pa.table({
        "f": [0.29, -0.29, 0.125, 2.5, -3.5], "s": ["0.295", "-0.295", "1", "2.5", "x"],
        "d": pa.array([Decimal(x) for x in ("0.29", "-0.25", "1.50", "2.50", "-3.51")], pa.decimal128(9, 2)),
    })
    one, two, whole = qe.Type.decimal128(9, 1), qe.Type.decimal128(9, 2), qe.Type.int64

    def values(query):
        return list(pa.table(query.collect()).to_pydict().values())

    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        sql = session.sql("SELECT f::DECIMAL(9, 2) AS a, d::DECIMAL(9, 1) AS b, TRY_CAST(s AS DECIMAL(9, 2)) AS c, f::BIGINT AS e, d::BIGINT AS g FROM t")
        query = session.from_arrow(table)

        def casts(**options):
            f, d, s = (qe.col(name) for name in "fds")
            return query.select(f.cast(two, **options).alias("a"), d.cast(one, **options).alias("b"), s.try_cast(two, **options).alias("c"),
                                f.cast(whole, **options).alias("e"), d.try_cast(whole, **options).alias("g"))

        assert values(casts()) == values(casts(rounding="nearest")) == values(sql)
        assert values(casts())[3:] == [[0, 0, 0, 2, -4], [0, 0, 2, 3, -4]]
        assert values(casts(rounding="truncate")) == [
            [Decimal(x) for x in ("0.28", "-0.28", "0.12", "2.50", "-3.50")], [Decimal(x) for x in ("0.2", "-0.2", "1.5", "2.5", "-3.5")],
            [Decimal("0.29"), Decimal("-0.29"), Decimal("1.00"), Decimal("2.50"), None], [0, 0, 0, 2, -3], [0, 0, 1, 2, -3]]
        # Halves, for each type that a number can become.
        halves = [0.5, 1.5, 2.5, 3.5, 2.7]
        session.register("halves", pa.table({"f": halves + [-x for x in halves], "u": halves * 2}))
        numbers = session.sql("SELECT f, f::REAL AS r, f::DECIMAL(9, 2) AS d, u, u::REAL AS ur, u::DECIMAL(9, 2) AS ud FROM halves")
        types = {"TINYINT": qe.Type.int8, "SMALLINT": qe.Type.int16, "INTEGER": qe.Type.int32, "BIGINT": whole, "UTINYINT": qe.Type.uint8,
                 "USMALLINT": qe.Type.uint16, "UINTEGER": qe.Type.uint32, "UBIGINT": qe.Type.uint64, "DECIMAL(9, 0)": qe.Type.decimal128(9, 0),
                 "DECIMAL(38, 0)": qe.Type.decimal128(38, 0)}
        for name, to in types.items():
            for source in ("u", "ur", "ud") if name.startswith("U") else ("f", "r", "d"):
                in_sql = session.sql(f"SELECT {source}::{name} AS x FROM n", tables={"n": numbers})
                got = [int(x) for x in values(numbers.select(qe.col(source).cast(to).alias("x")))[0]]
                assert got == [int(x) for x in values(in_sql)[0]], (name, source)
                even = not name.startswith("DEC") and not source.endswith("d")
                assert got[:5] == ([0, 2, 2, 4, 3] if even else [1, 2, 3, 4, 3]), (name, source)
        # Parts that have no cast to the type are an error in each way to round, and no NULLs.
        parts = session.from_arrow(pa.table({"l": pa.array([[True]]), "s": pa.array([{"a": True}])}))
        for name, to in {"l": qe.Type.list_(qe.Type.date32), "s": qe.Type.struct([qe.Field("a", qe.Type.date32)])}.items():
            for how in ("nearest", "truncate"):
                for method in ("cast", "try_cast"):
                    with pytest.raises(TypeError, match="cannot cast"):
                        parts.select(getattr(qe.col(name), method)(to, rounding=how).alias("x"))
        # Also inside of a list.
        lists = query.select(qe.list_(qe.col("f")).cast(qe.Type.list_(whole), rounding="truncate").alias("x"))
        assert values(lists) == [[[0], [0], [0], [2], [-3]]]
        with pytest.raises(ValueError, match='rounding must be "nearest" or "truncate"'):
            qe.col("f").cast(whole, rounding="up")
        with pytest.raises(TypeError):
            qe.col("f").cast(whole, "truncate")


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


def test_string_slice_pad_repeat_reverse_expr():
    table = pa.table({
        "s": pa.array(["hello", "café🎉", "", None, "日本語"], pa.string()),
        "n": pa.array([3, -1, 2, 4, 2], pa.int64()),
        "pad": pa.array(["xy", "🎉a", "z", "q", "0"], pa.string()),
    })
    large = pa.table({"s": pa.array(["café🎉", None], pa.large_string())})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(table)
        s, n, pad = qe.col("s"), qe.col("n"), qe.col("pad")
        res = pa.table(q.select(
            s.left(n).alias("l"),
            s.right(n).alias("r"),
            s.lpad(4, pad).alias("lp"),
            s.rpad(4, pad).alias("rp"),
            s.lpad(4).alias("lp_def"),
            s.rpad(4).alias("rp_def"),
            s.repeat(2).alias("rep"),
            s.reverse().alias("rev"),
            # Sibling upper(pad) reuses upper(s)'s scratch slot after lpad finishes,
            # verifying lpad's truncation branch copies into BuiltText instead of borrowing.
            s.upper().lpad(3, "x").concat(pad.upper()).alias("trunc_owned"),
        ).collect()).to_pydict()
        assert res["l"] == ["hel", "café", "", None, "日本"]
        assert res["r"] == ["llo", "afé🎉", "", None, "本語"]
        assert res["lp"] == ["hell", "café", "zzzz", None, "0日本語"]
        assert res["rp"] == ["hell", "café", "zzzz", None, "日本語0"]
        assert res["lp_def"] == ["hell", "café", "    ", None, " 日本語"]
        assert res["rp_def"] == ["hell", "café", "    ", None, "日本語 "]
        assert res["rep"] == ["hellohello", "café🎉café🎉", "", None, "日本語日本語"]
        assert res["rev"] == ["olleh", "🎉éfac", "", None, "語本日"]
        assert res["trunc_owned"] == ["HELXY", "CAF🎉A", "xxxZ", None, "日本語0"]
        with pytest.raises(ValueError, match="padding"):
            session.from_arrow(table).select(s.lpad(6, "")).collect()

        lq = session.from_arrow(large)
        ls = qe.col("s")
        lout = pa.table(lq.select(
            ls.left(3).alias("l"),
            ls.right(2).alias("r"),
            ls.lpad(6, "x").alias("lp"),
            ls.rpad(6, "x").alias("rp"),
            ls.repeat(2).alias("rep"),
            ls.reverse().alias("rev"),
        ).collect())
        for field in lout.schema:
            assert field.type == pa.large_string()
        assert lout.to_pydict() == {
            "l": ["caf", None],
            "r": ["é🎉", None],
            "lp": ["xcafé🎉", None],
            "rp": ["café🎉x", None],
            "rep": ["café🎉café🎉", None],
            "rev": ["🎉éfac", None],
        }
        # Widening to LargeUtf8 through the pad argument alone.
        mixed = pa.table({
            "s": pa.array(["hi", None], pa.string()),
            "big_pad": pa.array(["0", "x"], pa.large_string()),
        })
        mout = pa.table(session.from_arrow(mixed).select(
            qe.col("s").lpad(4, qe.col("big_pad")).alias("lp"),
            qe.col("s").rpad(4, qe.col("big_pad")).alias("rp"),
        ).collect())
        assert mout.schema.types == [pa.large_string(), pa.large_string()]
        assert mout.to_pydict() == {"lp": ["00hi", None], "rp": ["hi00", None]}


@pytest.mark.parametrize("contexts", [1, 4])
def test_slice_pad_repeat_reverse_built_strings_across_batches(contexts):
    def batch(first, rows, length):
        s = [None if i % 11 == 3 else ("Abé" * length + str(i))[:length + (i % 5)] for i in range(first, first + rows)]
        return pa.record_batch({
            "id": pa.array(range(first, first + rows), pa.int64()),
            "s": pa.array(s, pa.string()),
            "p": pa.array([None if i % 7 == 2 else ("x" if i % 2 == 0 else "🎉y") for i in range(first, first + rows)], pa.string()),
        })
    batches = [batch(0, 500, 300), batch(500, 700, 2), batch(1200, 300, 30), batch(1500, 400, 0)]
    table = pa.Table.from_batches(batches)
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        session.register("src", table)
        got = pa.table(session.sql(
            "SELECT id, lpad(upper(s), 5, p) AS lp, rpad(upper(s), 5, p) AS rp, "
            "repeat(left(s, 3), 2) AS rep, reverse(s) AS rev "
            "FROM src WHERE id % 3 <> 1 ORDER BY id").collect()).to_pylist()
    rows = [row for row in table.to_pylist() if row["id"] % 3 != 1]
    assert len(got) == len(rows)
    for out, row in zip(got, rows):
        s, p = row["s"], row["p"]
        assert out["rev"] == (None if s is None else s[::-1])
        assert out["rep"] == (None if s is None else s[:3] * 2)
        if s is None or p is None:
            assert out["lp"] is None and out["rp"] is None
        else:
            u = "".join(c.upper() if "a" <= c <= "z" else c for c in s)
            if len(u) >= 5:
                assert out["lp"] == u[:5] and out["rp"] == u[:5]
            else:
                need = 5 - len(u)
                pad_text = (p * (need // len(p) + 1))[:need]
                assert out["lp"] == pad_text + u
                assert out["rp"] == u + pad_text


def test_strpos_expr():
    table = pa.table({
        "s": pa.array(["hello", "café🎉x", "日本語", "", None, "abc"], pa.string()),
        "n": pa.array(["l", "🎉", "語", "", "a", None], pa.string()),
    })
    large = pa.table({
        "s": pa.array(["café🎉x", None], pa.large_string()),
        "n": pa.array(["🎉", "a"], pa.large_string()),
    })
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        res = pa.table(session.from_arrow(table).select(
            qe.col("s").strpos(qe.col("n")).alias("col_pos"),
            qe.col("s").strpos("é").alias("lit_pos"),
            qe.col("s").strpos("").alias("empty_pos"),
        ).collect())
        assert res.schema.types == [pa.int64(), pa.int64(), pa.int64()]
        assert res.to_pydict() == {
            "col_pos": [3, 5, 3, 1, None, None],
            "lit_pos": [0, 4, 0, 0, None, 0],
            "empty_pos": [1, 1, 1, 1, None, 1],
        }
        lres = pa.table(session.from_arrow(large).select(
            qe.col("s").strpos(qe.col("n")).alias("p"),
        ).collect())
        assert lres.to_pydict() == {"p": [5, None]}
        mixed = pa.table({
            "ls": pa.array(["café🎉x", None], pa.large_string()),
            "ns": pa.array(["café🎉x", "abc"], pa.string()),
            "ln": pa.array(["🎉", "b"], pa.large_string()),
            "nn": pa.array(["🎉", "a"], pa.string()),
        })
        mres = pa.table(session.from_arrow(mixed).select(
            qe.col("ls").strpos(qe.col("nn")).alias("large_narrow"),
            qe.col("ns").strpos(qe.col("ln")).alias("narrow_large"),
        ).collect())
        assert mres.to_pydict() == {"large_narrow": [5, None], "narrow_large": [5, 2]}
        with pytest.raises(TypeError):
            session.from_arrow(table).select(qe.col("s").strpos(123)).collect()


def test_dynamic_like_and_ilike_expr():
    table = pa.table({
        "s": pa.array(["north-1", "a%b", "café🎉", "ÄK", None, "abc"], pa.string()),
        "p": pa.array(["north%", "a!%b", "caf_🎉", "äk", "x%", None], pa.string()),
    })
    mixed = pa.table({
        "ls": pa.array(["café🎉", None], pa.large_string()),
        "ns": pa.array(["ÄK", "abc"], pa.string()),
        "lp": pa.array(["äk", "a%"], pa.large_string()),
        "np": pa.array(["caf_🎉", "x%"], pa.string()),
    })
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        res = pa.table(session.from_arrow(table).select(
            qe.col("s").like(qe.col("p")).alias("lk"),
            qe.col("s").like(qe.col("p"), escape="!").alias("lk_esc"),
            qe.col("s").ilike(qe.col("p")).alias("ilk"),
            qe.col("s").ilike(qe.col("p"), escape="!").alias("ilk_esc"),
        ).collect()).to_pydict()
        assert res["lk"] == [True, False, True, False, None, None]
        assert res["lk_esc"] == [True, True, True, False, None, None]
        assert res["ilk"] == [True, False, True, True, None, None]
        assert res["ilk_esc"] == [True, True, True, True, None, None]

        mres = pa.table(session.from_arrow(mixed).select(
            qe.col("ls").like(qe.col("np")).alias("a"),
            qe.col("ns").ilike(qe.col("lp")).alias("b"),
        ).collect()).to_pydict()
        assert mres == {"a": [True, None], "b": [True, True]}

        # Unaliased like(p) and like(p, escape="!") have distinct default output names,
        # and string patterns work with both escape and ilike.
        named = pa.table(session.from_arrow(table).select(
            qe.col("s").like(qe.col("p")),
            qe.col("s").like(qe.col("p"), escape="!"),
            qe.col("s").like("a!%", escape="!").alias("lit_esc"),
            qe.col("s").ilike("ä%").alias("lit_ilike"),
        ).collect())
        assert named.column_names[:2] == ["like(s, p)", "like(s, p, '!')"]
        assert named.column("lit_esc").to_pylist() == [False, False, False, False, None, False]
        assert named.column("lit_ilike").to_pylist() == [False, False, False, True, None, False]

        with pytest.raises(ValueError, match="ESCAPE"):
            qe.col("s").like(qe.col("p"), escape="!!")
        with pytest.raises(ValueError, match="ESCAPE"):
            qe.col("s").like(qe.col("p"), escape="\x00")
        with pytest.raises(ValueError, match="ESCAPE"):
            session.from_arrow(pa.table({"s": ["a"], "p": ["a!"]})).select(
                qe.col("s").like(qe.col("p"), escape="!")).collect()


def test_initcap_ascii_chr_translate_expr():
    table = pa.table({
        "s": pa.array(["hello world", "café naïve", "foo-bar_baz 123abc", "", None, "🎉x"], pa.string()),
        "cp": pa.array([65, 233, 127881, 0, None, 1114111], pa.int64()),
        "f": pa.array(["el", "éï", "ab", "", "x", "🎉"], pa.string()),
        "t": pa.array(["ip", "e", "1", "z", "y", "!"], pa.string()),
    })
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        s, cp, f, t = qe.col("s"), qe.col("cp"), qe.col("f"), qe.col("t")
        res = pa.table(session.from_arrow(table).select(
            s.initcap().alias("ic"),
            s.ascii().alias("asc"),
            cp.chr().alias("ch"),
            s.translate(f, t).alias("tr"),
            # Sibling upper(t) reuses upper(s)'s scratch slot when from == "".
            s.upper().translate("", "x").concat(t.upper()).alias("copy_owned"),
        ).collect())
        assert res.schema.field("asc").type == pa.int32()
        d = res.to_pydict()
        assert d["ic"] == ["Hello World", "Café Naïve", "Foo-Bar_Baz 123abc", "", None, "🎉x"]
        assert d["asc"] == [104, 99, 102, 0, None, 127881]
        assert d["ch"] == ["A", "é", "🎉", "\x00", None, "\U0010ffff"]
        assert d["tr"] == ["hippo worpd", "cafe nave", "foo-1r_1z 1231c", "", None, "!x"]
        assert d["copy_owned"] == ["HELLO WORLDIP", "CAFé NAïVEE", "FOO-BAR_BAZ 123ABC1", "Z", None, "🎉X!"]

        # LargeUtf8 preservation and widening through to_chars alone.
        mixed = pa.table({
            "s": pa.array(["abc", None], pa.string()),
            "ls": pa.array(["café", None], pa.large_string()),
            "lt": pa.array(["XYZ", "q"], pa.large_string()),
        })
        mout = pa.table(session.from_arrow(mixed).select(
            qe.col("ls").initcap().alias("lic"),
            qe.col("s").translate("ac", qe.col("lt")).alias("ltr"),
            qe.col("ls").ascii().alias("lasc"),
        ).collect())
        assert mout.schema.types == [pa.large_string(), pa.large_string(), pa.int32()]
        assert mout.to_pydict() == {"lic": ["Café", None], "ltr": ["XbY", None], "lasc": [99, None]}

        # Python Expr bind-time type checks and UINT64_MAX rejection in chr.
        for bad_expr in [
            qe.col("s").chr(),
            qe.col("cp").ascii(),
            qe.col("cp").initcap(),
            qe.col("cp").translate("a", "b"),
            qe.col("s").translate(1, "b"),
            qe.col("s").translate("a", 1),
        ]:
            with pytest.raises(TypeError):
                session.from_arrow(table).select(bad_expr).collect()
        u64_max = pa.table({"u": pa.array([(1 << 64) - 1], pa.uint64())})
        with pytest.raises(ValueError, match="code point"):
            session.from_arrow(u64_max).select(qe.col("u").chr()).collect()


@pytest.mark.parametrize("contexts", [1, 4])
def test_initcap_chr_translate_built_strings_across_batches(contexts):
    def batch(first, rows, length):
        s = [None if i % 11 == 3 else ("ab-cD " * length + str(i))[:length + (i % 5)] for i in range(first, first + rows)]
        return pa.record_batch({
            "id": pa.array(range(first, first + rows), pa.int64()),
            "s": pa.array(s, pa.string()),
            "cp": pa.array([None if i % 7 == 2 else (65 + (i % 26)) for i in range(first, first + rows)], pa.int32()),
        })
    batches = [batch(0, 500, 200), batch(500, 600, 3), batch(1100, 300, 40), batch(1400, 300, 0)]
    table = pa.Table.from_batches(batches)
    with make_runtime(cpu_threads=contexts) as runtime, qe.Session(runtime) as session:
        session.register("src", table)
        got = pa.table(session.sql(
            "SELECT id, initcap(s) AS ic, chr(cp) AS ch, translate(s, 'aD', 'X') AS tr "
            "FROM src WHERE id % 3 <> 1 ORDER BY id").collect()).to_pylist()
    rows = [row for row in table.to_pylist() if row["id"] % 3 != 1]
    assert len(got) == len(rows)
    for out, row in zip(got, rows):
        s, cp = row["s"], row["cp"]
        assert out["ch"] == (None if cp is None else chr(cp))
        assert out["tr"] == (None if s is None else s.replace("a", "X").replace("D", ""))
        if s is None:
            assert out["ic"] is None
        else:
            expect, in_word = [], False
            for c in s:
                if c.isalnum():
                    expect.append(c.upper() if not in_word else c.lower())
                    in_word = True
                else:
                    expect.append(c)
                    in_word = False
            assert out["ic"] == "".join(expect)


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
