"""Rounding and functions of numbers over blocks of rows, checked against exact decimals in Python."""
import decimal
import math
import os
import random
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

D = decimal.Decimal
N = 1300  # Five blocks and a part of one.
RANDOM = random.Random(7)
EXACT = decimal.Context(prec=1100, Emin=-9999, Emax=9999)
SPECIAL = [0.0, -0.0, math.nan, math.inf, -math.inf, 5e-324, 1.7976931348623157e308, 2.0**52, 2.0**52 - 0.5, 2.0**52 + 1, -(2.0**52) - 3, 2.0**53, 0.49999999999999994, -0.49999999999999994, 0.5, -0.5, 1.5, -2.5, 2.675, 1.005, 0.285, 1e15 + 0.3, 4503599627370495.5]


def number(k):
    if k < len(SPECIAL):
        return SPECIAL[k]
    sign = RANDOM.choice([1, -1])
    return [lambda: sign * RANDOM.uniform(0, 1e6), lambda: sign * (RANDOM.randrange(10**7) * 2 + 1) / 2 ** RANDOM.randrange(1, 12),  # An exact tie at some place.
            lambda: sign * (RANDOM.randrange(10**6) + 0.5) / 10 ** RANDOM.randrange(7),  # Next to one.
            lambda: struct.unpack("d", struct.pack("Q", RANDOM.getrandbits(64)))[0]][k % 4]()


def as_float(x):
    return struct.unpack("f", struct.pack("f", x))[0] if not math.isfinite(x) or abs(x) < 3e38 else 1.25


def decimals(precision, scale):
    top = 10**precision - 1
    values = [0, 1, 5, 49, 50, 51, 95, 995, top, top - 1, top // 2] + [RANDOM.randrange(10 ** RANDOM.randrange(1, precision + 1)) for _ in range(N)]
    return pa.array([D(min(v, top) * (-1) ** k).scaleb(-scale, decimal.Context(prec=60)) if k % 9 != 4 else None for k, v in enumerate(values[:N])], pa.decimal128(precision, scale))


DOUBLES = [number(k) for k in range(N)]
TYPES = [(4, 2), (9, 2), (15, 2), (18, 6), (18, 18), (18, 0), (19, 3), (25, 6), (38, 10)]
T = pa.table({"k": range(N), "x": DOUBLES, "n": [None if k % 5 == 3 else v for k, v in enumerate(DOUBLES)], "f": pa.array(list(map(as_float, DOUBLES)), pa.float32()),
              **{f"d{p}_{s}": decimals(p, s) for p, s in TYPES}})


@pytest.fixture(scope="module", params=["table"] + (["parquet"] if os.environ.get("QUIXOTE_TEST_PARQUET") else []))
def query(request, tmp_path_factory):
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        if request.param == "parquet":
            path = tmp_path_factory.mktemp("math") / "t.parquet"
            pq.write_table(T, path, row_group_size=500)
            session.register("t", str(path))
        else:
            session.register("t", pa.Table.from_batches(T.to_batches(max_chunksize=301)))
        yield session.sql("SELECT * FROM t")


def check(query, column, expression, expected):
    """Compares all rows, and those that a filter leaves, by the bits of each number."""
    values = T[column].to_pylist()
    for divisor in (1, 3, 50):
        got = pa.table(query.filter(qe.col("k") % divisor == 0).select("k", expression.alias("x")).collect()).sort_by("k")["x"].to_pylist()
        want = [None if v is None else expected(v) for v in values[::divisor]]
        assert list(map(repr, got)) == list(map(repr, want)), (column, divisor)


def places(x, digits, rounding, convert=float):
    if not math.isfinite(x) or x == 0:
        return x
    exact = D(x).quantize(D(1).scaleb(-digits), rounding=rounding, context=EXACT)
    return math.copysign(convert(exact), x)


def nearest_float(exact):
    # The nearest FLOAT to the decimal itself, not to the DOUBLE that is nearest to it.
    near = as_float(float(exact))
    bits = struct.unpack("i", struct.pack("f", near))[0]
    around = [struct.unpack("f", struct.pack("i", bits + step))[0] for step in (-1, 0, 1) if bits + step >= 0 or step >= 0]
    return min(around, key=lambda f: (abs(EXACT.subtract(D(f), exact)), struct.unpack("i", struct.pack("f", f))[0] & 1))


@pytest.mark.parametrize("column", ["x", "n"])
@pytest.mark.parametrize("digits", [0, 1, 2, 3, 7, 15, 22, 23, 40, -1, -3, -30])
def test_places_of_doubles(query, column, digits):
    check(query, column, qe.col(column).round(digits), lambda x: places(x, digits, decimal.ROUND_HALF_UP))


@pytest.mark.parametrize("digits", [0, 1, 2, 5, 12, 13, -1, -2])
def test_places_of_floats(query, digits):
    check(query, "f", qe.col("f").round(digits), lambda x: places(x, digits, decimal.ROUND_HALF_UP, nearest_float))


def test_whole_parts(query):
    keep = lambda function: lambda x: math.copysign(function(x), x) if math.isfinite(x) else x
    for column in ("x", "n", "f"):
        for name, function in (("floor", math.floor), ("ceil", math.ceil), ("trunc", math.trunc)):
            check(query, column, getattr(qe.col(column), name)(), keep(function))
        check(query, column, qe.col(column).abs(), abs)


@pytest.mark.parametrize("precision,scale", TYPES)
def test_places_of_decimals(query, precision, scale):
    column = f"d{precision}_{scale}"
    values = [v for v in T[column].to_pylist() if v is not None]
    check(query, column, qe.col(column).abs(), D.copy_abs)
    for name, rounding, choices in (("floor", decimal.ROUND_FLOOR, [None]), ("ceil", decimal.ROUND_CEILING, [None]),
                                    ("round", decimal.ROUND_HALF_UP, [scale + 1, scale, scale - 1, scale // 2, 0, -1, -2]), ("trunc", decimal.ROUND_DOWN, [scale - 1, 0, -1])):
        for digits in choices:
            left = min(scale, max(digits or 0, 0))
            exact = lambda v, d=digits: v.quantize(D(1).scaleb(-min(scale, d or 0)), rounding=rounding, context=EXACT).quantize(D(1).scaleb(-left), context=EXACT)
            expression = getattr(qe.col(column), name)(*([] if digits is None else [digits]))
            if all(exact(v).copy_abs().scaleb(left, EXACT) < 10**precision for v in values):
                # A zero has no sign.
                check(query, column, expression, lambda v: exact(v) or exact(v).copy_abs())
            else:
                with pytest.raises(ValueError, match="overflow"):
                    query.select(expression.alias("x")).collect()


def test_functions_that_give_a_double(query):
    def near(name, function, column="x", *arguments):
        got = pa.table(query.select("k", getattr(qe.col(column), name)(*arguments).alias("x")).collect()).sort_by("k")["x"].to_pylist()
        for value, result in zip(T[column].to_pylist(), got):
            assert result is None if value is None else math.isnan(result) if math.isnan(want := function(float(value))) else result == pytest.approx(want, rel=1e-14), (name, value)
    guarded = lambda function, below=math.nan: lambda x: function(x) if x > 0 else below if x < 0 else x if math.isnan(x) else -math.inf
    check(query, "x", qe.col("x").sqrt(), lambda x: math.sqrt(x) if x >= 0 else math.nan)
    for column in ("n", "f", "d15_2", "d38_10", "k"):
        near("sqrt", lambda x: math.sqrt(x) if x >= 0 else math.nan, column)
        near("ln", guarded(math.log), column)
        near("log10", guarded(math.log10), column)
        near("atan", math.atan, column)
        near("atan2", lambda x: math.atan2(x, 2.0), column, 2.0)
    near("power", lambda x: x * x if abs(x) < 1e154 or not math.isfinite(x) else math.inf, "x", 2)
    near("exp", lambda x: math.inf if x > 709.9 else math.exp(x) if x == x else x)


def test_the_error_of_an_operand(query):
    # Row 3 has a null in n, beside which an error counts for nothing. Row 5 has a number.
    n, k = qe.col("n"), qe.col("k")
    def count(expression):
        return pa.table(query.select(expression.count().alias("c")).collect())["c"][0].as_py()
    present = sum(v is not None for v in T["n"].to_pylist())
    assert count(n.power(qe.lit(100).int_divide(k - 3))) == present
    assert count(qe.if_else(k == 5, 1.0, n.power(qe.lit(100).int_divide(k - 5)))) == present
    for expression in (n.power(qe.lit(100).int_divide(k - 5)), qe.lit(100).int_divide(k - 5).sqrt(), qe.lit(100).int_divide(k - 5).cast(qe.Type.float64).round(1)):
        with pytest.raises(ValueError, match="division"):
            count(expression)
