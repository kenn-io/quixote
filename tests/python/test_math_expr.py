"""Python spellings of the math functions and bit operations."""
import math

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as opened:
        yield opened


def test_functions_of_a_double(session):
    names = ["sin", "cos", "tan", "asin", "acos", "atan", "sinh", "cosh", "tanh", "asinh", "atanh", "degrees", "radians"]
    query = session.from_arrow(pa.table({"x": [0.5, -0.25, None]}))
    got = pa.table(query.select(*(getattr(qe.col("x"), name)().alias(name) for name in names)).collect())
    for name in names:
        want = [getattr(math, name)(value) for value in (0.5, -0.25)]
        assert got[name].to_pylist() == [pytest.approx(want[0], rel=1e-15), pytest.approx(want[1], rel=1e-15), None], name


def test_other_functions(session):
    table = pa.table({"x": [8.0, float("nan"), float("inf"), None], "n": pa.array([12, 7, 0, None], pa.int16())})
    x, n = qe.col("x"), qe.col("n")
    got = pa.table(session.from_arrow(table).select(
        x.cbrt().alias("cbrt"), x.is_nan().alias("nan"), x.is_infinite().alias("inf"), x.is_finite().alias("finite"),
        n.atan2(1).alias("atan2"), n.gcd(8).alias("gcd"), n.lcm(8).alias("lcm"), n.is_nan().alias("n_nan"),
        qe.lit(1.0).cot().alias("cot"), qe.lit(1).acosh().alias("acosh"),
    ).collect()).to_pydict()
    assert got["cbrt"][0] == pytest.approx(2.0) and math.isnan(got["cbrt"][1])
    assert got["nan"] == [False, True, False, None] and got["inf"] == [False, False, True, None]
    assert got["finite"] == [True, False, False, None] and got["n_nan"] == [False, False, False, None]
    assert got["atan2"] == [pytest.approx(math.atan2(v, 1)) for v in (12, 7, 0)] + [None]
    assert got["gcd"] == [4, 1, 8, None] and got["lcm"] == [24, 56, 0, None]
    assert got["cot"][0] == pytest.approx(1 / math.tan(1)) and got["acosh"][0] == 0.0


def test_bits_keep_the_common_type(session, subtests):
    for kind in [pa.int8(), pa.int32(), pa.int64(), pa.uint8(), pa.uint64()]:
        with subtests.test(kind=str(kind)):
            values = [0, 1, 100, 77, None]
            other = [3, 5, 6, 64, 1]
            a, b = qe.col("a"), qe.col("b")
            got = pa.table(session.from_arrow(pa.table({"a": pa.array(values, kind), "b": pa.array(other, kind)})).select(
                a.bitwise_and(b).alias("and"), a.bitwise_or(b).alias("or"), a.bitwise_xor(b).alias("xor"), a.bitwise_not().alias("not"),
                a.shift_right(b).alias("right")).collect())
            assert set(got.schema.types) == {kind}
            width, signed = kind.bit_width, pa.types.is_signed_integer(kind)
            pairs = list(zip(values, other))
            assert got.to_pydict() == {
                "and": [None if x is None else x & y for x, y in pairs], "or": [None if x is None else x | y for x, y in pairs],
                "xor": [None if x is None else x ^ y for x, y in pairs],
                "not": [None if x is None else (~x if signed else x ^ (2**width - 1)) for x in values],
                "right": [None if x is None else (x >> y if y < width else 0) for x, y in pairs],
            }


def test_shift_left_only_fails_on_rows_that_are_read(session):
    session.register("t", pa.table({"a": [1, -1, 2**62], "n": [4, 1, 2]}))
    shifted = qe.col("a").shift_left(qe.col("n")).alias("r")
    table = session.sql("SELECT * FROM t")
    assert pa.table(table.filter(qe.col("a") == 1).select(shifted).collect())["r"].to_pylist() == [16]
    for value in (-1, 2**62):
        with pytest.raises(ValueError, match="left shift"):
            table.filter(qe.col("a") == value).select(shifted).collect()


def test_gcd_and_lcm_of_large_values(session, subtests):
    for a, b, gcd, lcm in [
        (2**64 - 1, 2**64 - 2, 1, None), (2**64 - 1, 2**64 - 1, None, None), (2**64 - 2, 0, None, 0), (2**63 - 1, 1, 1, 2**63 - 1),
        (2**32, 2**31, 2**31, 2**32), (2**32 + 1, 2**32, 1, None), (0, 0, 0, 0)]:
        with subtests.test(a=str(a), b=str(b), gcd=str(gcd), lcm=str(lcm)):
            table = pa.table({"a": pa.array([a], pa.uint64()), "b": pa.array([b], pa.uint64())})
            for name, want in (("gcd", gcd), ("lcm", lcm)):
                result = session.from_arrow(table).select(getattr(qe.col("a"), name)(qe.col("b")).alias("r"))
                if want is not None:
                    assert pa.table(result.collect())["r"].to_pylist() == [want], name
                else:
                    with pytest.raises(ValueError, match="out of the range"):
                        result.collect()


def test_types_are_checked(session):
    query = session.from_arrow(pa.table({"x": [1.5], "s": ["a"], "i": [1], "u": pa.array([1], pa.uint64())}))
    for bad in (qe.col("s").sin(), qe.col("x").bitwise_and(1), qe.col("i").shift_left(1.5), qe.col("x").gcd(2),
                qe.col("i").bitwise_or(qe.col("u")), qe.col("i").atan2("a")):
        with pytest.raises(TypeError):
            query.select(bad.alias("r"))
