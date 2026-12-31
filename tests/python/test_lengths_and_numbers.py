# SPDX-License-Identifier: MIT
"""Lengths of time that are multiplied and divided by numbers of every type. The answers come from the integers of Python."""
import datetime
from decimal import Decimal

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")

MOST = 2**63 - 1
TICKS = [0, 1, -1, 2, 3, -3, 7, 25, -25, 2**31, 2**53 + 1, -(2**53) - 1, 2**60 + 1, 2**62 - 1, MOST, -MOST, -MOST - 1]
WHOLE = {
    pa.int8(): [0, 1, -1, 2, 3, -128], pa.int16(): [1, -7, 32767], pa.int32(): [1, 2, -3, 2**31 - 1], pa.int64(): [0, 1, 2, -3, 2**53 + 1, MOST, -MOST - 1],
    pa.uint8(): [0, 1, 2, 255], pa.uint16(): [3, 65535], pa.uint32(): [1, 2, 2**32 - 1], pa.uint64(): [0, 1, 2, 3, 2**53 + 1, 2**63, 2**64 - 1],
}
DECIMALS = {
    pa.decimal128(3, 1): ["0.0", "1.0", "0.5", "-0.5", "-2.5", "0.1", "3.0", "99.9"], pa.decimal128(18, 6): ["1.000000", "0.333333", "-1.500000", "1000000.000001"],
    pa.decimal128(38, 0): ["1", "-2", "100000000000000000000", "99999999999999999999999999999999999999"],
    pa.decimal128(38, 37): ["1.0000000000000000000000000000000000001", "0.9999999999999999999999999999999999999", "0.5000000000000000000000000000000000000", "0.0000000000000000000000000000000000001", "-2.5000000000000000000000000000000000000"],
}


def toward_zero(top, bottom):
    return abs(top) // abs(bottom) * (1 if (top < 0) == (bottom < 0) else -1)


def nearest(top, bottom):
    """The even one of two that are as near."""
    if bottom < 0:
        top, bottom = -top, -bottom
    whole, rest = divmod(top, bottom)
    return whole + (2 * rest > bottom or (2 * rest == bottom and whole % 2 == 1))


@pytest.fixture(scope="module")
def session():
    with qe.Session(qe.Runtime(cpu_threads=2)) as session:
        yield session


@pytest.mark.parametrize("number", [*WHOLE, *DECIMALS], ids=str)
@pytest.mark.parametrize("operator", ["*", "/"])
def test_every_number(session, number, operator):
    """Whole numbers cut the rest off, as they do among themselves, and a DECIMAL rounds once. DOUBLE has no part in either."""
    numbers = [Decimal(text) for text in DECIMALS[number]] if number in DECIMALS else WHOLE[number]
    good, large = [], []
    for ticks in TICKS:
        for factor in numbers:
            top, bottom = factor.as_integer_ratio()
            if operator == "/":
                top, bottom = bottom, top
            if not bottom:
                continue
            result = (nearest if number in DECIMALS else toward_zero)(ticks * top, bottom)
            (good if -MOST - 1 <= result <= MOST else large).append((ticks, factor, result))
    texts = ["x * y", "y * x"] if operator == "*" else ["x / y"]

    def calculate(rows, texts):
        ticks, factors, _ = zip(*rows)
        session.register("t", pa.table({"n": range(len(rows)), "x": pa.array(ticks, pa.duration("us")), "y": pa.array(factors, number)}))
        return [pa.table(session.sql(f"SELECT {text} AS v FROM t ORDER BY n").collect())["v"] for text in texts]

    # A row with a NULL computes nothing, also beside a number that would be too large.
    for found in calculate([*good, (None, numbers[-1], None), (MOST, None, None)], texts):
        assert found.type == pa.duration("us")
        assert found.cast(pa.int64()).to_pylist() == [result for *_, result in good] + [None, None]
    for row in large[:3]:
        for text in texts:
            with pytest.raises(ValueError, match="does not fit|overflow"):
                calculate([(1, numbers[1], None), row], [text])


@pytest.mark.parametrize("zero", ["0", "0.0", "0::UBIGINT", "0::DOUBLE"])
def test_nothing_is_divided_by_zero(session, zero):
    with pytest.raises(ValueError, match="division|does not fit|overflow"):
        session.sql(f"SELECT INTERVAL 1 SECOND / x AS v FROM (VALUES ({zero})) AS t(x)").collect()


def test_constants_and_the_api(session):
    table = pa.table({"x": pa.array([2**53 + 1, None], pa.duration("ns")), "n": pa.array([3, 3], pa.uint64())})
    session.register("t", table)
    found = pa.table(session.sql("SELECT x * 1.0 AS a, x * 1.5 AS b, 1.5 * x AS c, x / 2.0 AS d, x * CAST(1 AS UBIGINT) AS e FROM t").collect())
    assert [column.cast(pa.int64()).to_pylist() for column in found.columns] == [[2**53 + 1, None], [13510798882111490, None], [13510798882111490, None], [2**52, None], [2**53 + 1, None]]
    x, n = qe.col("x"), qe.col("n")
    found = pa.table(session.from_arrow(table).select((x * n).alias("a"), (x / n).alias("b"), (x * Decimal("0.5")).alias("c")).collect())
    assert [column.cast(pa.int64()).to_pylist() for column in found.columns] == [[3 * (2**53 + 1), None], [3002399751580331, None], [2**52, None]]


def test_both_ends_of_a_timedelta(session):
    """What fits into 64 bits is taken to the last one, and nothing beyond it wraps around."""
    class Precise(datetime.timedelta):
        nanoseconds = 0

    def ticks(literal):
        return pa.table(session.sql("SELECT 1 AS i").select(literal.alias("x")).collect())["x"].cast(pa.int64()).to_pylist()

    def with_nanoseconds(length):
        value = Precise(microseconds=length // 1000)
        value.nanoseconds = length % 1000
        return value

    for micros in (MOST, -MOST - 1):
        assert ticks(qe.lit(datetime.timedelta(microseconds=micros))) == [micros]
        assert ticks(qe.lit(with_nanoseconds(micros))) == [micros]
    for micros in (MOST + 1, -MOST - 2):
        with pytest.raises(ValueError, match="292,000 years"):
            qe.lit(datetime.timedelta(microseconds=micros))
        with pytest.raises(ValueError, match="292 years"):
            qe.lit(with_nanoseconds(micros))
