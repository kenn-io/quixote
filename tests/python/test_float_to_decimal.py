"""Casts from FLOAT and DOUBLE to a decimal, against exact fractions."""
from decimal import Context, Decimal
from fractions import Fraction
import math
import random
import struct

import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

DIGITS = Context(prec=80)


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        yield opened


def cast(session, column, precision, scale):
    """The digits that SQL and cast() give and those with rounding="truncate", None where a number does not fit."""
    table = pa.table({"x": column})
    session.register("numbers", table)
    rounded = session.sql(f"SELECT TRY_CAST(x AS DECIMAL({precision}, {scale})) AS d FROM numbers").collect()
    query, decimal = session.from_arrow(table), qe.Type.decimal128(precision, scale)
    assert pa.table(query.select(qe.col("x").try_cast(decimal).alias("d")).collect()).equals(pa.table(rounded))
    cut = query.select(qe.col("x").try_cast(decimal, rounding="truncate").alias("d")).collect()
    return [[None if d is None else int(d.scaleb(scale, DIGITS)) for d in pa.table(result)["d"].to_pylist()] for result in (rounded, cut)]


def nearest(value):
    whole = math.floor(abs(value) + Fraction(1, 2))
    return whole if value >= 0 else -whole


def as_float(number):
    return struct.unpack("f", struct.pack("f", number))[0]


def numbers(scale, precision):
    """Numbers with few and with many bits, of all sizes that fit, some that do not, and halves."""
    rng = random.Random(scale)
    for _ in range(40):
        yield rng.random() * 10.0 ** (precision - scale)
        yield rng.random() * 10.0 ** rng.randint(-scale - 1, precision - scale + 1)
        yield rng.randrange(1 << 10) / 2.0 ** rng.randint(0, 40)
        yield (rng.randrange(1 << 20) + 0.5) / 10.0 ** scale
        yield float(rng.randrange(10**6))
    yield from (0.5, 0.75, 0.1, 2.0**52 - 0.5, 2.0**52 + 1, 2.0**53 + 2, 5e-324, 2.2250738585072014e-308, 1e-39, 1.7e308, 3e38)


@pytest.mark.parametrize("single", [False, True], ids=["DOUBLE", "FLOAT"])
@pytest.mark.parametrize("precision", [9, 18, 38])
def test_every_scale(session, precision, single):
    for scale in range(precision + 1):
        values = [x for number in numbers(scale, precision) for x in (number, -number)]
        if single:
            values = [as_float(x) for x in values if abs(x) < 3.4e38]
        rounded, cut = cast(session, pa.array(values, pa.float32() if single else pa.float64()), precision, scale)
        for value, got, got_cut in zip(values, rounded, cut):
            exact = Fraction(value) * 10**scale
            # A number that is written as a half, with up to 15 digits, may count as one.
            half = (math.floor(abs(exact)) + Fraction(1, 2)) * (1 if value > 0 else -1)
            wanted = {nearest(exact)} | ({nearest(half)} if abs(half) < 10**14 and float(half / 10**scale) == value else set())
            fits = lambda digits: digits if abs(digits) < 10**precision else None
            assert got in map(fits, wanted), (value, scale)
            assert got_cut == fits(math.trunc(exact)), (value, scale)


@pytest.mark.parametrize("value, precision, scale, rounded, cut", [
    (0.75, 38, 26, "0.75", "0.75"),
    (0.5, 38, 28, "0.5", "0.5"),
    (0.1, 38, 25, "0.1000000000000000055511151", "0.1000000000000000055511151"),
    (0.1, 38, 38, "0.10000000000000000555111512312578270212", "0.10000000000000000555111512312578270211"),
    (0.01, 38, 38, "0.01000000000000000020816681711721685133", "0.01000000000000000020816681711721685132"),
    (0.29, 12, 2, "0.29", "0.28"),
    # The DOUBLE is a little less than what is written here. Times 100 it is 1.5, 267.5 and 100.49999999999999.
    (0.015, 18, 2, "0.02", "0.01"),
    (2.675, 18, 2, "2.68", "2.67"),
    (1.005, 18, 2, "1.00", "1.00"),
    # Times the power of ten these are halves too, but they have more than 15 digits, and are closer to the lower decimal.
    (26449232821398.973, 18, 2, "26449232821398.97", "26449232821398.97"),
    (4263782314.9449997, 18, 2, "4263782314.94", "4263782314.94"),
    (30258140.316671498, 18, 6, "30258140.316671", "30258140.316671"),
    # Exact halves
    (0.125, 5, 2, "0.13", "0.12"),
    (2251799813685247.5, 38, 0, "2251799813685248", "2251799813685247"),
    (450359962737050.25, 38, 1, "450359962737050.3", "450359962737050.2"),
    (0.5 * 2.0**-37, 38, 37, "0.0000000000036379788070917129516601563", "0.0000000000036379788070917129516601562"),
    # The ends of a type
    (99.995, 4, 2, None, "99.99"),
    (1e38, 38, 0, None, "99999999999999997748809823456034029568"),
    (9.999999999999998e37, 38, 0, "99999999999999978859343891977453174784", "99999999999999978859343891977453174784"),
    (1.0000000000000002e38, 38, 0, None, None),
])
def test_values(session, value, precision, scale, rounded, cut):
    digits = [None if text is None else int(Decimal(text).scaleb(scale, DIGITS)) for text in (rounded, cut)]
    negative = [None if number is None else -number for number in digits]
    assert cast(session, pa.array([value, -value]), precision, scale) == [list(pair) for pair in zip(digits, negative)]


def test_half_cents_are_those_of_duckdb(session):
    cents = pa.array([k / 1000 for k in range(5, 100_000, 10)])
    want = duckdb.from_arrow(pa.table({"x": cents})).project("CAST(x AS DECIMAL(18, 2)) AS d").to_arrow_table()["d"].to_pylist()
    assert cast(session, cents, 18, 2)[0] == [int(d.scaleb(2)) for d in want]


@pytest.mark.parametrize("kind", [pa.float32(), pa.float64()], ids=str)
def test_not_a_number_and_infinity(session, kind):
    column = pa.array([math.nan, math.inf, -math.inf, None], kind)
    for scale in (0, 2, 30):
        assert cast(session, column, 38, scale) == [[None] * 4] * 2
    for value in (math.nan, math.inf, -math.inf):
        session.register("one", pa.table({"x": pa.array([value], kind)}))
        with pytest.raises(ValueError):
            session.sql("SELECT CAST(x AS DECIMAL(38, 2)) FROM one").collect()


@pytest.mark.parametrize("sql", [
    "SELECT CAST(0.75::DOUBLE AS DECIMAL(38, 30)) AS d",
    "SELECT ([0.75::DOUBLE]::DECIMAL(38, 30)[])[1] AS d",
    "SELECT d FROM kept",
])
def test_other_ways_to_a_cast(session, sql):
    session.execute("CREATE OR REPLACE TABLE kept (d DECIMAL(38, 30)); INSERT INTO kept VALUES (0.75::DOUBLE)")
    assert pa.table(session.sql(sql).collect())["d"].to_pylist() == [Decimal("0.75")]
