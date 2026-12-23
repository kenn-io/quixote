"""Decimals become the nearest DOUBLE, wherever a query turns them into one."""
from decimal import Decimal
from fractions import Fraction
import math
import random

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        yield opened


def decimal(digits, scale):
    # Reading text keeps all 38 digits. Decimal's methods, such as scaleb(), round to 28.
    return Decimal(f"{digits}e-{scale}")


def digits(source, precision, scale):
    """The digits of a decimal: any number, or one at or next to the middle between two DOUBLEs."""
    if source.random() < 0.5:
        return source.randrange(10**source.randint(1, precision)) * source.choice([1, -1])
    # A unit beside the middle decides, however many digits come before it.
    middle = Fraction(2 * (source.getrandbits(53) | 1 << 52) + 1) * Fraction(2) ** source.randint(-min(scale, 30), 20) * 10**scale
    return ((int(middle) if middle.denominator == 1 else source.randrange(10**precision)) + source.choice([0, 1, -1])) % 10**precision


def table(source, precision, scale, rows, **columns):
    with_scale = [decimal(digits(source, precision, scale), scale) for _ in range(rows)]
    return with_scale, pa.table({"i": range(rows), "x": pa.array(with_scale, pa.decimal128(precision, scale)), **columns})


@pytest.mark.parametrize(("precision", "scale"), [(9, 2), (15, 15), (16, 0), (17, 1), (18, 2), (18, 18), (25, 23), (38, 0), (38, 2), (38, 22), (38, 38)])
def test_cast_gives_the_nearest_double(session, precision, scale):
    source = random.Random(precision * 100 + scale)
    values, rows = table(source, precision, scale, 4000)
    # float() of a Decimal is the nearest one.
    nearest = [float(value) for value in values]
    session.register("t", rows.append_column("f", pa.array(nearest)))
    got = pa.table(session.sql("SELECT x::DOUBLE AS a, x = f AS b, x::DOUBLE = f AS c, abs(x)::DOUBLE AS d FROM t ORDER BY i").collect())
    assert got["a"].to_pylist() == nearest
    assert got["b"].to_pylist() == got["c"].to_pylist() == [True] * len(values)
    assert got["d"].to_pylist() == [abs(value) for value in nearest]
    assert pa.table(session.sql("SELECT x FROM t").select(qe.col("x").cast(qe.Type.float64).alias("a")).collect())["a"].to_pylist() == nearest


@pytest.mark.parametrize("text", ["0.9999999999999999", "9007199254740990.00000000", "9007199254740993.0", "9007199254740993", "-9007199254740995.00", "0.12345678901234567890", "1.00000000000000000000000",
                                  "9999999999999999999999999999999999999.9", "0.00000000000000000000000000000000000001", "0.3", "0"])
def test_casts_of_literals(session, text):
    assert pa.table(session.sql(f"SELECT CAST({text} AS DOUBLE) AS a").collect())["a"].to_pylist() == [float(Decimal(text))]


def test_functions_and_operators_read_the_nearest_double(session):
    source = random.Random(7)
    values, rows = table(source, 18, 2, 3000)
    others = [decimal(source.randrange(1, 10**18), 2) for _ in values]
    session.register("t", rows.append_column("y", pa.array(others, pa.decimal128(18, 2))))
    got = pa.table(session.sql("SELECT x / y AS quotient, x * 2.5::DOUBLE AS product, sqrt(y) AS root, atan2(x, y) AS angle FROM t ORDER BY i").collect())
    pairs = [(float(x), float(y)) for x, y in zip(values, others)]
    assert got["quotient"].to_pylist() == [x / y for x, y in pairs]
    assert got["product"].to_pylist() == [x * 2.5 for x, _ in pairs]
    assert got["root"].to_pylist() == [math.sqrt(y) for _, y in pairs]
    assert got["angle"].to_pylist() == pytest.approx([math.atan2(x, y) for x, y in pairs], rel=1e-15)


@pytest.mark.parametrize("size", [1, 2, 3, 7])
@pytest.mark.parametrize(("precision", "scale"), [(9, 2), (15, 2), (18, 9), (30, 10), (38, 0)])
def test_averages_are_the_nearest_double(session, precision, scale, size):
    source = random.Random(precision * 10 + size)
    values = [decimal(source.randrange(10**precision) * source.choice([1, 1, -1]), scale) for _ in range(300 * size)]
    session.register("t", pa.table({"i": range(len(values)), "g": [i // size for i in range(len(values))], "x": pa.array(values, pa.decimal128(precision, scale))}))
    exact = [float(sum(map(Fraction, values[i:i + size])) / size) for i in range(0, len(values), size)]
    grouped = pa.table(session.sql("SELECT avg(x) AS a FROM t GROUP BY g ORDER BY g").collect())["a"].to_pylist()
    window = pa.table(session.sql("SELECT avg(x) OVER (PARTITION BY g) AS a FROM t ORDER BY i").collect())["a"].to_pylist()
    assert grouped == exact
    assert window == [value for value in exact for _ in range(size)]
    everything = pa.table(session.sql("SELECT avg(x) AS a, avg(DISTINCT x) AS b FROM t").collect()).to_pylist()
    assert everything == [{"a": float(sum(map(Fraction, values)) / len(values)), "b": float(sum(map(Fraction, set(values))) / len(set(values)))}]


def test_averages_of_large_integers_and_even_halves(session):
    session.register("t", pa.table({"i": pa.array([2**60 + 1, 2**60 + 130, 7], pa.int64()), "u": pa.array([2**64 - 1, 2**64 - 2, 1], pa.uint64()),
                                    "h": pa.array([Decimal(2**53 + 1), Decimal(2**53 + 2), None], pa.decimal128(20, 0))}))
    got = pa.table(session.sql("SELECT avg(i) AS i, avg(u) AS u, avg(h) AS h FROM t").collect()).to_pylist()[0]
    assert got == {"i": float(Fraction(2**61 + 138, 3)), "u": float(Fraction(2**65 - 2, 3)), "h": float(Fraction(2**54 + 3, 2))}
