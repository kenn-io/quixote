# SPDX-License-Identifier: MIT
"""Every way into a length of time and out of one, in each unit and at both ends of its range: numbers of all types that multiply and
divide it, texts with any number of digits, constants and parameters. The answers come from the integers of Python."""
import datetime
import re
from decimal import Context, Decimal

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")

NANOS = {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}
PRECISION = {"s": 0, "ms": 3, "us": 6, "ns": 9}  # INTERVAL(9) has nanoseconds
NAMES = {"s": "seconds", "ms": "milliseconds", "us": "microseconds"}
CONTEXT = Context(prec=60)
MOST = 2**63 - 1
ENDS = [0, 1, -1, 7, -1500, MOST, MOST - 1, -MOST, -MOST - 1]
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


FLOATS = {pa.float32(): [1.0, 0.5, -2.5], pa.float64(): [1.0, 0.5, -2.5, 3.0]}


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


def one(session, sql, **options):
    """The unit and the ticks of a result that is one length."""
    column = pa.table(session.sql(sql, **options).collect()).column(0)
    return column.type.unit, column.cast(pa.int64()).to_pylist()


@pytest.mark.parametrize("number", [*WHOLE, *DECIMALS, *FLOATS], ids=str)
@pytest.mark.parametrize("operator", ["*", "/"])
@pytest.mark.parametrize("unit", NANOS)
def test_every_number(session, unit, number, operator):
    """Whole numbers cut the rest off, as they do among themselves, and a DECIMAL rounds once. DOUBLE has no part in either."""
    numbers = [Decimal(text) for text in DECIMALS[number]] if number in DECIMALS else (WHOLE | FLOATS)[number]
    good, large = [], []
    for ticks in TICKS:
        if number in FLOATS and abs(ticks) > 2**53:
            continue  # A DOUBLE does not have them all.
        for factor in numbers:
            top, bottom = factor.as_integer_ratio()
            if operator == "/":
                top, bottom = bottom, top
            if not bottom:
                continue
            result = (toward_zero if number in WHOLE else nearest)(ticks * top, bottom)
            (good if -MOST - 1 <= result <= MOST else large).append((ticks, factor, result))
    texts = ["x * y", "y * x"] if operator == "*" else ["x / y"]

    def calculate(rows, texts):
        ticks, factors, _ = zip(*rows)
        session.register("t", pa.table({"n": range(len(rows)), "x": pa.array(ticks, pa.duration(unit)), "y": pa.array(factors, number)}))
        return [pa.table(session.sql(f"SELECT {text} AS v FROM t ORDER BY n").collect())["v"] for text in texts]

    # A row with a NULL computes nothing, also beside a number that would be too large.
    for found in calculate([*good, (None, numbers[-1], None), (MOST, None, None)], texts):
        assert found.type == pa.duration(unit)
        assert found.cast(pa.int64()).to_pylist() == [result for *_, result in good] + [None, None]
    for row in large[:3]:
        for text in texts:
            with pytest.raises(ValueError, match="does not fit|overflow"):
                calculate([(1, numbers[1], None), row], [text])


def test_products_around_every_width(session):
    """A product can need more bits than any number has, and to round it can carry over the last one of them."""
    products = {}
    for width in (63, 64, 127, 128):
        for tenths in range(-20, 21):
            top = 10 * 2**width + tenths
            if ticks := next((ticks for ticks in range(1, 1000) if top % ticks == 0 and top // ticks < 10**38), None):
                products[width, tenths] = (ticks, top // ticks)
    # 2^128 less a half is rounded to 2^128, and 2^63 less a half to one more than fits.
    assert {(128, -5), (64, -5), (63, -5), (63, -15), (63, 5)} <= products.keys() and len(products) > 80
    quotients = [(ticks, max(1, ticks * 10**37 // 2**width + more)) for ticks in (1, 7, MOST) for width in (62, 63, 64, 127, 128) for more in (-1, 0, 1)]
    checks = [("*", ticks, factor, 1, nearest(ticks * factor, 10)) for ticks, factor in products.values()] + [("/", ticks, factor, 37, nearest(ticks * 10**37, factor)) for ticks, factor in quotients]
    fitting = 0
    for operator, ticks, factor, scale, result in checks:
        for sign, other in ((1, 1), (-1, 1), (1, -1), (-1, -1)):
            session.register("t", pa.table({"x": pa.array([sign * ticks], pa.duration("us")), "y": pa.array([(Decimal(other * factor)).scaleb(-scale, CONTEXT)], pa.decimal128(38, scale))}))
            query = session.sql(f"SELECT x {operator} y AS v FROM t")
            if -MOST - 1 <= sign * other * result <= MOST:
                assert pa.table(query.collect())["v"].cast(pa.int64()).to_pylist() == [sign * other * result], (operator, sign * ticks, other * factor)
                fitting += 1
            else:
                with pytest.raises(ValueError, match="does not fit"):
                    query.collect()
    assert fitting > 50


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


@pytest.mark.parametrize("unit", NANOS)
def test_text_of_every_length(session, unit):
    """What the engine writes, it reads back: as a cast, and as a constant beside a column."""
    session.register("t", pa.table({"i": range(len(ENDS)), "x": pa.array(ENDS, pa.duration(unit))}))
    texts = pa.table(session.sql("SELECT CAST(x AS VARCHAR) AS v FROM t ORDER BY i").collect())["v"].to_pylist()
    for ticks, text in zip(ENDS, texts, strict=True):
        whole, rest = divmod(abs(ticks) * NANOS[unit], 10**9)
        seconds = f"{'-' if ticks < 0 else ''}{whole}.{rest:09} seconds"
        for same in (text, seconds, *([f"{ticks} {NAMES[unit]}"] if unit in NAMES else [])):
            assert one(session, f"SELECT CAST('{same}' AS INTERVAL({PRECISION[unit]}))") == (unit, [ticks]), same
            for condition in ("x = '{}'", "'{}' = x", "x IN ('{}', '5 days')", "x BETWEEN '{0}' AND '{0}'", "x IS NOT DISTINCT FROM '{}'", "nullif(x, '{}') IS NULL", "list_contains([x], '{}')"):
                assert pa.table(session.sql(f"SELECT x FROM t WHERE {condition.format(same)}").collect())["x"].cast(pa.int64()).to_pylist() == [ticks], (condition, same)
    for beyond in (MOST + 1, -MOST - 2):
        whole, rest = divmod(abs(beyond) * NANOS[unit], 10**9)
        with pytest.raises(ValueError, match="does not fit into|out of range"):
            one(session, f"SELECT CAST('{'-' if beyond < 0 else ''}{whole}.{rest:09} seconds' AS INTERVAL({PRECISION[unit]}))")


@pytest.mark.parametrize("unit", NANOS)
def test_text_with_any_number_of_digits(session, unit):
    """A cast cuts what its unit does not have. Beyond nanoseconds, the text is rounded to them."""
    for digits in range(13):
        fraction = "123456789987"[:digits]
        nanos = 10**9 + (int(fraction.ljust(12, "0")) + (500 if digits > 9 else 0)) // 1000
        for sign, text in ((1, "{} seconds"), (-1, "-{} seconds"), (1, "00:00:0{}"), (-1, "-00:00:0{}"), (-1, "{} seconds ago")):
            text = text.format(f"1.{fraction}" if digits else "1")
            assert one(session, f"SELECT CAST('{text}' AS INTERVAL({PRECISION[unit]}))") == (unit, [sign * (nanos // NANOS[unit])]), text


def test_constants_in_sql(session):
    """INTERVAL has microseconds."""
    for name, micros in {"microseconds": 1, "milliseconds": 1000, "seconds": 10**6, "minutes": 60 * 10**6, "hours": 3600 * 10**6, "days": 86400 * 10**6}.items():
        most, least = MOST // micros, -((MOST + 1) // micros)
        for count in (0, 1, -1, most, least):
            for form in (f"INTERVAL '{count} {name}'", f"INTERVAL ({count}) {name}", f"INTERVAL '{count}' {name}", f"to_{name}({count})", f"({count}) * INTERVAL 1 {name}"):
                assert one(session, f"SELECT {form}") == ("us", [count * micros]), form
        for count in (most + 1, least - 1):
            for form in (f"INTERVAL '{count} {name}'", f"to_{name}({count})"):
                with pytest.raises((ValueError, TypeError)):
                    one(session, f"SELECT {form}")


def test_parameters(session):
    for micros in ENDS:
        length = datetime.timedelta(microseconds=micros)
        assert one(session, "SELECT ? AS v", params=[length]) == ("us", [micros])
        session.register("t", pa.table({"x": pa.array(ENDS, pa.duration("us"))}))
        assert one(session, "SELECT x FROM t WHERE x = ?", params=[length]) == ("us", [micros])
        assert one(session, "SELECT x FROM t WHERE x IN (?, ?)", params=[length, None]) == ("us", [micros])


LENGTH, SAME, WHOLE_NUMBER, REAL, TRUTH = "length", "same", pa.int64(), pa.float64(), pa.bool_()
# What a NULL or a parameter beside the length x is, and the type of the result.
WITHOUT_TYPE = {
    "{} + x": (LENGTH, SAME), "x + {}": (LENGTH, SAME), "{} - x": (LENGTH, SAME), "x - {}": (LENGTH, SAME), "{} % x": (LENGTH, SAME), "x % {}": (LENGTH, SAME), "{} // x": (LENGTH, WHOLE_NUMBER), "x // {}": (LENGTH, WHOLE_NUMBER),
    "{} / x": (LENGTH, REAL), "x / {}": (REAL, SAME), "{} * x": (REAL, SAME), "x * {}": (REAL, SAME), **{f"x {o} {{}}": (LENGTH, TRUTH) for o in ("=", "<>", "<", ">=")}, **{f"{{}} {o} x": (LENGTH, TRUTH) for o in ("=", "<>", "<", ">=")},
    "x BETWEEN {} AND x": (LENGTH, TRUTH), "{} BETWEEN x AND x": (LENGTH, TRUTH), "{} IN (x)": (LENGTH, TRUTH), "nullif({}, x)": (LENGTH, SAME), "list_contains([x], {})": (LENGTH, TRUTH),
}


@pytest.mark.parametrize("unit", NANOS)
def test_null_without_a_type(session, unit):
    session.register("t", pa.table({"x": pa.array([2], pa.duration(unit))}))
    for form, (_, kind) in WITHOUT_TYPE.items():
        for length in ("x", "INTERVAL 1 SECOND"):
            if length != "x" and ("+" in form or form == "{} - x"):
                continue  # INTERVAL beside a bare NULL shifts a timestamp.
            text = re.sub(r"\bx\b", length, form)
            wanted = kind if kind != SAME else pa.duration(unit if length == "x" else "us")
            for sql, options in ((text.format("NULL"), {}), (text.format("?"), {"params": [None]})):
                result = pa.table(session.sql(f"SELECT {sql} AS v FROM t", **options).collect())["v"]
                assert result.type == wanted and result.to_pylist() == [None], (sql, options, str(result.type))


def test_the_type_of_a_parameter():
    adbc = pytest.importorskip("quixote.adbc")
    with adbc.connect() as connection, connection.cursor() as cursor:
        cursor.adbc_ingest("t", pa.table({"x": pa.array([2], pa.duration("ms"))}))
        for form, (kind, _) in WITHOUT_TYPE.items():
            assert cursor.adbc_prepare(f"SELECT {form.format('?')} FROM t").types == [pa.duration("ms") if kind == LENGTH else kind], form


@pytest.mark.parametrize("unit", NANOS)
def test_adbc(unit):
    adbc = pytest.importorskip("quixote.adbc")
    lengths = pa.array([*ENDS, None], pa.duration(unit))
    with adbc.connect() as connection, connection.cursor() as cursor:
        cursor.adbc_ingest("t", pa.table({"i": range(len(lengths)), "x": lengths}))
        cursor.execute("SELECT x FROM t ORDER BY i")
        assert cursor.fetch_arrow_table()["x"].combine_chunks().equals(lengths)
        for ticks in ENDS:
            given = pa.array([ticks], pa.duration(unit))
            cursor.execute("SELECT x, ? AS y FROM t WHERE x = ?", pa.record_batch([given, given], names=["a", "b"]))
            assert [column.combine_chunks() for column in cursor.fetch_arrow_table().columns] == [given, given]


@pytest.mark.parametrize("unit", ["ms", "us", "ns"])
def test_polars(session, unit):
    pl = pytest.importorskip("polars")
    session.register("p", pl.Series("x", [*ENDS, None], pl.Int64).cast(pl.Duration(unit)).to_frame())
    result = session.sql("SELECT x FROM p").to_polars()
    assert result.schema["x"] == pl.Duration(unit) and result["x"].cast(pl.Int64).to_list() == [*ENDS, None]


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
