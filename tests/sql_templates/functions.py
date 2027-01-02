"""Functions, operators and casts of single values, against DuckDB. Each file has a table of a few rows, and lists of expressions
over it. An expression in a pair has the type that Quixote gives it: DuckDB takes a small number in a statement as an INTEGER, and
Quixote as a BIGINT."""
import datetime as dt
from decimal import Decimal as D, ROUND_HALF_UP, localcontext
import itertools
import math
import struct

import pyarrow as pa


ONE = "CREATE TABLE one AS SELECT 1::BIGINT AS nr"  # For constants, which take another way than columns.


def table(**columns):
    return pa.table({name: pa.array(values, kind) for name, (kind, values) in columns.items()})


NUMBERS = table(
    x=(pa.float64(), [0.0, 0.5, -1.0, 2.0, 27.0, None, math.nan, math.inf, -math.inf]), f=(pa.float32(), [0.25, 1.0, -8.0, None, 3.0, 0.5, math.nan, math.inf, 2.0]),
    i=(pa.int64(), [0, 1, -1, 12, 18, None, 255, -256, 7]), j=(pa.int64(), [5, 0, 3, 8, 12, 1, None, 6, 21]), s=(pa.int8(), [1, 2, -3, 4, None, 6, 7, -8, 100]),
    u=(pa.uint64(), [0, 1, 2**64 - 1, 2**63, 255, None, 7, 8, 9]), d=(pa.int32(), [1, 2, None, 4, 5, 6, 7, 8, 9]))
OF_ONE_NUMBER = ["sin", "cos", "tan", "cot", "asin", "acos", "atan", "sinh", "cosh", "tanh", "asinh", "acosh", "atanh", "cbrt", "degrees", "radians", "isnan", "isinf", "isfinite"]
OF_TWO_NUMBERS = [
    "atan2(x, j)", "atan2(f, x)", "atan2(NULL, x)", "atan2(0, -1)", "gcd(i, j)", "gcd(s, i)", "gcd(-12, 18)", "gcd(0, 0)", "gcd(i, NULL)", "lcm(i, j)",
    "lcm(s, d)", "lcm(0, 5)", "lcm(-4, 6)", "greatest_common_divisor(i, 6)", "least_common_multiple(j, 6)", "i & j", "i | j", "xor(i, j)", "~i", "~s",
    "~u", "s & s", "s | d", "u & 255", "255 & u", "u | 1", "xor(u, 1)", "u >> 63", "j << 2", "j << s % 5 + 3", "i >> j", "i >> 1", ("s >> 1", "int64"),
    "u >> j::UBIGINT", "i & NULL", "NULL | j", ("0 << 64", "int64"), ("8 >> 64", "int64"), ("8 >> -1", "int64"), ("-8 >> 1", "int64"), "i >> 64", "s >> 8::TINYINT", "xor(NULL, u)",
    "xor(s, NULL)", "'2' ^ 3", "2 ** '0.5'", "power('2', '3')", "j ^ 2", "x ** 2", "f ^ 0.5", "2 ^ -1", "0 ^ 0", "10 ^ 400", "NULL ^ 2"]
# The bit operators share one level, below + and above ||, and comparisons come after them. A power binds tighter than *, and looser than
# a sign or a cast. ~ takes the sum after it, and IS DISTINCT FROM the comparison after it.
PRECEDENCE = [
    ("1 | 2 & 3", "int64"), ("1 & 2 | 4", "int64"), ("5 | 3 & 1", "int64"), ("1 | 1 << 2", "int64"), ("2 & 1 << 1", "int64"), ("1 << 2 << 1", "int64"),
    ("16 >> 1 << 1", "int64"), ("1 + 2 & 3", "int64"), ("1 & 2 + 3", "int64"), ("1 << 2 + 1", "int64"), ("2 * 3 & 1", "int64"), "8 | 1 || 'x'",
    "'x' || 1 | 2", "1 | 2 = 3", "5 & 3 = 1", "1 & 1 < 2", "4 >> 1 > 1", "NOT 5 & 1 = 1", "1 | 2 IN (3)", "3 BETWEEN 1 | 1 AND 1 | 4", "1 | NULL IS NULL",
    "2 ^ 3 ^ 2", "-3 ^ 2", "2 * 3 ^ 2", "2 ^ 2 * 3", "10 - 2 ** 3", "7 % 4 ^ 2", "2 ^ -1 ::INTEGER", "2 ^ 0.5::INTEGER", ("~1 + 1", "int64"),
    ("~5 & 3", "int64"), ("- ~1", "int64"), ("~ -1", "int64"), ("~ ~1", "int64"), ("2 * ~1 + 1", "int64"), ("~2 * 3 | 1", "int64"),
    "TRUE IS DISTINCT FROM NULL = FALSE", "TRUE IS NOT DISTINCT FROM 1 < 2", "1 IS DISTINCT FROM 2 IS NULL", "NULL IS DISTINCT FROM NULL IS NOT NULL",
    "i IS DISTINCT FROM j AND i = 1", "TRUE IS DISTINCT FROM 1 IN (1, 2)"]


def rounding(file):
    """Doubles that are rounded to a number of digits, by Python's exact arithmetic, and other numbers as DuckDB rounds them."""
    around = lambda x: (math.nextafter(x, 0.0), x, math.nextafter(x, math.inf))  # noqa: E731
    numbers = [2.0**53 - 1, 2.0**52 - 0.5, 2.0**51 - 0.25, 562949953421312.125, 70368744177664.0625, *around(450359962737049.25), *around(1.25), 2.675, 0.15, 0.0, 99.5,
               125.5, 995.0, 150.0, 1.25e17, *around(1e308)[:2], math.nextafter(math.inf, 0.0),
               # Near the smallest numbers a power of ten has few digits of its own.
               1e-310, 8e-310, 1e-309, 8e-315, 5e-324, 8e-324, 1.6044497325619615e-294, 3.717224755468287e-299, 4.3052648789141413e-308]
    x = [signed for number in numbers for signed in (number, -number)] + [math.inf, -math.inf, math.nan, None]
    digits = [-309, -308, -17, -2, -1, 0, 1, 2, 15, 22, 23, 100, 308, 309, 314, 323]
    with localcontext() as context:
        context.prec = 1000
        rounded = {f"r{k}": pa.array([one if one is None or not math.isfinite(one) else float(D(one).quantize(D(1).scaleb(-many), ROUND_HALF_UP)) for one in x])
                   for k, many in enumerate(digits)}
    file.arrow("t", table(x=(pa.float64(), x)))
    whole = pa.table({"nr": pa.array(range(len(x)), pa.int64()), **rounded})
    sql = f"SELECT nr, {', '.join(f'round(x, {many}) AS r{k}' for k, many in enumerate(digits))} FROM t"
    file.table_of(sql + " ORDER BY nr", whole)
    file.table_of(sql + " WHERE nr % 3 <> 1 ORDER BY nr", whole.take([nr for nr in range(len(x)) if nr % 3 != 1]))

    # A FLOAT is rounded by its own digits, and then to the nearest FLOAT.
    def nearest(value):
        near, = struct.unpack("I", struct.pack("f", abs(value)))
        some = [(struct.unpack("f", struct.pack("I", bits))[0], bits % 2) for bits in range(max(near - 1, 0), near + 2)]
        return math.copysign(min(some, key=lambda one: (abs(D(one[0]) - abs(value)), one[1]))[0], value)

    singles = [0.0, 0.125, 1.25, 2.5, 2.675, 0.15, 99.5, 16777215.0, 2.0**63, 3.342e38, 2.0**-149, 2.0**-127, *(struct.unpack("f", struct.pack("I", file.random.randrange(0x7F7F0000)))[0] for _ in range(300))]
    singles = [signed for single in singles for near in struct.unpack("f", struct.pack("f", single)) for signed in (near, -near)] + [math.inf, -math.inf, math.nan, None]
    digits = [-40, -38, -17, -1, 0, 1, 2, 9, 12, 13, 38, 45, 100]
    with localcontext() as context:
        context.prec = 300
        rounded = {f"r{k}": pa.array([one if one is None or not math.isfinite(one) else nearest(D(one).quantize(D(1).scaleb(-many), ROUND_HALF_UP)) for one in singles], pa.float32()) for k, many in enumerate(digits)}
    file.arrow("singles", table(x=(pa.float32(), singles)))
    file.table_of(f"SELECT nr, {', '.join(f'round(x, {many}) AS r{k}' for k, many in enumerate(digits))} FROM singles ORDER BY nr", pa.table({"nr": pa.array(range(len(singles)), pa.int64()), **rounded}))

    some = ["-125.500", "-1.250", "-0.500", "0.000", "0.500", "1.250", "125.500", None]
    file.arrow("v", table(x=(pa.float64(), [one and float(one) for one in some]), d=(pa.decimal128(7, 3), [one and D(one) for one in some])))
    file.compare("v", [f"{function}({column})" for function in ("abs", "floor", "ceil", "round") for column in "xd"] + [
        f"round({column}, {many})" for column in "xd" for many in (-100, -2, -1, 1, 6, 100) if (column, many) != ("x", 100)])  # DuckDB changes 125.5 there.
    # The largest numbers have no room for a carry.
    file.statement(f"CREATE TABLE ends AS SELECT * FROM (VALUES ({'9' * 38}), (-{'9' * 38}), (NULL)) AS q(d)", duckdb=False)
    file.query("SELECT d, round(d, -2147483648) AS a, round(d, 2147483647) AS b, abs(d) AS c FROM ends", [f"{name} decimal128(38, 0)" for name in "dabc"], [(sign + "9" * 38, "0", sign + "9" * 38, "9" * 38) for sign in ("", "-")] + [(None,) * 4], nosort=True)
    file.refused("Invalid", "overflow", "SELECT round(d, -1) FROM ends", "SELECT round(d, -38) FROM ends")


def arithmetic(file):
    file.arrow("t", NUMBERS)
    file.compare("t", [f"{function}({argument})" for function in OF_ONE_NUMBER for argument in ("x", "f", "i", "NULL", "CAST(j AS DECIMAL(10,2)) / 100", "0.5")])
    file.compare("t", OF_TWO_NUMBERS + PRECEDENCE)
    file.query("SELECT i & 1 AS odd, count(*) AS n FROM t WHERE j & 4 = 0 GROUP BY i & 1 ORDER BY odd")
    shift = "left shift out of range: it would lose bits of "
    file.refused("Invalid", shift + "int64", "1 << 63", "1 << 64", "1 << -1", "-1 << 1", "3 << 63", form="SELECT {} FROM t")
    file.refused("Invalid", shift + "int8", "1::TINYINT << 7::TINYINT", "s << 7::TINYINT", form="SELECT {} FROM t")
    file.refused("Invalid", shift + "uint8", "SELECT CAST(255 AS UTINYINT) << CAST(1 AS UTINYINT)")
    file.refused("Invalid", "gcd or lcm out of the range of int64", "lcm(9223372036854775807, 2)", "gcd(CAST(-9223372036854775808 AS BIGINT), 0)", form="SELECT {}")
    file.refused("Type", "operator & requires integers", "5.0 & 3", "'a' & 'b'", "TRUE & FALSE", form="SELECT {}")
    file.refused("Type", "operator & requires a cast between UBIGINT and a signed integer", "SELECT u & i FROM t")
    file.refused("Type", "operator ~ requires an integer", "SELECT ~1.5")
    file.refused("Type", "operator ^ requires a number", "DATE '2024-01-01' ^ 2", "TRUE ** 2", form="SELECT {}")
    file.refused("Type", "sin requires a number", "'x'::BLOB", "DATE '2024-01-01'", form="SELECT sin({})")
    for call, needs in (("xor", "integers"), ("gcd", "integers")):
        file.refused("Type", f"{call} requires {needs}", f"SELECT {call}(1.5, 2)")
    for call, needs in (("sin()", "1 argument"), ("sin(1, 2)", "1 argument"), ("atan2(1)", "2 arguments"), ("gcd(1)", "2 arguments"), ("xor(1)", "2 arguments")):
        file.refused("Invalid", f"{call.split('(')[0]} requires {needs}", f"SELECT {call}")


QUOTED = table(
    i=(pa.int32(), [1, 2, None]), big=(pa.int64(), [2**60, 5, None]), u=(pa.uint8(), [200, 7, None]), f=(pa.float64(), [1.5, 2.0, None]),
    m=(pa.decimal128(9, 2), [D("1.50"), D("2.25"), None]), s=(pa.string(), ["1", "x", None]), d=(pa.date32(), [dt.date(2024, 1, 1), None, dt.date(2024, 3, 1)]),
    ts=(pa.timestamp("us"), [dt.datetime(2024, 1, 1, 5), None, None]), b=(pa.bool_(), [True, None, False]))
BESIDE_A_VALUE = [
    "i = '1'", "'1' = i", "i <> '1'", "i > ' 1 '", "i = '1.5'", "big = '1152921504606846976'", "u < '100'", "f = '1.5'", "f >= '1e0'", "m = '1.5'",
    "'10' > 9", "i IN ('1', '3')", "i NOT IN ('1', NULL)", "i IN (1, '2')", "'2' IN (i, u)", "i BETWEEN '1' AND '1'", "f BETWEEN 0 AND '1.75'",
    "i IS DISTINCT FROM '1'", "d = '2024-01-01'", "d IN ('2024-01-01', '2024-03-01')", "big + '1'", "'10' - big", "nullif(i, '1')",
    "nullif(d, '2024-01-01')", "coalesce(i, '7')", "coalesce('7', i)", "coalesce(f, '7')", "coalesce(m, '7.123')", "coalesce(b, 'yes')",
    "coalesce(d, '2024-05-05')", "coalesce(ts, '2024-05-05 01:02:03')", "coalesce(ts, d, '2024-05-05')", "greatest(i, '5')", "least(d, '2024-02-01')",
    "coalesce(s, 'none')", "coalesce(NULL, 'a')", "CASE WHEN i = 1 THEN d ELSE '2024-05-05' END", "CASE WHEN i = 1 THEN '2024-05-05' ELSE d END",
    "CASE WHEN i = 1 THEN '5' ELSE i END", "CASE WHEN i = 1 THEN 'a' ELSE s END", "CASE i WHEN '1' THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END",
    ("CASE d WHEN '2024-01-01' THEN 1 ELSE 0 END", "int64"), "if(i = 1, d, '2024-05-05')", "CASE WHEN i = 1 THEN 1.5 ELSE '2.25' END"]


def quoted_literals(file):
    """A quoted literal takes the type of the numbers, dates and so on beside it."""
    file.arrow("t", QUOTED)
    file.compare("t", BESIDE_A_VALUE)
    # The same as with a cast, and of the type that the planner says. A comparison goes by that one.
    pairs = []
    for kind, operator in itertools.product(("TINYINT", "INTEGER", "BIGINT", "UTINYINT", "FLOAT", "DOUBLE", "DECIMAL(9,2)", "DECIMAL(38,10)"), ("+", "-", "*", "/", "//", "%", "^")):
        for form, number in ((f"6::{kind} {operator} {{}}", "'4'"), (f"{{}} {operator} 6::{kind}", "'9'")):
            pairs.append((form.format(number), form.format(f"{number}::{kind}")))
    for some in itertools.batched(pairs, 14):
        cells = [cell for a, b in some for cell in (f"({a}) = ({b})", f"typeof({a}) = typeof({b})")]
        file.query("SELECT " + ", ".join(f"{cell} AS x{k}" for k, cell in enumerate(cells)), [f"x{k} boolean" for k in range(len(cells))], [[True] * len(cells)])
    for text, kind, *statements in (("x", "int32", "SELECT * FROM t WHERE i = 'x'", "SELECT CASE WHEN i = 1 THEN i ELSE 'x' END FROM t"), ("x", "int64", "SELECT * FROM t WHERE i IN (1, 'x')"),
                                    ("", "int32", "SELECT * FROM t WHERE i = ''"), ("3000000000", "int32", "SELECT * FROM t WHERE i = '3000000000'"),
                                    ("x", "float64", "SELECT coalesce(f, 'x') FROM t"), ("a", "int64", "SELECT * FROM (VALUES (1), ('a')) v(x)")):
        file.refused("Invalid", f"'{text}' cannot be converted to {kind}", *statements)
    file.refused("Invalid", "expected ISO date YYYY-MM-DD, got: soon", "SELECT coalesce(d, 'soon') FROM t")
    # A text that is no literal needs a cast.
    file.refused("Type", "incompatible SQL types: int32 and utf8", "SELECT * FROM t WHERE i = s", "SELECT * FROM t WHERE i = lower('1')")
    file.refused("Type", "incompatible SQL types: date32 and utf8", "SELECT coalesce(d, s) FROM t")
    file.refused("Type", "incompatible SQL types: int32 and date32", "SELECT coalesce(i, d, '1') FROM t")


TOP = 2**64 - 1
LARGE = table(
    u=(pa.uint64(), [0, TOP, 2**63, None]), b=(pa.int64(), [2**63 - 1, -(2**63), 0, None]), i=(pa.int32(), [1, -1, 0, None]), d=(pa.decimal128(25, 0), [D(2**64), D(-1), D(10) ** 20, None]),
    p=(pa.decimal128(24, 1), [D("18446744073709551615.5"), D("0.5"), D(-1), None]), f=(pa.float64(), [2.0**64, -1.0, 1e30, None]))
BIG = [2**63, TOP, 2**64, -(2**63), -(2**63) - 1, 99999999999999999999, -99999999999999999999, int("9" * 37)]
LARGE_VALUES = [
    ("9223372036854775808", "decimal128(19, 0)"), ("18446744073709551615", "decimal128(20, 0)"), ("18446744073709551616", "decimal128(20, 0)"),
    "-9223372036854775808", ("-9223372036854775809", "decimal128(19, 0)"), ("99999999999999999999", "decimal128(20, 0)"),
    ("-99999999999999999999", "decimal128(20, 0)"), ("9999999999999999999999999999999999999", "decimal128(37, 0)"),
    ("18446744073709551615 + 1", "decimal128(21, 0)"), ("18446744073709551615 - 18446744073709551615", "decimal128(21, 0)"), "-(9223372036854775808)",
    ("18446744073709551615 * 2", "decimal128(22, 0)"), ("d - 18446744073709551616", "decimal128(26, 0)"), "18446744073709551616::DOUBLE",
    "18446744073709551615::UBIGINT", "18446744073709551615::VARCHAR", ("coalesce(u, 18446744073709551615)", "decimal128(20, 0)"),
    ("greatest(u, 9223372036854775808)", "decimal128(20, 0)"), ("coalesce(b, 18446744073709551616)", "decimal128(20, 0)"), "18446744073709551616 IS NULL",
    ("abs(-18446744073709551615)", "decimal128(20, 0)"), "u & 18446744073709551615::UBIGINT"]


def large_integers(file):
    """Whole numbers in a statement that need more than 64 bits."""
    file.arrow("t", LARGE)
    file.compare("t", LARGE_VALUES)
    forms = ["{0} = {1}", "{0} <> {1}", "{0} < {1}", "{1} <= {0}", "{0} IN (1, {1})", "{0} BETWEEN 1 AND {1}", "{0} IS DISTINCT FROM {1}", "(CASE {0} WHEN {1} THEN 1 ELSE 0 END) = 1"]
    file.compare("t", [form.format(column, number) for column in "ubidpf" for number in BIG for form in forms])
    for divisor in ("4", "-3", "(b + 1)", f"{2**63}::UBIGINT", "i"):
        whole = ", ".join(f"({one})::DECIMAL(38,0) AS x{k}" for k, one in enumerate((f"u // {divisor}", f"{divisor} // u", f"u % {divisor}")))
        file.query(f"SELECT nr, {whole} FROM t WHERE u > 0 AND {divisor} <> 0 ORDER BY nr")
    file.statement(f"CREATE TABLE many AS SELECT i AS k, CASE WHEN i % 7 <> 3 THEN CASE WHEN i % 2 = 1 THEN {TOP}::UBIGINT - (i // 2)::UBIGINT ELSE i::UBIGINT END END AS u FROM range(200) AS r(i)")
    for large in ([TOP], [2**63, TOP], [TOP - k for k in range(12)]):
        listed = ", ".join(map(str, [0, 4, *large]))
        for condition in (f"u IN ({listed})", f"u NOT IN ({listed})", f"u IN ({listed}, NULL)", f"u NOT IN ({listed}, NULL)", f"k > 20 AND u IN ({listed})", f"u IN ({listed}) OR k = 3", f"u IN ({TOP}, {2**64}, 4)"):
            file.query(f"SELECT k FROM many WHERE {condition} ORDER BY k")
    file.refused("Invalid", "invalid integer division", "SELECT u // i FROM t")
    file.refused("Invalid", "more than 38 digits", "SELECT " + "9" * 39, "SELECT -" + "9" * 39)


NULLIF = table(
    tiny=(pa.int8(), [1, 100, None]), i=(pa.int32(), [1, 10, None]), b=(pa.int64(), [2**53 + 1, 10, 3]), d=(pa.decimal128(3, 1), [D("1.5"), D("10.0"), None]),
    wide=(pa.decimal128(38, 20), [D("1.5"), D("10"), None]), f=(pa.float64(), [2.0**53, 10.0, 0.5]), s=(pa.string(), ["1", "x", None]),
    day=(pa.date32(), [dt.date(2024, 1, 1), dt.date(2024, 1, 2), None]), ts=(pa.timestamp("us"), [dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2, 12), None]))
# It has the type of its first argument. In some, one stands inside of the other or beside a DOUBLE, where = rounds both.
OF_NULLIF = [
    "nullif(i, 2.5)", "nullif(i, 1.0)", "nullif(i, 1)", "nullif(i, d)", "nullif(i, f)", "nullif(i, b)", "nullif(i, '1')", "nullif(i, 99999999999)",
    "nullif(tiny, 1)", "nullif(tiny, 1000)", "nullif(tiny, 100.0)", "nullif(b, i)", "nullif(b, f)", "nullif(b, 10.5)", "nullif(d, 10)", "nullif(d, 1000)",
    "nullif(d, 1.50)", "nullif(d, 12.345)", "nullif(d, i)", "nullif(d, f)", "nullif(d, wide)", "nullif(wide, d)", "nullif(wide, b)", "nullif(f, 10)",
    "nullif(f, d)", "nullif(day, ts)", "nullif(ts, day)", "nullif(day, '2024-01-01')", "nullif(day, TIMESTAMP '2024-01-01 12:00:00')", "nullif(s, 'x')",
    "nullif(s, s)", "nullif('1', i)", "nullif(i, NULL)", "nullif(d, NULL::DOUBLE)", "nullif(nullif(i, 1.0), 10.0)",
    "nullif(sum(i) OVER (), 11.0)::INTEGER", ("nullif(i + 1, 2.0) + 1", "int64"), ("coalesce(nullif(i, 1.0), 7)", "int64"),
    "nullif(nullif(nullif(tiny, i), b), d)", "nullif(nullif(b, f), 10)", "nullif(b, 9007199254740992::DOUBLE)", "nullif(b, 9007199254740992)",
    "nullif(f, wide)", "nullif(wide, f)", "nullif(i - tiny, b + 1)", "10 / nullif(d, 1.5)", ("10 // nullif(i, 1)", "int64"), "i % nullif(tiny, 100.0)"]


def nullif(file):
    file.arrow("t", NULLIF)
    file.compare("t", OF_NULLIF)
    for sql in ("SELECT nullif(i, 1.0) AS k, count(*) AS n FROM t GROUP BY 1 ORDER BY 1 NULLS LAST", "SELECT nr FROM t WHERE nullif(b, 10.0) > 3 ORDER BY nr", "SELECT max(nullif(day, ts)) AS v FROM t",
                "SELECT nullif(max(i), 10.0) AS v FROM t", "SELECT t.nr FROM t JOIN t u ON nullif(t.i, 1.0) = u.i ORDER BY 1"):
        file.query(sql)
    file.refused("Type", "incompatible SQL types", "SELECT nullif(i, day) FROM t")
    # Each level has an argument of a wider type. If the first one stood twice in the plan, 40 levels would never end, as in DuckDB.
    deep = "i"
    for level in range(40):
        deep = f"nullif({deep}, {('b', 'd', 'f', 'wide')[level % 4]})"
    file.query(f"SELECT {deep} AS v FROM t ORDER BY nr", ["v int32"], [(1,), (None,), (None,)])
    # Texts with offsets of two sizes. The type is that of the first one, also in a union with it.
    file.statement("CREATE TABLE u AS SELECT nr, s, l::LARGE_VARCHAR AS l FROM (VALUES (1, 'a', 'a'), (2, 'b', 'c'), (3, NULL, 'd'), (4, 'a longer text than twelve', NULL)) AS q(nr, s, l)", duckdb=False)
    for one, other, kind, left in (("s", "l", "utf8", [None, "b", None, "a longer text than twelve"]), ("l", "s", "large_utf8", [None, "c", "d", None])):
        file.query(f"SELECT nullif({one}, {other}) AS v FROM u ORDER BY nr", [f"v {kind}"], [(value,) for value in left])
        file.query(f"SELECT nullif({one}, {other}) AS v FROM u WHERE nr < 3 UNION ALL SELECT {one} FROM u WHERE nr < 2", [f"v {kind}"], [(value,) for value in [*left[:2], "a"]])


# Most dates take a fast way, and the last two lie outside of it.
DATES = table(
    d=(pa.date32(), [dt.date(2024, 1, 31), dt.date(2024, 2, 29), dt.date(1969, 12, 28), None, dt.date(1600, 2, 10), dt.date(2600, 2, 28)]),
    ts=(pa.timestamp("us"), [dt.datetime(2024, 1, 31, 1, 2, 3, 456789), dt.datetime(2024, 2, 29, 23, 59, 59), dt.datetime(1969, 12, 28, 13, 0, 0, 5), None, dt.datetime(1600, 2, 10, 5), dt.datetime(2600, 2, 28, 0, 0, 1)]),
    s=(pa.string(), ["2024-03-05 7:08", "1969-1-2 23:59", "2024-02-29 00:00", None, "1600-02-10 5:00", "2600-2-28 00:01"]), n=(pa.int64(), [1, 0, -1, None, 1, 0]),
    ns=(pa.timestamp("ns"), [1709622489123456789, 0, -1, None, None, 5]))
OF_DATES = [
    "dayname(d)", "monthname(d)", "dayname(ts)", "monthname(ts)", "last_day(d)", "last_day(ts)", "dayname(NULL)", "last_day(NULL)",
    "last_day(DATE '2023-02-01')", "last_day(DATE '1900-02-01')", "make_date(2020 + n, 2, 27 + n)", "make_date(NULL, 1, n)", "make_date(2000, 2, 29)",
    "CAST(make_date(0, 1, 1) AS VARCHAR) IS NOT NULL", "make_date(0, 1, 1) - make_date(2000, 1, 1)", "make_time(n + 1, 2, 3.5)",
    "make_time(1, 2, 3.1234567)", "make_time(0, 0, 0.0000005)", "make_time(0, 0, 0.0000025)", "make_time(1, 2, 60.5)",
    "make_timestamp(2024, 1, 2, 3, 4, 5.678901)", "make_timestamp(2024, 12, 31, 23, 59, 60.0)", "make_timestamp(2024, 1, 1, 24, 0, 0)",
    "make_timestamp(2024, 1, 1, 0, 0, 59.9999999)", "make_timestamp(2024, 1, n + 2, 3, 4, n + 1.25)", "date_add(d, INTERVAL 1 DAY)::TIMESTAMP",
    "date_add(ts, INTERVAL '1 month')", "date_add(d, 5)", "epoch_ms(d)", "epoch_ms(n)", "epoch_ms(1700000000123)", "epoch_ms(NULL)", "to_timestamp(n)",
    "make_timestamp_ms(n)", "make_timestamp_ms(1700000000123)", "make_timestamp_ms(-1)", "make_timestamp_ms(NULL)", "make_timestamp_ns(n)", "make_timestamp_ns(1700000000123456789)", "make_timestamp_ns(NULL)", "epoch_ns(make_timestamp_ns(n))",
    "to_timestamp(1.5)", "to_timestamp(-1.5)", "to_timestamp(0.0000005)", "to_timestamp(0.0000015)", "to_timestamp(n + 0.25)", "to_timestamp(NULL)",
    "datepart('year', d)", "datepart('dow', ts)",
    *(f"{part}({value})" for part in ("epoch", "quarter", "week", "weekofyear", "dayofweek", "weekday", "isodow", "dayofyear") for value in ("d", "ts"))]
INTERVALS = [
    "1 year 2 months", "1 month 1 day", "1 month -1 day", "1 month 1 day 2 hours", "1 year -2 months", "1 day 1 day", "1 month 40 days", "1 day 02:03:04",
    "1 day 02:03:04.5", "1 day -02:03:04", "1 day 02:03", "02:03:04", "-02:03:04", "1 DAY 2 Hours", "1h30m", "1d", "1 hr 5 mins 6 secs", "2 mons 3 w",
    "1 y 1 mon 1 d 1 h 1 m 1 s 1 ms 1 us", "1 decade", "2 centuries 1 decade", "1 millennium", "1.5 days", "1.3 weeks", "2.5 hours", "1.23456789 seconds",
    "1 year 2 months ago", "-1 day ago", "90 seconds 90 minutes", "2", "1.5", "  1   day  2   hours "]
WITH_INTERVALS = [
    "ts + INTERVAL '1h30m' IS NOT NULL", "ts + INTERVAL '2' IS NOT NULL", "ts + INTERVAL '02:03:04' IN (ts)",
    "ts + INTERVAL '1d' BETWEEN TIMESTAMP '2024-01-01' AND TIMESTAMP '2024-12-31'", "ts + INTERVAL '1h30m' NOT IN (ts)", "ts + INTERVAL '1' DECADE",
    "ts - INTERVAL 2 CENTURY", "ts + INTERVAL '1 day ago \n'", "date_add(INTERVAL '1 month 1 day', ts)", "INTERVAL '1 month 1 day' + ts"]
WIDTHS = [
    "1 day", "1 week", "1 month", "1 quarter", "1 year", "1 hour", "1 minute", "1 second", "1 millisecond", "15 minutes", "6 hours", "36 hours", "5 days", "2 weeks",
    "3 months", "5 months", "5 years", "1 day 12 hours", "1 year 6 months", "250 milliseconds"]


def dates(file):
    file.arrow("t", DATES)
    file.compare("t", OF_DATES + WITH_INTERVALS)
    # A date plus an interval without hours is a date. In DuckDB it is a timestamp.
    forms = ["ts + INTERVAL '{}'", "ts - INTERVAL '{}'", "INTERVAL '{}' + ts", "(d + INTERVAL '{}')::TIMESTAMP", "(d - INTERVAL '{}')::TIMESTAMP", "(DATE '2024-01-31' + INTERVAL '{}')::TIMESTAMP",
             "date_add(ts, INTERVAL '{}')", "TIMESTAMP '2024-03-31 12:00:00' - INTERVAL '{}'"]
    file.compare("t", [form.format(interval) for interval in INTERVALS for form in forms])
    file.compare("t", [f"time_bucket(INTERVAL '{width}', {value})" for width in WIDTHS for value in ("ts", "d", "TIMESTAMP '1999-12-30 05:00:00.123456'")])
    range_of = {"make_date: a year, month or day": ["make_date(2024, 2, 30)", "make_date(2024, 13, 1)", "make_date(2024, 1, 0)", "make_date(2023, 2, 29)", "make_date(5881580, 7, 12)", "make_date(9999999999, 1, 1)",
                                                    "make_timestamp(2024, 2, 30, 0, 0, 0)"],
                "make_time: an hour, minute or second": ["make_time(24, 0, 1)", "make_time(1, 60, 0)", "make_time(1, 2, 61)", "make_time(1, 2, -1)", "make_time(1, 2, CAST('nan' AS DOUBLE))",
                                                         "make_timestamp(2024, 1, 1, 25, 0, 0)", "make_timestamp(2024, 1, 1, 24, 0, 1)"]}
    for message, calls in range_of.items():
        file.refused("Invalid", f"{message} is out of range", *calls, form="SELECT {}")
    file.refused("Invalid", "cast overflow: a value does not fit int64", "to_timestamp(CAST('inf' AS DOUBLE))", "to_timestamp(1e20)", form="SELECT {}")
    # Only a row that is read can fail.
    file.query("SELECT " + ", ".join(f"{call} AS x{k}" for k, call in enumerate(itertools.chain(*range_of.values()))) + " FROM t WHERE n > 5 ORDER BY nr")
    for call, needs in (("make_date(2024.6, 1, 1)", "integers"), ("dayname(5)", "a DATE or TIMESTAMP"), ("strftime(TIME '01:02:03', '%H')", "a DATE or TIMESTAMP"),
                        ("time_bucket(INTERVAL '1 day', 5)", "a DATE or TIMESTAMP"), ("to_timestamp(DATE '2024-01-01')", "a number"), ("strftime(d, CAST(NULL AS INTEGER))", "a format string")):
        file.refused("Type", f"{call.split('(')[0]} requires {needs}", f"SELECT {call} FROM t")
    file.refused("Invalid", "make_date requires a year, month and day", "SELECT make_date(2024, 1)")
    file.refused("Invalid", "invalid timestamp literal: x", "SELECT last_day('x')")
    file.refused("Invalid", "invalid INTERVAL '", "", "day", "1 year, 2 months", "1 year 2", "1 day 1:2:3 4 hours", "- 1 day", "02:03.5", "1 day ago 2 days", form="SELECT ts + INTERVAL '{}' FROM t")
    file.refused("Invalid", "INTERVAL is out of range", "99999999999999999999 days 1 hour", "9223372036854775807 years 1 day", form="SELECT ts + INTERVAL '{}' FROM t")
    file.refused("Invalid", "unknown unit 'foo' in INTERVAL '1 foo'", "SELECT ts + INTERVAL '1 foo' FROM t")
    file.refused("Invalid", "unknown unit 'e' in INTERVAL '1e2 days'", "SELECT ts + INTERVAL '1e2 days' FROM t")
    # Not two seconds in a column named fortnight.
    file.refused("Invalid", "unknown unit 'fortnight'", "SELECT ts + INTERVAL '2' fortnight FROM t")
    file.refused("NotImplemented", "INTERVAL does not support fractions of months, quarters or years", "SELECT ts + INTERVAL '1.5 months' FROM t")
    file.refused("Invalid", "Write a sum of two as one", "SELECT INTERVAL '1 day' + INTERVAL '1 month' + ts FROM t")
    file.refused("Invalid", "time_bucket requires a positive interval", "0 days", "-1 day", form="SELECT time_bucket(INTERVAL '{}', ts) FROM t")
    file.refused("NotImplemented", "time_bucket cannot mix months with days or time", "SELECT time_bucket(INTERVAL '1 month 1 day', ts) FROM t")


SPECIFIERS = [
    "%a", "%A", "%w", "%u", "%d", "%-d", "%b", "%h", "%B", "%m", "%-m", "%y", "%-y", "%Y", "%H", "%-H", "%I", "%-I", "%p", "%M", "%-M", "%S", "%-S", "%f", "%n",
    "%g", "%j", "%-j", "%U", "%W", "%V", "%G", "%%", "%x", "%X", "%T", "%c", "%z", "%Z"]
# A text and its format, first those that match.
READ = [
    ("2024-01-01", "%Y-%m-%d"), ("2024-1-5", "%Y-%m-%d"), ("20240105", "%Y%m%d"), ("240105", "%y%m%d"), ("12:30", "%H:%M"), ("5", "%d"), ("2024", "%Y"),
    ("123", "%Y"), ("2024 60", "%Y %j"), ("2024 60 5", "%Y %j %m"), ("12 AM", "%I %p"), ("12 pm", "%I %p"), ("01:00 PM", "%H:%M %p"), ("5 PM 3", "%I %p %H"),
    ("12", "%I"), ("1.5", "%S.%f"), ("1.12", "%S.%g"), ("68", "%y"), ("69", "%y"), ("JAN 5 2024", "%b %d %Y"), ("march 5 2024", "%B %d %Y"),
    ("Mon 2024-03-05", "%a %Y-%m-%d"), ("Tuesday", "%A"), ("2024%", "%Y%%"), ("2024-01-01T05:06:07", "%Y-%m-%dT%H:%M:%S"), ("é2024", "é%Y"),
    ("2024-1-1 1:2:3", "%c"), ("07:08:09", "%X"), ("  2024-01-01  ", "%Y-%m-%d"), ("2024  01", "%Y %m"), ("2024 01", "%Y  %m"), ("2024 1", "%Y %-m"), ("PM", "%p"),
    ("AM", "%p"), ("00:30 AM", "%H:%M %p"), ("00:30 PM", "%H:%M %p"), ("2024-01-01 00:00 +0530", "%Y-%m-%d %H:%M %z"),
    ("2024-01-01 00:00 -05:30", "%Y-%m-%d %H:%M %z"), ("2024-01-01 00:00 +05", "%Y-%m-%d %H:%M %z")]
NOT_READ = [
    ("13:30 PM", "%H:%M %p"), ("00 PM", "%I %p"), ("2024-13-01", "%Y-%m-%d"), ("2024-02-30", "%Y-%m-%d"), ("2023 366", "%Y %j"), ("2024 0", "%Y %j"),
    ("24:00", "%H:%M"), ("60", "%S"), ("13 PM", "%I %p"), ("0 PM", "%I %p"), ("13:00 PM", "%H:%M %p"), ("12345", "%Y"), ("-2024", "%Y"), ("", "%Y"),
    ("2024-01-01x", "%Y-%m-%d"), ("202401", "%Y %m"), ("2024 01", "%Y%m"), ("2024", "%Y "), ("2024X", "%Yx"), ("Janu 5", "%b %d"), ("99", "%m"), ("0", "%d"),
    ("1.1234567", "%S.%f"), ("1.", "%S.%f"), ("2024-01-01 +5", "%Y-%m-%d %z"), ("2024-01-01 05", "%Y-%m-%d %z"), ("2024-01-01Z", "%Y-%m-%d%z")]


def formats(file):
    """strftime writes a date, and strptime reads one."""
    file.arrow("t", DATES)
    file.compare("t", [form.format(one) for one in SPECIFIERS for form in ("strftime(ts, '{}')", "strftime(d, '[{}] é')")])
    file.compare("t", ["strftime(ts, '%Y-%m-%d %H:%M:%S.%f')", "strftime('%Y/%m', d)", "strftime(d, '%Y' || '-%m')", "strftime('%Y' || '-%m', d)", "strftime(d, NULL)", "strftime(ns, '%S %f %n %g')",
                       "strftime(lower('X'), d)", "strftime(d, lower('X'))", "strftime('Year', d)", "strftime(d, 'Year')", "strftime(TIMESTAMPTZ '2024-01-01 01:02:03+02', '%c %z %Z')",
                       "strptime(s, '%Y-%m-%d %H:%M')", "strftime(strptime('1.123456789', '%S.%n'), '%n')", *(f"strftime(DATE '{day}', '%Y|%y|%G|%j')" for day in ("0044-03-15", "0044-03-15 (BC)", "12024-03-15"))])
    # Week numbers around New Year, and AM or PM of every hour.
    file.query("SELECT i, strftime(DATE '2018-12-25' + i, '%Y %G %V %U %W %j %u %w') AS w FROM (VALUES (0), (6), (7), (12), (13), (371), (372), (378), (737), (738), (739), (1102), (1103), (1833), (1834)) v(i) ORDER BY i", whole="int64")
    file.query("SELECT i, strftime(make_timestamp(2024, 1, 1, i, 30, 0), '%I %-I %p') AS h FROM range(24) r(i) ORDER BY i")
    # Each row has a format of its own. The formats with an offset give another type.
    file.arrow("texts", table(s=(pa.string(), [one for one, _ in READ + NOT_READ])))
    for zone, function, pairs in itertools.product((False, True), ("strptime", "try_strptime"), (READ, READ + NOT_READ)):
        if function == "try_strptime" or pairs is READ:
            whens = " ".join(f"WHEN {nr} THEN {function}(s, '{spec}')" for nr, (_, spec) in enumerate(pairs) if ("%z" in spec) == zone)
            file.query(f"SELECT nr, CASE nr {whens} END AS t FROM texts ORDER BY nr")
    for one, spec in NOT_READ:
        file.refused("Invalid", "strptime: ", f"SELECT strptime(s, '{spec}') FROM (VALUES ('{one}')) v(s)")
    for bad in ("%Q", "%", "", "%-f"):
        file.refused("Invalid", "format", f"SELECT strptime(s, '{bad}') FROM t")
        file.refused("Invalid", "format", f"SELECT strftime(d, '{bad}') FROM t")
    # A week number does not say which day, and a zone name needs a time zone database.
    file.refused("NotImplemented", "strptime", "%Y %U", "%Y %W", "%G %V", "%H %Z", form="SELECT strptime(s, '{}') FROM t")
    file.refused("NotImplemented", "constant", "SELECT strftime(d, s) FROM t")


# The last byte of the last text is also that of the character beside it.
TEXTS = table(
    s=(pa.string(), ["hello", "xxhixx", "日本語日", "éaé", "", None, "a,b", " pad ", "x" * 40, "a©"]), c=(pa.string(), ["ho", "x", "日", "é", "a", "x", None, " ", "yx", "é"]),
    i=(pa.int64(), [2, -2, 0, 1, 5, 3, 2, None, -40, 1]), n=(pa.int64(), [3, 1, -1, 2**63 - 1, 0, 2, 1, 2, -(2**63), 2]), j=(pa.int8(), [-1, 0, 1, 127, -128, None, 15, 16, 17, 18]),
    u=(pa.uint64(), [0, 1, 2**64 - 1, 255, None, 4096, 7, 8, 9, 10]), b=(pa.binary(), [b"", b"\x00\xff", None, b"abc", b"\xc3", b"a", b"b", b"c", b"d" * 100, b"e"]))
OF_TEXTS = [
    "trim(BOTH 'x' FROM s)", "trim('x' FROM s)", "trim(LEADING 'hx' FROM s)", "trim(TRAILING 'lo' FROM s)", "trim(BOTH FROM s)", "trim(LEADING FROM s)",
    "trim(s, 'x')", "ltrim(s, 'éx日h')", "rtrim(s, 'éx日o')", "trim(s, c)", "trim(BOTH c FROM s)", "ltrim(s, c) || '|' || rtrim(s, c)", "trim(s, '')",
    "trim(s, NULL)", "trim(upper(s), upper(c))", "ltrim(s, 'b' || c)"]
SLICES = [
    "s[1:2]", "s[:2]", "s[2:]", "s[:]", "s[-2:]", "s[:-2]", "s[-3:-2]", "s[3:2]", "s[0:2]", "s[-100:2]", "s[2:100]", "s[1]", "s[0]", "s[-1]", "s[6]",
    "s[-6]", "s[NULL]", "s[NULL:2]", "s[2:NULL]", "s[i:n]", "s[i]", "s[i:]", "s[:n]", "s[i + 1:length(s) - 1]", "s[1:3][2]", "reverse(s)[1:2]",
    "(s || c)[-3:]", "s[2::INT:3]", "s[1:2] || s[-1]", "array_extract(s, 2)", "array_slice(s, 2, 3)"]
SUBSTRINGS = [
    "substr(s, -2)", "substr(s, -2, 1)", "substr(s, 0, 2)", "substr(s, i)", "substr(s, i, length(c))", "substr(s, 2, i)", "substr(s, strpos(s, ',') + 1)",
    "substr(s, 1, strpos(s, ',') - 1)", "substring(s FROM i FOR 2)", "substr(s, NULL)", "substr(s, 1, NULL)", "substr(s, 1 + 1, 2 * 1)",
    "substr(s, 3, -1)"]
OF_BYTES = [
    "bit_length(s)", "strlen(s)", "hex(s)", "to_hex(s)", "hex(b)", "hex(i)", "hex(n)", "hex(j)", "to_hex(j)", "hex(u)", "md5(s)", "md5(b)", "hex(NULL)",
    "md5(NULL)", "bit_length(NULL)", "lower(hex(lower(s)))", "md5(s || c)", "hex(255)", "to_hex(-1)", "md5('')", "hex('')", "hex(0)", "bit_length('é')"]


def texts(file):
    file.arrow("t", TEXTS)
    file.compare("t", OF_TEXTS + SLICES + SUBSTRINGS + OF_BYTES)
    file.query("SELECT s[1] AS first, count(*) AS n FROM t WHERE trim(s, 'x') <> '' GROUP BY s[1] ORDER BY 1")
    file.query("SELECT s FROM t WHERE substr(s, i) LIKE '%l%' ORDER BY s")
    # Every position, from columns and as constants.
    file.statement(ONE)
    file.statement("CREATE TABLE p AS SELECT i::BIGINT AS i FROM range(-8, 9) AS r(i)")
    file.query("SELECT s, a.i AS a, b.i AS b, s[a.i:b.i] AS x0, s[a.i] AS x1, s[a.i:] AS x2, s[:b.i] AS x3, substring(s, a.i, b.i) AS x4, substring(s, a.i) AS x5"
               " FROM (VALUES (''), ('a'), ('héllo'), ('日本語xyz')) v(s), p a, p b ORDER BY s, a.i, b.i")
    file.compare("one", [f"{cell}" for a in range(-6, 7) for cell in (f"substring('héllo', {a})", *(form.format(a, b) for b in (-6, -2, -1, 0, 1, 3, 6) for form in ("substring('héllo', {}, {})", "'héllo'[{}:{}]")))], rows="")
    # A NULL without a type keeps the condition that it depends on.
    nulls = ["CASE WHEN i > 1 THEN NULL END", "CASE i WHEN 2 THEN NULL ELSE NULL END", "coalesce(NULL, NULL)", "nullif(NULL, NULL)", "CASE WHEN 10 / i > 2 THEN NULL END"]
    file.compare("t", [f"{function}({null})" for function in ("hex", "to_hex", "md5", "bit_length") for null in nulls], rows=" WHERE i <> 0")
    for function in ("hex", "to_hex", "md5", "bit_length", "upper"):
        file.refused("Invalid", "division by zero", "CASE WHEN 1 % 0 = 1 THEN NULL END", "CASE WHEN 10 % i = 1 THEN NULL END", "CASE 10 % i WHEN 1 THEN NULL ELSE NULL END", form=f"SELECT {function}({{}}) FROM t")
    for call, kind in (("hex(1.5)", "decimal128(2, 1)"), ("hex(true)", "boolean"), ("hex(DATE '2024-01-01')", "date32"), ("md5(5)", "int64"), ("bit_length(5)", "int64")):
        file.refused("Type", f"{call.split('(')[0]} does not accept {kind}", f"SELECT {call}")
    file.refused("Type", "a slice requires a string or a list, got binary", "SELECT b[1:2] FROM t")
    file.refused("Type", "a slice requires a string or a list, got int64", "SELECT i[1:2] FROM t")
    file.refused("Type", "requires a string, not a BLOB", "SELECT trim(b, 'a') FROM t", "SELECT substr(b, 1) FROM t")
    file.refused("Type", "a position must be an integer", "SELECT s['a':'b'] FROM t", "SELECT substr(s, 1.5) FROM t")
    file.refused("Type", "subscript requires a list, a map, a struct or text", "SELECT i[1] FROM t")
    file.refused("Invalid", "trim requires a string and the characters to remove", "SELECT trim(s, 'a', 'b') FROM t", "SELECT trim('a' FROM s, 'b') FROM t")
    file.refused("Invalid", "unexpected token in expression: ']'", "SELECT s[] FROM t")
    file.refused("Invalid", "unexpected token in expression: ')'", "SELECT trim(BOTH) FROM t")
    file.refused("Invalid", "expected ']', got ':'", "SELECT s[1:2:1] FROM t")
    file.refused("Invalid", "md5 requires one argument", "SELECT md5(s, s) FROM t")


WORDS = table(s=(pa.string(), ["a,b,c", "", None, ",", "a,,b,", "no separator", "ä,ö;日本", "a--b---c", "x", ",a"]), sep=(pa.string(), [",", ",", ",", None, ",", "", ";", "--", "xyz", ""]))
SPLITS = [
    "str_split(s, ',')", "split(s, ',')", "string_to_array(s, ',')", "string_split(NULL, ',')", "string_split('', '')", "string_split(s, ',')[2]",
    "string_split(s, ',')[-1]", "string_split(s, ',')[2:]", "len(string_split(s, ','))", "list_contains(string_split(s, ','), 'b')",
    "string_split(s, ',') = ['', '']", "string_split(string_split(s, ',')[1], '-')", "[string_split(s, ','), ['q']]",
    "TRY_CAST(string_split(s, ',') AS INTEGER[])"]


def splits(file):
    file.arrow("t", WORDS)
    file.compare("t", [f"string_split({one}, {separator})" for one in ("s", "s || ',z'", "'x,y'", "coalesce(s, '-')", "CASE WHEN nr > 4 THEN s END")
                       for separator in ("','", "'--'", "''", "'本'", "sep", "NULL", "',' || ''", "'a,b'")] + SPLITS)
    for sql in ("SELECT nr FROM t WHERE string_split(s, ',')[1] = 'a' ORDER BY nr", "SELECT string_split(s, ',')[1] AS first, count(*) AS n FROM t GROUP BY first ORDER BY first",
                "SELECT list(string_split(s, ',') ORDER BY nr) AS l FROM t", "SELECT min(string_split(s, ',')) AS l FROM t", "SELECT max(string_split(s, ',')) AS l FROM t GROUP BY nr > 5 ORDER BY 1"):
        file.query(sql)
    file.refused("Type", "string_split requires a string, got int64", "SELECT string_split(nr, ',') FROM t", "SELECT string_split(s, nr) FROM t")
    file.refused("Invalid", "split requires a string and a separator", "SELECT string_split(s) FROM t", "SELECT split(s, ',', 2) FROM t")


VALUES = table(
    b=(pa.bool_(), [True, False, None]), i=(pa.int64(), [7, 0, -1]), f=(pa.float32(), [1.5, 0.0, -0.1]), g=(pa.float64(), [1e20, 0.0, None]),
    m=(pa.decimal128(10, 2), [D("1.50"), D("0.00"), D("-0.05")]), h=(pa.decimal128(38, 0), [D(10**37), D(0), None]), s=(pa.string(), ["1", "0", None]))
CASTS = [
    "CAST(m AS VARCHAR)", "CAST(h AS VARCHAR)", "CAST(b AS VARCHAR)", "CAST(g AS VARCHAR)", "CAST(f AS VARCHAR)", "CAST(b AS DOUBLE)",
    "CAST(b AS DECIMAL(3,2))", "CAST(m AS BOOLEAN)", "CAST(h AS BOOLEAN)", "CAST(g AS BOOLEAN)", "CAST(f AS BOOLEAN)", "TRY_CAST(b AS DECIMAL(1,1))",
    "m || 'x'", "b || '-' || g", "concat(b, m, g, f, i)", "concat_ws('/', m, b, g)", "CAST(sum(i) OVER () AS VARCHAR)",
    "CAST(CAST(m AS VARCHAR) AS DECIMAL(10,2))", "CAST(-m AS VARCHAR)", "CAST(CAST(1 AS DECIMAL(38,0)) AS VARCHAR)",
    "CAST(CAST(-0.5 AS DECIMAL(38,37)) AS VARCHAR)", "CAST(CAST('nan' AS DOUBLE) AS BOOLEAN)", "CAST(CAST('-0.0' AS DOUBLE) AS BOOLEAN)"]
BOOLEANS = ["true", "TRUE", "True", "t", "T", "yes", "YES", "y", "1", "false", "False", "f", "F", "no", "N", "0"]
NOT_BOOLEAN = ["", " true", "true ", "on", "off", "2", "tru", "01", "1.0", "null", "é"]
DECIMALS = [
    "1", "1.005", "1.015", "-1.005", "1.004999", "0.995", "-0.005", "-0.004", " 1.5 ", '\t1.5\n', "+1.5", ".5", "5.", "1e2", "1E+2", "1e-2", "1.5e3", "99999999.99",
    "99999999.994", "99999999.995", "100000000", "00012", "-0", "0e999", "1e40", "1e-50", "12345678901234567890123456789012345678",
    "123456789012345678901234567890123456789", "0.0000000000000000000000000000000000000000000000000000000000001", "", " ", ".", "-", "+", "e5", "1e", "1e+", "1,000",
    "1 000", "--1", "1.2.3", "$5", "nan", "inf", "0x10", "١"]
FLOATS = [
    "0", "-0.0", "1", "-1", "0.1", "100000", "123456", "1e7", "123456789012345", "1234567890123456", "12345678901234567", "1e15", "1e16", "9999999999999998", "1e17",
    "1.5e16", "0.001", "0.0001", "0.00012", "0.00001", "0.000012345", "1e-7", "1e21", "123456.789", "3.14159265358979", "0.30000000000000004",
    "1.7976931348623157e308", "5e-324"]


def casts(file):
    file.arrow("t", VALUES)
    file.compare("t", CASTS)
    file.arrow("words", table(s=(pa.string(), BOOLEANS + NOT_BOOLEAN)))
    file.query("SELECT nr, TRY_CAST(s AS BOOLEAN) AS b FROM words ORDER BY nr")
    file.query(f"SELECT nr, s::BOOLEAN AS b FROM words WHERE nr < {len(BOOLEANS)} ORDER BY nr")
    file.refused("Invalid", "cannot be converted to bool", *NOT_BOOLEAN, form="SELECT CAST(s AS BOOLEAN) FROM (VALUES ('{}')) v(s)")
    kinds = ["DECIMAL(10,2)", "DECIMAL(4,1)", "DECIMAL(38,0)", "DECIMAL(18,3)"]
    file.arrow("numbers", table(s=(pa.string(), DECIMALS)))
    file.compare("numbers", [f"TRY_CAST(s AS {kind})" for kind in kinds])
    for kind in kinds:
        file.query(f"SELECT nr, CAST(s AS {kind}) AS d FROM (SELECT * FROM numbers WHERE TRY_CAST(s AS {kind}) IS NOT NULL) q ORDER BY nr")
    # As constants, too. A number gives the shortest digits that read as the same number.
    file.statement(ONE)
    file.compare("one", [f"TRY_CAST({one!r} AS {kind})" for one in DECIMALS if one.isprintable() for kind in kinds], rows="")
    small = [value for value in FLOATS if 1e-30 < abs(float(value)) < 1e30 or not float(value)]
    file.compare("one", [f"CAST(CAST('{value}' AS {kind}) AS VARCHAR)" for kind, some in (("DOUBLE", FLOATS), ("FLOAT", small)) for value in some], rows="")
    file.query("SELECT CAST(x AS VARCHAR) AS s FROM (SELECT CAST(s AS DOUBLE) AS x FROM (VALUES ('nan'), ('inf'), ('-inf')) v(s)) z ORDER BY s")
    # A NULL without a type takes that of the cast.
    file.statement("CREATE VIEW nulls AS SELECT 1 AS k, NULL AS n")
    for source in ("(SELECT NULL AS n) z", "(SELECT NULL AS n, 1 AS k) z", "nulls z"):
        file.query("SELECT " + ", ".join(f"CAST(z.n AS {kind}) AS x{k}" for k, kind in enumerate(("DATE", "TIMESTAMP", "VARCHAR", "DECIMAL(10,2)", "BOOLEAN", "BIGINT", "TIME"))) + f" FROM {source}")
    file.refused("Invalid", "converted to decimal", "", "1,000", "100000000", "99999999.995", form="SELECT CAST(s AS DECIMAL(10,2)) FROM (VALUES ('{}')) v(s)")
    file.refused("Invalid", "cast overflow", "SELECT CAST(b AS DECIMAL(1,1)) FROM t")


BYTES = table(b=(pa.binary(), [b"abc", b"", None, b"\x00\xff\n", b"a\\'\"~ \x7f", "ä".encode()]))
BLOBS = table(s=(pa.string(), ["abc", "", None, r"\xAA", r"a\x41\x5cb", "a b'\"~", "ä€", r"\x4", r"\q", r"\X41", "a\\", r"\xG0"]))


def blobs(file):
    """A cast writes a byte that is no ASCII as \\xAA, as DuckDB does."""
    file.arrow("b", BYTES)
    file.arrow("t", BLOBS)
    file.compare("b", ["CAST(b AS VARCHAR)", "b::BLOB", "CAST(CAST(b AS VARCHAR) AS BLOB) = b", "length(b::VARCHAR)", "CASE WHEN nr <> 3 THEN decode(b) END"])
    file.compare("t", ["TRY_CAST(s AS BLOB)", "CASE WHEN nr < 6 THEN CAST(s AS BLOB) END", "encode(s)", "decode(encode(s))", "octet_length(encode(s))",
                       "CAST('abc' AS BLOB)", "'abc'::BYTEA", r"'\xAA\x5c\x00'::VARBINARY", r"'a\x41b'::BINARY", "''::BLOB", "NULL::BLOB", r"'\xAA\x41b'::BLOB::VARCHAR", "X'27220a7E7f'::VARCHAR", "X''::VARCHAR",
                       "TRY_CAST('ä' AS BLOB)", r"TRY_CAST('\xZZ' AS BLOB)", "TRY_CAST('a\\' AS BLOB)", r"TRY_CAST('\x4' AS BLOB)", "encode('ä')", "decode('ab'::BLOB)", "encode(NULL)", "decode(NULL)"])
    for sql in ("SELECT s::BLOB AS k, count(*) AS n FROM t WHERE nr < 6 GROUP BY k ORDER BY k", "SELECT t.nr, b.nr AS j FROM t JOIN b ON TRY_CAST(t.s AS BLOB) = b.b ORDER BY 1, 2",
                "SELECT min(s::BLOB) AS low, max(s::BLOB) AS high FROM t WHERE nr < 6"):
        file.query(sql)
    for condition in ("b = 'abc'", r"b = '\x00\xFF\x0A'", "b IN ('abc', '')", "b > 'abb'", "b <> 'abc'::BLOB", "'abc' = b", "b BETWEEN 'a' AND 'abd'"):
        file.query(f"SELECT count(*) AS n FROM b WHERE {condition}")
    file.refused("Invalid", "a string cannot be converted to binary. Write a backslash", r"SELECT '\xZZ'::BLOB", "SELECT 'ä'::BLOB", "SELECT b FROM b WHERE b = 'ä'", "SELECT CAST(s AS BLOB) FROM t")
    file.refused("Invalid", "the bytes are not valid UTF-8", "SELECT decode(b) FROM b", "SELECT decode(X'ff')")
    for one, other, sql in (("int64", "binary", "nr AS BLOB"), ("binary", "int64", "b AS BIGINT"), ("boolean", "binary", "TRUE AS BLOB"), ("binary", "date32", "b AS DATE")):
        file.refused("Type", f"cannot cast {one} to {other}", f"SELECT CAST({sql}) FROM b")
    file.refused("Type", "encode requires a string, not a BLOB", "SELECT encode(b) FROM b")
    file.refused("Type", "decode requires a BLOB", "SELECT decode(s) FROM t")
    # These would otherwise work on the text \\x00\\xFF\\x0A.
    file.refused("Type", "incompatible SQL types: binary and utf8", "SELECT upper(b) FROM b", "SELECT b LIKE 'a%' FROM b", "SELECT count(*) FROM b JOIN t ON b = s", "SELECT coalesce(b, s) FROM b JOIN t USING (nr)")


STAMPS = table(
    v=(pa.string(), ["2024-02-29 13:45:07", "1969-12-31 23:59:58", "2024-01-01", None]), ts=(pa.timestamp("us"), [1709214307000000, -2000000, 0, None]),
    d=(pa.date32(), [19782, -1, 0, None]), h=(pa.string(), ["13:45:07.123456789", "00:00:00", "23:59:59.9999", None]))


def type_names(file):
    """The names that typeof prints can be read again, also in front of a literal."""
    file.arrow("t", STAMPS)
    forms = ["CAST(v AS {})", "ts::{}", "d::{}", "TRY_CAST('x' AS {})", "{} '2024-02-29 13:45:07'", "{} '2024-02-29'", "{} '1969-12-31 23:59:58'", "typeof(CAST(ts AS {}))",
             "extract(year FROM {} '2024-02-29')", "CAST(ts AS {}) < TIMESTAMP '2000-01-01'"]
    names = ["TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_US", "TIMESTAMP_NS"]
    file.compare("t", [form.format(name) for name in names for form in forms])
    file.compare("t", [
    "TIMESTAMP_MS '2024-02-29 13:45:07.987'", "TIMESTAMP_US '1969-12-31 23:59:59.999999'", "TIMESTAMP_NS '2024-02-29 13:45:07.123456789'"] + [
    "CAST(h AS TIME_NS)", "TIME_NS '13:45:07.123456789'", "typeof(CAST(h AS TIME_NS))", "time_ns '01:02:03'"])
    # A constant keeps its unit when an interval is added to it, or takes the finer one that the interval needs. In DuckDB it is always microseconds.
    file.compare("t", [(f"'2024-01-01 00:00:01'::{name} + INTERVAL '1' {unit}", kind) for name, units in {
        "TIMESTAMP_S": {"DAY": "timestamp(s)", "MILLISECOND": "timestamp(ms)", "MICROSECOND": "timestamp(us)"}, "TIMESTAMP_MS": {"DAY": "timestamp(ms)", "MICROSECOND": "timestamp(us)"},
        "TIMESTAMP_NS": {"DAY": "timestamp(ns)"}, "TIMESTAMP(6)": {"DAY": "timestamp(us)"}}.items() for unit, kind in units.items()])
    file.query("SELECT " + ", ".join(f"max(ts::{name}) AS x{k}" for k, name in enumerate(names)) + " FROM t")
    file.refused("Invalid", "invalid timestamp literal: x", "SELECT TIMESTAMP_S 'x'")
    file.refused("Invalid", "time component out of range: 25:00:00", "SELECT TIME_NS '25:00:00'")
    file.refused("Invalid", "unexpected type parameters for timestamp_ms", "SELECT CAST(NULL AS TIMESTAMP_MS(3))")


FILES = {function.__name__: function for function in (arithmetic, rounding, quoted_literals, large_integers, nullif, dates, formats, texts, splits, casts, blobs, type_names)}
