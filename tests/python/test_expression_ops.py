"""Each method and operator of a Python expression does what the same words do in SQL. What they compute is tested there, in tests/sql
and tests/sql_templates, and over blocks of rows in tests/native."""
import datetime as dt
from decimal import Decimal as D
import zoneinfo

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

TABLE = pa.table({
    "i": pa.array([7, -7, 0, 123, None], pa.int64()), "j": pa.array([2, 3, -4, 5, 1], pa.int64()), "n": pa.array([1, None, 3, -4, 65], pa.int32()), "u": pa.array([3, 5, 6, 64, None], pa.uint8()),
    "x": [0.5, -0.25, float("nan"), float("-inf"), None], "f": pa.array([-1.5, 0.25, 2.75, None, 1e30], pa.float32()),
    "m": pa.array([D("7.50"), D("-7.55"), D("0.00"), None, D("123.45")], pa.decimal128(10, 2)), "w": pa.array([D("1.505"), None, D("-0.005"), D("7"), D("99999.999")], pa.decimal128(12, 3)),
    "b": [True, False, None, True, False], "c": [None, True, False, False, True],
    "s": ["hello world", " Café 🎉 ", "", None, "a%b"], "p": ["hello%", "%é%", "", "x", "a!%b"],
    "day": [dt.date(2024, 2, 29), dt.date(1969, 12, 31), dt.date(2000, 1, 1), None, dt.date(1900, 3, 1)],
    "t": pa.array([dt.datetime(2024, 2, 29, 13, 14, 15, 500000), dt.datetime(1969, 12, 31, 23, 59, 59, 999999), None, dt.datetime(2000, 1, 1), dt.datetime(2023, 7, 4, 1)], pa.timestamp("us")),
    "z": pa.array([0, None, -1, 86_400_000_000, 1], pa.timestamp("us", "UTC")), "y": [b"ab", b"", None, b"\xff\x00", b"b"]})
i, j, n, u, x, f, m, w, b, c, s, p, day, t, z, y = map(qe.col, TABLE.column_names)
END_OF_MONTH = dt.date(2024, 1, 31)
UNIT = f.cast(qe.Type.float64) / 1e31  # Between -1 and 1, where all functions have a value.
SAME = [
    (i + j, "i + j"), (1 + i, "1 + i"), (i - j, "i - j"), (10 - i, "10 - i"), (i * j, "i * j"), (3 * n, "3 * n"), (i / j, "i / j"), (1 / x, "1 / x"), (i % j, "i % j"), (100 % j, "100 % j"),
    (i.modulo(j), "i % j"), (i.int_divide(j), "i // j"), (-i, "-i"), (-m, "-m"), (m + w, "m + w"), (m * w, "m * w"), (m - D("0.001"), "m - 0.001"), (D(1) - m, "1 - m"), (m / w, "m / w"), (m % D("2.00"), "m % 2.00"),
    (f + n, "f + n"), (f * f, "f * f"), (f % 2, "f % 2"), (n + u, "n + u"), (u - qe.lit_uint8(3), "u - 3::UTINYINT"),
    # The numbers with a type of their own.
    (qe.lit_int8(-1) + qe.lit_uint8(255), "-1::TINYINT + 255::UTINYINT"), (qe.lit_int16(-1) + qe.lit_uint16(65535), "-1::SMALLINT + 65535::USMALLINT"), (qe.lit_uint32(2**32 - 1) + n, "4294967295::UINTEGER + n"),
    (qe.lit_uint64(2**64 - 1) > i, "18446744073709551615::UBIGINT > i"), (qe.lit_float32(16777217), "16777217::REAL"), (qe.lit_null(qe.Type.utf8), "NULL::VARCHAR"),
    (i < j, "i < j"), (i <= 7, "i <= 7"), (m > w, "m > w"), (x >= f, "x >= f"), (s == "", "s = ''"), (s != p, "s <> p"), (day < END_OF_MONTH, "day < DATE '2024-01-31'"), (y == b"ab", "y = 'ab'::BLOB"),
    (t > dt.datetime(2000, 1, 1), "t > TIMESTAMP '2000-01-01'"), (b & c, "b AND c"), (b | c, "b OR c"), (~b, "NOT b"), (True & b, "true AND b"), (False | b, "false OR b"), (b.is_null(), "b IS NULL"), (s.is_not_null(), "s IS NOT NULL"),
    (i.is_in([7, None]), "i IN (7, NULL)"), (day.is_in([END_OF_MONTH]), "day IN (DATE '2024-01-31')"), (y.is_in([b"b"]), "y IN ('b'::BLOB)"), (t.is_in([dt.datetime(2000, 1, 1)]), "t IN (TIMESTAMP '2000-01-01')"), (z.is_in([dt.datetime(1970, 1, 2, tzinfo=dt.UTC)]), "z IN (TIMESTAMPTZ '1970-01-02 00:00:00+00')"),
    (i.cast(qe.Type.float64), "i::DOUBLE"), (x.try_cast(qe.Type.int32), "TRY_CAST(x AS INTEGER)"), (m.cast(qe.Type.utf8), "m::VARCHAR"), (day.cast(qe.Type.timestamp("us")), "day::TIMESTAMP"), (m.cast(qe.Type.int64), "m::BIGINT"),
    (i.abs(), "abs(i)"), (m.floor(), "floor(m)"), (f.ceil(), "ceil(f)"), (x.round(1), "round(x, 1)"), (m.round(), "round(m)"), (i.round(-1), "round(i, -1)"), (m.trunc(1), "trunc(m, 1)"), (x.trunc(), "trunc(x)"), (x.trunc(1), "trunc(x, 1)"),
    (x.sqrt(), "sqrt(x)"), (i.power(2), "power(i, 2)"), (x.ln(), "ln(x)"), (x.log10(), "log10(x)"), (x.log2(), "log2(x)"), (x.exp(), "exp(x)"), (m.sign(), "sign(m)"), (x.sign(), "sign(x)"),
    *((getattr(UNIT, name)(), f"{name}(f::DOUBLE / 1e31)") for name in ("sin", "cos", "tan", "cot", "asin", "acos", "atan", "sinh", "cosh", "tanh", "asinh", "atanh", "cbrt", "degrees", "radians")),
    (qe.lit(1.5).acosh(), "acosh(1.5)"), (x.is_nan(), "isnan(x)"), (x.is_infinite(), "isinf(x)"), (x.is_finite(), "isfinite(x)"), (x.atan2(2), "atan2(x, 2)"), (i.gcd(j), "gcd(i, j)"), (i.lcm(j), "lcm(i, j)"),
    (i.bitwise_and(j), "i & j"), (i.bitwise_or(j), "i | j"), (i.bitwise_xor(j), "xor(i, j)"), (i.bitwise_not(), "~i"), (u.shift_left(1), "u << 1"), (i.shift_right(1), "i >> 1"),
    *((getattr(t, name)(), f"{name}(t)") for name in ("hour", "minute", "second", "quarter", "year", "month", "day", "week", "epoch")),
    (day.day_of_week(), "dayofweek(day)"), (day.iso_day_of_week(), "isodow(day)"), (day.day_of_year(), "dayofyear(day)"), (t.date_trunc("hour"), "date_trunc('hour', t)"), (day.date_trunc("month"), "date_trunc('month', day)"),
    (t.time_bucket((7, "day")), "time_bucket(INTERVAL 7 DAY, t)"), (day.date_add_days(1), "day + 1"), (day.date_add_days(n), "day + n"), (day.date_diff_days(END_OF_MONTH), "day - DATE '2024-01-31'"),
    (t.date_add_interval("month", 1), "t + INTERVAL 1 MONTH"), (day.date_diff("month", END_OF_MONTH), "date_diff('month', DATE '2024-01-31', day)"), (t.strftime("%Y/%m %H"), "strftime(t, '%Y/%m %H')"),
    (qe.lit("2024-05-06").strptime("%Y-%m-%d"), "strptime('2024-05-06', '%Y-%m-%d')"), (s.try_strptime("%Y"), "try_strptime(s, '%Y')"),
    (qe.make_date(2024, u % 12 + 1, 1), "make_date(2024, u % 12 + 1, 1)"), (qe.make_time(1, 2, 3.5), "make_time(1, 2, 3.5)"), (qe.make_timestamp(2024, 2, 3, 4, 5, 6.5), "make_timestamp(2024, 2, 3, 4, 5, 6.5)"),
    (s.length(), "length(s)"), (s.byte_length(), "octet_length(s)"), (y.byte_length(), "octet_length(y)"), (s.lower(), "lower(s)"), (s.upper(), "upper(s)"), (s.trim(), "trim(s)"), (s.ltrim(" h"), "ltrim(s, ' h')"), (s.rtrim(p), "rtrim(s, p)"),
    (s.concat(p), "s || p"), (s.starts_with("h"), "starts_with(s, 'h')"), (s.ends_with("b"), "ends_with(s, 'b')"), (s.contains("é"), "contains(s, 'é')"), (s.substr(2, 3), "substr(s, 2, 3)"), (s.substr(-2), "substr(s, -2)"), (s[1:4], "s[2:4]"),
    (s.like(p), "s LIKE p"), (s.like(p, escape="!"), "s LIKE p ESCAPE '!'"), (s.like("a!%_", escape="!"), "s LIKE 'a!%_' ESCAPE '!'"), (s.ilike("HELLO%"), "s ILIKE 'HELLO%'"), (s.ilike(p, escape="!"), "s ILIKE p ESCAPE '!'"),
    (s.replace("l", "L"), "replace(s, 'l', 'L')"), (s.regexp_like("[a-c]"), "regexp_matches(s, '[a-c]')"), (s.regexp_extract("(o) (w)", 2), "regexp_extract(s, '(o) (w)', 2)"),
    (s.regexp_replace("l", "_"), "regexp_replace(s, 'l', '_')"), (s.regexp_replace("l", "_", replace_all=True), "regexp_replace(s, 'l', '_', 'g')"), (s.split_part(" ", 2), "split_part(s, ' ', 2)"),
    (s.left(n), "left(s, n)"), (s.right(2), "right(s, 2)"), (s.lpad(12), "lpad(s, 12, ' ')"), (s.lpad(3, "x"), "lpad(s, 3, 'x')"), (p.rpad(9, "🎉a"), "rpad(p, 9, '🎉a')"), (s.repeat(2), "repeat(s, 2)"), (s.reverse(), "reverse(s)"),
    (s.strpos("o"), "strpos(s, 'o')"), (s.strpos(p), "strpos(s, p)"), (s.initcap(), "initcap(s)"), (s.ascii(), "ascii(s)"), ((n.abs() + 60).chr(), "chr(abs(n) + 60)"), (s.hex(), "hex(s)"), (s.md5(), "md5(s)"), (s.translate("lo", "0"), "translate(s, 'lo', '0')"),
    (qe.coalesce(n, i, 5), "coalesce(n, i, 5)"), (qe.greatest(i, j), "greatest(i, j)"), (qe.least(m, w), "least(m, w)"), (qe.null_if(i, 7), "nullif(i, 7)"), (qe.if_else(b, i, x), "CASE WHEN b THEN i ELSE x END"), (qe.if_else(b, m, 1), "CASE WHEN b THEN m ELSE 1 END"), (qe.coalesce(f, i), "coalesce(f, i)::DOUBLE"), (qe.coalesce(n, x), "coalesce(n, x)"), (f + D("2.0"), "f::DOUBLE + 2.0"),
    (qe.struct_(a=i, b=s), "{'a': i, 'b': s}"), (qe.struct_(a=i, b=s).struct_field("b"), "s"), (qe.list_(i, j), "[i, j]"), (qe.list_(i, j).list_length(), "len([i, j])"), (qe.list_(i, j)[-1], "j"),
    (qe.list_(i, j).list_contains(7), "list_contains([i, j], 7)"), (qe.greatest(qe.list_(i), qe.list_(j)), "greatest([i], [j])"),
]


@pytest.fixture
def query():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", TABLE)
        yield session.sql("SELECT * FROM t")
    assert runtime.stats()["working_live_bytes"] == 0


def columns(query, *expressions):
    return pa.table(query.select(*(e.alias(str(k)) for k, e in enumerate(expressions))).collect()).columns


def test_as_in_sql(query):
    ours = columns(query, *(expression for expression, _ in SAME))
    with qe.Session() as session:
        theirs = pa.table(session.sql(f"SELECT {', '.join(f'{sql} AS c{k}' for k, (_, sql) in enumerate(SAME))} FROM t", tables={"t": TABLE}).collect()).columns
    for a, b, (_, sql) in zip(ours, theirs, SAME, strict=True):
        assert (a.type, repr(a.to_pylist())) == (b.type, repr(b.to_pylist())), sql
    # The types are the same without a row.
    nothing = columns(query.limit(0), *(expression for expression, _ in SAME))
    assert [(column.type, len(column)) for column in nothing] == [(column.type, 0) for column in theirs]


def test_what_sql_says_otherwise(query):
    """Casts that cut digits off, and nullif, which has the type of both values here and that of the first one in SQL."""
    halves = [m.cast(qe.Type.int64, rounding="truncate"), m.try_cast(qe.Type.decimal128(9, 1), rounding="truncate"), qe.list_(m).cast(qe.Type.list_(qe.Type.int64), rounding="truncate"), qe.null_if(m, D("7.500"))]
    cut, tenths, lists, other = columns(query, *halves)
    assert cut.to_pylist() == [7, -7, 0, None, 123] and tenths.to_pylist() == [D("7.5"), D("-7.5"), 0, None, D("123.4")] and lists.to_pylist() == [[7], [-7], [0], [None], [123]]
    assert other.type == pa.decimal128(11, 3) and other.to_pylist() == [None, D("-7.550"), 0, None, D("123.450")]


def test_names_and_nulls(query):
    """The names of columns without an alias, and which columns cannot have a NULL."""
    selected = query.select(i, i.round(), m.round(-1), s.like(p), s.like(p, escape="!"), i.is_null(), qe.coalesce(i, n), qe.coalesce(i, 1), i.is_not_null().try_cast(qe.Type.int8), (b & c).alias("and"), ~b.is_null(), (i - j).is_null())
    assert [(field.name, field.nullable) for field in selected.schema.fields] == [
        ("i", True), ("round(i, 0)", True), ("round(m, -1)", True), ("like(s, p)", True), ("like(s, p, '!')", True), ("is_null(i)", False), ("coalesce(i, n)", True), ("coalesce(i, 1)", False), ("try_cast(is_not_null(i))", True), ("and", True), ("not(is_null(b))", False), ("is_null((i - j))", False)]


def test_like_with_an_escape_character_and_a_constant_pattern(query):
    """It takes a faster way than a pattern that each row has, and gives the same rows and the same name."""
    def rows(pattern):
        return query.select(s.like(pattern, escape="!").alias("r")).collect().rows()

    for pattern in ["h!%%", "h%", "%!_", "plain", "!!", "%" * 999 + "!_", "_%" * 499 + "!%", "%" * 2500 + "!_"]:
        assert rows(pattern) == rows(qe.lit(pattern).concat("")), pattern[:20]
    # Patterns in one query are not taken for the same expression.
    several = ["h!%%", "h!ello%", "%a!%b", "%l!d", "%l_"]
    together = query.select(*(s.like(pattern, escape="!").alias(f"r{i}") for i, pattern in enumerate(several))).collect().rows()
    assert together == [(False, True, False, True, True), (False,) * 5, (False,) * 5, (None,) * 5, (False, False, True, False, False)]
    for pattern in ("a!", qe.lit("a!").concat("")):
        with pytest.raises(ValueError, match="incomplete ESCAPE"):
            rows(pattern)
    assert query.select(s.like("a!%", escape="!"), s.like("a%", escape="!")).schema.names == ("like(s, a!%, '!')", "like(s, a%, '!')")


REFUSED = [
    # Values that no expression takes.
    (lambda: bool(i != 0), TypeError, "truth value"), (lambda: bool(b & True), TypeError, "truth value"), (lambda: i.round(True), TypeError, ""), (lambda: i.round(1.5), TypeError, ""), (lambda: i.trunc("1"), TypeError, ""),
    (lambda: i.round(2**31), (TypeError, OverflowError), ""), (lambda: qe.greatest(i), (TypeError, ValueError), ""), (lambda: qe.coalesce(), (TypeError, ValueError), ""), (lambda: qe.coalesce(i), (TypeError, ValueError), ""),
    (lambda: x.cast(qe.Type.int64, rounding="up"), ValueError, 'rounding must be "nearest" or "truncate"'), (lambda: x.cast(qe.Type.int64, "truncate"), TypeError, ""), (lambda: s.like(p, escape="!!"), ValueError, "ESCAPE"),
    (lambda: s.like(p, escape="\x00"), ValueError, "ESCAPE"), (lambda: qe.Type.timestamp("minutes"), ValueError, ""), (lambda: qe.lit(dt.datetime(2020, 1, 1, tzinfo=zoneinfo.ZoneInfo("Europe/Paris"))), (TypeError, ValueError), ""),
    # SQL casts many of these. In Python the types have to fit.
    *((lambda e=e: e, TypeError, "") for e in (
        i & True, b | 1, ~i, i.is_in(["a"]), y.is_in([""]), qe.coalesce(qe.list_(i), qe.struct_(a=i)), b - True, i != True, day + END_OF_MONTH, i - D(1), x + m, y == "", t == y, qe.if_else(True, y, ""), -u, b.abs(), t.date_trunc("day") + 1, day.hour(), qe.lit_uint64(1) + i, qe.coalesce(qe.lit_uint64(1), 1),
        qe.greatest(i, s), s.strpos(123), s.chr(), i.ascii(), i.initcap(), i.translate("a", "b"), s.translate(1, "b"), s.translate("a", 1), y.upper(), t == dt.datetime(2020, 1, 1, tzinfo=dt.UTC), qe.coalesce(D("1.10"), D("1.1")),
        *(getattr(s, name)() for name in ("sqrt", "ln", "log10", "log2", "exp", "sign", "trunc")), s.power(2), s.int_divide(2))),
    (lambda: day.date_trunc("minute"), ValueError, ""), (lambda: t.date_trunc("millennium"), ValueError, "invalid date_trunc unit: millennium"),
]


def test_refused(query):
    for number, (make, error, message) in enumerate(REFUSED):
        try:
            query.select(make().alias("v"))
        except error as raised:
            assert message in str(raised), number
        else:
            raise AssertionError(f"number {number} is not refused")


@pytest.mark.parametrize("values", [(1, None), (None, 1)])
def test_none_has_no_type_in_if_else(values):
    with pytest.raises(TypeError, match=r"write qe.lit_null\(type\), such as qe.lit_null\(qe.Type.float64\)"):
        qe.if_else(qe.col("x") > 1, *values)
