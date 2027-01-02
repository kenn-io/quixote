"""Functions of numbers, the smallest and the largest of several values, typeof, and TRY_CAST, against DuckDB."""
import datetime as dt
from decimal import Decimal as D
import math

import pyarrow as pa

ONE = "CREATE TABLE one AS SELECT 1::BIGINT AS nr"  # For constants, which take another way than columns.
LOW = -(2**63)


def table(**columns):
    return pa.table({name: pa.array(values, kind) for name, (kind, values) in columns.items()})


def refuse(file, errors):
    for (kind, message), statements in errors.items():
        file.refused(kind, message, *statements, form="SELECT {}")


def functions(file):
    file.statement(ONE)
    file.arrow("t", table(
        i8=(pa.int8(), [7, -7, 0, 120, None]), i32=(pa.int32(), [7, -7, 0, 123, None]), i64=(pa.int64(), [7, -7, 0, 12345, None]), u8=(pa.uint8(), [7, 1, 0, 255, None]),
        u64=(pa.uint64(), [7, 1, 0, 2**64 - 1, None]), f32=(pa.float32(), [4.0, -3.789, 0.0, 123.45, None]), f64=(pa.float64(), [4.0, -3.789, -0.0, 0.29, None]),
        special=(pa.float64(), [math.nan, math.inf, -math.inf, -1.0, 0.0]), dec=(pa.decimal128(10, 2), [D("7.50"), D("-7.50"), D("0.00"), D("123.45"), None]),
        div_i=(pa.int32(), [2, -2, 3, -3, 2]), div_d=(pa.float64(), [2.0, -2.0, 0.5, 2.5, None]), div_dec=(pa.decimal128(10, 1), [D("2.0"), D("-2.0"), D("2.5"), D("10.0"), None])))
    of_columns = [f"{function}({column})" for function in ("sqrt", "ln", "log", "log10", "log2", "exp") for column in ("i8", "i32", "f32", "f64", "dec", "special")]
    # sign() gives a TINYINT for all types.
    of_columns += [f"sign({column})" for column in ("i8", "i32", "i64", "u8", "u64", "f32", "f64", "special", "dec")]
    of_columns += ["power(i32, 2)", "pow(f64, 0.5)", "power(dec, 2)", "power(special, 2)", "mod(i32, div_i)", "mod(i64, div_i)", "mod(f64, div_d)", "mod(dec, div_dec)",
                   "i32 // div_i", "i64 // div_i", "u8 // 2::UTINYINT", "u64 // 2::UBIGINT", "f64 // div_d", "f32 // 2.0::FLOAT", "dec // div_dec"]
    of_columns += [f"trunc({arguments})" for arguments in (
        "i32", "i32, -1", "i32, 1", "u64, -1", "f32", "f32, 1", "f32, -1", "f64", "f64, 2", "f64, -1", "f64, 25", "f64, 310", "f64, 330", "special", "dec", "dec, 1", "dec, 0", "dec, -1", "dec, 5")]
    file.compare("t", of_columns)
    file.compare("(SELECT * FROM t WHERE false) e", [*of_columns, "7::BIGINT // 0::BIGINT", "mod(7::BIGINT, 0::BIGINT)"], rows="")
    # One of the slashes in 10//*c*/2 begins the comment, so this is 10 / 2, a DOUBLE.
    file.compare("one", [
        *(f"log({arguments})" for arguments in ("2, 8", "10, 1000", "0.5, 0.25", "1, 10", "1, 1", "0, 10", "-2, 8", "2, 0", "2, NULL")), "power(0, 0)", "power(0, -1)", "power(-2, 0.5)", "power(10, 400)", "power(NULL, 2)",
        "pi()", "pi() * 2", "trunc(-1.23456789e-20::DOUBLE, 25)", *(f"{function}({value})" for function in ("trunc", "floor", "ceil", "round", "sign", "abs") for value in ("-2.7::DOUBLE", "-2.7::FLOAT", "2.7::DOUBLE", "-2.75::DECIMAL(4,2)")), "mod(7::BIGINT, 3::BIGINT)", "mod(-7::BIGINT, 3::BIGINT)", "mod(7::BIGINT, -3::BIGINT)", "mod(-7::BIGINT, -3::BIGINT)", "mod(7.5::FLOAT, 2.0::FLOAT)", "mod(7.0::DOUBLE, 0.0::DOUBLE)", "mod(NULL, 2::BIGINT)",
        "123.45::DECIMAL(38,2) // 1.23456::DECIMAL(10,5)", "123.45::DECIMAL(38,2) % 1.23456::DECIMAL(10,5)", "mod(123.45::DECIMAL(38,2), 1.23456::DECIMAL(10,5))", "10//*c*/2",
        "7::BIGINT // 2::BIGINT", "-7::BIGINT // 2::BIGINT", "7::BIGINT // -2::BIGINT", "-7::BIGINT // -2::BIGINT", "1::BIGINT + 10::BIGINT // 3::BIGINT * 2::BIGINT",
        *(f"{function}(NULL)" for function in ("sqrt", "ln", "log", "log10", "log2", "exp", "sign", "trunc"))], rows="")
    # DuckDB leaves a number as it is if there are that many digits.
    file.query("SELECT trunc(-1.23456789e-305::DOUBLE, 310) AS a, trunc(1.23456789e-305::FLOAT, 310) AS b", ["a float64", "b float32"], [(-1.23456e-305, 0.0)])
    file.query("SELECT nr, trunc(f64, -309) AS a FROM t ORDER BY nr", ["nr int64", "a float64"], [(0, 0.0), (1, -0.0), (2, -0.0), (3, 0.0), (4, None)])
    # DuckDB takes the amount of the smallest number first, which is no number of its type.
    file.query(f"SELECT trunc((-128)::TINYINT, -1) AS a, trunc(({LOW})::BIGINT, -1) AS b", ["a int8", "b int64"], [(-120, -9223372036854775800)])
    refuse(file, {
        ("Invalid", "invalid integer division: division by zero or operand overflow"): [
            "7 // 0", "7.0::DOUBLE // 0.0::DOUBLE", "7.0::FLOAT // 0.0::FLOAT", "f64 // 0.0::DOUBLE FROM t", "(-128)::TINYINT // (-1)::TINYINT", f"({LOW})::BIGINT // (-1)::BIGINT"],
        ("Invalid", "invalid modulo: division by zero or operand overflow"): ["mod(7, 0)", "mod(7.50::DECIMAL(10,2), 0.00::DECIMAL(10,2))"],
        ("Invalid", "PI takes no arguments"): ["pi(1)"], ("Invalid", "sqrt requires 1 argument"): ["sqrt()", "sqrt(1, 2)"], ("Invalid", "power requires 2 arguments"): ["power(2)"],
        ("Invalid", "LOG requires 1 or 2 arguments"): ["log()", "log(1, 2, 3)"], ("Invalid", "MOD requires 2 arguments"): ["mod(7)"], ("Invalid", "TRUNC requires 1 or 2 arguments"): ["trunc()", "trunc(1, 2, 3)"],
        ("Type", "sqrt requires numeric input"): ["sqrt('abc')"], ("Type", "sign requires numeric input"): ["sign('abc')"]})


def of_several(file):
    """greatest, least, ifnull, nvl, iff and typeof."""
    day, at = dt.date, dt.datetime
    file.statement(ONE)
    file.arrow("t", table(
        i32=(pa.int32(), [1, None, None, -5, 10]), i64=(pa.int64(), [5, 2, None, -1, None]), u8=(pa.uint8(), [2, None, 0, 255, 1]), f64=(pa.float64(), [2.5, math.nan, None, -1.0, 0.0]),
        dec1=(pa.decimal128(4, 1), [D("1.5"), None, None, D("-2.0"), D("0.0")]), dec2=(pa.decimal128(5, 2), [D("1.25"), D("0.50"), None, D("-2.50"), D("0.00")]),
        s1=(pa.string(), ["b", None, None, "alpha", "z"]), s2=(pa.string(), ["a", "m", None, "beta", "y"]), bin1=(pa.binary(), [b"\x01\x02", None, None, b"\xff", b""]), bin2=(pa.binary(), [b"\x01\x03", b"\x00", None, b"\x01", b"\x00"]),
        d1=(pa.date32(), [day(2024, 1, 1), None, None, day(2020, 5, 1), day(2025, 1, 1)]), d2=(pa.date32(), [day(2024, 6, 1), day(2022, 1, 1), None, day(2021, 1, 1), None]),
        ts_us=(pa.timestamp("us"), [at(2024, 1, 1, 12), None, None, at(2020, 1, 1), at(2025, 1, 1)]), ts_ns=(pa.timestamp("ns"), [at(2024, 1, 1, 12, 0, 1), at(2022, 1, 1), None, at(2021, 1, 1), None]),
        tm=(pa.time64("us"), [dt.time(12), None, None, dt.time(8, 30), dt.time(23, 59, 59)]), flag=(pa.bool_(), [True, False, None, True, False])))
    of_columns = [f"{function}({arguments})" for function in ("greatest", "least") for arguments in (
        "i32, i64", "i32, i64, u8", "i32, f64", "dec1, dec2", "i32, dec2", "s1, s2, 'k'", "bin1, bin2", "d1, d2", "ts_us, ts_ns", "tm, TIME '10:00:00'", "flag, false", "flag, true", "i32", "NULL, i64, NULL",
        "1.0::DOUBLE, f64, -1.0::DOUBLE", "i64, 10::BIGINT",
        # Two decimals without a common type beside a double, in any order.
        "1::DECIMAL(38,0), 0.1::DECIMAL(10,5), 1.0::DOUBLE", "1.0::DOUBLE, 1::DECIMAL(38,0), 0.1::DECIMAL(10,5)")]
    of_columns += ["ifnull(i32, i64)", "ifnull(i32, f64)", "ifnull(s1, s2)", "ifnull(NULL, i32)", "typeof(i64)", "typeof(tm)"]
    file.compare("t", of_columns)
    file.compare("(SELECT * FROM t WHERE false) e", of_columns, rows="")
    # typeof() computes nothing.
    file.compare("one", [f"typeof({value})" for value in (
        "NULL", "true", "1::TINYINT", "1::SMALLINT", "1::INTEGER", "1::BIGINT", "1::UTINYINT", "1::USMALLINT", "1::UINTEGER", "1::UBIGINT", "1.5::FLOAT", "1.5::DOUBLE", "1.5::DECIMAL(10,2)", "'hi'", "X'00ff'",
        "DATE '2024-01-01'", "TIMESTAMP '2024-01-01 00:00:00'", "TIMESTAMPTZ '2024-01-01 00:00:00Z'", "TIME '01:02:03'", "CAST('abc' AS INTEGER)", "struct_pack(\"A b\" := 1::BIGINT, c := 'x')")], rows="")
    file.query("SELECT typeof(CAST('12:00:00' AS TIME(9))) AS a", ["a utf8"], [("TIME_NS",)])
    file.query("SELECT typeof(sum(i32)) AS a FROM t", ["a utf8"], [("BIGINT",)])
    file.query("SELECT typeof(row_number() OVER ()) AS a FROM t LIMIT 1", ["a utf8"], [("BIGINT",)])
    file.statement("CREATE TABLE w AS SELECT * REPLACE (s2::LARGE_VARCHAR AS s2) FROM t", duckdb="CREATE TABLE w AS FROM t")
    file.compare("w", [("greatest(s1, s2)", "large_utf8"), ("least(s1, s2)", "large_utf8")])
    # DuckDB has no nvl and no iff.
    file.query("SELECT nr, nvl(i32, i64) AS a, nvl(s1, 'none') AS b, iff(flag, i32, i64) AS c, iff(flag, 'yes', 'no') AS d FROM t ORDER BY nr",
               duckdb="SELECT nr, ifnull(i32, i64) AS a, ifnull(s1, 'none') AS b, CASE WHEN flag THEN i32 ELSE i64 END AS c, CASE WHEN flag THEN 'yes' ELSE 'no' END AS d FROM t ORDER BY nr")
    # A NULL without a type takes that of a UNION.
    file.query("SELECT DATE '2024-01-01' AS d UNION ALL SELECT greatest(NULL, NULL)", ["d date32"], [("2024-01-01",), (None,)])
    # A value that fails does so beside any other.
    failing = [f"{function}({other}, CAST('abc' AS INTEGER))" for function in ("greatest", "least") for other in ("NULL", "5")] + [f"{function}(i32, CAST(s1 AS INTEGER)) FROM t" for function in ("greatest", "least")]
    refuse(file, {
        ("Invalid", "a string cannot be converted to int32"): failing, ("Invalid", "invalid Unicode code point in chr"): [
            f"{function}({arguments}) FROM t" for function in ("greatest", "least") for arguments in ("NULLIF(s1, s1), chr(-1)", "chr(-1), NULLIF(s1, s1)")], ("Invalid", "greatest requires at least 1 argument"): ["greatest()"], ("Invalid", "least requires at least 1 argument"): ["least()"],
        ("Invalid", "IFNULL requires 2 arguments"): ["ifnull(1)", "ifnull(1, 2, 3)"], ("Invalid", "NVL requires 2 arguments"): ["nvl(1)", "nvl(1, 2, 3)"], ("Invalid", "IFF requires 3 arguments"): ["iff(true, 1)", "iff(true, 1, 2, 3)"],
        ("Invalid", "TYPEOF requires 1 argument"): ["typeof()", "typeof(1, 2)"], ("Type", "abs requires numeric input"): ["typeof(abs('text'))"], ("Invalid", "'a' cannot be converted to int64"): ["greatest(1, 'a')"],
        ("Type", "no exact common type for decimal128(38, 0) and decimal128(10, 5)"): ["greatest(1::DECIMAL(38,0), 0.1::DECIMAL(10,5))"]})


def try_casts(file):
    file.statement(ONE)
    texts = {"s": ["123", "2.5", "999", "-0.4", None, "-5"], "f": ["1.5", "bad", "-2.25", "", None, "1e100"], "date_text": ["2024-02-29", "2024-02-30", "2020-01-01", "bad", None, ""],
             "time_text": ["2024-01-01 12:30:00", "bad", "2024-02-29 00:00:00", "", None, "2024-01-01"], "clock_text": ["12:30:00", "25:00:00", "00:00:00", "bad", None, "09:05"]}
    file.arrow("t", table(i=(pa.int64(), [10, 1000, -1, None, 255, -129]), d=(pa.float64(), [3.7, 127.5, math.nan, math.inf, None, 1e300]), dec=(pa.decimal128(6, 2), [D("12.34"), D("999.99"), D("-5.00"), None, D("0.00"), D("4.55")]),
                          **{name: (pa.string(), values) for name, values in texts.items()}))
    of_columns = [f"TRY_CAST({value} AS {kind})" for value, kinds in {
        "i": ["TINYINT", "UTINYINT", "BIGINT"], "d": ["BIGINT", "TINYINT", "DECIMAL(10,2)", "FLOAT"], "dec": ["DECIMAL(4,1)", "TINYINT", "UTINYINT"], "s": ["TINYINT", "INTEGER", "UTINYINT"],
        "f": ["FLOAT", "DOUBLE"], "date_text": ["DATE"], "time_text": ["TIMESTAMP"], "clock_text": ["TIME"]}.items() for kind in kinds]
    file.compare("t", of_columns)
    file.compare("(SELECT * FROM t WHERE false) e", [*of_columns, "TRY_CAST(1 % 0 AS TINYINT)"], rows="")
    # A column without NULLs.
    file.statement("CREATE TABLE whole (nr BIGINT NOT NULL, i BIGINT NOT NULL, s VARCHAR NOT NULL)")
    file.statement("INSERT INTO whole VALUES (0, 10, '42'), (1, 1000, 'abc'), (2, -1, ''), (3, -129, '999'), (4, 127, '-5')")
    file.compare("whole", ["TRY_CAST(i AS TINYINT)", "TRY_CAST(i AS UTINYINT)", "TRY_CAST(s AS TINYINT)", "TRY_CAST(s AS INTEGER)"])
    file.statement("CREATE TABLE w AS SELECT * REPLACE (s::LARGE_VARCHAR AS s) FROM t", duckdb="CREATE TABLE w AS FROM t")
    file.compare("w", ["TRY_CAST(s AS TINYINT)", "TRY_CAST(s AS DOUBLE)"])
    constants = {"1000": ["TINYINT"], "-1": ["UTINYINT"], "999.99::DECIMAL(5,2)": ["DECIMAL(4,1)"], "127.5::DOUBLE": ["TINYINT"], "3.7::DOUBLE": ["INTEGER"], "1e300::DOUBLE": ["FLOAT"], "NULL": ["INTEGER"], "NULL::VARCHAR": ["DATE"],
                 "'2.5'": ["INTEGER"], "'-0.4'": ["UTINYINT"], "'abc'": ["INTEGER", "FLOAT", "DOUBLE", "BOOLEAN", "DATE", "TIMESTAMP", "TIME", "DECIMAL(6,2)"], "'1.5'": ["DOUBLE"], "'true'": ["BOOLEAN"], "'FALSE'": ["BOOLEAN"], "'f'": ["BOOLEAN"], "''": ["BOOLEAN", "INTEGER"], "'not a boolean'": ["BOOLEAN"], "'12.34'": ["DECIMAL(6,2)"],
                 "'999.99'": ["DECIMAL(4,1)"], "'2024-02-29'": ["DATE"], "'2024-02-30'": ["DATE"], "'2024-01-01 12:30:00'": ["TIMESTAMP"], "'12:30:00'": ["TIME"], "'25:00:00'": ["TIME"]}
    file.compare("one", [f"TRY_CAST({value} AS {kind})" for value, kinds in constants.items() for kind in kinds] + [
        f"TRY_CAST('{text}' AS TIMESTAMP) {interval}" for text in ("2024-01-01 12:30:00", "bad") for interval in ("+ INTERVAL 1 DAY", "- INTERVAL 2 HOURS")], rows="")
    # A text that is too large for a floating point number is an infinity, and a DOUBLE that is too large for a FLOAT is a NULL.
    large = ["1e39", "1e100", "-1e100", "1e400", "inf", "nan"]
    file.arrow("large", table(s=(pa.string(), large), d=(pa.float64(), [float(value) for value in large])))
    casts = [f"{cast}({{}} AS {kind})" for cast in ("CAST", "TRY_CAST") for kind in ("FLOAT", "DOUBLE")]
    file.compare("large", [*(cast.format("s") for cast in casts), "TRY_CAST(d AS FLOAT)"])
    file.compare("one", [cast.format(f"'{value}'") for cast in casts for value in large], rows="")
    # A DATE stays one with days and months, where DuckDB makes a TIMESTAMP.
    for sql, kind, value in [
        ("TRY_CAST('2024-02-30' AS DATE) + INTERVAL 1 DAY", "date32", None), ("TRY_CAST('2024-01-15' AS DATE) + INTERVAL 1 MONTH", "date32", "2024-02-15"), ("TRY_CAST('2024-02-30' AS DATE) + INTERVAL 1 MONTH", "date32", None),
        ("INTERVAL 1 YEAR + TRY_CAST('2024-01-15' AS DATE)", "date32", "2025-01-15"), ("TRY_CAST('2024-01-15' AS DATE) + INTERVAL 1 MONTH + INTERVAL 2 DAYS", "date32", "2024-02-17"),
        ("TRY_CAST('2024-01-15' AS DATE) + INTERVAL 1 HOUR", "timestamp(us)", "2024-01-15 01:00:00"), ("TRY_CAST('2024-02-30' AS DATE) + INTERVAL 1 HOUR", "timestamp(us)", None),
        ("TRY_CAST('2024-01-01 12:30:00.123' AS TIMESTAMP(3)) + INTERVAL 1 DAY", "timestamp(ms)", "2024-01-02 12:30:00.123"), ("TRY_CAST('bad' AS TIMESTAMP(3)) + INTERVAL 1 DAY", "timestamp(ms)", None),
        ("TRY_CAST('2024-01-01 12:30:00.123456789' AS TIMESTAMP(9)) + INTERVAL 1 DAY", "timestamp(ns)", "2024-01-02 12:30:00.123456789"),
        ("TRY_CAST('2024-01-01 12:30:00Z' AS TIMESTAMPTZ) + INTERVAL 1 DAY", "timestamp(us, UTC)", "2024-01-02 12:30:00+00"), ("TRY_CAST('bad' AS TIMESTAMPTZ) + INTERVAL 1 DAY", "timestamp(us, UTC)", None),
        # The first nanosecond that there is.
        *((f"TRY_CAST('1677-09-21 00:12:43.145224192' AS TIMESTAMP(9)) + INTERVAL {step}", "timestamp(ns)", f"1677-{day} 00:12:43.145224192") for step, day in (("0 DAY", "09-21"), ("1 DAY", "09-22"), ("1 MONTH", "10-21")))]:
        file.answer(f"SELECT {sql} AS a", [("a", kind)], [[value or "NULL"]])
    file.query("SELECT typeof(TRY_CAST(current_date AS TIMESTAMP)) AS a, TRY_CAST(current_timestamp AS DATE) = current_date AS b, TRY_CAST(current_date AS TIMESTAMP) = current_date AS c")
    file.query("SELECT try_cast FROM (SELECT 1::BIGINT AS try_cast) q", ["try_cast int64"], [(1,)])
    # Only the cast itself can become a NULL.
    refuse(file, {
        ("Invalid", "invalid modulo: division by zero"): ["TRY_CAST(1 % 0 AS TINYINT)", "TRY_CAST(i % 0 AS TINYINT) FROM t"], ("Invalid", "a string cannot be converted to int32"): ["TRY_CAST(CAST('abc' AS INTEGER) AS BIGINT)"],
        ("Invalid", "cast overflow: a value does not fit float32"): ["CAST(d AS FLOAT) FROM large"], ("Invalid", "unknown unit 'fortnight' in INTERVAL '1 fortnight'"): ["TRY_CAST('2024-02-30' AS DATE) + INTERVAL 1 FORTNIGHT"],
        ("Invalid", "expression overflow"): ["TRY_CAST('2024-01-01' AS DATE) + INTERVAL 100000000000 DAYS", "TRY_CAST('1677-09-21 00:12:43.145224192' AS TIMESTAMP(9)) - INTERVAL 1 DAY"]})


FILES = {function.__name__: function for function in (functions, of_several, try_casts)}
