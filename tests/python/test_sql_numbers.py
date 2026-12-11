"""SQL numeric, math, and cast tests compared against DuckDB."""
from decimal import Decimal
import math

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


def test_sql_math_functions_match_duckdb():
    import duckdb

    def assert_same_values(got_tbl, want_tbl, sql):
        assert got_tbl.schema.types == want_tbl.schema.types, sql
        for col_name in got_tbl.column_names:
            gvals = got_tbl[col_name].to_pylist()
            wvals = want_tbl[col_name].to_pylist()
            assert len(gvals) == len(wvals), (sql, col_name)
            for g, w in zip(gvals, wvals, strict=True):
                if isinstance(g, float) and isinstance(w, float):
                    if math.isnan(w):
                        assert math.isnan(g), (sql, col_name, g, w)
                    elif math.isinf(w):
                        assert g == w, (sql, col_name, g, w)
                    else:
                        assert math.isclose(g, w, rel_tol=1e-12, abs_tol=1e-12), (sql, col_name, g, w)
                else:
                    assert g == w, (sql, col_name, g, w)

    nums = pa.table({
        "i8": pa.array([7, -7, 0, 120, None], pa.int8()),
        "i32": pa.array([7, -7, 0, 123, None], pa.int32()),
        "i64": pa.array([7, -7, 0, 12345, None], pa.int64()),
        "u8": pa.array([7, 1, 0, 255, None], pa.uint8()),
        "u64": pa.array([7, 1, 0, 18446744073709551615, None], pa.uint64()),
        "f32": pa.array([4.0, -3.789, 0.0, 123.45, None], pa.float32()),
        "f64": pa.array([4.0, -3.789, -0.0, 0.29, None], pa.float64()),
        "special": pa.array([float("nan"), float("inf"), float("-inf"), -1.0, 0.0], pa.float64()),
        "dec": pa.array([
            Decimal("7.50"), Decimal("-7.50"), Decimal("0.00"), Decimal("123.45"), None,
        ], pa.decimal128(10, 2)),
        "div_i": pa.array([2, -2, 3, -3, 2], pa.int32()),
        "div_d": pa.array([2.0, -2.0, 0.5, 2.5, None], pa.float64()),
        "div_dec": pa.array([
            Decimal("2.0"), Decimal("-2.0"), Decimal("2.5"), Decimal("10.0"), None,
        ], pa.decimal128(10, 1)),
    })
    empty = pa.table({
        "i": pa.array([], pa.int64()),
        "d": pa.array([], pa.float64()),
        "dec": pa.array([], pa.decimal128(10, 2)),
    })

    queries = [
        # Unary float math (sqrt, ln, log, log10, log2, exp) across numeric types & domain edges.
        "SELECT sqrt(i32) AS a, sqrt(f32) AS b, sqrt(f64) AS c, sqrt(dec) AS d, sqrt(special) AS e FROM nums",
        "SELECT ln(i32) AS a, ln(f32) AS b, ln(f64) AS c, ln(dec) AS d, ln(special) AS e FROM nums",
        "SELECT log(i32) AS a, log(f64) AS b, log(dec) AS c, log(special) AS d FROM nums",
        "SELECT log10(i32) AS a, log10(f64) AS b, log10(dec) AS c, log10(special) AS d FROM nums",
        "SELECT log2(i32) AS a, log2(f64) AS b, log2(dec) AS c, log2(special) AS d FROM nums",
        "SELECT exp(i8) AS a, exp(f32) AS b, exp(f64) AS c, exp(dec) AS d, exp(special) AS e FROM nums",
        # 2-arg log(base, x), power(x, y), pow(x, y), pi().
        "SELECT log(2, 8) AS a, log(10, 1000) AS b, log(0.5, 0.25) AS c, log(1, 10) AS d, log(1, 1) AS e, log(0, 10) AS f, log(-2, 8) AS g, log(2, 0) AS h",
        "SELECT power(i32, 2) AS a, pow(f64, 0.5) AS b, power(dec, 2) AS c, power(special, 2) AS d, power(0, 0) AS e, power(0, -1) AS f, power(-2, 0.5) AS g, power(10, 400) AS h FROM nums",
        "SELECT pi() AS p, pi() * 2 AS two_pi",
        # sign() returns TINYINT across all numeric types, including NaN, +/-inf, -0.0, unsigned.
        "SELECT sign(i8) AS a, sign(i32) AS b, sign(i64) AS c, sign(u8) AS d, sign(u64) AS e, sign(f32) AS f, sign(f64) AS g, sign(special) AS h, sign(dec) AS k FROM nums",
        # mod(a, b) across integers, floats, and decimals.
        "SELECT mod(i32, div_i) AS a, mod(i64, div_i) AS b, mod(f64, div_d) AS c, mod(dec, div_dec) AS d FROM nums",
        "SELECT mod(7::BIGINT, 3::BIGINT) AS a, mod(-7::BIGINT, 3::BIGINT) AS b, mod(7::BIGINT, -3::BIGINT) AS c, mod(-7::BIGINT, -3::BIGINT) AS d, mod(7.5::FLOAT, 2.0::FLOAT) AS e, mod(7.0::DOUBLE, 0.0::DOUBLE) AS f",
        # trunc(x) and trunc(x, digits) across integers, floats, and decimals.
        "SELECT trunc(i32) AS a, trunc(i32, -1) AS b, trunc(i32, 1) AS c, trunc(u64, -1) AS d FROM nums",
        "SELECT trunc(f32) AS a, trunc(f32, 1) AS b, trunc(f32, -1) AS c, trunc(f64) AS d, trunc(f64, 2) AS e, trunc(f64, -1) AS f, trunc(special) AS g FROM nums",
        "SELECT trunc(dec) AS a, trunc(dec, 1) AS b, trunc(dec, 0) AS c, trunc(dec, -1) AS d, trunc(dec, 5) AS e FROM nums",
        # Integer division operator // across integers, floats, decimals, and precedence.
        "SELECT i32 // div_i AS a, i64 // div_i AS b, u8 // 2::UTINYINT AS c, u64 // 2::UBIGINT AS d FROM nums",
        "SELECT f64 // div_d AS a, f32 // 2.0::FLOAT AS b, dec // div_dec AS c FROM nums",
        "SELECT 123.45::DECIMAL(38,2) // 1.23456::DECIMAL(10,5) AS a, 123.45::DECIMAL(38,2) % 1.23456::DECIMAL(10,5) AS b, mod(123.45::DECIMAL(38,2), 1.23456::DECIMAL(10,5)) AS c",
        "SELECT 10//*c*/2 AS a",
        "SELECT 7::BIGINT // 2::BIGINT AS a, -7::BIGINT // 2::BIGINT AS b, 7::BIGINT // -2::BIGINT AS c, -7::BIGINT // -2::BIGINT AS d, 1::BIGINT + 10::BIGINT // 3::BIGINT * 2::BIGINT AS prec",
        # Constant NULLs and empty input.
        "SELECT sqrt(NULL) AS a, power(NULL, 2) AS b, ln(NULL) AS c, log(NULL) AS d, log(2, NULL) AS e, log10(NULL) AS f, log2(NULL) AS g, exp(NULL) AS h, sign(NULL) AS k, trunc(NULL) AS m, mod(NULL, 2::BIGINT) AS n, NULL // 2::BIGINT AS q",
        "SELECT sqrt(d) AS a, sign(i) AS b, trunc(dec, 1) AS c, mod(i, 2::BIGINT) AS d, i // 2::BIGINT AS e FROM empty",
        "SELECT 7::BIGINT // 0::BIGINT AS a, mod(7::BIGINT, 0::BIGINT) AS b FROM empty",
    ]

    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        session.register("nums", nums)
        db.register("nums", nums)
        session.register("empty", empty)
        db.register("empty", empty)

        for sql in queries:
            got = pa.table(session.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert_same_values(got, want, sql)

        # Signed minimum truncated with negative digits works cleanly (avoids DuckDB's abs(INT_MIN) overflow quirk).
        min_trunc = pa.table(session.sql(
            "SELECT trunc(CAST(-128 AS TINYINT), -1) AS a, trunc(CAST(-9223372036854775808 AS BIGINT), -1) AS b"
        ).collect()).to_pydict()
        assert min_trunc == {"a": [-120], "b": [-9223372036854775800]}

        # Signed zero preservation and extreme trunc digits.
        sz = pa.table(session.sql(
            "SELECT sqrt(f64) AS sq, trunc(f64) AS tr, trunc(f64, -309) AS tz FROM nums"
        ).collect()).to_pydict()
        assert math.copysign(1.0, sz["sq"][2]) == -1.0
        assert math.copysign(1.0, sz["tr"][2]) == -1.0
        assert sz["tz"][0] == 0.0 and math.copysign(1.0, sz["tz"][1]) == -1.0

        # Runtime errors: division/modulo by zero (constant and column) and signed integer division overflow.
        for bad_sql in [
            "SELECT 7 // 0",
            "SELECT 7.0::DOUBLE // 0.0::DOUBLE",
            "SELECT 7.0::FLOAT // 0.0::FLOAT",
            "SELECT f64 // 0.0::DOUBLE FROM nums",
            "SELECT CAST(-128 AS TINYINT) // CAST(-1 AS TINYINT)",
            "SELECT CAST(-9223372036854775808 AS BIGINT) // CAST(-1 AS BIGINT)",
            "SELECT mod(7, 0)",
            "SELECT mod(7.50::DECIMAL(10,2), 0.00::DECIMAL(10,2))",
        ]:
            with pytest.raises(Exception), duckdb.connect() as check_db:
                check_db.sql(bad_sql).fetchall()
            with pytest.raises((ValueError, OverflowError, ZeroDivisionError)):
                session.sql(bad_sql).collect()

        # Bind-time arity and type errors.
        for bad_bind in [
            "SELECT pi(1)",
            "SELECT sqrt()",
            "SELECT sqrt(1, 2)",
            "SELECT power(2)",
            "SELECT log()",
            "SELECT log(1, 2, 3)",
            "SELECT mod(7)",
            "SELECT trunc()",
            "SELECT trunc(1, 2, 3)",
            "SELECT sqrt('abc')",
            "SELECT sign('abc')",
        ]:
            with pytest.raises((ValueError, TypeError)):
                session.sql(bad_bind).collect()



def test_sql_greatest_least_null_helpers_and_typeof():
    import datetime
    import duckdb

    def assert_same_values(got_tbl, want_tbl, sql):
        assert got_tbl.schema.types == want_tbl.schema.types, sql
        for col_name in got_tbl.column_names:
            gvals = got_tbl[col_name].to_pylist()
            wvals = want_tbl[col_name].to_pylist()
            for g, w in zip(gvals, wvals, strict=True):
                if isinstance(g, float) and isinstance(w, float) and math.isnan(w):
                    assert math.isnan(g), (sql, col_name, g, w)
                else:
                    assert g == w, (sql, col_name, g, w)

    tbl = pa.table({
        "i32": pa.array([1, None, None, -5, 10], pa.int32()),
        "i64": pa.array([5, 2, None, -1, None], pa.int64()),
        "u8": pa.array([2, None, 0, 255, 1], pa.uint8()),
        "f64": pa.array([2.5, float("nan"), None, -1.0, 0.0], pa.float64()),
        "dec1": pa.array([Decimal("1.5"), None, None, Decimal("-2.0"), Decimal("0.0")], pa.decimal128(4, 1)),
        "dec2": pa.array([Decimal("1.25"), Decimal("0.50"), None, Decimal("-2.50"), Decimal("0.00")], pa.decimal128(5, 2)),
        "s1": pa.array(["b", None, None, "alpha", "z"], pa.string()),
        "s2": pa.array(["a", "m", None, "beta", "y"], pa.string()),
        "bin1": pa.array([b"\x01\x02", None, None, b"\xff", b""], pa.binary()),
        "bin2": pa.array([b"\x01\x03", b"\x00", None, b"\x01", b"\x00"], pa.binary()),
        "d1": pa.array([datetime.date(2024, 1, 1), None, None, datetime.date(2020, 5, 1), datetime.date(2025, 1, 1)]),
        "d2": pa.array([datetime.date(2024, 6, 1), datetime.date(2022, 1, 1), None, datetime.date(2021, 1, 1), None]),
        "ts_us": pa.array([datetime.datetime(2024, 1, 1, 12, 0), None, None, datetime.datetime(2020, 1, 1, 0, 0), datetime.datetime(2025, 1, 1, 0, 0)], pa.timestamp("us")),
        "ts_ns": pa.array([datetime.datetime(2024, 1, 1, 12, 0, 1), datetime.datetime(2022, 1, 1, 0, 0), None, datetime.datetime(2021, 1, 1, 0, 0), None], pa.timestamp("ns")),
        "tm": pa.array([datetime.time(12, 0, 0), None, None, datetime.time(8, 30, 0), datetime.time(23, 59, 59)], pa.time64("us")),
        "tm_ns": pa.array([datetime.time(12, 0, 0), None, None, datetime.time(8, 30, 0), datetime.time(23, 59, 59)], pa.time64("ns")),
        "ls": pa.array(["c", "a", None, "gamma", "w"], pa.large_string()),
        "flag": pa.array([True, False, None, True, False]),
    })
    empty = pa.table({
        "i": pa.array([], pa.int64()),
        "s": pa.array([], pa.string()),
    })

    duckdb_queries = [
        # greatest / least across numeric, string, binary, date, boolean, NaN, mixed types, and nulls.
        "SELECT greatest(i32, i64) AS g, least(i32, i64) AS l FROM tbl",
        "SELECT greatest(i32, i64, u8) AS g, least(i32, i64, u8) AS l FROM tbl",
        "SELECT greatest(i32, f64) AS g, least(i32, f64) AS l FROM tbl",
        "SELECT greatest(dec1, dec2) AS g, least(dec1, dec2) AS l FROM tbl",
        "SELECT greatest(i32, dec2) AS g, least(i32, dec2) AS l FROM tbl",
        "SELECT greatest(s1, s2, 'k') AS g, least(s1, s2, 'k') AS l FROM tbl",
        "SELECT greatest(bin1, bin2) AS g, least(bin1, bin2) AS l FROM tbl",
        "SELECT greatest(d1, d2) AS g, least(d1, d2) AS l FROM tbl",
        "SELECT greatest(ts_us, ts_ns) AS g, least(ts_us, ts_ns) AS l FROM tbl",
        "SELECT greatest(tm, TIME '10:00:00') AS g, least(tm, TIME '10:00:00') AS l FROM tbl",
        "SELECT typeof(tm_ns) AS a FROM tbl LIMIT 1",
        "SELECT greatest(flag, false) AS g, least(flag, true) AS l FROM tbl",
        "SELECT greatest(i32) AS g, least(i32) AS l FROM tbl",
        "SELECT greatest(NULL, i64, NULL) AS g, least(NULL, i64, NULL) AS l FROM tbl",
        "SELECT greatest(1.0::DOUBLE, f64, -1.0::DOUBLE) AS g, least(1.0::DOUBLE, f64, -1.0::DOUBLE) AS l FROM tbl",
        # Order-independent floating-point promotion when incompatible decimals precede a double.
        "SELECT greatest(1::DECIMAL(38,0), 0.1::DECIMAL(10,5), 1.0::DOUBLE) AS g1, greatest(1.0::DOUBLE, 1::DECIMAL(38,0), 0.1::DECIMAL(10,5)) AS g2, least(1::DECIMAL(38,0), 0.1::DECIMAL(10,5), 1.0::DOUBLE) AS l1",
        # ifnull matches DuckDB.
        "SELECT ifnull(i32, i64) AS a, ifnull(i32, f64) AS b, ifnull(s1, s2) AS c, ifnull(NULL, i32) AS d FROM tbl",
        # typeof matches DuckDB type names and does not evaluate runtime cast errors.
        "SELECT typeof(NULL) AS a, typeof(true) AS b, typeof(1::TINYINT) AS c, typeof(1::SMALLINT) AS d, typeof(1::INTEGER) AS e, typeof(1::BIGINT) AS f",
        "SELECT typeof(1::UTINYINT) AS a, typeof(1::USMALLINT) AS b, typeof(1::UINTEGER) AS c, typeof(1::UBIGINT) AS d, typeof(1.5::FLOAT) AS e, typeof(1.5::DOUBLE) AS f",
        "SELECT typeof(1.5::DECIMAL(10,2)) AS a, typeof('hi') AS b, typeof(X'00ff') AS c, typeof(DATE '2024-01-01') AS d, typeof(TIMESTAMP '2024-01-01 00:00:00') AS e, typeof(TIMESTAMPTZ '2024-01-01 00:00:00Z') AS f, typeof(TIME '12:34:56') AS g",
        "SELECT typeof(CAST('abc' AS INTEGER)) AS a",
        # Empty input preserves schema.
        "SELECT greatest(i, 10::BIGINT) AS g, least(i, 10::BIGINT) AS l, ifnull(i, 0::BIGINT) AS n, typeof(i) AS t FROM empty",
    ]

    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        session.register("tbl", tbl)
        db.register("tbl", tbl)
        session.register("empty", empty)
        db.register("empty", empty)

        for sql in duckdb_queries:
            got = pa.table(session.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert_same_values(got, want, sql)

        # Mixed string/large_string widens to large_string (DuckDB exports string).
        mixed_str = pa.table(session.sql("SELECT greatest(s1, ls) AS g, least(s1, ls) AS l FROM tbl").collect())
        assert mixed_str.schema.types == [pa.large_string(), pa.large_string()]
        assert mixed_str.to_pydict() == {"g": ["c", "a", None, "gamma", "z"], "l": ["b", "a", None, "alpha", "w"]}

        # nvl(a, b) and iff(c, a, b) checked against concrete expected rows.
        got_helpers = pa.table(session.sql(
            "SELECT nvl(i32, i64) AS n1, nvl(s1, 'fallback') AS n2, "
            "iff(flag, i32, i64) AS c1, iff(flag, 'yes', 'no') AS c2 FROM tbl"
        ).collect()).to_pydict()
        assert got_helpers == {
            "n1": [1, 2, None, -5, 10],
            "n2": ["b", "fallback", "fallback", "alpha", "z"],
            "c1": [1, 2, None, -5, None],
            "c2": ["yes", "no", "no", "yes", "no"],
        }

        # typeof quotes struct field names containing spaces and validates aggregate/window args.
        quoted_struct = pa.table(session.sql(
            """SELECT typeof(struct_pack("A b" := 1::BIGINT, c := 'x')) AS t"""
        ).collect()).to_pydict()
        assert quoted_struct == {"t": ['STRUCT("A b" BIGINT, c VARCHAR)']}
        assert pa.table(session.sql("SELECT typeof(sum(i32)) AS a FROM tbl").collect()).to_pydict() == {"a": ["BIGINT"]}
        assert pa.table(session.sql("SELECT typeof(row_number() OVER ()) AS a FROM tbl LIMIT 1").collect()).to_pydict() == {"a": ["BIGINT"]}

        # Untyped NULL greatest/least integrates with UNION ALL type resolution.
        u = pa.table(session.sql("SELECT DATE '2024-01-01' AS d UNION ALL SELECT greatest(NULL, NULL)").collect())
        assert u.to_pylist() == [{"d": datetime.date(2024, 1, 1)}, {"d": None}]

        # Error propagation in greatest/least: a failing arg still fails even beside a non-null or NULL peer.
        for err_sql in [
            "SELECT greatest(NULL, CAST('abc' AS INTEGER))",
            "SELECT least(NULL, CAST('abc' AS INTEGER))",
            "SELECT greatest(5, CAST('abc' AS INTEGER))",
            "SELECT least(5, CAST('abc' AS INTEGER))",
            "SELECT greatest(i32, CAST(s1 AS INTEGER)) FROM tbl",
            "SELECT least(i32, CAST(s1 AS INTEGER)) FROM tbl",
        ]:
            with pytest.raises(ValueError):
                session.sql(err_sql).collect()

        # Arity and type errors.
        for bad_sql in [
            "SELECT greatest()",
            "SELECT least()",
            "SELECT ifnull(1)",
            "SELECT ifnull(1, 2, 3)",
            "SELECT nvl(1)",
            "SELECT nvl(1, 2, 3)",
            "SELECT iff(true, 1)",
            "SELECT iff(true, 1, 2, 3)",
            "SELECT typeof()",
            "SELECT typeof(1, 2)",
            "SELECT typeof(abs('text'))",
            "SELECT greatest(1, 'a')",
            "SELECT greatest(1::DECIMAL(38,0), 0.1::DECIMAL(10,5))",
        ]:
            with pytest.raises((ValueError, TypeError)):
                session.sql(bad_sql).collect()



def test_sql_try_cast_matches_duckdb():
    import duckdb

    nonnull_schema = pa.schema([
        pa.field("i64", pa.int64(), nullable=False),
        pa.field("s_int", pa.string(), nullable=False),
    ])
    nonnull = pa.table([
        pa.array([10, 1000, -1, -129, 127], pa.int64()),
        pa.array(["42", "abc", "", "999", "-5"], pa.string()),
    ], schema=nonnull_schema)
    mixed = pa.table({
        "i64": pa.array([10, 1000, -1, None, 255], pa.int64()),
        "d": pa.array([3.7, 127.5, float("nan"), float("inf"), None], pa.float64()),
        "dec": pa.array([Decimal("12.34"), Decimal("999.99"), Decimal("-5.00"), None, Decimal("0.00")], pa.decimal128(6, 2)),
        "s": pa.array(["123", "2.5", "999", "-0.4", None], pa.string()),
        "sf": pa.array(["1.5", "bad", "-2.25", "", None], pa.string()),
        "ls": pa.array(["7", "nope", "200", "-128", None], pa.large_string()),
        "sdt": pa.array(["2024-02-29", "2024-02-30", "2020-01-01", "bad", None], pa.string()),
        "sts": pa.array(["2024-01-01 12:30:00", "bad", "2024-02-29 00:00:00", "", None], pa.string()),
        "stm": pa.array(["12:30:00", "25:00:00", "00:00:00", "bad", None], pa.string()),
    })
    sliced = mixed.slice(1)
    empty = pa.table({
        "i": pa.array([], pa.int64()),
        "s": pa.array([], pa.string()),
    })

    queries = [
        # Runtime column conversions (non-nullable, nullable, and sliced sources).
        "SELECT TRY_CAST(i64 AS TINYINT) AS a, TRY_CAST(i64 AS UTINYINT) AS b, TRY_CAST(s_int AS TINYINT) AS c, TRY_CAST(s_int AS INTEGER) AS d FROM nonnull",
        "SELECT TRY_CAST(i64 AS TINYINT) AS a, TRY_CAST(i64 AS UTINYINT) AS b, TRY_CAST(d AS BIGINT) AS c, TRY_CAST(d AS TINYINT) AS t, TRY_CAST(d AS DECIMAL(10,2)) AS e FROM mixed",
        "SELECT TRY_CAST(dec AS DECIMAL(4,1)) AS a, TRY_CAST(dec AS TINYINT) AS b, TRY_CAST(dec AS UTINYINT) AS c FROM mixed",
        "SELECT TRY_CAST(s AS TINYINT) AS a, TRY_CAST(s AS INTEGER) AS b, TRY_CAST(s AS UTINYINT) AS u, TRY_CAST(sf AS FLOAT) AS c, TRY_CAST(sf AS DOUBLE) AS cf, TRY_CAST(ls AS TINYINT) AS d FROM mixed",
        "SELECT TRY_CAST(sdt AS DATE) AS a, TRY_CAST(sts AS TIMESTAMP) AS b, TRY_CAST(stm AS TIME) AS c FROM mixed",
        "SELECT TRY_CAST(i64 AS TINYINT) AS a, TRY_CAST(d AS TINYINT) AS b, TRY_CAST(s AS INTEGER) AS c FROM sliced",
        # Same-type and NULL inputs.
        "SELECT TRY_CAST(i64 AS BIGINT) AS a, TRY_CAST(NULL AS INTEGER) AS b, TRY_CAST(NULL::VARCHAR AS DATE) AS c FROM mixed",
        # Literal / folded conversions including rounding + try interactions matching DuckDB.
        "SELECT TRY_CAST(1000 AS TINYINT) AS a, TRY_CAST(-1 AS UTINYINT) AS b, TRY_CAST(999.99::DECIMAL(5,2) AS DECIMAL(4,1)) AS c, TRY_CAST(127.5::DOUBLE AS TINYINT) AS d, TRY_CAST(3.7::DOUBLE AS INTEGER) AS e",
        "SELECT TRY_CAST('2.5' AS INTEGER) AS a, TRY_CAST('-0.4' AS UTINYINT) AS b, TRY_CAST('abc' AS INTEGER) AS c, TRY_CAST('abc' AS FLOAT) AS d, TRY_CAST('1.5' AS DOUBLE) AS e, TRY_CAST('abc' AS DOUBLE) AS f",
        "SELECT TRY_CAST('true' AS BOOLEAN) AS a, TRY_CAST('not-a-bool' AS BOOLEAN) AS b, TRY_CAST('12.34' AS DECIMAL(6,2)) AS c, TRY_CAST('abc' AS DECIMAL(6,2)) AS d, TRY_CAST('999.99' AS DECIMAL(4,1)) AS e",
        "SELECT TRY_CAST('2024-02-29' AS DATE) AS a, TRY_CAST('2024-02-30' AS DATE) AS b, TRY_CAST('not-a-date' AS DATE) AS c",
        "SELECT TRY_CAST('2024-01-01 12:30:00' AS TIMESTAMP) AS a, TRY_CAST('bad' AS TIMESTAMP) AS b, TRY_CAST('12:30:00' AS TIME) AS c, TRY_CAST('25:00:00' AS TIME) AS d",
        "SELECT TRY_CAST('2024-01-01 12:30:00' AS TIMESTAMP) + INTERVAL 1 DAY AS a, TRY_CAST('bad' AS TIMESTAMP) + INTERVAL 1 DAY AS b, TRY_CAST('2024-01-01 12:30:00' AS TIMESTAMP) - INTERVAL 2 HOURS AS c",
        # Empty input preserves target types and defers inner expression errors.
        "SELECT TRY_CAST(i AS TINYINT) AS a, TRY_CAST(s AS INTEGER) AS b, TRY_CAST(1 % 0 AS TINYINT) AS c FROM empty",
    ]

    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for name, tbl in [("nonnull", nonnull), ("mixed", mixed), ("sliced", sliced), ("empty", empty)]:
            session.register(name, tbl)
            db.register(name, tbl)

        for sql in queries:
            got = pa.table(session.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            assert got.to_pylist() == want.to_pylist(), sql

        # Constant DATE / TIMESTAMP TRY_CAST with INTERVAL (valid and failed, including MONTH/YEAR/chained/precision).
        import datetime as _dt
        dt_intv = pa.table(session.sql(
            "SELECT TRY_CAST('2024-02-30' AS DATE) + INTERVAL 1 DAY AS d1, "
            "TRY_CAST('2024-01-15' AS DATE) + INTERVAL 1 MONTH AS d2, "
            "TRY_CAST('2024-02-30' AS DATE) + INTERVAL 1 MONTH AS d3, "
            "INTERVAL 1 YEAR + TRY_CAST('2024-01-15' AS DATE) AS d4, "
            "TRY_CAST('2024-01-15' AS DATE) + INTERVAL 1 MONTH + INTERVAL 2 DAYS AS d5, "
            "TRY_CAST('2024-01-01 12:30:00.123' AS TIMESTAMP(3)) + INTERVAL 1 DAY AS ts3, "
            "TRY_CAST('bad' AS TIMESTAMP(3)) + INTERVAL 1 DAY AS ts3_null, "
            "TRY_CAST('2024-01-01 12:30:00.123456789' AS TIMESTAMP(9)) + INTERVAL 1 DAY AS ts9, "
            "TRY_CAST('2024-01-01 12:30:00Z' AS TIMESTAMPTZ) + INTERVAL 1 DAY AS tstz, "
            "TRY_CAST('bad' AS TIMESTAMPTZ) + INTERVAL 1 DAY AS tstz_null"
        ).collect())
        assert dt_intv.drop(["ts9"]).to_pydict() == {
            "d1": [None],
            "d2": [_dt.date(2024, 2, 15)],
            "d3": [None],
            "d4": [_dt.date(2025, 1, 15)],
            "d5": [_dt.date(2024, 2, 17)],
            "ts3": [_dt.datetime(2024, 1, 2, 12, 30, 0, 123000)],
            "ts3_null": [None],
            "tstz": [_dt.datetime(2024, 1, 2, 12, 30, tzinfo=_dt.timezone.utc)],
            "tstz_null": [None],
        }
        assert dt_intv.schema.field("ts3").type == pa.timestamp("ms")
        assert dt_intv.schema.field("ts3_null").type == pa.timestamp("ms")
        assert dt_intv.schema.field("ts9").type == pa.timestamp("ns")
        assert dt_intv["ts9"][0].value == (
            pa.scalar(_dt.datetime(2024, 1, 2, 12, 30, 0, 123456), type=pa.timestamp("ns")).value + 789
        )
        assert dt_intv.schema.field("tstz_null").type == pa.timestamp("us", tz="UTC")
        # INT64_MIN nanosecond timestamp with 0, +1 day, and +1 month intervals avoids signed overflow.
        min_ns = pa.table(session.sql(
            "SELECT TRY_CAST('1677-09-21 00:12:43.145224192' AS TIMESTAMP(9)) + INTERVAL 0 DAY AS a, "
            "TRY_CAST('1677-09-21 00:12:43.145224192' AS TIMESTAMP(9)) + INTERVAL 1 DAY AS b, "
            "TRY_CAST('1677-09-21 00:12:43.145224192' AS TIMESTAMP(9)) + INTERVAL 1 MONTH AS c"
        ).collect())
        assert min_ns["a"][0].value == -(1 << 63)
        assert min_ns["b"][0].value == -(1 << 63) + 86400 * 10**9
        assert min_ns["c"][0].value == -(1 << 63) + 30 * 86400 * 10**9
        # Sub-day INTERVAL on DATE TRY_CAST promotes to TIMESTAMP(us), preserving NULL on cast failure.
        subday = pa.table(session.sql(
            "SELECT TRY_CAST('2024-01-15' AS DATE) + INTERVAL 1 HOUR AS ok, "
            "TRY_CAST('2024-02-30' AS DATE) + INTERVAL 1 HOUR AS bad"
        ).collect())
        assert subday.schema.types == [pa.timestamp("us"), pa.timestamp("us")]
        assert subday.to_pydict() == {"ok": [_dt.datetime(2024, 1, 15, 1, 0)], "bad": [None]}
        # TRY_CAST composes with current_date and current_timestamp.
        cur_dt = pa.table(session.sql(
            "SELECT TRY_CAST(current_date AS TIMESTAMP) AS ts, TRY_CAST(current_timestamp AS DATE) AS d"
        ).collect())
        assert cur_dt.schema.types == [pa.timestamp("us"), pa.date32()]
        assert cur_dt["ts"][0].as_py() is not None and cur_dt["d"][0].as_py() is not None
        # Invalid interval unit or arithmetic overflow still raises even with TRY_CAST.
        with pytest.raises(ValueError):
            session.sql("SELECT TRY_CAST('2024-02-30' AS DATE) + INTERVAL 1 FORTNIGHT").collect()
        with pytest.raises(ValueError):
            session.sql("SELECT TRY_CAST('2024-01-01' AS DATE) + INTERVAL 100000000000 DAYS").collect()
        with pytest.raises(ValueError):
            session.sql("SELECT TRY_CAST('1677-09-21 00:12:43.145224192' AS TIMESTAMP(9)) - INTERVAL 1 DAY").collect()

        # TRY_CAST(1e300::DOUBLE AS FLOAT) returns NULL where CAST raises overflow.
        f32_ovf = pa.table(session.sql("SELECT TRY_CAST(1e300::DOUBLE AS FLOAT) AS f").collect())
        assert f32_ovf.to_pydict() == {"f": [None]}

        # String-to-FLOAT/DOUBLE (quoted literals and runtime columns) vs DOUBLE-to-FLOAT narrowing:
        # DuckDB produces +/-inf for overflowing text and NULL only when narrowing finite DOUBLE to FLOAT.
        float_cases = pa.table({
            "s": pa.array(["1e39", "1e100", "-1e100", "1e400", "inf", "nan"], pa.string()),
            "d": pa.array([1e39, 1e100, -1e100, float("inf"), float("-inf"), float("nan")], pa.float64()),
        })
        session.register("float_cases", float_cases)
        db.register("float_cases", float_cases)

        def assert_float_matches(sql):
            got = pa.table(session.sql(sql).collect())
            want = db.sql(sql).to_arrow_table()
            assert got.schema.types == want.schema.types, sql
            for col in got.column_names:
                for g, w in zip(got[col].to_pylist(), want[col].to_pylist(), strict=True):
                    if isinstance(w, float) and math.isnan(w):
                        assert isinstance(g, float) and math.isnan(g), (sql, col, g, w)
                    else:
                        assert g == w, (sql, col, g, w)

        for fn in ("CAST", "TRY_CAST"):
            for target in ("FLOAT", "DOUBLE"):
                for txt in ("1e39", "1e100", "-1e100", "1e400", "inf", "nan"):
                    assert_float_matches(f"SELECT {fn}('{txt}' AS {target}) AS v")
                assert_float_matches(f"SELECT {fn}(s AS {target}) AS v FROM float_cases")
        assert_float_matches("SELECT TRY_CAST(d AS FLOAT) AS v FROM float_cases")
        with pytest.raises(ValueError):
            session.sql("SELECT CAST(d AS FLOAT) FROM float_cases").collect()

        # Column named try_cast still works when not followed by '('.
        session.register("kw", pa.table({"try_cast": [1, 2]}))
        assert pa.table(session.sql("SELECT try_cast FROM kw").collect()).to_pydict() == {"try_cast": [1, 2]}

        # Inner expression errors still raise (only the cast failure becomes NULL).
        for bad_sql in [
            "SELECT TRY_CAST(1 % 0 AS TINYINT)",
            "SELECT TRY_CAST(CAST('abc' AS INTEGER) AS BIGINT)",
            "SELECT TRY_CAST(i64 % 0 AS TINYINT) FROM mixed",
        ]:
            with pytest.raises((ValueError, ZeroDivisionError)):
                session.sql(bad_sql).collect()
