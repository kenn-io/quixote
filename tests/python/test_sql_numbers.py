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
