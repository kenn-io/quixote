"""SQL math functions, bit operators and their precedence, checked against DuckDB."""
import math

import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({
    "x": pa.array([0.0, 0.5, -1.0, 2.0, 27.0, None, float("nan"), float("inf"), float("-inf")]),
    "f": pa.array([0.25, 1.0, -8.0, None, 3.0, 0.5, float("nan"), float("inf"), 2.0], pa.float32()),
    "i": pa.array([0, 1, -1, 12, 18, None, 255, -256, 7], pa.int64()),
    "j": pa.array([5, 0, 3, 8, 12, 1, None, 6, 21], pa.int64()),
    "s": pa.array([1, 2, -3, 4, None, 6, 7, -8, 100], pa.int8()),
    "u": pa.array([0, 1, 2**64 - 1, 2**63, 255, None, 7, 8, 9], pa.uint64()),
    "d": pa.array([1, 2, None, 4, 5, 6, 7, 8, 9], pa.int32()),
})


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        session.register("t", T)
        db.register("t", T)
        yield session, db


def same(got, want):
    if got is None or want is None or isinstance(got, bool):
        return got is want
    if isinstance(got, float) or isinstance(want, float):
        return math.isnan(want) if math.isnan(got) else math.isclose(got, want, rel_tol=1e-14, abs_tol=1e-300)
    return got == want


def check(engines, expression):
    session, db = engines
    sql = f"SELECT {expression} AS r FROM t"
    got, want = pa.table(session.sql(sql).collect())["r"].to_pylist(), [row[0] for row in db.execute(sql).fetchall()]
    assert len(got) == len(want) and all(map(same, got, want)), f"{expression}: {got} and DuckDB {want}"


@pytest.mark.parametrize("function", [
    "sin", "cos", "tan", "cot", "asin", "acos", "atan", "sinh", "cosh", "tanh", "asinh", "acosh", "atanh", "cbrt",
    "degrees", "radians", "isnan", "isinf", "isfinite",
])
def test_function_of_one_number(engines, function):
    for argument in ("x", "f", "i", "NULL", "CAST(j AS DECIMAL(10,2)) / 100", "0.5"):
        if function == "cot" and argument == "i":
            argument = "j + 1"  # -0.0 and 0.0 give infinities of either sign
        check(engines, f"{function}({argument})")


@pytest.mark.parametrize("expression", [
    "atan2(x, j)", "atan2(f, x)", "atan2(NULL, x)", "atan2(0, -1)",
    "gcd(i, j)", "gcd(s, i)", "gcd(-12, 18)", "gcd(0, 0)", "gcd(i, NULL)", "lcm(i, j)", "lcm(s, d)", "lcm(0, 5)", "lcm(-4, 6)",
    "greatest_common_divisor(i, 6)", "least_common_multiple(j, 6)",
    "i & j", "i | j", "xor(i, j)", "~i", "~s", "~u", "s & s", "s | d", "u & 255", "255 & u", "u | 1", "xor(u, 1)", "u >> 63",
    "j << 2", "j << s % 5 + 3", "i >> j", "i >> 1", "s >> 1", "u >> j::UBIGINT", "i & NULL", "NULL | j", "0 << 64", "8 >> 64",
    "8 >> -1", "-8 >> 1", "j ^ 2", "x ** 2", "f ^ 0.5", "2 ^ -1", "0 ^ 0", "10 ^ 400", "NULL ^ 2",
])
def test_operators_and_functions_of_two_numbers(engines, expression):
    check(engines, expression)


@pytest.mark.parametrize("expression", [
    # The bit operators share one level, below + and above ||.
    "1 | 2 & 3", "1 & 2 | 4", "5 | 3 & 1", "1 | 1 << 2", "2 & 1 << 1", "1 << 2 << 1", "16 >> 1 << 1", "1 + 2 & 3", "1 & 2 + 3",
    "1 << 2 + 1", "2 * 3 & 1", "8 | 1 || 'x'", "'x' || 1 | 2",
    # Comparisons come after them.
    "1 | 2 = 3", "5 & 3 = 1", "1 & 1 < 2", "4 >> 1 > 1", "NOT 5 & 1 = 1", "1 | 2 IN (3)", "3 BETWEEN 1 | 1 AND 1 | 4",
    "1 | NULL IS NULL",
    # A power binds tighter than *, and looser than a sign or a cast.
    "2 ^ 3 ^ 2", "-3 ^ 2", "2 * 3 ^ 2", "2 ^ 2 * 3", "10 - 2 ** 3", "7 % 4 ^ 2", "2 ^ 2 ::INTEGER",
    # ~ takes the sum after it.
    "~1 + 1", "~5 & 3", "- ~1", "~ -1", "~ ~1", "2 * ~1 + 1", "~2 * 3 | 1",
    # IS DISTINCT FROM takes the comparison after it.
    "TRUE IS DISTINCT FROM NULL = FALSE", "TRUE IS NOT DISTINCT FROM 1 < 2", "1 IS DISTINCT FROM 2 IS NULL",
    "NULL IS DISTINCT FROM NULL IS NOT NULL", "i IS DISTINCT FROM j AND i = 1", "TRUE IS DISTINCT FROM 1 IN (1, 2)",
])
def test_precedence(engines, expression):
    check(engines, expression)


@pytest.mark.parametrize("expression", [
    "1 << 64", "1 << -1", "-1 << 1", "s << 7::TINYINT", "3 << 63", "CAST(255 AS UTINYINT) << CAST(1 AS UTINYINT)",
    "lcm(9223372036854775807, 2)", "gcd(CAST(-9223372036854775808 AS BIGINT), 0)",
])
def test_out_of_range(engines, expression):
    session, db = engines
    with pytest.raises(duckdb.Error):
        db.execute(f"SELECT {expression} FROM t").fetchall()
    with pytest.raises(ValueError, match="out of"):
        session.sql(f"SELECT {expression} FROM t").collect()


def test_shifts_reach_the_last_bit(engines):
    session, _ = engines
    row = pa.table(session.sql(
        "SELECT 1 << 62 a, CAST(1 AS UBIGINT) << CAST(63 AS UBIGINT) b, CAST(1 AS TINYINT) << CAST(6 AS TINYINT) c").collect())
    assert row.to_pylist() == [{"a": 2**62, "b": 2**63, "c": 64}]
    assert row.schema.types == [pa.int64(), pa.uint64(), pa.int8()]


@pytest.mark.parametrize("sql", [
    "SELECT 5.0 & 3", "SELECT 'a' & 'b'", "SELECT TRUE & FALSE", "SELECT ~1.5", "SELECT xor(1.5, 2)", "SELECT gcd(1.5, 2)",
    "SELECT sin('x'::BLOB)", "SELECT sin(DATE '2024-01-01')", "SELECT u & i FROM t",
])
def test_other_types_are_refused(engines, sql):
    with pytest.raises(TypeError):
        engines[0].sql(sql)


def test_wrong_number_of_arguments(engines):
    for call in ("sin()", "sin(1, 2)", "atan2(1)", "gcd(1)", "xor(1)"):
        with pytest.raises(ValueError, match="requires"):
            engines[0].sql(f"SELECT {call}")


def test_operators_filter_group_and_take_parameters(engines):
    session, db = engines
    sql = "SELECT i & 1 AS odd, count(*) AS n FROM t WHERE j & 4 = 0 GROUP BY i & 1 ORDER BY odd"
    assert [tuple(r.values()) for r in pa.table(session.sql(sql).collect()).to_pylist()] == db.execute(sql).fetchall()
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT ? & 6, 1 << ?, ? ^ 2, sin(?), ~?", (5, 3, 3.0, 0.0, 0))
        assert cur.fetchall() == [(4, 8, 9.0, 0.0, -1)]
