"""A quoted literal takes the type of the numbers, dates and so on that stand beside it."""
from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({
    "i": pa.array([1, 2, None], pa.int32()), "big": pa.array([2**60, 5, None]), "u": pa.array([200, 7, None], pa.uint8()),
    "f": [1.5, 2.0, None], "m": pa.array([Decimal("1.50"), Decimal("2.25"), None], pa.decimal128(9, 2)), "s": ["1", "x", None],
    "d": pa.array([date(2024, 1, 1), None, date(2024, 3, 1)]), "ts": pa.array([datetime(2024, 1, 1, 5), None, None], pa.timestamp("us")),
    "b": [True, None, False],
})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("t", T)
        yield con


def rows(table):
    return [tuple(row.values()) for row in pa.table(table).to_pylist()]


@pytest.mark.parametrize("expression", [
    "i = '1'", "'1' = i", "i <> '1'", "i > ' 1 '", "i = '1.5'", "big = '1152921504606846976'", "u < '100'", "f = '1.5'", "f >= '1e0'", "m = '1.5'", "'10' > 9",
    "i IN ('1', '3')", "i NOT IN ('1', NULL)", "i IN (1, '2')", "'2' IN (i, u)", "i BETWEEN '1' AND '1'", "f BETWEEN 0 AND '1.75'", "i IS DISTINCT FROM '1'",
    "d = '2024-01-01'", "d IN ('2024-01-01', '2024-03-01')", "big + '1'", "'10' - big", "nullif(i, '1')", "nullif(d, '2024-01-01')",
    "coalesce(i, '7')", "coalesce('7', i)", "coalesce(f, '7')", "coalesce(m, '7.123')", "coalesce(b, 'yes')", "coalesce(d, '2024-05-05')", "coalesce(ts, '2024-05-05 01:02:03')",
    "coalesce(ts, d, '2024-05-05')", "greatest(i, '5')", "least(d, '2024-02-01')", "coalesce(s, 'none')", "coalesce(NULL, 'a')",
    "CASE WHEN i = 1 THEN d ELSE '2024-05-05' END", "CASE WHEN i = 1 THEN '2024-05-05' ELSE d END", "CASE WHEN i = 1 THEN '5' ELSE i END", "CASE WHEN i = 1 THEN 'a' ELSE s END",
    "CASE i WHEN '1' THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END", "CASE d WHEN '2024-01-01' THEN 1 ELSE 0 END", "if(i = 1, d, '2024-05-05')", "CASE WHEN i = 1 THEN 1.5 ELSE '2.25' END",
])
def test_sql_quoted_literal_beside_a_value(session, duck, expression):
    sql = f"SELECT {expression} AS v FROM t ORDER BY i"
    ours, theirs = pa.table(session.sql(sql).collect()), duck.sql(sql).to_arrow_table()
    assert ours["v"].to_pylist() == theirs["v"].to_pylist()
    # Integers and decimals can be wider here.
    kinds = [pa.types.is_string, pa.types.is_integer, pa.types.is_floating, pa.types.is_decimal, pa.types.is_date, pa.types.is_timestamp, pa.types.is_boolean]
    assert [is_kind(ours["v"].type) for is_kind in kinds] == [is_kind(theirs["v"].type) for is_kind in kinds]


@pytest.mark.parametrize(("values", "want"), [
    ("(1), ('2')", [1, 2]), ("('1'), (2), (NULL)", [1, 2, None]), ("(DATE '2024-01-01'), ('2024-02-02')", [date(2024, 1, 1), date(2024, 2, 2)]),
    ("('2024-02-02'), (DATE '2024-01-01')", [date(2024, 2, 2), date(2024, 1, 1)]), ("(1.5), ('2.25')", [Decimal("1.5"), Decimal("2.3")]),
    ("('a'), ('b'), (NULL)", ["a", "b", None]),
])
def test_sql_quoted_literal_in_values(session, values, want):
    assert [v for v, in rows(session.sql(f"SELECT * FROM (VALUES {values}) v(x)").collect())] == want


def test_sql_quoted_literal_in_any_order(session):
    # DuckDB refuses these, which differ from others that it takes only in the order or width of the values.
    got = pa.table(session.sql("SELECT coalesce(NULL, '7', i) AS a, i + '1' AS b FROM t ORDER BY i").collect())
    assert got.to_pydict() == {"a": [7, 7, 7], "b": [2, 3, None]}


@pytest.mark.parametrize("operator", ["+", "-", "*", "/", "//", "%", "^"])
@pytest.mark.parametrize("kind", ["TINYINT", "INTEGER", "BIGINT", "UTINYINT", "FLOAT", "DOUBLE", "DECIMAL(9,2)", "DECIMAL(38,10)"])
def test_sql_arithmetic_with_a_quoted_number(session, kind, operator):
    # The same as with a CAST, and of the type that the planner says. A comparison goes by that one.
    for left, right, quoted in ((f"6::{kind}", "'4'", "'4'"), ("'9'", f"6::{kind}", "'9'")):
        cast = f"{left} {operator} {right}".replace(quoted, f"{quoted}::{kind}")
        table = pa.table(session.sql(f"SELECT {left} {operator} {right} AS a, {cast} AS b, typeof({left} {operator} {right}) AS c, typeof({cast}) AS d").collect())
        assert table["a"].type == table["b"].type and table["a"].to_pylist() == table["b"].to_pylist()
        assert table["c"].to_pylist() == table["d"].to_pylist()


def test_sql_quoted_number_beside_a_quotient_of_floats(session):
    session.register("r", pa.table({"f": pa.array([0.1, 0.25, None], pa.float32())}))
    got = pa.table(session.sql("SELECT f / '1' = '0.1' AS a, f = '0.1' AS b, f * '2' = '0.5' AS c FROM r").collect())
    assert got.to_pydict() == {"a": [True, False, None], "b": [True, False, None], "c": [False, True, None]}


@pytest.mark.parametrize(("sql", "error", "message"), [
    ("SELECT * FROM t WHERE i = 'x'", ValueError, "column 27: 'x' cannot be converted to int32"), ("SELECT * FROM t WHERE i IN (1, 'x')", ValueError, "'x' cannot be converted to int64"),
    ("SELECT * FROM t WHERE i = ''", ValueError, "'' cannot be converted to int32"), ("SELECT * FROM t WHERE i = '3000000000'", ValueError, "'3000000000' cannot be converted to int32"),
    ("SELECT coalesce(f, 'x') FROM t", ValueError, "'x' cannot be converted to float64"), ("SELECT CASE WHEN i = 1 THEN i ELSE 'x' END FROM t", ValueError, "'x' cannot be converted"),
    ("SELECT coalesce(d, 'soon') FROM t", ValueError, "ISO date"), ("SELECT * FROM (VALUES (1), ('a')) v(x)", ValueError, "'a' cannot be converted"),
    # Text that is no literal needs a CAST, as before.
    ("SELECT * FROM t WHERE i = s", TypeError, "incompatible SQL types"), ("SELECT * FROM t WHERE i = lower('1')", TypeError, "incompatible SQL types"),
    ("SELECT coalesce(d, s) FROM t", TypeError, "incompatible SQL types"), ("SELECT coalesce(i, d, '1') FROM t", TypeError, "incompatible SQL types"),
])
def test_sql_quoted_literal_errors_when_planned(session, sql, error, message):
    with pytest.raises(error, match=message):
        session.sql(sql)


def test_sql_quoted_literal_is_a_constant_of_the_column_type(session):
    # So a filter uses statistics and the like as with a number.
    plans = [session.sql(f"SELECT count(*) FROM t WHERE i {condition}").explain() for condition in ("= 1", "= '1'")]
    assert plans[0] == plans[1]
