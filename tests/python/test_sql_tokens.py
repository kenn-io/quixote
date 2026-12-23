"""SQL text that follows a value: digit separators, aliases and postfix operators."""
from decimal import Decimal

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", pa.table({"k": pa.array([1, None, 3], pa.int64())}))
        opened.register("u", pa.table({"k": pa.array([1, 2], pa.int64()), "w": pa.array([10, 20], pa.int64())}))
        yield opened


def rows(session, sql):
    return [tuple(row.values()) for row in pa.table(session.sql(sql).collect()).to_pylist()]


@pytest.mark.parametrize("literal, value", [
    ("1_000", 1000),
    ("1_000_000", 1000000),
    ("9_223_372_036_854_775_807", 9223372036854775807),
    ("1_000.500_1", Decimal("1000.5001")),
    (".5_0", Decimal("0.50")),
    ("1_0e1_0", 1e11),
    ("1e+1_0", 1e10),
])
def test_sql_underscores_separate_digits(session, literal, value):
    import duckdb

    assert rows(session, f"SELECT {literal}") == [(value,)]
    assert duckdb.sql(f"SELECT {literal}").fetchall() == [(value,)]
    # The value reaches expressions and clauses, not only the SELECT list.
    assert rows(session, f"SELECT {literal} + 0 AS n WHERE {literal} > 0") == [(value,)]


def test_sql_underscores_separate_digits_outside_expressions(session):
    assert rows(session, "SELECT k FROM u ORDER BY k LIMIT 0_1 OFFSET 0_1") == [(2,)]
    assert rows(session, "SELECT CAST(DATE '2024-01-01' + INTERVAL 1_0 DAY AS VARCHAR)") == [("2024-01-11",)]
    assert pa.table(session.sql("SELECT 1_000").collect()).column_names == ["1_000"]


@pytest.mark.parametrize("sql, literal", [
    ("SELECT 0x10", "0x10"),
    ("SELECT 0b101 FROM t", "0b101"),
    ("SELECT 0o17, 2", "0o17"),
    ("SELECT 1abc", "1abc"),
    ("SELECT 1.5abc", "1.5abc"),
    ("SELECT 1e5x", "1e5x"),
    ("SELECT 1_", "1_"),
    ("SELECT 1__000", "1__000"),
    ("SELECT 1_000_", "1_000_"),
    ("SELECT 1._5", "1._5"),
    ("SELECT k + 0x10 FROM t", "0x10"),
    ("SELECT n FROM (SELECT 0x10) q(n)", "0x10"),
])
def test_sql_name_touching_a_number_is_not_an_alias(session, sql, literal):
    with pytest.raises(ValueError, match=f"invalid number '{literal}'"):
        session.sql(sql)


def test_sql_name_touching_a_parameter_is_not_an_alias(session):
    with pytest.raises(ValueError, match=r"invalid parameter '\$1abc'"):
        session.sql("SELECT $1abc")


def test_sql_alias_after_a_number_needs_a_boundary(session):
    for sql in ("SELECT 1 x10", "SELECT 1 AS x10", 'SELECT 1"x10"', "SELECT 1/**/x10", "SELECT (1)x10"):
        assert pa.table(session.sql(sql).collect()).to_pydict() == {"x10": [1]}, sql


def test_sql_keyword_may_touch_a_number(session):
    # DuckDB reads these the same way, and generated SQL contains them.
    assert rows(session, "SELECT CASE WHEN 1=1and 2=2then 3else 4end") == [(3,)]
    assert rows(session, "SELECT 5from u where k=1or k=2order by 1limit 1") == [(5,)]
    assert rows(session, "SELECT CAST(DATE '2024-01-01' + INTERVAL 1day AS VARCHAR)") == [("2024-01-02",)]


@pytest.mark.parametrize("sql, want", [
    ("SELECT k ISNULL FROM t ORDER BY k", [(False,), (False,), (True,)]),
    ("SELECT k NOTNULL FROM t ORDER BY k", [(True,), (True,), (False,)]),
    ("SELECT k + 1 ISNULL AS missing FROM t ORDER BY k", [(False,), (False,), (True,)]),
    ("SELECT NOT k ISNULL FROM t ORDER BY k", [(True,), (True,), (False,)]),
    ("SELECT k FROM t WHERE k NOTNULL AND k > 1", [(3,)]),
    ("SELECT count(*) FROM t WHERE k ISNULL OR k = 1", [(2,)]),
    # Looser than a comparison: (FALSE = NULL) ISNULL, not FALSE = (NULL ISNULL).
    ("SELECT FALSE = NULL ISNULL", [(True,)]),
    # Tighter than NOT, also before EXISTS.
    ("SELECT NOT EXISTS (SELECT 1) ISNULL", [(True,)]),
    ("SELECT NOT EXISTS (SELECT 1 WHERE FALSE) NOTNULL", [(False,)]),
    ("SELECT NOT NOT EXISTS (SELECT 1) ISNULL", [(False,)]),
    ("SELECT count(*) FROM t WHERE NOT EXISTS (SELECT 1) ISNULL", [(3,)]),
    ("SELECT NOT EXISTS (SELECT 1) IS NULL", [(True,)]),
    ("SELECT NOT EXISTS (SELECT 1) IN (TRUE, FALSE)", [(False,)]),
    ("SELECT NOT EXISTS (SELECT 1) IS DISTINCT FROM NULL", [(False,)]),
    ("SELECT k FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.k) ISNULL ORDER BY k", [(1,), (3,), (None,)]),
    ("SELECT k FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.k) AND k NOTNULL", [(3,)]),
])
def test_sql_isnull_and_notnull_are_operators(session, sql, want):
    import duckdb

    with duckdb.connect() as con:
        con.execute("CREATE TABLE t AS SELECT * FROM (VALUES (1), (NULL), (3)) v(k)")
        con.execute("CREATE TABLE u AS SELECT * FROM (VALUES (1), (2)) v(k)")
        assert con.execute(sql).fetchall() == want
    assert rows(session, sql) == want


def test_sql_not_exists_is_still_an_anti_join(session):
    exists = "EXISTS (SELECT 1 FROM u WHERE u.k = t.k)"
    assert "anti join" in session.sql(f"SELECT k FROM t WHERE NOT {exists}").explain()
    assert "semi join" in session.sql(f"SELECT k FROM t WHERE NOT NOT {exists}").explain()


def test_sql_isnull_and_notnull_remain_names(session):
    session.register("names", pa.table({"isnull": pa.array([7], pa.int64()), "notnull": pa.array([8], pa.int64())}))
    assert rows(session, "SELECT isnull, notnull, isnull + notnull FROM names") == [(7, 8, 15)]
    assert pa.table(session.sql("SELECT k AS isnull FROM u").collect()).column_names == ["isnull"]


@pytest.mark.parametrize("join", ["ASOF JOIN", "ASOF INNER JOIN", "ASOF LEFT JOIN", "ASOF RIGHT JOIN",
                                  "ASOF FULL JOIN", "ASOF SEMI JOIN", "ASOF ANTI JOIN", "POSITIONAL JOIN"])
def test_sql_unsupported_join_word_is_not_a_table_alias(session, join):
    # Read as an alias, the word would leave an ordinary equality join behind.
    for left in ("t", "t a", "(SELECT * FROM t)"):
        with pytest.raises(NotImplementedError, match=f"{join.split()[0]} JOIN is not supported"):
            session.sql(f"SELECT w FROM {left} {join} u USING (k)")


def test_sql_asof_and_positional_remain_table_names(session):
    assert rows(session, "SELECT asof.w FROM u AS asof ORDER BY asof.w") == [(10,), (20,)]
    assert rows(session, "SELECT positional.w FROM u positional WHERE positional.k = 2") == [(20,)]
