"""VALUES with many rows. Rows of constants become one table, and any other row stays a branch of a union."""
import datetime
import decimal

import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as session:
        yield session


@pytest.fixture(scope="module")
def duck():
    with duckdb.connect() as db:
        yield db


def rows(result):
    return [tuple(row.values()) for row in result.to_pylist()]


def collect(session, sql):
    return pa.table(session.sql(sql).collect())


@pytest.mark.parametrize("values", [
    "(1), (2), (3)", "(3), (NULL), (1)", "(NULL), (NULL)", "(1, 'a'), (2, NULL), (NULL, 'c')",
    # A column has one type for all of its rows.
    "(1), (2.5), (-3)", "(1), (3000000000)", "(1.5), (2.25::DOUBLE)",
    "(true), ('f'), (NULL)", "('a'), (''), ('ä€😀'), ('it''s')", "('a'::BLOB), ('\\xAA'::BLOB)", "(1.10), (22.333)",
    "(TIME '01:02:03'), ('04:05:06')", "(TIMESTAMP '2024-01-02 03:04:05'), (DATE '2024-01-02')",
    # Constants that take a computation.
    "(-1), (1 + 2 * 3), (CAST('7' AS INTEGER)), (length('abcd'))", "('a' || 'b'), (upper('c')), (nullif('x', 'x'))",
    "(DATE '2024-01-31' + 1), (make_date(2020, 2, 29))", "(CASE WHEN 1 < 2 THEN 5 END), (coalesce(NULL, 6))",
    # Structs and nulls of nested types.
    "(struct_pack(a := 1, b := 'x')), (NULL), (struct_pack(a := 2, b := ''))", "(1, NULL::INTEGER[]), (2, NULL)",
])
@pytest.mark.parametrize("sql", ["VALUES {}", "SELECT * FROM (VALUES {}) v", "WITH x AS (VALUES {}) SELECT * FROM x UNION ALL SELECT * FROM x",
                                 "VALUES {} LIMIT 2 OFFSET 1"])
def test_values_agree_with_duckdb(session, duck, sql, values):
    # Without ORDER BY: the rows come as they are written.
    assert rows(collect(session, sql.format(values))) == rows(duck.sql(sql.format(values)).to_arrow_table())


@pytest.mark.parametrize("sql", [
    "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) v(n, s) WHERE n > 1", "SELECT sum(n) AS s, max(s) AS m FROM (VALUES (1, 'a'), (2, 'b')) v(n, s)",
    "SELECT * FROM (VALUES (1), (2), (1)) v(n) JOIN (VALUES (1, 'x'), (2, 'y')) w(n, s) USING (n) ORDER BY ALL",
    "SELECT * FROM (VALUES (1), (2)) v(n) WHERE n IN (VALUES (2), (3), (NULL))", "VALUES (3, 'c'), (1, 'a'), (2, 'b') ORDER BY 1 DESC",
    "WITH RECURSIVE r(n) AS (VALUES (1), (2), (5) UNION ALL SELECT n + 3 FROM r WHERE n < 9) SELECT * FROM r ORDER BY n",
    "SELECT a, (SELECT count(*) FROM (VALUES (1), (2), (2)) v(n) WHERE n = a) AS c FROM (VALUES (1), (2), (3)) t(a) ORDER BY a",
])
def test_values_in_queries_agree_with_duckdb(session, duck, sql):
    assert rows(collect(session, sql)) == rows(duck.sql(sql).to_arrow_table())


def test_quoted_values_take_the_type_of_the_others(session):
    # DuckDB wants a cast here.
    assert rows(collect(session, "VALUES ('1'), (2), (NULL)")) == [(1,), (2,), (None,)]
    assert rows(collect(session, "VALUES ('2024-01-02'), (DATE '2024-02-03')")) == [(datetime.date(2024, 1, 2),), (datetime.date(2024, 2, 3),)]


def test_rows_keep_their_order_between_other_rows(session):
    # An element of a list is computed when the row is read, so such a row is not a row of constants and interrupts the others.
    written = [(k, {"a": k} if k % 3 else None, k) for k in range(60)]
    sql = "VALUES " + ", ".join(f"({k}, {s or 'NULL'}, {f'([{n}])[1]' if k % 7 == 3 or k > 55 else n})" for k, s, n in written)
    assert rows(collect(session, sql)) == written


def test_rows_of_lists_and_structs(session, duck):
    kinds = {
        "a INTEGER[], b STRUCT(x DOUBLE, y VARCHAR[]), c DATE[][]": ["([1, NULL], {'x': 1, 'y': ['p', '']}, [['2024-01-02'], [], NULL])", "([], {'y': NULL}, [])", "(NULL, NULL, NULL)",
                                                                       "([2.4, '7'], {'y': [], 'x': 2.5}, [[NULL]])", "(coalesce([1 + 2], []), {'x': NULL, 'y': ['a' || 'b', NULL]}, [[DATE '2024-02-29' + 1]])"],
        "a STRUCT(k BIGINT, v STRUCT(d DECIMAL(9,2), b BLOB, t TIMESTAMP))[], b BOOLEAN[]": ["([{'k': 9007199254740993, 'v': {'d': '1.255', 'b': X'00FF', 't': '2024-01-02 03:04:05'}}, NULL], [true, NULL, 1 < 0])", "([{'v': NULL, 'k': 1}, {'k': NULL}], [])"],
    }
    for columns, values in kinds.items():
        values = ", ".join(values[k % len(values)] for k in range(50))
        for run in (session.execute, duck.execute):
            run(f"CREATE OR REPLACE TABLE nested ({columns})")
            run(f"INSERT INTO nested VALUES {values}")
        got = collect(session, "SELECT * FROM nested")
        got.validate(full=True)
        assert got.to_pylist() == duck.sql("SELECT * FROM nested").to_arrow_table().to_pylist()
    both = "SELECT * FROM (VALUES ([1], {'a': 1}), ([2.5, NULL], {'b': 'x'}), ([], NULL)) v(l, s)"
    assert collect(session, both).to_pylist() == duck.sql(both).to_arrow_table().to_pylist()


def test_only_a_row_that_is_read_can_fail(session):
    sql = "SELECT * FROM (VALUES (1, '4'), (2, 'x'), (3, '5')) v(n, s)"
    bad = "SELECT * FROM (VALUES (1, 4), (2, CAST('x' AS INTEGER)), (3, 5)) v(n, i)"
    assert rows(collect(session, sql)) == [(1, "4"), (2, "x"), (3, "5")]
    assert rows(collect(session, bad + " LIMIT 1")) == [(1, 4)]
    with pytest.raises(ValueError, match="a string cannot be converted to int32"):
        collect(session, bad)
    lists = "SELECT * FROM (VALUES ([1], 1), ([1 // 0], 2), ([3], 3)) v(l, n)"
    assert rows(collect(session, lists + " LIMIT 1")) == [([1], 1)]
    with pytest.raises(ValueError, match="division"):
        collect(session, lists)
    # The same for what the query computes from the rows.
    computed = "SELECT n, CAST(s AS INTEGER) AS i FROM (VALUES (1, '4'), (2, 'x'), (3, '5')) v(n, s)"
    assert rows(collect(session, computed + " LIMIT 1")) == [(1, 4)]
    with pytest.raises(ValueError, match="a string cannot be converted to int32"):
        collect(session, computed)


def test_an_error_names_the_place_of_the_value(session):
    with pytest.raises(TypeError, match="line 3, column 2.*int64 and boolean"):
        collect(session, "VALUES (1),\n(2),\n(true)")
    with pytest.raises(ValueError, match="line 2, column 5.*'x' cannot be converted"):
        collect(session, "VALUES (1, 2), (3, 4),\n(5, 'x')")


def test_insert_takes_the_types_of_the_table(session):
    session.execute("CREATE TABLE t (a TINYINT, b DECIMAL(6,2), c DATE, d VARCHAR, e DOUBLE, f INTEGER[])")
    session.execute("INSERT INTO t VALUES (1, 2.345, '2024-01-02', 5, 1, NULL), ('2', '7', DATE '2024-02-03', 'x', '2.5', NULL)")
    session.execute("INSERT INTO t (d, a) VALUES ('only', 3), (NULL, 1 + 3), (1.5, NULL)")
    D, day = decimal.Decimal, datetime.date
    assert rows(collect(session, "SELECT * FROM t")) == [
        (1, D("2.35"), day(2024, 1, 2), "5", 1.0, None), (2, D("7.00"), day(2024, 2, 3), "x", 2.5, None),
        (3, None, None, "only", None, None), (4, None, None, None, None, None), (None, None, None, "1.5", None, None)]
    for value, message in [("300", "int8"), ("'x'", "a string cannot be converted to int8")]:
        with pytest.raises(ValueError, match="INSERT into t: .*" + message):
            session.execute(f"INSERT INTO t (a) VALUES (1), ({value}), (2)")
    assert collect(session, "SELECT * FROM t").num_rows == 5


def test_the_plan_does_not_grow_with_the_rows(session):
    # A branch for each row made a statement take time that grew with the square of their number.
    def plan(count):
        return session.sql("SELECT * FROM (VALUES " + ", ".join(row.replace("K", str(k)) for k in range(count)) + ") v(a, b, c)").explain()

    for row in ("(K, 'xK', -K.5)", "([K, NULL], {'a': K, 'b': ['K']}, [[K.5], []])"):
        assert plan(500) == plan(2)


def test_parameters(session):
    adbc = pytest.importorskip("adbc_driver_manager.dbapi") and pytest.importorskip("quixote.adbc")
    with adbc.connect() as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE p (a INTEGER, b VARCHAR)")
        assert cur.adbc_prepare("INSERT INTO p VALUES (?, ?), (?, 'x')").types == [pa.int32(), pa.string(), pa.int32()]
        cur.execute("INSERT INTO p VALUES (?, ?), (?, 'x'), (3, ?)", (1, "a", 2, None))
        cur.executemany("INSERT INTO p VALUES (?, ?), (0, 'z')", [(4, "d"), (5, "e")])
        cur.execute("SELECT * FROM p")
        assert cur.fetchall() == [(1, "a"), (2, "x"), (3, None), (4, "d"), (0, "z"), (5, "e"), (0, "z")]
        assert cur.adbc_prepare("SELECT * FROM (VALUES (?, 1), (2.5, ?)) v").types == [pa.decimal128(2, 1), pa.int64()]


def test_values_over_the_memory_limit():
    values = ", ".join(f"('{k}{'x' * 1000}')" for k in range(300))
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime, query_memory_limit=100_000) as session:
        session.execute("CREATE TABLE t (a VARCHAR)")
        with pytest.raises(qe.ResourceLimitError, match="INSERT into t"):
            session.execute("INSERT INTO t VALUES " + values)
        # A query that reads the rows one after the other needs less memory than all of them take.
        assert rows(collect(session, f"SELECT count(*) AS c, max(length(a)) AS m FROM (VALUES {values}) v(a)")) == [(300, 1003)]
        lists = values.replace("('", "(['").replace("')", "'])")
        assert rows(collect(session, f"SELECT count(*) AS c, max(length(a[1])) AS m FROM (VALUES {lists}) v(a)")) == [(300, 1003)]
