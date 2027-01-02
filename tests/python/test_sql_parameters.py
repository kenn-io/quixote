# SPDX-License-Identifier: MIT
"""sql() and execute() with params=. What a statement does with a value is the same as for ADBC, see test_adbc_*.py."""
from datetime import date, datetime, time, timezone
from decimal import Decimal
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
import quixote.adbc
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as opened:
        opened.register("t", pa.table({"k": [1, 2, 3], "s": ["a", "b", None], "d": [date(2024, 1, day) for day in (1, 2, 3)]}))
        yield opened


def rows(result):
    return pa.table(result).to_pylist()


@pytest.mark.parametrize("value, kind", [
    (True, pa.bool_()), (-(2**63), pa.int64()), (2**63 - 1, pa.int64()), (2**63, pa.uint64()), (2**64 - 1, pa.uint64()), (0.1, pa.float64()),
    ("it's ? $1", pa.string()), (b"a\0b", pa.binary()), (date(1969, 12, 31), pa.date32()), (datetime(2024, 1, 2, 3, 4, 5, 6), pa.timestamp("us")),
    (datetime(1960, 1, 1, tzinfo=timezone.utc), pa.timestamp("us", "UTC")), (time(23, 59, 59, 999999), pa.time64("us")),
    (Decimal("-1.50"), pa.decimal128(3, 2)),
], ids=repr)
def test_a_value_has_the_type_of_its_literal(session, value, kind):
    result = pa.table(session.sql("SELECT ? AS x", params=[value]).collect())
    assert result.schema.field("x").type == kind
    assert result["x"].to_pylist() == [value]
    if kind != pa.uint64():  # which lit() does not give
        literal = session.sql("SELECT 1 AS one").select(qe.lit(value).alias("x"))
        assert pa.table(literal.collect()).schema.field("x").type == kind


def test_a_literal_keeps_its_type(session):
    result = pa.table(session.sql("SELECT ? AS x, ? AS y", params=[qe.lit_int8(-8), qe.lit_null(qe.Type.date32)]).collect())
    assert result.schema.types == [pa.int8(), pa.date32()]
    assert result.to_pylist() == [{"x": -8, "y": None}]


def test_values_take_the_places_of_the_parameters(session):
    assert rows(session.sql("SELECT k FROM t WHERE k > ? AND d < ?", params=(1, date(2024, 1, 3))).collect()) == [{"k": 2}]
    assert rows(session.execute("SELECT $2 AS b, $1 AS a, $2 || 'x' AS c", params=["one", "two"])) == [{"b": "two", "a": "one", "c": "twox"}]
    # Beside tables of the call, and as often as the query runs.
    query = session.sql("SELECT x FROM extra WHERE x >= ?", params=[2], tables={"extra": pa.record_batch({"x": [1, 2, 3]})})
    assert [rows(query.collect()) for _ in range(2)] == [[{"x": 2}, {"x": 3}]] * 2
    session.execute("CREATE TABLE made (k BIGINT, s VARCHAR)")
    session.execute("INSERT INTO made VALUES (?, ?)", params=(1, "x'); DROP TABLE made; --"))
    assert rows(session.execute("SELECT * FROM made")) == [{"k": 1, "s": "x'); DROP TABLE made; --"}]
    assert rows(session.sql("SELECT 1 AS x", params=()).collect()) == [{"x": 1}]


def test_none_takes_the_type_that_the_statement_expects(session, tmp_path):
    session.execute("CREATE TABLE made (k BIGINT, s VARCHAR, d DATE)")
    session.execute("INSERT INTO made VALUES (?, ?, ?)", params=[None, None, None])
    assert rows(session.execute("SELECT * FROM made")) == [{"k": None, "s": None, "d": None}]
    got = pa.table(session.sql("SELECT coalesce(?, s) AS s, coalesce(?, d) AS d, ? AS x FROM t WHERE k = ?", params=[None, None, None, 2]).collect())
    assert got.to_pylist() == [{"s": "b", "d": date(2024, 1, 2), "x": None}]
    assert got.schema.field("x").type == pa.int32()  # as in SELECT NULL
    # The path is known when the type of the other one is looked for.
    pq.write_table(pa.table({"name": ["n"]}), tmp_path / "names.parquet")
    query = session.sql("SELECT coalesce(?, name) AS x FROM read_parquet(?)", params=[None, str(tmp_path / "names.parquet")])
    assert rows(query.collect()) == [{"x": "n"}]
    # A reader of the caller is opened once, not for the types and again for the plan.
    reader = pa.table({"x": ["a", "b"]}).to_reader()  # noqa: F841
    assert rows(session.sql("SELECT coalesce(?, x) AS x FROM reader", params=[None], python_tables=True).collect()) == [{"x": "a"}, {"x": "b"}]


def test_a_mistake_beside_a_none_is_what_the_error_names(session):
    for sql, message in [("SELECT k FROM t WHERE s = ? AND nope = 1", "column 33: unknown column: nope"), ("SELECT nope FROM (VALUES (1, 'a'), (2, ?)) AS v(x, y)", "column 8: unknown column: nope"),
                         ("SELECT k FROM t WHERE d < ? AND k = 'x'", "'x' cannot be converted to int64"), ("INSERT INTO nope SELECT s || ? FROM t", "nope")]:
        with pytest.raises(ValueError, match=re.escape(message)):
            session.execute(sql, params=[None])
    # The date that this cast gives says nothing about the None in it, which has to be a number.
    assert rows(session.sql("SELECT (-?)::DATE64 AS x", params=[None]).collect()) == [{"x": None}]


def test_pages_of_rows(session):
    def page(rows_of_a_page, first):
        query = session.sql("SELECT k FROM t ORDER BY k LIMIT ? OFFSET ?", params=[rows_of_a_page, first])
        return pa.table(query.collect())["k"].to_pylist()

    assert [page(2, 0), page(2, 2), page(2, 4), page(None, 1), page(1, None), page(0, 0)] == [[1, 2], [3], [], [2, 3], [1], []]
    for value, error in ((-1, ValueError), (1.0, TypeError), ("1", TypeError), (True, TypeError)):
        with pytest.raises(error, match=r"parameter \$1 after LIMIT must be a whole number from 0 on"):
            page(value, 0)


def test_a_limit_is_computed_from_values(session):
    def page(limit, params):
        return pa.table(session.sql(f"SELECT k FROM t ORDER BY k LIMIT {limit}", params=params).collect())["k"].to_pylist()

    assert [page("? + 1", [1]), page("coalesce(?, 2)", [None]), page("? * 2", [None]), page("$1 OFFSET 2 - $1", [1]), page("CAST(? AS BIGINT)", ["1"])] == [
        [1, 2], [1, 2], [1, 2, 3], [2], [1]]
    with pytest.raises(ValueError, match="the number after LIMIT must be a whole number from 0 on, not -2"):
        page("? - 3", [1])
    with qe.adbc.connect() as connection, connection.cursor() as cursor:
        for limit, types in (("? + 1", [pa.int64()]), ("coalesce(?, 3) OFFSET CAST(? AS VARCHAR)::INTEGER", [pa.int64(), pa.string()])):
            assert cursor.adbc_prepare(f"SELECT 1 AS a LIMIT {limit}").types == types
        for limit, rows in ((0, 1), (1, 2), (None, 3)):
            cursor.execute("SELECT range FROM range(3) LIMIT ? + 1", (limit,))
            assert len(cursor.fetchall()) == rows
        # The columns of a result are known before the values are, whatever the limit would be without them.
        def columns(statement):
            cursor.adbc_statement.set_sql_query(statement)
            schema = cursor.adbc_statement.execute_schema()
            return pa.Schema._import_from_c(schema.address).names

        assert columns("SELECT 1 AS a LIMIT coalesce(?, -1)") == ["a"]
        assert columns("CREATE TABLE c AS SELECT 1 AS a LIMIT coalesce(?, -1)") == ["Count"]
        with pytest.raises(Exception, match="unknown column: k"):  # The query in brackets has only a.
            columns("CREATE TABLE c AS (SELECT 1 AS a FROM (SELECT 2 AS k) q LIMIT 1 + 0) ORDER BY k")
        for limit in ("-1", "2.0", "[1]"):
            with pytest.raises(Exception, match="the number after LIMIT must be a whole number from 0 on"):
                columns(f"CREATE TABLE c AS SELECT 1 AS a LIMIT {limit}")


@pytest.mark.parametrize("names", [["1+2"], ["k + 1000 * k", "abs(k) - 17", "upper('some text that is longer than a short one')"]], ids=len)
def test_a_column_without_a_name_keeps_its_text(session, names):
    """The statement is parsed again when the limit is known."""
    statement = f"SELECT {', '.join(names)} FROM t LIMIT ?"
    assert list(session.sql(statement, params=[2]).schema.names) == names
    assert pa.table(session.execute(statement, params=[2])).column_names == names
    assert pa.table(session.execute(f"DESCRIBE {statement}", params=[2]))["column_name"].to_pylist() == names
    with qe.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE t AS SELECT 1 AS k")
        for limit in (1, 0, None):
            cursor.execute(statement, (limit,))
            assert [column[0] for column in cursor.description] == names
        cursor.adbc_statement.set_sql_query(statement)
        cursor.adbc_statement.bind(pa.record_batch({"n": [1, 0]}))
        handle, _ = cursor.adbc_statement.execute_query()
        assert pa.RecordBatchReader._import_from_c(handle.address).schema.names == names


def test_a_prepared_statement_takes_the_limit_of_each_run():
    with qe.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE numbers AS SELECT range AS x FROM range(10)")
        statement = "SELECT x FROM numbers WHERE x >= ? ORDER BY x LIMIT ? OFFSET ?"
        assert cursor.adbc_prepare(statement).types == [pa.int64()] * 3
        for first, limit, offset in ((0, 2, 0), (0, 3, 1), (5, 1, 0), (5, None, 3), (0, 0, 0), (0, 2, None)):
            cursor.execute(statement, (first, limit, offset))
            start = first + (offset or 0)
            assert [x for x, in cursor.fetchall()] == list(range(start, 10))[:limit]
        # Several rows of values: one run for each, with its own limit.
        cursor.adbc_statement.set_sql_query("SELECT x FROM numbers ORDER BY x LIMIT ?")
        cursor.adbc_statement.bind(pa.record_batch({"n": pa.array([1, 3, None, 0], pa.int32())}))
        handle, _ = cursor.adbc_statement.execute_query()
        got = pa.RecordBatchReader._import_from_c(handle.address).read_all()["x"].to_pylist()
        assert got == [0, *range(3), *range(10)]
        cursor.executemany("INSERT INTO numbers SELECT 100 FROM numbers LIMIT ?", [(1,), (2,)])
        cursor.execute("SELECT count(*) FROM numbers WHERE x = 100")
        assert cursor.fetchone() == (3,)
        with pytest.raises(Exception, match=r"parameter \$1 after LIMIT must be a whole number from 0 on, not -1"):
            cursor.execute("SELECT x FROM numbers LIMIT ?", (-1,))


def test_wrong_values_are_errors(session):
    for values in (10, "ab", b"ab", {"k": 1}, {1}, iter([1])):
        with pytest.raises(TypeError, match=r"params must be a list or tuple .* params=\(10,\)"):
            session.sql("SELECT ? AS x", params=values)
    with pytest.raises(ValueError, match="number of parameters in the statement is 1, but the number of values for them is 2"):
        session.sql("SELECT ? AS x", params=[1, 2])
    with pytest.raises(ValueError, match=r"unbound SQL parameter \$1"):
        session.sql("SELECT ? AS x")
    with pytest.raises(TypeError, match="a parameter must be a value or a literal"):
        session.sql("SELECT ? AS x", params=[qe.col("k")])
    with pytest.raises(TypeError, match="literal must be int, float"):
        session.sql("SELECT ? AS x", params=[object()])
    for number in (2**64, -(2**63) - 1):
        with pytest.raises(OverflowError):
            session.sql("SELECT ? AS x", params=[number])
    with pytest.raises(ValueError, match="a script of 2 statements cannot have parameters"):
        session.execute("CREATE TABLE early (x INTEGER); INSERT INTO early VALUES (?)", params=[1])
    assert "early" not in session.tables()
    with pytest.raises(ValueError, match="view"):
        session.execute("CREATE VIEW v AS SELECT * FROM t WHERE k = ?", params=[1])


def test_the_functions_of_the_module_take_values_too():
    assert rows(qe.sql("SELECT ? + 1 AS x", params=[1]).collect()) == [{"x": 2}]
    assert rows(qe.execute("SELECT ? + 1 AS x", params=[2])) == [{"x": 3}]
