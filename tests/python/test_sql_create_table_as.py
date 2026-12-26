# SPDX-License-Identifier: MIT
"""The columns of CREATE TABLE ... AS SELECT take nulls, whatever they are made from."""

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture(params=[1, 4])
def session(request):
    with make_runtime(cpu_threads=request.param, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.execute("CREATE TABLE strict (k INTEGER NOT NULL, s VARCHAR NOT NULL, v INTEGER)")
        opened.execute("INSERT INTO strict VALUES (3, 'c', NULL), (1, 'a', 10), (2, 'b', 20)")
        yield opened


def rows(session, query):
    return [tuple(row.values()) for row in pa.table(session.sql(query).collect()).to_pylist()]


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 1 AS k, 'x' AS s, true AS v",
        "SELECT * FROM strict",
        "SELECT * FROM strict WHERE k > 1",
        "SELECT k + 1 AS k, s, v FROM strict ORDER BY k LIMIT 2",
        "SELECT s, count(*) AS c, count(v) AS n FROM strict GROUP BY s",
        "SELECT count(*) AS k, coalesce(max(s), '') AS s, 1 AS v FROM strict",
        "SELECT DISTINCT k, s, k AS v FROM strict",
        "SELECT a.k, b.s, row_number() OVER (ORDER BY a.k) AS v FROM strict a JOIN strict b USING (k)",
        "SELECT k, s, k AS v FROM strict UNION ALL SELECT 9, 'z', 9",
        "SELECT * FROM (VALUES (1, 'x', 2), (2, 'y', 3)) AS v(k, s, v)",
        "SELECT * FROM strict WHERE false",
    ],
)
@pytest.mark.parametrize("create", ["CREATE TABLE", "CREATE TEMP TABLE"])
def test_a_null_can_follow(session, create, query):
    session.execute(f"{create} made AS {query}")
    before = rows(session, "SELECT * FROM made")
    assert sorted(before, key=repr) == sorted(rows(session, query), key=repr)
    assert {row["null"] for row in pa.table(session.sql("DESCRIBE made").collect()).to_pylist()} == {"YES"}
    session.execute("INSERT INTO made VALUES (NULL, NULL, NULL)")
    assert rows(session, "SELECT * FROM made") == before + [(None, None, None)]


def test_a_replaced_table_takes_null(session):
    session.execute("CREATE TABLE made (x INTEGER NOT NULL)")
    session.execute("CREATE OR REPLACE TABLE made AS SELECT k AS x FROM strict WHERE k = 1")
    session.execute("INSERT INTO made VALUES (NULL)")
    assert rows(session, "SELECT * FROM made") == [(1,), (None,)]


def test_a_registered_table_keeps_its_schema(session):
    schema = pa.schema([pa.field("x", pa.int64(), nullable=False)])
    session.register("host", pa.table({"x": [1]}, schema=schema))
    assert not session.sql("SELECT * FROM host").schema.fields[0].nullable


def test_an_update_can_write_null(session):
    session.execute("CREATE TABLE made AS SELECT k, s FROM strict")
    session.execute("UPDATE made SET k = NULL WHERE k = 2")
    assert rows(session, "SELECT s FROM made WHERE k IS NULL") == [("b",)]


def test_a_declared_column_still_refuses_null(session):
    session.execute("CREATE TABLE made AS SELECT * FROM strict")
    with pytest.raises(ValueError, match="non-nullable field contains nulls"):
        session.execute("INSERT INTO strict VALUES (NULL, 'd', 1)")
    assert [f.nullable for f in session.sql("SELECT * FROM strict").schema.fields] == [False, False, True]


@pytest.mark.parametrize(
    ("query", "rows", "expected"),
    [
        ("SELECT struct_pack(x := 1) AS v", "SELECT struct_pack(x := NULL)", [{"x": 1}, {"x": None}]),
        ("SELECT struct_pack(p := struct_pack(x := 1)) AS v", "SELECT struct_pack(p := struct_pack(x := NULL))",
         [{"p": {"x": 1}}, {"p": {"x": None}}]),
        ("SELECT list(1) AS v", "SELECT list(CAST(NULL AS BIGINT))", [[1], [None]]),
    ],
)  # fmt: skip
def test_parts_of_a_value_can_be_null(session, query, rows, expected):
    session.execute(f"CREATE OR REPLACE TABLE parts AS {query}")
    session.execute(f"INSERT INTO parts {rows}")
    result = pa.table(session.sql("SELECT v FROM parts").collect())
    assert result["v"].to_pylist() == expected
    kind = result.schema.field("v").type
    assert (kind.field(0) if pa.types.is_struct(kind) else kind.value_field).nullable


@pytest.mark.parametrize("what", ["TABLE {} t AS SELECT 2 AS a", "TABLE {} t (a INT)", "VIEW {} t AS SELECT 2 AS a", "TEMP TABLE {} t AS SELECT 2 AS a"])
def test_replacing_and_keeping_an_old_table_exclude_each_other(session, what):
    # DuckDB refuses this too.
    session.execute("CREATE TABLE t AS SELECT 1 AS a")
    with pytest.raises(ValueError, match="either OR REPLACE or IF NOT EXISTS"):
        session.execute("CREATE OR REPLACE " + what.format("IF NOT EXISTS"))
    assert pa.table(session.sql("SELECT * FROM t").collect()).to_pydict() == {"a": [1]}
    session.execute("CREATE TABLE IF NOT EXISTS t AS SELECT 2 AS a")
    assert pa.table(session.sql("SELECT * FROM t").collect()).to_pydict() == {"a": [1]}
