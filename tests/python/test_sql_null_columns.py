"""A column that is a bare NULL, as in SELECT NULL AS h, takes the type of what it meets, as the NULL itself does."""
import duckdb
import pyarrow as pa
import pytest

import quixote as qe

U = pa.table({"k": [1, 2], "s": ["x", "a"], "d": pa.array([19000, None], pa.date32()), "l": [[1], None]})


@pytest.fixture(scope="module")
def connections():
    with qe.Session() as session, duckdb.connect() as duck:
        session.register("u", U)
        duck.register("u", U)
        yield session, duck


def rows(connections, sql):
    session, duck = connections
    table = pa.table(session.sql(sql).collect())
    found = sorted(zip(*table.to_pydict().values()), key=repr)
    assert found == sorted(duck.execute(sql).fetchall(), key=repr)
    return table


SOURCES = ["(SELECT NULL AS h) q, u", "(SELECT k AS j, NULL AS h FROM u) q, u", "(SELECT h FROM (SELECT NULL AS h) p) q, u",
           "(SELECT k AS j, NULL AS h, count(*) AS n FROM u GROUP BY k) q, u", "(SELECT NULL AS h UNION ALL SELECT NULL) q, u",
           "u LEFT JOIN (SELECT 1 AS j, NULL AS h) q ON j = k"]


@pytest.mark.parametrize("source", SOURCES)
def test_comparisons(connections, source):
    for other in ("'x'", "u.s", "3", "1.5", "true", "DATE '2024-01-01'", "u.d", "u.l", "TIMESTAMP '2024-01-01'"):
        rows(connections, f"SELECT k, h = {other} AS a, {other} <> h AS b, h IS DISTINCT FROM {other} AS c FROM {source}")
        if other != "u.l":  # a join by lists is not supported
            rows(connections, f"SELECT k FROM {source} WHERE h = {other}")


@pytest.mark.parametrize("expression", [
    "h IN ('x', 'y')", "h NOT IN ('x')", "'x' IN (h, 'x')", "h BETWEEN 'a' AND 'b'", "coalesce(h, 'x')", "coalesce(h, u.d)", "nullif('x', h)",
    "greatest(h, 'x')", "CASE WHEN k = 1 THEN h ELSE 'x' END", "CASE h WHEN 'x' THEN 1 ELSE 2 END", "[h, 'x']", "h || 'x'", "length(h)",
    "h IN (SELECT s FROM u)", "h = ANY (SELECT s FROM u)", "(SELECT max(v.s) FROM u v WHERE v.s <> h)", "strftime(h, '%Y')", "bool_and(h) OVER ()",
])
def test_expressions(connections, expression):
    rows(connections, f"SELECT k, {expression} AS r FROM u, (SELECT NULL AS h) q")


@pytest.mark.parametrize("query", [
    "SELECT count(*) FROM (SELECT NULL AS h) q JOIN u ON q.h = u.s",
    "SELECT count(*) FROM u LEFT JOIN (SELECT NULL AS h) q ON q.h = u.s",
    "SELECT count(*) FROM u WHERE NOT EXISTS (SELECT 1 FROM (SELECT NULL AS h) q WHERE q.h = u.s)",
    "SELECT k, y FROM u, LATERAL (SELECT coalesce(h, u.s) AS y FROM (SELECT NULL AS h) q) l",
    "WITH c AS (SELECT NULL AS h) SELECT count(*) FROM c WHERE h = 'x' OR h IS NULL",
])
def test_places(connections, query):
    rows(connections, query)


# Where nothing else gives it a type, the column is an INTEGER, as it is in a result.
@pytest.mark.parametrize("expression, kind", [
    ("h", pa.int32()), ("max(h)", pa.int32()), ("sum(h)", pa.int64()), ("max(h) OVER ()", pa.int32()), ("sum(h) OVER ()", pa.decimal128(38, 0)),
    ("abs(h)", pa.int32()), ("CASE WHEN true THEN h END", pa.int32()),
])
def test_type_of_its_own(connections, expression, kind):
    table = pa.table(connections[0].sql(f"SELECT {expression} AS r FROM (SELECT NULL AS h) q").collect())
    assert table.schema.field("r").type == kind and table["r"].to_pylist() == [None]


def test_a_recursion_that_starts_with_a_null(connections):
    # Its rounds put values into the column. DuckDB cannot do this without a cast.
    query = ("WITH RECURSIVE r(n, p) AS (SELECT 1, NULL UNION ALL SELECT n + 1, coalesce(p, 'y') || 'x' FROM r WHERE n < 4) "
             "SELECT p, p = 'yx' AS e FROM r ORDER BY n")
    table = pa.table(connections[0].sql(query).collect())
    assert table.to_pydict() == {"p": [None, "yx", "yxx", "yxxx"], "e": [None, True, False, False]}
