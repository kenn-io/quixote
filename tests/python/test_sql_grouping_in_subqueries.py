"""What subqueries read of a query with grouping sets around them, and GROUPING() beside them, compared with DuckDB."""
import duckdb
import pyarrow as pa
import pytest

import quixote as qe

T = pa.table({"g": [1, 1, 2, None, 3], "h": ["a", "b", "b", "b", None], "v": [1, 2, 3, 4, 5]})
U = pa.table({"k": [0, 1, 5], "w": [2, 1, 0]})


@pytest.fixture(scope="module")
def connections():
    with qe.Session() as session, duckdb.connect() as duck:
        for connection in (session, duck):
            connection.register("t", T)
            connection.register("u", U)
        yield session, duck


def compare(connections, sql, in_order=False):
    session, duck = connections
    rows = list(zip(*pa.table(session.sql(sql).collect()).to_pydict().values()))
    expected = duck.execute(sql).fetchall()
    assert rows == expected if in_order else sorted(rows, key=repr) == sorted(expected, key=repr)
    assert rows  # Each query here has some.


GROUPS = ["GROUP BY ROLLUP (g, h)", "GROUP BY GROUPING SETS ((h), (g, h), (g), ())", "GROUP BY g, h"]
BESIDE = [
    "GROUPING(g) IN (SELECT 1)",
    "GROUPING(g, h) NOT IN (SELECT k FROM u)",
    "GROUPING(g) + GROUPING(h) IN (SELECT w FROM u)",
    "(GROUPING(h), g) IN (SELECT k, w FROM u)",
    "GROUPING() IN (SELECT k FROM u)",
    "GROUPING(g) IN (SELECT k FROM u WHERE w < sum(t.v) - 3)",
    "GROUPING(h) = ANY (SELECT w FROM u WHERE w <> 2)",
]
INSIDE = [
    "(SELECT GROUPING(g))",
    "(SELECT GROUPING(g, h) + 1)",
    "(SELECT max(k) FROM u WHERE k <= GROUPING(t.g, t.h))",
    "(SELECT count(*) FROM u WHERE GROUPING(h) = 1)",
    "(SELECT max(k + GROUPING(h)) FROM u WHERE k < 2)",
    "EXISTS (SELECT 1 FROM u WHERE u.k = GROUPING(h) AND u.w = 1)",
    "GROUPING(g) IN (SELECT k FROM u WHERE w > GROUPING(h))",
    "(SELECT (SELECT GROUPING(g)) + GROUPING(h))",
    "(SELECT sum(x) FROM (SELECT k + GROUPING(h) AS x FROM u) q)",
    "(SELECT count(*) FROM (SELECT k FROM u UNION SELECT GROUPING(g) + 7) q)",
    # The subquery has groups of its own, and the table there has a g too.
    "(SELECT GROUPING(t.g) FROM t AS s LIMIT 1)",
    "(SELECT max(GROUPING(s.g)) OVER () FROM t AS s GROUP BY ROLLUP (s.g) LIMIT 1)",
    "(SELECT GROUPING(t.g) FROM u GROUP BY k LIMIT 1)",
    "(SELECT GROUPING(t.h) + GROUPING(k) FROM u GROUP BY k LIMIT 1)",
    "(SELECT GROUPING(g) AS g)",
]


@pytest.mark.parametrize("groups", GROUPS)
@pytest.mark.parametrize("value", BESIDE + INSIDE)
def test_values(connections, groups, value):
    compare(connections, f"SELECT g, h, count(*) AS n, {value} AS x FROM t {groups}")


@pytest.mark.parametrize("condition", ["GROUPING(g) IN (SELECT 1)", "GROUPING(h) NOT IN (SELECT 1)", "EXISTS (SELECT 1 FROM u WHERE w = GROUPING(g, h))",
                                       "(SELECT GROUPING(g)) = 1 AND count(*) > 1"])
def test_having(connections, condition):
    compare(connections, f"SELECT g, h, sum(v) AS s FROM t GROUP BY CUBE (g, h) HAVING {condition}")


def test_other_clauses(connections):
    compare(connections, "SELECT g FROM t GROUP BY ROLLUP (g) ORDER BY GROUPING(g) IN (SELECT 1), g NULLS LAST", in_order=True)
    compare(connections, "SELECT g FROM t GROUP BY ROLLUP (g) ORDER BY (SELECT GROUPING(g)) DESC, g NULLS LAST", in_order=True)
    compare(connections, "SELECT g FROM t GROUP BY ROLLUP (g) QUALIFY row_number() OVER (ORDER BY g NULLS LAST) + GROUPING(g) IN (SELECT 1)")
    compare(connections, "SELECT DISTINCT ON (GROUPING(g) IN (SELECT 1)) GROUPING(g) AS x FROM t GROUP BY ROLLUP (g)")
    compare(connections, "SELECT g, sum((SELECT GROUPING(g))) OVER () AS x FROM t GROUP BY ROLLUP (g)")
    compare(connections, "SELECT g + 1 AS e, (SELECT GROUPING(g + 1)) AS x FROM t GROUP BY ROLLUP (g + 1)")


COMPUTED = ["ROLLUP (g, g % 2)", "CUBE (g % 2, g)", "GROUPING SETS ((g), (g, g % 2), (g % 2))", "ROLLUP (g, e)", "g, g % 2"]


@pytest.mark.parametrize("groups", COMPUTED)
@pytest.mark.parametrize("value,condition", [
    ("(SELECT t.g % 2)", "= 1"),
    ("(SELECT count(*) FROM u WHERE k >= g % 2)", "> 0"),
    ("EXISTS (SELECT 1 FROM u WHERE k = t.g % 2)", ""),
    ("(1 IN (SELECT k * (g % 2) FROM u))", ""),
    ("(SELECT sum(x) FROM (SELECT k AS x FROM u UNION ALL SELECT t.g % 2) q)", "> 6"),
    # An output column of the subquery has the name of the outer one. It means itself only in what comes after it.
    ("(SELECT t.g % 2 AS g)", "= 1"),
    ("(SELECT max(y) FROM (SELECT k AS g, g % 2 AS y FROM u) q)", "= 1"),
    ("(SELECT count(*) FROM (SELECT k AS g FROM u WHERE t.g % 2 = 1) q)", "> 0"),
    ("(SELECT max(k) AS g FROM u HAVING max(g % 2 + k) > 5)", "= 5"),
])
def test_a_computed_key_is_null_where_it_is_left_out(connections, groups, value, condition):
    """Its columns can be there all the same, if they are keys too."""
    compare(connections, f"SELECT g, g % 2 AS e, {value} AS x FROM t GROUP BY {groups}")
    compare(connections, f"SELECT g, g % 2 AS e FROM t GROUP BY {groups} HAVING {value} {condition}")


@pytest.mark.parametrize("groups", COMPUTED)
@pytest.mark.parametrize("value", ["(SELECT {} AS g)", "(SELECT max({} + k) AS g FROM u)", "(SELECT max(y) FROM (SELECT {} AS y, k AS g FROM u) q)"])
def test_a_name_that_only_the_outer_query_can_mean(connections, groups, value):
    """DuckDB refuses these without the name of the table. The subquery reads the outer column here, so it is the key."""
    session, duck = connections
    sql = f"SELECT g, g % 2 AS e, {value} AS x FROM t GROUP BY {groups}"
    rows = pa.table(session.sql(sql.format("g % 2")).collect()).to_pylist()
    expected = duck.execute(sql.replace(" AS g", " AS other").format("t.g % 2")).fetchall()
    assert sorted((tuple(row.values()) for row in rows), key=repr) == sorted(expected, key=repr)


@pytest.mark.parametrize("now", ["current_date", "CURRENT_TIMESTAMP", "today()"])
@pytest.mark.parametrize("value", ["(SELECT t.d < {})", "EXISTS (SELECT 1 FROM u WHERE t.d < {})", "(SELECT count(*) FROM u WHERE (d < {}) IS NULL)"])
def test_the_time_in_a_computed_key(connections, now, value):
    days = "(SELECT DATE '2020-01-01' + CAST(v AS INTEGER) AS d FROM t)"
    compare(connections, f"SELECT d, {value.format(now)} AS x FROM {days} AS t GROUP BY ROLLUP (d, d < {now})")


def test_a_column_with_the_name_of_a_time(connections):
    source = '(SELECT g, v AS "current_date" FROM t)'
    key = '(g + "current_date")'
    compare(connections, f'SELECT g, (SELECT {key}) AS x FROM {source} AS t GROUP BY ROLLUP (g, "current_date", {key})')
    compare(connections, f'SELECT g, (SELECT max({key}) FROM (SELECT 5 AS "current_date") q) AS x FROM {source} AS t GROUP BY g')


@pytest.mark.parametrize("source", [
    "(SELECT u.* FROM u WHERE k >= t.g)", "(SELECT * EXCLUDE (w) FROM u WHERE k >= t.g)", "(WITH c AS (SELECT * FROM u) SELECT * FROM c WHERE k >= t.g)",
    "(SELECT k FROM u WHERE k >= t.g UNION BY NAME SELECT k FROM u)",
])
def test_an_unclear_name_is_refused(connections, source):
    """The columns of the source are not known in time, and one of them could be the name in the key."""
    session, _ = connections
    sql = f"SELECT g, (SELECT count(*) FROM {source} AS q WHERE g % 2 = 1) AS x FROM t GROUP BY "
    with pytest.raises(NotImplementedError, match="group key"):
        session.sql(sql + "ROLLUP (g, g % 2)").collect()
    compare(connections, sql + "g, g % 2")
    compare(connections, sql + "ROLLUP (g)")
    compare(connections, f"SELECT g, (SELECT count(*) FROM {source} AS q WHERE e = 1) AS x FROM (SELECT g, g % 2 AS e FROM t) AS t GROUP BY ROLLUP (g, e)")


@pytest.mark.parametrize("sql", [
    "SELECT v, (SELECT GROUPING(v)) AS x FROM t",
    "SELECT g, (SELECT GROUPING(v)) AS x FROM t GROUP BY ROLLUP (g)",
    "SELECT g, (SELECT GROUPING()) AS x FROM t GROUP BY ROLLUP (g)",
    "SELECT g, (SELECT GROUPING(k) FROM u) AS x FROM t GROUP BY ROLLUP (g)",
    "SELECT g, (SELECT GROUPING(t.v) FROM u GROUP BY k LIMIT 1) AS x FROM t GROUP BY ROLLUP (g)",
    "SELECT g FROM t WHERE (SELECT GROUPING(g)) = 1 GROUP BY ROLLUP (g)",
])
def test_what_both_refuse(connections, sql):
    session, duck = connections
    with pytest.raises(duckdb.Error):
        duck.execute(sql)
    with pytest.raises((ValueError, NotImplementedError), match="GROUPING"):
        session.sql(sql).collect()
