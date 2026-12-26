"""Subqueries that read an aggregate or a computed group key of the query around them, compared with DuckDB."""
import duckdb
import pyarrow as pa
import pytest

import quixote as qe

T = pa.table({"id": range(1, 11), "g": [1, 1, 2, 2, 2, None, 3, 3, None, 4], "h": ["a", "b", "a", "a", None, "b", "b", "b", "a", "c"],
              "v": [5, 7, 1, None, 9, 4, None, None, 12, 3]})
U = pa.table({"g": [0, 1, 1, 2, 2, None, 3, 5], "h": ["a", "a", "b", "b", None, "a", "c", "b"], "v": [3, 12, 5, 7, 10, 4, 16, 0]})


@pytest.fixture(scope="module")
def connections():
    with qe.Session() as session, duckdb.connect() as duck:
        for connection in (session, duck):
            for name, table in (("t", T), ("u", U), ("none", T.slice(0, 0))):
                connection.register(name, table)
        yield session, duck


def compare(connections, sql):
    session, duck = connections
    rows = pa.table(session.sql(sql).collect())
    assert sorted(zip(*rows.to_pydict().values()), key=repr) == sorted(duck.execute(sql).fetchall(), key=repr)


CONDITIONS = [
    "EXISTS (SELECT 1 FROM u WHERE u.v > sum(t.v))",
    "EXISTS (SELECT 1 FROM u WHERE u.g = count(t.v) AND u.v > 4)",
    "NOT EXISTS (SELECT 1 FROM u WHERE u.v = max(t.v) + 5)",
    "sum(t.v) IN (SELECT u.v FROM u WHERE u.g <= count(t.id))",
    "count(*) NOT IN (SELECT u.g FROM u WHERE u.v < min(t.v) AND u.g IS NOT NULL)",
    "count(*) < (SELECT count(*) FROM u WHERE u.v > avg(t.v))",
    "count(*) >= ALL (SELECT u.g FROM u WHERE u.v <= max(t.v))",
    # Both queries have an aggregate, or one aggregate has columns of both.
    "(SELECT max(u.v) FROM u WHERE u.v < sum(t.v)) > 5",
    "(SELECT sum(u.v + min(t.v)) FROM u) > 60",
    "EXISTS (SELECT u.h FROM u GROUP BY u.h HAVING count(*) > count(DISTINCT t.h))",
    "(SELECT max(u.v) FROM u WHERE u.v <> 3 HAVING count(*) > max(t.v)) IS NULL",
    # In a derived table and in a part of a set operation.
    "(SELECT count(*) FROM (SELECT u.v FROM u WHERE u.v > sum(t.v)) q) > 1",
    "(SELECT max(y) FROM (SELECT u.v AS y FROM u WHERE u.v < sum(t.v) UNION ALL SELECT count(t.v)) q) > 4",
    "count(*) IN (SELECT u.g FROM u UNION SELECT max(t.v) - 6)",
    "(SELECT count(*) FROM (SELECT u.v FROM u WHERE u.h = min(t.h) AND u.v > sum(t.v)) q) = 0",
    "count(*) < (SELECT max(n) FROM (SELECT u.h, count(*) AS n FROM u WHERE u.h = min(t.h) AND u.v <= sum(t.v) GROUP BY u.h) q)",
    # Names without a table: those of the subquery come first, also in its aggregates.
    "EXISTS (SELECT 1 FROM u WHERE v > 6 GROUP BY g HAVING sum(v) > sum(id))",
    "(SELECT sum(v) FROM u) > sum(t.v)",
    "sum(t.v) FILTER (WHERE t.h = 'a') = (SELECT min(u.v) FROM u WHERE u.v >= sum(t.v) FILTER (WHERE t.h = 'a'))",
]


@pytest.mark.parametrize("condition", CONDITIONS)
def test_aggregates(connections, condition):
    for keys in ("t.h", "t.g, t.h", "t.g % 2", "ROLLUP (t.h)"):
        compare(connections, f"SELECT count(*) AS n, sum(t.v) AS s, min(t.h) AS h FROM t GROUP BY {keys} HAVING {condition}")
        compare(connections, f"SELECT count(*) AS n, sum(t.v) AS s, {condition} AS c FROM t GROUP BY {keys}")
    compare(connections, f"SELECT count(*) AS n FROM t HAVING {condition}")
    compare(connections, f"SELECT count(*) AS n FROM none AS t HAVING {condition}")


@pytest.mark.parametrize("key, condition", [
    ("t.g % 2", "EXISTS (SELECT 1 FROM u WHERE u.g = t.g % 2)"),
    ("t.g % 2", "EXISTS (SELECT 1 FROM u WHERE u.g > t.g % 2 AND u.v > sum(t.v))"),
    ("t.g % 2", "(SELECT max(u.v) FROM u WHERE u.g = g % 2) > 4"),
    ("upper(t.h)", "'A' IN (SELECT upper(u.h) FROM u WHERE upper(u.h) = upper(t.h))"),
    ("t.g + 1, t.h", "(SELECT count(*) FROM (SELECT u.v FROM u WHERE u.g = t.g + 1 AND u.h = t.h) q) = 0"),
    ("CASE WHEN t.v > 4 THEN 1 ELSE 0 END", "(SELECT sum(u.v) FROM u WHERE u.g > CASE WHEN t.v > 4 THEN 1 ELSE 0 END) > 40"),
    ("ROLLUP (t.g % 2, t.h)", "(SELECT count(*) FROM u WHERE u.g = t.g % 2 OR u.h = t.h) < 4"),
])
def test_computed_keys(connections, key, condition):
    compare(connections, f"SELECT count(*) AS n, sum(t.v) AS s FROM t GROUP BY {key} HAVING {condition}")
    compare(connections, f"SELECT count(*) AS n, sum(t.v) AS s, {condition} AS c FROM t GROUP BY {key}")


@pytest.mark.parametrize("query", [
    # The aggregate makes a group of all rows.
    "SELECT (SELECT count(*) FROM u WHERE u.v > sum(t.v) / 10) AS c FROM t",
    "SELECT (SELECT sum(t.v)) AS s FROM t",
    "SELECT (SELECT sum(t.v) FROM u WHERE u.v = 12) AS s, max(t.v) AS m FROM t",
    "SELECT EXISTS (SELECT 1 FROM u WHERE u.v = count(t.v)) AS e FROM none AS t",
    "SELECT t.h FROM t GROUP BY t.h ORDER BY (SELECT count(*) FROM u WHERE u.v > sum(t.v)), t.h",
    "SELECT t.g % 2 AS k, (SELECT max(u.v) FROM u WHERE u.g = t.g % 2) AS m FROM t GROUP BY 1",
    "SELECT t.h, rank() OVER (ORDER BY sum(t.v)) AS r FROM t GROUP BY t.h QUALIFY r <= (SELECT count(*) FROM u WHERE u.v < sum(t.v))",
    # A grouped subquery is the outer query of the one inside it.
    "SELECT x.id FROM t x WHERE EXISTS (SELECT t.g FROM t WHERE t.h = x.h GROUP BY t.g HAVING EXISTS (SELECT 1 FROM u WHERE u.v = sum(t.v)))",
    "SELECT q.sum FROM (SELECT (SELECT sum(t.v)) AS sum FROM t GROUP BY t.h) q",
    # A derived table that reads a key and an aggregate.
    "SELECT t.g FROM t GROUP BY t.g HAVING min(t.v) <= (SELECT sum(x) FROM (SELECT u.v AS x FROM u WHERE u.g = t.g AND u.v < sum(t.v) UNION ALL SELECT 1) q)",
    "SELECT t.h FROM t GROUP BY t.h HAVING max(t.v) > (SELECT max(n) FROM (SELECT u.g, count(*) AS n FROM u WHERE u.h = t.h AND u.v <= sum(t.v) GROUP BY u.g) q)",
])
def test_places(connections, query):
    compare(connections, query)


def test_names_of_columns(connections):
    query = "SELECT (SELECT max(\"sum(t.v)\") FROM (SELECT sum(t.v) FROM u) q) AS m FROM t"
    compare(connections, query)


@pytest.mark.parametrize("query, kind, message", [
    ("SELECT t.h FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.v > sum(t.v))", NotImplementedError, "belongs to the outer query"),
    ("SELECT t.h FROM t, LATERAL (SELECT sum(t.v) AS s FROM u) l", NotImplementedError, "belongs to the outer query"),
    ("SELECT t.h FROM t GROUP BY t.h HAVING EXISTS (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM u w WHERE w.v = u.v AND w.v > sum(t.v)))",
     NotImplementedError, "belongs to the outer query|more than one query"),
    ("SELECT t.h FROM t GROUP BY t.h HAVING EXISTS (SELECT 1 FROM u WHERE u.v = t.v)", ValueError, "must appear in the GROUP BY clause"),
    ("SELECT t.id, (SELECT count(*) FROM u WHERE u.v > sum(t.v)) FROM t", ValueError, "must appear in the GROUP BY clause"),
    ("SELECT t.h FROM t GROUP BY t.h HAVING EXISTS (SELECT 1 FROM u WHERE sum(u.v) > 3)", ValueError, "'sum' is not allowed here"),
])
def test_what_is_refused(connections, query, kind, message):
    with pytest.raises(kind, match=message):
        connections[0].sql(query)
