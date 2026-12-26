"""Subqueries that read a query more than one step further out, compared with DuckDB."""
import duckdb
import pyarrow as pa
import pytest

import quixote as qe

T = pa.table({"id": range(1, 9), "g": [1, 2, 2, 3, None, 5, 1, None], "v": [10, 25, 7, None, 40, 3, 10, 0]})
U = pa.table({"g": [1, 1, 2, 2, 2, 4, None, 5], "v": [5, 15, 15, 30, None, 1, 8, 3], "h": ["a", "b", "b", "b", "c", None, "a", "a"]})
W = pa.table({"g": [1, 2, 2, 3, 5, None], "v": [4, 20, 12, 30, 2, 9], "x": [1, 2, 3, 4, 5, 6]})


@pytest.fixture(scope="module")
def connections():
    with qe.Session() as session, duckdb.connect() as duck:
        for connection in (session, duck):
            for name, table in (("t", T), ("u", U), ("w", W)):
                connection.register(name, table)
        yield session, duck


def compare(connections, sql):
    session, duck = connections
    rows = pa.table(session.sql(sql).collect())
    assert sorted(zip(*rows.to_pydict().values()), key=repr) == sorted(duck.execute(sql).fetchall(), key=repr)


# Conditions of a subquery over u, with one inside that reads t.
INNER = [
    "EXISTS (SELECT 1 FROM w WHERE w.v < t.v)",
    "EXISTS (SELECT 1 FROM w WHERE w.g = u.g AND w.v < t.v)",
    "NOT EXISTS (SELECT 1 FROM w WHERE w.g = t.g AND w.v > u.v)",
    "u.v > (SELECT min(w.v) FROM w WHERE w.g = t.g)",
    "u.v > (SELECT min(w.v + t.id) FROM w WHERE w.g = u.g)",
    "u.v IN (SELECT w.v + t.id FROM w)",
    "u.v NOT IN (SELECT w.v FROM w WHERE w.v > t.v)",
    "t.v > ALL (SELECT w.v FROM w WHERE w.g = u.g)",
    "(SELECT t.v) > u.v",
    "(SELECT count(*) FROM (SELECT w.x FROM w WHERE w.v < t.v UNION ALL SELECT u.v) q) > 2",
    "(SELECT w.v FROM w WHERE w.g >= t.g ORDER BY w.v, w.x LIMIT 1) < u.v",
    # Three steps out.
    "EXISTS (SELECT 1 FROM w WHERE w.g = u.g AND w.v > (SELECT min(z.v) FROM w z WHERE z.g = t.g AND z.x <= w.x))",
    "EXISTS (SELECT 1 FROM w WHERE EXISTS (SELECT 1 FROM w z WHERE z.v < t.v AND z.g = u.g))",
    # Names without a table: the nearest query that has one.
    "EXISTS (SELECT 1 FROM w WHERE x < id)",
    "EXISTS (SELECT 1 FROM w WHERE x < id AND h = 'b')",
]


@pytest.mark.parametrize("inner", INNER)
def test_conditions(connections, inner):
    for more in ("", " AND u.g = t.g", " AND u.v <> t.v"):
        compare(connections, f"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE {inner}{more})")
        compare(connections, f"SELECT id, (SELECT count(*) FROM u WHERE {inner}{more}) AS c FROM t")
        compare(connections, f"SELECT id FROM t WHERE v NOT IN (SELECT u.v FROM u WHERE u.v IS NOT NULL AND {inner}{more})")
    compare(connections, f"SELECT id, l.n FROM t, LATERAL (SELECT count(*) AS n FROM u WHERE {inner}) l")
    compare(connections, f"SELECT id, (SELECT sum(y) FROM (SELECT u.v AS y FROM u WHERE {inner}) q) AS s FROM t")


@pytest.mark.parametrize("query", [
    "SELECT id, (SELECT count(*) + (SELECT t.g) FROM u WHERE u.g < t.g) AS c FROM t",
    "SELECT id, (SELECT max((SELECT u.v + t.id)) FROM u) AS c FROM t",
    "SELECT id, (SELECT max(u.v) FROM u GROUP BY u.g HAVING count(*) > (SELECT count(*) FROM w WHERE w.v < t.v AND w.g = u.g) ORDER BY 1 NULLS LAST LIMIT 1) AS c FROM t",
    "SELECT id, (SELECT u.v FROM u ORDER BY (SELECT count(*) FROM w WHERE w.v < t.v + u.v), u.v NULLS LAST LIMIT 1) AS c FROM t",
    "SELECT id, (SELECT count(*) FROM u WHERE u.g IN (SELECT w.g FROM w WHERE w.v > v)) AS c FROM t",
    "SELECT id, (SELECT u.v FROM u WHERE u.g = t.g AND EXISTS (SELECT 1 FROM w WHERE w.v < t.v) ORDER BY u.v DESC NULLS LAST LIMIT 1) AS c FROM t",
    "SELECT id, EXISTS (SELECT 1 FROM u WHERE (SELECT max(w.v) FROM w WHERE w.v < t.v) > u.v UNION ALL SELECT 1 WHERE t.v = 3) AS e FROM t",
    # Both an aggregate and a group key, which is still a column after the grouping.
    "SELECT g, (SELECT max(u.v) FROM u WHERE EXISTS (SELECT 1 FROM w WHERE w.g = t.g AND w.v > max(t.g))) AS m FROM t GROUP BY g",
    "SELECT g FROM t GROUP BY g HAVING EXISTS (SELECT 1 FROM u WHERE u.v > 9 OR EXISTS (SELECT 1 FROM w WHERE w.v < min(t.v) UNION ALL SELECT 1 WHERE max(t.g) < t.g + count(t.v)))",
    "SELECT g, (SELECT max(n) FROM (SELECT u.g, count(*) AS n FROM u WHERE t.g < (SELECT sum(w.v) + max(t.g) FROM w WHERE w.g = t.g) GROUP BY u.g) q) AS m FROM t GROUP BY g",
    # The group key is in the FILTER of the aggregate.
    "SELECT g FROM t GROUP BY g HAVING EXISTS (SELECT 1 FROM u WHERE u.v > ANY (SELECT w.v FROM w WHERE w.g <= t.g AND w.v > min(t.v) FILTER (WHERE t.g > 1)))",
    # In a derived table and beside one. The names of its columns have to come from its text.
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM (SELECT u.g, u.v AS x FROM u WHERE u.v > (SELECT min(w.v) FROM w WHERE w.g = t.g)) q WHERE q.x < t.v AND x > 5)",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM (SELECT u.g, u.v + t.id AS x FROM u) q WHERE EXISTS (SELECT 1 FROM w WHERE w.v < t.v AND w.g = q.g AND x > w.x))",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM (SELECT * FROM u WHERE u.v < t.v UNION ALL SELECT 1, t.id, 'x') q(a, b, c) WHERE EXISTS (SELECT 1 FROM w WHERE w.v < t.v AND w.x > b))",
    "SELECT id, l.s FROM t, LATERAL (SELECT u.v AS s FROM u WHERE u.g IN (SELECT w.g FROM w WHERE w.v < t.v)) l",
    "SELECT id FROM t WHERE t.g <= (SELECT sum(u.v) FROM u WHERE u.v > ALL (SELECT q.z FROM (SELECT t.v + w.x AS z, w.g FROM w) q WHERE q.g = t.g AND z > 2))",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM (SELECT * FROM w WHERE w.v < t.v UNION ALL SELECT 1, t.id, 2) q(a, b, c) WHERE q.a = u.g AND b <= t.v))",
    # With the elements of a list.
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM unnest([t.v, t.id]) AS l(y) WHERE EXISTS (SELECT 1 FROM w WHERE w.v = l.y AND w.x < t.id))",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM unnest([t.v, t.id]) AS v WHERE EXISTS (SELECT 1 FROM w WHERE w.v = v AND w.x < id))",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM unnest([t.v, u.v]) AS l(y) WHERE y > 9 AND y < t.id + u.v))",
    "SELECT id, (SELECT max((SELECT sum(y) FROM w, unnest([t.v, u.v]) AS l(y) WHERE w.g = t.g)) FROM u) AS s FROM t",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM (SELECT y FROM unnest([t.v, u.v]) AS l(y)) q WHERE y > 9))",
    # In ON.
    "SELECT t.id, u.v FROM t JOIN u ON t.g = u.g AND EXISTS (SELECT 1 FROM (SELECT w.g FROM w WHERE EXISTS (SELECT 1 FROM u z WHERE z.v < t.v AND z.g = w.g)) q WHERE q.g <= u.g)",
    "SELECT t.id, u.v FROM t JOIN u ON t.g = u.g AND t.v IN (SELECT w.v FROM w WHERE w.v > 9 UNION SELECT (SELECT max(z.v) FROM u z WHERE z.v <= t.v))",
    # The last v is that of u: a column in a SELECT list is no alias.
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE t.v IN (SELECT t.v FROM (SELECT w.g FROM w) q WHERE q.g < v))",
    # Two subqueries beside each other, and an aggregate or a computed key of the outer query.
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM w WHERE w.v < t.v)) AND (SELECT count(*) FROM u WHERE u.v > (SELECT min(w.v) FROM w WHERE w.g = t.g)) > 1",
    "SELECT g, sum(v) AS s FROM t GROUP BY g HAVING EXISTS (SELECT 1 FROM u WHERE u.v < (SELECT max(w.v) FROM w WHERE w.v < sum(t.v)))",
    "SELECT g % 2 AS k, count(*) AS n FROM t GROUP BY g % 2 HAVING EXISTS (SELECT 1 FROM u WHERE u.v > (SELECT min(w.v) FROM w WHERE w.g = t.g % 2))",
])
def test_places(connections, query):
    compare(connections, query)


def test_deep_nesting(connections):
    # Each level reads all queries around it. Planning again at each of them would double the work with each level.
    def level(n):
        inner = f" AND EXISTS ({level(n + 1)})" if n < 9 else ""
        reads = " AND ".join(f"u{n}.v >= u{i}.v - {n + i}" for i in range(n))
        return f"SELECT 1 FROM u u{n} WHERE u{n}.v >= t.v - 9 AND u{n}.g = t.g" + (f" AND {reads}" if reads else "") + inner
    compare(connections, f"SELECT id FROM t WHERE EXISTS ({level(0)})")
