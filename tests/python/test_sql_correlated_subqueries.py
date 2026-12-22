"""Correlated subqueries that an equality join on the outer columns cannot answer, and LATERAL."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

TABLES = {
    # Two rows share k and v, so an outer row must keep its own copy of the answer.
    "t": pa.table({
        "id": pa.array([1, 2, 3, 4, 5, 6, 7], pa.int64()),
        "k": pa.array([1, 1, 2, 2, 3, None, 1], pa.int64()),
        "v": pa.array([10, 20, 30, None, 50, 60, 10], pa.int64()),
        "s": ["a", "b", None, "d", "e", "", "a"],
    }),
    "u": pa.table({
        "k": pa.array([1, 2, 2, 5, None, 2], pa.int64()),
        "w": pa.array([15, 200, 40, 500, 7, None], pa.int64()),
        "n": ["x", "y", "z", "w", "v", "y"],
    }),
    "e": pa.table({"k": pa.array([], pa.int64()), "w": pa.array([], pa.int64())}),
    "x": pa.table({"k": pa.array([1, 2, 3], pa.int64()), "m": pa.array([12, 45, 1], pa.int64())}),
}
TABLES["t0"] = TABLES["t"].slice(0, 0)


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        for name, table in TABLES.items():
            s.register(name, table)
        yield s


@pytest.fixture(scope="module")
def db():
    import duckdb

    with duckdb.connect(config={"threads": 1}) as con:
        for name, table in TABLES.items():
            con.register(name, table)
        yield con


def compare(session, db, sql):
    got = pa.table(session.sql(sql).collect())
    want = db.sql(sql).to_arrow_table()
    assert got.column_names == want.column_names

    def rows(table):
        return sorted((tuple(row.values()) for row in table.to_pylist()), key=repr)

    assert rows(got) == rows(want)


@pytest.mark.parametrize("sql", [
    # A condition that is not an equality, alone and beside one.
    "SELECT id, (SELECT sum(w) FROM u WHERE u.k < t.k) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM u WHERE u.k > t.k) AS a FROM t",
    "SELECT id, (SELECT count(w) FROM u WHERE u.k = t.k AND u.w > t.v) AS a FROM t",
    "SELECT id FROM t WHERE v < (SELECT sum(w) FROM u WHERE u.k < t.k)",
    "SELECT id FROM t WHERE (SELECT count(*) FROM u WHERE u.k <> t.k) = 0",
    "SELECT id, (SELECT count(*) FROM u WHERE u.k IS NOT DISTINCT FROM t.k) AS a FROM t",
    "SELECT id, (SELECT max(w) FROM u WHERE u.k = t.k OR u.w > t.v * 10) AS a FROM t",
    "SELECT id, (SELECT coalesce(sum(w), -1) + count(*) FROM u WHERE u.k > t.k + 1) AS a FROM t",
    # Outer columns in the aggregate, in its FILTER and beside it.
    "SELECT id, (SELECT sum(u.w * t.v) FROM u WHERE u.k = t.k) AS a FROM t",
    "SELECT id, (SELECT count(u.w + t.v) FROM u WHERE u.k = t.k) AS a FROM t",
    "SELECT id, (SELECT count(*) FILTER (WHERE u.w > t.v) FROM u) AS a FROM t",
    "SELECT id, (SELECT max(w) FILTER (WHERE u.w > t.v) FROM u WHERE u.k = t.k) AS a FROM t",
    "SELECT id, (SELECT sum(w) + t.v FROM u WHERE u.k < t.k) AS a FROM t",
    "SELECT id, (SELECT count(DISTINCT u.n) FROM u WHERE u.k <= t.k) AS a FROM t",
    # HAVING can remove the only row, which leaves NULL and not 0.
    "SELECT id, (SELECT count(*) FROM u WHERE u.k <= t.k HAVING count(*) > 1) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM u WHERE u.k <= t.k HAVING sum(w) > t.v) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM u WHERE u.k = t.k HAVING sum(u.w + t.v) > 100) AS a FROM t",
    "SELECT id FROM t WHERE k NOT IN (SELECT count(*) FROM u WHERE u.k = t.k HAVING false)",
    # One row of several.
    "SELECT id, (SELECT w FROM u WHERE u.k = t.k ORDER BY w LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT w FROM u WHERE u.k = t.k ORDER BY w DESC NULLS FIRST LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT w FROM u WHERE u.k = t.k ORDER BY w DESC LIMIT 1 OFFSET 1) AS a FROM t",
    "SELECT id, (SELECT n FROM u WHERE u.k <= t.k ORDER BY abs(w - t.v), n LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT w AS z FROM u WHERE u.k = t.k ORDER BY z LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT w FROM u WHERE u.k = t.k ORDER BY 1 LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT w FROM u WHERE u.k = t.k LIMIT 0) AS a FROM t",
    "SELECT id, (SELECT DISTINCT n FROM u WHERE u.k = t.k ORDER BY n DESC LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT DISTINCT ON (n) w FROM u WHERE u.k = t.k AND n = 'y' ORDER BY n, w) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM u WHERE u.k = t.k LIMIT 1) AS a FROM t",
    # Grouped and window queries inside.
    "SELECT id, (SELECT count(*) FROM u WHERE u.k = t.k GROUP BY u.n ORDER BY 1 DESC LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT sum(w) + t.v FROM u WHERE u.k = t.k GROUP BY u.k) AS a FROM t",
    "SELECT id, (SELECT n FROM u WHERE u.k = t.k GROUP BY ALL ORDER BY sum(w) DESC LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT sum(w) OVER () FROM u WHERE u.k = t.k LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT row_number() OVER (ORDER BY w DESC) FROM u WHERE u.k = t.k ORDER BY w LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT row_number() OVER (ORDER BY w - t.v) FROM u WHERE u.k = t.k ORDER BY w LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT row_number() OVER o FROM u WHERE u.k = t.k WINDOW o AS (ORDER BY w) ORDER BY w LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT w FROM u WHERE u.k = t.k QUALIFY row_number() OVER (ORDER BY w DESC) = 1) AS a FROM t",
    "SELECT id FROM t WHERE EXISTS (SELECT n FROM u WHERE u.k = t.k GROUP BY ALL)",
    "SELECT id FROM t WHERE v + 5 IN (SELECT w FROM u WHERE u.k = t.k GROUP BY ALL)",
    "SELECT id FROM t WHERE EXISTS (SELECT DISTINCT ON (u.n) 1 FROM u WHERE u.k = t.k)",
    "SELECT id FROM t WHERE v NOT IN (SELECT DISTINCT ON (u.n) u.w FROM u WHERE u.k = t.k ORDER BY u.n, u.w)",
    "SELECT id FROM t WHERE v + 10 = ANY (SELECT DISTINCT ON (u.n) u.w FROM u WHERE u.k >= t.k ORDER BY u.n, u.w)",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k QUALIFY row_number() OVER (ORDER BY u.w) = 2)",
    "SELECT id FROM t WHERE v < ANY (SELECT w FROM u WHERE u.k = t.k QUALIFY row_number() OVER (ORDER BY u.w) > 1)",
    "SELECT id FROM t WHERE EXISTS (SELECT row_number() OVER o FROM u WHERE u.k = t.k WINDOW o AS (ORDER BY u.w))",
    "SELECT id FROM t WHERE k IN (SELECT u.k FROM u WHERE u.k = t.k WINDOW o AS (ORDER BY u.w))",
    # An alias of the subquery that is also a column of the outer query: GROUP BY, ORDER BY and
    # DISTINCT ON mean the alias, and QUALIFY means the outer column.
    "SELECT id, (SELECT w % 7 AS v FROM u WHERE u.k = t.k GROUP BY v ORDER BY v LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT DISTINCT ON (v) t.v AS v FROM x) AS a FROM t",
    "SELECT id, (SELECT row_number() OVER () AS k QUALIFY k = 1) AS a FROM t",
    # No aggregate, and no table.
    "SELECT id, (SELECT w + t.v FROM u WHERE u.k = t.k AND u.w < 100) AS a FROM t",
    "SELECT id, (SELECT t.v + 1) AS a FROM t",
    "SELECT id, (SELECT t.v WHERE t.v > 20) AS a FROM t",
    "SELECT id, (SELECT m FROM x WHERE x.m > t.v AND x.k = t.k) AS a FROM t",
    # Outer columns deeper in the subquery.
    "SELECT id, (SELECT max(z) FROM (SELECT w + t.v AS z FROM u WHERE u.k = t.k) q) AS a FROM t",
    "SELECT id, (SELECT avg(w) FROM u WHERE u.w > (SELECT min(w) FROM u u2 WHERE u2.k = t.k)) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM u WHERE u.k = t.k AND EXISTS (SELECT 1 FROM x WHERE x.k = t.k AND x.m < u.w)) AS a "
    "FROM t",
    "SELECT id, (SELECT max(w) FROM (SELECT w FROM u WHERE u.k = t.k UNION ALL SELECT t.v) q) AS a FROM t",
    "SELECT id, (SELECT w FROM u WHERE u.k = t.k AND w = 15 UNION ALL SELECT t.v WHERE t.k = 3) AS a FROM t",
    "SELECT id, (SELECT w FROM u WHERE u.k = t.k INTERSECT SELECT t.v + 5) AS a FROM t",
    "SELECT id, (SELECT count(x.m) FROM u LEFT JOIN x ON x.k = u.k AND x.m > t.v WHERE u.k = t.k) AS a FROM t",
    "SELECT id, (SELECT sum(u.w) FROM u JOIN x ON x.k = u.k AND x.m > t.v) AS a FROM t",
    "SELECT id, (WITH c AS (SELECT * FROM u WHERE w > 10) SELECT count(*) FROM c WHERE c.k = t.k) AS a FROM t",
    "SELECT id, (SELECT sum(w - (SELECT min(w) FROM u)) FROM u WHERE u.k = t.k) AS a FROM t",
    "SELECT id, (SELECT w + (SELECT min(w) FROM u) FROM u WHERE u.k = t.k AND u.w = 200) AS a FROM t",
    # An inner name hides the outer one.
    "SELECT id, (SELECT sum(t.w) FROM u t WHERE t.k < 3) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM t b WHERE b.v < t.v) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM t b WHERE b.k = t.k AND b.id < t.id) AS a FROM t",
    # EXISTS, IN and ANY.
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k > t.k AND u.w > 300)",
    "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.w > t.v * 10)",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k LIMIT 0)",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k OFFSET 1)",
    "SELECT id FROM t WHERE EXISTS (SELECT u.k FROM u WHERE u.k = t.k GROUP BY u.k HAVING count(*) > 1)",
    "SELECT id, EXISTS (SELECT 1 FROM u WHERE u.k < t.k) AS a FROM t",
    "SELECT id FROM t WHERE v + 5 IN (SELECT w + t.k - 1 FROM u WHERE u.k = t.k)",
    "SELECT id, k IN (SELECT u.k FROM u WHERE u.w > t.v) AS a, k NOT IN (SELECT u.k FROM u WHERE u.w > t.v) AS b FROM t",
    "SELECT id FROM t WHERE k NOT IN (SELECT u.k FROM u WHERE u.k < t.k)",
    "SELECT id FROM t WHERE k IN (SELECT u.k FROM u WHERE u.w > t.v GROUP BY u.k HAVING count(*) > 0)",
    "SELECT id, v < ANY (SELECT w FROM u WHERE u.k < t.k) AS a, v < ALL (SELECT w FROM u WHERE u.k < t.k) AS b FROM t",
    "SELECT id FROM t WHERE v IN (SELECT max(w) - 5 FROM u WHERE u.k <= t.k)",
    # Empty inputs on either side.
    "SELECT id, (SELECT sum(w) FROM u WHERE u.k < t0.k) AS a FROM t0",
    "SELECT id, (SELECT count(*) FROM e WHERE e.k < t.k) AS a, (SELECT sum(w) FROM e WHERE e.k < t.k) AS b FROM t",
    "SELECT id, (SELECT w FROM e WHERE e.k = t.k ORDER BY w LIMIT 1) AS a FROM t",
    # Text keys, with an empty string beside NULL.
    "SELECT id, (SELECT count(*) FROM t b WHERE b.s < t.s) AS a, (SELECT count(*) FROM t b WHERE b.s IS NOT DISTINCT FROM t.s) AS b FROM t",
    # Beside grouping and ordering of the outer query.
    "SELECT k, sum(v) AS a FROM t GROUP BY k HAVING sum(v) > (SELECT min(w) FROM u WHERE u.k <= t.k)",
    "SELECT sum((SELECT count(*) FROM u WHERE u.k < t.k)) AS a FROM t",
])
def test_correlated_subquery_matches_duckdb(session, db, sql):
    compare(session, db, sql)


@pytest.mark.parametrize("sql", [
    "SELECT id, l.w FROM t, LATERAL (SELECT w FROM u WHERE u.k = t.k ORDER BY w DESC NULLS LAST LIMIT 1) l",
    "SELECT id, l.w FROM t LEFT JOIN LATERAL (SELECT w FROM u WHERE u.k = t.k ORDER BY w LIMIT 2) l ON true",
    "SELECT id, l.* FROM t LEFT JOIN LATERAL (SELECT w, n FROM u WHERE u.k = t.k) l ON l.w > 100",
    "SELECT id, l.w FROM t JOIN LATERAL (SELECT w FROM u WHERE u.k = t.k) l ON l.w > t.v",
    "SELECT id, l.n FROM t CROSS JOIN LATERAL (SELECT count(*) AS n FROM u WHERE u.k < t.k) l",
    "SELECT id, l.a, m.b FROM t, LATERAL (SELECT t.v + 1 AS a) l, LATERAL (SELECT l.a * t.k AS b) m",
    "SELECT id, z FROM t, LATERAL (VALUES (t.k), (t.v)) l(z)",
    "SELECT id, a, b FROM t, LATERAL (SELECT w, n FROM u WHERE u.k = t.k) l(a, b)",
    "SELECT * FROM t, LATERAL (SELECT w, n FROM u WHERE u.k = t.k) l",
    "SELECT id, l.w FROM t, LATERAL (SELECT w FROM u) l WHERE l.w < t.v",
    "SELECT t.id, x.m, l.w FROM t, x, LATERAL (SELECT w FROM u WHERE u.k = x.k AND u.w > t.v) l WHERE t.k = x.k AND t.id > 1",
    "SELECT t.id, l.w, x.m FROM t, LATERAL (SELECT w FROM u WHERE u.k = t.k) l, x WHERE x.k = t.k AND l.w > x.m",
    "SELECT k, count(*) AS n, sum(l.w) AS s FROM t, LATERAL (SELECT w FROM u WHERE u.k >= t.k) l GROUP BY t.k",
    "SELECT id, l.w FROM t, LATERAL (SELECT w FROM u WHERE u.k = t.k UNION SELECT t.v) l",
    "SELECT id, (SELECT max(l.z) FROM x, LATERAL (SELECT x.m + t.v AS z WHERE x.k = t.k) l) AS a FROM t",
    "SELECT id, l.w FROM t0, LATERAL (SELECT w FROM u WHERE u.k = t0.k) l",
])
def test_lateral_join_matches_duckdb(session, db, sql):
    compare(session, db, sql)


# DuckDB 2.0.1 does not support a correlated IN with several columns. (k, v + 5) is among the
# rows of u with the same k only for rows 1 and 7.
@pytest.mark.parametrize("sql, ids", [
    ("(k, v + 5) IN (SELECT u.k, min(u.w) FROM u WHERE u.k <= t.k GROUP BY u.k)", [1, 7]),
    ("(k, v + 5) IN (SELECT DISTINCT ON (u.n) u.k, u.w FROM u WHERE u.k = t.k ORDER BY u.n, u.w)", [1, 7]),
    ("(k, v + 5) NOT IN (SELECT DISTINCT ON (u.n) u.k, u.w FROM u WHERE u.k = t.k AND u.w > 0 ORDER BY u.n, u.w)",
     [2, 3, 5, 6]),
    ("(k, v + 5) IN (SELECT u.k, u.w FROM u WHERE u.k = t.k QUALIFY row_number() OVER (ORDER BY u.w) > 1)", []),
])
def test_correlated_tuple_in_with_groups_and_windows(session, sql, ids):
    result = session.sql(f"SELECT id FROM t WHERE {sql} ORDER BY id").collect()
    assert pa.table(result)["id"].to_pylist() == ids


@pytest.mark.parametrize("form", ["select", "where", "lateral"])
def test_each_subquery_adds_the_same_work_under_a_limit(session, form):
    # A LIMIT without ORDER BY stops the engine from sharing repeated inputs. Each subquery reads
    # the rows before it twice, so without care the work would double with every one.
    def operators(count):
        steps = range(count)
        if form == "select":
            sql = f"SELECT id, {', '.join(f'(SELECT count(*) FROM u WHERE u.k < t.k + {i}) AS c{i}' for i in steps)} FROM t"
        elif form == "where":
            sql = "SELECT id FROM t WHERE " + " AND ".join(f"(SELECT count(*) FROM u WHERE u.k <> t.k + {i}) >= 0" for i in steps)
        else:
            sql = "SELECT id FROM t" + "".join(f", LATERAL (SELECT max(w) FROM u WHERE u.k < t.k + {i}) l{i}" for i in steps)
        result = session.sql(sql + " LIMIT 100").collect(profile=True)
        assert result.num_rows == 7
        return len(result.profile.to_dict()["operators"])

    two, four, six = operators(2), operators(4), operators(6)
    assert six - four == four - two


def test_second_row_of_a_correlated_subquery_is_an_error(session):
    with pytest.raises(ValueError, match="more than one row"):
        session.sql("SELECT id, (SELECT w FROM u WHERE u.k <= t.k) AS a FROM t").collect()
    # No row of t with k = 1 has two matches, so no row fails.
    rows = pa.table(session.sql("SELECT id, (SELECT w FROM u WHERE u.k <= t.k) AS a FROM t WHERE k = 1 ORDER BY id")
                    .collect()).to_pylist()
    assert rows == [{"id": 1, "a": 15}, {"id": 2, "a": 15}, {"id": 7, "a": 15}]


@pytest.mark.parametrize("sql, message", [
    # w is not grouped. It must not turn into an outer column of the same name.
    ("SELECT id, (SELECT v + sum(w) FROM (SELECT k, w, w AS v FROM u) q WHERE q.k < t.k) FROM t", "GROUP BY"),
    # An aggregate of outer columns alone belongs to the outer query.
    ("SELECT id, (SELECT sum(t.v) FROM u WHERE u.k = t.k) FROM t", "outer query"),
    ("SELECT id, (SELECT u.w, u.n FROM u WHERE u.k < t.k LIMIT 1) FROM t", "1 column"),
    ("SELECT id, l.w FROM t RIGHT JOIN LATERAL (SELECT w FROM u WHERE u.k = t.k) l ON true", "INNER or LEFT"),
    ("SELECT id, l.w FROM LATERAL (SELECT w FROM u WHERE u.k = t.k) l, t", "t.k"),
])
def test_invalid_correlated_query(session, db, sql, message):
    import duckdb

    with pytest.raises(duckdb.Error):
        db.sql(sql).fetchall()
    with pytest.raises(ValueError, match=message):
        session.sql(sql).collect()


@pytest.mark.parametrize("column", [
    pa.array([1, None, 1], pa.int8()), pa.array([1, None, 1], pa.uint64()), pa.array([0.5, None, float("nan")]),
    pa.array([True, None, False]), pa.array(["x", None, ""], pa.large_string()), pa.array([b"x", None, b""]),
    pa.array([1, None, 2], pa.date32()), pa.array([1, None, 2], pa.timestamp("ns")), pa.array([1, None, 2], pa.time64("us")),
    pa.array([1, None, 2], pa.int32()).cast(pa.decimal128(12, 2)), pa.array([{"a": 1}, None, {"a": 2}]), pa.array([[1], None, []]),
], ids=lambda c: str(c.type))
def test_outer_column_of_any_type_keeps_its_own_answer(session, column):
    table = pa.table({"id": [1, 2, 3], "c": column})
    query = "SELECT id, (SELECT count(*) FROM u WHERE u.k > o.id AND o.c IS NOT NULL) AS n FROM o ORDER BY id"
    result = session.sql(query, tables={"o": session.from_arrow(table)}).collect()
    assert pa.table(result)["n"].to_pylist() == [4, 0, 1]
