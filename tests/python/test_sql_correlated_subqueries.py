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
# A struct column named like a table of the outer query.
TABLES["ts"] = pa.table({
    "id": pa.array([1, 2, 3], pa.int64()), "k": pa.array([1, 2, None], pa.int64()),
    "st": pa.array([{"a": 10, "b": "p"}, None, {"a": 30, "b": "q"}]), "arr": pa.array([[1, 2], None, [3]]),
    "bin": pa.array([b"ab", None, b""]),
})
TABLES["st"] = pa.table({"a": pa.array([100, 200], pa.int64()), "b": ["outer_a", "outer_b"]})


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
    "SELECT id, (SELECT count(*) FROM (SELECT DISTINCT ON (v) x.k % 2 AS v FROM x WHERE x.k >= t.k) q) AS a FROM t",
    "SELECT id, (SELECT row_number() OVER () AS k QUALIFY k = 1) AS a FROM t",
    # Positions, names and grouping mean what they mean without the outer query.
    "SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY ALL) AS a FROM t",
    "SELECT id FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY ALL)",
    "SELECT id, (SELECT DISTINCT u.w FROM u WHERE u.k = t.k ORDER BY u.w LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT row_number() OVER (o PARTITION BY u.n) FROM u WHERE u.k <= t.k WINDOW o AS (ORDER BY u.w DESC) "
    "ORDER BY u.w LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT row_number() OVER p FROM u WHERE u.k <= t.k "
    "WINDOW o AS (ORDER BY u.w DESC), p AS (o PARTITION BY u.n) ORDER BY u.w LIMIT 1) AS a FROM t",
    # A window function numbers the rows of one outer row, wherever it stands.
    "SELECT id, (SELECT count(*) FROM (SELECT DISTINCT ON (row_number() OVER (ORDER BY u.w) % 2) u.w FROM u "
    "WHERE u.k <= t.k ORDER BY u.w) q) AS a FROM t",
    "SELECT id, (SELECT DISTINCT ON (x.k > 0) x.m FROM x WHERE x.k >= t.k "
    "ORDER BY x.k > 0, abs(row_number() OVER (ORDER BY x.m DESC) - 2), x.m) AS a FROM t",
    "SELECT id, (SELECT w FROM u WHERE u.k >= t.k QUALIFY row_number() OVER (ORDER BY u.w, u.k) = 1) AS a FROM t",
    "SELECT id, (SELECT rank() OVER (ORDER BY sum(u.w * t.v)) FROM u WHERE u.k = t.k) AS a FROM t",
    "SELECT id, (SELECT sum(t.v) FILTER (WHERE u.w > 10) FROM u WHERE u.k = t.k) AS a FROM t",
    # Outer columns that cannot be keys, after grouping.
    "SELECT id, (SELECT ts.st.a + count(*) FROM u WHERE u.k = ts.k GROUP BY u.k) AS a FROM ts",
    "SELECT id, (SELECT ts.arr FROM u WHERE u.k = ts.k GROUP BY u.k) AS a FROM ts",
    "SELECT id, (SELECT u.n FROM u WHERE u.k = ts.k GROUP BY ALL HAVING ts.bin IS NOT NULL LIMIT 1) AS a FROM ts",
    "SELECT id, (SELECT count(*) FROM u WHERE u.w > ts.st.a) AS a FROM ts",
    # A struct column of the nearer query hides a table of the outer one.
    "SELECT st.a FROM st WHERE EXISTS (SELECT 1 FROM (SELECT st FROM ts) q WHERE st.a = 10)",
    "SELECT st.a, (SELECT max(st.a) FROM (SELECT st FROM ts) q) AS c FROM st",
    "SELECT st.a, (SELECT count(*) FROM (SELECT st.a AS oa) d, ts WHERE st.a = 10) AS c FROM st",
    "SELECT st.a, (SELECT sum((SELECT count(*) FROM u WHERE u.w > st.a)) FROM (SELECT st.a AS oa) d, ts WHERE ts.id = 1) "
    "AS c FROM st",
    # A bare NULL takes the type of what it is compared with.
    "SELECT id FROM t WHERE s IN (SELECT NULL FROM u WHERE u.k < t.k)",
    "SELECT id FROM t WHERE s NOT IN (SELECT NULL FROM u WHERE u.k < t.k)",
    # Joins with a derived table that reads the outer query.
    "SELECT id, (SELECT count(*) FROM x SEMI JOIN (SELECT u.k FROM u WHERE u.w > t.v) b ON x.k = b.k) AS c FROM t",
    "SELECT id, (SELECT count(*) FROM x ANTI JOIN (SELECT u.k FROM u WHERE u.w > t.v) b ON x.k = b.k) AS c FROM t",
    "SELECT id, (SELECT count(b.k) + count(*) FROM x LEFT JOIN (SELECT u.k FROM u WHERE u.w > t.v) b ON x.k = b.k) AS c FROM t",
    "SELECT id, (SELECT count(*) FROM (SELECT k FROM u WHERE u.w > t.v) a JOIN (SELECT k FROM x WHERE x.m > t.v) b ON a.k = b.k) "
    "AS c FROM t",
    # An error for a row that an earlier condition removes must not appear.
    "SELECT k FROM t GROUP BY k HAVING (SELECT sum(w) FROM u WHERE u.k = t.k) > 0 "
    "AND (SELECT count(*) FROM (SELECT (SELECT w FROM u WHERE u.k < t.k) AS z) q) >= 0",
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
    # So does an alias of the SELECT list, except in QUALIFY.
    "SELECT id, (SELECT count(*) FROM (SELECT w AS v FROM u WHERE v > 20) q) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM (SELECT w AS v FROM u WHERE v + 0 > 20 AND u.k <= t.k) q) AS a FROM t",
    "SELECT id, (SELECT sum(w) AS v FROM u WHERE u.k <= t.k HAVING v > 20) AS a FROM t",
    "SELECT id, (SELECT w AS v FROM u WHERE u.k <= t.k ORDER BY -v LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT sum(b) FROM (SELECT w AS v, v + t.k AS b FROM u) q) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM (SELECT k AS v, row_number() OVER (ORDER BY w) AS r FROM u QUALIFY v = 10 AND r > 0) q) "
    "AS a FROM t",
    "SELECT id, (SELECT w FROM u WHERE u.k <= t.k ORDER BY ALL LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT w FROM u WHERE u.k <= t.k UNION ALL SELECT t.v ORDER BY ALL DESC LIMIT 1) AS a FROM t",
    # Stars show the columns of the subquery alone. The short forms read the outer query too.
    "SELECT id FROM t WHERE EXISTS (SELECT * EXCLUDE (n) FROM u WHERE u.k = t.k)",
    "SELECT id FROM t WHERE k IN (SELECT * EXCLUDE (w, n) FROM u WHERE u.w > t.v)",
    "SELECT id, (SELECT max(w) FROM (SELECT * REPLACE (w + t.v AS w) FROM u) q WHERE k <= t.k) AS a FROM t",
    "SELECT id, (SELECT max(w + v) FROM (SELECT * EXCLUDE (n) FROM u) q) AS a FROM t",
    "SELECT id, (FROM u SELECT count(*) WHERE u.w > t.v) AS a FROM t",
    "SELECT id FROM t WHERE EXISTS (FROM u WHERE u.w > t.v * 10)",
    "SELECT id, (SELECT sum(w * 10 + k) FROM (SELECT k, w FROM u WHERE u.k = t.k UNION ALL BY NAME SELECT t.v AS w, 1 AS k) q) "
    "AS a FROM t",
    "SELECT id, (SELECT count(m) * 10 + count(*) FROM (SELECT k FROM u WHERE u.k <= t.k UNION BY NAME SELECT m FROM x "
    "WHERE x.m > t.v) q) AS a FROM t",
    "SELECT id, (SELECT k FROM u WHERE u.k <= t.k UNION ALL BY NAME SELECT m AS k FROM x WHERE x.m > t.v ORDER BY k DESC LIMIT 1) "
    "AS a FROM t",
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
    "SELECT * EXCLUDE (s, k) FROM t, LATERAL (FROM u WHERE u.k = t.k) l",
    "SELECT id, l.w FROM t, LATERAL (SELECT w FROM u) l WHERE l.w < t.v",
    "SELECT t.id, x.m, l.w FROM t, x, LATERAL (SELECT w FROM u WHERE u.k = x.k AND u.w > t.v) l WHERE t.k = x.k AND t.id > 1",
    "SELECT t.id, l.w, x.m FROM t, LATERAL (SELECT w FROM u WHERE u.k = t.k) l, x WHERE x.k = t.k AND l.w > x.m",
    "SELECT k, count(*) AS n, sum(l.w) AS s FROM t, LATERAL (SELECT w FROM u WHERE u.k >= t.k) l GROUP BY t.k",
    "SELECT id, l.w FROM t, LATERAL (SELECT w FROM u WHERE u.k = t.k UNION SELECT t.v) l",
    "SELECT id, (SELECT max(l.z) FROM x, LATERAL (SELECT x.m + t.v AS z WHERE x.k = t.k) l) AS a FROM t",
    "SELECT id, l.w FROM t0, LATERAL (SELECT w FROM u WHERE u.k = t0.k) l",
    "SELECT t.id, l.a, l.c FROM t, LATERAL (SELECT 1 AS a, count(*) AS c FROM u WHERE u.k < t.k GROUP BY ALL) l",
    "SELECT t.id, l.w + t.v AS sum FROM t, LATERAL (SELECT w FROM u WHERE u.k = t.k) l WHERE sum > 60",
    "SELECT t.id, l.a, l.a_1 FROM t, LATERAL (SELECT count(*) AS a, max(w) AS a FROM u WHERE u.k < t.k) l",
    # A name that the LATERAL table defines, that a table to its right defines, or that it reads.
    "SELECT t.id, (SELECT count(*) FROM x, LATERAL (SELECT u.w AS v FROM u WHERE u.k = x.k AND u.w < t.v + 100) l "
    "WHERE v > 12 AND x.k = t.k) AS c FROM t",
    "SELECT t.id, (SELECT count(*) FROM x, LATERAL (SELECT u.w AS v FROM u) l WHERE v > 18 AND x.k = t.k AND t.v IS NOT NULL) "
    "AS c FROM t",
    "SELECT t.id, (SELECT count(*) FROM x, LATERAL (SELECT v AS z) l, (SELECT 1 AS v) r) AS c FROM t",
    "SELECT t.id, (SELECT count(*) FROM x, LATERAL (SELECT v) l(v)) AS c FROM t",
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
    ("(k, v + 10) IN (SELECT u.k, u.w FROM u WHERE u.k = t.k QUALIFY row_number() OVER (ORDER BY u.w) = 1)", [3]),
])
def test_correlated_tuple_in_with_groups_and_windows(session, sql, ids):
    result = session.sql(f"SELECT id FROM t WHERE {sql} ORDER BY id").collect()
    assert pa.table(result)["id"].to_pylist() == ids


@pytest.mark.parametrize("form", ["select", "where", "not in", "any", "divide", "lateral"])
@pytest.mark.parametrize("tail", [" LIMIT 100", " UNION ALL SELECT id FROM t0"])
def test_each_subquery_adds_the_same_work(session, form, tail):
    # A LIMIT without ORDER BY and a UNION ALL stop the engine from sharing repeated inputs. Each
    # subquery reads the rows before it twice, so without care the work would double with every one.
    def operators(count):
        steps = range(count)
        where = {
            "where": "(SELECT count(*) FROM u WHERE u.k <> t.k + {i}) >= 0",
            "not in": "id NOT IN (SELECT u.k FROM u WHERE u.k <> t.k + {i} AND u.k > 100)",
            "any": "v <> ALL (SELECT u.w FROM u WHERE u.k <> t.k + {i} AND u.w > 100)",
            "divide": "(SELECT count(*) FROM u WHERE u.k <> t.k + {i}) / 1 >= 0",
        }
        if form == "select":
            added = " + ".join(f"(SELECT count(*) FROM u WHERE u.k < t.k + {i})" for i in steps)
            sql = f"SELECT id * 0 + {added} AS id FROM t"
        elif form == "lateral":
            sql = "SELECT id FROM t" + "".join(f", LATERAL (SELECT max(w) FROM u WHERE u.k < t.k + {i}) l{i}" for i in steps)
        else:
            sql = "SELECT id FROM t WHERE " + " AND ".join(where[form].format(i=i) for i in steps)
        result = session.sql(sql + tail).collect(profile=True)
        assert result.num_rows > 0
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
    ("SELECT id, (SELECT u.w, u.n FROM u WHERE u.k < t.k LIMIT 1) FROM t", "1 column"),
    ("SELECT id, l.w FROM t RIGHT JOIN LATERAL (SELECT w FROM u WHERE u.k = t.k) l ON true", "INNER or LEFT"),
    ("SELECT id, l.w FROM LATERAL (SELECT w FROM u WHERE u.k = t.k) l, t", "t.k"),
    ("SELECT t.id, l.k FROM t, LATERAL (SELECT k FROM u) l WHERE k = 1", "ambiguous"),
    ("SELECT t.id, l.k FROM t, LATERAL (SELECT k FROM u WHERE u.w > t.v) l WHERE k = 1", "ambiguous"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k = t.k GROUP BY 2) FROM t", "out of range"),
    ("SELECT id, (SELECT DISTINCT ON (2) u.w FROM u WHERE u.k = t.k LIMIT 1) FROM t", "out of range"),
    ("SELECT id, (SELECT u.n FROM u WHERE u.k <= t.k GROUP BY ALL ORDER BY u.w LIMIT 1) FROM t", "u.w"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k ORDER BY no_such_column) FROM t", "no_such_column"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k ORDER BY u.w) FROM t", "u.w"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k ORDER BY 99) FROM t", "out of range"),
    ("SELECT id, (SELECT (SELECT k) + count(*) FROM u WHERE u.k < t.k) FROM t", "GROUP BY"),
])
def test_invalid_correlated_query(session, db, sql, message):
    import duckdb

    with pytest.raises(duckdb.Error):
        db.sql(sql).fetchall()
    with pytest.raises(ValueError, match=message):
        session.sql(sql).collect()


@pytest.mark.parametrize("sql, message", [
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY ROLLUP (u.n) LIMIT 1) FROM t", "GROUPING SETS"),
    ("SELECT id, (WITH c AS (SELECT * FROM u WHERE u.k = t.k) SELECT count(*) FROM c) FROM t", "common table expression"),
    ("SELECT id, (SELECT count(*) FROM u RIGHT JOIN x ON u.k = x.k AND x.m > t.v) FROM t", "RIGHT or FULL JOIN"),
    ("SELECT id, (SELECT count(*) FROM u JOIN (x JOIN x y ON x.k = y.k AND y.m > t.v) ON u.k = x.k) FROM t", "parentheses"),
    ("SELECT id, (SELECT count(*) FROM u LEFT JOIN (SELECT * FROM x WHERE x.m > t.v) y USING (k)) FROM t", "USING"),
    ("SELECT id, l.n FROM t JOIN LATERAL (SELECT k, w AS n FROM u WHERE u.w > t.v) l USING (k)", "USING"),
    # An aggregate of outer columns alone belongs to the outer query.
    ("SELECT (SELECT sum(t.v) FROM u WHERE u.w = 15) FROM t", "outer query"),
    ("SELECT id, (SELECT count(*) FILTER (WHERE t.v > 10) FROM u WHERE u.k < t.k) FROM t", "outer query"),
    ("SELECT id, (SELECT sum(t.v) FROM u WHERE u.k = t.k GROUP BY u.n LIMIT 1) FROM t", "outer query"),
    # v is the alias here and not t.v, which would give another answer.
    ("SELECT id, (SELECT count(*) FROM (SELECT w AS v FROM u WHERE EXISTS (SELECT 1 FROM x WHERE x.m > v)) q) FROM t",
     "alias 'v'"),
])
def test_form_that_cannot_read_the_outer_query(session, sql, message):
    with pytest.raises(NotImplementedError, match=message):
        session.sql(sql)


@pytest.mark.parametrize("column", [
    # The last value is what stands for NULL in a join key.
    pa.array([1, None, 0], pa.int8()), pa.array([1, None, 0], pa.uint64()), pa.array([float("nan"), None, 0.0]),
    pa.array([True, None, False]), pa.array(["x", None, ""], pa.large_string()), pa.array([b"x", None, b""]),
    pa.array([1, None, 0], pa.date32()), pa.array([1, None, 0], pa.timestamp("ns")), pa.array([1, None, 0], pa.time64("us")),
    pa.array([1, None, 0], pa.int32()).cast(pa.decimal128(12, 2)), pa.array([{"a": 1}, None, {"a": 0}]), pa.array([[1], None, []]),
], ids=lambda c: str(c.type))
def test_outer_column_of_any_type_keeps_its_own_answer(session, column):
    table = pa.table({"id": [1, 2, 3], "c": column})
    query = "SELECT id, (SELECT count(*) FROM u WHERE u.w < 40 AND o.c IS NOT NULL) AS n FROM o ORDER BY id"
    result = session.sql(query, tables={"o": session.from_arrow(table)}).collect()
    assert pa.table(result)["n"].to_pylist() == [2, 0, 2]
