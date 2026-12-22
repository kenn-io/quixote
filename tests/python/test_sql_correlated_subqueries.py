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
    "SELECT id, (SELECT count(*) FROM u WHERE u.k = t.k LIMIT 1) AS a FROM t",
    # Grouped queries inside.
    "SELECT id, (SELECT count(*) FROM u WHERE u.k = t.k GROUP BY u.n ORDER BY 1 DESC LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT sum(w) + t.v FROM u WHERE u.k = t.k GROUP BY u.k) AS a FROM t",
    "SELECT id, (SELECT n FROM u WHERE u.k = t.k GROUP BY ALL ORDER BY sum(w) DESC LIMIT 1) AS a FROM t",
    "SELECT id FROM t WHERE EXISTS (SELECT n FROM u WHERE u.k = t.k GROUP BY ALL)",
    "SELECT id FROM t WHERE v + 5 IN (SELECT w FROM u WHERE u.k = t.k GROUP BY ALL)",
    "SELECT id FROM t WHERE k IN (SELECT u.k FROM u WHERE u.k = t.k WINDOW o AS (ORDER BY u.w))",
    # An alias of the subquery that is also a column of the outer query.
    "SELECT id, (SELECT w % 7 AS v FROM u WHERE u.k = t.k GROUP BY v ORDER BY v LIMIT 1) AS a FROM t",
    # Positions, names and grouping mean what they mean without the outer query.
    "SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY ALL) AS a FROM t",
    "SELECT id FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY ALL)",
    "SELECT id, (SELECT DISTINCT u.w FROM u WHERE u.k = t.k ORDER BY u.w LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT sum(t.v) FILTER (WHERE u.w > 10) FROM u WHERE u.k = t.k) AS a FROM t",
    # Outer columns that cannot be keys, after grouping.
    "SELECT id, (SELECT ts.st.a + count(*) FROM u WHERE u.k = ts.k GROUP BY u.k) AS a FROM ts",
    "SELECT id, (SELECT ts.arr FROM u WHERE u.k = ts.k GROUP BY u.k) AS a FROM ts",
    "SELECT id, (SELECT count(*) FROM u WHERE u.w > ts.st.a) AS a FROM ts",
    # A struct column of the nearer query hides a table of the outer one.
    "SELECT st.a FROM st WHERE EXISTS (SELECT 1 FROM (SELECT st FROM ts) q WHERE st.a = 10)",
    "SELECT st.a, (SELECT max(st.a) FROM (SELECT st FROM ts) q) AS c FROM st",
    # A bare NULL takes the type of what it is compared with.
    "SELECT id FROM t WHERE s IN (SELECT NULL FROM u WHERE u.k < t.k)",
    "SELECT id FROM t WHERE s NOT IN (SELECT NULL FROM u WHERE u.k < t.k)",
    # No aggregate, and no table.
    "SELECT id, (SELECT w + t.v FROM u WHERE u.k = t.k AND u.w < 100) AS a FROM t",
    "SELECT id, (SELECT t.v + 1) AS a FROM t",
    "SELECT id, (SELECT t.v WHERE t.v > 20) AS a FROM t",
    "SELECT id, (SELECT m FROM x WHERE x.m > t.v AND x.k = t.k) AS a FROM t",
    # A subquery and a common table expression inside that do not read the outermost query.
    "SELECT id, (WITH c AS (SELECT * FROM u WHERE w > 10) SELECT count(*) FROM c WHERE c.k = t.k) AS a FROM t",
    "SELECT id, (SELECT sum(w - (SELECT min(w) FROM u)) FROM u WHERE u.k = t.k) AS a FROM t",
    "SELECT id, (SELECT w + (SELECT min(w) FROM u) FROM u WHERE u.k = t.k AND u.w = 200) AS a FROM t",
    # An inner name hides the outer one.
    "SELECT id, (SELECT sum(t.w) FROM u t WHERE t.k < 3) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM t b WHERE b.v < t.v) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM t b WHERE b.k = t.k AND b.id < t.id) AS a FROM t",
    # So does an alias of the SELECT list, but not inside an aggregate in HAVING.
    "SELECT id, (SELECT count(*) FROM (SELECT w AS v FROM u WHERE v > 20) q) AS a FROM t",
    "SELECT id, (SELECT sum(w) AS v FROM u WHERE u.k <= t.k HAVING v > 20) AS a FROM t",
    "SELECT id, (SELECT w AS v FROM u WHERE u.k <= t.k ORDER BY -v LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT w FROM u WHERE u.k <= t.k ORDER BY ALL LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT max(w) AS v FROM u WHERE u.k <= t.k HAVING sum(w) FILTER (WHERE v > 15) > 0) AS a FROM t",
    "SELECT id, (SELECT w AS z FROM u WHERE u.k <= t.k GROUP BY w HAVING sum(w + t.v) > 100 AND z > t.v ORDER BY 1 LIMIT 1) AS a "
    "FROM t",
    "SELECT id, (SELECT w AS v FROM u WHERE u.k = t.k AND u.w > t.v - 100 GROUP BY w HAVING v > 0 ORDER BY 1 LIMIT 1) AS a FROM t",
    # An outer column is a constant of the subquery. GROUP BY ALL does not group by it, so the
    # row for no input stays.
    "SELECT id, (SELECT t.v + count(*) FROM u WHERE u.k < t.k GROUP BY ALL) AS a FROM t",
    "SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY u.k ORDER BY u.k, t.v LIMIT 1) AS a FROM t",
    # A subquery beside an equality with the outer query.
    "SELECT id, (SELECT count(*) FROM u WHERE u.k = t.k + (SELECT min(k) FROM x)) AS a FROM t",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k AND t.v + 2 IN (SELECT m FROM x))",
    "SELECT id FROM t WHERE k IN (SELECT u.k FROM u WHERE u.k = t.k AND t.v + 2 IN (SELECT m FROM x))",
    # Also where nothing else in the subquery reads the outer query, and beside an equality with it.
    "SELECT id, (SELECT count(*) AS v FROM u HAVING sum(u.w + v) > 790) AS a FROM t",
    "SELECT id, (SELECT count(*) AS v FROM u WHERE u.k = t.k HAVING sum(u.w + v) > 260) AS a FROM t",
    # The alias v comes first here, also in a derived table.
    "SELECT id, (SELECT sum(v) FROM (SELECT u.w AS v FROM u GROUP BY u.w HAVING v > 100) s) AS a FROM t",
    "SELECT id, (SELECT sum(b) FROM (SELECT u.w AS v, v + 1 AS b FROM u GROUP BY u.w HAVING b > 100) s) AS a FROM t",
    "SELECT id, (SELECT sum(b) FROM (SELECT u.w AS v, max(v + 1) AS b FROM u GROUP BY u.w) s) AS a FROM t",
    "SELECT id, (SELECT sum(b) FROM (SELECT u.w AS v, v + 1 AS b FROM u GROUP BY v"
    " QUALIFY row_number() OVER (ORDER BY v) < 3 AND b > 20) s) AS a FROM t",
    # HAVING takes a grouped column before an alias, here w, however GROUP BY names it.
    "SELECT id, (SELECT sum(c) FROM (SELECT u.w AS g, u.k AS v, count(*) AS c, max(v) AS w FROM u GROUP BY 1, 2 HAVING w > 20) s) AS a FROM t",
    "SELECT id, (SELECT sum(c) FROM (SELECT u.w AS g, u.k AS v, count(*) AS c, max(v) AS w FROM u GROUP BY g, v HAVING w > 20) s) AS a FROM t",
    "SELECT id, (SELECT sum(c) FROM (SELECT u.w AS g, u.k AS v, count(*) AS c, max(v) AS w FROM u GROUP BY ALL HAVING w > 20) s) AS a FROM t",
    "SELECT id, (SELECT sum(c) FROM (SELECT * EXCLUDE (w), w AS g, k AS v, count(*) AS c, max(v) AS w FROM (SELECT k, w FROM u) q"
    " GROUP BY 1, 2, 3 HAVING w > 20) s) AS a FROM t",
    "SELECT id, (SELECT sum(c) FROM (SELECT * REPLACE (k + 1 AS k), k AS v, count(*) AS c, max(v) AS m FROM (SELECT k, w FROM u) q"
    " GROUP BY ALL HAVING w > 20) s) AS a FROM t",
    # GROUPING names a key of GROUP BY and never an alias, here k.
    "SELECT id, (SELECT sum(c) FROM (SELECT u.w AS v, max(v) AS k, count(*) AS c FROM u GROUP BY u.w, ROLLUP (k + 1)"
    " HAVING grouping(k + 1) = 1) s) AS a FROM t",
    # Stars show the columns of the subquery alone. The short forms read the outer query too.
    "SELECT id FROM t WHERE EXISTS (SELECT * EXCLUDE (n) FROM u WHERE u.k = t.k)",
    "SELECT id FROM t WHERE k IN (SELECT * EXCLUDE (w, n) FROM u WHERE u.w > t.v)",
    "SELECT id, (SELECT max(w + v) FROM (SELECT * EXCLUDE (n) FROM u) q) AS a FROM t",
    "SELECT id, (FROM u SELECT count(*) WHERE u.w > t.v) AS a FROM t",
    "SELECT id FROM t WHERE EXISTS (FROM u WHERE u.w > t.v * 10)",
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
    "SELECT id, a, b FROM t, LATERAL (SELECT w, n FROM u WHERE u.k = t.k) l(a, b)",
    "SELECT * FROM t, LATERAL (SELECT w, n FROM u WHERE u.k = t.k) l",
    "SELECT * EXCLUDE (s, k) FROM t, LATERAL (FROM u WHERE u.k = t.k) l",
    "SELECT id, l.w FROM t, LATERAL (SELECT w FROM u) l WHERE l.w < t.v",
    "SELECT t.id, x.m, l.w FROM t, x, LATERAL (SELECT w FROM u WHERE u.k = x.k AND u.w > t.v) l WHERE t.k = x.k AND t.id > 1",
    "SELECT t.id, l.w, x.m FROM t, LATERAL (SELECT w FROM u WHERE u.k = t.k) l, x WHERE x.k = t.k AND l.w > x.m",
    "SELECT k, count(*) AS n, sum(l.w) AS s FROM t, LATERAL (SELECT w FROM u WHERE u.k >= t.k) l GROUP BY t.k",
    "SELECT id, l.w FROM t0, LATERAL (SELECT w FROM u WHERE u.k = t0.k) l",
    "SELECT t.id, l.a, l.c FROM t, LATERAL (SELECT 1 AS a, count(*) AS c FROM u WHERE u.k < t.k GROUP BY ALL) l",
    "SELECT t.id, l.w + t.v AS sum FROM t, LATERAL (SELECT w FROM u WHERE u.k = t.k) l WHERE sum > 60",
    "SELECT t.id, l.a, l.a_1 FROM t, LATERAL (SELECT count(*) AS a, max(w) AS a FROM u WHERE u.k < t.k) l",
    "SELECT id, l.v, l.c FROM t LEFT JOIN LATERAL (SELECT t.v AS v, count(*) AS c FROM u WHERE u.k < t.k GROUP BY ALL) l ON true",
    "SELECT id, l.a, l.c FROM ts LEFT JOIN LATERAL (SELECT ts.arr AS a, count(*) AS c FROM u WHERE u.k = ts.k GROUP BY ALL) l "
    "ON true",
    # The comma binds last, so the joins behind the subquery see its rows and not the table before it.
    "SELECT t.id, l.w, x.m FROM t, LATERAL (SELECT u.k, u.w FROM u WHERE u.k = t.k ORDER BY u.w LIMIT 1) l "
    "LEFT JOIN x ON x.k = l.k AND x.m > 20",
    "SELECT t.id, l.w, x.m FROM t, LATERAL (SELECT u.k, u.w FROM u WHERE u.k <= t.k) l JOIN x USING (k)",
    "SELECT t.id, l.w FROM t, LATERAL (SELECT u.k, u.w FROM u WHERE u.k <= t.k) l SEMI JOIN x ON x.k = l.k AND x.m < l.w",
    "SELECT t.id, l.w, z.c FROM t, LATERAL (SELECT u.k, u.w FROM u WHERE u.k <= t.k) l "
    "LEFT JOIN LATERAL (SELECT count(*) AS c FROM x WHERE x.m < l.w) z ON true WHERE t.v > 10",
    # NATURAL, and outer joins without an equality, beside LATERAL and in a correlated subquery.
    "SELECT t.id, l.w, x.m FROM t, LATERAL (SELECT u.k, u.w FROM u WHERE u.k <= t.k) l NATURAL JOIN x",
    "SELECT t.id, l.w, x.m FROM t, LATERAL (SELECT u.k, u.w FROM u WHERE u.k <= t.k) l LEFT JOIN x ON x.m > l.w",
    "SELECT id, l.w FROM t LEFT JOIN LATERAL (SELECT w FROM u WHERE w > 100) l ON true",
    "SELECT id, l.w FROM t LEFT JOIN LATERAL (SELECT w FROM u WHERE w > 100) l ON l.w > t.v * 10",
    "SELECT id, (SELECT count(x.m) FROM u LEFT JOIN x ON u.w > x.m WHERE u.k <= t.k) AS a FROM t",
    "SELECT id, (SELECT sum(x.m + t.v) FROM u FULL JOIN x ON u.w < x.m) AS a FROM t",
    "SELECT id, (SELECT sum(w * m) FROM u NATURAL JOIN x WHERE k <= t.k) AS a FROM t",
    # Conditions on either side of the subquery, and names that both sides or an alias have.
    "SELECT t.id FROM t, LATERAL (SELECT u.w AS a, u.k AS a FROM u WHERE u.k = t.k) l WHERE a_1 = 1",
    "SELECT t.id AS a_1 FROM t, LATERAL (SELECT u.w AS a, u.k AS a FROM u WHERE u.k = t.k) l WHERE a_1 = 1",
    "SELECT t.id AS a_1, l.a, l.a_1 AS b FROM t, LATERAL (SELECT v + 1 AS a, a WHERE id <> 4) l WHERE a_1 <> 11",
    "SELECT t.id, l.k_1 FROM t, LATERAL (SELECT v AS k, k WHERE id <> 4) l WHERE l.k > 20",
    "SELECT t.id, count(*) AS w FROM t, LATERAL (SELECT u.w FROM u WHERE u.k <= t.k) l WHERE w > 20 AND t.v < 40 GROUP BY t.id",
    "SELECT t.id, (SELECT count(*) FROM u, LATERAL (SELECT x.m AS z FROM x WHERE x.k >= u.k) l WHERE z = t.v + 2 AND u.w > 20) AS c "
    "FROM t",
    "SELECT t.id, l.a, l.a_1 FROM t, LATERAL (SELECT u.w + 1 AS a, a FROM u WHERE u.k = t.k ORDER BY -a LIMIT 1) l",
    "SELECT t.id, l.* FROM t, LATERAL (SELECT u.w AS a, u.k AS a FROM u WHERE u.k = t.k) l "
    "UNION ALL BY NAME SELECT 0 AS id, 1 AS a, 2 AS a_1",
    # A name that the LATERAL table defines, that a table to its right defines, or that it reads.
    "SELECT t.id, (SELECT count(*) FROM x, LATERAL (SELECT u.w AS v FROM u) l WHERE v > 18 AND x.k = t.k AND t.v IS NOT NULL) "
    "AS c FROM t",
])
def test_lateral_join_matches_duckdb(session, db, sql):
    compare(session, db, sql)


# DuckDB 2.0.1 does not support a correlated IN with several columns. (k, v + 5) is among the
# rows of u with the same k only for rows 1 and 7.
@pytest.mark.parametrize("sql, ids", [
    ("(k, v + 5) IN (SELECT u.k, min(u.w) FROM u WHERE u.k <= t.k GROUP BY u.k)", [1, 7]),
    ("(k, v + 5) NOT IN (SELECT u.k, u.w FROM u WHERE u.k <= t.k AND u.w > 0)", [2, 3, 5, 6]),
])
def test_correlated_tuple_in(session, sql, ids):
    result = session.sql(f"SELECT id FROM t WHERE {sql} ORDER BY id").collect()
    assert pa.table(result)["id"].to_pylist() == ids


@pytest.mark.parametrize("form", ["select", "one row", "where", "not in", "any", "divide", "lateral"])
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
        elif form == "one row":
            added = " + ".join(f"coalesce((SELECT m FROM x WHERE x.k <= t.k - 2 + {i} * 0), 0)" for i in steps)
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
    for item in ("w FROM u WHERE u.k <= t.k", "t.v FROM u WHERE u.k <= t.k GROUP BY ALL"):
        with pytest.raises(ValueError, match="more than one row"):
            session.sql(f"SELECT id, (SELECT {item}) AS a FROM t").collect()
    # No row of t with k = 1 has two matches, so no row fails.
    rows = pa.table(session.sql("SELECT id, (SELECT w FROM u WHERE u.k <= t.k) AS a FROM t WHERE k = 1 ORDER BY id")
                    .collect()).to_pylist()
    assert rows == [{"id": 1, "a": 15}, {"id": 2, "a": 15}, {"id": 7, "a": 15}]


@pytest.mark.parametrize("sql, message", [
    # w and k are not grouped. They must not turn into outer columns of the same names.
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY u.n ORDER BY k LIMIT 1) FROM t", "unknown column: k"),
    ("SELECT id, (SELECT k + count(*) FROM u WHERE u.k < t.k) FROM t", "GROUP BY"),
    ("SELECT id, (SELECT grouping(t.k) FROM u WHERE u.k <= t.k GROUP BY u.n ORDER BY u.n LIMIT 1) FROM t", "GROUPING"),
    ("SELECT id, (SELECT v + sum(w) FROM (SELECT k, w, w AS v FROM u) q WHERE q.k < t.k) FROM t", "GROUP BY"),
    ("SELECT id, (SELECT u.w, u.n FROM u WHERE u.k < t.k LIMIT 1) FROM t", "1 column"),
    ("SELECT id, l.w FROM t RIGHT JOIN LATERAL (SELECT w FROM u WHERE u.k = t.k) l ON true", "INNER or LEFT"),
    ("SELECT id, l.w FROM LATERAL (SELECT w FROM u WHERE u.k = t.k) l, t", "t.k"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k = t.k WINDOW w AS (missing)) FROM t", "'missing' does not exist"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k WINDOW w AS (ORDER BY row_number() OVER ())) FROM t", "window"),
    ("SELECT t.id, l.k FROM t, LATERAL (SELECT k FROM u) l WHERE k = 1", "ambiguous"),
    ("SELECT t.id, l.k FROM t, LATERAL (SELECT k FROM u WHERE u.w > t.v) l WHERE k = 1", "ambiguous"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k = t.k GROUP BY 2) FROM t", "out of range"),
    ("SELECT id, (SELECT u.n FROM u WHERE u.k <= t.k GROUP BY ALL ORDER BY u.w LIMIT 1) FROM t", "u.w"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k ORDER BY no_such_column) FROM t", "no_such_column"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k ORDER BY u.w) FROM t", "u.w"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k ORDER BY 99) FROM t", "out of range"),
])
def test_invalid_correlated_query(session, db, sql, message):
    import duckdb

    with pytest.raises(duckdb.Error):
        db.sql(sql).fetchall()
    with pytest.raises(ValueError, match=message):
        session.sql(sql).collect()


# Each of these would need a rewrite of its own. The error says which part cannot read the outer query.
@pytest.mark.parametrize("sql, message", [
    ("SELECT id, (SELECT count(*) FROM (SELECT u.k AS t FROM u WHERE u.k = t.k) q) FROM t", "'t.k' in FROM"),
    ("SELECT id, (SELECT count(*) FROM (SELECT w FROM u WHERE u.w > t.k) a JOIN x USING (k)) FROM t", "'t.k' in FROM"),
    ("SELECT id, (SELECT count(*) FROM u LEFT JOIN x ON x.k = u.k AND x.m > t.v) FROM t", "'t.v' in FROM"),
    ("SELECT id, (SELECT count(*) FROM u, LATERAL (SELECT 1 WHERE t.v > u.w) l) FROM t", "'t.v' in FROM"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k = t.k AND EXISTS (SELECT 1 FROM x WHERE x.m < t.v)) FROM t",
     "'t.v' from more than one query"),
    ("SELECT id, (SELECT count(*) + (SELECT t.k) FROM u WHERE u.k < t.k) FROM t", "'t.k' from more than one query"),
    ("SELECT id, (SELECT max(w) FROM u WHERE u.k IN (SELECT x.k FROM x WHERE x.m > v)) FROM t", "'v' from more than one query"),
    ("SELECT id, (WITH c AS (SELECT * FROM u WHERE u.k = t.k) SELECT count(*) FROM c) FROM t",
     "'t.k' in a common table expression"),
    ("SELECT id, (SELECT w FROM u WHERE u.k = t.k UNION ALL SELECT 1 WHERE t.k = 3) FROM t", "'t.k' in a set operation"),
    ("SELECT id, (SELECT k FROM x GROUP BY k UNION ALL SELECT t.v + count(*) FROM u) FROM t", "'t.v' in a set operation"),
    ("SELECT id, z FROM t, LATERAL (VALUES (t.k), (t.v)) l(z)", "'t.k' in VALUES"),
    ("SELECT id, (VALUES (1) ORDER BY t.v) FROM t", "'t.v' in VALUES"),
    ("SELECT id FROM t WHERE k IN (VALUES (t.v))", "'t.v' in VALUES"),
    ("SELECT a.id, l.w FROM t a, x b JOIN LATERAL (SELECT u.w FROM u WHERE u.k = a.k AND u.w > b.m) l ON true",
     "'a.k' from a table before the comma; write CROSS JOIN"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY t.k) FROM t", "in GROUP BY"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY u.k + t.k LIMIT 1) FROM t", "in GROUP BY"),
    ("SELECT id, (SELECT u.k + t.k FROM u WHERE u.k < t.k GROUP BY ALL LIMIT 1) FROM t", "in GROUP BY"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY ALL HAVING count(*) >= t.v) FROM t",
     "GROUP BY ALL with an outer column in HAVING"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY ROLLUP (u.n) LIMIT 1) FROM t", "GROUPING SETS"),
    ("SELECT id, (SELECT DISTINCT ON (k) count(*) FROM u WHERE u.k < t.k) FROM t", "DISTINCT ON"),
    ("SELECT id, (SELECT rank() OVER (ORDER BY sum(u.w * t.v)) FROM u WHERE u.k = t.k) FROM t", "window function"),
    ("SELECT id, (SELECT rank() OVER o FROM u WHERE u.k = t.k WINDOW o AS (ORDER BY w) LIMIT 1) FROM t", "WINDOW"),
    ("SELECT id, (SELECT row_number() OVER () AS k QUALIFY k = 1) FROM t", "QUALIFY"),
    # DuckDB reads t.v here and not the alias.
    ("SELECT id, l.v FROM t, LATERAL (SELECT u.w AS v FROM u WINDOW o AS (PARTITION BY v) QUALIFY count(*) OVER o = 1) l", "QUALIFY"),
    # An aggregate of outer columns alone belongs to the outer query, also behind an alias.
    ("SELECT (SELECT sum(t.v) FROM u WHERE u.w = 15) FROM t", "belongs to the outer query"),
    ("SELECT id, (SELECT count(*) FILTER (WHERE t.v > 10) FROM u WHERE u.k < t.k) FROM t", "belongs to the outer query"),
    ("SELECT id, (SELECT t.v AS a FROM u WHERE u.k < t.k HAVING sum(a) > 0) FROM t", "belongs to the outer query"),
    ("SELECT (SELECT count(*) FILTER (WHERE CAST('2020-01-01' AS DATE) + CAST(t.k AS INTEGER) < current_date) FROM u WHERE u.k = 1) "
     "FROM t", "belongs to the outer query"),
    ("SELECT id, l.n FROM t JOIN LATERAL (SELECT k, w AS n FROM u WHERE u.w > t.v) l USING (k)", "LATERAL join with USING"),
    ("SELECT id, l.n FROM t NATURAL JOIN LATERAL (SELECT k, w AS n FROM u WHERE u.w > t.v) l", "USING or NATURAL"),
    ("SELECT id, x.m FROM t, LATERAL (SELECT u.k FROM u WHERE u.k < t.k) l FULL JOIN x ON x.k = l.k", "RIGHT or FULL JOIN"),
    ("SELECT x.m FROM t, LATERAL (SELECT u.k FROM u WHERE u.k < t.k) l RIGHT SEMI JOIN x ON x.k = l.k", "RIGHT or FULL JOIN"),
    ("SELECT a.id FROM t a CROSS JOIN (x b JOIN LATERAL (SELECT 1 FROM u WHERE u.k = a.k AND u.w > b.m) l ON true)",
     "'a.k' from a table outside the parentheses"),
])
def test_form_that_cannot_read_the_outer_query(session, sql, message):
    with pytest.raises(NotImplementedError, match=message):
        session.sql(sql)


# These worked before correlated subqueries of other forms did, and must stay as they were.
@pytest.mark.parametrize("sql", [
    "SELECT st.a, (WITH c1 AS (SELECT st FROM ts), c2 AS (SELECT st FROM c1) SELECT count(*) FROM c2 WHERE st.a = 10) AS c FROM st",
    "SELECT id FROM t WHERE k IN (WITH c1 AS (SELECT k AS v FROM u), c2 AS (SELECT v AS k FROM c1) SELECT k FROM c2 WHERE k < 3)",
    "SELECT id FROM t WHERE EXISTS (SELECT rank() OVER (ORDER BY u.w) FROM u WHERE u.k = t.k)",
    "SELECT id, (WITH c AS (SELECT 1 AS a) SELECT a FROM c WINDOW w AS (ORDER BY t.k)) AS a FROM t",
    "SELECT id FROM t WHERE EXISTS (SELECT u.w + 1 AS a, a FROM u ORDER BY -a)",
    "SELECT id FROM t WHERE EXISTS (SELECT u.w + 1 AS a, a FROM u WHERE u.k = t.k ORDER BY -a)",
    "SELECT id FROM t WHERE k IN (SELECT u.k FROM u WHERE u.k = t.k WINDOW o AS (ORDER BY u.w))",
])
def test_subquery_that_joins_by_equality_or_reads_nothing(session, db, sql):
    compare(session, db, sql)


# DuckDB reads t.v in each of these, although v is also an alias right there. The alias would give
# another answer without an error.
@pytest.mark.parametrize("subquery, message", [
    ("SELECT u.w AS v FROM u GROUP BY u.w HAVING max(v) > 100", "'v' here, belongs to the outer query"),
    ("SELECT u.w AS v FROM u QUALIFY row_number() OVER (ORDER BY u.w) < 2 AND v > 20", "both an alias"),
    ("SELECT u.w AS v FROM u WINDOW o AS (PARTITION BY v) QUALIFY count(*) OVER o > 3", "both an alias"),
    ("SELECT u.w AS v FROM u WINDOW o AS (PARTITION BY v), p AS (o) QUALIFY count(*) OVER p > 3", "both an alias"),
    ("SELECT 1 FROM (SELECT u.w AS v FROM u GROUP BY u.w HAVING max(v) > 100) s", "both an alias"),
    ("SELECT 1 FROM (SELECT u.w AS v FROM u QUALIFY row_number() OVER (ORDER BY u.w) < 2 AND v > 20) s", "both an alias"),
    ("SELECT 1 FROM (SELECT u.w AS v FROM u WINDOW o AS (PARTITION BY v) QUALIFY count(*) OVER o > 3) s", "both an alias"),
    ("SELECT 1 FROM (SELECT u.k AS v FROM u GROUP BY v QUALIFY count(*) OVER () < 9 AND max(v) > 3) s", "both an alias"),
    ("WITH c AS (SELECT u.w AS v FROM u GROUP BY u.w HAVING max(v) > 100) SELECT * FROM c", "both an alias"),
    ("SELECT u.w AS v FROM u GROUP BY u.w HAVING max(v) > 100 UNION ALL SELECT 1 WHERE false", "both an alias"),
    ("SELECT 1 FROM x WHERE x.k IN (SELECT u.k AS v FROM u GROUP BY u.k HAVING max(v) > 1)", "both an alias"),
    ("SELECT 1 FROM x WHERE EXISTS (SELECT u.w AS v FROM u WHERE u.k = x.k GROUP BY u.w HAVING max(v) > 100)", "both an alias"),
    # An alias that reads the alias v.
    ("SELECT u.w AS v, max(v + 1) AS b FROM u GROUP BY u.w HAVING b > 100", "both an alias"),
    ("SELECT u.w AS v, v + 1 AS b FROM u QUALIFY row_number() OVER (ORDER BY u.w) < 2 AND b > 20", "both an alias"),
    ("SELECT 1 FROM (SELECT u.w AS v, max(v + 1) AS b FROM u GROUP BY u.w HAVING b > 100) s", "both an alias"),
    # HAVING also takes an alias before a column that is not grouped, here w.
    ("SELECT u.k AS v, max(v + 1) AS w FROM u GROUP BY u.k HAVING w > 100", "both an alias"),
    ("SELECT q.k AS v, * REPLACE (max(v + 1) AS w) FROM (SELECT k, w FROM u) q GROUP BY q.k HAVING w > 100", "both an alias"),
    ("SELECT q.k AS v, * REPLACE (max(v + 1) AS w) FROM (SELECT k, w FROM u) q GROUP BY ALL HAVING w > 100", "both an alias"),
    ("SELECT q.k AS v, * EXCLUDE (w), max(v + 1) AS w FROM (SELECT k, w FROM u) q GROUP BY ALL HAVING w > 100", "both an alias"),
])
def test_alias_that_hides_an_outer_column_is_refused(session, db, subquery, message):
    db.sql(f"SELECT id FROM t WHERE EXISTS ({subquery})").fetchall()
    with pytest.raises(NotImplementedError, match=message):
        session.sql(f"SELECT id FROM t WHERE EXISTS ({subquery})")
    # Without a column of that name around it, the alias is all that it can be.
    session.sql(f"SELECT k FROM x WHERE EXISTS ({subquery})").collect()


# The name can also be an alias of the outer query, or a column that its GROUP BY has taken away.
@pytest.mark.parametrize("sql", [
    "SELECT v + 1 AS z, (SELECT count(*) FROM {having}) AS n FROM t",
    "SELECT id, v + 1 AS z FROM t WHERE EXISTS (SELECT 1 FROM {having})",
    "SELECT id, row_number() OVER () AS v, v AS z FROM t WHERE EXISTS (SELECT 1 FROM {having})",
    "SELECT id, v + 1 AS z FROM t WHERE id IN (SELECT k FROM u WHERE u.k = t.k AND EXISTS (SELECT 1 FROM {having}))",
    "SELECT id FROM t WHERE EXISTS (SELECT u.w AS z FROM u WHERE u.k = t.k AND EXISTS (SELECT 1 FROM {having}))",
    "SELECT id, v + 1 AS z FROM t QUALIFY row_number() OVER () > (SELECT count(*) FROM {having})",
    "SELECT id, v + 1 AS z FROM t ORDER BY (SELECT count(*) FROM {having}), id",
    "SELECT k, max(v) AS z, (SELECT count(*) FROM {having}) AS n FROM t GROUP BY k",
    "SELECT k, (SELECT count(*) FROM {having}) AS n FROM (SELECT k, v AS z FROM t) q GROUP BY ALL",
])
def test_alias_that_hides_a_name_of_the_outer_select_is_refused(session, db, sql):
    sql = sql.format(having="(SELECT u.w AS z FROM u GROUP BY u.w HAVING max(z) > 100) s")
    db.sql(sql).fetchall()
    with pytest.raises(NotImplementedError, match="'z' is both an alias"):
        session.sql(sql)


# Both numbers are called rn in many queries. DuckDB reads the outer one only in the last two statements:
# it takes a.rn for q, because it allows LATERAL to be left out.
@pytest.mark.parametrize("sql, expected", [
    ("SELECT id, row_number() OVER (ORDER BY id) AS rn FROM t WHERE k IN (SELECT k FROM {last})", [3, 4]),
    ("SELECT id, row_number() OVER (ORDER BY id) AS r, r + 1 AS p, p AS rn FROM t WHERE k IN (SELECT k FROM {last})", [3, 4]),
    ("SELECT id, max(v) AS rn FROM t WHERE k IN (SELECT k FROM {last}) GROUP BY id", [3, 4]),
    ("SELECT id, max(v) AS m, m + 1 AS rn FROM t WHERE k IN (SELECT k FROM {last}) GROUP BY id", [3, 4]),
    ("SELECT id, l.rn AS rn FROM t, LATERAL (SELECT q.k, q.rn FROM {last} WHERE q.k = t.k) l", [3, 4]),
    ("SELECT a.id FROM (SELECT id, k, row_number() OVER (ORDER BY id) AS rn FROM t QUALIFY rn < 5) a"
     " JOIN {last} ON a.k = q.k", [3, 4]),
    ("SELECT a.id FROM (SELECT id, k, row_number() OVER (ORDER BY id) AS rn FROM t QUALIFY rn < 5) a,"
     " {last} JOIN LATERAL (SELECT q.k AS z) l ON true WHERE a.k = l.z", [3, 4]),
])
def test_row_number_of_a_subquery_beside_an_outer_one(session, sql, expected):
    sql = sql.format(last="(SELECT k, row_number() OVER (ORDER BY w DESC NULLS LAST) AS rn FROM u WHERE k < 5 QUALIFY rn = 1) q")
    assert sorted(pa.table(session.sql(sql).collect()).column(0).to_pylist()) == expected


# A LATERAL subquery can see t here, although it cannot read it. The derived table s cannot see t, and
# so neither can the LATERAL subquery inside it.
def test_alias_in_lateral_beside_a_table_before_the_comma(session):
    groups = "SELECT u.w AS v FROM u GROUP BY u.w HAVING max(v) > 100"
    with pytest.raises(NotImplementedError, match="'v' is both an alias"):
        session.sql(f"SELECT t.id FROM t, x JOIN LATERAL ({groups}) l ON true")
    rows = session.sql(f"SELECT t.id FROM t, (SELECT x.k FROM x, LATERAL ({groups}) i) s JOIN LATERAL (SELECT s.k) l ON true")
    assert rows.collect().num_rows == 7 * 3 * 2


# Planning a level more than once would double the work with each one: 2^24 steps here. In the second
# form, z is an alias for the tables on the left, and a column of the LATERAL table once that has joined.
@pytest.mark.parametrize("subquery, inner, outer, ids", [
    ("{sql}", "x{i}.k = x{o}.k AND l.z > 1", "l.z > 1", [2, 3]),
    ("{sql}", "z > 2", "z > 2", [1, 2, 3]),
    ("WITH c AS ({sql}) SELECT z FROM c", "l.z > 2", "l.z > 2", [1, 2, 3]),
    ("WITH c AS ({sql}) SELECT z FROM c WHERE z = x{i}.k", "l.z > 2", "l.z > 2", [3]),
])
def test_lateral_inside_lateral_plans_each_level_once(session, subquery, inner, outer, ids):
    sql = "SELECT k AS z FROM x"
    for i in range(24, 0, -1):
        sql = f"SELECT x{i}.k AS z FROM x x{i}, LATERAL ({subquery.format(sql=sql, i=i)}) l WHERE {inner.format(i=i, o=i - 1)}"
    rows = session.sql(f"SELECT x0.k AS id, x0.k AS z FROM x x0, LATERAL ({subquery.format(sql=sql, i=0)}) l WHERE {outer}").collect()
    assert sorted(set(pa.table(rows)["id"].to_pylist())) == ids


def test_name_that_only_the_statement_around_a_view_has_is_unknown_in_the_view(session):
    session.execute("CREATE TABLE behind AS SELECT 1 AS k, 2 AS other")
    session.execute("CREATE VIEW broken AS SELECT k FROM behind")
    session.execute("CREATE OR REPLACE TABLE behind AS SELECT 2 AS other")
    with pytest.raises(ValueError, match="unknown column: k"):
        session.sql("SELECT id, (SELECT count(*) FROM broken) FROM t")


def test_lateral_is_still_a_name(session):
    result = pa.table(session.sql("SELECT lateral.id, lateral.k lateral FROM t lateral WHERE lateral.id = 3").collect())
    assert result.to_pylist() == [{"id": 3, "lateral": 2}]


def test_mistake_in_a_long_chain_of_lateral_joins_is_found_once(session):
    # Planning each level again to find the mistake would take a million times as long at the end.
    chain = "".join(f", LATERAL (SELECT max(w) AS m FROM u WHERE u.k < t.k + {i}) l{i}" for i in range(20))
    with pytest.raises(ValueError, match="unknown column: missing"):
        session.sql(f"SELECT t.id FROM t, LATERAL (SELECT missing FROM u WHERE u.k = t.k) l{chain} WHERE t.id = 1 AND l3.m > 0")


def test_outer_column_of_a_nested_type_beside_a_declared_key(session):
    # A declared key lets the planner group before the join. The outer list is still a constant.
    fact = pa.table({"fk": [i % 10 for i in range(200)], "fv": [i % 5 for i in range(200)]})
    dim = pa.table({"dk": list(range(10)), "dm": list(range(10))})
    query = ("SELECT id, (SELECT ts.arr FROM fact f JOIN dim ON f.fk = dim.dk WHERE f.fv <= ts.k "
             "GROUP BY dim.dk, dim.dm ORDER BY dim.dk LIMIT 1) AS a FROM ts ORDER BY id")
    session.register("fact", fact)
    session.register("dim", dim, primary_key=["dk"])
    assert pa.table(session.sql(query).collect()).to_pylist() == [
        {"id": 1, "a": [1, 2]}, {"id": 2, "a": None}, {"id": 3, "a": None}]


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
