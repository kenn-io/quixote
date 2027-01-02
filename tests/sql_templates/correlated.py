"""Correlated subqueries, also those that no join by equality can answer, and LATERAL. Those that read a group are in outer_aggregates.py and grouping_in_subqueries.py."""

TABLES = {
    # Two rows share k and v, so a row of the outer query must keep its own copy of the answer.
    "t": ({"id": "BIGINT", "k": "BIGINT", "v": "BIGINT", "s": "VARCHAR"},
          [(1, 1, 10, "a"), (2, 1, 20, "b"), (3, 2, 30, None), (4, 2, None, "d"), (5, 3, 50, "e"), (6, None, 60, ""), (7, 1, 10, "a")]),
    "u": ({"k": "BIGINT", "w": "BIGINT", "n": "VARCHAR"}, [(1, 15, "x"), (2, 200, "y"), (2, 40, "z"), (5, 500, "w"), (None, 7, "v"), (2, None, "y")]),
    "x": ({"k": "BIGINT", "m": "BIGINT"}, [(1, 12), (2, 45), (3, 1)]),
    # Two of its columns have the names of a table and of a column of the outer query.
    "st": ({"a": "BIGINT", "b": "VARCHAR"}, [(100, "outer_a"), (200, "outer_b")])}
MORE = [
    "CREATE TABLE t0 AS SELECT * FROM t WHERE false",
    "CREATE TABLE e AS SELECT k, w FROM u WHERE false",
    "CREATE TABLE ts AS SELECT * FROM (VALUES (1::BIGINT, 1::BIGINT, {'a': 10::BIGINT, 'b': 'p'}, [1::BIGINT, 2], 'ab'::BLOB), (2, 2, NULL, NULL, NULL), "
    "(3, NULL, {'a': 30, 'b': 'q'}, [3], ''::BLOB)) AS v(id, k, st, arr, bin)"]

VALUES = [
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
    # GROUP BY does, and then no input gives no row.
    "SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY t.k) AS a FROM t",
    "SELECT id, (SELECT t.v + sum(w) FROM u WHERE u.k < t.k GROUP BY t.v) AS a FROM t",
    "SELECT id, (SELECT t.v FROM u WHERE u.k < t.k GROUP BY 1) AS a FROM t",
    "SELECT id, (SELECT sum(w) FROM u WHERE u.k < t.k GROUP BY t.k, u.k ORDER BY u.k DESC, t.v LIMIT 1) AS a FROM t",
    "SELECT id, (SELECT max(w) FROM u WHERE u.k < t.k GROUP BY t.k HAVING count(*) > t.id - 2) AS a FROM t",
    "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k < t.k GROUP BY t.k)",
    "SELECT t.id, l.c FROM t, LATERAL (SELECT count(*) AS c FROM u WHERE u.k < t.k GROUP BY t.k) l",
    "SELECT k, count(*) AS n FROM t GROUP BY k HAVING 1 < (SELECT max(t.v) FROM u WHERE u.k = 1 GROUP BY 1)",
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
    # Functions of an aggregate over no rows. Some of them make a value of its NULL, and WHERE keeps a row for it.
    *(query.format(value, condition) for value, condition in (
        ("abs(max(w))", "> 5"), ("gcd(max(w), 10)", "> 1"), ("xor(max(w), 1)", "> 1"), ("mod(max(w), 7)", "< 5"), ("log(max(w)) > 2", "= true"), ("log(2, max(w)) > 5", "= true"),
        ("upper(max(n))", "> 'A'"), ("concat(max(n), '!')", "< 'a'"), ("coalesce(max(w), 0)", "= 0"), ("ifnull(max(w), 3)", "= 3"), ("greatest(max(w), 100)", "= 100"),
        ("least(max(w), 20)", "= 20"), ("nullif(max(w), 15)", "> 1"), ("if(max(w) > 100, 1, 0)", "= 0"), ("CASE WHEN max(w) > 100 THEN 1 ELSE 0 END", "= 0"),
        ("max(w) IS NULL", "= true"), ("max(w) IS DISTINCT FROM 15", "= true"), ("max(w) IN (15, 200)", "= false"), ("count(w) + 1", "= 1"), ("max(w) > 1 OR count(*) = 0", "= true"))
      for query in ("SELECT id, (SELECT {} FROM u WHERE u.k = t.k) AS a FROM t", "SELECT id FROM t WHERE (SELECT {} FROM u WHERE u.k = t.k) {}")),
    # Empty inputs on either side.
    "SELECT id, (SELECT sum(w) FROM u WHERE u.k < t0.k) AS a FROM t0",
    "SELECT id, (SELECT count(*) FROM e WHERE e.k < t.k) AS a, (SELECT sum(w) FROM e WHERE e.k < t.k) AS b FROM t",
    "SELECT id, (SELECT w FROM e WHERE e.k = t.k ORDER BY w LIMIT 1) AS a FROM t",
    # Text keys, with an empty string beside NULL.
    "SELECT id, (SELECT count(*) FROM t b WHERE b.s < t.s) AS a, (SELECT count(*) FROM t b WHERE b.s IS NOT DISTINCT FROM t.s) AS b FROM t",
    # Beside grouping and ordering of the outer query.
    "SELECT k, sum(v) AS a FROM t GROUP BY k HAVING sum(v) > (SELECT min(w) FROM u WHERE u.k <= t.k)",
    "SELECT sum((SELECT count(*) FROM u WHERE u.k < t.k)) AS a FROM t",
    # These join by equality, or read nothing of the outer query.
    "SELECT st.a, (WITH c1 AS (SELECT st FROM ts), c2 AS (SELECT st FROM c1) SELECT count(*) FROM c2 WHERE st.a = 10) AS c FROM st",
    "SELECT id FROM t WHERE k IN (WITH c1 AS (SELECT k AS v FROM u), c2 AS (SELECT v AS k FROM c1) SELECT k FROM c2 WHERE k < 3)",
    "SELECT id FROM t WHERE EXISTS (SELECT rank() OVER (ORDER BY u.w) FROM u WHERE u.k = t.k)",
    "SELECT id, (WITH c AS (SELECT 1 AS a) SELECT a FROM c WINDOW w AS (ORDER BY t.k)) AS a FROM t",
    "SELECT id FROM t WHERE EXISTS (SELECT u.w + 1 AS a, a FROM u ORDER BY -a)",
    "SELECT id FROM t WHERE EXISTS (SELECT u.w + 1 AS a, a FROM u WHERE u.k = t.k ORDER BY -a)",
    "SELECT id FROM t WHERE k IN (SELECT u.k FROM u WHERE u.k = t.k WINDOW o AS (ORDER BY u.w))",
]

LATERAL = [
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
]

# Both numbers are called rn in many queries. DuckDB reads the outer one only in the last two statements: it takes a.rn for q, because it
# allows LATERAL to be left out.
LAST = "(SELECT k, row_number() OVER (ORDER BY w DESC NULLS LAST) AS rn FROM u WHERE k < 5 QUALIFY rn = 1) q"
ROW_NUMBERS = [
    ("SELECT id, row_number() OVER (ORDER BY id) AS rn FROM t WHERE k IN (SELECT k FROM {last})", [3, 4]),
    ("SELECT id, row_number() OVER (ORDER BY id) AS r, r + 1 AS p, p AS rn FROM t WHERE k IN (SELECT k FROM {last})", [3, 4]),
    ("SELECT id, max(v) AS rn FROM t WHERE k IN (SELECT k FROM {last}) GROUP BY id", [3, 4]),
    ("SELECT id, max(v) AS m, m + 1 AS rn FROM t WHERE k IN (SELECT k FROM {last}) GROUP BY id", [3, 4]),
    ("SELECT id, l.rn AS rn FROM t, LATERAL (SELECT q.k, q.rn FROM {last} WHERE q.k = t.k) l", [3, 4]),
    ("SELECT a.id FROM (SELECT id, k, row_number() OVER (ORDER BY id) AS rn FROM t QUALIFY rn < 5) a"
     " JOIN {last} ON a.k = q.k", [3, 4]),
    ("SELECT a.id FROM (SELECT id, k, row_number() OVER (ORDER BY id) AS rn FROM t QUALIFY rn < 5) a,"
     " {last} JOIN LATERAL (SELECT q.k AS z) l ON true WHERE a.k = l.z", [3, 4]),
]

# Planning a level more than once would double the work with each one: 2^24 steps here. In the second form, z is an alias for the tables
# on the left, and a column of the LATERAL table once that has joined.
LEVELS = [
    ("{sql}", "x{i}.k = x{o}.k AND l.z > 1", "l.z > 1", [2, 3]),
    ("{sql}", "z > 2", "z > 2", [1, 2, 3]),
    ("WITH c AS ({sql}) SELECT z FROM c", "l.z > 2", "l.z > 2", [1, 2, 3]),
    ("WITH c AS ({sql}) SELECT z FROM c WHERE z = x{i}.k", "l.z > 2", "l.z > 2", [3]),
]

# Two steps out and more: conditions of a subquery over u, with one inside that reads t.
FURTHER_IN = {
    "t": ({"id": "BIGINT", "g": "BIGINT", "v": "BIGINT"}, [(1, 1, 10), (2, 2, 25), (3, 2, 7), (4, 3, None), (5, None, 40), (6, 5, 3), (7, 1, 10), (8, None, 0)]),
    "u": ({"g": "BIGINT", "v": "BIGINT", "h": "VARCHAR"},
          [(1, 5, "a"), (1, 15, "b"), (2, 15, "b"), (2, 30, "b"), (2, None, "c"), (4, 1, None), (None, 8, "a"), (5, 3, "a")]),
    "w": ({"g": "BIGINT", "v": "BIGINT", "x": "BIGINT"}, [(1, 4, 1), (2, 20, 2), (2, 12, 3), (3, 30, 4), (5, 2, 5), (None, 9, 6)])}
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
PLACES = [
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
]

# Without a correlation, or with a simple one: a value in an expression. A NULL is unknown to OR, NOT and CASE, and a count of nothing is 0.
IN_EXPRESSIONS = {
    "t": ({"id": "BIGINT", "k": "BIGINT", "v": "BIGINT"}, [(1, 1, 10), (2, 1, 20), (3, 2, 30), (4, 2, None), (5, 3, 50), (6, None, 60)]),
    "u": ({"k": "BIGINT", "w": "BIGINT"}, [(1, 15), (2, 200), (2, 40), (5, 500)])}
EXPRESSIONS = [
    # One value under OR, NOT and CASE, with nulls in the outer column.
    "SELECT id FROM t WHERE v > (SELECT avg(w) FROM u) OR k = 1 ORDER BY id",
    "SELECT id FROM t WHERE k = 1 OR (k = 2 AND v < (SELECT min(w) FROM u WHERE w > 20)) ORDER BY id",
    "SELECT id FROM t WHERE NOT (v > (SELECT min(w) FROM u)) ORDER BY id",
    "SELECT id, CASE WHEN v > (SELECT min(w) FROM u) THEN 1 ELSE 0 END AS c FROM t ORDER BY id",
    "SELECT id, CASE k WHEN (SELECT min(k) FROM u) THEN 'first' ELSE 'other' END AS c FROM t ORDER BY id",
    "SELECT id, CASE WHEN k = 1 THEN (SELECT max(w) FROM u) ELSE v END AS c FROM t ORDER BY id",
    "SELECT id, (v > (SELECT avg(w) FROM u) OR k = 1) AS c FROM t ORDER BY id",
    "SELECT id, if(v > (SELECT min(w) FROM u), 'hi', 'lo') AS c FROM t ORDER BY id",
    "SELECT id FROM t WHERE v BETWEEN (SELECT min(w) FROM u) AND (SELECT max(w) FROM u) OR k IS NULL ORDER BY id",
    "SELECT id FROM t WHERE k IN (1, (SELECT max(k) FROM t)) OR v IS NULL ORDER BY id",
    "SELECT id FROM t WHERE (SELECT max(w) FROM u) > 100 OR (SELECT max(w) FROM u) < 0 ORDER BY id",
    # Two values, one of them itself computed with OR.
    "SELECT id FROM t WHERE v > (SELECT avg(w) FROM u WHERE k = 1 OR w > (SELECT avg(w) FROM u)) OR id = 1 ORDER BY id",
    # No rows give NULL, which OR, NOT and CASE treat as unknown. A count gives 0.
    "SELECT id FROM t WHERE v > (SELECT w FROM e) OR k = 1 ORDER BY id",
    "SELECT id FROM t WHERE NOT (v > (SELECT w FROM e)) ORDER BY id",
    "SELECT id, (v > (SELECT max(w) FROM e) OR k = 1) AS c FROM t ORDER BY id",
    "SELECT id FROM t WHERE (SELECT count(*) FROM e) = 0 AND k = 1 OR (SELECT count(w) FROM e) > 0 ORDER BY id",
    "SELECT id, CASE WHEN (SELECT w FROM e) IS NULL THEN 'none' ELSE 'some' END AS c FROM t ORDER BY id",
    # Empty outer input.
    "SELECT id FROM t0 WHERE v > (SELECT avg(w) FROM u) OR k = 1",
    "SELECT count(*) AS n FROM t0 WHERE v > (SELECT avg(w) FROM u) OR k = 1",
    # One row that is not an aggregate.
    "SELECT id FROM t WHERE v < (SELECT w FROM u ORDER BY w LIMIT 1) OR k = 3 ORDER BY id",
    "SELECT id, CASE WHEN k = 1 THEN (SELECT w FROM u WHERE k = 5) ELSE 0 END AS c FROM t ORDER BY id",
    "SELECT id, CASE WHEN k = 1 THEN (SELECT NULL) ELSE v END AS c FROM t ORDER BY id",
    # Correlated: each outer row, duplicates included, reads its own group. A missing
    # group counts 0 and sums to NULL.
    "SELECT id FROM t WHERE (SELECT count(*) FROM u WHERE u.k = t.k) = 0 OR v = 10 ORDER BY id",
    "SELECT id FROM t WHERE NOT ((SELECT count(*) FROM u WHERE u.k = t.k) > 0) ORDER BY id",
    "SELECT id FROM t WHERE v < (SELECT sum(w) FROM u WHERE u.k = t.k) OR v = 50 ORDER BY id",
    "SELECT id, CASE WHEN v > 10 THEN (SELECT sum(w) FROM u WHERE u.k = t.k) ELSE -1 END AS c FROM t ORDER BY id",
    "SELECT id, CASE WHEN k <> 2 THEN (SELECT count(w) FROM u WHERE u.k = t.k) END AS c FROM t ORDER BY id",
    # HAVING, ORDER BY, aggregate arguments, FILTER and join conditions.
    "SELECT k, sum(v) AS s FROM t GROUP BY k HAVING sum(v) > (SELECT avg(v) FROM t) OR k = 1 ORDER BY k",
    "SELECT id FROM t ORDER BY CASE WHEN v > (SELECT avg(v) FROM t) THEN 0 ELSE 1 END, id",
    "SELECT sum(CASE WHEN v > (SELECT avg(v) FROM t) THEN v ELSE 0 END) AS s FROM t",
    "SELECT sum(v) FILTER (WHERE v > (SELECT avg(v) FROM t) OR k = 1) AS s FROM t",
    "SELECT bool_or(v > (SELECT avg(v) FROM t) OR k = 9) AS s FROM t",
    "SELECT t.id, u.w FROM t JOIN u ON t.k = u.k AND (t.v > (SELECT avg(v) FROM t) OR u.w = 15) ORDER BY t.id",
    "SELECT DISTINCT ON (sum(CASE WHEN v > (SELECT avg(w) FROM u) THEN 1 ELSE 0 END)) k FROM t GROUP BY k ORDER BY 1, k",
    # An earlier conjunct drops the rows for which the subquery has two.
    "SELECT id FROM t WHERE k <> 2 AND v < (SELECT w FROM u WHERE u.k = t.k) ORDER BY id",
    "SELECT k, sum(v) AS s FROM t GROUP BY k HAVING k <> 2 AND sum(v) > (SELECT w FROM u WHERE u.k = t.k) ORDER BY k",
    "SELECT id FROM t QUALIFY k <> 2 AND row_number() OVER (ORDER BY id) < (SELECT w FROM u WHERE u.k = t.k) ORDER BY id",
]

# Subqueries nested through FROM: the innermost one, the one around it at each level, and the statement. x{o} is a table of the next query out.
EXISTS = "SELECT k FROM x x0 WHERE EXISTS ({sql})"
NESTED = {
    "EXISTS": ("SELECT k FROM x", "SELECT k FROM (SELECT k FROM x WHERE EXISTS ({sql})) q", EXISTS),
    "EXISTS in OR": ("SELECT k FROM x", "SELECT k FROM (SELECT k FROM x WHERE k > 2 OR EXISTS ({sql})) q", EXISTS),
    "EXISTS in ON": ("SELECT k FROM x",
                     "SELECT k FROM (SELECT x.k FROM x JOIN x b ON x.k = b.k AND EXISTS ({sql})) q", EXISTS),
    "EXISTS in LATERAL": ("SELECT k FROM x",
                          "SELECT l.k FROM x x{i}, LATERAL (SELECT k FROM x y WHERE y.k = x{i}.k AND EXISTS ({sql})) l", EXISTS),
    "correlated by equality": (
        "SELECT y.k FROM x y WHERE y.k = x{o}.k",
        "SELECT q.k FROM (SELECT x{i}.k FROM x x{i} WHERE EXISTS ({sql})) q WHERE q.k = x{o}.k AND q.k > 1", EXISTS),
    "correlated by another comparison": (
        "SELECT y.k FROM x y WHERE y.k < x{o}.k",
        "SELECT q.k FROM (SELECT x{i}.k FROM x x{i} WHERE EXISTS ({sql})) q WHERE q.k <= x{o}.k", EXISTS),
    "NOT EXISTS": ("SELECT y.k FROM x y WHERE y.k > x{o}.k",
                   "SELECT q.k FROM (SELECT x{i}.k FROM x x{i} WHERE NOT EXISTS ({sql})) q WHERE q.k = x{o}.k", EXISTS),
    "IN": ("SELECT k FROM x WHERE k > 1", "SELECT k FROM (SELECT k FROM x WHERE k IN ({sql})) q",
           "SELECT k FROM x WHERE k IN ({sql})"),
    "correlated IN": ("SELECT y.k FROM x y WHERE y.w = x{o}.w",
                      "SELECT q.k FROM (SELECT * FROM x x{i} WHERE x{i}.k IN ({sql})) q WHERE q.w = x{o}.w AND q.k > 1",
                      "SELECT k FROM x x0 WHERE k IN ({sql})"),
    "ALL": ("SELECT k FROM x WHERE k < 3", "SELECT k FROM (SELECT k FROM x WHERE k >= ALL ({sql})) q",
            "SELECT k FROM x WHERE k >= ALL ({sql})"),
    "ANY": ("SELECT k FROM x WHERE k > 1", "SELECT k FROM (SELECT k FROM x WHERE k < ANY ({sql}) OR k = 3) q",
            "SELECT k FROM x WHERE k = ANY ({sql})"),
    "one value": ("SELECT max(k) FROM x", "SELECT max(q.k) FROM (SELECT k FROM x WHERE k <= ({sql})) q",
                  "SELECT k FROM x WHERE k = ({sql})"),
    "one value in SELECT": ("SELECT min(w) FROM x", "SELECT max(q.z) FROM (SELECT ({sql}) + 0 * k AS z FROM x) q",
                            "SELECT k, ({sql}) AS z FROM x"),
}

INVALID = [  # by DuckDB as well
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
]
# Each of these would need a rewrite of its own. The error says which part cannot read the outer query.
NOT_YET = [
    ("SELECT id, (SELECT count(*) FROM u LEFT JOIN x ON x.k = u.k AND x.m > t.v) FROM t", "'t.v' in FROM"),
    ("SELECT id, (SELECT count(*) FROM u, LATERAL (SELECT 1 WHERE t.v > u.w) l) FROM t", "'t.v' in FROM"),
    ("SELECT id, l.w FROM t, LATERAL (SELECT u.w FROM u JOIN x ON x.k = u.k AND x.m > t.v) l", "'t.v' in FROM"),
    # It could mean the alias in the query between the two.
    ("SELECT id FROM t WHERE EXISTS (SELECT u.w AS id FROM u WHERE EXISTS (SELECT 1 FROM x WHERE x.m < id))", "'id' from more than one query"),
    ("SELECT id, (WITH c AS (SELECT * FROM u WHERE u.k = t.k) SELECT count(*) FROM c) FROM t", "'t.k' in a common table expression"),
    ("SELECT id, z FROM t, LATERAL (VALUES (t.k), (t.v)) l(z)", "'t.k' in VALUES"),
    ("SELECT id, (VALUES (1) ORDER BY t.v) FROM t", "'t.v' in VALUES"),
    ("SELECT id, (SELECT u.w FROM u WHERE u.k = 1 UNION ALL SELECT 1 WHERE false ORDER BY t.v) FROM t", "'t.v' in a set operation"),
    ("SELECT id FROM t WHERE k IN (VALUES (t.v))", "'t.v' in VALUES"),
    ("SELECT a.id, l.w FROM t a, x b JOIN LATERAL (SELECT u.w FROM u WHERE u.k = a.k AND u.w > b.m) l ON true", "'a.k' from a table before the comma; write CROSS JOIN"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY u.k + t.k LIMIT 1) FROM t", "in GROUP BY"),
    ("SELECT id, (SELECT u.k + t.k FROM u WHERE u.k < t.k GROUP BY ALL LIMIT 1) FROM t", "in GROUP BY"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY ALL HAVING count(*) >= t.v) FROM t", "GROUP BY ALL with an outer column in HAVING"),
    ("SELECT id, (SELECT count(*) FROM u WHERE u.k < t.k GROUP BY ROLLUP (u.n) LIMIT 1) FROM t", "GROUPING SETS"),
    ("SELECT id, (SELECT DISTINCT ON (k) count(*) FROM u WHERE u.k < t.k) FROM t", "DISTINCT ON"),
    ("SELECT id, (SELECT rank() OVER (ORDER BY sum(u.w * t.v)) FROM u WHERE u.k = t.k) FROM t", "window function"),
    ("SELECT id, (SELECT rank() OVER o FROM u WHERE u.k = t.k WINDOW o AS (ORDER BY w) LIMIT 1) FROM t", "WINDOW"),
    ("SELECT id, (SELECT row_number() OVER () AS k QUALIFY k = 1) FROM t", "QUALIFY"),
    # DuckDB reads t.v here and not the alias.
    ("SELECT id, l.v FROM t, LATERAL (SELECT u.w AS v FROM u WINDOW o AS (PARTITION BY v) QUALIFY count(*) OVER o = 1) l", "QUALIFY"),
    # An aggregate of outer columns alone belongs to the outer query, also behind an alias.
    ("SELECT id, (SELECT t.v AS a FROM u WHERE u.k < t.k HAVING sum(a) > 0) FROM t", "belongs to the outer query"),
    ("SELECT id, l.n FROM t JOIN LATERAL (SELECT k, w AS n FROM u WHERE u.w > t.v) l USING (k)", "LATERAL join with USING"),
    ("SELECT id, l.n FROM t NATURAL JOIN LATERAL (SELECT k, w AS n FROM u WHERE u.w > t.v) l", "USING or NATURAL"),
    ("SELECT id, x.m FROM t, LATERAL (SELECT u.k FROM u WHERE u.k < t.k) l FULL JOIN x ON x.k = l.k", "RIGHT or FULL JOIN"),
    ("SELECT x.m FROM t, LATERAL (SELECT u.k FROM u WHERE u.k < t.k) l RIGHT SEMI JOIN x ON x.k = l.k", "RIGHT or FULL JOIN"),
    ("SELECT a.id FROM t a CROSS JOIN (x b JOIN LATERAL (SELECT 1 FROM u WHERE u.k = a.k AND u.w > b.m) l ON true)", "'a.k' from a table outside the parentheses"),
]
# DuckDB reads t.v in each of these, although v is also an alias right there. The alias would give another answer without an error.
# Beside each is whether it finds a row with the alias.
HIDING = [
    ("SELECT u.w AS v FROM u GROUP BY u.w HAVING max(v) > 100", True),
    ("SELECT u.w AS v FROM u QUALIFY row_number() OVER (ORDER BY u.w) < 2 AND v > 20", False),
    ("SELECT u.w AS v FROM u WINDOW o AS (PARTITION BY v) QUALIFY count(*) OVER o > 3", False),
    ("SELECT u.w AS v FROM u WINDOW o AS (PARTITION BY v), p AS (o) QUALIFY count(*) OVER p > 3", False),
    ("SELECT 1 FROM (SELECT u.w AS v FROM u GROUP BY u.w HAVING max(v) > 100) s", True),
    ("SELECT 1 FROM (SELECT u.w AS v FROM u QUALIFY row_number() OVER (ORDER BY u.w) < 2 AND v > 20) s", False),
    ("SELECT 1 FROM (SELECT u.w AS v FROM u WINDOW o AS (PARTITION BY v) QUALIFY count(*) OVER o > 3) s", False),
    ("SELECT 1 FROM (SELECT u.k AS v FROM u GROUP BY v QUALIFY count(*) OVER () < 9 AND max(v) > 3) s", True),
    ("WITH c AS (SELECT u.w AS v FROM u GROUP BY u.w HAVING max(v) > 100) SELECT * FROM c", True),
    ("SELECT u.w AS v FROM u GROUP BY u.w HAVING max(v) > 100 UNION ALL SELECT 1 WHERE false", True),
    ("SELECT 1 FROM x WHERE x.k IN (SELECT u.k AS v FROM u GROUP BY u.k HAVING max(v) > 1)", True),
    ("SELECT 1 FROM x WHERE EXISTS (SELECT u.w AS v FROM u WHERE u.k = x.k GROUP BY u.w HAVING max(v) > 100)", True),
    # An alias that reads the alias v.
    ("SELECT u.w AS v, max(v + 1) AS b FROM u GROUP BY u.w HAVING b > 100", True),
    ("SELECT u.w AS v, v + 1 AS b FROM u QUALIFY row_number() OVER (ORDER BY u.w) < 2 AND b > 20", False),
    ("SELECT 1 FROM (SELECT u.w AS v, max(v + 1) AS b FROM u GROUP BY u.w HAVING b > 100) s", True),
    # HAVING also takes an alias before a column that is not grouped, here w.
    ("SELECT u.k AS v, max(v + 1) AS w FROM u GROUP BY u.k HAVING w > 100", False),
    ("SELECT q.k AS v, * REPLACE (max(v + 1) AS w) FROM (SELECT k, w FROM u) q GROUP BY q.k HAVING w > 100", False),
    ("SELECT q.k AS v, * REPLACE (max(v + 1) AS w) FROM (SELECT k, w FROM u) q GROUP BY ALL HAVING w > 100", False),
    ("SELECT q.k AS v, * EXCLUDE (w), max(v + 1) AS w FROM (SELECT k, w FROM u) q GROUP BY ALL HAVING w > 100", False),
]
# The name can also be an alias of the outer query, or a column that its GROUP BY has taken away.
HIDING_OUTSIDE = [
    "SELECT v + 1 AS z, (SELECT count(*) FROM {having}) AS n FROM t",
    "SELECT id, v + 1 AS z FROM t WHERE EXISTS (SELECT 1 FROM {having})",
    "SELECT id, row_number() OVER () AS v, v AS z FROM t WHERE EXISTS (SELECT 1 FROM {having})",
    "SELECT id, v + 1 AS z FROM t WHERE id IN (SELECT k FROM u WHERE u.k = t.k AND EXISTS (SELECT 1 FROM {having}))",
    "SELECT id FROM t WHERE EXISTS (SELECT u.w AS z FROM u WHERE u.k = t.k AND EXISTS (SELECT 1 FROM {having}))",
    "SELECT id, v + 1 AS z FROM t QUALIFY row_number() OVER () > (SELECT count(*) FROM {having})",
    "SELECT id, v + 1 AS z FROM t ORDER BY (SELECT count(*) FROM {having}), id",
    "SELECT k, max(v) AS z, (SELECT count(*) FROM {having}) AS n FROM t GROUP BY k",
    "SELECT k, (SELECT count(*) FROM {having}) AS n FROM (SELECT k, v AS z FROM t) q GROUP BY ALL",
]
# A second row of a value fails the query. u has several rows, and two for k = 2.
SECOND_ROW = [
    "SELECT id FROM t WHERE v > 1000 OR k = (SELECT k FROM u)",
    "SELECT CASE WHEN id = 1 THEN (SELECT k FROM u) ELSE 0 END FROM t",
    "SELECT CASE WHEN k = 2 THEN (SELECT w FROM u WHERE u.k = t.k) ELSE 0 END FROM t",
    "SELECT id FROM t WHERE v = 0 OR v > (SELECT w FROM u WHERE u.k = t.k)",
    # Row 4 has a NULL in v, which makes the result NULL whatever the subquery gives.
    "SELECT CASE WHEN k = 2 THEN v + (SELECT w FROM u WHERE u.k = t.k) ELSE 0 END FROM t WHERE id = 4",
    "SELECT id FROM t WHERE id = 4 AND (k = 9 OR v IN (1, (SELECT k FROM u)))",
    # No row needs a value that has two, but the subquery is read before the expression.
    "SELECT CASE WHEN v > 1000 THEN (SELECT k FROM u) ELSE 0 END FROM t",
    "SELECT CASE WHEN k <> 2 THEN (SELECT w FROM u WHERE u.k = t.k) ELSE 0 END FROM t",
    "SELECT CASE k WHEN 2 THEN 0 ELSE (SELECT w FROM u WHERE u.k = t.k) END FROM t",
    "SELECT if(v > 1000, (SELECT k FROM u), 0) FROM t",
    "SELECT coalesce(id, (SELECT k FROM u)) FROM t",
    "SELECT id FROM t WHERE id > 0 OR k = (SELECT k FROM u)",
    "SELECT id FROM t WHERE k = 2 OR v > (SELECT w FROM u WHERE u.k = t.k)",
    "SELECT k <> 2 AND v > (SELECT w FROM u WHERE u.k = t.k) FROM t",
    "SELECT CASE WHEN k = 1 THEN sum((SELECT w FROM u WHERE u.k = t.k)) OVER () END FROM t",
]

# Values that the rows of key 2 cannot have: 200 is no TINYINT, and 'no' is no number. Nobody asks for them.
ASKED = ["sum(CAST(x AS TINYINT))", "min(CAST(s AS INTEGER))", "sum(x) + max(CAST(x AS TINYINT))", "max(1000 // (x - 200))", "max(abs(1000 % (x - 200)))",
         "count(*) FILTER (WHERE CAST(x AS TINYINT) > 4)", "sum(CASE WHEN x > 4 THEN CAST(x AS TINYINT) END)", "string_agg(s, ',' ORDER BY CAST(x AS TINYINT) DESC)",
         "count(DISTINCT CAST(x AS TINYINT))", "sum(DISTINCT CAST(s AS INTEGER))", "median(CAST(x AS TINYINT))", "len(list(CAST(x AS TINYINT)))",
         "arg_max(s, CAST(x AS TINYINT))", "arg_max(CAST(s AS INTEGER), x)"]
# Three values of each type. The last one is what stands for NULL in a join key.
TYPED = {"TINYINT": ("1", "0"), "UBIGINT": ("1", "0"), "DOUBLE": ("'NaN'", "0"), "BOOLEAN": ("true", "false"), "VARCHAR": ("'x'", "''"),
         "BLOB": ("'x'", "''"), "DATE": ("'1970-01-02'", "'1970-01-01'"), "TIMESTAMP_NS": ("'1970-01-02 00:00:00'", "'1970-01-01 00:00:00'"),
         "TIME": ("'00:00:01'", "'00:00:00'"), "DECIMAL(12, 2)": ("1", "0"), "STRUCT(a BIGINT)": ("{'a': 1}", "{'a': 0}"), "BIGINT[]": ("[1]", "[]")}


def start(file, tables, more=()):
    file.whole = "int64"
    for name, (columns, rows) in tables.items():
        file.table(name, columns, rows)
    for statement in more:
        file.statement(statement)


def values(file):
    start(file, TABLES, MORE)
    for query in VALUES:
        file.query(query)
    # DuckDB has no correlated IN with several columns. (k, v + 5) is among the rows of u with the same k only for rows 1 and 7.
    for condition, ids in (("(k, v + 5) IN (SELECT u.k, min(u.w) FROM u WHERE u.k <= t.k GROUP BY u.k)", [1, 7]),
                           ("(k, v + 5) NOT IN (SELECT u.k, u.w FROM u WHERE u.k <= t.k AND u.w > 0)", [2, 3, 5, 6])):
        file.query(f"SELECT id FROM t WHERE {condition}", ["id int64"], [(i,) for i in ids])
    for query, ids in ROW_NUMBERS:
        file.query(f"SELECT id FROM ({query.format(last=LAST)}) q", ["id int64"], [(i,) for i in ids])


def lateral(file):
    start(file, TABLES, MORE)
    for query in LATERAL:
        file.query(query)
    for subquery, inner, outer, ids in LEVELS:
        sql = "SELECT k AS z FROM x"
        for i in range(24, 0, -1):
            sql = f"SELECT x{i}.k AS z FROM x x{i}, LATERAL ({subquery.format(sql=sql, i=i)}) l WHERE {inner.format(i=i, o=i - 1)}"
        file.query(f"SELECT DISTINCT id FROM (SELECT x0.k AS id, x0.k AS z FROM x x0, LATERAL ({subquery.format(sql=sql, i=0)}) l WHERE {outer})",
                   ["id int64"], [(i,) for i in ids])


def further_in(file):
    start(file, FURTHER_IN)
    for inner in INNER:
        for more in ("", " AND u.g = t.g", " AND u.v <> t.v"):
            file.query(f"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE {inner}{more})")
            file.query(f"SELECT id, (SELECT count(*) FROM u WHERE {inner}{more}) AS c FROM t")
            file.query(f"SELECT id FROM t WHERE v NOT IN (SELECT u.v FROM u WHERE u.v IS NOT NULL AND {inner}{more})")
        file.query(f"SELECT id, l.n FROM t, LATERAL (SELECT count(*) AS n FROM u WHERE {inner}) l")
        file.query(f"SELECT id, (SELECT sum(y) FROM (SELECT u.v AS y FROM u WHERE {inner}) q) AS s FROM t")
    for query in PLACES:
        file.query(query)

    def level(n):
        """Each level reads all queries around it. Planning again at each of them would double the work with each level."""
        inner = f" AND EXISTS ({level(n + 1)})" if n < 9 else ""
        reads = " AND ".join(f"u{n}.v >= u{i}.v - {n + i}" for i in range(n))
        return f"SELECT 1 FROM u u{n} WHERE u{n}.v >= t.v - 9 AND u{n}.g = t.g" + (f" AND {reads}" if reads else "") + inner
    file.query(f"SELECT id FROM t WHERE EXISTS ({level(0)})")


def in_expressions(file):
    start(file, IN_EXPRESSIONS, ["CREATE TABLE e AS SELECT * FROM u WHERE false", "CREATE TABLE t0 AS SELECT * FROM t WHERE false"])
    for query in EXPRESSIONS:
        file.query(query)
    for statement in ("CREATE TABLE m AS SELECT * FROM t", "DELETE FROM m WHERE v > (SELECT avg(v) FROM t) OR k = 1",
                      "UPDATE m SET v = CASE WHEN v IS NULL THEN (SELECT max(w) FROM u) ELSE v END WHERE id = 3 OR v IS NULL AND (SELECT count(*) FROM u) = 4"):
        file.statement(statement)
        file.query("SELECT id, v FROM m")
    file.query("SELECT k, sum(sum(v)) OVER (ORDER BY sum(CASE WHEN v > (SELECT avg(w) FROM u) THEN 1 ELSE 0 END), k) AS s FROM t GROUP BY k ORDER BY k")
    condition = "id = 0"
    for level in range(40):
        condition = f"({condition} {'AND' if level % 2 else 'OR'} v > (SELECT w FROM u WHERE u.k = {1 + 4 * (level % 2)}))"
    file.query(f"SELECT id FROM t WHERE {condition} OR id = 1 ORDER BY id")


def nested(file):
    file.table("x", {"k": "BIGINT", "w": "BIGINT"}, [(1, 3), (2, 1), (3, 2), (None, 2)])
    for sql, level, statement in NESTED.values():
        sql = sql.format(o=3)
        for i in range(3, 0, -1):
            sql = level.format(sql=sql, i=i, o=i - 1)
        file.query(statement.format(sql=sql))


def asked(file):
    """Only the keys of the outer query are computed, or all of them where nothing can fail. With one outer row, the estimates alone decide for the
    first. With many, they decide against it."""
    file.table("b", {"k": "BIGINT", "x": "BIGINT", "s": "VARCHAR"}, [(1, 4, "4"), (2, 200, "no"), (1, 5, "5"), (3, 7, "7")])
    file.statement("CREATE TABLE without_2 AS SELECT * FROM b WHERE k <> 2")
    for name, count in (("one", 1), ("many", 500)):
        file.statement(f"CREATE TABLE {name} AS SELECT i::BIGINT AS id, (1 + 2 * (i % 2))::BIGINT AS k FROM range({count}) t(i)")
        queries = [f"SELECT DISTINCT k, (SELECT {value} FROM b WHERE b.k = o.k) AS v FROM {name} o" for value in ASKED]
        # Where a row without a match has no value, as in WHERE, the engine joins in another way.
        queries += [f"SELECT k, count(*) AS n FROM {name} o WHERE (SELECT {value} FROM b WHERE b.k = o.k) IS NOT NULL GROUP BY k" for value in ASKED]
        queries.append("SELECT DISTINCT k, (SELECT count(*) FROM b WHERE b.k = o.k + 2 HAVING sum(CAST(x AS TINYINT)) > 1) AS v, "
                       f"(SELECT count(CAST(s AS INTEGER)) FROM b WHERE b.k = o.k + 2) AS n FROM {name} o")
        for query in queries:
            # DuckDB fails, so it gets a table without these rows.
            file.query(query, duckdb=query.replace("FROM b ", "FROM without_2 b "))
    file.refused("Invalid", "cast overflow", "SELECT (SELECT sum(CAST(x AS TINYINT)) FROM b WHERE b.k = o.k + 1) FROM many o")


def types(file):
    """An outer column that is no key, of each type."""
    start(file, {"u": TABLES["u"]})
    for i, (kind, (first, last)) in enumerate(TYPED.items()):
        file.statement(f"CREATE TABLE o{i} AS SELECT i::BIGINT AS id, c FROM (VALUES (1, {first}::{kind}), (2, NULL), (3, {last}::{kind})) t(i, c)")
        file.query(f"SELECT id, (SELECT count(*) FROM u WHERE u.w < 40 AND o.c IS NOT NULL) AS n FROM o{i} o")
        file.query(f"SELECT id, (SELECT count(*) FROM u WHERE u.w < 40 AND o.c IS NOT DISTINCT FROM (SELECT c FROM o{i} WHERE id = 3)) AS n FROM o{i} o")
    # A declared key lets the planner group before the join. The outer list is still a constant.
    file.statement("CREATE TABLE ts AS SELECT * FROM (VALUES (1::BIGINT, 1::BIGINT, [1::BIGINT, 2]), (2, 2, NULL), (3, NULL, [3])) v(id, k, arr)")
    file.statement("CREATE TABLE fact AS SELECT i % 10 AS fk, i % 5 AS fv FROM range(200) t(i)")
    file.statement("CREATE TABLE dim AS SELECT i AS dk, i AS dm FROM range(10) t(i)")
    file.key("dim", "dk")
    file.query("SELECT id, (SELECT ts.arr FROM fact f JOIN dim ON f.fk = dim.dk WHERE f.fv <= ts.k GROUP BY dim.dk, dim.dm ORDER BY dim.dk LIMIT 1) AS a FROM ts")


def aliases(file):
    """An alias of a subquery beside other names that look like it."""
    start(file, IN_EXPRESSIONS)
    # Both filters read the subquery of n and look alike, but the names of the fields differ. DuckDB has other names.
    small, large = (f"count(*) FILTER (WHERE typeof({{'a': n}}::STRUCT({name} INT)) = 'STRUCT(a INTEGER)')" for name in "aA")
    for first, second, answer in ((small, large, (1, 1, 0)), (large, small, (1, 0, 1))):
        file.query(f"SELECT (SELECT 1) AS n, {first} AS x, {second} AS y", ["n int64", "x int64", "y int64"], [answer])
    file.query(f"SELECT {small} AS x, {large} AS y FROM (VALUES (1)) t(n)", ["x int64", "y int64"], [(1, 0)])
    # A window over a group key that is a subquery.
    n, t = "(SELECT max(v) FROM (VALUES (1, 100), (2, 100), (3, 50)) u(j, v) WHERE u.j = t.k) AS n", "(VALUES (1, 10), (1, 20), (2, 30), (3, 5)) t(k, x)"
    file.query(f"SELECT {n}, max(x) AS s, rank() OVER (ORDER BY n) AS r FROM {t} GROUP BY n")
    file.query(f"SELECT {n}, max(n) AS s, sum(s) OVER (ORDER BY n + 1) = max(n) + sum(max(n)) OVER (ORDER BY n + 1) - max(n) AS r FROM {t} GROUP BY n")
    file.query(f"SELECT {n}, max(x) AS s, rank() OVER (PARTITION BY n ORDER BY max(n)) AS r FROM {t} GROUP BY n")
    file.query(f"SELECT {n}, sum(count(*)) OVER w > 1 AS r FROM {t} GROUP BY n WINDOW w AS (ORDER BY n)")
    # This one only looks like the key. The name of its field differs, so it is false for both rows.
    small, large = (f"typeof({{'a': n}}::STRUCT({name} INT)) = 'STRUCT(a INTEGER)'" for name in "aA")
    file.query(f"SELECT (SELECT 1) AS n, {small} AS k, i, rank() OVER (ORDER BY {large} AND i = 2) AS r FROM (VALUES (1), (2)) t(i) GROUP BY k, i",
               ["n int64", "k boolean", "i int64", "r int64"], [(1, True, 1, 1), (1, True, 2, 1)])
    # The table has a column current_date, so with quotes and without, the name means that one.
    for names, first in ((("current_date", '"current_date"', 't."current_date"'), 2001), (("i", "t.i", "T.I"), 2)):
        for one in file.all(key=names, name=names):
            file.query(f"SELECT (SELECT 1) AS n, {one['key']} + n AS a, {one['name']} + n AS b FROM (VALUES (2000, 1), (2001, 2)) t(\"current_date\", i) GROUP BY a, n",
                       ["n int64", "a int64", "b int64"], [(1, first + i, first + i) for i in range(2)])
    # Without such a column, the name in quotes is unknown.
    file.refused("Invalid", "current_date", 'SELECT (SELECT 1) AS n, max(n + year(current_date)), min(n + year("current_date"))')
    file.refused("Invalid", "unknown column: current_date", 'SELECT (SELECT 1) AS n, year(current_date) + n AS a, year("current_date") + n AS b GROUP BY a, n')
    file.query("SELECT lateral.id, lateral.k lateral FROM t lateral WHERE lateral.id = 3", ["id int64", "lateral int64"], [(3, 2)])


def refused(file):
    start(file, TABLES, MORE)
    for query, message in INVALID:
        file.refused("Invalid", message, query)
    for query, message in NOT_YET:
        file.refused("NotImplemented", message, query)
    for i, (subquery, found) in enumerate(HIDING):
        file.refused("NotImplemented", "'v' is both an alias" if i else "'v' here, belongs to the outer query", f"SELECT id FROM t WHERE EXISTS ({subquery})")
        # Without a column of that name around it, the alias is all that it can be.
        file.query(f"SELECT k FROM x WHERE EXISTS ({subquery})", ["k int64"], [(1,), (2,), (3,)] if found else [])
    for query in HIDING_OUTSIDE:
        file.refused("NotImplemented", "'z' is both an alias", query.format(having="(SELECT u.w AS z FROM u GROUP BY u.w HAVING max(z) > 100) s"))
    # A LATERAL subquery can see t here, although it cannot read it. The derived table s cannot see t, and so neither can the LATERAL subquery inside it.
    groups = "SELECT u.w AS v FROM u GROUP BY u.w HAVING max(v) > 100"
    file.refused("NotImplemented", "'v' is both an alias", f"SELECT t.id FROM t, x JOIN LATERAL ({groups}) l ON true")
    file.query(f"SELECT count(*) AS n FROM t, (SELECT x.k FROM x, LATERAL ({groups}) i) s JOIN LATERAL (SELECT s.k) l ON true", ["n int64"], [(7 * 3 * 2,)])
    # Planning each level again to find the mistake would take a million times as long at the end.
    chain = "".join(f", LATERAL (SELECT max(w) AS m FROM u WHERE u.k < t.k + {i}) l{i}" for i in range(20))
    file.refused("Invalid", "unknown column: missing", f"SELECT t.id FROM t, LATERAL (SELECT missing FROM u WHERE u.k = t.k) l{chain} WHERE t.id = 1 AND l3.m > 0")
    # A view does not see the names of the statement around it.
    for statement in ("CREATE TABLE behind AS SELECT 1 AS k, 2 AS other", "CREATE VIEW broken AS SELECT k FROM behind", "CREATE OR REPLACE TABLE behind AS SELECT 2 AS other"):
        file.statement(statement)
    file.refused("Invalid", "unknown column: k", "SELECT id, (SELECT count(*) FROM broken) FROM t")


def second_row(file):
    start(file, IN_EXPRESSIONS)
    for query in SECOND_ROW:
        file.refused("Invalid", "scalar subquery returned more than one row", query)
    for item in ("w FROM u WHERE u.k <= t.k", "t.v FROM u WHERE u.k <= t.k GROUP BY ALL"):
        file.refused("Invalid", "more than one row", f"SELECT id, (SELECT {item}) AS a FROM t")
    # No row of t with k = 1 has two matches, so no row fails.
    file.query("SELECT id, (SELECT w FROM u WHERE u.k <= t.k) AS a FROM t WHERE k = 1")


FILES = {"values": values, "lateral": lateral, "further_in": further_in, "in_expressions": in_expressions, "nested": nested, "asked": asked, "types": types,
         "aliases": aliases, "refused": refused, "second_row": second_row}
