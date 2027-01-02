"""EXCLUDE and REPLACE behind a star, queries that begin with FROM, TABLE, UNION BY NAME, and the words of these as names."""
import functools

SETUP = ["CREATE TABLE t (k BIGINT, v BIGINT)", "INSERT INTO t VALUES (1, 10), (2, 20), (3, NULL)", "CREATE TABLE one AS SELECT 1::BIGINT AS k",
         "CREATE TABLE u (k BIGINT, w BIGINT, n VARCHAR)", "INSERT INTO u VALUES (1, 100, 'x'), (2, 200, 'y'), (5, 500, NULL)"]

STARS = [
    "SELECT * EXCLUDE (k) FROM u ORDER BY w",
    "SELECT * EXCLUDE k FROM t ORDER BY v",
    'SELECT * EXCLUDE (K, "W") FROM u ORDER BY n',
    "SELECT * EXCLUDE k, w AS k FROM u WHERE k = 1",
    "SELECT u.* EXCLUDE (k), t.v FROM t JOIN u ON t.k = u.k ORDER BY w",
    # A qualifier removes one table's column; a bare name removes it from every table.
    "SELECT * EXCLUDE (u.k) FROM t JOIN u ON t.k = u.k WHERE w = 100",
    "SELECT * EXCLUDE (k) FROM t JOIN u ON t.k = u.k WHERE w = 100",
    "SELECT * EXCLUDE (k) FROM t JOIN u USING (k) WHERE w = 100",
    # USING shows one merged k. It goes only when both of the columns behind it do.
    "SELECT * EXCLUDE (u.k) FROM t LEFT JOIN u USING (k) WHERE t.k = 3",
    "SELECT * EXCLUDE (t.k, u.k) FROM t JOIN u USING (k) WHERE w = 100",
    "SELECT * EXCLUDE (u.k) FROM (SELECT k, v FROM t) JOIN u USING (k) WHERE w = 100",
    "SELECT * EXCLUDE (t.k, u.k) FROM (SELECT 99 AS k), (t JOIN u USING (k)) WHERE w = 100",
    "SELECT * EXCLUDE (t.k, u.k, one.k) FROM t JOIN u USING (k) JOIN one USING (k)",
    # A star may select nothing when something else is selected.
    "SELECT * EXCLUDE (k), 7 AS x FROM one",
    "SELECT one.* EXCLUDE (k), 7 AS x FROM one",
    'SELECT * EXCLUDE ("a.b".c, a."b.c") FROM (SELECT 1 AS c, 2 AS d) "a.b", (SELECT 3 AS "b.c", 4 AS e) a',
    "SELECT * REPLACE (sum(w) AS w) FROM (SELECT w FROM u) z",
    "SELECT DISTINCT * EXCLUDE (w, n) FROM u ORDER BY k",
    "SELECT * EXCLUDE (n), count(*) AS c FROM u GROUP BY ALL ORDER BY k",
    # REPLACE keeps the column's place, and its expression reads the input columns.
    "SELECT * REPLACE (w + 1 AS w) FROM u WHERE k = 1",
    "SELECT * REPLACE w + 1 AS w FROM u WHERE k = 1",
    "SELECT * REPLACE (k + 1 AS k, k * 10 AS W) FROM u WHERE k = 2",
    "SELECT * EXCLUDE (n) REPLACE (coalesce(v, 0) AS v) FROM (SELECT t.*, n FROM t LEFT JOIN u USING (k)) z ORDER BY k",
    "SELECT u.* REPLACE (upper(n) AS n) FROM u WHERE n = 'x'",
    "SELECT * REPLACE (max(w) OVER () AS w) FROM u ORDER BY k",
    "SELECT * REPLACE ((SELECT max(v) FROM t) AS w) FROM u WHERE k = 5",
    "SELECT * REPLACE (n LIKE 'x!%' ESCAPE '!' AS n) FROM u WHERE k = 1",
    "SELECT k FROM t WHERE k IN (SELECT * EXCLUDE (w, n) FROM u) ORDER BY k",
]
FROM_FIRST = [
    "SELECT k FROM t WHERE EXISTS (SELECT u.* FROM u WHERE u.k = t.k) ORDER BY k",
    "SELECT k FROM t WHERE EXISTS (SELECT * EXCLUDE (n) FROM u WHERE w > 200) ORDER BY k",
    "FROM t ORDER BY k",
    "FROM t WHERE k > 1 ORDER BY k DESC LIMIT 1",
    "FROM t SELECT v WHERE k = 1",
    "FROM t SELECT DISTINCT k % 2 AS odd ORDER BY odd",
    "FROM t SELECT k % 2 AS odd, count(*) AS c GROUP BY 1 HAVING count(*) > 1",
    "FROM t a JOIN u b ON a.k = b.k SELECT a.v, b.w ORDER BY 1",
    "FROM t AS a, u SELECT count(*) AS c",
    "FROM (FROM u) z SELECT z.w WHERE z.k = 5",
    "FROM (VALUES (1, 'a')) z(p, q)",
    "WITH c AS (FROM t WHERE k = 2) FROM c",
    "FROM t SELECT k UNION ALL FROM u SELECT k ORDER BY k LIMIT 2",
    "SELECT (FROM u SELECT max(w)) AS m, 1 IN (FROM u SELECT k) AS i, EXISTS (FROM u WHERE k = 9) AS e",
    "SELECT k FROM t WHERE EXISTS (FROM u WHERE u.k = t.k) ORDER BY k",
    "SELECT k FROM t WHERE k > ANY (FROM u SELECT k) ORDER BY k",
    "TABLE t ORDER BY k LIMIT 1",
    "TABLE t UNION ALL TABLE t ORDER BY k LIMIT 2",
    "WITH c AS (TABLE t) SELECT count(*) AS n FROM (TABLE c) z",
    "SELECT k FROM u WHERE k IN (TABLE one) ORDER BY k",
]
BY_NAME = [
    "SELECT k, v FROM t UNION ALL BY NAME SELECT w, k FROM u ORDER BY k, v, w",
    "SELECT 1 AS a, 'x' AS b UNION BY NAME SELECT 'x' AS b, 1 AS a",
    "SELECT 1 AS a, 'x' AS b UNION DISTINCT BY NAME SELECT 'y' AS B, 1 AS A ORDER BY b",
    "SELECT a::DECIMAL(9,1) AS a FROM (SELECT 1 AS a UNION ALL BY NAME SELECT 2.5 AS a) z ORDER BY a",
    # A missing column is NULL of the other side's type.
    "SELECT 1 AS a UNION ALL BY NAME SELECT DATE '2024-01-02' AS d ORDER BY a",
    "SELECT 1 AS a UNION ALL BY NAME SELECT 2 AS b UNION ALL SELECT 3, 4 ORDER BY 1, 2",
    "SELECT 1 AS a UNION ALL BY NAME SELECT 2 AS b UNION ALL BY NAME SELECT 3 AS c ORDER BY a, b, c",
    "SELECT NULL AS a UNION ALL BY NAME SELECT 'x' AS a, 1 AS b ORDER BY b",
]

# A constant in INSERT gets the type of its column. An empty star shifts what is written after it, so the third item is not the third column.
INSERTS = [
    ("a BIGINT, b BIGINT, c VARCHAR", "SELECT t.*, 'x', t.* EXCLUDE (k, v) FROM t"), ("a VARCHAR, b BIGINT, c BIGINT", "SELECT t.* EXCLUDE (k, v), 'x', t.* FROM t"),
    ("a BIGINT, b BIGINT", "SELECT t.* EXCLUDE (k, v), k, NULL, t.* EXCLUDE (k, v) FROM t"), ("a DATE, b BIGINT, c BIGINT", "SELECT NULL, t.* FROM t"),
    ("a BIGINT, b BIGINT, c DATE", "SELECT t.*, NULL FROM t"), ("a DATE, b BIGINT, c BIGINT, d DATE", "SELECT '2024-01-02', t.*, '2024-01-03' FROM t"),
    ("a DATE, b DATE", "SELECT NULL, t.* EXCLUDE (k, v), '2024-01-03' FROM t"), ("a BIGINT, b DATE", "SELECT one.*, NULL FROM one")]

ERRORS = {
    "'nope' in EXCLUDE": ["SELECT * EXCLUDE (nope) FROM u"], "'w' in EXCLUDE": ["SELECT t.* EXCLUDE (w) FROM t JOIN u USING (k)"], "'nope' in REPLACE": ["SELECT * REPLACE (1 AS nope) FROM u"],
    "is listed twice": ["SELECT * EXCLUDE (k, K) FROM u", "SELECT * REPLACE (1 AS k, 2 AS k) FROM u", "SELECT * EXCLUDE (k) REPLACE (1 AS k) FROM u"],
    "SELECT list cannot be empty": ["SELECT * EXCLUDE (k, v) FROM t", "SELECT t.* EXCLUDE (k, v) FROM t"], "unknown table qualifier in z": ["SELECT z.* EXCLUDE (k) FROM t"],
    # A column the planner added is not one the user can name.
    "SELECT * with no visible columns": ["SELECT * EXCLUDE (__one)"],
    "'t.k' must appear in the GROUP BY": ["SELECT * REPLACE (sum(v) AS v) FROM t", "SELECT *, count(*) FROM t"], "'t.v' must appear in the GROUP BY": ["FROM t GROUP BY k"],
    "expected identifier": ["SELECT * EXCLUDE () FROM t", "FROM"], "expected keyword as": ["SELECT * REPLACE (k + 1) FROM t"],
    # DuckDB replaces the first k and drops the other one without a word.
    "'k' in REPLACE": ["SELECT * REPLACE (9 AS k) FROM t JOIN u ON t.k = u.k"],
    "unexpected token after statement: 'FROM'": ["FROM t SELECT k FROM u"], "unexpected token after statement: 'WHERE'": ["TABLE t WHERE k = 1"], "unexpected token": ["FROM t SELECT"],
    "more than once": ["SELECT 1 AS a, 2 AS a UNION ALL BY NAME SELECT 3 AS a", "SELECT 1 AS a UNION BY NAME SELECT 3 AS a, 4 AS A",
                       "(SELECT 1 AS a, 2 AS a LIMIT 1) UNION ALL BY NAME SELECT 3 AS a", "(SELECT 1 AS a, 1 AS a LIMIT 1) UNION ALL BY NAME SELECT 3 AS a",
                       "SELECT 1 AS a UNION BY NAME (WITH x AS (SELECT 1) SELECT 2 AS b, 3 AS b)"],
    "BY NAME": ["SELECT 1 AS a EXCEPT BY NAME SELECT 1 AS a", "SELECT 1 AS a INTERSECT BY NAME SELECT 1 AS a"],
    "same number of columns": ["SELECT 1 AS a UNION ALL SELECT 1 AS a, 2 AS b"]}


def answers(queries, file):
    for statement in SETUP:
        file.statement(statement)
    for query in queries:
        file.query(query, whole="int64")


def stars(file):
    answers(STARS, file)
    # EXCLUDE keeps a merged column with a source left. DuckDB moves k to the place of the column that is left.
    for query in ("SELECT * EXCLUDE (t.k) FROM t JOIN u USING (k) WHERE w = 100", "SELECT * EXCLUDE (t.k, u.k) FROM t JOIN u USING (k) JOIN one USING (k)"):
        file.query(query, ["k int64", "v int64", "w int64", "n utf8"], [(1, 10, 100, "x")])


def inserts(file):
    answers([], file)
    for number, (columns, query) in enumerate(INSERTS):
        file.statement(f"CREATE TABLE d{number} ({columns})")
        file.statement(f"INSERT INTO d{number} {query} WHERE k = 1")
        file.query(f"SELECT * FROM d{number}")
    for statement in ("CREATE VIEW big AS FROM u WHERE w > 100", "CREATE TABLE copy AS TABLE t", "INSERT INTO copy FROM t WHERE k = 1"):
        file.statement(statement)
    file.query("FROM big SELECT k ORDER BY k")
    file.query("FROM copy ORDER BY k, v")


def words(file):
    """Other engines reserve some of these words, so DuckDB does not take part."""
    file.duckdb = None
    for word in ("exclude", "replace", "table", "by", "name"):
        file.statement(f"CREATE TABLE of_{word} ({word} BIGINT, b BOOLEAN)")
        file.statement(f"INSERT INTO of_{word} VALUES (1, true), (2, false)")
        for query in (f"SELECT {word} FROM w WHERE {word} > 1", f"SELECT w.{word} FROM w WHERE ({word} IS NOT NULL) AND ({word} + 1 = 3)", f"SELECT 2 AS {word}",
                      f"SELECT {word} FROM w WHERE NOT b AND ({word} IN (2))", f"SELECT max({word}) AS {word} FROM w", f"SELECT ({word}) FROM w ORDER BY {word} DESC LIMIT 1",
                      f"SELECT {word}.{word} FROM w AS {word} WHERE ({word} BETWEEN 2 AND 3)"):
            file.query(query.replace("FROM w", f"FROM of_{word} AS w") if " AS " not in query.split("FROM w")[-1] else query.replace("FROM w", f"FROM of_{word}"), [f"{word} int64"], [(2,)])
        file.statement(f"CREATE TABLE {word} AS SELECT 5::BIGINT AS c")
        for query in (f"SELECT {word}.c FROM {word}", f"SELECT x.c FROM {word} x", f"FROM {word}"):
            file.query(query, ["c int64"], [(5,)])
    file.query("SELECT replace('abc', 'b', 'x') AS x", ["x utf8"], [("axc",)])
    for word in ("filter", "format", "set", "over", "nulls"):
        file.statement(f"CREATE TABLE {word} AS SELECT 5::BIGINT AS c")
        for query in (f"SELECT * FROM (FROM {word}) x", f"SELECT * FROM (TABLE {word}) x", f"SELECT (FROM {word}) AS c"):
            file.query(query, ["c int64"], [(5,)])
    # Mail and graph tables have a column "from", and 0.5.1 took it in parentheses.
    for word in ("from", "table"):
        file.statement(f"CREATE TABLE edges_{word} ({word} BIGINT, b BOOLEAN)")
        file.statement(f"INSERT INTO edges_{word} ({word}, b) VALUES (1, true), (2, false)")
        for expression, one, two in ((f"({word})", 1, 2), (f"({word} + 1)", 2, 3), (f"({word}::VARCHAR)", "1", "2"), (f"({word} IS NOT NULL)", True, True), (f"({word} ISNULL)", False, False),
                                     (f"({word} IN (1, 5))", True, False), (f"({word} NOT IN (1, 5))", False, True), (f"({word} = 1 AND b)", True, False), (f"({word}, b) = (1, TRUE)", True, False),
                                     (f"2 IN ({word}, 7)", False, True), (f"(e.{word} BETWEEN 1 AND 1)", True, False)):
            kind = {bool: "boolean", int: "int64", str: "utf8"}[type(one)]
            file.query(f"SELECT {expression} AS x FROM edges_{word} AS e ORDER BY e.{word}", [f"x {kind}"], [(one,), (two,)])


def refusals(file):
    answers([], file)
    for message, queries in ERRORS.items():
        file.refused("Invalid", message, *queries)
    # EXISTS never evaluates its SELECT list and its ORDER BY, but a mistake in them must not go unnoticed.
    exists = "EXISTS (SELECT {} FROM u WHERE u.k = t.k)"
    for form in (f"SELECT k FROM t WHERE {exists}", f"SELECT k, {exists} FROM t"):
        file.refused("Invalid", "unknown table qualifier", "z.*", form=form)
        # One group for each outer row makes EXISTS true for all of them, matched or not.
        file.refused("Invalid", "'u.k' must appear in the GROUP BY", "*, count(*)", form=form)
        file.refused("Invalid", "nope", "* EXCLUDE (nope)", "u.* REPLACE (nope AS w)", form=form)
    ordered = "SELECT k FROM t WHERE EXISTS (SELECT * FROM u WHERE u.k = t.k ORDER BY {})"
    file.refused("Invalid", "unknown column: nope", "nope", "w + nope", form=ordered)
    file.refused("NotImplemented", "unknown SQL function", "w + no_such_function(1)", form=ordered)


FILES = {"stars": stars, "from_first": functools.partial(answers, FROM_FIRST), "union_by_name": functools.partial(answers, BY_NAME), "inserts": inserts, "words": words, "refusals": refusals}
