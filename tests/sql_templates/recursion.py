"""WITH RECURSIVE. DuckDB gives the answers, except where the engine takes more than it does."""

TABLES = {
    "e": ({"a": "BIGINT", "b": "BIGINT"}, [(1, 2), (2, 3), (3, 4), (4, 5), (2, 6), (9, 10), (5, 2)]),
    "staff": ({"id": "BIGINT", "boss": "BIGINT", "name": "VARCHAR", "pay": "BIGINT"},
              [(1, None, "ann", 90), (2, 1, "bob", 70), (3, 1, "cid", 60), (4, 2, "dee", 50), (5, 2, "eve", 40), (6, 4, "fay", 30), (7, None, "gus", 20)]),
    "t": ({"n": "BIGINT"}, [(100,)])}

COUNT = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) "
REACH = "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM e JOIN r ON a = n) "
BELOW = """WITH RECURSIVE below AS (
    SELECT id, name, 0 AS depth, name AS path FROM staff WHERE boss IS NULL
    UNION ALL
    SELECT s.id, s.name, b.depth + 1, b.path || '/' || s.name FROM staff s JOIN below b ON s.boss = b.id) """

ROWS = {
    "a table function in the last part": "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n + i FROM r, range(1, 4) g(i) WHERE n + i < 12) SELECT * FROM r",
    "a series of numbers": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n * 2 + b FROM r, (VALUES (0), (1)) v(b) WHERE n * 2 + b <= 100) SELECT * FROM r",
    "count": COUNT + "SELECT * FROM r",
    "reach": REACH + "SELECT * FROM r",
    "tree": BELOW + "SELECT * FROM below",
    "tree joined and grouped": BELOW + "SELECT depth, count(*) AS n, sum(pay) AS pay FROM below JOIN staff USING (id) GROUP BY depth",
    "duplicate rows": "WITH RECURSIVE r(n) AS (SELECT * FROM (VALUES (1), (1)) UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
    "duplicates dropped": "WITH RECURSIVE r(n) AS (SELECT * FROM (VALUES (1), (1), (NULL), (NULL)) UNION SELECT n + 1 FROM r WHERE n < 3 OR n IS NULL) SELECT * FROM r",
    "VALUES first": "WITH RECURSIVE r(n) AS (VALUES (1), (10) UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
    "a short list of names": "WITH RECURSIVE r(n) AS (SELECT 1 AS a, 10 AS b UNION ALL SELECT n + 1, b * 2 FROM r WHERE n < 4) SELECT b, n FROM r",
    "a short list in the last part": "WITH RECURSIVE r(n) AS (SELECT 1 AS a, 10 AS b UNION ALL SELECT x.z + 1, x.b + 1 FROM r AS x(z) WHERE x.z < 4) SELECT n, b FROM r",
    "names of the first part": "WITH RECURSIVE r AS (SELECT 1 AS \"N\", 'x' AS s UNION ALL SELECT n + 1, r.s || 'y' FROM r WHERE N < 3) SELECT n, s FROM r",
    # Everything before the last UNION comes first.
    "three parts": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT n + 2 FROM r WHERE n < 6) SELECT * FROM r",
    "two steps": "WITH RECURSIVE r(n) AS (SELECT 1 UNION (SELECT n + 2 FROM r WHERE n < 9 UNION ALL SELECT n * 2 FROM r WHERE n < 9)) SELECT * FROM r",
    "parentheses": "WITH RECURSIVE r(n) AS ((SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3)) SELECT * FROM r",
    # Each read of the name in a round sees the rows of the round before.
    "self join": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT x.n + y.n FROM r x JOIN r y ON x.n = y.n WHERE x.n < 50) SELECT * FROM r",
    "outer join": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT b FROM r LEFT JOIN e ON a = n AND b > a WHERE n IS NOT NULL) SELECT * FROM r",
    "IN": "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM e WHERE a IN (SELECT n FROM r)) SELECT * FROM r",
    "NOT IN": "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM e WHERE a IN (SELECT n FROM r) AND b NOT IN (SELECT n + 1 FROM r WHERE n = 3)) SELECT * FROM r",
    "correlated EXISTS": "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM e WHERE EXISTS (SELECT 1 FROM r WHERE r.n = e.a)) SELECT * FROM r",
    "correlated by another comparison": "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT b FROM e WHERE EXISTS (SELECT 1 FROM r WHERE r.n >= e.a AND r.n < e.b)) SELECT * FROM r",
    "a value for each row": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT (SELECT max(b) FROM e WHERE a = r.n AND b > a) FROM r WHERE n IS NOT NULL) SELECT * FROM r",
    "a value for all": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT (SELECT max(n) + 1 FROM r) WHERE (SELECT max(n) FROM r) < 3) SELECT * FROM r",
    "LATERAL": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT x FROM r CROSS JOIN LATERAL (SELECT max(b) AS x FROM e WHERE a = r.n AND b > a) WHERE x IS NOT NULL) SELECT * FROM r",
    "aggregate": "WITH RECURSIVE r(n, c) AS (SELECT 1, 1 UNION ALL SELECT n + 1, count(*) + sum(c) FROM r, (VALUES (1), (2)) v WHERE n < 4 GROUP BY n) SELECT * FROM r",
    "window": "WITH RECURSIVE r(n, k) AS (SELECT b, a FROM e UNION ALL SELECT n, k + 1 FROM (SELECT n, k, row_number() OVER (ORDER BY n, k) AS i FROM r) WHERE i <= 3 AND k < 6) SELECT * FROM r",
    "sorted and limited rounds": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL (SELECT b FROM e JOIN r ON a = n WHERE b > a ORDER BY b DESC LIMIT 1)) SELECT * FROM r",
    # A count has a row for no rows, so it never ends by itself.
    "a round over no rows": "WITH RECURSIVE r(n) AS (SELECT 1 WHERE false UNION ALL SELECT count(*) FROM r) SELECT * FROM r LIMIT 3",
    "LIMIT ends it": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT * FROM r LIMIT 4",
    # The first part decides on the types.
    "cast to the first type": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1.5 FROM r WHERE n < 5) SELECT * FROM r",
    "cast to a decimal": "WITH RECURSIVE r(n) AS (SELECT 1::DECIMAL(4,1) UNION ALL SELECT n * 1.55 FROM r WHERE n < 4) SELECT * FROM r",
    "cast to text": "WITH RECURSIVE r(n) AS (SELECT 'a' UNION ALL SELECT 5 FROM r WHERE n = 'a') SELECT * FROM r",
    "cast to a date": "WITH RECURSIVE r(d) AS (SELECT DATE '2024-02-27' UNION ALL SELECT d + 1 FROM r WHERE d < DATE '2024-03-02') SELECT * FROM r",
    "NULL in the last part": "WITH RECURSIVE r(n, s) AS (SELECT 1, 'x' UNION ALL SELECT n + 1, NULL FROM r WHERE n < 3) SELECT * FROM r",
    # Without a read of its own name, an expression after RECURSIVE is like any other.
    "not recursive": "WITH RECURSIVE a AS (SELECT 1 AS n UNION ALL SELECT 2), b AS (SELECT n * 10 AS m FROM a) SELECT * FROM a, b",
    "one of several": "WITH RECURSIVE x AS (SELECT 5 AS n), r(n) AS (SELECT n FROM x UNION ALL SELECT r.n - 1 FROM r, x WHERE r.n > x.n - 3), y AS (SELECT max(n) AS m FROM r) SELECT * FROM r, y",
    "MATERIALIZED": "WITH RECURSIVE r(n) AS MATERIALIZED (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
    # The name means another table wherever it is not the recursion.
    "a table in the first part": "WITH RECURSIVE e(a) AS (SELECT a FROM e WHERE b = 2 UNION SELECT a + 1 FROM e WHERE a < 7) SELECT * FROM e",
    "a table without UNION": "WITH RECURSIVE t AS (SELECT n + 1 AS n FROM t) SELECT * FROM t",
    "a table under INTERSECT": "WITH RECURSIVE e AS (SELECT a FROM e INTERSECT SELECT b FROM e) SELECT * FROM e",
    "a schema": "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT u.n + 1 FROM main.t AS u WHERE u.n < 3) SELECT * FROM t",
    "hidden by another WITH": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL (WITH r AS (SELECT 7 AS n) SELECT n + 1 FROM r WHERE n < 9)) SELECT * FROM r",
    # WITH inside the expression. In the last part, the name means the recursion in spite of a WITH for both parts.
    "the same name in WITH for both parts": "WITH RECURSIVE r(n) AS (WITH r AS (SELECT 7 AS n) SELECT n FROM r UNION ALL SELECT n + 1 FROM r WHERE n < 9) SELECT * FROM r",
    "read only by a WITH that nothing reads": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL (WITH unused AS (SELECT * FROM r) SELECT 2)) SELECT * FROM r",
    "WITH in parentheses": "WITH RECURSIVE t(n) AS ((WITH x AS (SELECT 2 AS k) SELECT k FROM x UNION ALL SELECT n + k FROM t, x WHERE n < 9)) SELECT * FROM t",
    "WITH for both parts": "WITH RECURSIVE r(n) AS (WITH x AS (SELECT 2 AS k) SELECT k FROM x UNION ALL SELECT n + k FROM r, x WHERE n < 9) SELECT * FROM r",
    "WITH in the last part": "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL (WITH x AS (SELECT * FROM r) SELECT x.n + y.n FROM x, x AS y WHERE x.n < 9)) SELECT * FROM r",
    "one inside another": """WITH RECURSIVE o(n) AS (SELECT 1 UNION ALL (
        WITH RECURSIVE i(m) AS (SELECT n FROM o UNION ALL SELECT m + n FROM i, o WHERE m < 6 * n)
        SELECT max(m) FROM i HAVING max(m) < 300)) SELECT * FROM o""",
    # Where a query can stand.
    "read twice": COUNT + "SELECT x.n, y.n FROM r x JOIN r y ON x.n = y.n + 1",
    "in FROM": "SELECT * FROM (" + COUNT + "SELECT * FROM r) s JOIN e ON n = a",
    "in a subquery": "SELECT a, (" + REACH + "SELECT count(*) FROM r) AS c FROM e WHERE b IN (" + REACH + "SELECT n FROM r)",
    "correlated outside of it": "SELECT a, (" + COUNT + "SELECT count(*) FROM r WHERE n <= a) AS c FROM e",
    "lists and structs": "WITH RECURSIVE r(l, s, n) AS (SELECT list(a ORDER BY a), struct_pack(f := 1, g := 'x'), 1 FROM e UNION ALL "
                         "SELECT l, struct_pack(f := s.f + n, g := s.g), n + 1 FROM r WHERE n < 3) SELECT s.f, l, n FROM r",
    "under UNION": COUNT + "SELECT n FROM r UNION ALL SELECT a FROM e",
}

# As in SQLite, a LIMIT counts all rows, a safeguard against a recursion without end. DuckDB and PostgreSQL refuse it.
LIMITS = [
    ("SELECT 1 UNION ALL SELECT n + 1 FROM r LIMIT 4", [1, 2, 3, 4]),
    ("SELECT 1 UNION SELECT n + 1 FROM r LIMIT 4", [1, 2, 3, 4]),
    # It counts all rows, also those of the first part. A part of a round can be cut off.
    ("SELECT * FROM (VALUES (1), (2), (3)) UNION ALL SELECT n + 10 FROM r LIMIT 2", [1, 2]),
    ("SELECT * FROM (VALUES (1), (2)) UNION ALL SELECT n + 10 FROM r LIMIT 5", None),
    # The rows that OFFSET leaves out still go into the next round.
    ("SELECT 1 UNION ALL SELECT n + 1 FROM r LIMIT 3 OFFSET 2", [3, 4, 5]),
    ("SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4 OFFSET 2", [3, 4]),
    ("SELECT 1 UNION ALL SELECT n + 1 FROM r LIMIT 0", []),
    ("((SELECT 1 UNION ALL SELECT n + 1 FROM r) LIMIT 6) LIMIT 3 OFFSET 1", [2, 3, 4]),
]

# A NULL in the first part takes its type from the last one. DuckDB needs the type.
NULLS = [
    "WITH RECURSIVE r(id, parent, depth) AS (SELECT id, {null}, 0 FROM staff WHERE boss IS NULL UNION ALL "
    "SELECT s.id, r.id, depth + 1 FROM staff s JOIN r ON s.boss = r.id) SELECT * FROM r",
    "WITH RECURSIVE r(id, parent) AS (SELECT id, {null} FROM staff WHERE boss IS NULL UNION "
    "SELECT s.id, coalesce(r.parent, r.id) FROM staff s JOIN r ON s.boss = r.id WHERE parent IS NULL OR parent < 9) SELECT * FROM r",
    # The subqueries are planned with each type that the column could have.
    "WITH RECURSIVE r(id, parent) AS (SELECT 1, {null} UNION ALL SELECT s.id, r.id FROM staff s JOIN r ON s.boss = r.id "
    "WHERE NOT EXISTS (SELECT 1 FROM staff q WHERE q.id = r.parent AND q.pay > 80) AND r.id IN (SELECT boss FROM staff)) SELECT * FROM r",
    # Each takes the type of the one before it.
    "WITH RECURSIVE r(n, a, b, c) AS (SELECT 1, {null}, {null}, {null} UNION ALL SELECT n + 1, n, a, b FROM r WHERE n < 6) SELECT * FROM r",
]

# The type that a NULL takes from the last part.
OF_A_NULL = [
    ("DATE '2024-01-01'", "DATE", "date32"), ("'x'", "VARCHAR", "utf8"), ("1.5", "DECIMAL(2, 1)", "decimal128(2, 1)"), ("n::INTEGER", "INTEGER", "int32"),
    ("n::SMALLINT", "SMALLINT", "int16"), ("n::TINYINT", "TINYINT", "int8"), ("coalesce(v, n::SMALLINT)", "SMALLINT", "int16"), ("v", "INTEGER", "int32"),
    ("max(v) OVER ()", "INTEGER", "int32"), ("CASE WHEN v IS NULL OR v > DATE '2024-01-01' THEN DATE '2024-02-02' END", "DATE", "date32"),
    ("CASE WHEN v IS NULL THEN 'x' ELSE v || 'y' END", "VARCHAR", "utf8"), ("coalesce(v, n > 5)", "BOOLEAN", "boolean"), ("n > 1", "BOOLEAN", "boolean"),
    ("struct_pack(a := n)", "STRUCT(a BIGINT)", "struct<a: int64>"),
    # hour() takes nothing but a timestamp.
    ("CASE WHEN v IS NULL OR hour(v) = 5 THEN TIMESTAMP '2024-01-01 05:00:00' END", "TIMESTAMP", "timestamp(us)")]

REFUSED = [
    ("WITH r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT * FROM r", "Invalid",
     "line 1, column 52: unknown table or view: r; a common table expression can only read itself after WITH RECURSIVE"),
    ("WITH RECURSIVE r(n) AS (SELECT n FROM r UNION ALL SELECT n + 1 FROM r) SELECT * FROM r", "Invalid",
     "column 39: unknown table or view: r; a recursive query can only read itself after its last UNION"),
    ("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r UNION ALL SELECT n + 2 FROM r) SELECT * FROM r", "Invalid",
     "column 62: unknown table or view: r; a recursive query can only read itself after its last UNION"),
    ("WITH RECURSIVE r(n) AS (SELECT 1 INTERSECT SELECT n FROM r) SELECT * FROM r", "Invalid", "only read itself after its last UNION"),
    ("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL BY NAME SELECT n FROM r) SELECT * FROM r", "Invalid", "only read itself after its last UNION"),
    ("WITH RECURSIVE r(n) AS (SELECT n + 1 FROM r) SELECT * FROM r", "Invalid", "only read itself after its last UNION"),
    ("WITH RECURSIVE a AS (SELECT * FROM b), b AS (SELECT * FROM a) SELECT * FROM a", "Invalid", "unknown table or view: b"),
    ("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r ORDER BY 1) SELECT * FROM r", "NotImplemented", "write ORDER BY where 'r' is read"),
    # With a table of that name around it, these must not read the table.
    ("WITH RECURSIVE t(n) AS ((SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3 ORDER BY 1) LIMIT 2) SELECT * FROM t", "NotImplemented",
     "write ORDER BY where 't' is read, or put the last part in parentheses to sort each round"),
    # No type of p fits both.
    ("WITH RECURSIVE r(n, p) AS (SELECT 1, NULL UNION ALL SELECT n + 1, 'x' FROM r WHERE p < 5 AND p = n::VARCHAR || 'x') SELECT * FROM r", "Invalid",
     "column 'p' of the recursive query 'r' starts as a NULL without a type; write NULL::BIGINT, for example"),
    ("WITH RECURSIVE r(n, p) AS (SELECT 1, NULL UNION ALL SELECT n + 1, nothing FROM r WHERE n < 3) SELECT * FROM r", "Invalid", "unknown column: nothing"),
    # The error can come from the NULL, and then says how to give it a type.
    ("WITH RECURSIVE r(n, l) AS (SELECT 1, NULL UNION ALL SELECT n + 1, (SELECT list(a) FROM e) FROM r WHERE list_contains(l, 1)) SELECT * FROM r", "Type",
     "list_contains requires a list. Column 'l' of the recursive query 'r' starts as a NULL without a type. If this is about it, write for example CAST(NULL AS TIMESTAMP)"),
    # Only the recursion with the error says it, and not those around it.
    ("WITH RECURSIVE o(k) AS (SELECT NULL UNION ALL (WITH RECURSIVE i(k) AS (SELECT NULL UNION ALL SELECT list_contains(k, 1) FROM i) SELECT k FROM i)) SELECT * FROM o", "Type",
     "requires a list. Column 'k' of the recursive query 'i' starts as a NULL without a type. If this is about it, write for example CAST(NULL AS TIMESTAMP)"),
    ("WITH RECURSIVE r(n, p, q) AS (SELECT 1, NULL, NULL UNION ALL SELECT n + 1, 2, struct_pack(a := n) FROM r WHERE q.a = 1) SELECT * FROM r", "Invalid",
     "unknown column: q.a. Column 'q' of the recursive query 'r' starts as a NULL without a type."),
    ("WITH RECURSIVE r(n, p) AS (SELECT 1, NULL UNION ALL SELECT n + 1, a FROM r LEFT JOIN e ON a = n AND (b = 1 OR p IN (SELECT n FROM t)) WHERE p > 1) SELECT * FROM r", "NotImplemented",
     "subquery in this expression context is not supported"),
    ("WITH RECURSIVE r(n, p) AS (SELECT 1, NULL UNION ALL SELECT n + 1, a FROM r, e WHERE n = DATE '2024-01-01') SELECT * FROM r", "Type",
     "incompatible SQL types: int64 and date32. Column 'p' of the recursive query 'r' starts as a NULL without a type. If this is about it,"),
    ("WITH RECURSIVE r(n, p, q) AS (SELECT 1, NULL, NULL UNION ALL SELECT n + 1, a, a FROM r, e WHERE n = DATE '2024-01-01') SELECT * FROM r", "Type",
     "int64 and date32. Columns 'p', 'q' of the recursive query 'r' start as a NULL without a type. If this is about one of them,"),
    ("WITH RECURSIVE r(n, d) AS (SELECT 1, 5 UNION ALL SELECT n, TIMESTAMP '2024-01-01 00:00:00' FROM r) SELECT * FROM r", "Type",
     "column 40: column 'd' of the recursive query 'r' is int64 in its first part and cannot be timestamp"),
    ("WITH RECURSIVE r(n, d) AS (SELECT 1, TIMESTAMP '2024-01-01 00:00:00' UNION ALL SELECT n, 5 FROM r) SELECT * FROM r", "Type",
     " in its first part and cannot be int64 in its last"),
    ("WITH RECURSIVE r(l) AS (SELECT list(a) FROM e UNION ALL SELECT 5 FROM r) SELECT * FROM r", "Type", " in its first part and cannot be int64 in its last"),
    ("WITH RECURSIVE r(n, c) AS (SELECT 1, TIME '01:02:03' UNION ALL SELECT n, at FROM r, zoned) SELECT * FROM r", "Type", " in its first part and cannot be timestamp"),
    ("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n, n FROM r) SELECT * FROM r", "Invalid", "the same number of columns (1 vs 2)"),
    ("WITH RECURSIVE r(n, p) AS (SELECT 1, NULL UNION ALL SELECT n FROM r) SELECT * FROM r", "Invalid", "the same number of columns (2 vs 1)"),
    ("WITH RECURSIVE r(n, m) AS (SELECT 1 UNION ALL SELECT n FROM r) SELECT * FROM r", "Invalid",
     "column 16: CTE 'r': column alias list has 2 names, but there is only 1 column"),
    ("WITH RECURSIVE r(n, m) AS (SELECT 1 UNION ALL SELECT 2) SELECT * FROM r", "Invalid", "CTE 'r': column alias list has 2 names, but there is only 1 column"),
    ("WITH RECURSIVE r(n) AS (SELECT 1 AS a, 2 AS b UNION ALL SELECT a + 1, b FROM r WHERE n < 3) SELECT * FROM r", "Invalid", "unknown column: a"),
    ("WITH RECURSIVE r(n) AS (SELECT 1 AS a, NULL AS b UNION ALL SELECT n + 1, 'x' FROM r WHERE b < 5 AND b = n::VARCHAR || 'x') SELECT * FROM r", "Invalid",
     "column 'b' of the recursive query 'r' starts as a NULL without a type"),
    ("WITH RECURSIVE r(n, s) AS (SELECT 1, NULL UNION ALL SELECT n + 1, lag(s, 1, repeat('x', 100000000)) OVER () FROM r WHERE n < 3) SELECT * FROM r", "ResourceLimit",
     "a constant takes more than 16 MiB"),
    ("WITH RECURSIVE r(n) AS (SELECT list(a) FROM e UNION SELECT n FROM r) SELECT * FROM r", "Type", "UNION cannot compare lists, structs or maps"),
    ("WITH RECURSIVE r(n) USING KEY (n) AS (SELECT 1 UNION SELECT n + 1 FROM r) SELECT * FROM r", "NotImplemented", "USING KEY is not supported"),
    ("SELECT (WITH RECURSIVE r(n) AS (SELECT a UNION ALL SELECT n + 1 FROM r WHERE n < 6) SELECT count(*) FROM r) FROM e", "NotImplemented",
     "a subquery cannot read 'a' in a common table expression"),
    ("SELECT (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < a) SELECT count(*) FROM r) FROM e", "NotImplemented",
     "a subquery cannot read 'a' in a common table expression"),
]


def tables(file):
    file.whole = "int64"
    for name, (columns, rows) in TABLES.items():
        file.table(name, columns, rows)


def rows(file):
    tables(file)
    for query in ROWS.values():
        file.query(query)


def limits(file):
    tables(file)
    for query, numbers in LIMITS:
        read = f"WITH RECURSIVE r(n) AS ({query}) SELECT "
        count = 5 if numbers is None else len(numbers)
        if numbers is not None:
            file.query(read + "* FROM r", ["n int64"], [(n,) for n in numbers])
        # Whoever reads it sees the same rows.
        file.query(read + "count(*) AS c FROM r x JOIN r y ON x.n = y.n", ["c int64"], [(count,)])


def nulls(file):
    tables(file)
    for query in NULLS:
        file.query(query.format(null="NULL"), duckdb=query.format(null="NULL::BIGINT"))
    # Some stay NULL in all rows.
    for last in ("parent FROM r WHERE n < 3", "NULL FROM r WHERE n < 3 AND parent IS NULL", "max(parent) FROM r WHERE n < 3 GROUP BY n"):
        file.query(f"WITH RECURSIVE r(n, parent) AS (SELECT 1, NULL UNION ALL SELECT n + 1, {last}) SELECT * FROM r", ["n int64", "parent int32"], [(1, None), (2, None), (3, None)])
    for value, theirs, ours in OF_A_NULL:
        query = f"WITH RECURSIVE r(n, v) AS (SELECT 1, NULL UNION ALL SELECT n + 1, {value} FROM r WHERE n < 3) SELECT n, v FROM r"
        file.query(query, ["n int64", f"v {ours}"], duckdb=query.replace("NULL UNION", f"NULL::{theirs} UNION"))
    # Two columns with functions that take different types.
    file.query("WITH RECURSIVE r(n, t, x) AS (SELECT 1, NULL, NULL UNION ALL SELECT n + 1, TIMESTAMP '2024-01-01 05:00:00', 'a' FROM r "
               "WHERE n < 3 AND (t IS NULL OR hour(t) = 5) AND (x IS NULL OR upper(x) = 'A')) SELECT count(t) AS t, max(x) AS x FROM r", ["t int64", "x utf8"], [(2, "a")])
    # The last part gives d back, and works for a date and for a timestamp. Nothing but a date fits the query around it. The column b keeps the
    # planner from giving d a second type before.
    file.query("WITH RECURSIVE r(n, d, b) AS (SELECT 1, NULL, NULL UNION ALL SELECT n + 1, d, year(d) > 2000 FROM r WHERE n < 3) "
               "SELECT count(*) AS n, count(date_add_days(d, 1)) AS d, count(b) AS b FROM r", ["n int64", "d int64", "b int64"], [(3, 0, 0)])


def names(file):
    """Names, types and parentheses of which DuckDB has others."""
    tables(file)
    file.query("WITH RECURSIVE r AS (SELECT 1::SMALLINT AS n, 'x' AS s, 2 UNION ALL SELECT n + 1 AS other, s, 3.5 FROM r WHERE n < 2) SELECT * FROM r",
               ["n int16", "s utf8", "2 int64"], [(1, "x", 2), (2, "x", 4)])
    # Not recursive, so both parts decide on the type.
    file.query("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT 2.5) SELECT sum(n) * 2 = 7 AS exact FROM r", ["exact boolean"], [(True,)])
    # A list of names can be shorter than the columns. The others keep the names of the first part, also for a NULL.
    for last in ("SELECT n + 1, n * 2 FROM r WHERE n < 2", "SELECT 2, 2"):
        file.query(f"WITH RECURSIVE r(n) AS (SELECT 1 AS a, NULL AS b UNION ALL {last}) SELECT * FROM r", ["n int64", "b int64"], [(1, None), (2, 2)])
    unnamed = "WITH RECURSIVE r AS (SELECT 1 + 1, upper('a') UNION ALL SELECT \"1 + 1\" + 1, 'b' FROM r WHERE \"1 + 1\" < 4) SELECT * FROM r"
    file.statement(f"CREATE TEMP VIEW unnamed AS {unnamed}", duckdb="SELECT 1")
    for query in (unnamed, "SELECT * FROM unnamed"):
        file.query(query, ["1 + 1 int64", "upper('a') utf8"], [(2, "A"), (3, "b"), (4, "b")])
    file.query("WITH RECURSIVE t(n) AS (WITH y AS (SELECT 1 AS k) ((WITH x AS (SELECT k + 1 AS k FROM y) SELECT k FROM x UNION ALL SELECT n + x.k FROM t, x, y WHERE n < 7))) "
               "SELECT * FROM t", ["n int64"], [(2,), (4,), (6,), (8,)])
    file.query("WITH RECURSIVE t(n) AS ((WITH x AS (SELECT 2 AS k) SELECT k FROM x UNION ALL SELECT 5 ORDER BY 1 DESC) LIMIT 1) SELECT * FROM t", ["n int64"], [(5,)])
    # Each level uses its column three times. Written out, one round would compute 3^40 of them.
    levels = ", ".join(f"c{i} AS (SELECT CASE WHEN k > 5 THEN k - 3 ELSE k + 4 END AS k, i FROM c{i - 1})" for i in range(1, 41))
    numbers = [1]
    for _ in range(5):
        k = numbers[-1]
        for _ in range(40):
            k = k - 3 if k > 5 else k + 4
        numbers.append(k + 1)
    file.query(f"WITH RECURSIVE r(n, i) AS (SELECT 1, 0 UNION ALL (WITH c0(k) AS (SELECT * FROM r), {levels} SELECT k + 1, i + 1 FROM c40 WHERE i < 5)) SELECT n, i FROM r ORDER BY i",
               ["n int64", "i int64"], [(n, i) for i, n in enumerate(numbers)])


def refused(file):
    tables(file)
    file.statement("CREATE TABLE zoned (\"at\" TIMESTAMPTZ)")
    for sql, kind, message in REFUSED:
        file.refused(kind, message, sql)
    text = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT name FROM r JOIN staff ON n = id) SELECT * FROM r"
    file.refused("Invalid", "ann", text)
    file.query(text + " LIMIT 1", ["n int64"], [(1,)])
    # A table that a view cannot find is no matter of the recursion with its name.
    for statement in ("CREATE TABLE gone(n BIGINT)", "CREATE VIEW reader AS SELECT * FROM gone", "DROP TABLE gone"):
        file.statement(statement)
    file.refused("Invalid", "unknown table or view: gone", "WITH RECURSIVE gone(n) AS (SELECT n FROM reader UNION ALL SELECT n + 1 FROM gone WHERE n < 3) SELECT * FROM gone")


FILES = {"rows": rows, "limits": limits, "nulls": nulls, "names": names, "refused": refused}
