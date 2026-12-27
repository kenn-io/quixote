"""How joins are written: which ON belongs to which JOIN, what a parenthesis in FROM begins, NATURAL, and an alias for a join in parentheses."""

KEYS = {"a": [1, 2, 3, 4], "b": [2, 3, 5], "c": [3, 2, 7]}

# The last ON belongs to the first JOIN. Each stands beside the same joins with parentheses.
NESTED = [
    ("a LEFT JOIN b JOIN c ON b.k = c.k ON a.k = b.k", "a LEFT JOIN (b JOIN c ON b.k = c.k) ON a.k = b.k"),
    ("a JOIN b LEFT JOIN c ON b.k = c.k ON a.k = b.k", "a JOIN (b LEFT JOIN c ON b.k = c.k) ON a.k = b.k"),
    ("a LEFT JOIN b CROSS JOIN c ON a.k = b.k", "a LEFT JOIN (b CROSS JOIN c) ON a.k = b.k"),
    ("a LEFT JOIN b NATURAL JOIN c ON a.k = b.k", "a LEFT JOIN (b NATURAL JOIN c) ON a.k = b.k"),
    ("a FULL JOIN b JOIN c JOIN a z ON z.k = c.k ON b.k = c.k ON a.k = b.k", "a FULL JOIN (b JOIN (c JOIN a z ON z.k = c.k) ON b.k = c.k) ON a.k = b.k"),
    ("a LEFT JOIN b JOIN c ON b.k = c.k JOIN a z ON z.k = c.k ON a.k = b.k", "a LEFT JOIN ((b JOIN c ON b.k = c.k) JOIN a z ON z.k = c.k) ON a.k = b.k"),
    # Without a condition that is left over, joins still go from left to right.
    ("a LEFT JOIN b ON a.k = b.k JOIN c ON b.k = c.k", "(a LEFT JOIN b ON a.k = b.k) JOIN c ON b.k = c.k"),
    ("a CROSS JOIN b JOIN c ON b.k = c.k", "(a CROSS JOIN b) JOIN c ON b.k = c.k")]
PARENTHESES = [
    # Joins.
    "a LEFT JOIN ((SELECT * FROM b) t JOIN c ON t.k = c.k) ON a.k = t.k", "((SELECT * FROM b) t JOIN c ON t.k = c.k)",
    "(((SELECT * FROM b) t JOIN c ON t.k = c.k) JOIN a ON a.k = t.k)", "(((SELECT * FROM b) t JOIN c ON t.k = c.k))",
    "((SELECT * FROM b) CROSS JOIN c)", "((SELECT k FROM b) AS t JOIN (SELECT k FROM c) AS u USING (k))",
    "(((SELECT k FROM b)) t JOIN c USING (k))", '((SELECT k FROM b) "t 1" JOIN c ON "t 1".k = c.k)',
    "((VALUES (1), (2)) v(k) JOIN a ON v.k = a.k)", "((FROM b) t JOIN c USING (k))",
    "((WITH w AS (SELECT k FROM b) SELECT * FROM w) t NATURAL JOIN c)", "a, ((SELECT k FROM b) t JOIN c USING (k))",
    "((SELECT k, ')' AS p FROM b) t JOIN c USING (k))", "((SELECT k FROM b UNION SELECT k FROM a) t JOIN c USING (k))",
    "(((SELECT k FROM b) UNION (SELECT k FROM a)) t JOIN c USING (k))",
    # Queries.
    "((SELECT k FROM b)) t", "(((SELECT k FROM b))) t", "((SELECT k FROM b) UNION (SELECT k FROM c)) t",
    "((SELECT k FROM b) ORDER BY k LIMIT 1) t", "(((SELECT k FROM b) EXCEPT (SELECT k FROM c)) LIMIT 1) t"]

SHARED = {
    "t": ({"k": "BIGINT", "v": "BIGINT"}, [(1, 10), (1, 20), (2, 30), (3, 50), (None, 60)]),
    "u": ({"k": "BIGINT", "w": "BIGINT"}, [(1, 15), (2, 200), (2, 40), (5, 500)]),
    "mixed": ({"V": "BIGINT", "K": "BIGINT", "z": "VARCHAR"}, [(10, 1, "a"), (30, 2, "b"), (99, 1, "c")]),
    "narrow": ({"k": "INTEGER", "q": "BOOLEAN"}, [(1, True), (2, False)]),
    "other": ({"z": "VARCHAR"}, [("a",)])}
NATURAL = [
    *(f"SELECT * FROM t NATURAL {kind}JOIN u" for kind in ("", "INNER ", "LEFT ", "LEFT OUTER ", "RIGHT ", "FULL ", "SEMI ", "ANTI ")),
    # Names match without case, in the order of the left input, and nulls do not match.
    "SELECT * FROM t NATURAL JOIN mixed", "SELECT * FROM mixed NATURAL JOIN t", "SELECT * FROM t a NATURAL JOIN t b",
    # The key is one column. Each input's own column stays reachable by its table name.
    "SELECT k, t.k AS a, u.k AS b, w FROM t NATURAL FULL JOIN u",
    "SELECT * FROM t NATURAL JOIN narrow",
    # A second join reads the merged key of the first.
    "SELECT * FROM t NATURAL LEFT JOIN u NATURAL JOIN narrow",
    "SELECT count(*) AS n FROM t NATURAL JOIN u WHERE w > 30",
    "SELECT * EXCLUDE (k) FROM t NATURAL JOIN u",
    "SELECT * FROM t NATURAL JOIN (SELECT k, max(w) AS w FROM u GROUP BY k) m"]

NAMED = {
    "t": ({"k": "BIGINT", "a": "BIGINT"}, [(1, 10), (2, 20), (3, 30)]),
    "u": ({"k": "BIGINT", "b": "BIGINT"}, [(1, 100), (2, 200), (4, 400)]),
    "w": ({"z": "BIGINT", "c": "BIGINT"}, [(1, 7), (2, 8)])}
ALIAS = [
    "SELECT * FROM (t JOIN w ON k = z) AS q", "SELECT q.c, a FROM (t JOIN w ON t.k = w.z) q WHERE q.a > 10",
    'SELECT "Q r".a FROM (t JOIN w ON k = z) AS "Q r"', "SELECT t.c FROM (t JOIN w ON t.k = w.z) AS t",
    # Both tables have a column k. The second one is k_1.
    "SELECT * FROM (t JOIN u ON t.k = u.k) AS q", "SELECT q.k_1, k, q.b FROM (t LEFT JOIN u ON t.k = u.k) AS q",
    "SELECT * FROM (t AS x JOIN t AS y ON x.k = y.k) AS q",
    # USING makes one column of k_1 and one with that name, and the next join reads it.
    "SELECT k_1, k, a, b, c, d FROM (t JOIN u ON t.k = u.k) AS q JOIN (SELECT 2 AS k_1, 5 AS d) y USING (k_1) NATURAL JOIN (SELECT 2 AS k_1, 9 AS c) z",
    # USING and NATURAL give one column k, which has a value on each side of an outer join.
    "SELECT * FROM (t JOIN u USING (k)) AS q", "SELECT q.k, q.a, q.b FROM (t FULL JOIN u USING (k)) AS q",
    "SELECT * FROM (t RIGHT JOIN u USING (k)) AS q", "SELECT q.* FROM (t NATURAL JOIN u) AS q",
    "SELECT q.k, sum(q.b) AS s FROM (t LEFT JOIN u USING (k)) AS q GROUP BY q.k", "SELECT max(q.a) AS m FROM (t SEMI JOIN u USING (k)) AS q",
    # A list of names for the columns.
    "SELECT * FROM (t JOIN w ON k = z) AS q(n, m, o, p)", "SELECT q.o FROM (t JOIN u USING (k)) q(n, m, o)",
    "SELECT * FROM (t JOIN u ON t.k = u.k) AS q(n, m, o, p)", "SELECT * FROM (t FULL JOIN u USING (k)) AS q(n, m, o)",
    # It stands wherever a table does.
    "SELECT q.a, u.b FROM (t JOIN w ON k = z) AS q JOIN u USING (k)", "SELECT u.b, q.a FROM u LEFT JOIN (t JOIN w ON k = z) AS q ON q.k = u.k",
    "SELECT p.a, p.b FROM ((t JOIN w ON k = z) AS q JOIN u USING (k)) AS p",
    "SELECT q.a, r.c FROM (t JOIN w ON k = z) q JOIN (t JOIN w ON k = z) r ON q.k = r.k",
    "SELECT q.a, s FROM (t JOIN w ON k = z) AS q, LATERAL (SELECT q.a + q.c AS s) l",
    "SELECT q.a FROM (t JOIN w ON k = z) AS q WHERE EXISTS (SELECT 1 FROM u WHERE u.k = q.k AND u.b > 100)",
    "SELECT q.c FROM ((SELECT 1 AS x) r JOIN w ON r.x = w.z) AS q", "SELECT q.c FROM (range(2) r JOIN w ON r.range = w.z) AS q",
    "SELECT q.la FROM (t JOIN LATERAL (SELECT t.a + 1 AS la) l ON true) AS q",
    # A word after the parentheses can begin the next join. Without an alias the tables keep their names.
    "SELECT * FROM (t JOIN w ON k = z) LEFT JOIN u USING (k)", "SELECT t.a, w.c FROM (t JOIN w ON k = z)"]

ORDERS = {
    "lines": ({"ord": "BIGINT", "part": "BIGINT", "qty": "BIGINT"}, [(1, 10, 5), (1, 20, 6), (2, 10, 7), (3, 30, 8), (None, 10, 9)]),
    "orders": ({"id": "BIGINT", "cust": "BIGINT", "twin": "INTEGER"}, [(1, 7, 1), (2, 8, 0), (3, 7, 3), (4, 8, 4)]),
    "custs": ({"cid": "BIGINT", "name": "VARCHAR"}, [(7, "ann"), (8, "bob")])}
COLUMNS = [
    # One column in two comparisons. The planner cannot make one of them, because twin is an INTEGER.
    "SELECT ord, qty FROM lines JOIN orders ON ord = id AND ord = twin",
    # Two plain columns, and a computed key beside a plain one.
    "SELECT id, name FROM orders JOIN custs ON cust = cid",
    "SELECT ord, id FROM lines JOIN orders ON ord + 1 = id AND part = 10 * id - 10",
    # The key itself is selected, from either side, and not selected at all.
    "SELECT id, ord, part FROM lines JOIN orders ON ord = id WHERE qty = 7",
    "SELECT count(*) AS n FROM lines JOIN orders ON ord = id",
    # A table joined to itself, and a CTE read twice, with keys of two types.
    "SELECT a.qty, b.qty AS other FROM lines a JOIN lines b ON a.ord = b.ord WHERE a.qty < b.qty",
    "WITH w AS (SELECT * FROM orders) SELECT a.id FROM w a JOIN w b ON a.id = b.twin"]

SYNTAX = "SQL error at line 1"
REFUSED = {
    "a, b and c": [
        *((f"SELECT 1 FROM {source}", "Invalid", SYNTAX) for source in (
            "a JOIN b JOIN c ON b.k = c.k", "a JOIN b", "a JOIN b ON a.k = b.k ON a.k = b.k", "a CROSS JOIN b ON a.k = b.k", "a LEFT JOIN b, c ON a.k = b.k",
            "((SELECT 1)", "((SELECT 1) t JOIN)", "((SELECT 1) t JOIN a)", "((SELECT 1) t, )")),
        *((f"SELECT * FROM {source}", "Invalid", SYNTAX) for source in ("a NATURAL CROSS JOIN b", "a NATURAL JOIN b ON a.k = b.k", "a NATURAL JOIN b USING (k)")),
        ("SELECT * FROM a NATURAL JOIN (SELECT 1 AS z) q", "Invalid", "NATURAL JOIN have no column name in common")],
    "an alias": [
        ("SELECT t.a FROM (t JOIN w ON k = z) AS q", "Invalid", "unknown column: t.a"),
        ("SELECT q.k_1 FROM (t JOIN u USING (k)) AS q", "Invalid", "unknown column: q.k_1"),
        ("SELECT 1 FROM (t JOIN u USING (k)) AS q(n, m, o, p)", "Invalid", "column alias list has 4 names"),
        # Only a join becomes a table like this.
        *((f"SELECT * FROM {source} AS q", "Invalid", "unexpected token after statement: 'AS'") for source in ("(t)", "(t AS r)", "(t, w)", "(t JOIN w ON k = z, u)")),
        # As in a subquery without LATERAL, and as in PostgreSQL. DuckDB allows it.
        ("SELECT * FROM t, (w JOIN u ON w.z = t.k) AS q", "Invalid", "unknown column: t.k")]}


def in_parentheses(levels):
    return "SELECT count(*) AS n FROM " + "(" * levels + "t" + "".join(f" JOIN t AS t{i} ON t{i}.k = 1) AS q{i}" for i in range(levels))


def abc(file):
    for name, keys in KEYS.items():
        file.table(name, {"k": "BIGINT", f"{name}v": "BIGINT"}, [(k, 10 * k) for k in keys])
    file.whole = "int64"


def tables(file, some):
    for name, (columns, rows) in some.items():
        file.table(name, columns, rows)


def nested(file):
    abc(file)
    for sources in NESTED:
        for source in sources:
            file.query(f"SELECT a.av, b.bv, c.cv FROM {source}")
    file.query("SELECT k, av, bv, cv FROM a JOIN b JOIN c USING (k) USING (k)")


def parentheses(file):
    abc(file)
    for source in PARENTHESES:
        file.query(f"SELECT * FROM {source}")


def natural(file):
    tables(file, SHARED)
    for query in NATURAL:
        file.query(query)


def alias(file):
    tables(file, NAMED)
    file.whole = "int64"
    for query in ALIAS:
        file.query(query)
    file.query(in_parentheses(20))


def columns(file):
    tables(file, ORDERS)
    for query in COLUMNS:
        file.query(query)


def refused(file):
    abc(file)
    for sql, kind, message in REFUSED["a, b and c"]:
        file.refused(kind, message, sql)
    tables(file, NAMED)
    for sql, kind, message in REFUSED["an alias"]:
        file.refused(kind, message, sql)
    file.refused("Invalid", "nesting depth", in_parentheses(5000))


FILES = {"nested": nested, "parentheses": parentheses, "natural": natural, "alias": alias, "columns": columns, "refused": refused}
