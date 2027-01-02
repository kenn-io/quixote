"""Names in FROM: a list of new names after an alias, a WITH query or a view can be shorter than the columns, and a name with parentheses is a
call of a function, with a schema or without."""
import pyarrow as pa

from generate import quote

SHORT = [
    "SELECT * FROM t AS q(x) ORDER BY x", "SELECT * FROM t q(x, y) ORDER BY x", "SELECT q.b, q.x FROM t AS q(x) ORDER BY b DESC",
    "SELECT sum(b) AS s FROM t AS q(x) GROUP BY x HAVING x > 1 ORDER BY s", "SELECT * EXCLUDE (x) FROM t AS q(x) ORDER BY b",
    # Subqueries and WITH queries.
    "SELECT * FROM (SELECT a, b + 1 AS n FROM t) AS q(x) ORDER BY x", "SELECT * FROM (SELECT a, b + 1, c FROM t) AS q(x, y) ORDER BY x",
    "SELECT x, y FROM (VALUES (1, 2, 3), (4, 5, 6)) AS q(x, y) ORDER BY x",
    "WITH w(x) AS (SELECT * FROM t) SELECT * FROM w ORDER BY x", "WITH w AS (SELECT * FROM t) SELECT * FROM w AS q(x) ORDER BY x",
    "WITH w(x, y) AS (SELECT * FROM t) SELECT * FROM w AS q(z) ORDER BY z", "WITH w(x) AS (SELECT * FROM t) SELECT * FROM w AS q(z, b2) ORDER BY z",
    # A view has names of its own, and a list after its alias goes on top of them.
    "SELECT * FROM two ORDER BY x", "SELECT * FROM one ORDER BY x", "SELECT * FROM two AS q(z) ORDER BY z", "SELECT * FROM one AS q(z, w) ORDER BY z",
    "SELECT * FROM one AS q(p, q, r) ORDER BY p",
    # Joins find a column by its new name, and by the old one if it has no new one.
    "SELECT * FROM t AS q(k) JOIN u AS r(k, z) USING (k) ORDER BY k", "SELECT q.b, r.b AS rb FROM t AS q(k) JOIN u AS r USING (k) ORDER BY k",
    "SELECT count(*) AS n FROM t AS q(k) JOIN u USING (b)", "SELECT count(*) AS n FROM t AS q(k) NATURAL JOIN u",
    "SELECT count(*) AS n FROM t AS q(z) NATURAL JOIN u", "SELECT count(*) AS n FROM t AS q(z, y) JOIN u AS r(z) USING (z)",
    "SELECT q.c, r.b FROM t AS q(x) LEFT JOIN u AS r(y) ON q.x = r.y AND r.b > 10 ORDER BY c",
    "SELECT x, s FROM t AS q(x), LATERAL (SELECT q.b + x AS s) l ORDER BY x",
    "SELECT x, m, n FROM t AS q(x), LATERAL (SELECT max(r.b) + x, count(*) AS n FROM u AS r(y) WHERE r.y <= x) l(m) ORDER BY x",
    "SELECT x FROM t AS q(x) WHERE EXISTS (SELECT 1 FROM u AS r(y) WHERE r.b = q.b)"]
WRONG = {
    "unknown column: a": ["SELECT a FROM t AS q(x)"], "unknown column: q.a": ["SELECT 1 FROM t AS q(x) JOIN u ON q.a = k"],
    # A new name can be the one that another column keeps. DuckDB reads the first of them.
    "ambiguous column reference: b": ["SELECT b FROM t AS q(b)", "SELECT 1 FROM t AS q(b) JOIN u USING (b)", "SELECT 1 FROM t AS q(b) NATURAL JOIN u"],
    "column alias list has 4 names, but there are only 3 columns": ["SELECT * FROM t AS q(x, y, z, w)", "SELECT * FROM two AS q(x, y, z, w)"],
    "column alias list has 2 names, but there is only 1 column": [
        "SELECT * FROM range(3) AS q(x, y)", "SELECT * FROM (VALUES (1), (2)) AS q(x, y)", "WITH w(x) AS (SELECT 1) SELECT * FROM w AS q(x, y)",
        "SELECT 1 FROM t, LATERAL (SELECT count(*) FROM u WHERE k < t.a) l(x, y)"],
    "CTE 'w': column alias list has 2 names, but there is only 1 column": ["WITH w(x, y) AS (SELECT 1) SELECT * FROM w"],
    "view 'v': column alias list has 2 names, but there is only 1 column": ["CREATE VIEW v(x, y) AS SELECT 1 AS a"]}

CALLS = [
    "SELECT * FROM main.range(3)", 'SELECT * FROM MAIN."Range"(3)', "SELECT * FROM main.range (3) AS r", "SELECT * FROM main.generate_series(1, 5, 2) AS g(i)",
    "SELECT * FROM t JOIN main.range(2) r ON r.range = t.a", "SELECT * FROM t, main.range(2) ORDER BY ALL",
    "SELECT * FROM (SELECT max(range) AS m FROM main.range(4))", "WITH c AS (SELECT * FROM main.range(2)) SELECT count(*) AS n FROM c",
    # Without parentheses it is the table.
    "SELECT * FROM range", "SELECT * FROM main.range", "SELECT * FROM main.range AS r(x, y)", "SELECT r.x FROM main.range r(x, y), main.range(2)",
    "SELECT x FROM main.t AS q(x, y)", "SELECT x, y FROM temp.kept AS kept(x, y)"]
UNKNOWN = {"t": ["t(1)"], "main.t": ["main.t(1)", "main.t()", "main.t(a.x)", "main.t(x + 1)"], "main.nosuch": ["main.nosuch(3)"], "nosuch": ["nosuch(3)"], "temp.range": ["temp.range(3)"],
           "temp.kept": ["temp.kept(1)"], "nosuch.range": ["nosuch.range(3)", "t, nosuch.range(3)"], "nosuch.main.range": ["nosuch.main.range(3)"]}
NAMES = ["x, y", "X, Y", "date, value", "order, by", "left, count", '"a b", "A""q"']


def short(file):
    file.table("t", dict.fromkeys("abc", "BIGINT"), [(1, 10, 5), (2, 20, 6), (3, 30, 7)])
    file.table("u", dict.fromkeys("kb", "BIGINT"), [(1, 10), (2, 21)])
    file.statement("CREATE VIEW two(x, y) AS SELECT * FROM t")
    file.statement("CREATE TEMP VIEW one(x) AS SELECT * FROM two")
    for query in SHORT:
        file.query(query, whole="int64")
    # The columns of VALUES are col1, col2 and so on here, and col0, col1 there.
    file.query("SELECT * FROM (VALUES (1, 2, 3)) AS q(x)", ["x int64", "col2 int64", "col3 int64"])
    file.query("SELECT * FROM t AS q(b) WHERE c = 5", ["b int64", "b_1 int64", "c int64"])
    for view in ("two", "one"):
        file.query(f"DESCRIBE {view}", ["column_name utf8", "column_type utf8", "null utf8", "key utf8"], [(name, "int64", "YES", "") for name in "xyc"], nosort=True)
    file.parquet("p", pa.table({"a": [1], "b": [2], "c": [3]}))
    path = f"'{file.path.as_posix()}.p.0.parquet'"
    for source in ("p", path, f"read_parquet({path})"):
        file.query(f"SELECT * FROM {source} AS q(x, y)")
    for message, statements in WRONG.items():
        file.refused("Invalid", message, *statements)


def calls(file):
    table = "CREATE TABLE {} AS SELECT * FROM (VALUES {}) v(a, b)"
    # `range` is a table with the name of a function.
    for name, rows in {"t": "(1, 10), (2, 20)", "range": "(5, 6)"}.items():
        file.statement(table.format(name, rows))
    file.statement(table.format("kept", "(7, 8)").replace("CREATE", "CREATE TEMP"))
    for query in CALLS:
        file.query(query, whole="int64")
    # DuckDB has its functions in a catalog called system.
    file.query("SELECT * FROM quixote.main.range(2)", ["range int64"], [(0,), (1,)])
    for name, statements in UNKNOWN.items():
        file.refused("NotImplemented", f"unknown table function: {name}", *statements, form="SELECT * FROM {}")
    # Up to 0.5.1 a list of names after a table with a schema named its columns. The error shows how to do that.
    for name, rows in {"t": [(1, 10), (2, 20)], "main.t": [(1, 10), (2, 20)], "quixote.main.t": [(1, 10), (2, 20)], "temp.kept": [(7, 8)]}.items():
        for columns in NAMES:
            advice = f"{name} AS {name.rsplit('.')[-1]}({columns})"
            file.refused("NotImplemented", f"to name the columns of a table, write {advice}", f"SELECT * FROM {name}({columns})")
            names = [quote(column.strip('"').replace('""', '"'), False) for column in columns.split(", ")]
            file.query(f"SELECT * FROM {advice}", [f"{column} int64" for column in names], rows)


def files(file):
    file.parquet("range", pa.table({"a": [1, 2], "b": [10, 20]}))
    path = f"'{file.path.as_posix()}.range.0.parquet'"
    for query in ("SELECT a FROM main.range", "SELECT * FROM main.range(1)", f"SELECT b FROM main.read_parquet({path})"):
        file.query(query)
    file.refused("NotImplemented", "unknown table function: other.read_parquet", f"SELECT b FROM other.read_parquet({path})")


FILES = {"short": short, "calls": calls, "files": files}
