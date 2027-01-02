"""Subqueries that read GROUPING() or a computed group key of the query around them, which grouping sets can leave out."""

TABLES = {"t": ({"g": "BIGINT", "h": "VARCHAR", "v": "BIGINT"}, [(1, "a", 1), (1, "b", 2), (2, "b", 3), (None, "b", 4), (3, None, 5)]),
            "u": ({"k": "BIGINT", "w": "BIGINT"}, [(0, 2), (1, 1), (5, 0)])}

GROUPS = ["GROUP BY ROLLUP (g, h)", "GROUP BY GROUPING SETS ((h), (g, h), (g), ())", "GROUP BY g, h"]
BESIDE = [
    "GROUPING(g) IN (SELECT 1)",
    "GROUPING(g, h) NOT IN (SELECT k FROM u)",
    "GROUPING(g) + GROUPING(h) IN (SELECT w FROM u)",
    "(GROUPING(h), g) IN (SELECT k, w FROM u)",
    "GROUPING() IN (SELECT k FROM u)",
    "GROUPING(g) IN (SELECT k FROM u WHERE w < sum(t.v) - 3)",
    "GROUPING(h) = ANY (SELECT w FROM u WHERE w <> 2)",
]
INSIDE = [
    "(SELECT GROUPING(g))",
    "(SELECT GROUPING(g, h) + 1)",
    "(SELECT max(k) FROM u WHERE k <= GROUPING(t.g, t.h))",
    "(SELECT count(*) FROM u WHERE GROUPING(h) = 1)",
    "(SELECT max(k + GROUPING(h)) FROM u WHERE k < 2)",
    "EXISTS (SELECT 1 FROM u WHERE u.k = GROUPING(h) AND u.w = 1)",
    "GROUPING(g) IN (SELECT k FROM u WHERE w > GROUPING(h))",
    "(SELECT (SELECT GROUPING(g)) + GROUPING(h))",
    "(SELECT sum(x) FROM (SELECT k + GROUPING(h) AS x FROM u) q)",
    "(SELECT count(*) FROM (SELECT k FROM u UNION SELECT GROUPING(g) + 7) q)",
    # The subquery has groups of its own, and the table there has a g too.
    "(SELECT GROUPING(t.g) FROM t AS s LIMIT 1)",
    "(SELECT max(GROUPING(s.g)) OVER () FROM t AS s GROUP BY ROLLUP (s.g) LIMIT 1)",
    "(SELECT GROUPING(t.g) FROM u GROUP BY k LIMIT 1)",
    "(SELECT GROUPING(t.h) + GROUPING(k) FROM u GROUP BY k LIMIT 1)",
    "(SELECT GROUPING(g) AS g)",
]

WITH_SETS = [
    "SELECT g FROM t GROUP BY ROLLUP (g) ORDER BY GROUPING(g) IN (SELECT 1), g NULLS LAST",
    "SELECT g FROM t GROUP BY ROLLUP (g) ORDER BY (SELECT GROUPING(g)) DESC, g NULLS LAST",
    "SELECT g FROM t GROUP BY ROLLUP (g) QUALIFY row_number() OVER (ORDER BY g NULLS LAST) + GROUPING(g) IN (SELECT 1)",
    "SELECT DISTINCT ON (GROUPING(g) IN (SELECT 1)) GROUPING(g) AS x FROM t GROUP BY ROLLUP (g)",
    "SELECT g + 1 AS e, (SELECT GROUPING(g + 1)) AS x FROM t GROUP BY ROLLUP (g + 1)",
]

# A computed key is NULL where it is left out. Its columns can be there all the same, if they are keys too.
COMPUTED = ["ROLLUP (g, g % 2)", "CUBE (g % 2, g)", "GROUPING SETS ((g), (g, g % 2), (g % 2))", "ROLLUP (g, e)", "g, g % 2"]
OF_COMPUTED = [
    ("(SELECT t.g % 2)", "= 1"),
    ("(SELECT count(*) FROM u WHERE k >= g % 2)", "> 0"),
    ("EXISTS (SELECT 1 FROM u WHERE k = t.g % 2)", ""),
    ("(1 IN (SELECT k * (g % 2) FROM u))", ""),
    ("(SELECT sum(x) FROM (SELECT k AS x FROM u UNION ALL SELECT t.g % 2) q)", "> 6"),
    # An output column of the subquery has the name of the outer one. It means itself only in what comes after it.
    ("(SELECT t.g % 2 AS g)", "= 1"),
    ("(SELECT max(y) FROM (SELECT k AS g, g % 2 AS y FROM u) q)", "= 1"),
    ("(SELECT count(*) FROM (SELECT k AS g FROM u WHERE t.g % 2 = 1) q)", "> 0"),
    ("(SELECT max(k) AS g FROM u HAVING max(g % 2 + k) > 5)", "= 5"),
]
# DuckDB refuses these without the name of the table. The subquery reads the outer column here, so it is the key.
ONLY_OUTER = ["(SELECT {} AS g)", "(SELECT max({} + k) AS g FROM u)", "(SELECT max(y) FROM (SELECT {} AS y, k AS g FROM u) q)"]
TIMES = ["current_date", "CURRENT_TIMESTAMP", "today()"]
OF_TIMES = ["(SELECT t.d < {})", "EXISTS (SELECT 1 FROM u WHERE t.d < {})", "(SELECT count(*) FROM u WHERE (d < {}) IS NULL)"]

NO_GROUPING = [
    "SELECT v, (SELECT GROUPING(v)) AS x FROM t",
    "SELECT g, (SELECT GROUPING(v)) AS x FROM t GROUP BY ROLLUP (g)",
    "SELECT g, (SELECT GROUPING()) AS x FROM t GROUP BY ROLLUP (g)",
    "SELECT g, (SELECT GROUPING(k) FROM u) AS x FROM t GROUP BY ROLLUP (g)",
    "SELECT g, (SELECT GROUPING(t.v) FROM u GROUP BY k LIMIT 1) AS x FROM t GROUP BY ROLLUP (g)",
    "SELECT g FROM t WHERE (SELECT GROUPING(g)) = 1 GROUP BY ROLLUP (g)",
]
# The columns of these are not known in time, and one of them could be the name in the key.
UNCLEAR = ["(SELECT u.* FROM u WHERE k >= t.g)", "(SELECT * EXCLUDE (w) FROM u WHERE k >= t.g)", "(WITH c AS (SELECT * FROM u) SELECT * FROM c WHERE k >= t.g)",
           "(SELECT k FROM u WHERE k >= t.g UNION BY NAME SELECT k FROM u)"]


def grouping_sets(file):
    start(file)
    for groups in GROUPS:
        for value in BESIDE + INSIDE:
            file.query(f"SELECT g, h, count(*) AS n, {value} AS x FROM t {groups}")
    for condition in ("GROUPING(g) IN (SELECT 1)", "GROUPING(h) NOT IN (SELECT 1)", "EXISTS (SELECT 1 FROM u WHERE w = GROUPING(g, h))",
                      "(SELECT GROUPING(g)) = 1 AND count(*) > 1"):
        file.query(f"SELECT g, h, sum(v) AS s FROM t GROUP BY CUBE (g, h) HAVING {condition}")
    for query in WITH_SETS:
        file.query(query)
    file.query("SELECT g, sum((SELECT GROUPING(g))) OVER () AS x FROM t GROUP BY ROLLUP (g)")


def computed_keys(file):
    start(file)
    for groups in COMPUTED:
        for value, condition in OF_COMPUTED:
            file.query(f"SELECT g, g % 2 AS e, {value} AS x FROM t GROUP BY {groups}")
            file.query(f"SELECT g, g % 2 AS e FROM t GROUP BY {groups} HAVING {value} {condition}")
        for value in ONLY_OUTER:
            sql = f"SELECT g, g % 2 AS e, {value} AS x FROM t GROUP BY {groups}"
            file.query(sql.format("g % 2"), duckdb=sql.replace(" AS g", " AS other").format("t.g % 2"))
    for now in TIMES:
        for value in OF_TIMES:
            file.query(f"SELECT d, {value.format(now)} AS x FROM (SELECT DATE '2020-01-01' + CAST(v AS INTEGER) AS d FROM t) AS t GROUP BY ROLLUP (d, d < {now})")
    # A column with the name of a time.
    source, key = '(SELECT g, v AS "current_date" FROM t)', '(g + "current_date")'
    file.query(f'SELECT g, (SELECT {key}) AS x FROM {source} AS t GROUP BY ROLLUP (g, "current_date", {key})')
    file.query(f'SELECT g, (SELECT max({key}) FROM (SELECT 5 AS "current_date") q) AS x FROM {source} AS t GROUP BY g')


def refused(file):
    start(file)
    for query in NO_GROUPING:
        file.refused("Invalid", "GROUPING", query)
    # An element in parentheses can be an expression that goes on after them. Parsed twice at each level, it would take 2^30 steps.
    sql = "1"
    for _ in range(30):
        sql = f"(0+(SELECT 1 GROUP BY ROLLUP({sql}+1)))"
    file.refused("Invalid", "too many grouping keys", f"SELECT {sql}")
    for groups in ("ROLLUP ((v + 1) * 2)", "CUBE ((v + 1) * 2, (g))", "GROUPING SETS (((v + 1) * 2), ())"):
        file.query(f"SELECT (v + 1) * 2 AS e, count(*) AS n FROM t GROUP BY {groups}")
    for source in UNCLEAR:
        sql = f"SELECT g, (SELECT count(*) FROM {source} AS q WHERE g % 2 = 1) AS x FROM t GROUP BY "
        file.refused("NotImplemented", "group key", sql + "ROLLUP (g, g % 2)")
        file.query(sql + "g, g % 2")
        file.query(sql + "ROLLUP (g)")
        file.query(f"SELECT g, (SELECT count(*) FROM {source} AS q WHERE e = 1) AS x FROM (SELECT g, g % 2 AS e FROM t) AS t GROUP BY ROLLUP (g, e)")


def start(file):
    file.whole = "int64"
    for name, (columns, rows) in TABLES.items():
        file.table(name, columns, rows)


FILES = {"grouping_sets": grouping_sets, "computed_keys": computed_keys, "refused": refused}
