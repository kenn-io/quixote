"""A value that fails is no error in a row that a condition above it drops, however far above, and always is one in a row that stays. The rows with g = 1 fail here, and the
others have g = 0 or 2. The right answer is that of DuckDB over a table without the rows that fail."""

ROWS = 24
COLUMNS = {  # What each column has in a good row and in a bad one.
    "a": ("INTEGER", "{i} + 5", "2147483647"), "l": ("BIGINT", "{i} * 7", "1099511627776"), "m": ("BIGINT", "-{i}", "-9223372036854775807 - 1"), "z": ("INTEGER", "{i} % 3 + 1", "0"),
    "s": ("VARCHAR", "({i} * 3)::VARCHAR", "'x'"), "d": ("VARCHAR", "'2024-01-0' || ({i} % 8 + 1)", "'2024-13-01'"), "p": ("DECIMAL(9, 2)", "{i} / 4", "99999.25"),
    "w": ("DECIMAL(38, 0)", "{i}", "99999999999999999999")}
VALUES = [
    ("a + a", "integer overflow"), ("CAST(l AS INTEGER)", "does not fit int32"), ("abs(m)", "expression overflow"), ("10::INTEGER // z", "division by zero"), ("10::INTEGER % z", "division by zero"),
    ("CAST(s AS INTEGER)", "a string cannot be converted to int32"), ("CAST(d AS DATE)", "a string cannot be converted to date32"), ("CAST(p AS DECIMAL(5, 2))", "does not fit decimal128(5, 2)"),
    ("w * w", "decimal arithmetic overflow"), ("CASE WHEN i >= 0 THEN CAST(l AS INTEGER) END", "does not fit int32"), ("length(CAST(CAST(s AS INTEGER) AS VARCHAR))", "a string cannot be converted to int32")]
BOTH = "SELECT i, g, {V} AS x FROM t UNION ALL SELECT i + 100::INTEGER, g, {V} FROM t WHERE i > 9"
# {C} is a condition over the columns i and g of q.
PLACES = {
    "nested": "SELECT x FROM (SELECT i, g, {V} AS x FROM t) q WHERE {C}",
    "union": f"SELECT x FROM ({BOTH}) q WHERE {{C}}",
    "a constant of each side": "SELECT i, x FROM (SELECT i, 1 AS side, g, {V} AS x FROM t UNION ALL SELECT i, 2, g, {V} FROM t) q WHERE side = 2 AND {C}",
    "one side cannot fail": "SELECT x FROM (SELECT i, g, {V} AS x FROM t UNION ALL SELECT i, g, min({V}) OVER () FROM t WHERE g = 0) q WHERE {C}",
    # The LIMIT comes first, so this side has to be tested above.
    "one side with LIMIT": "SELECT i, x FROM (SELECT i, g, {V} AS x FROM t UNION ALL (SELECT i, g + 2::INTEGER, {V} FROM t WHERE g = 0 ORDER BY i LIMIT 5)) q WHERE {C}",
    "union of unions": f"SELECT x FROM (SELECT * FROM ({BOTH}) r UNION ALL SELECT * FROM ({BOTH}) s WHERE i > 5) q WHERE {{C}}",
    "two readers": f"WITH q AS ({BOTH}) SELECT x FROM q WHERE {{C}} UNION ALL SELECT x FROM q WHERE i > 3 AND {{C}}",
    "two readers of groups": "WITH q AS (SELECT g, i % 5::INTEGER AS i, max({V}) AS x FROM t GROUP BY g, i % 5::INTEGER) SELECT x FROM q WHERE {C} UNION ALL SELECT q.x FROM q, (SELECT 2::INTEGER AS i) o WHERE q.i = o.i AND {C}",
    "sorted": "SELECT x FROM (SELECT i, g, {V} AS x FROM t ORDER BY i) q WHERE {C}",
    "sorted by the value": "SELECT x FROM (SELECT i, g, {V} AS x FROM t ORDER BY x, i) q WHERE {C}",
    "distinct": "SELECT x FROM (SELECT DISTINCT i % 5::INTEGER AS i, g, {V} AS x FROM t) q WHERE {C}",
    "union without duplicates": "SELECT x FROM (SELECT i % 5::INTEGER AS i, g, {V} AS x FROM t UNION SELECT i % 3::INTEGER, g, {V} FROM t) q WHERE {C}",
    "groups": "SELECT i, x FROM (SELECT i % 5::INTEGER AS i, g, max({V}) AS x FROM t GROUP BY i % 5::INTEGER, g) q WHERE {C}",
    "groups by the value": "SELECT x, n FROM (SELECT i % 5::INTEGER AS i, g, {V} AS x, count(*) AS n FROM t GROUP BY i % 5::INTEGER, g, {V}) q WHERE {C}",
    # The condition is about a value that the step computes.
    "computed column": "SELECT x FROM (SELECT i, CASE g WHEN 1 THEN 1 WHEN 2 THEN 2 ELSE 0 END AS g, {V} AS x FROM t UNION ALL SELECT i % 7::INTEGER, g, {V} FROM t WHERE i > 9) q WHERE {C}",
    "computed key": "SELECT i, x FROM (SELECT i % 5::INTEGER AS i, CASE g WHEN 1 THEN 1 WHEN 2 THEN 2 ELSE 0 END AS g, max({V}) AS x FROM t GROUP BY i % 5::INTEGER, CASE g WHEN 1 THEN 1 WHEN 2 THEN 2 ELSE 0 END) q WHERE {C}",
    "computed above": "SELECT i, x FROM (SELECT i % 5::INTEGER AS i, CASE g WHEN 1 THEN 1 WHEN 2 THEN 2 ELSE 0 END AS g, x FROM (SELECT i, g, {V} AS x FROM t ORDER BY i) p) q WHERE {C}",
    "groups above": f"SELECT g, count(x) AS n, min(x) AS x FROM ({BOTH}) q WHERE {{C}} GROUP BY g",
    "a condition below, too": "SELECT i, n FROM (SELECT i % 5::INTEGER AS i, g, count(*) AS n FROM t WHERE {V} IS NOT NULL GROUP BY i % 5::INTEGER, g) q WHERE {C}",
    "a window": "SELECT x, r FROM (SELECT i, g, {V} AS x, row_number() OVER (PARTITION BY g ORDER BY i) AS r FROM t) q WHERE {C}",
    "a value of a value": "SELECT i, x FROM (SELECT i, g, x IS NULL AS x FROM (SELECT i, g, {V} AS x FROM t ORDER BY i) p) q WHERE {C}",
    "a union in a join": f"SELECT q.x, o.k FROM ({BOTH}) q JOIN o ON q.i % 4 = o.k WHERE {{C}}",
    "a union left of a LEFT JOIN": f"SELECT q.x, o.k FROM ({BOTH}) q LEFT JOIN o ON q.i % 4 = o.k WHERE {{C}}",
    "groups in a join": "SELECT q.x, o.k FROM (SELECT i % 5::INTEGER AS i, g, max({V}) AS x FROM t GROUP BY i % 5::INTEGER, g) q JOIN o ON q.i = o.k WHERE {C}"}
GROUPS = "SELECT i % 5::INTEGER AS i, g, max({V}) AS x, count(*) AS n FROM t GROUP BY i % 5::INTEGER, g"
# Only a part of the condition is about the keys, the columns trade their names, and the readers of a CTE want other rows.
MORE = {
    "keys and totals": f"SELECT q.i, q.x FROM ({GROUPS}) q WHERE {{C}} AND ((q.g = 0 AND q.n > 1) OR (q.g = 2 AND q.n < 2))",
    "a computed key and totals": "SELECT i, x FROM (SELECT i % 5::INTEGER AS i, g + 1::INTEGER AS h, max({V}) AS x, count(*) AS n FROM t GROUP BY i % 5::INTEGER, g + 1::INTEGER) q"
                                 " WHERE (h = 1 AND n > 1) OR (h = 3 AND n < 2)",
    # Both zeros are one key, and a comparison says the same of them.
    "a key with both zeros": "SELECT abs(z) AS z, x, n FROM (SELECT CASE WHEN g = 0 AND i % 2 = 0 THEN -0.0::DOUBLE ELSE g / 2 END AS z, max({V}) AS x, count(*) AS n FROM t GROUP BY 1) q WHERE z < 0.5::DOUBLE OR z = 9::DOUBLE",
    "columns trade names": "SELECT * FROM (SELECT g AS i, i AS g, x FROM (SELECT i, g, {V} AS x FROM t ORDER BY i) r) q WHERE q.i <> 1",
    "two readers, two conditions": f"WITH q AS ({GROUPS}) SELECT q.x, p.x AS y FROM q, q p WHERE q.i = p.i AND {{C}} AND p.g = 2",
    "computed text": "SELECT i, k, x FROM (SELECT i, upper(CAST(g AS VARCHAR)) AS k, {V} AS x FROM t WHERE i > 1 UNION ALL SELECT i, 'a', {V} FROM t WHERE g = 0) q WHERE k <> '1' AND i < 20",
    "computed text as key": "SELECT i, k, x, n FROM (SELECT i % 5::INTEGER AS i, upper(CAST(g AS VARCHAR)) AS k, max({V}) AS x, count(*) AS n FROM t WHERE i > 1 GROUP BY i % 5::INTEGER, upper(CAST(g AS VARCHAR))) q"
                            " WHERE k IN ('0', '2') AND i <> 3",
    "computed text, distinct": "SELECT i, k, x FROM (SELECT DISTINCT i % 5::INTEGER AS i, lower(CAST(g AS VARCHAR)) AS k, {V} AS x FROM t) q WHERE k <> '1'",
    # Groups with i = 4 have one row each. The total drops them, and it cannot come along to where the division is.
    "a condition that fails": f"SELECT q.i, q.x FROM ({GROUPS}) q WHERE {{C}} AND q.n > 1 AND 10 // (q.i - 4) <> 0",
    # One computed text drops the row, and the other one fails in it.
    "a text that fails": "SELECT i, k FROM (SELECT i, upper(CAST(g AS VARCHAR)) AS u, CAST(CAST(s AS INTEGER) AS VARCHAR) AS k, {V} AS x FROM t UNION ALL"
                         " SELECT i, 'a', 'b', {V} FROM t WHERE g = 0) q WHERE k <> '6' AND u <> '1'",
    "one reader wants all": f"WITH q AS ({GROUPS.replace(' GROUP', ' WHERE g <> 1 GROUP')}) SELECT q.x, (SELECT count(*) FROM q) AS n FROM q WHERE {{C}}"}
WANTS_ALL = f"WITH q AS ({GROUPS}) SELECT q.x, (SELECT count(x) FROM q) AS n FROM q WHERE {{C}}"
# These leave no bad row, and the others leave at least one in every place.
DROP = ["q.g = 0", "q.g IN (0, 5)", "(q.g = 0 OR q.g = 7)", "NOT (q.g = 1)", "coalesce(q.g, 1) = 0", "CAST(q.g AS VARCHAR) LIKE '0%'", "q.g <> 1 AND q.i >= 0", "q.g < 1 AND 10 // (q.g + 1) = 10",
        "q.i % 2 = 0 AND q.g BETWEEN -1 AND 0", "q.g = 0 AND q.x IS NOT NULL"]
KEEP = ["q.g = 1", "q.g <= 1", "q.g IS NOT NULL", "(q.g = 0 OR q.i < 5)", "q.i >= 0", "q.g + 1 = 2", "q.x IS NOT NULL", "(q.x IS NOT NULL OR q.g = 1)"]


def tables(file):
    columns = ", ".join(f"CASE WHEN i % 3 = 1 THEN ({bad})::{kind} ELSE ({good.format(i='i')})::{kind} END AS {name}" for name, (kind, good, bad) in COLUMNS.items())
    sql = f"CREATE TABLE t AS SELECT i::INTEGER AS i, (i % 3)::INTEGER AS g, {columns} FROM range({ROWS}) r(i)"
    file.statement(sql, duckdb=sql + " WHERE i % 3 <> 1")
    file.statement("CREATE TABLE o AS SELECT i::INTEGER AS k FROM range(4) r(i)")


def dropped(file):
    tables(file)
    for value, _ in VALUES:
        for place in [*PLACES.values(), *MORE.values()]:
            for condition in file.random.sample(DROP, 3 if "{C}" in place else 1):
                if "q.x" not in condition or " AS x" in place:
                    file.query(place.replace("{V}", value).replace("{C}", condition))


def kept(file):
    tables(file)
    for value, message in VALUES:
        for place in PLACES.values():
            for condition in file.random.sample(KEEP, 2):
                if "q.x" not in condition or " AS x" in place:
                    file.refused("Invalid", message, place.replace("{V}", value).replace("{C}", condition))
        file.refused("Invalid", message, WANTS_ALL.replace("{V}", value).replace("{C}", file.random.choice(DROP)))


FILES = {"dropped": dropped, "kept": kept}
