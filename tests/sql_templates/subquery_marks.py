"""IN, EXISTS, ANY and ALL, with rows of values too: true, false or unknown, wherever a condition can stand."""

# The names are those of a shop: each row of s is a sale, and r, rn and none say how much each person should sell.
SALES = {"id": "BIGINT", "qty": "BIGINT", "amount": "BIGINT", "team": "VARCHAR", "rep": "VARCHAR", "region": "VARCHAR"}
QUOTAS = {"rep": "VARCHAR", "region": "VARCHAR", "team": "VARCHAR", "quota": "BIGINT"}
TABLES = {
    "s": (SALES, [(1, 20, 150, "a", "alice", "north"), (2, 10, 100, "a", "bob", "north"), (3, 2, 75, "b", "carol", "south"), (4, 5, 50, "a", None, "north"),
                  (5, 1, None, None, "alice", None), (6, 18, 120, "c", None, None), (7, 10, 200, "b", "erin", "south"), (8, 4, 300, "d", "dave", "east")]),
    # Fewer rows than the subquery has, so the join has its sides the other way round.
    "few": (SALES, [(1, 16, 50, "a", "r1", "north"), (2, 4, 150, "b", None, "south"), (3, 1, None, None, "r99", None)]),
    "r": (QUOTAS, [("alice", "north", "a", 75), ("alice", "north", "a", 120), ("carol", "south", "b", 100), ("erin", "north", "b", 50)]),
    "rn": (QUOTAS, [("alice", "north", "a", 75), (None, "north", "a", None), ("carol", None, "b", 100), (None, None, "c", 50), ("erin", "south", None, 120)]),
    "many": (QUOTAS, [(f"r{i}" if i % 5 else None, None if i % 4 == 3 else "north", "ab"[i % 2], i * 10 if i % 7 else None) for i in range(30)])}
MORE = ["CREATE TABLE nobody AS SELECT * FROM s WHERE false", "CREATE TABLE none AS SELECT * FROM r WHERE false"]

# What is compared, how, and the columns of the subquery.
MARKS = [("s.rep", "IN", "r.rep"), ("s.rep", "NOT IN", "r.rep"), ("", "EXISTS", "1"), ("", "NOT EXISTS", "1"),
         *((side, f"{operator} {of}", column) for side, column in (("s.amount", "r.quota"), ("s.rep", "r.rep"))
           for of in ("ANY", "ALL") for operator in ("=", "<>", "<", "<=", ">", ">=")),
         ("(s.region, s.rep)", "IN", "r.region, r.rep"), ("(s.region, s.rep)", "NOT IN", "r.region, r.rep"),
         ("(s.region, s.rep, s.team)", "IN", "r.region, r.rep, r.team"), ("(s.region, s.rep, s.team)", "NOT IN", "r.region, r.rep, r.team")]
RELATED = ["", "r.team = s.team", "r.team = s.team AND r.quota > s.amount", "r.quota > s.amount", "r.team = s.team AND r.rep IS DISTINCT FROM s.rep",
           "(r.team, r.region) = (s.team, s.region)"]
PLACES = [
    "SELECT s.id FROM {s} s WHERE {mark}",
    "SELECT s.id FROM {s} s WHERE NOT ({mark})",
    "SELECT s.id FROM {s} s WHERE s.qty > 15 OR {mark}",
    "SELECT s.id FROM {s} s WHERE NOT (s.qty > 15 OR {mark})",
    "SELECT s.id, CASE WHEN {mark} THEN 'yes' WHEN NOT ({mark}) THEN 'no' ELSE 'unknown' END AS answer FROM {s} s",
    "SELECT count(*) FILTER (WHERE {mark}) AS n, sum(CASE WHEN {mark} THEN s.qty ELSE 0 END) AS total FROM {s} s",
    "SELECT s.id FROM {s} s ORDER BY ({mark}) DESC NULLS LAST, s.id",
    "SELECT {mark} AS mark, count(*) AS n, count(DISTINCT CASE WHEN {mark} THEN s.team END) AS teams FROM {s} s GROUP BY 1",
    "SELECT s.id, o.id AS other FROM {s} s JOIN s o ON s.team = o.team WHERE o.qty > 9 OR {mark}",
    "SELECT ({mark}) IN (SELECT true) AS nested, s.id FROM {s} s"]


def mark(side, how, columns, table, related, duckdb=False):
    if duckdb and related.startswith("("):
        # DuckDB compares rows of values as it does structs, in which two NULLs are equal.
        related = "r.team = s.team AND r.region = s.region"
    where = f" WHERE {related}" if related else ""
    if duckdb and "," in side:
        # And it cannot compare rows with those of a subquery that reads the outer query. This is what IN means.
        equal = " AND ".join(f"{a} = {b}" for a, b in zip(side.strip("()").split(", "), columns.split(", ")))
        found = f"(SELECT CASE WHEN bool_or(e) THEN true WHEN bool_or(e IS NULL) THEN NULL ELSE false END FROM (SELECT {equal} AS e FROM {table} r{where}) q)"
        return f"(NOT {found})" if how == "NOT IN" else found
    return f"{side} {how} (SELECT {columns} FROM {table} r{where})".strip()


def values(file):
    """Each mark in the SELECT list, for each table and relation."""
    start(file)
    for one in file.all(s=["s", "few"], table=["r", "rn", "none", "many"], related=RELATED):
        for some in (MARKS[:4], MARKS[4:16], MARKS[16:28], MARKS[28:]):
            sql, theirs = (f"SELECT s.id, {', '.join(mark(*m, one['table'], one['related'], words) + f' AS m{i}' for i, m in enumerate(some))} FROM {one['s']} s"
                           for words in (False, True))
            file.query(sql, duckdb=theirs)


def places(file):
    start(file)
    # As the whole condition, a mark becomes a join, in another way for each relation and for either side that has fewer rows.
    alone = [{**one, "place": PLACES[0], "table": table} for s, table in (("s", "rn"), ("few", "many")) for one in file.all(s=[s], mark=MARKS, related=RELATED)]
    for one in alone + file.some(300, place=PLACES[1:], s=["s", "s", "few", "nobody"], mark=MARKS, table=["r", "rn", "rn", "none", "many"], related=RELATED):
        sql, theirs = (one["place"].format(s=one["s"], mark=mark(*one["mark"], one["table"], one["related"], words)) for words in (False, True))
        file.query(sql, duckdb=theirs)


OTHERS = [
    # A NULL without a type takes that of the other side.
    "SELECT NULL IN (SELECT rep FROM r) AS a, NULL IN (SELECT rep FROM none) AS b, NULL NOT IN (SELECT rep FROM none) AS c, NULL IN (SELECT NULL) AS d",
    "SELECT id, NULL IN (SELECT rep FROM r) AS a, rep IN (SELECT NULL) AS b, rep IN (VALUES (NULL)) AS c, rep IN (SELECT NULL FROM r) AS d, "
    "rep NOT IN (SELECT NULL FROM none) AS e, (region, rep) IN (SELECT 'north', NULL FROM r) AS f, (region, rep) NOT IN (SELECT 'north', NULL FROM r) AS g FROM s",
    "SELECT id, NULL > ALL (SELECT quota FROM none) AS a, NULL > ALL (SELECT quota FROM r) AS b, NULL < ANY (SELECT quota FROM none) AS c, "
    "NULL = ANY (SELECT quota FROM r) AS d, amount > ALL (SELECT NULL FROM r) AS e, amount > ALL (SELECT NULL FROM none) AS f FROM s",
    "SELECT id FROM s WHERE rep IN (SELECT NULL)",
    "SELECT id FROM s WHERE rep NOT IN (SELECT NULL FROM r)",
    "SELECT s.id FROM s JOIN r ON s.team = r.team WHERE s.rep IN (SELECT NULL)",
    "SELECT s.id FROM s CROSS JOIN r WHERE s.rep IN (SELECT NULL FROM r)",
    # One value, and other forms of a subquery.
    "SELECT id, amount = ALL (SELECT 100) AS a, amount != ANY (SELECT 100) AS b, amount = ALL (SELECT 100 UNION ALL SELECT NULL) AS c, "
    "amount != ANY (SELECT 100 UNION ALL SELECT NULL) AS d FROM s",
    "SELECT id, rep IN (SELECT 'alice' UNION ALL SELECT NULL) AS a, rep IN (VALUES ('carol'), (NULL)) AS b, rep IN (SELECT rep FROM r ORDER BY rep LIMIT 1) AS c FROM s",
    "SELECT id, EXISTS (SELECT count(*) FROM r WHERE r.rep = s.rep) AS a, NOT EXISTS (SELECT count(*) FROM r WHERE r.rep = s.rep) AS b, "
    "amount IN (SELECT max(r.quota) FROM r WHERE r.team = s.team) AS c, amount > ALL (SELECT max(r.quota) FROM r WHERE r.team = s.team) AS d, "
    "amount NOT IN (SELECT max(r.quota) FROM r WHERE r.team = s.team) AS e FROM s",
    *(f"SELECT id FROM s WHERE amount {how} (SELECT max(r.quota) FROM r WHERE r.team = s.team)" for how in ("IN", "NOT IN")),
    "SELECT id, CAST(qty AS INTEGER) IN (SELECT quota FROM r) AS a FROM s",
    "SELECT id FROM s WHERE region IN ((SELECT 'north') UNION (SELECT 'south'))",
    # Around it a grouping, and the mark over its aggregate or its key.
    "SELECT team, count(*) AS n FROM s GROUP BY team HAVING count(*) > 2 OR team IN (SELECT team FROM r)",
    "SELECT team, count(*) AS n FROM s GROUP BY team HAVING count(*) > 2 OR EXISTS (SELECT 1 FROM r WHERE r.team = s.team)",
    "SELECT team, sum(qty) IN (SELECT quota FROM r) AS a, sum(qty) > ALL (SELECT quota FROM r) AS b, (team, count(*)) IN (SELECT team, 3 FROM r) AS c FROM s GROUP BY team",
    "SELECT team, sum(qty) AS n FROM s GROUP BY team HAVING (team, sum(qty)) IN (SELECT team, 35 FROM r) OR sum(amount) > ALL (SELECT quota FROM r)",
    "SELECT team FROM s GROUP BY team HAVING sum(amount) > ALL (SELECT r.quota FROM r WHERE r.team = s.team AND r.rep <> s.team) OR count(*) > 2",
    "SELECT sum(amount) IN (SELECT quota FROM r) AS a, sum(amount) > ALL (SELECT quota FROM r) AS b FROM s",
    # Over a window function.
    "SELECT id, row_number() OVER (ORDER BY id) IN (SELECT 1) AS a, row_number() OVER (ORDER BY id) = ANY (SELECT 1) AS b, "
    "row_number() OVER (ORDER BY id) * 25 IN (SELECT r.quota FROM r WHERE r.team = s.team) AS c, "
    "row_number() OVER (ORDER BY id) * 25 <= ANY (SELECT r.quota FROM r WHERE r.team = s.team) AS d FROM s",
    "SELECT id FROM s ORDER BY (row_number() OVER (ORDER BY id) IN (SELECT 1)) DESC, (row_number() OVER (ORDER BY id) = ANY (SELECT 3)) DESC, id",
    # A parenthesis begins an expression or a row of values, and its first part is a subquery.
    "SELECT id FROM s WHERE ((SELECT max(region) FROM r), rep) IN (SELECT 'south', rep FROM r)",
    "SELECT ((SELECT 1) + 2) AS v",
    "SELECT id FROM s WHERE id IN ((SELECT 1), (SELECT 3))",
    # Several marks beside each other.
    "SELECT count(*) AS n FROM s WHERE qty > 100 OR rep IN (SELECT r.rep FROM r WHERE r.team = s.team AND r.quota > s.qty * 7) "
    "OR EXISTS (SELECT 1 FROM r WHERE r.team = s.team AND r.quota > s.amount + 1) OR amount > ALL (SELECT r.quota FROM r WHERE r.team = s.team AND r.quota > s.qty + 2)"]
TYPES = {"f": ("DOUBLE", ["'1.0'", "'NaN'", "'-2.5'", "NULL"], ["'1.0'", "'NaN'"]), "d": ("DATE", ["'2024-01-01'", "'2024-06-01'", "NULL", "'2024-12-01'"], ["'2024-06-01'", "'2024-01-01'"]),
         "b": ("BOOLEAN", ["true", "false", "NULL", "true"], ["false", "true"]), "p": ("DECIMAL(10, 2)", ["10.00", "20.50", "NULL", "5.25"], ["10.00", "15.00"])}
EQUAL_ROWS = [
    "SELECT s.id, r.quota FROM s, r WHERE {equal}",
    "SELECT s.id, r.quota FROM s LEFT JOIN r ON {equal}",
    "SELECT s.id FROM s WHERE EXISTS (SELECT 1 FROM r WHERE {equal})",
    "SELECT s.id, (SELECT max(r.quota) FROM r WHERE {equal}) AS most FROM s"]


def others(file):
    start(file)
    for query in OTHERS:
        file.query(query)
    file.statement("CREATE TABLE left_out AS SELECT * FROM s")
    file.statement("DELETE FROM left_out WHERE qty > 15 OR rep IN (SELECT rep FROM r WHERE team = 'a')")
    file.query("SELECT id FROM left_out")
    for name, (kind, left, right) in TYPES.items():
        file.statement(f"CREATE TABLE l_{name} AS SELECT i::BIGINT AS id, v::{kind} AS v FROM (VALUES {', '.join(f'({i}, {v})' for i, v in enumerate(left))}) t(i, v)")
        file.statement(f"CREATE TABLE r_{name} AS SELECT v::{kind} AS v FROM (VALUES {', '.join(f'({v})' for v in right)}) t(v)")
        marks = [f"v {operator} {of} (SELECT v FROM r_{name}) AS {of}_{i}" for of in ("ANY", "ALL") for i, operator in enumerate(("=", "<>", "<", "<=", ">", ">="))]
        file.query(f"SELECT id, {', '.join(marks)} FROM l_{name}")
        file.query(f"SELECT id, (v, id) IN (SELECT v, 1 FROM r_{name}) AS a, (v, id) NOT IN (SELECT v, 1 FROM r_{name}) AS b FROM l_{name}")
    # Two scales in one row of values.
    file.query("SELECT id, (v, id) IN (SELECT CAST(v AS DECIMAL(12, 1)), 0 FROM r_p) AS a FROM l_p")


def rows_of_values(file):
    """(a, b) = (c, d) is a = c AND b = d, as in PostgreSQL."""
    start(file)
    row = "(s.region, s.rep)"
    for query in EQUAL_ROWS:
        file.query(query.format(equal=f"{row} = (r.region, r.rep)"), duckdb=query.format(equal="s.region = r.region AND s.rep = r.rep"))
    file.query(f"SELECT s.id, {row} IN (('north', 'alice'), ('south', NULL)) AS a, {row} NOT IN (('north', 'alice'), ('south', NULL)) AS b FROM s",
               duckdb=f"SELECT s.id, {row} IN (SELECT 'north', 'alice' UNION ALL SELECT 'south', NULL) AS a, {row} NOT IN (SELECT 'north', 'alice' UNION ALL SELECT 'south', NULL) AS b FROM s")
    file.query("SELECT id FROM s WHERE ((SELECT 'north'), rep) IN (('north', 'alice'), ('south', 'carol'))", ["id int64"], [(1,), (5,)])
    file.query("SELECT (1, NULL) = (1, 2) AS a, (9, NULL) = (1, 2) AS b, (1, 2) = (1, 2) AS c, (1, NULL) = (1, NULL) AS d, (1, NULL) != (1, 2) AS e, (9, NULL) != (1, 2) AS f",
               [f"{name} boolean" for name in "abcdef"], [(None, False, True, None, None, True)])
    # A long list and wide rows become balanced trees, which take little stack.
    items = ", ".join(f"({i}, {i * 10})" for i in range(100000, 110000)) + ", (2, 20), (3, NULL)"
    file.query(f"SELECT a, (a, b) IN ({items}) AS found, (a, b) NOT IN ({items}) AS missing FROM (VALUES (1, 10), (2, 20), (3, 99), (4, 40)) t(a, b)",
               ["a int64", "found boolean", "missing boolean"], [(1, False, True), (2, True, False), (3, None, None), (4, False, True)])
    row, same, other = ("(" + ", ".join(write.format(i) for i in range(64)) + ")" for write in ("c{0}", "{0}", "1{0}"))
    values = ", ".join("(" + ", ".join(str(i + add) if i < 63 or last else "NULL::BIGINT" for i in range(64)) + ")" for add, last in ((0, True), (1, True), (0, False)))
    file.query(f"SELECT c0, c63, {row} IN ({other}, {same}) AS found, {row} = {same} AS equal FROM (VALUES {values}) t{row}",
               ["c0 int64", "c63 int64", "found boolean", "equal boolean"], [(0, 63, True, True), (1, 64, False, False), (0, None, None, None)])


REFUSED = [
    ("SELECT team FROM s GROUP BY team HAVING count(*) > 2 OR rep IN (SELECT rep FROM r)", "Invalid", "GROUP BY"),
    ("SELECT id FROM s WHERE row_number() OVER (ORDER BY id) IN (SELECT 1)", "Invalid", "window function"),
    ("SELECT id FROM s WHERE row_number() OVER (ORDER BY id) = ANY (SELECT 1)", "Invalid", "window function"),
    ("SELECT count(*) FROM s GROUP BY row_number() OVER (ORDER BY id) IN (SELECT 1)", "Invalid", "window function"),
    ("SELECT count(*) FROM s GROUP BY row_number() OVER (ORDER BY id) > ALL (SELECT 0)", "Invalid", "window function"),
    ("SELECT amount = ANY (1, 2) FROM s", "Invalid", "take a subquery or one list, as in ANY([1, 2])"),
    ("SELECT amount > ALL (SELECT quota, rep FROM r) FROM s", "Invalid", "1 column"),
    ("SELECT amount > ALL (SELECT r.quota, r.rep FROM r WHERE r.team = s.team) FROM s", "Invalid", "1 column"),
    ("SELECT id FROM s WHERE (region, rep) IN (SELECT rep FROM r)", "Invalid", "2 columns"),
    ("SELECT id FROM s WHERE (region, rep) IN (SELECT r.rep FROM r WHERE r.team = s.team)", "Invalid", "2 columns"),
    ("SELECT (1, 2) IN ((1, 2, 3))", "Invalid", "tuple"),
    ("SELECT (region, rep) FROM s", "NotImplemented", "tuple expression is only supported with IN / NOT IN or equality comparison")]


def refused(file):
    start(file)
    for sql, kind, message in REFUSED:
        file.refused(kind, message, sql)


def start(file):
    file.whole = "int64"
    for name, (columns, rows) in TABLES.items():
        file.table(name, columns, rows)
    for statement in MORE:
        file.statement(statement)


FILES = {"values": values, "places": places, "others": others, "rows_of_values": rows_of_values, "refused": refused}
