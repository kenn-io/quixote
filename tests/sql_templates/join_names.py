"""Which tables the names in ON belong to: those of its own join, and never one that is joined later."""

SETUP = ["CREATE TABLE a (k BIGINT, x BIGINT)", "INSERT INTO a VALUES (1, 1), (2, 1), (3, 0), (NULL, 1)",
         "CREATE TABLE b (k BIGINT, w BIGINT, s STRUCT(f BIGINT))", "INSERT INTO b VALUES (1, 5, {'f': 1}), (2, 6, {'f': 2}), (3, 7, {'f': 3}), (3, NULL, NULL)",
         "CREATE TABLE t (k BIGINT, v BIGINT, w BIGINT, s STRUCT(f BIGINT))", "INSERT INTO t VALUES (1, 6, 1, {'f': 7}), (2, 7, 2, {'f': 8}), (3, 8, 3, {'f': 9})",
         "CREATE TABLE u (k BIGINT, z BIGINT)", "INSERT INTO u VALUES (1, 5), (2, 9)", "CREATE TABLE o (id BIGINT, n BIGINT)", "INSERT INTO o VALUES (1, NULL), (2, 5)",
         """CREATE TABLE old AS SELECT k, DATE '1990-01-01' AS "current_date", TIMESTAMP '1990-01-01' AS "current_timestamp" FROM t"""]

# Here b.w and b.s are meant. The table t has columns of the same names, but no part in that join.
OWN = ["w > 5", "s.f > 1", "(w = 5 OR w = x + 6)", "w IN (6, 7)", "w IN (SELECT z FROM u)", "w IN (SELECT z FROM u WHERE u.k = x)",
       "x = (SELECT count(*) FROM u WHERE u.z = w)", "EXISTS (SELECT 1 FROM u WHERE u.z < w)", "EXISTS (SELECT 1 FROM u WHERE u.z = w AND u.k = a.k)",
       "NOT EXISTS (SELECT 1 FROM u WHERE u.z = w)", "w >= ALL (SELECT z FROM u WHERE u.k = x)", "EXISTS (SELECT count(*) AS n FROM u HAVING max(u.z + w) > 15)"]
JOINS = ["a JOIN b ON a.k = b.k AND {} JOIN t ON t.k = a.k", "a JOIN b ON a.k = b.k AND {}, t WHERE t.k = a.k", "t JOIN (a JOIN b ON a.k = b.k AND {}) ON t.k = a.k",
         "t, a JOIN b ON a.k = b.k AND {} WHERE t.k = a.k", "a JOIN b ON a.k = b.k AND {} JOIN t ON t.k = a.k AND t.w < v AND EXISTS (SELECT 1 FROM u WHERE u.k = t.w)"]
LATER = {"v": ["v > 6", "v IN (SELECT z FROM u)", "EXISTS (SELECT 1 FROM u WHERE u.z < v)", "(SELECT max(z) FROM u WHERE u.k = v) > 1"],
         "t.v": ["t.v > 6", "a.k IN (SELECT u.k FROM u WHERE u.z = t.v)"]}

BEFORE = "EXISTS (SELECT 1 FROM u x WHERE x.k + 1 = t.w)"
ANSWERS = [
    # Only the table before the comma has v. PostgreSQL refuses this, and DuckDB takes it. With two such tables, the nearest one counts.
    "SELECT a.k FROM t, a JOIN b ON a.k = b.k AND v > 6 WHERE t.k = a.k",
    "SELECT a.k FROM t, a JOIN b ON a.k = b.k AND t.w > 1 WHERE t.k = a.k",
    "SELECT a.k FROM t JOIN (b JOIN (a JOIN u ON a.k = u.k AND w = 6) ON b.k = a.k) ON t.k = a.k",
    "SELECT a.k FROM t, b JOIN (a JOIN u ON a.k = u.k AND w = 6) ON b.k = a.k WHERE t.k = a.k",
    # The two ways out that the error for BEFORE names. The second one would lose rows of u if WHERE had the condition.
    f"SELECT a.k, b.w FROM t, a JOIN b ON a.k = b.k WHERE t.k = a.k AND {BEFORE}",
    f"SELECT a.k, b.w FROM u LEFT JOIN (t JOIN (a JOIN b ON a.k = b.k) ON t.k = a.k AND {BEFORE}) ON u.k = b.k",
    # The table before the comma could be meant by another reading of the same name.
    "SELECT a.k, b.w FROM (SELECT k, z AS f FROM u) s, a JOIN b ON a.k = b.k AND EXISTS (SELECT 1 FROM u WHERE u.k = s.f)",
    "SELECT a.k, b.w FROM (SELECT k, 100 AS w FROM t) b2, a JOIN b ON a.k = b.k AND EXISTS (SELECT 1 FROM u WHERE u.z = w)",
    "SELECT a.k, b.w FROM old, a JOIN b ON a.k = b.k AND EXISTS (SELECT 1 FROM u WHERE current_date > DATE '2000-01-01')",
    # t.v is joined later, so v is the alias here.
    "SELECT a.k FROM a JOIN b ON a.k = b.k AND a.k IN (SELECT k FROM (SELECT k, z AS v FROM u QUALIFY row_number() OVER (ORDER BY z) < 9 AND v > 5) q) JOIN t ON t.k = a.k",
    # current_date is the column of that name only in its own join.
    "SELECT a.k FROM a JOIN b ON a.k = b.k AND current_date > DATE '2000-01-01' JOIN old ON old.k = a.k",
    "SELECT a.k FROM a JOIN b ON a.k = b.k AND current_timestamp > TIMESTAMP '2000-01-01' JOIN old ON old.k = a.k",
    "SELECT a.k FROM old, a JOIN b ON a.k = b.k AND current_date > DATE '2000-01-01' WHERE old.k = a.k",
    "SELECT a.k FROM a JOIN old ON a.k = old.k AND current_date > DATE '2000-01-01'"]


def answers(file):
    for statement in SETUP:
        file.statement(statement)
    for one in file.all(tables=JOINS, condition=OWN):
        file.query(f"SELECT a.k, b.w FROM {one['tables'].format(one['condition'])} ORDER BY ALL")
    for query in ANSWERS:
        file.query(query)


def refusals(file):
    for statement in SETUP:
        file.statement(statement)
    for name, conditions in LATER.items():
        for tables in JOINS[:2]:
            file.refused("Invalid", f"unknown column: {name}", *conditions, form=f"SELECT a.k FROM {tables}")
    before = "SELECT a.k FROM t, a JOIN b ON a.k = b.k AND EXISTS ({}) WHERE t.k = a.k"
    file.refused("NotImplemented", "in ON from a table before its join; move the condition", "SELECT 1 FROM u WHERE u.z < v", "SELECT 1 FROM u WHERE u.k = t.w", form=before)
    file.refused("NotImplemented", "both an alias", "SELECT z AS v FROM u GROUP BY z HAVING max(v) > 1", form=before)
    file.refused("NotImplemented", "to the ON of the join with that table, or to WHERE if no outer join is around it",
                 "t, a JOIN b ON a.k = b.k AND {} WHERE t.k = a.k".replace("{}", BEFORE),
                 "u LEFT JOIN (t JOIN (a JOIN b ON a.k = b.k AND {}) ON t.k = a.k) ON u.k = b.k".replace("{}", BEFORE), form="SELECT a.k, b.w FROM {}")
    # Both tables have a column s, and at most one of them has fields. No clause may take that one.
    ambiguous = "ambiguous column reference: s"
    for other in ("x AS s", "struct_pack(g := x) AS s"):
        file.refused("Invalid", ambiguous, "WHERE s.f > 1", "WHERE s.f > n.k", "WHERE s.f IN (SELECT k FROM u)", "WHERE EXISTS (SELECT 1 FROM u WHERE u.k = s.f)",
                     "GROUP BY b.k HAVING max(s.f) > 1", "GROUP BY b.k HAVING s.f > 1", "ORDER BY s.f",
                     form=f"SELECT b.k FROM b JOIN (SELECT k, {other} FROM a) n ON n.k = b.k {{}}")
    for join in ("LEFT", "RIGHT", "FULL", "SEMI", "ANTI"):
        for tables in (f"b {join} JOIN (SELECT k, x AS s FROM a) n", f"(SELECT k, x AS s FROM a) n {join} JOIN b"):
            file.refused("Invalid", ambiguous, "b.k = n.k AND s.f > 1", "n.k = s.f", "b.k = s.f", form=f"SELECT 1 FROM {tables} ON {{}}")
    # A table called s changes nothing while it has no column f.
    file.refused("Invalid", ambiguous, "(SELECT k, x AS s FROM a) s", "(SELECT k, x FROM a) s JOIN (SELECT k, x AS s FROM a) n ON n.k = s.k",
                 form="SELECT s.f FROM {} JOIN b ON b.k = s.k")
    inner, outer = "b JOIN (SELECT k, x AS s FROM a) n ON n.k = b.k AND ", "b, (SELECT k, z AS s FROM u) m JOIN (SELECT k, x AS s FROM a) n ON n.k = m.k AND "
    file.refused("Invalid", ambiguous, f"{inner}s.f > 1", f"{outer}s.f > 1", f"{inner}EXISTS (SELECT 1 FROM u WHERE u.k < s.f)", form="SELECT n.k FROM {}")
    file.refused("NotImplemented", "'s.f' in ON from a table before its join", f"SELECT n.k FROM {outer}EXISTS (SELECT 1 FROM u WHERE u.k < s.f)")
    file.refused("Invalid", "ambiguous column reference: k", "SELECT a.k FROM a JOIN b ON k > 1 JOIN t ON t.k = a.k")
    # In DuckDB and PostgreSQL, n is a row of the inner table n here. It used to be the column n further out.
    file.refused("NotImplemented", "'n' is a table here",
                 "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM u AS n WHERE n IS NOT NULL)", "SELECT id FROM o WHERE id IN (SELECT n.k FROM u AS n WHERE n IS NOT NULL)",
                 "SELECT id FROM o WHERE id > (SELECT count(*) FROM u AS n WHERE n IS NOT NULL)", "SELECT id FROM o, LATERAL (SELECT k FROM u AS n WHERE n IS NOT NULL AND k = id) q",
                 "SELECT id FROM o WHERE EXISTS (SELECT 1 FROM u AS n GROUP BY k HAVING count(n) > 0)", "SELECT o.id FROM o JOIN (u AS n JOIN u ON n.k = u.k AND n IS NOT NULL) ON o.id = u.k",
                 "SELECT o.id FROM o, u AS n JOIN u ON n.k = u.k AND n IS NOT NULL WHERE o.id = u.k",
                 "SELECT o.id FROM o, u AS n JOIN u ON n.k = u.k AND EXISTS (SELECT 1 FROM u WHERE n IS NOT NULL) WHERE o.id = u.k",
                 "SELECT count(*) FROM u AS n WHERE n IS NOT NULL", "SELECT k, count(n) FROM u AS n GROUP BY k")


FILES = {"answers": answers, "refusals": refusals}
