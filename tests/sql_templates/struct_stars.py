"""s.* in a SELECT list, which stands for the fields of the struct column s."""
SETUP = [
    'CREATE TABLE t (id INTEGER, s STRUCT(a INTEGER, b VARCHAR, n STRUCT(c INTEGER, d INTEGER)), "Mixed" STRUCT("Key" INTEGER, "a b" INTEGER), l INTEGER[])',
    """INSERT INTO t VALUES
  (1, {'a': 1, 'b': 'x', 'n': {'c': 5, 'd': 6}}, {'Key': 1, 'a b': 2}, [1]), (2, NULL, {'Key': 1, 'a b': 2}, []), (3, {'a': 2, 'b': NULL, 'n': NULL}, {'Key': 1, 'a b': 2}, NULL),
  (4, {'a': 1, 'b': 'x', 'n': {'c': 5, 'd': 6}}, {'Key': 1, 'a b': 2}, [2])""",
    "CREATE TABLE u (id INTEGER, s STRUCT(z INTEGER))",
    "INSERT INTO u VALUES (1, {'z': 8}), (3, {'z': 9})"]
QUERIES = [
    "SELECT s.* FROM t ORDER BY id", "SELECT id, s.*, l FROM t ORDER BY id", "SELECT S.* FROM t AS x ORDER BY id", 'SELECT mixed.*, "Mixed".* EXCLUDE (key) FROM t LIMIT 1', "SELECT s.* EXCLUDE (a) FROM t ORDER BY id",
    "SELECT s.* EXCLUDE (A, n) FROM t ORDER BY id", "SELECT s.* REPLACE (id + 2::INTEGER AS a, upper(s.b) AS B) FROM t ORDER BY id", "SELECT s.*, s.* FROM t ORDER BY id", "SELECT * FROM (SELECT s.* FROM t) WHERE a = 1",
    "SELECT q.n.c AS f, q.* FROM (SELECT s.* FROM t) AS q ORDER BY a, b", "SELECT n.* FROM (SELECT s.* FROM t) ORDER BY ALL", "WITH q AS (SELECT id, s.* FROM t) SELECT count(a) AS x, sum(id) AS y FROM q",
    "SELECT s.* FROM (SELECT struct_pack(p := id, q := 'v') AS s FROM t) ORDER BY ALL", "SELECT s.a, s.b, count(*) AS c FROM t GROUP BY s.a, s.b ORDER BY s.a, s.b",
    "SELECT s.* EXCLUDE (n), count(*) AS c FROM t GROUP BY s.a, s.b ORDER BY s.a, s.b", "SELECT s.* EXCLUDE (n), count(*) AS c FROM t GROUP BY ALL ORDER BY ALL", "SELECT DISTINCT s.* EXCLUDE (n) FROM t ORDER BY ALL",
    "SELECT id FROM t WHERE (id, 1) IN (SELECT s.* EXCLUDE (n, b), 1 FROM t) ORDER BY id", "SELECT s.* EXCLUDE (n) FROM t UNION ALL SELECT id, 'u' FROM u ORDER BY a, b",
    "SELECT sum(id) OVER (ORDER BY id) AS r, s.* FROM t ORDER BY id",
    # The fields are no aliases, so they hide no name and make none ambiguous.
    "SELECT 1::INTEGER AS a, s.* EXCLUDE (a), a + 10::INTEGER AS x FROM t ORDER BY id", "SELECT 1::INTEGER AS a, s.* EXCLUDE (n), count(*) AS c FROM t GROUP BY s.a, s.b HAVING a = 1 ORDER BY s.a",
    "SELECT 1::INTEGER AS a, s.* EXCLUDE (a), row_number() OVER (ORDER BY id) AS r FROM t QUALIFY a = r", "SELECT id FROM u WHERE EXISTS (SELECT s.* FROM t WHERE t.id = u.id) ORDER BY id",
    "SELECT id, z FROM t, LATERAL (SELECT s.* FROM u WHERE u.id = t.id) ORDER BY id",
    # A table goes before a column of the same name.
    "SELECT s.* FROM t, (SELECT 1::INTEGER AS k) AS s", "SELECT t.* FROM (SELECT id, struct_pack(x := 1::INTEGER) AS t FROM t) AS t ORDER BY id", "SELECT t.s.a AS f, t.* EXCLUDE (s) FROM t ORDER BY id"]
# The star and its fields written out mean the same. A column with the name of a field goes first in ORDER BY, also one of the query around.
WRITTEN_OUT = [
    "SELECT o.id, x.* FROM (SELECT id, -id AS a FROM t) AS o, LATERAL (SELECT {two} FROM t WHERE t.id % 2 = o.id % 2 ORDER BY a DESC, id LIMIT 1) AS x ORDER BY o.id",
    "SELECT o.id, (SELECT {one} FROM t WHERE t.id % 2 = o.id % 2 ORDER BY a DESC, id LIMIT 1) AS v FROM (SELECT id, -id AS a FROM t) AS o ORDER BY o.id",
    "SELECT {two} FROM (SELECT -id AS a, s FROM t) AS t GROUP BY a, s.a, s.b ORDER BY a LIMIT 2", "SELECT {two}, a + 1::INTEGER AS x FROM (SELECT -id AS a, s FROM t) AS t ORDER BY x", "SELECT {two} FROM t ORDER BY s.a DESC NULLS LAST, id"]
GROUPED = "must appear in the GROUP BY clause"
REFUSED = {
    ("Invalid", "unknown table qualifier in x.*"): ["SELECT x.* FROM t"], ("Type", "l.* needs a table or a struct, but the column 'l' is list"): ["SELECT l.* FROM t"],
    ("Type", "id.* needs a table or a struct, but the column 'id' is int32"): ["SELECT id.* FROM t"], ("Invalid", "ambiguous"): ["SELECT s.* FROM t JOIN u USING (id)"],
    ("Invalid", "no column 'z' in EXCLUDE"): ["SELECT s.* EXCLUDE (z) FROM t"], ("Invalid", "no column 'z' in REPLACE"): ["SELECT s.* REPLACE (1 AS z) FROM t"], ("Invalid", "SELECT"): ["SELECT s.* EXCLUDE (a, b, n) FROM t"],
    ("Invalid", "unknown column: a"): ["SELECT s.* REPLACE (a + 1 AS b) FROM t", "SELECT s.*, a + 1 AS x FROM t", "SELECT s.* FROM t ORDER BY a + 1", "SELECT id FROM u WHERE EXISTS (SELECT s.* FROM t WHERE t.id = u.id ORDER BY a + 1)"],
    ("Invalid", GROUPED): ["SELECT s.*, count(*) FROM t", "SELECT id FROM t WHERE EXISTS (SELECT s.*, count(*) FROM u WHERE u.id = t.id)", "SELECT id FROM t WHERE EXISTS (SELECT s.* FROM u WHERE u.id = t.id ORDER BY count(*))"],
    ("Invalid", "struct_field"): ["SELECT id FROM t WHERE EXISTS (SELECT struct_field(), count(*) FROM u WHERE u.id = t.id)"],
    # The planner has columns of its own, here one with the value of the subquery.
    ("Invalid", "unknown table qualifier in __sq"): [f"SELECT __sq{i}.* FROM t WHERE (SELECT struct_pack(a := 1)) IS NOT NULL" for i in range(12)]}


def stars(file):
    for statement in SETUP:
        file.statement(statement)
    for query in QUERIES:
        file.query(query)
    for query in WRITTEN_OUT:
        for one, two in (("s.* EXCLUDE (b, n)", "s.* EXCLUDE (n)"), ("s.a", "s.a, s.b")):
            file.query(query.format(one=one, two=two))
    # DuckDB does not find the names of the fields in ORDER BY.
    file.query("SELECT s.* EXCLUDE (n) FROM t ORDER BY a DESC NULLS LAST, b", ["a int32", "b utf8"], [(2, None), (1, "x"), (1, "x"), (None, None)])
    for order in ("a", "b DESC, a"):
        for where in ("WHERE t.id = u.id ", ""):
            file.query(f"SELECT id FROM u WHERE EXISTS (SELECT s.* FROM t {where}ORDER BY {order}) ORDER BY id", ["id int32"], [(1,), (3,)])
    for (kind, message), statements in REFUSED.items():
        file.refused(kind, message, *statements)


FILES = {"stars": stars}
