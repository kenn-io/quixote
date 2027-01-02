"""Lists, structs and maps in comparisons, sorts, windows, groups, DISTINCT and set operations, and in min and max."""
import functools

from generate import literal

PAIR = {"a": "INTEGER", "b": "VARCHAR"}
# A type is a name, [the type of the elements], {the fields} or (the types of a map).
TYPES = {"l": ["INTEGER"], "t": ["VARCHAR"], "f": ["DOUBLE"], "d": ["DECIMAL(9, 2)"], "deep": [["BOOLEAN"]], "s": {"l": ["TINYINT"], "x": "BIGINT", "p": PAIR},
         "ps": [PAIR], "m": ("VARCHAR", "INTEGER"), "z": ["REAL"]}
VALUES = {"DOUBLE": ["0.0", "1.5", "-1.5", "'nan'::DOUBLE", "'inf'::DOUBLE"], "REAL": ["0.0", "'-0.0'::REAL", "'nan'::REAL", "1.5"], "DECIMAL(9, 2)": ["0.01", "-0.01", "1234567.89"],
          "BOOLEAN": ["true", "false"], "VARCHAR": [literal(text) for text in ("", "a", "é", "long enough to be no small string")] + ["'a' || chr(0)", "chr(1)"]}
WHOLE = ["-128", "-1", "0", "1"]


def name_of(kind):
    if isinstance(kind, dict):
        return f"STRUCT({', '.join(f'{name} {name_of(part)}' for name, part in kind.items())})"
    if isinstance(kind, tuple):
        return f"MAP({', '.join(map(name_of, kind))})"
    return name_of(kind[0]) + "[]" if isinstance(kind, list) else kind


def value(random, kind):
    if random.random() < 0.15:
        return "NULL"
    if isinstance(kind, dict):
        return "{" + ", ".join(f"'{name}': {value(random, part)}" for name, part in kind.items()) + "}"
    if isinstance(kind, tuple):
        keys = random.choice([[], ["'a'"], ["'a'", "'b'"], ["'b'", "'a'"]])
        return f"map([{', '.join(keys)}], [{', '.join(value(random, kind[1]) for _ in keys)}])"
    if isinstance(kind, list):
        return f"[{', '.join(value(random, kind[0]) for _ in range(random.choice([0, 1, 1, 2])))}]"
    return random.choice(VALUES.get(kind, WHOLE))


def tables(file, **rows):
    for table, count in rows.items():
        file.statement(f"CREATE TABLE {table} (id BIGINT, g INTEGER, {', '.join(f'{name} {name_of(kind)}' for name, kind in TYPES.items())})")
        file.statement(f"INSERT INTO {table} VALUES\n  " + ",\n  ".join(
            f"({i}, {i % 3}, {', '.join(value(file.random, kind) for kind in TYPES.values())})" for i in range(count)))


# Which of 0.0 and -0.0 stands for a group is open, so the queries with values are not for the column z.
COMPARISONS = [
    "SELECT t.id, u.id AS o, t.{k} < u.{k} AS a, t.{k} <= u.{k} AS b, t.{k} > u.{k} AS c, t.{k} >= u.{k} AS d, t.{k} = u.{k} AS e FROM t, u ORDER BY 1, 2",
    "SELECT t.id, u.id AS o FROM t JOIN u ON t.g = u.g AND t.{k} < u.{k} ORDER BY 1, 2",
    "SELECT t.id FROM t WHERE NOT (t.{k} < t.{k}) AND t.{k} <= t.{k} ORDER BY 1",
    "SELECT t.id, u.id AS o, u.{k} BETWEEN t.{k} AND lag(t.{k}) OVER (ORDER BY t.id, u.id) AS a FROM t, u WHERE u.id < 5 ORDER BY 1, 2"]
ORDERS = [
    "SELECT id FROM t ORDER BY {k}, id",
    "SELECT id FROM t ORDER BY g DESC, {k} DESC NULLS FIRST, id",
    "SELECT id FROM t ORDER BY {k} NULLS FIRST, id DESC LIMIT 20 OFFSET 7",
    "SELECT id, rank() OVER (ORDER BY {k}) AS r, dense_rank() OVER (ORDER BY {k} DESC) AS d FROM t ORDER BY id",
    "SELECT id, CAST(sum(id) OVER (PARTITION BY {k} ORDER BY id) AS BIGINT) AS s, count(*) OVER (PARTITION BY g, {k}) AS c FROM t ORDER BY id",
    "SELECT DISTINCT ON ({k}) id FROM t ORDER BY {k}, id"]
GROUPS = [
    "SELECT count(*) AS c, min(id) AS i FROM t GROUP BY {k}", "SELECT count(*) AS n FROM (SELECT DISTINCT {k} FROM t) q", "SELECT g, count(DISTINCT {k}) AS c FROM t GROUP BY g",
    "SELECT count(DISTINCT {k}) AS c, count(*) AS n FROM t", "SELECT count(*) AS n FROM (SELECT {k} FROM t UNION SELECT {k} FROM u) q",
    "SELECT count(*) AS n FROM (SELECT {k} FROM t INTERSECT SELECT {k} FROM u) q", "SELECT count(*) AS n FROM (SELECT {k} FROM t EXCEPT ALL SELECT {k} FROM u) q",
    # A test of a key for NULL inside of another condition. It must not go to where the key is still packed.
    "SELECT c, {k} IS NULL AS e FROM (SELECT {k}, count(*) AS c FROM t GROUP BY {k}) q WHERE c = 2 OR {k} IS NULL",
    "SELECT g, count(*) AS n FROM (SELECT DISTINCT g, {k} FROM t) q WHERE g = 1 OR NOT ({k} IS NULL) GROUP BY g",
    "SELECT g, count(*) AS c FROM t GROUP BY g, {k} HAVING CASE WHEN {k} IS NOT NULL THEN g ELSE 1 END = 1",
    "SELECT c FROM (SELECT {k}, 2::INTEGER AS c FROM t GROUP BY {k} UNION ALL SELECT {k}, g FROM u) q WHERE c = 1 OR {k} IS NULL"]
WITH_VALUES = {
    "comparisons": ["SELECT t.id, u.id AS o, greatest(t.{k}, u.{k}) AS a, least(t.{k}, u.{k}) AS b FROM t, u ORDER BY 1, 2"],
    "orders": [
        "SELECT id, {k} FROM t ORDER BY {k}, id", "SELECT id, lag({k}) OVER (PARTITION BY g ORDER BY {k}, id) AS p FROM t ORDER BY id",
        "SELECT min({k}) AS a, max({k}) AS b, count({k}) AS c FROM t", "SELECT id % 50 AS k, min({k}) AS a, max({k}) AS b, min(id) AS c FROM t GROUP BY k ORDER BY k",
        "SELECT id, min({k}) OVER (PARTITION BY g) AS a, max({k}) OVER (ORDER BY id) AS b FROM t ORDER BY id",
        "SELECT id, max({k}) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING) AS a FROM t ORDER BY id"],
    "groups": [
        "SELECT {k}, count(*) AS c, min(id) AS i FROM t GROUP BY {k}", "SELECT DISTINCT {k} FROM t", "SELECT {k} FROM t UNION SELECT {k} FROM u",
        "SELECT {k} FROM t INTERSECT SELECT {k} FROM u", "SELECT {k} FROM t EXCEPT ALL SELECT {k} FROM u"]}
STATEMENTS = [
    # Sorts, windows, min and max.
    "SELECT DISTINCT l FROM t ORDER BY l", "SELECT l, count(*) AS c FROM t GROUP BY l ORDER BY l DESC", "SELECT l, count(*) AS c FROM t GROUP BY l ORDER BY c DESC, l LIMIT 5",
    "SELECT l FROM t UNION SELECT l FROM t WHERE g = 1 ORDER BY l", "SELECT id, s FROM t ORDER BY s.p, s.l, id", "SELECT id FROM t ORDER BY CASE WHEN g = 1 THEN l END, id",
    "SELECT id, l AS k, l AS m FROM t ORDER BY k, m DESC, id", "SELECT * FROM (SELECT id, l FROM t ORDER BY l, id LIMIT 30) ORDER BY id",
    "SELECT id FROM t WHERE g = 0 ORDER BY l, t, s, id", "SELECT id FROM (SELECT id, row_number() OVER (PARTITION BY g ORDER BY l, id) AS r FROM t) WHERE r <= 3 ORDER BY id",
    "SELECT id, first_value(id) OVER (PARTITION BY s ORDER BY l, id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS f FROM t ORDER BY id",
    "SELECT id, count(*) OVER (ORDER BY l RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS c FROM t ORDER BY id", "SELECT id FROM t ORDER BY l LIMIT 0",
    "SELECT min(l) AS a, max(s) AS b, min(l) AS c, max(id) AS d, any_value(g) IS NULL AS e FROM t", "SELECT min(l) FILTER (WHERE g = 1) AS a, max(l) FILTER (WHERE id < 0) AS b FROM t",
    "SELECT min(l) AS a, max(s) AS b FROM t WHERE false", "SELECT g, min(l) AS a FROM t WHERE l IS NULL GROUP BY g ORDER BY g", "SELECT l, max(s) AS a, min(l) AS b FROM t GROUP BY l ORDER BY l",
    "SELECT g, count(DISTINCT l) AS a, min(l) AS b, max(t) AS c FROM t GROUP BY g ORDER BY g",
    "SELECT g, string_agg(CAST(id AS VARCHAR), ',' ORDER BY id) AS a, max(l) AS b FROM t GROUP BY g ORDER BY g", "SELECT g, max(l) AS a FROM t GROUP BY g HAVING len(max(l)) >= 0 ORDER BY max(l), g",
    "SELECT len(max(t)) AS a, max(s.p) AS b, max(s).x AS c FROM t", "SELECT g, max(l) AS a FROM t GROUP BY GROUPING SETS ((g), ()) ORDER BY g",
    "SELECT id, max(l) OVER (PARTITION BY s ORDER BY t, id) AS a, min(l) OVER (PARTITION BY s ORDER BY t, id) AS b FROM t ORDER BY id",
    "SELECT id FROM t WHERE id IN (SELECT max(id) FROM t GROUP BY l) ORDER BY id",
    "SELECT o.id, (SELECT max(i.l) FROM t AS i WHERE i.g = o.g AND i.id < 40) AS a FROM t AS o WHERE o.id < 20 ORDER BY o.id",
    # Groups and set operations.
    "SELECT l, g, s, count(*) AS c FROM t GROUP BY g, l, s", "SELECT DISTINCT g, l, t FROM t WHERE id % 2 = 0", "SELECT count(*) AS c FROM t GROUP BY l",
    "SELECT l, count(*) AS c FROM t GROUP BY l HAVING count(*) > 5", "SELECT len(l) AS n, max(c) AS c FROM (SELECT l, count(*) AS c FROM t GROUP BY l) GROUP BY n",
    "SELECT l[1] AS x, k FROM (SELECT l, count(*) AS k FROM t GROUP BY l) WHERE l[1] IS NOT NULL", "SELECT s.p AS p, count(*) AS c FROM t GROUP BY s.p",
    "SELECT s.p.b AS b, count(*) AS c FROM t GROUP BY s.p.b", "SELECT s.x AS x, s.p.b AS b, count(*) AS c FROM t GROUP BY s",
    "SELECT S.X + 1 AS x, count(*) AS c FROM t GROUP BY t.s HAVING s.x = 1 OR s.p.a IS NULL", "SELECT struct_pack(g := g, l := l) AS k, count(*) AS c FROM t GROUP BY k",
    "SELECT CASE WHEN g = 1 THEN l END AS k, count(*) AS c FROM t GROUP BY k", "SELECT len(k) AS n, c FROM (SELECT map_keys(m) AS k, count(*) AS c FROM t GROUP BY k)",
    "SELECT l, count(DISTINCT s) AS a, count(DISTINCT id) AS b, count(DISTINCT t) AS c FROM t GROUP BY l",
    "SELECT g, count(DISTINCT l) AS a, count(DISTINCT l) AS b, count(DISTINCT s) AS c FROM t GROUP BY g", "SELECT l, count(DISTINCT l) AS a, max(g) AS s FROM t GROUP BY l",
    "SELECT count(DISTINCT l) FILTER (WHERE g = 1) AS a, count(DISTINCT l) AS b FROM t", "SELECT l, list(id ORDER BY id) AS ids FROM t GROUP BY l",
    "SELECT l, string_agg(CAST(id AS VARCHAR), ',' ORDER BY id) AS ids FROM t GROUP BY ALL", "SELECT l, s, count(*) AS c FROM t GROUP BY GROUPING SETS ((l), (s), ())",
    "SELECT l, g, count(*) AS c FROM t GROUP BY ROLLUP (g, l)", "SELECT t.l, count(*) AS c FROM t JOIN u ON t.g = u.g GROUP BY t.l",
    "SELECT count(*) AS c FROM (SELECT l, s FROM t UNION SELECT l, s FROM u)", "SELECT * FROM (SELECT l FROM t INTERSECT SELECT l FROM u) UNION ALL SELECT l FROM u",
    "WITH RECURSIVE a AS (SELECT l FROM t UNION SELECT l FROM u), b AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM b WHERE n < 3) SELECT l FROM a CROSS JOIN b",
    "SELECT l, count(*) AS c FROM t WHERE false GROUP BY l", "SELECT DISTINCT CASE WHEN id < 0 THEN l END AS l, g FROM t",
    # Values that SQL writes, with parts that have no type of their own, among columns.
    "SELECT id FROM t WHERE l < [1, 0] ORDER BY id", "SELECT id, l > [NULL] AS a, l >= [] AS b FROM t ORDER BY id", "SELECT id, greatest(l, [0])::BIGINT[] AS a, least(l, []) AS b FROM t ORDER BY id",
    "SELECT id FROM t WHERE l BETWEEN [] AND [0, 1] ORDER BY id", "SELECT id, coalesce(l, []) AS a FROM t ORDER BY a, id", "SELECT id FROM t ORDER BY [g, id % 7], id",
    "SELECT [g, NULL] AS k, count(*) AS c FROM t GROUP BY k ORDER BY k", "SELECT g, max({'a': id % 5, 'b': l}) AS a FROM t GROUP BY g ORDER BY g",
    "SELECT count(DISTINCT [g, 0]) AS a, min([g, id]) AS b FROM t", "SELECT id, rank() OVER (PARTITION BY [g] ORDER BY [id % 3]) AS a FROM t ORDER BY id",
    "SELECT [1, 2] < [1, 2.5] AS a, [] < [1] AS b, {'a': []} < {'a': [1]} AS c", "SELECT greatest({'x': 1}, {'y': 2})::STRUCT(x BIGINT, y BIGINT) AS a"]


def every_type(queries, with_values, rows, file):
    tables(file, **rows)
    for key in TYPES:
        for query in queries + (with_values if key != "z" else []):
            file.query(query.format(k=key))


def statements(file):
    tables(file, t=90, u=40)
    for query in STATEMENTS:
        file.query(query)
    # DuckDB does not know this one. The greatest value stands before the least one here.
    file.query("SELECT DISTINCT l BETWEEN SYMMETRIC m AND k AS a, l BETWEEN m AND k AS b FROM (SELECT l, first_value(l) OVER (ORDER BY l DESC NULLS LAST) AS m,"
               " first_value(l) OVER (ORDER BY l) AS k FROM t WHERE l IS NOT NULL) q", ["a boolean", "b boolean"], [(True, False)])
    file.refused("Invalid", "must appear in the GROUP BY clause", "SELECT s.x FROM t GROUP BY l", "SELECT s.x FROM t GROUP BY s.p", "SELECT l FROM t GROUP BY l HAVING s.x = 1")
    file.refused("Type", "a RANGE frame offset of this type does not fit", "SELECT count(*) OVER (ORDER BY l RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t")
    file.refused("Invalid", "unknown", "SELECT id FROM t ORDER BY l, _key_2", "SELECT id FROM t ORDER BY l, _key_9")


FILES = {"comparisons": functools.partial(every_type, COMPARISONS, WITH_VALUES["comparisons"], {"t": 25, "u": 12}),
         "orders": functools.partial(every_type, ORDERS, WITH_VALUES["orders"], {"t": 90}), "groups": functools.partial(every_type, GROUPS, WITH_VALUES["groups"], {"t": 90, "u": 40}),
         "statements": statements}
