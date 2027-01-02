# SPDX-License-Identifier: MIT
"""l || m, list_concat, list_append and list_prepend with their other names."""
from lists import query, refuse, table

T = ("id INTEGER, i INTEGER, l INTEGER[], m INTEGER[], tiny TINYINT[], s VARCHAR, texts VARCHAR[], more VARCHAR[], f DOUBLE[], b BOOLEAN[], u UBIGINT[], d DATE[], ll INTEGER[][],"
     " st STRUCT(a INTEGER, t VARCHAR)[]", """\
(1, 1, [3, 1, 2], [4], [-5, NULL], 'b', ['a', 'b', ''], [], [1.5, NULL], [false, NULL], [18446744073709551615, 1], [DATE '2024-01-02'], [[1, 2], [3]], [{'a': 1, 't': 'q'}]),
  (2, 2, [NULL, 2], NULL, NULL, 'a', [NULL, 'b'], [NULL, 'a text of some length'], NULL, NULL, NULL, [DATE '2024-01-02', NULL], [NULL, [2]], [{'a': 2, 't': 'qq'}]),
  (3, 5, [], [], [7], '', [NULL], NULL, [NULL], [NULL], [NULL], [], [[]], NULL),
  (4, NULL, [1, NULL], [5, 6, 7], [], NULL, ['a'], ['a'], [2.0], [true, true], [9223372036854775808], [DATE '2024-01-02'], [[1, NULL]], [{'a': 4, 't': 'qqqq'}]),
  (5, 3, NULL, [8], [0], 'b', [], ['ä'], [], [], [], [DATE '2024-01-02', NULL], [], [{'a': 5, 't': 'qqqqq'}]),
  (6, 9, NULL, NULL, [2], 'b', NULL, NULL, NULL, NULL, NULL, [], NULL, NULL)""")

# Stored lists, others that a query makes, constants, and none.
PAIRS = [
    ("l", "m"), ("l", "l"), ("l", "[i]"), ("[i, 7, NULL]", "m"), ("[i]", "[i + 1, i]"), ("l[2:]", "coalesce(m, [i])"), ("CASE WHEN id > 2 THEN l END", "m"), ("l", "[]"), ("[]", "texts"),
    ("l", "NULL::INTEGER[]"), ("[NULL]", "d"), ("l", "tiny"), ("l", "f"), ("f", "[2.5]"), ("texts", "more"), ("texts", "[s, s || '!']"), ("string_split(s || ',b', ',')", "texts"), ("b", "b"),
    ("u", "u"), ("d", "[DATE '2024-05-06']"), ("d", "[TIMESTAMP '2024-05-06 07:08:09']"), ("ll", "[l]"), ("ll", "ll"), ("st", "[{'a': i, 't': s}]"), ("[l]", "[m, NULL]"), ("[1, 2]", "[3]"),
    ("[1]", "[2.5]"),
]
ELEMENTS = [("l", "i"), ("l", "NULL"), ("l", "2.5"), ("[]", "s"), ("NULL", "i"), ("texts", "s"), ("ll", "l"), ("ll", "[]"), ("l[2:]", "i + 1"), ("d", "DATE '2024-05-06'")]
AFTER, BEFORE = ["list_append", "array_append", "array_push_back"], ["list_prepend({1}, {0})", "array_prepend({1}, {0})", "array_push_front({0}, {1})"]

STATEMENTS = [
    "SELECT id, l || m || l || [i] || m AS x, (l || m) || (m || l) AS y, l || (m || (l || m)) AS z FROM t ORDER BY id",
    "SELECT id, list_concat(l, m, NULL, l) AS x, array_cat(l) AS y, array_concat(l || m, m) AS z, concat(m, NULL, l) AS w FROM t ORDER BY id",
    "SELECT id, concat(s, NULL, 'x') AS x, concat(NULL, NULL) AS y, (s || NULL)::VARCHAR AS z FROM t ORDER BY id", f"SELECT id, {' || '.join(['l', '[i]'] * 100)} AS x FROM t ORDER BY id",
    "SELECT id FROM t WHERE 2 IN l || m OR l || m = [4] ORDER BY l || m, id", "SELECT l || m AS x, count(*) AS n FROM t GROUP BY l || m ORDER BY n DESC, x",
    "SELECT min(list_append(l, i)) AS a, max(l || m) AS b FROM t", "SELECT id, unnest(l || m) AS x FROM t ORDER BY id, x", "SELECT id, i IN [1] || [2, 3] AS x FROM t ORDER BY id",
    # A list without a type takes that of what it meets.
    "SELECT id, coalesce(d, [] || [NULL]) AS x, CASE WHEN id > 3 THEN list_append([], NULL) ELSE texts END AS y FROM t ORDER BY id",
    "SELECT ([NULL] || [])::DATE[] AS x, list_concat([], [{'a': NULL}])::STRUCT(a DATE)[] AS y",
]
# The result is NULL anyway, but the condition is computed.
FAILING = "CASE WHEN 1 // (id - 2) = 1 THEN NULL END"
CALLS = ["list_concat(NULL, {})", "list_concat({}, NULL)", "list_concat({})", "l || {}", "{} || l", "concat(NULL, {}, l)", "list_append(NULL, {})", "list_append(l, {})"]

REFUSED = {
    ("Type", "joins lists only with lists, got int64"): ["l || 2"], ("Type", "joins lists only with lists, got utf8"): ["'a' || l"], ("Type", "concat joins lists only with lists"): ["concat(l, 'a')"],
    ("Type", "list_concat joins lists only with lists"): ["list_concat(l, 2)"], ("Type", "incompatible"): ["l || texts", "l || ['a']", "list_append(l, 'a')", "list_append(l, [1])"],
    ("Invalid", "requires 2 arguments"): ["list_append(l)"], ("Invalid", "at least 1 argument"): ["list_concat()"],
}


def two(file):
    table(file, *T)
    for one in file.all(pair=PAIRS, rows=["", "WHERE id % 3 = 1 "]):
        a, b = one["pair"]
        query(file, f"SELECT id, ({a}) || ({b}) AS x, list_concat({a}, {b}) AS y, len(({a}) || ({b})) AS n, (list_cat({b}, {a}))[1] AS z FROM t {one['rows']}ORDER BY id")


def more(file):
    table(file, *T)
    for lists, value in ELEMENTS:
        calls = [f"{name}({lists}, {value})" for name in AFTER] + [form.format(lists, value) for form in BEFORE]
        query(file, f"SELECT id, {', '.join(f'{call} AS x{k}' for k, call in enumerate(calls))} FROM t ORDER BY id")
    for sql in STATEMENTS:
        query(file, sql)
    # DuckDB forgets the type of `l || NULL`.
    file.answer("SELECT l || NULL AS a, NULL || l AS b, list_append(NULL, s) AS c, NULL || NULL::VARCHAR AS d FROM t WHERE id = 1",
                [("a", "list<item: int32>"), ("b", "list<item: int32>"), ("c", "list<item: utf8>"), ("d", "utf8")], [('NULL', 'NULL', '["b"]', 'NULL')])
    for call in CALLS:
        file.refused("Invalid", "division", f"SELECT {call.format(FAILING)} AS x FROM t WHERE id < 4")
        query(file, f"SELECT {call.format(FAILING)} IS NULL AS x FROM t WHERE id = 4", f"SELECT {call.format('NULL')} IS NULL AS x FROM t WHERE id = 4")
    file.refused("Invalid", "division", "SELECT id, l || [10 // (i - 1)] AS x FROM t")
    query(file, "SELECT id, l || [10 // (i - 1)] AS x FROM t WHERE i = 2")
    refuse(file, {key: [f"SELECT {value} FROM t" for value in refused] for key, refused in REFUSED.items()})


def long(file):
    """The elements of one list are copied in blocks of 65,536."""
    for value, sizes in (("(i % 30011 + id)::SMALLINT", "(1, 5), (2, 65535), (3, 65536), (4, 65537), (5, 131075)"), ("(i + id)::VARCHAR", "(1, 5), (2, 65536), (3, 65537)"), ("[(i % 100)::TINYINT]", "(1, 5), (2, 65537)")):
        file.statement(f"CREATE TABLE n AS SELECT i, id::BIGINT AS id FROM (VALUES {sizes}) AS s(id, size), range(131075) AS r(i) WHERE i < size")
        made = f"CASE WHEN i % 7 <> 3 THEN {value} END"
        # A stored list, a slice of it, and one that a CASE makes. The same lists come from an aggregate.
        file.statement(f"CREATE TABLE long AS SELECT id, list({made} ORDER BY i) AS l FROM n GROUP BY id")
        file.statement(f"CREATE TABLE a AS SELECT id, list({made} ORDER BY part, i) AS l FROM (SELECT 1 AS part, * FROM n UNION ALL SELECT 2, * FROM n WHERE i > 1) q GROUP BY id")
        file.statement(f"CREATE TABLE b AS SELECT id, list({made} ORDER BY part, i) AS l FROM (SELECT 1 AS part, * FROM n WHERE id > 1 UNION ALL SELECT 2, * FROM n WHERE i = 1) q GROUP BY id")
        query(file, "SELECT id, long.l || long.l[3:] = a.l AS x, list_append(CASE WHEN id > 1 THEN long.l END, long.l[2]) = b.l AS y, len(long.l || long.l[3:]) AS n"
                    " FROM long JOIN a USING (id) JOIN b USING (id) ORDER BY id")
        for name in ("long", "a", "b", "n"):
            file.statement(f"DROP TABLE {name}")


FILES = {"two": two, "more": more, "long": long}
