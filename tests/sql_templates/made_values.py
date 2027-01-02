# SPDX-License-Identifier: MIT
"""Structs, lists of lists and parts of them, stored and made by the query in turn, over every type of element."""
import functools

from lists import query, table

ROWS = 60
VALUES = {
    "TINYINT": lambda i: i - 30, "USMALLINT": lambda i: 65535 - i, "INTEGER": lambda i: i * 1000003 % 2**31, "BIGINT": lambda i: 2**62 - i, "UBIGINT": lambda i: 2**64 - 1 - i,
    "REAL": lambda i: i / 4, "DOUBLE": lambda i: i / 8, "BOOLEAN": lambda i: i % 3 == 0, "DECIMAL(9, 2)": lambda i: i / 4, "DECIMAL(38, 3)": lambda i: f"'{10**30 + i}'::DECIMAL(38, 3)",
    "DATE": lambda i: f"DATE '2024-02-01' + {i}::INTEGER", "TIMESTAMP": lambda i: f"TIMESTAMP '2024-01-02 03:04:{i:02}'",
    "VARCHAR": lambda i: "'" + ("" if i % 5 == 0 else "text " * (i % 4) + "ä" * (i % 3) + str(i)) + "'", "BLOB": lambda i: f"X'{i:02x}00'",
}

# From values alone: a value `a` and a list of them `l`. Then `s`, a struct of both, `ll`, lists of lists, and `sl`, lists of structs.
MADE = ["{'x': a, 'y': l}", "CASE WHEN id % 2 = 0 THEN {'x': a, 'y': l} END", "[{'x': a, 'y': l}, NULL, s]", "[[a], [], [a, a], NULL, l]", "[[], [a]]", "CASE WHEN id % 2 = 0 THEN [] ELSE [a, a] END",
        "{'p': {'q': [a, NULL]}, 'r': s}"]
# A part of the rows is stored, a part is made, and a part is NULL.
MIXED = ["coalesce(l, [a])", "coalesce(s, {'x': a, 'y': [a]})", "CASE id % 3 WHEN 0 THEN ll WHEN 1 THEN [l, [a]] END", "CASE id % 3 WHEN 0 THEN sl WHEN 1 THEN [s, {'x': a, 'y': l}] END",
         "CASE id % 3 WHEN 0 THEN s.y WHEN 1 THEN l END"]
PARTS = [form.format(column) for column in ("l", "ll", "sl") for form in ("{0}[2:]", "{0}[1:1]", "[{0}[2:], {0}]")] + ["{'x': s.y, 'y': ll[1]}", "list_concat([a], l[2:])"]


def elements(file, kind):
    value = VALUES[kind]

    def item(i):
        return "NULL" if i % 7 == 2 else str(value(i % ROWS)).lower() if kind == "BOOLEAN" else str(value(i % ROWS))

    def many(i, every, times, one):
        return "NULL" if i % every == times + 1 else f"[{', '.join(one(i + k) for k in range(i % times))}]"

    def items(i):
        return many(i, 11, 4, item)

    def pair(i):
        return "NULL" if i % 5 == 3 else f"{{'x': {item(i)}, 'y': {items(i + 1)}}}"

    table(file, f"id BIGINT, a {kind}, l {kind}[], ll {kind}[][], s STRUCT(x {kind}, y {kind}[]), sl STRUCT(x {kind}, y {kind}[])[]",
          ",\n  ".join(f"({i}, {item(i)}, {items(i)}, {many(i, 13, 3, items)}, {pair(i)}, {many(i, 9, 3, pair)})" for i in range(ROWS)))
    for one in file.all(value=MADE + MIXED + PARTS, rows=["", "WHERE id % 4 <> 0 "]):
        query(file, f"SELECT id, {one['value']} AS v FROM t {one['rows']}ORDER BY id")


def shapes(file):
    # Maps, whose keys and values a cast makes.
    table(file, "id BIGINT, m MAP(VARCHAR, BIGINT)", ",\n  ".join(
        f"({i}, {'NULL' if i % 5 == 2 else 'MAP {' + ', '.join(f'{k!r}: ' + ('NULL' if (i + n) % 3 == 0 else str(i + n)) for n, k in enumerate('abc'[:i % 4])) + '}'})" for i in range(40)))
    for value in ("{'m': m, 'n': [m]}", "CASE WHEN id % 2 = 0 THEN m END", "[m::MAP(VARCHAR, VARCHAR)]"):
        query(file, f"SELECT id, {value} AS v FROM t ORDER BY id")
    # More vectors, and more elements, than are copied in one block.
    file.statement("CREATE TABLE wide AS SELECT i AS id, CASE WHEN i % 6 > 0 THEN i END AS k, 't' || i % 9 AS w FROM range(700) AS r(i)")
    for form, number in (("[k + {0}, NULL]", "e[1]"), ("{{'n': k + {0}, 'w': w}}", "e.n")):
        value = "[" + ", ".join(form.format(j) for j in range(40)) + "]"
        query(file, f"SELECT count(*) AS n, count({number}) AS o, sum({number})::BIGINT AS s, min(e) AS a, max(e) AS b FROM (SELECT unnest({value}) AS e FROM wide) q")
        query(file, f"SELECT id, {value} AS v FROM wide WHERE id % 97 = 1 ORDER BY id")
    for value in ("{'x': k, 'y': [w]}", "[[k], [id]]", "coalesce([k], [1])"):
        query(file, f"SELECT {value} AS v FROM wide WHERE id < 0")


FILES = {"shapes": shapes} | {kind.lower().replace("(", "_").replace(", ", "_").replace(")", ""): functools.partial(elements, kind=kind) for kind in VALUES}
