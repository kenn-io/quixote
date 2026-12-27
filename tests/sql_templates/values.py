"""VALUES, whose rows come as they are written. Rows of constants become one table, and any other row stays a branch of a union."""
FORMS = ["VALUES {}", "SELECT * FROM (VALUES {}) v", "WITH x AS (VALUES {}) SELECT * FROM x UNION ALL SELECT * FROM x", "VALUES {} LIMIT 2 OFFSET 1"]
VALUES = [
    "(1), (2), (3)", "(3), (NULL), (1)", "(NULL), (NULL)", "(1, 'a'), (2, NULL), (NULL, 'c')",
    # A column has one type for all of its rows.
    DECIMALS := "(1), (2.5), (-3)", "(1), (3000000000)", "(1.5), (2.25::DOUBLE)",
    "(true), ('f'), (NULL)", "('a'), (''), ('ä€😀'), ('it''s')", "('a'::BLOB), ('\\xAA'::BLOB)", "(1.10), (22.333)",
    "(TIME '01:02:03'), ('04:05:06')", "(TIMESTAMP '2024-01-02 03:04:05'), (DATE '2024-01-02')",
    # Constants that take a computation.
    "(-1), (1 + 2 * 3), (CAST('7' AS INTEGER)), (length('abcd'))", "('a' || 'b'), (upper('c')), (nullif('x', 'x'))",
    "(DATE '2024-01-31' + 1), (make_date(2020, 2, 29))", "(CASE WHEN 1 < 2 THEN 5 END), (coalesce(NULL, 6))",
    # Structs and nulls of nested types.
    "(struct_pack(a := 1, b := 'x')), (NULL), (struct_pack(a := 2, b := ''))", "(1, NULL::BIGINT[]), (2, NULL)"]
QUERIES = [
    "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) v(n, s) WHERE n > 1", "SELECT sum(n) AS s, max(s) AS m FROM (VALUES (1, 'a'), (2, 'b')) v(n, s)",
    "SELECT * FROM (VALUES (1), (2), (1)) v(n) JOIN (VALUES (1, 'x'), (2, 'y')) w(n, s) USING (n) ORDER BY ALL",
    "SELECT * FROM (VALUES (1), (2)) v(n) WHERE n IN (VALUES (2), (3), (NULL))", "VALUES (3, 'c'), (1, 'a'), (2, 'b') ORDER BY 1 DESC",
    "WITH RECURSIVE r(n) AS (VALUES (1), (2), (5) UNION ALL SELECT n + 3 FROM r WHERE n < 9) SELECT * FROM r ORDER BY n",
    "SELECT a, (SELECT count(*) FROM (VALUES (1), (2), (2)) v(n) WHERE n = a) AS c FROM (VALUES (1), (2), (3)) t(a) ORDER BY a"]
NESTED = {
    "a INTEGER[], b STRUCT(x DOUBLE, y VARCHAR[]), c DATE[][]": [
        "([1, NULL], {'x': 1, 'y': ['p', '']}, [['2024-01-02'], [], NULL])", "([], {'y': NULL}, [])", "(NULL, NULL, NULL)", "([2.4, '7'], {'y': [], 'x': 2.5}, [[NULL]])",
        "(coalesce([1 + 2], []), {'x': NULL, 'y': ['a' || 'b', NULL]}, [[DATE '2024-02-29' + 1]])"],
    "a STRUCT(k BIGINT, v STRUCT(d DECIMAL(9,2), b BLOB, t TIMESTAMP))[], b BOOLEAN[]": [
        "([{'k': 9007199254740993, 'v': {'d': '1.255', 'b': X'00FF', 't': '2024-01-02 03:04:05'}}, NULL], [true, NULL, 1 < 0])", "([{'v': NULL, 'k': 1}, {'k': NULL}], [])"]}


def rows(file):
    for values in VALUES:
        for form in FORMS:
            file.query(form.format(values), ["col1 decimal128(20, 1)"] if values is DECIMALS else None, whole="int64", ordered=True)
    for query in QUERIES:
        file.query(query, whole="int64")
    # Lists and structs whose types come from all rows.
    file.query("SELECT * FROM (VALUES ([1], {'a': 1}), ([2.5, NULL], {'b': 'x'}), ([], NULL)) v(l, s)", ["l list<item: decimal128(20, 1)>", "s struct<a: int64, b: utf8>"], ordered=True)
    # An element of a list is computed when the row is read, so such a row is not a row of constants and interrupts the others.
    written = ((k, f"{{'a': {k}}}" if k % 3 else "NULL", f"([{k}])[1]" if k % 7 == 3 or k > 55 else k) for k in range(60))
    file.query("VALUES " + ", ".join(f"({k}, {s}, {n})" for k, s, n in written), whole="int64", ordered=True)


def nested(file):
    for number, (columns, values) in enumerate(NESTED.items()):
        file.statement(f"CREATE TABLE n{number} ({columns})")
        file.statement(f"INSERT INTO n{number} VALUES {', '.join(values[k % len(values)] for k in range(50))}")
        file.query(f"SELECT * FROM n{number}", ordered=True)


FILES = {"rows": rows, "nested": nested}
