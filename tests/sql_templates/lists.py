"""Lists, structs and maps that SQL writes, their elements, slices and fields. tests/sql/lists has the stories."""
import functools
import re

from check_sql_tests import rows_of

T = ("i BIGINT, s VARCHAR, f DOUBLE, l INTEGER[], st STRUCT(a INTEGER, b VARCHAR)",
     "(1, 'x', 1.5, [1, 2], {'a': 1, 'b': 'x'}), (2, NULL, NULL, NULL, NULL), (3, 'z', 2.0, [], {'a': NULL, 'b': 'y'})")
VALUES = [
    "[]", "[NULL]", "[1, NULL]", "[1, 2.5]::DOUBLE[]", "[1.5, 1.25]", "[1.5::DOUBLE, 1.25]", "[1::TINYINT, 200]", "['x', NULL]", "[1, '2']", "['2', 1]", "[true, NULL]", "[X'00', 'a'::BLOB]",
    "[DATE '2024-01-01', '2024-01-02']", "[DATE '2024-01-01', TIMESTAMP '2024-01-02 03:00:00']", "ARRAY[1, 2]", "array[1]", "ARRAY[]", "list_value(1, 2)", "list_value()",
    "list_pack('a')", "[[1], []]", "[[], [1]]", "[[1], NULL, []]", "[[], []]", "[[NULL], ['a']]", "[[[[1]]], []]", "[[1], [2.5]]", "[[], [[DATE '2024-01-01']]]", "{'a': 1, 'b': 'x'}",
    '{a: 1, "b c": 2, \'d\': NULL}', "{'a': {'b': [1]}}", "[{'a': 1}, {'a': 2.5}]", "[{'a': 1}, {'b': 2}]", "[{'a': 1, 'b': 1}, {'B': 2, 'A': 3}]", "[{'a': NULL}, {'a': 'x'}]",
    "[{'a': []}, {'a': ['x']}, NULL]", "[{'a': NULL}, {'b': 1}, {'a': DATE '2024-01-01'}]", "[1, 2][1]", "[1, 2][-1]", "[1, 2][3]", "len([1, 2])", "len([])",
    "list_contains([1, 2], 2)", "list_contains([], 2)", "list_contains(['a', 'b'], 'b')", "struct_extract({'a': 1}, 'a')", "[1, 2] = [1, 2]", "[1, 2] = [1, 2.0]", "[] = []",
    "[] = [1]", "[NULL] = [1]", "[NULL] = [NULL]", "[1] <> [2]", "{'a': 1} = {'a': 2.5}", "{'a': 1, 'b': 'x'} = {'b': 'x', 'a': 1}", "[] IN (['a'])", "['a'] IN ([], ['a'])",
    "CASE [] WHEN ['a'] THEN 1 ELSE 0 END", "[1, 2] IS NULL", "[current_date] = [current_date]", "coalesce([], [1])", "coalesce(NULL, [])", "coalesce([NULL], ['a'])",
    "coalesce([NULL::INTEGER], [1::TINYINT])", "coalesce([{'a': NULL}, {'b': 1}], [{'a': 'x'}])", "if(true, [], ['x'])", "nullif([1], [1])", "[1, 2]::VARCHAR[]",
    "['2024-01-01']::DATE[]", "[]::DATE[]", "[NULL]::STRUCT(a DATE)[]", "[[], [NULL]]::DATE[][]", "{'a': []}::STRUCT(a BLOB[])",
    "{'a': NULL, 'b': [NULL]}::STRUCT(b DATE[], a INTEGER[])", "[{'a': NULL}, {'b': 1}]::STRUCT(a DATE, b VARCHAR)[]", "TRY_CAST(['1', 'x'] AS INTEGER[])",
    "TRY_CAST([{'a': NULL, 'b': 'x'}] AS STRUCT(a DATE, b INTEGER)[])", "coalesce([NULL], [])::DATE[]", "(CASE WHEN true THEN [NULL] ELSE [] END)::DATE[]", "[1, NULL]::VARCHAR[]",
    "[NULL, 1.5, 2]::VARCHAR[]", "list_value(true, NULL)::VARCHAR[]", "[[1, NULL], []]::VARCHAR[][]", "{'a': [1, NULL]}::STRUCT(a VARCHAR[])",
    "TRY_CAST(['x', NULL, '1'] AS INTEGER[])", "[[1::DECIMAL(38,0)], [0::DECIMAL(38,38)], [1::DOUBLE]]", "[{'a': 1::DECIMAL(38,0)}, {'a': 0::DECIMAL(38,38)}, {'a': 1::DOUBLE}]",
    "([{'a': '1', 'b': NULL}, {'a': 'bad', 'b': NULL}])[1]::STRUCT(a INTEGER, b DATE)", "([{'a': 'bad', 'b': []}, {'a': '1', 'b': [NULL]}])[-1]::STRUCT(a INTEGER, b DATE[])",
    "[NULL][1]::DATE", "coalesce([NULL][1], 'x')", "coalesce([[], [NULL]][2][1], 'x')", "[[NULL][1], 'x']", "[NULL][1] = DATE '2024-01-01'", "coalesce([NULL][0], 'x')", "[1, 2][0]",
    "list_element([1, 2], 0)", "CAST(({'a': []}).a AS DATE[])", "coalesce(({'a': NULL}).a, DATE '2024-01-01')", "coalesce(({'a': {'b': [NULL]}}).a.b, ['x'])", "[({'a': NULL}).a, 'x']",
    "({'a': 'bad', 'b': NULL}).b::DATE", "({'a': 1, 'b': [NULL]}).b[1]::DATE", "coalesce(({'a': []}).a[1:2], ['x'])", "coalesce(struct_extract({'a': NULL}, 'A'), 'x')",
    "({'a': {'b': NULL, 'c': 1}}).a::STRUCT(b DATE, c DOUBLE)", "coalesce([{'a': NULL}, {'a': []}][2].a, ['x'])", "({'a': NULL}).a IS NULL", "nullif(({'a': [1, NULL]}).a, [1.0, 2.5])",
    "greatest([], [])::DATE[]", "least([NULL], [])::DATE[]", "coalesce(greatest([], []), ['x'])", "greatest({'a': 10, 'b': NULL}, {'a': 9, 'b': NULL})::STRUCT(a VARCHAR, b DATE)",
    "nullif({'a': 10, 'b': NULL}, {'a': 9, 'b': NULL})::STRUCT(a VARCHAR, b DATE)", "if(true, [], [])::DATE[]", "coalesce(if(true, [], []), ['x'])",
    "coalesce(if(false, [1], []), [2.5])", "nullif([NULL], [])::DATE[]", "coalesce(nullif([], []), ['x'])", "coalesce(nullif([], [NULL]), ['x'])", "coalesce([[]][1], ['x'])",
    "coalesce(list_element([[NULL]], -1), ['x'])", "coalesce([NULL, NULL][2], ['x'])", "coalesce([][1], 'x')", "nullif({'a': 1}, {'a': 1.0})", "nullif({'a': 1}, {'a': 1.5})",
    "nullif([1, 2], [1.0, 2.5])", "nullif([1.5], [1])", "nullif([], [1])", "nullif([NULL], ['a'])", "nullif({'a': NULL}, {'a': 1})",
    "coalesce(nullif([NULL], [1]), [DATE '2024-01-01'])", "coalesce(nullif({'a': 1, 'b': NULL}, {'a': 1.5, 'b': 7}), {'a': 2, 'b': 'x'})",
    "coalesce(nullif([[NULL], []], [[1.5], []]), [[X'00']])", "nullif([[], [1]], [[NULL], [1.0]])",
    "coalesce(nullif({'a': 9007199254740993, 'b': NULL}, {'a': 9007199254740992, 'b': NULL}), {'a': 0::DOUBLE, 'b': NULL})::STRUCT(a DOUBLE, b INTEGER)",
    "coalesce(nullif({'a': 1, 'b': NULL}, {'a': 2, 'b': 2}), {'a': 0.5, 'b': NULL})::STRUCT(a VARCHAR, b DATE)",
    "coalesce(nullif({'a': 9007199254740993, 'b': NULL}, {'a': 1, 'b': 2}), {'a': 0.5::DOUBLE, 'b': NULL})::STRUCT(a BIGINT, b DATE)",
    "coalesce([{'a': 1, 'b': NULL}][1], {'a': 0.5, 'b': NULL})::STRUCT(a VARCHAR, b DATE)",
    "if(true, greatest({'a': 1, 'b': []}, {'a': 0, 'b': []}), {'a': 0.5, 'b': []})::STRUCT(a VARCHAR, b DATE[])", "list_contains([1, 2], 2.5)", "list_contains([1.5, 2], 2)",
    "list_contains([1], 99999999999)", "[1, 2, 2.5][3]::DOUBLE", "list_contains([], 'x')", "list_contains([NULL], 'x')", "list_contains([], DATE '2024-01-01')", "list_contains([1], 1.0)",
    "list_contains([], NULL)", "[] BETWEEN ['a'] AND ['z']", "['b'] BETWEEN [] AND ['z']", "['b'] BETWEEN ['a'] AND [NULL]", "[1] BETWEEN [0.5] AND [2]", "[2] NOT BETWEEN [] AND [1]",
    "NULL BETWEEN [1] AND [2]", "[] IN (['', NULL], ['b'])", "[NULL] IN (['b'], [NULL])", "{'x': '', 'y': NULL} IN ({'x': NULL, 'y': NULL}, {'x': '', 'y': [1]})",
    "([], 1) IN ((['a'], 1), ([], 1))", "CASE [NULL] WHEN ['a'] THEN 1 WHEN [NULL] THEN 2 END", "[NULL] BETWEEN [] AND []", "{'a': 1} BETWEEN {'a': 0} AND {'a': 5}"]
OF_ROWS = [
    "[i, 5]", "[i::SMALLINT, 300::SMALLINT]", "[s, 'q']", "[i, f]", "[l, []]", "[l, [i]]", "[l[1], len(l)]", "{'k': i, 'v': [s]}", "{'st': st, 'l': l}", "[st, NULL]", "[st, {'a': 5}]", "[i, i][2]", "[s, s || '!']",
    "coalesce(l, [])", "coalesce(l, [1.5])", "coalesce(l, [NULL])", "coalesce(st, {'a': 0, 'b': 'none'})", "coalesce(st, {'b': NULL, 'a': NULL})", "l::VARCHAR[] = ['1', '2']",
    "CASE WHEN i = 1 THEN l ELSE [] END", "CASE i WHEN 1 THEN [] WHEN 2 THEN ['x'] END", "l = [1, 2]", "l = []", "l IN ([1, 2], [])", "l IN ([], [3])", "[i] IN ([1], [3])",
    "st = {'a': 1, 'b': 'x'}", "CASE WHEN i > 1 THEN [10 // (i - 1)] END", "nullif([i], [2.0])", "nullif(l, [1, 2])", "nullif(l, [1.0, 2.0])", "nullif(st, {'a': 1, 'b': 'x'})",
    "nullif(st, {'a': 1.0, 'b': NULL})", "list_contains(l, i + 0.5)", "list_contains([i, 5], f)", "list_contains(l, i)"]
STATEMENTS = [
    "SELECT * FROM (VALUES ([1]), ([]), (NULL), ([2.5])) v(x)", "SELECT * FROM (VALUES ([]), (['a'])) v(x)", "SELECT * FROM (VALUES ({'a': 1}), ({'a': NULL}), (NULL)) v(x)",
    "SELECT * FROM (VALUES ({'a': 1}), ({'a': NULL::BIGINT})) v(x)", "SELECT {'a': 1} AS x UNION ALL SELECT {'a': NULL::INTEGER}", "SELECT l FROM t UNION ALL SELECT [7]",
    "SELECT [1] AS x UNION ALL SELECT [2.5]", "SELECT min([i, 5]) AS a, max([-i]) AS b FROM (SELECT i FROM t) q",
    "SELECT i % 2 AS k, min([i, 5]) AS a FROM (SELECT i FROM t) q GROUP BY k ORDER BY k", "SELECT ({'a': NULL}).a AS x UNION ALL SELECT 'x'",
    "SELECT * FROM (VALUES (({'a': []}).a), (['x'])) v(x)", "SELECT coalesce(({'a': i, 'b': [NULL]}).b, [s]) AS x FROM t", "SELECT list([i, i] ORDER BY i) AS x FROM t",
    "SELECT list({'a': i} ORDER BY i) AS x FROM t", "SELECT any_value([1]) AS x, count([NULL]) AS n FROM t", "SELECT arg_min([i, 0], f) AS x FROM t",
    "SELECT [i, count(*)] AS x FROM t GROUP BY i ORDER BY i", "SELECT [max(i) OVER ()] AS x FROM t", "SELECT first_value([i]) OVER (ORDER BY i DESC) AS x FROM t",
    "SELECT count(*) AS n FROM t WHERE l = [1, 2] OR [s] = ['z']", "SELECT x[1] AS y FROM (SELECT [i, 2] AS x FROM t) q ORDER BY y", "SELECT (SELECT [max(i)] FROM t) AS x",
    "WITH c AS (SELECT [1, 2] AS x) SELECT x FROM c", "SELECT a.i, b.x FROM t a JOIN (SELECT i, [i] AS x FROM t) b ON a.i = b.i ORDER BY a.i",
    "SELECT i FROM t WHERE len([i, NULL]) = 2 ORDER BY i"]

# DuckDB gives NULL to a field that only one of two compared structs has.
VALUES_REFUSED = {
    ("Invalid", "'a' cannot be converted to int64"): ["SELECT [1, 'a']"],
    ("Type", "incompatible SQL types"): ["SELECT [i, s] FROM t", "SELECT [1, DATE '2024-01-01']", "SELECT coalesce(l, ['a']) FROM t", "SELECT coalesce(CAST([] AS INTEGER[]), ['a'])",
        "SELECT [{'a': NULL::INTEGER}, {'a': 'x'}]", "SELECT * FROM (VALUES (1), ([1])) v(x)", "SELECT * FROM (VALUES ([1]), ('a')) v(x)"],
    ("Invalid", "two fields of the struct have the name 'A'"): ["SELECT {'a': 1, 'A': 2}"],
    ("Invalid", "needs a name"): ["SELECT {'': 1}"],
    ("Invalid", "at least one field"): ["SELECT {}"],
    ("Invalid", "expected the name of a field"): ["SELECT {1: 2}"],
    ("Invalid", "expected ':'"): ["SELECT {'a' 1}"],
    ("Invalid", "unexpected token"): ["SELECT {'a': }", "SELECT [1,,2]"],
    ("Invalid", "expected ']'"): ["SELECT [1"],
    ("Invalid", "division"): ["SELECT [i / 0, 10 // (i - 1)] FROM t", "SELECT [CASE WHEN 10 // (i - 1) > 0 THEN NULL END][1] FROM t", "SELECT [10 // (i - 1)][0] FROM t",
        "SELECT (CASE WHEN 1 % (i - 1) = 0 THEN [NULL] ELSE [] END)[1] FROM t", "SELECT list_contains([1], [CASE WHEN 10 // (i - 1) > 0 THEN NULL END][1]) FROM t",
        "SELECT list_contains([1], CASE WHEN 10 // (i - 1) > 0 THEN NULL END) FROM t", "SELECT ({'a': 10 // (i - 1), 'b': NULL}).b FROM t"],
    ("Invalid", "cannot be converted to int32"): ["SELECT CASE WHEN false THEN [1 // 0] ELSE [CAST(s AS INTEGER)] END FROM t"],
    ("Type", "38 decimal digits"): ["SELECT [[1::DECIMAL(38,0)], [0::DECIMAL(38,38)]]"],
    ("Type", "only one of the compared structs has a field"): ["SELECT {'a': 1} = {'b': 1}"],
    ("Type", "has a field 'b'"): ["SELECT st = {'a': 1} FROM t", "SELECT nullif({'a': NULL}, {'b': NULL})", "SELECT {'a': NULL} = ALL (SELECT {'b': NULL})",
        "SELECT {'a': 1} IN (SELECT {'b': 1})", "SELECT {'a': i} IN (SELECT {'b': u.i} FROM t u WHERE u.s = t.s) FROM t",
        "SELECT * FROM (SELECT {'a': 1} AS x) p JOIN (SELECT {'b': 1} AS y) q ON p.x = q.y", "SELECT {'a': 1} BETWEEN {'b': 0} AND {'a': 5}"],
    ("Type", "has a field 'c'"): ["SELECT [{'a': 1}] IN ([{'a': 1, 'c': 2}])"],
    ("Type", "has a field"): ["SELECT i FROM t WHERE EXISTS (SELECT 1 FROM t u WHERE {'a': u.i} = {'b': t.i})"]}

SLICED = ("id INTEGER, i INTEGER, l INTEGER[], large VARCHAR[], ll INTEGER[][], p STRUCT(a INTEGER, b VARCHAR)[], m MAP(VARCHAR, INTEGER)",
          """(1, 1, [1, 2, 3, 4], ['a', 'b', 'c'], [[4]], [], map([], [])), (2, 2, [5, NULL, 7], [NULL], NULL, NULL, NULL), (3, -1, [], [], [], [{'a': 2, 'b': NULL}], map(['z'], [3])),
  (4, NULL, NULL, NULL, [NULL, [5, 6]], [], map([], [])), (5, 9, [8, 9], ['', 'z'], [[7, 8, 9]], [{'a': 1, 'b': 'q'}, NULL], map(['k', 'j'], [1, 2]))""")
BOUNDS = [
    "1:2", "2:", ":2", ":", "-2:", ":-2", "0:1", "-9:2", "2:99", "3:2", "5:6", "0:0", "-4:-4", "NULL:2", "1:NULL", "i:", ":i", "i:i + 1", "-i:3"]
LISTS = [
    "l", "large", "ll", "p", "[id, i, 7]", "coalesce(l, [1, 2, 3])", "(CASE WHEN id > 1 THEN l END)"]
BESIDE = [
    "l[i]", "l[i + 1]", "l[-i]", "large[id]", "ll[1][i]", "list_extract(l, i)", "list_element(l, id)", "[10, 20, 30][i]", "l[2:][1]", "l[2:3][-1]", "l[2:][2:]", "l[2:][:i][1]",
    "len(l[2:])", "list_contains(l[2:], 1)", "l[1:2] = [5, NULL]", "map_keys(m)[1:1]", "map_values(m)[2:][1]", "ll[1:2][1][2:]", "[l[1:1], l[2:2]]", "l[1:1][1]", "l[2:]::VARCHAR[]",
    "coalesce(l[1:i], l)", "[NULL, NULL][1:i]::DATE[]", "coalesce([NULL, NULL][2:], ['x'])", "coalesce([NULL][i], 'x')", "coalesce([[], ['x']][i], [])", "[NULL][0:]::DATE[]",
    "([{'a': 'bad', 'b': NULL}, {'a': '1', 'b': NULL}])[2:]::STRUCT(a INTEGER, b DATE)[]",
    "([{'a': 'bad', 'b': NULL}, {'a': '1', 'b': NULL}])[id + 1 - id + 1]::STRUCT(a INTEGER, b DATE)", "(greatest({'k': 2, 'v': []}, {'k': 1, 'v': [NULL]})).v::DATE[]",
    "coalesce((least({'k': 2, 'v': NULL}, {'k': id, 'v': NULL, 'w': []})).v, 'x')",
    "coalesce(greatest({'a': 9007199254740993, 'k': 1, 'b': NULL}, {'a': 9007199254740992, 'k': 2, 'b': NULL}), {'a': 0.5::DOUBLE, 'k': 0, 'b': NULL})::STRUCT(a DOUBLE, k INTEGER, b DATE)",
    "coalesce(least({'a': 9007199254740993, 'k': 1, 'b': []}, {'a': 9007199254740992, 'k': 2, 'b': []}, NULL), {'a': 0.5::DOUBLE, 'k': 0, 'b': []})::STRUCT(a DOUBLE, k INTEGER, b DATE[])",
    "(nullif({'k': 1, 'v': [NULL]}, {'k': 2, 'v': [NULL]})).v[1:1]::DATE[]", "([{'k': 1, 'v': []}, {'k': 2, 'v': [NULL]}])[i].v::VARCHAR[]", "list_slice(l, 1, 2)",
    "array_slice(l, -2, -1)", "array_slice('hello', 2, 3)"]

SLICES_REFUSED = {
    ("Type", "a position must be an integer"): ["SELECT l[1.5] FROM t", "SELECT l['a':2] FROM t"], ("Type", "a slice requires a string or a list, got int32"): ["SELECT id[1:2] FROM t"],
    ("Type", "a slice requires a string or a list"): ["SELECT m[1:2] FROM t"], ("Invalid", "division"): ["SELECT [10 // (id - 1)][id + 1] FROM t"]}

PAIR = "STRUCT(a INTEGER, n STRUCT(x INTEGER))"
FIELDS = (f"id INTEGER, s {PAIR}, l {PAIR}[], m MAP(VARCHAR, BIGINT), r MAP(VARCHAR, {PAIR})",
          """(1, {'a': 7, 'n': {'x': 10}}, [{'a': 5, 'n': {'x': 50}}, NULL], map(['k', 'a b'], [3, 4]), map(['k'], [{'a': 9, 'n': NULL}])),
  (2, {'a': 8, 'n': NULL}, [], map([], []), map([], [])), (3, NULL, NULL, NULL, NULL)""")
OF_FIELDS = [
    "(s).a", '(s)."a"', "(s).A", "(s) . a", "(t.s).a", "(s).n.x", "((s).n).x", "(s.n).x", "l[1].a", "l[2].a", "(l[1]).n.x", "(coalesce(s, l[1])).a", "(CASE WHEN id = 2 THEN s END).a",
    "struct_pack(b := id, c := s).c.n.x", "(struct_pack(b := id)).b", "s['a']", "s['A']", "s['n']['x']", "s.n['x']", "l[1]['n'].x", "(m).k", '(m)."a b"', "(NULL).a", "(NULL)['a']",
    "-(s).a", "(s).a + 1", "(s).a::VARCHAR || '!'", "NOT (s).a = 7", "(s).a IS NULL", "(s).a BETWEEN 1 AND 7", "(s).a IN (7, 9)", "(SELECT (s).a)",
    "(SELECT max((u.s).a) FROM t u WHERE (u.s).a = (t.s).a)"]
PLACES = [
    "SELECT id FROM t WHERE (s).a = 8", "SELECT id FROM t ORDER BY (s).a DESC", "SELECT t.id FROM t JOIN t u ON (t.s).a = (u.s).a + 1",
    "SELECT (first(s ORDER BY id DESC) FILTER (WHERE id < 3)).a AS v FROM t", "SELECT array_agg(s ORDER BY id)[2].a AS v FROM t", "SELECT sum((s).a)::BIGINT AS v FROM t",
    "SELECT (SELECT s FROM t WHERE id = 1).a AS v", "SELECT row_number() OVER (ORDER BY (s).a DESC) FROM t ORDER BY id", "SELECT DISTINCT (s).a AS v FROM t ORDER BY v",
    "SELECT DISTINCT (s).a, id FROM t ORDER BY t.s.a, t.id", "SELECT DISTINCT ON (s.a) (s).a FROM t ORDER BY (t.s).a", "SELECT DISTINCT s.a, id FROM t ORDER BY s['a'], id",
    "SELECT s.a, s AS q FROM t ORDER BY (q).a", "SELECT id, s AS q FROM t WHERE (q).a = 8", "SELECT (s).a FROM (SELECT struct_pack(a := 1) AS s, 7 AS a) s",
    "SELECT s.a FROM (SELECT struct_pack(a := 1) AS s, 7 AS a) s"]
SPELLINGS = [
    "s.a", "t.s.a", "(s).a", "(t.s).a", "struct_extract(s, 'a')", "(s).A", "s['a']", "t.s['A']"]
DEEPER = [('s.n.x', 't.s.n.x'), ('(s).n.x', 's.n.x'), ("s['n'].x", "s.n['X']"), ('l[1].a', '(l[1]).a'), ("l[1]['a']", "l[1]['a']"), ('(m).k', '(t.m).k'), ('(m).k', "m['k']")]
# One field in three spellings, of an element, of a value of a map and of the result of a function.
OF_VALUES = [['l[1].a', "(l[1])['a']", "struct_extract(l[1], 'a')"], ['l[1].n.x', "l[1]['n'].x", "struct_extract(l[1].n, 'x')"], ["r['k'].a", "(r['k'])['a']", "struct_extract(r['k'], 'a')"], ['coalesce(s, l[1]).a', "(coalesce(s, l[1]))['a']", "struct_extract(coalesce(s, l[1]), 'a')"]]

FIELDS_REFUSED = {
    ("Invalid", "struct has no field 'zz'"): ["SELECT (s).zz FROM t", "SELECT s['zz'] FROM t"], ("Type", "has no fields: it is int32, not a struct"): ["SELECT (s).a.b FROM t", "SELECT (id).a FROM t"],
    ("Type", "not a struct"): ["SELECT ('abc').b FROM t", "SELECT (l).a FROM t"], ("Type", "the subscript of a struct is the name of a field"): ["SELECT s[1] FROM t", "SELECT s[id] FROM t"],
    ("NotImplemented", "a row of a table cannot be used as a value"): ["SELECT (t).id FROM t"], ("Invalid", "name the fields"): ["SELECT (s).* FROM t"],
    ("Invalid", "requires (struct, field_name)"): ["SELECT struct_extract(s) FROM t", "SELECT struct_extract(s, 'a', 'n') FROM t"],
    ("Invalid", "upper(value)"): ["SELECT ('abc').upper() FROM t"], ("Invalid", "expected identifier"): ["SELECT (s)., id FROM t"],
    ("Invalid", "must appear in the GROUP BY clause"): [f"SELECT {item} FROM t GROUP BY {key}" for item, key in (
        ("(s).n.x", "(s).a"), ("(s).a", "id"), ("s.a", "s.n.x"), ("(m).k", "(m).K"), ("m['k']", "m['K']"), ("l[1].a", "l[2].a"), ("l[1].a", "l[1].n.x"),
        # The same field, but the comparison does not know the type of l[1], and in a map these would be two keys.
        ("l[1].a", "l[1].A"))]}


def table(file, columns, rows):
    file.statement(f"CREATE TABLE t ({columns})")
    file.statement(f"INSERT INTO t VALUES\n  {rows}")


def query(file, sql, theirs=None):
    """A number such as 1 is a BIGINT here, and a value without a type an INTEGER. DuckDB is asked with such numbers, so that it gives the same
    types. `theirs` is another query with the same answer, if DuckDB does not take this one."""
    if not file.duckdb:
        return file.query(sql)
    parts = re.split(r"('(?:[^']|'')*'|DECIMAL\([\d, ]+\)|\b\d+\.\d+|\w*[a-zA-Z_]\w*)", theirs or sql)
    parts[::2] = [re.sub(r"\b\d+\b", r"(\g<0>::BIGINT)", part) for part in parts[::2]]
    names, rows = rows_of(file.duckdb.sql("".join(parts)).to_arrow_table())
    names = "  ".join(f"{name} {re.sub('null(?=[,>]|$)', 'int32', kind)}" for name, kind in names)
    outside = functools.reduce(lambda text, _: re.sub(r"\([^()]*\)", "", text), range(9), sql)
    file.parts.append("\n".join(["query" if len(rows) < 2 or "ORDER BY" in outside else "query rowsort", sql, "----", names, *map("  ".join, rows)]) + "\n")


def refuse(file, statements):
    for (kind, message), refused in statements.items():
        file.refused(kind, message, *refused)


def deep(file):
    """The work does not double with every level, or these would not end."""
    table(file, *T)
    value, kind = "i", "INTEGER"
    for level in range(31):  # Every list is cast to other numbers than the one in it.
        before, kind = kind, ("DOUBLE", "BIGINT")[level % 2] + "[]" * (level + 1)
        value = f"[{value}, NULL::{before}]::{kind}"
    numbers = f"{'list_element([1, 2, 3], ' * 40}i{')' * 40}"
    for sql, names, rows in [
            (f"SELECT i, {'nullif(' * 40}[i]{', [2.0])' * 40} AS v FROM t ORDER BY i", "i int64  v list<item: int64>", ["1  [1]", "2  NULL", "3  [3]"]),
            (f"SELECT {value} AS v FROM t WHERE i = 1", f"v {'list<item: ' * 31}float64{'>' * 31}", ["[" * 31 + "1.0" + ", NULL]" * 31]),
            (f"SELECT len({value}) AS n FROM t WHERE i = 1", "n int64", ["2"]), (f"SELECT ({value}){'[1]' * 31} AS v FROM t WHERE i = 1", "v float64", ["1.0"]),
            (f"SELECT {numbers} AS a, {'length(repeat(s[' * 25}i{'], 2)) - 1' * 25} AS b FROM (SELECT 1 AS i, 'xyz' AS s) q", "a int64  b int64", ["1  1"])]:
        file.parts.append("\n".join(["query", sql, "----", names, *rows]) + "\n")
    for name, leaf in (("one", "INTEGER"), ("other", "DOUBLE")):
        file.statement(f"CREATE TABLE {name} (s {'STRUCT(a ' * 31}{leaf}{')' * 31})")
    for right in ("x.s", "y.s"):
        file.query(f"SELECT count(*) AS n FROM (SELECT x.s = {right} AS same FROM one x, other y) q", ["n int64"], [(0,)])
    file.refused("Invalid", "exceeds", *(f"SELECT {text}" for text in ("[" * 60 + "1" + "]" * 60, "[" * 5000, "{'a': " * 60 + "1" + "}" * 60, "{'a': " * 5000)))
    file.refused("Invalid", "depth", "SELECT (st)" + ".a" * 100_000 + " FROM t", "SELECT " + "(" * 5000 + "st" + ").a" * 5000 + " FROM t")


def values(file):
    table(file, *T)
    for value in VALUES:
        query(file, f"SELECT {value} AS v")
    for one in file.all(value=OF_ROWS, rows=["", "WHERE i <> 2 "]):
        query(file, f"SELECT i, {one['value']} AS v FROM t {one['rows']}ORDER BY i")
    for sql in STATEMENTS:
        query(file, sql)
    refuse(file, VALUES_REFUSED)


def slices(file):
    table(file, *SLICED)
    for one in file.all(value=LISTS, bounds=BOUNDS):
        query(file, f"SELECT id, {one['value']}[{one['bounds']}] AS v FROM t ORDER BY id")
    for value in BESIDE:
        query(file, f"SELECT id, {value} AS v FROM t ORDER BY id")
    for sql in ["SELECT id FROM t WHERE l[i] = 5 OR len(l[2:]) = 1 ORDER BY id", "SELECT l[2:] AS v FROM t WHERE id IN (1, 5) ORDER BY id DESC", "SELECT list(l[1:1] ORDER BY id) AS v FROM t",
                "SELECT l[id - 1] AS v, count(*) AS n FROM t GROUP BY v ORDER BY v"]:
        query(file, sql)
    # A position that is NULL hides an error in the other one. DuckDB has no error here.
    file.query("SELECT l[NULL:10 // (id - 1)] AS a, l[10 // (id - 1):NULL] AS b, 'abc'[NULL:10 // (id - 1)] AS c FROM t WHERE id = 1", ["a list<item: int32>", "b list<item: int32>", "c utf8"],
               [(None, None, None)])
    refuse(file, SLICES_REFUSED)


def fields(file):
    table(file, *FIELDS)
    for value in OF_FIELDS:
        query(file, f"SELECT id, {value} AS v FROM t ORDER BY id")
    for sql in PLACES:
        query(file, sql)
    query(file, "SELECT struct_pack(a => id, \"b c\" := id + 1) AS v FROM t ORDER BY id")
    file.statement("CREATE VIEW v AS SELECT (s).n.x AS x FROM t")
    query(file, "SELECT x FROM v WHERE x IS NOT NULL")
    # The names of the columns are the texts in the query. DuckDB has others.
    file.query("SELECT (s).a, l[1].n.x, s['a'], (s).a AS b, (s).a c FROM t WHERE id = 1", ["(s).a int32", "l[1].n.x int32", "s['a'] int32", "b int32", "c int32"], [(7, 50, 7, 7, 7)])
    # DuckDB does not see that these are the same key.
    for one in file.all(key=SPELLINGS, item=SPELLINGS):
        query(file, f"SELECT {one['item']} AS v, count(*) AS n FROM t GROUP BY {one['key']} HAVING {one['item']} > 7 ORDER BY {one['item']}", "SELECT s.a AS v, 1 AS n FROM t WHERE s.a > 7")
    for key, item in DEEPER + [(key, item) for spellings in OF_VALUES for key in spellings for item in spellings]:
        query(file, f"SELECT {item} AS v FROM t GROUP BY {key} ORDER BY 1", f"SELECT DISTINCT {item} AS v FROM t ORDER BY v")
    refuse(file, FIELDS_REFUSED)


FILES = {"values": values, "deep": deep, "slices": slices, "fields": fields}
