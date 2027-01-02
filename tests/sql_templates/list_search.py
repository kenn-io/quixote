"""x IN l, x = ANY(l), x < ALL(l), list_position and other searches in lists. tests/sql/lists/searches.test has the errors."""
import functools

# Row 0 has a list of one value, and then there are several, a NULL in front, only a NULL, a NULL behind, none, and no list.
SETUP = ["CREATE TABLE t (id INTEGER, i INTEGER, l INTEGER[], texts VARCHAR[], s VARCHAR, u UBIGINT[], f DOUBLE[], d DATE[], ll INTEGER[][], m MAP(VARCHAR, INTEGER))",
         """INSERT INTO t VALUES
  (0, 0, [0], ['x'], 'x', [0], [0.0], [], [[1]], map(['k', 'j'], [1, 2])),
  (1, 1, [3, 1, 2], ['a', 'b', ''], 'b', [18446744073709551615, 1], [1.5, 'nan'::DOUBLE], ['2024-01-02'::DATE], [[1, 2], [3]], map([], [])),
  (2, 2, [NULL, 2], [NULL, 'b'], 'a', [NULL, 18446744073709551615], [NULL, -1.0], ['2024-01-03'::DATE, NULL], [NULL, [2]], NULL),
  (3, 5, [NULL], [NULL], '', [NULL], [NULL], [], [[]], map(['z'], [3])),
  (4, NULL, [1, NULL], ['a'], NULL, [9223372036854775808], [2.0], ['2024-01-05'::DATE], [[1, NULL]], map([], [])),
  (5, 3, [], [], 'b', [], [], ['2024-01-06'::DATE, NULL], [], map([], [])),
  (6, 9, NULL, NULL, 'b', NULL, NULL, [], NULL, map([], []))"""]

# Stored lists, others that a query makes, constants, and none.
LISTS = {
    "i": ["l", "l[2:]", "[i, 2, NULL]", "coalesce(l, [i])", "[1, 5]", "[]", "NULL", "CASE WHEN id > 2 THEN l END"],
    "2": ["l", "u", "f", "[1, 2]", "[NULL]"], "1.5": ["l", "f", "u"], "NULL": ["l", "[]", "[1]"], "18446744073709551615": ["u", "l"], "'nan'::DOUBLE": ["f"],
    "s": ["texts", "texts[1:1]", "['a', 'b']", "string_split(s || ',b', ',')"], "'b'": ["texts"], "'2024-01-02'": ["d"], "TIMESTAMP '2024-01-02 00:00:00'": ["d"],
    "[1, 2]": ["ll"], "l": ["ll", "[l, [0]]"]}

SEARCHES = [
    "i IN l", "i NOT IN l", "i IN [1, 2]", "i NOT IN [1, 2]", "i IN [1, NULL]", "i NOT IN [1, NULL]", "NULL IN l", "i IN l[1:2]", "s IN texts", "1.5 IN f", "2.5 IN l",
    "'2024-01-03' IN d", "i IN [i, 2]", "NOT i IN l", "i IN l AND id > 2", "s || '' IN string_split('a,b', ',')", "[1, 2] IN ll", "[2.0] IN ll", "i IN NULL",
    "array_has(l, i)", "list_has(texts, 'b')", "list_contains(ll, [3])", "list_contains(ll, [1.5])", "list_contains([{'a': 1, 'b': NULL}], {'a': 1.0, 'b': NULL})", "list_contains(NULL, 1)"]
# Places and lengths are INTEGER or UBIGINT in DuckDB.
PLACES = [
    "list_position(l, i)", "list_indexof(l, 2)", "array_position(texts, 'b')", "array_indexof(l, NULL)", "list_position(l, NULL)", "list_position([1, 2, 2], 2)", "list_position([], 1)",
    "list_position([NULL], 'a')", "list_position(l[2:], 2)", "list_position(l, 2.0)", "list_position(l, 2.5)", "list_position(l, i + 0.0)", "list_position(ll, [3])",
    "list_position(NULL, 1)", "list_position(u, 18446744073709551615)", "list_position(CASE WHEN id < 4 THEN l END, CASE WHEN id <> 1 THEN i END)",
    "cardinality(l)", "cardinality(m)", "cardinality([1, NULL])", "cardinality([])", "cardinality(NULL)", "len(l)"]

# [1, '1.5'] is a list of the integers 1 and 2: constants become elements first.
CONSTANTS = ["[1, '1.5']", "[1, 2.5]", "[1, NULL, '2.4']", "[2, '2']", "[1e0, 9007199254740993]", "[-1, 18446744073709551615]", "[1.50, 2]", "[1 + 1, 5]"]
VALUES = ["1", "2", "1.5", "2.5", "i", "i + 0.5", "i::DOUBLE", "9007199254740992", "i::DECIMAL(9, 2)"]
DECIMALS = [("[1::DECIMAL(38,0)]", "1::DECIMAL(38,1)"), ("[(i + 0.5)::DECIMAL(38,20), NULL]", "(i + 0.50)::DECIMAL(12,2)"), ("[i::DECIMAL(9,2), 2]", "i::DECIMAL(38,0)"),
            ("[[1.5]]", "[1.50::DECIMAL(5,2)]")]

CLAUSES = [
    "SELECT a.id, b.id AS o FROM t a JOIN t b ON a.i = ANY(b.l) ORDER BY 1, 2",
    "SELECT i = ANY(l) AS x, count(*) AS n FROM t GROUP BY x ORDER BY x NULLS LAST",
    "SELECT id FROM t WHERE i IN [1, 2, 3] AND i <> ALL([2]) ORDER BY id",
    "SELECT id, (SELECT max(u.i) FROM t u WHERE u.i = ANY([t.i, 1])) AS x FROM t ORDER BY id",
    "SELECT sum(CASE WHEN 2 = ANY(l) THEN 1 END) AS n FROM t",
    "SELECT id, i = ANY(SELECT o.i FROM t o) AS x FROM t ORDER BY id"]

# A constant list answers like the same one in a column.
STORED = [("1", "['01', '2024-01-02']", "s"), ("1.5", "[1, '1.5']", "n"), ("DATE '2024-01-02'", "['01', '2024-01-02']", "s"), ("'2024-01-02'", "[DATE '2024-01-02']", "d"),
          ("TIMESTAMP '2024-01-02 00:00:01'", "[DATE '2024-01-02']", "d")]
# Also numbers that are equal to a constant only after one of the two is rounded.
NEARLY = [("DOUBLE", "9007199254740992, 9007199254740994, 1", "[9007199254740993]"), ("DOUBLE", "9007199254740992, 9007199254740994, 2", "[9007199254740994, 2]"),
          ("DOUBLE", "18446744073709551616, 3", "[18446744073709551615, 3]"), ("DOUBLE", "0.1, 0.5, 123456789012345680", "[0.1, 0.5, 123456789012345678.5]"),
          ("FLOAT", "16777216, 16777218, 0.3", "[16777217, 16777218]"), ("FLOAT", "0.1, 0.3, 0.5", "[0.3, 0.5]"),
          ("BIGINT", "9007199254740992, 9007199254740993, 1", "[9007199254740992e0]"), ("DECIMAL(38,2)", "9007199254740993, 0.3", "[9007199254740992e0, 0.3e0]")]


def ask(queries, file):
    for statement in SETUP:
        file.statement(statement)
    for query in queries:
        file.query(query)


def comparisons():
    for value, lists in LISTS.items():
        for op in ("=", "<>", "<", "<=", ">", ">="):
            yield f"SELECT id, {', '.join(f'{value} {op} {which}({one}) AS x{k}_{which}' for k, one in enumerate(lists) for which in ('any', 'all'))} FROM t ORDER BY id"
            yield f"SELECT id FROM t WHERE {value} {op} SOME({lists[0]}) ORDER BY id"


def searches():
    yield from (f"SELECT id, {search} AS x FROM t ORDER BY id" for search in SEARCHES)
    yield from (f"SELECT id, ({place})::BIGINT AS x FROM t ORDER BY id" for place in PLACES)
    for items, value in [(items, value) for items in CONSTANTS for value in VALUES] + DECIMALS:
        yield (f"SELECT id, list_position({items}, {value})::BIGINT AS a, list_contains({items}, {value}) AS b, {value} IN {items} AS c, {value} = ANY({items}) AS d, "
               f"{value} <> ALL({items}) AS e, {value} < ANY({items}) AS f, {value} >= ALL({items}) AS g FROM t ORDER BY id")
    yield from CLAUSES


def stored(file):
    """Of a list of constants, the same in a column, and a slice of it."""
    file.statement("CREATE TABLE c AS SELECT [1, 2] AS n, ['01', '2024-01-02'] AS s, [DATE '2024-01-02'] AS d")
    for value, constant, column in STORED:
        file.query(f"SELECT ({value} IN {constant}) = ({value} IN {column}) AS a, ({value} IN {constant}) = list_contains({constant}, {value}) AS b FROM c",
                   ["a boolean", "b boolean"], [(True, True)])
    for k, (kind, values, items) in enumerate(NEARLY):
        numbers = values.split(", ")
        file.statement(f"CREATE TABLE n{k} AS SELECT v, {items} AS l FROM ({' UNION ALL '.join(f'SELECT {v}::{kind} AS v' for v in numbers)}) AS r")
        for form in ("v IN {}", "list_contains({}, v)", "v = ANY({})", "v <> ALL({})", "list_position({}, v)"):
            file.query(f"SELECT ({form.format(items)}) IS NOT DISTINCT FROM ({form.format('l')}) AS a, ({form.format(items)}) IS NOT DISTINCT FROM ({form.format(items + '[1:]')}) AS b FROM n{k}",
                       ["a boolean", "b boolean"], [(True, True)] * len(numbers))


FILES = {"any_and_all": functools.partial(ask, list(comparisons())), "searches": functools.partial(ask, list(searches())), "constants_and_columns": stored}
