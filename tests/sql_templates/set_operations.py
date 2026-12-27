"""INTERSECT, EXCEPT and UNION of two tables. If one of them has more than 10,000 rows, a side can be enough to look for the rows of the
other."""
import functools
import itertools

KINDS = {"integer": ("BIGINT", "v"), "small": ("INTEGER", "v % 9000"), "text": ("VARCHAR", "'text ' || v % 9000"), "flag": ("BOOLEAN", "v % 3 = 0"),
         "decimal": ("DECIMAL(12,2)", "(v % 9000) * 0.25"), "number": ("DOUBLE", "(v % 9000)::DOUBLE / 8")}
COLUMNS = [["integer"], ["text"], ["integer", "small"], ["integer", "text", "flag"], ["decimal"], ["number", "integer"]]
OPERATIONS = ["INTERSECT", "EXCEPT", "INTERSECT ALL", "EXCEPT ALL", "UNION"]


def tables(file, name, rows, columns):
    """One whose columns are declared without NULLs, and one with rows that have some, or nothing else."""
    first, step = file.random.randrange(1000), file.random.randrange(7001, 9999, 2)
    kinds = [KINDS[column] for column in columns]
    for end, nulls in (("", False), ("_nulls", True)):
        file.statement(f"CREATE TABLE {name}{end} (" + ", ".join(f"c{n} {kind}{'' if nulls else ' NOT NULL'}" for n, (kind, _) in enumerate(kinds)) + ")")
        file.statement(f"INSERT INTO {name}{end} SELECT " + ", ".join(
            f"CASE WHEN i % 50 <> 7 AND i % 11 <> {n} THEN {value} END" if nulls else value for n, (_, value) in enumerate(kinds)) +
            f" FROM (SELECT i, (i * {step} + {first}) % {rows * 2 // 3} AS v FROM range({rows}) AS r(i)) AS q")


def write(columns, sizes, count, file):
    """All combinations, or `count` of them."""
    for name, rows in sizes.items():
        tables(file, name, rows, columns)
    order = " ORDER BY " + ", ".join(f"{n + 1} NULLS LAST" for n in range(len(columns))) if sizes is SMALL else ""
    dimensions = {"operation": OPERATIONS, "names": list(itertools.permutations(sizes)), "left": ["", "_nulls"], "right": ["", "_nulls"]}
    for one in file.some(count, **dimensions) if count else file.all(**dimensions):
        left, right = one["names"][0] + one["left"], one["names"][1] + one["right"]
        file.query(f"SELECT * FROM {left} {one['operation']} SELECT * FROM {right}{order}")


# Two values of each type that no other one may stand for, such as the smallest and the largest.
TYPES = {"BOOLEAN": ("true", "false"), "TINYINT": ("-128", "127"), "SMALLINT": ("-32768", "32767"), "INTEGER": ("-2147483648", "2147483647"),
         "BIGINT": ("-9223372036854775808", "9223372036854775807"), "UTINYINT": ("255", "0"), "USMALLINT": ("65535", "1"), "UINTEGER": ("4294967295", "2"),
         "UBIGINT": ("18446744073709551615", "9223372036854775808"), "FLOAT": ("-0.5", "NaN"), "DOUBLE": ("NaN", "0.0"), "BLOB": ("a\\x00b", "a\\x00c"),
         "VARCHAR": ("a雪", "aé"), "DATE": ("1969-09-23", "1970-01-03"), "TIMESTAMP": ("1969-12-31 23:59:59.999983", "1970-01-01 00:00:00.000001"),
         "TIMESTAMPTZ": ("1970-01-01 00:00:00.000123+00", "1969-12-31 23:59:59.999999+00"), "DECIMAL(38, 2)": ("18446744073709551616.00", "0.00")}


def types(file):
    """Rows of all types that differ in one column, so that a type that is not compared makes two rows equal."""
    a, b = ([values[side] for values in TYPES.values()] for side in (0, 1))
    one_other, none = [a[:i] + [value] + a[i + 1:] for i, value in enumerate(b)], [None] * len(a)
    for name, rows in (("l", [a, a, a, none, none, b, *one_other]), ("r", [a, a, none, b, b, *one_other[::2]])):
        file.statement(f"CREATE TABLE {name} ({', '.join(f'c{i} {kind}' for i, kind in enumerate(TYPES))})")
        file.statement(f"INSERT INTO {name} VALUES " + ", ".join(
            "(" + ", ".join("NULL" if value is None else f"'{value}'::{kind}" for value, kind in zip(row, TYPES)) + ")" for row in rows))
    for operation in OPERATIONS:
        file.query(f"SELECT * FROM l {operation} SELECT * FROM r")
        file.query(f"SELECT * FROM r {operation} SELECT * FROM l")


UNIONS = [
    "{a} UNION {b} UNION {c}", "{a} UNION ALL {b} UNION {c}", "{a} UNION ({b} UNION {c})", "(({a} UNION {b}) UNION ALL {c}) UNION {a}",
    "SELECT * FROM ({a} UNION {b} UNION {c}) v WHERE x > 1", "({a} UNION {b}) UNION ALL {c}", "({a} UNION {b} ORDER BY x LIMIT 2) UNION {c}",
    "{a} UNION {b} UNION BY NAME SELECT 7::BIGINT AS y, x FROM c",
    # d has another type than the others.
    "{a} UNION {b} UNION {d}", "{d} UNION {a} UNION {b}", "{d} UNION ({a} UNION {b})", "{a} UNION {b} UNION {d} UNION {c} UNION {d}"]


def small(file):
    """Sides that are empty, the same table, or have nothing in common, and several operations in a row."""
    for name, kind, rows in (("a", "BIGINT", [1, 2, 2, None]), ("b", "BIGINT", [2, 3, 3, None]), ("c", "BIGINT", [3, 5, 4, 4]), ("d", "DOUBLE", [3.0, 1.5, 4.0, 4.0])):
        file.table(name, {"x": kind}, [(x,) for x in rows])
    for statement in UNIONS:
        file.query(statement.format(**{name: f"SELECT x FROM {name}" for name in "abcd"}))
    # 0.1 and 0.10000000149 are equal as FLOAT, the type of the first two parts.
    file.query("SELECT 0.1::FLOAT AS x UNION SELECT 0.10000000149::FLOAT UNION SELECT 0.5::DOUBLE", ["x float64"], [(0.10000000149011612,), (0.5,)])
    # Enough rows for several threads.
    file.statement("CREATE TABLE v AS SELECT CASE WHEN i % 5 < 3 THEN 1 WHEN i % 5 = 3 THEN 2 END::BIGINT AS x FROM range(70000) t(i)")
    file.statement("CREATE TABLE empty (y BIGINT)")
    file.statement("CREATE TABLE other AS SELECT 3::BIGINT AS z")
    for operation in OPERATIONS:
        for left, right in (("v", "empty"), ("empty", "v"), ("empty", "empty"), ("v", "other"), ("v", "v")):
            file.query(f"SELECT x, count(*) AS n FROM (SELECT * FROM {left} {operation} SELECT * FROM {right}) AS q(x) GROUP BY x")
    # The names come from the left side, and the type from both.
    file.statement("CREATE TABLE many AS SELECT i::BIGINT AS x FROM range(20000) t(i)")
    file.table("few", {"y": "INTEGER"}, [(5,), (5,), (-1,)])
    for query in ("SELECT x FROM many INTERSECT SELECT y FROM few", "SELECT y FROM few INTERSECT SELECT x FROM many", "SELECT y FROM few EXCEPT SELECT x FROM many"):
        file.query(query)


SMALL, LARGE = {"a": 900, "b": 300}, {"few": 700, "many": 12_000}
FILES = {"types": types, "small": small}
FILES |= {"_and_".join(columns): functools.partial(write, columns, SMALL, None) for columns in COLUMNS}
# All combinations for the two that become different joins. The others are slow with little memory.
for some, number in ((["integer"], None), (["decimal"], None), (["text"], 10), (["number", "integer"], 10)):
    FILES[f"large_{'_and_'.join(some)}"] = functools.partial(write, some, LARGE, number)
