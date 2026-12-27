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


SMALL, LARGE = {"a": 900, "b": 300}, {"few": 700, "many": 12_000}
FILES = {"_and_".join(columns): functools.partial(write, columns, SMALL, None) for columns in COLUMNS}
# All combinations for the two that become different joins. The others are slow with little memory.
for some, number in ((["integer"], None), (["decimal"], None), (["text"], 10), (["number", "integer"], 10)):
    FILES[f"large_{'_and_'.join(some)}"] = functools.partial(write, some, LARGE, number)
