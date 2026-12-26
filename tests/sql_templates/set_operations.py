"""INTERSECT, EXCEPT and UNION of two tables. If one of them has more than 10,000 rows, a side can be enough to look for the rows of the
other."""
import functools

KINDS = {"integer": "v", "small": "(v % 9000)::INTEGER", "text": "'text ' || v % 9000", "decimal": "(v % 9000)::DECIMAL(12,2) / 4",
         "number": "(v % 9000)::DOUBLE / 8", "flag": "v % 3 = 0"}
COLUMNS = [["integer"], ["text"], ["integer", "small"], ["integer", "text", "flag"], ["decimal"], ["number", "integer"]]
OPERATIONS = ["INTERSECT", "EXCEPT", "INTERSECT ALL", "EXCEPT ALL", "UNION"]


def tables(file, name, rows, columns):
    """One without NULLs, and one with rows that have some, or nothing else."""
    first, step = file.random.randrange(1000), file.random.randrange(7001, 9999, 2)
    for end, nulls in (("", False), ("_nulls", True)):
        file.statement(f"CREATE TABLE {name}{end} AS SELECT " + ", ".join(
            f"CASE WHEN i % 50 <> 7 AND i % 11 <> {n} THEN {KINDS[c]} END AS c{n}" if nulls else f"{KINDS[c]} AS c{n}" for n, c in enumerate(columns)) +
            f" FROM (SELECT i, (i * {step} + {first}) % {rows * 2 // 3} AS v FROM range({rows}) AS r(i)) AS q")


SIDES = ["{}", "{}_nulls"]


def small(columns, file):
    for name, rows in (("a", 900), ("b", 300)):
        tables(file, name, rows, columns)
    order = ", ".join(f"{n + 1} NULLS LAST" for n in range(len(columns)))
    for one in file.some(80, operation=OPERATIONS, left=SIDES, right=SIDES, names=["ab", "ba"]):
        left, right = one["left"].format(one["names"][0]), one["right"].format(one["names"][1])
        file.query(f"SELECT * FROM {left} {one['operation']} SELECT * FROM {right} ORDER BY {order}")


def large(columns, count, file):
    for name, rows in (("few", 700), ("many", 12_000)):
        tables(file, name, rows, columns)
    # Many rows are left of the large table, so they are counted for some of the values.
    counts = ", ".join(f"count(c{n}) AS n{n}, count(DISTINCT c{n}) AS d{n}, min(c{n}) AS a{n}, max(c{n}) AS b{n}" for n in range(len(columns)))
    for one in file.some(count, operation=OPERATIONS, left=SIDES, right=SIDES):
        few, many, operation = one["left"].format("few"), one["right"].format("many"), one["operation"]
        if operation != "UNION":
            file.query(f"SELECT * FROM {few} {operation} SELECT * FROM {many}")
        file.query(f"SELECT count(*) AS n, {counts} FROM (SELECT * FROM {many} {operation} SELECT * FROM {few}) AS q")


FILES = ({"_and_".join(columns): functools.partial(small, columns) for columns in COLUMNS} |
         # All combinations for whole numbers. Those of the others are slow with little memory, and the ways through the engine are the same.
         {f"large_{'_and_'.join(columns)}": functools.partial(large, columns, count) for columns, count in ((["integer"], 20), (["text"], 5), (["number", "integer"], 5))})
