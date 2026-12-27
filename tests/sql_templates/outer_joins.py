"""WHERE above an outer join: which conditions go below it, and which make it an inner join. A condition that can fail is not here, as
either engine may leave out the row before it does."""
import functools
import math

# Each table has NULLs, a key twice, and keys that no other table has.
TABLES = {
    "a": ({"k": "BIGINT", "x": "BIGINT", "s": "VARCHAR"}, [(1, 1, "1"), (2, 0, "2"), (2, 5, "x"), (3, None, None), (4, 3, "4"), (None, 2, "5"), (7, 0, "6")]),
    "b": ({"k": "BIGINT", "y": "BIGINT", "t": "VARCHAR", "d": "DATE"},
          [(1, 0, "p", "2024-01-01"), (2, 1, "2", None), (3, None, "q", "2024-05-01"), (3, 4, None, "2023-01-01"), (5, 2, "5", "2024-02-02"), (None, 3, "6", None), (8, 0, "z", "2020-01-01")]),
    "c": ({"k": "BIGINT", "z": "BIGINT"}, [(1, 2), (3, 0), (3, 7), (5, None), (9, 1), (None, 4)])}
OF_A = ["a.x > 1", "a.x IS NULL", "a.k IN (1, 3, 7)", "coalesce(a.x, 9) > 4"]
OF_B = ["b.y > 0", "b.y IS NULL", "b.k IS NULL", "b.y IS NOT NULL", "NOT (b.y IS NULL)", "b.y NOT IN (1, 2)", "coalesce(b.y, 0) = 0",
        "CASE WHEN b.y > 0 THEN false ELSE true END", "b.y IS DISTINCT FROM 1", "(b.y > 0) IS NULL", "(b.y > 0) IS NOT TRUE",
        "b.y > 0 OR b.y < 0", "b.y > 0 OR b.y IS NULL", "b.y > 0 AND t IS NULL", "b.y BETWEEN 0 AND 2", "5 BETWEEN b.y AND 9",
        "greatest(b.y, 0) = 0", "concat(t, 'x') = 'x'", "nullif(b.y, 0) > 1", "TRY_CAST(t AS INTEGER) IS NULL",
        "lower(t) LIKE 'q%'", "year(b.d) = 2024", "b.d >= DATE '2024-01-01'",
        # The planner simplifies these until they read no column.
        "(b.y IN (NULL)) IS NULL", "NOT ((b.y NOT IN (NULL)) IS NOT NULL)"]
OF_BOTH = ["a.x > b.y", "a.x > 1 OR b.y > 1", "a.x > 1 OR b.y IS NULL", "coalesce(a.x, b.y) > 1", "a.k IS NULL AND b.k IS NULL",
           "a.x IS DISTINCT FROM b.y", "a.x IN (b.y, 1)", "a.x > 0 AND b.y IS NULL", "a.x > 0 AND b.y > 0",
           "(b.y IN (NULL)) IS NULL AND a.x > 0"]
OF_C = ["c.z > 0", "c.z IS NULL", "c.k = b.k", "c.k = a.k AND b.y IS NULL", "c.z > b.y OR a.x > 1"]
OF_KEY = ["k = 2", "k IS NULL", "coalesce(k, 0) < 3", "k = a.k", "k = b.k", "k > a.x", "k > 0 AND b.y > 0"]
SUBQUERIES = ["a.k IN (SELECT k FROM b WHERE y > 0)", "a.x > (SELECT min(y) FROM b) AND b.y > 0",
              "a.k NOT IN (SELECT k FROM b WHERE y = 1) AND b.y IS NULL"]
TWO = OF_A + OF_B + OF_BOTH + SUBQUERIES + ["false", "NULL"]
JOINS = {
    "two_tables": (["a {} JOIN b ON a.k = b.k", "a {} JOIN b ON a.k = b.k AND a.x > 0 AND b.y < 4", "a {} JOIN b ON a.k < b.k"], TWO),
    "using": (["a {} JOIN b USING (k)"], TWO + OF_KEY),
    "natural": (["a NATURAL {} JOIN b"], OF_KEY),
    "three_tables": (["a {} JOIN b ON a.k = b.k, c", "a {} JOIN b ON a.k = b.k JOIN c ON c.k = b.k", "a JOIN c ON a.k = c.k {} JOIN b ON a.k = b.k AND c.z > 0",
                      "a {} JOIN (b JOIN c ON b.k = c.k) ON a.k = b.k", "a {} JOIN b ON a.k = b.k LEFT JOIN c ON c.k = b.k",
                      "a {} JOIN b ON a.k = b.k FULL JOIN c ON c.k = b.k", "a {} JOIN (b LEFT JOIN c ON c.k = b.k) ON a.k = b.k"], TWO + OF_C),
    "using_twice": (["a {} JOIN b USING (k) LEFT JOIN c USING (k)", "a {} JOIN b USING (k) RIGHT JOIN c USING (k)"], OF_KEY + OF_BOTH)}


def write(tables, conditions, file):
    for name, (columns, rows) in TABLES.items():
        file.table(name, columns, rows)
    for one in file.some(math.inf, tables=tables, kind=["LEFT", "RIGHT", "FULL"], condition=conditions):
        file.query(f"SELECT * FROM {one['tables'].format(one['kind'])} WHERE {one['condition']}")


FILES = {name: functools.partial(write, *arguments) for name, arguments in JOINS.items()}
