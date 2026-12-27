"""WHERE above an outer join: which conditions go below it, and which make it an inner join. A condition that can fail is not here, as
either engine may leave out the row before it does."""
import functools

# Each table has NULLs, a key twice, and keys that no other table has.
TABLES = {
    "a": ({"k": "BIGINT", "x": "BIGINT", "s": "VARCHAR"}, [(1, 1, "1"), (2, 0, "2"), (2, 5, "x"), (3, None, None), (4, 3, "4"), (None, 2, "5"), (7, 0, "6")]),
    "b": ({"k": "BIGINT", "y": "BIGINT", "t": "VARCHAR", "d": "DATE"},
          [(1, 0, "p", "2024-01-01"), (2, 1, "2", None), (3, None, "q", "2024-05-01"), (3, 4, None, "2023-01-01"), (5, 2, "5", "2024-02-02"), (None, 3, "6", None), (8, 0, "z", "2020-01-01")]),
    "c": ({"k": "BIGINT", "z": "BIGINT"}, [(1, 2), (3, 0), (3, 7), (5, None), (9, 1), (None, 4)]),
    "small": ({"k": "INTEGER", "x": "BIGINT"}, [(1, 1), (2, 0), (3, 5), (None, 2), (-4, 3)]),
    "p": ({"id": "BIGINT", "x": "BIGINT"}, [(1, 5), (2, 0), (3, None), (4, 2), (5, 7)])}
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
OTHERS = [
    # Types that differ, so the merged column is not the one of either side. DuckDB gives it the type of the side that keeps its rows.
    *(f"SELECT k::BIGINT AS k, x, y FROM {tables} USING (k) WHERE {c}" for tables in ("small a LEFT JOIN b", "b RIGHT JOIN small a", "b FULL JOIN small a")
      for c in ("k = 2", "k IS NULL", "k < 2.5 AND x > 0", "k > 0 AND b.y IS NULL")),
    # Groups on a declared key, which can move below the join.
    *(f"SELECT p.id, count(*) AS n, count(z) AS m, max(z) AS z FROM p LEFT JOIN (SELECT k, z FROM c UNION ALL SELECT k, y FROM b) m ON p.id = m.k WHERE {c} GROUP BY p.id"
      for c in ("x > 1", "x > 1 AND z > 0", "z IS NULL", "x > z")),
    *(f"SELECT k, (SELECT count(*) FROM a LEFT JOIN b ON a.k = b.k WHERE {c}) AS n FROM c" for c in ("b.k = c.k", "a.x > c.z", "a.k = c.k AND b.y IS NULL", "b.k = c.k AND a.x > 0")),
    *(f"SELECT a.k, b.y, l.v FROM a LEFT JOIN b ON a.k = b.k, LATERAL (SELECT max(z) AS v FROM c WHERE c.k = a.k) l WHERE {c}" for c in ("a.x > 1", "b.y > 0", "l.v > 1 AND b.y IS NULL"))]


def tables(file):
    for name, (columns, rows) in TABLES.items():
        file.table(name, columns, rows)
    file.key("p", "id")


def semi_and_anti(file):
    tables(file)
    constant = ["false", "NULL", "true"]
    for kind in ("SEMI", "ANTI"):
        for one in file.all(on=["ON a.k = b.k AND b.y > 0", "USING (k)"], condition=[*OF_A, *constant, "a.x > 0 AND false"]):
            file.query(f"SELECT * FROM a {kind} JOIN b {one['on']} WHERE {one['condition']}")
        # DuckDB has no RIGHT SEMI JOIN. It is a SEMI JOIN with its tables the other way round.
        for condition in [*OF_B, *constant, "b.y > 0 AND NULL"]:
            file.query(f"SELECT * FROM a RIGHT {kind} JOIN b ON a.k = b.k AND a.x > 0 WHERE {condition}", duckdb=f"SELECT * FROM b {kind} JOIN a ON a.k = b.k AND a.x > 0 WHERE {condition}")
        # A column that an earlier USING merged is not one of this join.
        for one in file.all(outer=["INNER", "LEFT", "RIGHT", "FULL"], condition=["k = 1", "k = 2", "k IS NULL", "x = 1", "k > 1 AND b.y > 0", *constant]):
            file.query(f"SELECT * FROM a {one['outer']} JOIN b USING (k) {kind} JOIN (SELECT z AS x, k AS w FROM c) q USING (x) WHERE {one['condition']}")
        for condition in ("k = 1", "k = 4 AND b.y IS NULL", "b.y > 0"):
            file.query(f"SELECT * FROM a {kind} JOIN (SELECT z AS x FROM c) q USING (x) LEFT JOIN b USING (k) WHERE {condition}")


def others(file):
    tables(file)
    for query in OTHERS:
        file.query(query)


def write(sources, conditions, file):
    tables(file)
    for one in file.all(tables=sources, kind=["LEFT", "RIGHT", "FULL"], condition=conditions):
        file.query(f"SELECT * FROM {one['tables'].format(one['kind'])} WHERE {one['condition']}")


FILES = {"semi_and_anti": semi_and_anti, "others": others, **{name: functools.partial(write, *arguments) for name, arguments in JOINS.items()}}
