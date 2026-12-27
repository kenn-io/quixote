"""Parts that a query reads several times: a computed column in nested selects, and a WITH that reads the one before it twice. Computed again for each
reader, a few levels would never end. So the answers are not those of DuckDB."""
import functools

import pyarrow as pa

LEVELS = 60  # Walked as a tree, 2^60 and 3^60 nodes.


def after(step):
    """`k` after all levels, for k = 1, 2 and 3."""
    return [functools.reduce(lambda k, _: k if k is None else step(k), range(LEVELS), k) for k in (1, 2, 3)]


STEPS = [
    ("k + k", [2**60, 2 * 2**60, 3 * 2**60]),
    ("CASE WHEN k > 5 THEN k - 3 ELSE k + 4 END", after(lambda k: k - 3 if k > 5 else k + 4)),
    # These operators can fail, but not with these operands.
    ("abs((k + k) % 1000) // 3 + CAST(k % 100 AS TINYINT) + k % nullif(k % 7, 0)", after(lambda k: 2 * k % 1000 // 3 + k % 100 + k % (k % 7) if k % 7 else None)),
    # These give NaN or infinity where they have no result.
    ("k + sign(sqrt(k) + ln(k) + log10(k) + log2(k) + exp(k) + power(k, 2))", [1 + LEVELS, 2 + LEVELS, 3 + LEVELS])]
# With another step between the selects: the sum can overflow, so it moves above the join, and a condition goes below the UNION ALL.
BETWEEN = ["SELECT a.k + a.k AS k, a.x FROM ({}) AS a JOIN t AS b ON b.x = a.x", "SELECT a.k + a.k AS k, a.x FROM ({}) AS a UNION ALL SELECT k, x FROM t WHERE x > 5"]
# After 12 levels of k + k. That is enough to give the column a stage of its own.
OPERATORS = [
    ("SELECT sum(k) AS a, max(k + k) AS b FROM c12", [(6 * 2**12, 6 * 2**12)]),
    ("SELECT k % 5 AS a, count(*) AS b FROM c12 GROUP BY k % 5", [(1, 1), (2, 1), (3, 1)]),
    ("SELECT k AS a, row_number() OVER (ORDER BY k DESC) AS b FROM c12 WHERE k > 5000", [(8192, 2), (12288, 1)]),
    ("SELECT a.k AS a, b.x AS b FROM c12 a JOIN c12 b ON a.k = b.k + b.k", [(8192, 0)])]
# r fails in the first row. The stages that k needs must not compute it there.
NOT_COMPUTED = [("SELECT CASE WHEN x <> 0 THEN r ELSE -1 END AS r FROM c12", [-1, 0, 0]), ("SELECT r FROM c12 WHERE x > 0", [0, 0]), ("SELECT k AS r FROM c12", [2**12, 2 * 2**12, 3 * 2**12])]
TOO_OFTEN = ["(k + k) % (x + 1)", "CAST(k AS DECIMAL(38, 0)) + CAST(k AS DECIMAL(38, 0))", "CASE WHEN x > 0 THEN 10 % x + k ELSE k END", "abs(k) + k"]


def nested(select, source, last, levels=LEVELS):
    """`select` reads {}, and each level reads the one before."""
    names = [source, *(f"c{i}" for i in range(1, levels + 1))]
    return "WITH " + ", ".join(f"{name} AS ({select.format(before)})" for before, name in zip(names, names[1:])) + " " + last


def columns(from_file, file):
    if from_file:
        file.parquet("t", pa.table({"k": pa.array([1, 2, 3], pa.int64()), "x": pa.array([0, 1, 2], pa.int64())}))
    else:
        file.table("t", {"k": "BIGINT", "x": "BIGINT"}, [(1, 0), (2, 1), (3, 2)])
    for step, numbers in STEPS:
        for query in (nested(f"SELECT {step} AS k FROM {{}}", "t", f"SELECT k FROM c{LEVELS}"), f"SELECT {step} AS k FROM (" * LEVELS + "SELECT k FROM t" + ") t" * LEVELS):
            file.query(query, ["k int64"], [(k,) for k in numbers])
    for level in BETWEEN:
        query = functools.reduce(lambda below, _: level.format(below), range(40), "SELECT k, x FROM t")
        file.query(f"SELECT k FROM ({query}) AS q WHERE k > 0 AND x < 3", ["k int64"], [(k * 2**40,) for k in (1, 2, 3)])
    for last, rows in OPERATORS:
        file.query(nested("SELECT k + k AS k, x FROM {}", "t", last, 12), ["a int64", "b int64"], rows)
    can_fail = "(SELECT k, x, 10 % x AS r FROM t)"
    for last, numbers in NOT_COMPUTED:
        file.query(nested("SELECT k + k AS k, x, r FROM {}", can_fail, last, 12), ["r int64"], [(r,) for r in numbers])
    file.refused("Invalid", "division by zero", nested("SELECT k + k AS k, x, r FROM {}", can_fail, "SELECT k, r FROM c12", 12))
    file.refused("ResourceLimit", "repeat a computed column too often", *(nested(f"SELECT {step} AS k, x FROM {{}}", "t", f"SELECT k FROM c{LEVELS}") for step in TOO_OFTEN))
    # The cast can fail, so it stays an expression, but what it reads gets a stage of its own. The copy that reads the stage converts the fields as before.
    cast = ("(SELECT CAST(p AS STRUCT(b STRUCT(c VARCHAR), a SMALLINT)) AS s FROM (SELECT struct_pack(a := x % 100 + 2, b := struct_pack(c := (x + 1) % 2)) AS p FROM t) AS packed) AS q")
    file.query(nested("SELECT CASE WHEN s.a > 2 THEN s ELSE s END AS s FROM {}", cast, "SELECT s, s.b.c AS c FROM c7", 7))
    # A scan of a file returns this column as its first, so the expressions are copied with new numbers.
    file.query("SELECT s.b AS b, s.a AS a FROM (SELECT CAST(p AS STRUCT(b INTEGER, a VARCHAR)) AS s FROM (SELECT struct_pack(a := x, b := x + 7) AS p FROM t) AS q) AS r")


JOIN, TWICE = "SELECT a.x, b.y FROM {c} a JOIN {c} b USING (x)", "SELECT * FROM {c} UNION ALL SELECT * FROM {c}"
BELOW = [
    (JOIN, "SELECT * FROM {c}"),
    (JOIN, "SELECT * FROM {c} LIMIT 5"),
    (JOIN, "SELECT * FROM {c} UNION ALL SELECT 0, 0 WHERE false"),
    (JOIN, "SELECT 0::BIGINT AS x, 0::BIGINT AS y WHERE false UNION ALL SELECT * FROM {c}"),
    ("SELECT a.x, b.y FROM {c} a LEFT JOIN {c} b USING (x) WHERE a.y > 0", "SELECT * FROM {c} LIMIT 5"),
    ("SELECT a.x, b.y, a.y + 1 AS unread FROM {c} a JOIN {c} b USING (x)", "SELECT x, y FROM {c} LIMIT 5"),
    ("SELECT * FROM {c} WHERE x IN (SELECT x FROM {c})", "SELECT * FROM {c} LIMIT 5"),
    ("SELECT * FROM {c} WHERE y <= (SELECT max(y) FROM {c})", "SELECT * FROM {c} LIMIT 5"),
    ("SELECT x, max(y) AS y FROM (SELECT * FROM {c} UNION ALL SELECT * FROM {c}) GROUP BY x", "SELECT * FROM {c}"),
    ("SELECT * FROM {c} UNION SELECT * FROM {c}", "SELECT * FROM {c}"),
    ("SELECT * FROM {c} INTERSECT SELECT * FROM {c}", "SELECT * FROM {c}")]
ENDLESS = "WITH RECURSIVE r AS (SELECT 1::BIGINT AS x, 2::BIGINT AS y UNION ALL SELECT x, y FROM r) SELECT * FROM r"
# Only the second part has a text that is not a number.
FAILS_LATE = "SELECT x, y FROM t UNION ALL SELECT x, CAST(s AS BIGINT) AS y FROM (SELECT 1::BIGINT AS x, 'text' AS s FROM t) u"


def chain(level, last, levels, first="SELECT x, y FROM t"):
    below = "".join(f", c{i} AS ({level.format(c=f'c{i - 1}')})" for i in range(1, levels + 1))
    return f"WITH c0 AS ({first}){below} {last.format(c=f'c{levels}')}"


def tables(file):
    file.table("t", {"x": "BIGINT", "y": "BIGINT"}, [(1, 2), (3, 4)])
    for level, last in BELOW:
        file.query(chain(level, last, 24), ["x int64", "y int64"], [(1, 2), (3, 4)])
    # A LIMIT ends what never ends.
    file.query(chain(TWICE, "SELECT * FROM {c} LIMIT 1", 9, ENDLESS), ["x int64", "y int64"], [(1, 2)])
    for last in ("SELECT x FROM {c} GROUP BY x LIMIT 1", "SELECT x FROM (SELECT x, count(*) AS n FROM {c} GROUP BY x) LIMIT 1"):
        file.query(chain(TWICE, last, 9, ENDLESS), ["x int64"], [(1,)])
    file.refused("Invalid", "more than one row", chain(TWICE, "SELECT (SELECT x FROM {c}) AS x", 9, ENDLESS))
    # And what it does not read cannot fail.
    file.query(chain(TWICE, "SELECT x + 1 = y AS good FROM {c} LIMIT 1", 9, FAILS_LATE), ["good boolean"], [(True,)])
    file.refused("Invalid", "a string cannot be converted to int64", chain(TWICE, "SELECT x + 1 = y AS good FROM {c}", 9, FAILS_LATE))
    # These parts of the union never run. They would read all of c0, of which only the first row is needed.
    never = "SELECT x FROM (SELECT x FROM n LIMIT 0)"
    for levels in range(5, 10):
        file.query(chain(TWICE, f", n AS (SELECT max(y) AS x FROM {{c}}) SELECT y % 2 AS odd FROM (SELECT y FROM c0 UNION ALL {never} UNION ALL {never} LIMIT 1) q", levels, FAILS_LATE),
                   ["odd int64"], [(0,)])


FILES = {"columns": functools.partial(columns, False), "columns_of_a_file": functools.partial(columns, True), "tables": tables}
