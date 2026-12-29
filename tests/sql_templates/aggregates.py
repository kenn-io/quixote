"""Aggregates over columns of every type, without groups and with them, behind filters, with DISTINCT and ORDER BY. The refused calls and
the examples to read are in tests/sql/aggregates."""
import datetime as dt
from decimal import Context, Decimal
from fractions import Fraction
import itertools
import math

WHOLE = {"TINYINT": 8, "SMALLINT": 16, "INTEGER": 32, "BIGINT": 64, "UTINYINT": 8, "USMALLINT": 16, "UINTEGER": 32, "UBIGINT": 64}
ROWS = 800  # The engine evaluates 256 at once.
ONLY_NULLS, LATE = 3, 4  # A group that has only NULLs, and one that begins in the last quarter of the rows.


def whole(kind):
    bits, signed = WHOLE[kind], kind[0] != "U"
    low, high = (-(2 ** (bits - 1)), 2 ** (bits - 1) - 1) if signed else (0, 2**bits - 1)
    return lambda random: random.choice([random.choice([low, low + 1, high - 1, high, high // 2 + 1, 0, 1]), random.randint(low, high), random.randint(0, 9)])


def decimals(digits):
    return lambda random: Decimal(random.randint(1 - 10**digits, 10**digits - 1)).scaleb(-2)


# Sums of quarters are exact in any order.
MAKE = {**{kind: whole(kind) for kind in WHOLE}, "REAL": lambda random: random.randint(-4000, 4000) / 4, "DOUBLE": lambda random: random.randint(-4000, 4000) / 4,
        "DECIMAL(9, 2)": decimals(9), "DECIMAL(18, 2)": decimals(18), "DECIMAL(27, 2)": decimals(27),
        "DATE": lambda random: dt.date(1970, 1, 1) + dt.timedelta(random.randint(-9999, 9999)),
        "TIMESTAMP": lambda random: dt.datetime(1970, 1, 1) + dt.timedelta(microseconds=random.randint(-10**14, 10**14) * 10 + 1),
        "VARCHAR": lambda random: random.choice(["", "a", "ab", "b", "é", "a longer text of one kind", "a longer text of another kind"]) + random.choice(["", "x", "y"]),
        "BOOLEAN": lambda random: random.random() < 0.5}
ARROW = {**{kind: f"{'u' if kind[0] == 'U' else ''}int{bits}" for kind, bits in WHOLE.items()}, "REAL": "float32", "DOUBLE": "float64",
         "DATE": "date32", "TIMESTAMP": "timestamp(us)", "VARCHAR": "utf8", "BOOLEAN": "boolean",
         **{f"DECIMAL({digits}, 2)": f"decimal128({digits}, 2)" for digits in (9, 18, 27)}}


def cell(value):
    return value if value is None or isinstance(value, (bool, int, float)) else str(value)


def extremes(file):
    """MIN, MAX and AVG against Python. DuckDB rounds the average of large numbers in another way."""
    for number, (kind, make) in enumerate(MAKE.items()):
        rows = []
        for i in range(ROWS):
            group = file.random.choice([0, 1, 2, ONLY_NULLS, None] + [LATE] * (i >= ROWS * 3 // 4))
            rows.append((group, None if group == ONLY_NULLS or file.random.random() < 0.2 else make(file.random), file.random.random() < 0.6))
        name = f"t{number}"
        file.table(name, {"g": "INTEGER", "v": kind, "k": "BOOLEAN"}, [(g, cell(v), k) for g, v, k in rows])
        numbers = kind in WHOLE or kind in ("REAL", "DOUBLE")
        kinds = [ARROW[kind]] * 2 + ["int64"] + ["float64"] * numbers
        for value in ("v", "CASE WHEN g IS NULL OR g >= 0 THEN v END"):
            calls = ", ".join(f"{call} AS x{n}" for n, call in enumerate([f"min({value})", f"max({value})", f"count({value})"] + [f"avg({value})"] * numbers))
            for where, kept in (("", rows), (" WHERE k", [row for row in rows if row[2]]), (" WHERE v IS NOT NULL AND g < 3", [r for r in rows if r[1] is not None and r[0] is not None and r[0] < 3])):
                groups = {}
                for group, v, _ in kept:
                    groups.setdefault(group, []).append(v)

                def answer(values):
                    some = [v for v in values if v is not None]
                    least = [*map(cell, (min(some), max(some)) if some else (None, None)), len(some)]
                    return least + [sum(some) / len(some) if some else None] if numbers else least
                names = [f"x{n} {kind}" for n, kind in enumerate(kinds)]
                file.query(f"SELECT {calls} FROM {name}{where}", names, [answer([row[1] for row in kept])])
                file.query(f"SELECT g, {calls} FROM {name}{where} GROUP BY g ORDER BY g", ["g int32", *names],
                           [(g, *answer(groups[g])) for g in sorted(groups, key=lambda g: (g is None, g))])


CONSTANTS = [*((kind, "7", 7) for kind in WHOLE), ("UBIGINT", "'18446744073709551615'", 2**64 - 1), ("REAL", "1.5", 1.5), ("DOUBLE", "1.5", 1.5), ("DECIMAL(9, 2)", "1.25", "1.25"),
             ("DECIMAL(27, 2)", "1.25", "1.25"), ("DATE", "'2024-02-29'", "2024-02-29"), ("TIMESTAMP", "'2024-02-29 01:02:03'", "2024-02-29 01:02:03"), ("VARCHAR", "'é'", "é"), ("BOOLEAN", "true", True)]


def constants(file):
    """The same value in every row, or NULL with a type."""
    for kind, text, value in CONSTANTS:
        calls = ["min", "max", "count", *(["avg"] if isinstance(value, (int, float)) and value is not True else [])]
        names = [f"x{n} {'int64' if call == 'count' else 'float64' if call == 'avg' else ARROW[kind]}" for n, call in enumerate(calls)]
        for constant, some in ((text, value), ("NULL", None)):
            asked = ", ".join(f"{call}(CAST({constant} AS {kind})) AS x{n}" for n, call in enumerate(calls))
            for rest, count, groups in (("", ROWS, 1), (" WHERE i < 0", 0, 1), (" WHERE i < 600 GROUP BY i % 3", 200, 3)):
                shown = some if count else None
                row = [shown, shown, 0 if shown is None else count, shown and float(shown)] if "avg" in calls else [shown, shown, 0 if shown is None else count]
                file.query(f"SELECT {asked} FROM range({ROWS}) AS r(i){rest}", names, [row] * groups)


# Constants, expressions of constants and NULL, and the kinds of aggregates that take them. Some aggregates have no DISTINCT, or no OVER.
WORDS = {"any": ["count", "min", "max", "any_value"], "number": ["sum", "avg", "median", "stddev_samp"], "whole": ["bit_and", "bit_xor"], "boolean": ["bool_and", "bool_or"], "text": ["string_agg"]}
UNREAD = {"1": "number whole", "-2 + 5": "number whole", "2.5": "number", "NULL::BIGINT": "number whole", "CASE WHEN 1 > 2 THEN 7 END": "number whole", "true": "boolean", "NOT NULL::BOOLEAN": "boolean",
          "'x'": "text", "upper('ab')": "text", "NULL::VARCHAR": "text", "DATE '2024-02-29'": "", "NULL": ""}
NO_DISTINCT, NO_WINDOW = {"min", "max", "any_value", "stddev_samp", "bit_and", "bit_xor"}, {"median", "bit_and", "bit_xor", "string_agg"}
FORMS = ["{}({})", "{}(DISTINCT {})", "{}({}) FILTER (WHERE k > 1)", "{}(DISTINCT {}) FILTER (WHERE k > 1)", "{}(DISTINCT {}) FILTER (WHERE k < 0)", "{}({}) OVER ()", "{}(DISTINCT {}) OVER (PARTITION BY k)",
         "{}({}) OVER (ORDER BY nr ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)", "{}({}) FILTER (WHERE s = 'a') OVER (PARTITION BY k ORDER BY nr)"]


def unread(file):
    """Calls that read no column, alone and beside one that does. The planner can answer some from the number of rows."""
    file.table("t", {"nr": "BIGINT", "k": "BIGINT", "s": "VARCHAR"}, [(nr, file.random.choice([None, 1, 2, 3]), file.random.choice([None, "a", "b"])) for nr in range(40)])
    calls = [(call, constant) for constant, kinds in UNREAD.items() for kind in ["any", *kinds.split()] for call in WORDS[kind]]
    for (call, constant), form in itertools.product(calls, FORMS):
        over = "OVER" in form
        # The smallest of NULLs without a type is a DOUBLE in a window, and an INTEGER elsewhere.
        if "DISTINCT" in form and call in NO_DISTINCT or over and (call in NO_WINDOW or constant == "NULL" and call != "count"):
            continue
        one = form.format(call, f"{constant}, '-'" if call == "string_agg" else constant)
        beside = file.random.choice(["", ", count(DISTINCT s) OVER () AS y" if over else ", count(DISTINCT s) AS y"])
        rows = file.random.choice(["", " WHERE k > 1", " WHERE k > 9"])
        shapes = [("nr, ", " ORDER BY nr")] if over else [("", ""), ("k, ", " GROUP BY k ORDER BY k")]
        for first, last in shapes:
            file.query(f"SELECT {first}{one} AS x{beside} FROM t{rows}{last}", whole="int64")


def nearest(values):
    """The DOUBLE that is nearest to the average."""
    return float(Fraction(sum(values), len(values))) if values else None


FILTERS = {"": lambda k: True, " WHERE k % 3 <> 1": lambda k: k % 3 != 1, " WHERE k < 0": lambda k: False, " WHERE k BETWEEN 500 AND 999": lambda k: 500 <= k <= 999}


def computed(file):
    """Whole numbers and days that are computed in the query, over several blocks. Some stretches of rows have no value."""
    rows = 3000
    gaps = lambda make: [None if k // 500 % 4 == 1 or file.random.random() < 0.2 else make(file.random) for k in range(rows)]  # noqa: E731
    for number, kind in enumerate(kind for kind in WHOLE if kind != "UBIGINT"):
        wide = gaps(MAKE[kind])
        near = [v and max(limit, v) for v, limit in zip(gaps(lambda random: random.randrange(-40, 60)), [0 if kind[0] == "U" else -40] * rows)]
        if kind == "BIGINT":
            near = [v and v << 40 for v in near]
        file.table(f"t{number}", {"k": "BIGINT", "x": kind, "zero": kind, "w": kind}, [(k, x, 0, w) for k, (x, w) in enumerate(zip(wide, near))])
        # Each sum of a column and a constant comes from one sum and one count.
        sums = [("w", lambda w: w), *((f"w + {n}", lambda w, n=n: w + n) for n in range(1, 30)), ("w - 17", lambda w: w - 17), ("100 - w", lambda w: 100 - w), ("25 + w", lambda w: 25 + w)]
        for where, keep in FILTERS.items():
            x, w = ([v for k, v in enumerate(column) if v is not None and keep(k)] for column in (wide, near))
            answer = [nearest(x), min(x, default=None), max(x, default=None), len(x)]
            kinds = ["float64", ARROW[kind], ARROW[kind], "int64"]
            for value in ("x + zero", "x"):
                file.query(f"SELECT avg({value}) AS a, min({value}) AS b, max({value}) AS c, count({value}) AS d FROM t{number}{where}", [f"{name} {one}" for name, one in zip("abcd", kinds)], [answer])
            file.query("SELECT " + ", ".join(f"sum({sql}) AS s{n}" for n, (sql, _) in enumerate(sums)) + f" FROM t{number}{where}",
                       [f"s{n} {'uint64' if kind[0] == 'U' and not n else 'int64'}" for n in range(len(sums))], [[sum(map(f, w)) if w else None for _, f in sums]])
        # A row that takes ELSE counts as 0, and the sum is NULL only if every row takes a NULL. That is so in the second stretch of 500 rows.
        file.statement(f"CREATE TABLE nulls{number} AS SELECT * FROM t{number} WHERE k BETWEEN 500 AND 999")
        for name, all_rows in ((f"t{number}", range(rows)), (f"nulls{number}", range(500, 1000))):
            limits = (0, 700, 1700, 9000)
            taken = [[near[k] if k < limit else 0 for k in all_rows] for limit in limits]
            file.query("SELECT " + ", ".join(f"sum(CASE WHEN k < {limit} THEN w ELSE 0 END) AS s{n}" for n, limit in enumerate(limits)) + f" FROM {name}", [f"s{n} int64" for n in range(len(limits))],
                       [[sum(v for v in values if v is not None) if any(v is not None for v in values) else None for values in taken]])
    a, b = gaps(lambda random: random.randint(-700_000, 2_900_000)), gaps(lambda random: random.randint(-700_000, 2_900_000))
    file.table("numbers", {"k": "BIGINT", "a": "INTEGER", "b": "INTEGER"}, list(zip(range(rows), a, b)))
    file.statement("CREATE TABLE days AS SELECT k, DATE '1970-01-01' + a AS a, DATE '1970-01-01' + b AS b FROM numbers")
    for where, keep in FILTERS.items():
        days = [x - y for k, (x, y) in enumerate(zip(a, b)) if x is not None and y is not None and keep(k)]
        file.query(f"SELECT avg(a - b) AS a, sum(a - b) AS b, min(a - b) AS c, max(a - b) AS d, count(a - b) AS e FROM days{where}", ["a float64", *(f"{name} int64" for name in "bcde")],
                   [[nearest(days), sum(days) if days else None, min(days, default=None), max(days, default=None), len(days)]])
        file.query(f"SELECT min(a + 7) - DATE '1970-01-01' AS a, max(a + 7) - DATE '1970-01-01' AS b FROM days{where}", ["a int64", "b int64"],
                   [[end((v + 7 for k, v in enumerate(a) if v is not None and keep(k)), default=None) for end in (min, max)]])
    for query in ("SELECT avg(x + 0) FILTER (WHERE k % 2 = 1) AS a, min(x + zero) FILTER (WHERE k % 2 = 1) AS b, max(x + zero) FILTER (WHERE k < 0) AS c, bit_or(x + zero) AS d FROM t2",
                  "SELECT min(coalesce(x, zero)) AS a, max(coalesce(x, zero)) AS b, sum(coalesce(x, zero)) AS c, count(coalesce(x, w)) AS d FROM t2", "SELECT sum(w + NULL::BIGINT) AS a, sum(w + 1) AS b FROM t2 WHERE k < 40"):
        file.query(query)


STATISTICS = ["var_pop", "var_samp", "stddev_samp", "covar_pop", "covar_samp", "corr", "regr_slope"]


def statistic(name, pairs):
    """Of pairs (y, x), where the variances read only y. Nothing for too few rows."""
    alone = name.startswith(("var", "stddev"))
    pairs = [(Fraction(y), Fraction(0 if alone else x)) for y, x in pairs if y is not None and (alone or x is not None)]
    count = len(pairs)
    if not count or (name.endswith("samp") and count < 2):
        return None
    mean_y, mean_x = (sum(pair[k] for pair in pairs) / count for k in (0, 1))
    yy, xx, yx = sum((y - mean_y) ** 2 for y, _ in pairs), sum((x - mean_x) ** 2 for _, x in pairs), sum((y - mean_y) * (x - mean_x) for y, x in pairs)
    if name == "corr":
        return float(yx) / math.sqrt(yy * xx) if yy * xx else math.nan
    if name == "regr_slope":
        return float(yx / xx) if xx else math.nan
    total = (yx if name.startswith("covar") else yy) / (count - 1 if name.endswith("samp") else count)
    return math.sqrt(total) if name.startswith("stddev") else float(total)


def spread(file):
    """Statistics over blocks of 256 rows, against exact sums. A query compares its numbers with a table of the right ones, up to the ninth digit."""
    close = " AND ".join(f"CASE WHEN p.{name} IS NULL OR q.{name} IS NULL THEN p.{name} IS NULL AND q.{name} IS NULL WHEN isnan(p.{name}) OR isnan(q.{name}) THEN isnan(p.{name}) AND isnan(q.{name})"
                         f" ELSE abs(p.{name} - q.{name}) <= 1e-9 * greatest(abs(q.{name}), 1) END" for name in STATISTICS)
    calls = ", ".join(f"{name}({'y' if name.startswith(('var', 'stddev')) else 'y, x'}) AS {name}" for name in STATISTICS)
    # Around the ends of blocks, with a first block without a value, and with so many groups that their states are fetched ahead.
    for number, (count, groups, empty) in enumerate(((1, 1, 0), (2, 1, 0), (255, 1, 0), (256, 1, 0), (257, 1, 1), (900, 1, 300), (900, 3, 300), (6000, 3000, 0))):
        random = file.random
        rows = [(random.randrange(groups), None if i < empty or random.random() < 0.1 else random.randrange(-(10**6), 10**6), None if random.random() < 0.1 else random.randrange(-400, 500) / 8) for i in range(count)]
        file.table(f"t{number}", {"g": "INTEGER", "y": "BIGINT", "x": "DOUBLE"}, rows)
        for form, (where, keep) in enumerate((("", lambda x: True), (" WHERE x > 20", lambda x: x is not None and x > 20))):
            sets = {-1: []}
            for g, y, x in rows:
                if keep(x):
                    sets[-1].append((y, x))
                    sets.setdefault(g, []).append((y, x))
            name = f"right{number}_{form}"
            file.table(name, {"g": "INTEGER", **dict.fromkeys(STATISTICS, "DOUBLE")}, [(g, *(statistic(one, pairs) for one in STATISTICS)) for g, pairs in sets.items()])
            # A group too many counts as well, although it has no right numbers.
            for select, found in ((f"SELECT -1 AS g, {calls} FROM t{number}{where}", 1), (f"SELECT g, {calls} FROM t{number}{where} GROUP BY g", len(sets) - 1)):
                file.query(f"SELECT count(*) AS n, count(*) FILTER (WHERE {close}) AS same FROM ({select}) AS p LEFT JOIN {name} AS q ON p.g = q.g", ["n int64", "same int64"], [[found, found]])


# Groups 3 and 4 have no row, or one, with a value in most columns. `id` orders the rows, and `k` has ties and NULLs.
SMALL = {
    "id": ("BIGINT", range(14)), "g": ("INTEGER", [1, 1, 1, 1, 1, 2, 2, 2, 3, 3, 4, None, None, 2]),
    "k": ("SMALLINT", [2, None, 1, 2, None, 5, 5, -1, 0, 1, 1, None, 3, 3]), "v": ("INTEGER", [4, None, 9, 1, 7, 3, 5, 8, None, None, 6, 10, 12, 11]),
    "u": ("UBIGINT", [5, 0, 1, 9, None, None, 7, 2, None, None, 8, 6, 2**64 - 1, 6]),
    "x": ("DOUBLE", [0.5, 1.0, "nan", None, -2.0, 1.5, "inf", 2.0, None, None, 3.0, -1.0, 0.25, "-inf"]),
    "y": ("DOUBLE", [1.0, 2.0, 0.5, 3.0, 2.5, 1.0, 4.0, 9.0, 1.0, None, 2.0, 5.0, 7.0, 1.0]),
    "z": ("REAL", [1.0, 2.0, 0.5, None, 2.5, 3.0, 3.0, 3.0, None, 4.0, 5.0, 1.0, 2.0, 3.0]),
    "s": ("VARCHAR", ["b", "", None, "é,é", "b", "x", "a", "x", None, None, "one", "m", "n", "o"]),
    "m": ("DECIMAL(25, 2)", ["1.50", "0.20", "0.07", None, "-0.05", "0.01", "0.02", "0.03", None, None, "0.04", "0.05", "0.06", "0.08"]),
    "d": ("DATE", [str(dt.date(2024, 1, 31) + dt.timedelta(n * 5 % 17)) if n != 6 else None for n in range(14)]),
    "w": ("TIMESTAMP", [f"2024-01-01 {n * 5 % 17:02}:07:00" if n != 6 else None for n in range(14)]),
    "b": ("BOOLEAN", [True, False, None, True, False, True, None, False, None, None, True, False, True, None]),
    "n": ("BIGINT[]", [[1, 2], [], None, [None], [3], [4], [5, 6], None, None, None, [7], [8], [9], []]),
}


def small(file):
    def text(value):
        return "NULL" if value is None else str(value) if isinstance(value, (bool, int)) else f"[{', '.join(map(text, value))}]" if isinstance(value, list) else f"'{value}'"
    file.statement(f"CREATE TABLE t ({', '.join(f'{name} {kind}' for name, (kind, _) in SMALL.items())})")
    file.statement("INSERT INTO t VALUES\n  " + ",\n  ".join(f"({', '.join(map(text, row))})" for row in zip(*(values for _, values in SMALL.values()))))


def ask(file, calls, orders=" ORDER BY g"):
    """The calls side by side: over all rows, over none, and by group."""
    names = ", ".join(f"{call} AS c{n}" for n, call in enumerate(calls))
    for rest in ("", " WHERE false", " WHERE g = 3"):
        file.query(f"SELECT {names} FROM t{rest}")
    file.query(f"SELECT g, {names} FROM t GROUP BY g{orders}")


def collected(file):
    """string_agg and list, whose order counts."""
    small(file)
    for order in ("id", "id DESC", "k, id", "k DESC, id DESC", "k NULLS FIRST, id", "k DESC NULLS FIRST, id", "s, id", "s DESC, id", "x, id", "x DESC NULLS FIRST, id",
                  "m DESC, id", "d, id", "b, id DESC", "id % 3, k, id"):
        ask(file, [f"string_agg(s, '|' ORDER BY {order})", f"string_agg(s ORDER BY {order})", f"list(v ORDER BY {order})", f"array_agg(s ORDER BY {order})", f"list(id ORDER BY {order})"])
    for column in SMALL:
        ask(file, [f"list({column} ORDER BY id)", f"list({column} ORDER BY id DESC) FILTER (WHERE id % 3 > 0)"])
    ask(file, ["string_agg(DISTINCT s, '+' ORDER BY s)", "string_agg(DISTINCT s, '+' ORDER BY s DESC)", "list(DISTINCT v ORDER BY v NULLS FIRST)", "string_agg(s, ',' ORDER BY id) FILTER (WHERE id % 2 = 0)",
               "list(v ORDER BY id) FILTER (WHERE v IS NULL OR v > 2)", "list(v) FILTER (WHERE false)", "string_agg(s, ',') FILTER (WHERE NULL)", "count(*)", "sum(k)", "count(DISTINCT s)", "max(s)"])
    # Other values become texts, and two aggregates of one operand can have different orders.
    ask(file, ["string_agg(v, ' ' ORDER BY id)", "group_concat(d, ' ' ORDER BY id DESC)", "listagg(CAST(id AS VARCHAR) || s, '' ORDER BY id)", "string_agg('x', '')", "string_agg(s, '' ORDER BY id)",
               "string_agg(s, '' ORDER BY id DESC)", "string_agg(s, ',' || ' ' ORDER BY id)", "string_agg(s, chr(10) ORDER BY id)", "string_agg(NULL, ',')"])
    for query in ("SELECT g FROM t GROUP BY g HAVING string_agg(s, '' ORDER BY id) > 'a' ORDER BY string_agg(s, '' ORDER BY id)",
                  "SELECT g, b, string_agg(s, ',' ORDER BY id) AS a FROM t GROUP BY ROLLUP (g, b) ORDER BY g, b, a",
                  "SELECT id, (SELECT string_agg(o.s, ',' ORDER BY o.id) FROM t o WHERE o.g = t.g) AS a FROM t ORDER BY id",
                  "SELECT string_agg(a, ';' ORDER BY g) AS c FROM (SELECT g, string_agg(s, ',' ORDER BY id) AS a FROM t GROUP BY g) q",
                  "SELECT g, list(v ORDER BY id)[1] AS first FROM t GROUP BY g ORDER BY g",
                  # An order that cannot change the result is dropped.
                  "SELECT g, max(s ORDER BY k) AS b, count(*) AS n FROM t GROUP BY g ORDER BY g",
                  "SELECT sum(m ORDER BY k) AS a, avg(v ORDER BY k) AS b, min(y ORDER BY id) AS c, count(x ORDER BY id) AS n FROM t"):
        file.query(query)


def pairs(file):
    """Aggregates of two values, and those that take one row of a group by an order."""
    small(file)
    for column in SMALL:
        ask(file, [f"arg_max({column}, id)", f"arg_min({column}, id)", f"max_by({column}, v)", f"min_by({column}, v)", f"first({column} ORDER BY id)", f"first({column} ORDER BY v DESC NULLS LAST, id)",
                   f"last({column} ORDER BY id)", f"last({column} ORDER BY v NULLS FIRST, id)", f"any_value({column} ORDER BY id DESC)"])
    for by in ("v", "u", "x", "z", "s", "m", "d", "w", "id % 7", "-id", "0"):
        ask(file, [f"arg_max(id, {by} ORDER BY id)", f"arg_min(id, {by} ORDER BY id)", f"arg_max(id, {by} ORDER BY id DESC)", f"arg_min(id, {by} ORDER BY k, id) FILTER (WHERE id > 1)"])
    # A number with one key is kept in another way than one with several. Among equal keys the first row counts.
    for by in ("k", "v", "u", "x", "y", "m", "d", "w", "s"):
        orders = ("NULLS FIRST", "NULLS LAST", "DESC NULLS FIRST", "DESC NULLS LAST")
        ask(file, [f"arg_max(id, {by})", f"arg_min(id, {by})", *(f"first(id ORDER BY {by} {order})" for order in orders)])
        # For last() it is the last one, which DuckDB does not promise.
        same = ", ".join(f"last(id ORDER BY {by} {order}) = last(id ORDER BY {by} {order}, id) AS c{n}" for n, order in enumerate(orders))
        file.query(f"SELECT {same} FROM t GROUP BY g", [f"c{n} boolean" for n in range(4)], [[True] * 4] * 5)
    # The last digits depend on how a sum is added up. In DuckDB, a count of pairs is a UINTEGER.
    for a, b in (("y", "v"), ("v", "y"), ("z", "y"), ("m", "v"), ("v", "z"), ("x", "y"), ("v", "2"), ("id", "id")):
        ask(file, [*(f"round({call}({a}, {b}), 8)" for call in ("corr", "covar_pop", "covar_samp", "regr_slope")), f"regr_count({a}, {b})::BIGINT", f"(regr_count({a}, {b}) FILTER (WHERE id <> 2))::BIGINT"])
    ask(file, ["arg_max(s, v) FILTER (WHERE v < 9)", "round(corr(y, v) FILTER (WHERE id <> 2), 8)", "first(s ORDER BY id) FILTER (WHERE id > 1)", "count(*)", "arg_max(DISTINCT s, v)", "median(v)",
               "count(DISTINCT s)", "string_agg(s, ',' ORDER BY id)", "arg_max(NULL, v) IS NULL", "arg_max(s, NULL)", "regr_count(NULL, v)::BIGINT", "regr_count(y, 1)::BIGINT + 1", "regr_count(x, y ORDER BY id)::BIGINT"])
    for query in ("SELECT g FROM t GROUP BY g HAVING arg_max(v, id) > 5 ORDER BY arg_max(v, id)",
                  "SELECT g, b, arg_max(id, v) AS a FROM t GROUP BY ROLLUP (g, b) ORDER BY g, b, a",
                  "SELECT id, (SELECT arg_max(o.s, o.v) FROM t o WHERE o.g = t.g) AS a FROM t ORDER BY id",
                  "SELECT g, count(*) AS n FROM t GROUP BY g HAVING regr_count(y, v) <> 1 ORDER BY g",
                  # Without rows it is 0, also where a subquery finds none.
                  "SELECT id, (SELECT regr_count(o.y, o.v)::BIGINT FROM t o WHERE o.g = t.v) AS a FROM t ORDER BY id"):
        file.query(query)


def bits(file):
    signed, unsigned = [-1, 6, None, -128, 127, 3, None, None, 5], [255, 6, None, 128, 127, 3, None, None, 5]
    # Group 3 has only NULLs.
    columns = {"g": ("INTEGER", [1, 1, 1, 2, 2, 2, 3, 3, None]), **{kind.lower(): (kind, unsigned if kind[0] == "U" else signed) for kind in WHOLE},
               "wide": ("UBIGINT", [2**64 - 1, 6, None, 2**63, 2**63 + 1, 3, None, None, 5]), "b": ("BOOLEAN", [True, False, None, True, True, None, True, None, False])}
    names = [f"c{n}" if name not in ("g", "b") else name for n, name in enumerate(columns)]
    file.table("t", {name: kind for name, (kind, _) in zip(names, columns.values())}, list(zip(*(values for _, values in columns.values()))))
    for name in names[1:-1]:
        ask(file, [f"{call}({name})" for call in ("bit_and", "bit_or", "bit_xor")] + [f"bit_xor({name}) FILTER (WHERE {name} > 5)", f"bit_and(DISTINCT {name})", f"bit_or(DISTINCT {name})"])
    # DuckDB gives NULL where no row has a condition that is true or false. Quixote gives 0, see tests/sql/aggregates/count_if.test.
    ask(file, ["bit_and(c3)", "sum(c3)", "count(DISTINCT c3)", "coalesce(count_if(c3 IS NULL), 0)"])
    for query in ("SELECT g, count_if(b) AS a, coalesce(countif(c3 > 3), 0) AS b, count_if(b) FILTER (WHERE c3 < 100 OR g = 3) AS c, count_if(DISTINCT b) AS d FROM t GROUP BY g ORDER BY g",
                  "SELECT g FROM t GROUP BY g HAVING count_if(b) > 0 ORDER BY bit_or(c3) NULLS LAST, g",
                  "SELECT g, (SELECT count_if(o.b) FROM t o WHERE o.g = t.g) AS n FROM t WHERE g < 3 ORDER BY g",
                  "SELECT g, (SELECT bit_or(o.c3) FROM t o WHERE o.g = t.g + 1) AS n FROM t ORDER BY g, n",
                  "SELECT count_if('true') AS a, countif('false') AS b, count_if(b) FILTER (WHERE 'true') AS c FROM t"):
        file.query(query)


def exact_quantiles(file):
    """Every digit of a fraction counts, and so does every digit of a decimal between two others. DuckDB computes with doubles."""
    top = 10**38 - 1
    for name, kind, scale, values in (("large", "DECIMAL(38, 0)", 0, [-top, 7 - 3 * 10**37, -5, 11, 10**30 + 1, top]), ("small", "DECIMAL(25, 2)", 2, [-5, 1, 2, 3, 4, 5, 6, 7, 8, 20, 150]), ("two", "DECIMAL(38, 0)", 0, [-top, top])):
        shown = [str(Decimal(value).scaleb(-scale, Context(prec=38))) for value in values]
        file.table(name, {"m": kind}, [(value,) for value in file.random.sample(shown, len(shown))])
        for fraction in ("0", "0.1", "0.25", "0.5", "0.3", "0.9", "0.99", "1", "0.123456789012345678", "0.5000000000000000001", "0.99999999999999999999999999999999999999", "0.00000000000000000000000000000000000001",
                         "0.33333333333333333333333333333333333333", "0.7071067811865475244008443621048490392"):
            def between(ordered):
                place = Fraction(fraction) * (len(ordered) - 1)
                low = math.floor(place)
                return str(Decimal(math.trunc(ordered[low] + (place - low) * (ordered[min(low + 1, len(ordered) - 1)] - ordered[low]))).scaleb(-scale, Context(prec=38)))
            file.query(f"SELECT quantile_cont(m, {fraction}) AS c, quantile_disc(m, {fraction}) AS d, percentile_cont({fraction}) WITHIN GROUP (ORDER BY m DESC) AS r FROM {name}",
                       [f"{column} {ARROW.get(kind, f'decimal128({kind[8:-1]})')}" for column in "cdr"], [(between(values), shown[max(math.ceil(Fraction(fraction) * len(values)) - 1, 0)], between(values[::-1]))])


def quantiles(file):
    small(file)
    # Ask out of order. Even groups need two neighbors at the median, and
    # the two directions of interpolation can ask for the same neighbors.
    file.table("samples", {"g": "INTEGER", "x": "INTEGER"},
               [(n, file.random.randrange(-50, 51)) for n in (23, 32, 65) for _ in range(n)])
    file.query("""SELECT g, quantile_cont(x, 0.875) AS high, quantile_disc(x, 0.5) AS middle, quantile_cont(x, 0.25) AS low,
      percentile_cont(0.75) WITHIN GROUP (ORDER BY x DESC) AS rev, median(x) AS m,
      quantile_disc(DISTINCT x, 0.25) AS d, median(DISTINCT x) AS dm
    FROM samples GROUP BY g ORDER BY g""")
    fractions = ("0", "0.1", "0.25", "0.5", "0.75", "0.9", "1", "-0.25", "-1", "CAST(0.3 AS DOUBLE)")
    for column in ("k", "v", "u", "x", "y", "z", "d", "w"):
        # The two add up the parts of a value between two others in another order, so the last digit can differ.
        close = "{}" if column in "dw" else "{}::REAL" if column == "u" else "round({}, 8)"
        ask(file, [close.format(f"median({column})"), f"median(DISTINCT {column})", *(f"{call}({column}, {p})" for call in ("quantile_disc", "quantile") for p in fractions),
                   *(close.format(f"quantile_cont({column}, {p})") for p in fractions)])
    # Texts and booleans have nothing in the middle of two values.
    ask(file, [f"{call}" for column in ("s", "b") for call in (f"median({column})", f"quantile_disc({column}, 0.75)", f"quantile_disc({column}, 0)")])
    ask(file, ["round(percentile_cont(0.3) WITHIN GROUP (ORDER BY v), 8)", "round(percentile_cont(0.3) WITHIN GROUP (ORDER BY v DESC), 8)", "percentile_disc(0.3) WITHIN GROUP (ORDER BY s)",
               "percentile_disc(0) WITHIN GROUP (ORDER BY v DESC)", "percentile_disc(1) WITHIN GROUP (ORDER BY v DESC)", "percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FILTER (WHERE v > 1)"])
    # Several operands are sorted apart, and the other aggregates see every row once.
    ask(file, ["count(*)", "median(v)", "sum(k)", "median(x)", "avg(v)", "quantile_disc(DISTINCT k, 0.5)", "median(v) FILTER (WHERE id % 2 = 0)", "max(v) - median(v)", "count(DISTINCT s)", "median(v + 1)", "median(v) + 1"])
    for query in ("SELECT g FROM t GROUP BY g HAVING median(v) > 3 ORDER BY median(v), g",
                  "SELECT g, b, median(v) AS m FROM t GROUP BY ROLLUP (g, b) ORDER BY g, b, m",
                  "SELECT id, (SELECT median(o.v) FROM t o WHERE o.g = t.g) AS m FROM t ORDER BY id",
                  "SELECT id FROM t WHERE v > (SELECT median(v) FROM t) ORDER BY id",
                  "SELECT median(m) AS mm FROM (SELECT g, median(v) AS m FROM t GROUP BY g) q",
                  "SELECT id % 2 AS odd, median(v) AS m FROM t GROUP BY id % 2 ORDER BY odd",
                  "SELECT g, median(v) AS m, row_number() OVER (ORDER BY median(v), g) AS r FROM t GROUP BY g ORDER BY g",
                  "SELECT t.g, median(o.v) AS m FROM t JOIN t o ON t.id = o.id GROUP BY t.g ORDER BY t.g"):
        file.query(query)


FILES = {"extremes": extremes, "constants": constants, "unread": unread, "computed": computed, "spread": spread, "collected": collected, "pairs": pairs, "bits": bits, "quantiles": quantiles, "exact_quantiles": exact_quantiles}
