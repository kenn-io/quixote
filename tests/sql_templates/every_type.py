"""Each type as a key and as a value: in groups, orders with a limit, windows, joins, set operations and choices. orders.py has whole
sorts, and aggregates.py more functions."""
import datetime as dt
from decimal import Context, Decimal
import functools
import math
import struct

import pyarrow as pa

ROWS = 300  # The engine evaluates 256 at once.
ORDERS = ["ASC NULLS LAST", "ASC NULLS FIRST", "DESC NULLS LAST", "DESC NULLS FIRST"]
JOINS = ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "SEMI JOIN", "ANTI JOIN"]


def whole(bits, signed):
    low, high = (-(2 ** (bits - 1)), 2 ** (bits - 1) - 1) if signed else (0, 2**bits - 1)
    return (lambda random: random.choice([low, low + 1, high - 1, high, high // 2 + 1])), (lambda random: random.randint(low, high)), (lambda random: random.randint(-100 if signed else 0, 100))


def number(digits, scale):
    top = 10**digits - 1
    exact = lambda value: Decimal(value).scaleb(-scale, Context(prec=38))  # noqa: E731
    return (lambda random: exact(random.choice([-top, -1, 0, 1, top]))), (lambda random: exact(random.randint(-top, top))), (lambda random: exact(random.randint(-999, 999)))


def floating(form, least):
    single = lambda value: struct.unpack(form, struct.pack(form, value))[0]  # noqa: E731
    return (lambda random: random.choice([math.nan, math.inf, -math.inf, 0.0, least, -least])), (lambda random: single(random.uniform(-1e30, 1e30))), (lambda random: random.randint(-400, 400) / 4)


def moment(unit, span):
    ticks = lambda value: pa.scalar(value, pa.int64()).cast(unit)  # noqa: E731
    return (lambda random: ticks(random.choice([-span, -1, 0, 1, span]))), (lambda random: ticks(random.randint(-span, span))), None


# Of each type a few values, among them the ends of the type, then any value, and for numbers small ones, whose sums fit.
KINDS = {
    **{f"{'' if signed else 'u'}int{bits}": (pa.type_for_alias(f"{'' if signed else 'u'}int{bits}"), *whole(bits, signed)) for bits in (8, 16, 32, 64) for signed in (True, False)},
    "float": (pa.float32(), *floating("f", 2.0**-149)), "double": (pa.float64(), *floating("d", 5e-324)),
    "decimal9": (pa.decimal128(9, 2), *number(9, 2)), "decimal18": (pa.decimal128(18, 3), *number(18, 3)), "decimal38": (pa.decimal128(38, 4), *number(38, 4)),
    "boolean": (pa.bool_(), lambda random: random.random() < 0.5, lambda random: random.random() < 0.5, None),
    "date": (pa.date32(), lambda random: dt.date(1970, 1, 1) + dt.timedelta(random.choice([-25508, -1, 0, 1, 11016])), lambda random: dt.date(1970, 1, 1) + dt.timedelta(random.randint(-99999, 99999)), None),
    **{f"timestamp_{unit}": (pa.timestamp(unit), *moment(pa.timestamp(unit), 2**32 if unit == "s" else 2**48)) for unit in ("s", "ms", "us", "ns")},
    "timestamptz": (pa.timestamp("us", "UTC"), *moment(pa.timestamp("us", "UTC"), 2**48)),
    "time": (pa.time64("us"), lambda random: pa.scalar(random.choice([0, 1, 86_399_999_999]), pa.time64("us")), lambda random: pa.scalar(random.randrange(86_400_000_000), pa.time64("us")), None),
    "varchar": (pa.string(), lambda random: random.choice(["", "a", "é", "a text of more than twelve bytes", "a text of more than twelve letters"]), lambda random: "".join(random.choice("abé日") for _ in range(random.randrange(20))), None),
    "blob": (pa.binary(), lambda random: random.choice([b"", b"\0", b"\x80", b"\xff\0", b"more than twelve bytes"]), lambda random: random.randbytes(random.randrange(20)), None)}


def uses(name, file):
    kind, few, any_one, small = KINDS[name]
    column = lambda make: pa.array([None if file.random.random() < 0.1 else make(file.random) for _ in range(ROWS)], kind)  # noqa: E731
    file.arrow("t", pa.table({"x": column(few), "y": column(any_one)} | ({"n": column(small)} if small else {})))
    # The same rows ten times, in more than one batch, and a few of them to join with.
    file.statement(f"CREATE TABLE more AS SELECT nr + {ROWS} * i AS nr, x, y FROM t, range(10) AS r(i)")
    file.statement("CREATE TABLE few AS SELECT nr, CASE WHEN nr % 5 < 4 THEN x END AS x, y FROM t WHERE nr % 23 = 4")
    for rows in ("t", "more", "t WHERE nr % 7 <> 2"):
        file.query(f"SELECT x, count(*) AS n, count(x) AS present, min(y) AS least, max(y) AS most, count(DISTINCT y) AS others FROM {rows} GROUP BY x ORDER BY x")
        file.query(f"SELECT DISTINCT x FROM {rows}")
        file.query(f"SELECT count(DISTINCT x) AS n, min(x) AS least, max(x) AS most FROM {rows}")
    # Equal rows come in the order of their numbers.
    for order in ORDERS:
        for value in "xy":
            file.query(f"SELECT nr, {value} FROM more ORDER BY {value} {order}, nr LIMIT 7 OFFSET 2")
            file.query(f"SELECT {value} FROM more WHERE nr % 7 <> 2 ORDER BY {value} {order} LIMIT 40")
    # A limit of more than 2,048 rows sorts all of them, and has another way for keys with few values. Which of equal rows it takes does not show.
    for limit in (2100, 3001, "2100 OFFSET 300"):
        file.query(f"SELECT x, fifth, count(*) AS n FROM (SELECT x, nr % 5 AS fifth FROM more ORDER BY x DESC, fifth LIMIT {limit}) AS q GROUP BY x, fifth ORDER BY x, fifth")
        file.query(f"SELECT count(*) AS n, min(nr) AS first, sum(nr)::BIGINT AS s FROM (SELECT nr FROM more ORDER BY y, nr LIMIT {limit}) AS q")
    calls = ["lag(y) OVER w", "lead(y, 2) OVER w", "first_value(y) OVER w", "last_value(y) OVER w", "min(y) OVER w", "max(y) OVER w", "count(y) OVER w", "row_number() OVER w"]
    file.query(f"SELECT nr, {', '.join(f'{call} AS w{k}' for k, call in enumerate(calls))} FROM t WINDOW w AS (PARTITION BY x ORDER BY nr) ORDER BY nr")
    file.query("SELECT nr, rank() OVER w AS r, dense_rank() OVER w AS d, count(*) OVER w AS n FROM t WINDOW w AS (PARTITION BY nr % 2 ORDER BY x) ORDER BY nr")
    if small:
        result = "::BIGINT" if "int" in name else ""  # Which type a sum has is in aggregates.py.
        file.query(f"SELECT nr, sum(n) OVER w{result} AS s, round(avg(n) OVER w, 9) AS a, sum(n) OVER (PARTITION BY x){result} AS whole FROM t WINDOW w AS (PARTITION BY x ORDER BY nr) ORDER BY nr")
        file.query(f"SELECT x, sum(n){result} AS s, round(avg(n), 9) AS a FROM t GROUP BY x ORDER BY x")  # DuckDB rounds the average of decimals twice.
    for join in JOINS:
        one = join in ("SEMI JOIN", "ANTI JOIN")
        for on in ("t.x = s.x", "t.x = s.x AND t.y = s.y", "t.x = s.x AND t.y > s.y"):
            file.query(f"SELECT t.nr, t.y{'' if one else ', s.nr AS other, s.x, s.y AS theirs'} FROM t {join} few s ON {on} ORDER BY ALL")
    file.query("SELECT t.nr, s.nr AS other FROM t JOIN few s ON t.x IS NOT DISTINCT FROM s.x ORDER BY ALL")
    for operation in ("UNION", "UNION ALL", "EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"):
        file.query(f"SELECT x FROM t {operation} SELECT x FROM few")
        file.query(f"SELECT x, y FROM t {operation} SELECT x, y FROM few")
    file.compare("t", ["coalesce(x, y)", "CASE WHEN nr % 2 = 0 THEN x ELSE y END", "nullif(x, y)", "greatest(x, y)", "least(x, y)", "x = y", "x < y", "x >= y", "x IS DISTINCT FROM y", "x IN (y, (SELECT max(x) FROM t))",
                       "y BETWEEN x AND (SELECT max(y) FROM t)"])


def zeros(file):
    """0.0 and -0.0 are one key, as all NaNs are, and a group shows 0.0."""
    for kind in ("REAL", "DOUBLE"):
        table = kind.lower()
        file.statement(f"CREATE TABLE z_{table} AS SELECT v::{kind} AS v FROM (VALUES ('nan'), ('-0.0'), ('inf'), (NULL), ('-nan'), ('0.0'), ('-inf')) AS s(v)")
        file.query(f"SELECT v, count(*) AS n FROM z_{table} GROUP BY v ORDER BY v", [f"v {'float32' if kind == 'REAL' else 'float64'}", "n int64"], [(-math.inf, 1), (0.0, 2), (math.inf, 1), (math.nan, 2), (None, 1)])
        file.query(f"SELECT count(*) AS n FROM z_{table} a JOIN z_{table} b USING (v)", ["n int64"], [(10,)])


def logic(file):
    """AND, OR and NOT with NULLs, and filters that decide a condition part by part: a part only sees the rows that those before it leave open."""
    file.statement("CREATE TABLE truth AS SELECT i AS nr, CASE i // 3 % 3 WHEN 0 THEN false WHEN 1 THEN true END AS a, CASE i % 3 WHEN 0 THEN false WHEN 1 THEN true END AS b FROM range(600) AS r(i)")
    both = ["a AND b", "a OR b", "NOT a", "a IS NULL", "b IS NOT NULL", "false AND a", "true OR a", "true AND a", "false OR b", "NULL AND a", "NULL OR a", "NOT (a AND b)", "NOT a OR NOT b", "a = b", "a < b", "(a OR b) IS NULL", "(a AND NOT b) OR (b AND NOT a)"]
    file.query(f"SELECT DISTINCT a, b, {', '.join(f'{one} AS x{k}' for k, one in enumerate(both))} FROM truth WHERE nr % 7 <> 2")
    for one in both:
        file.query(f"SELECT {one} AS x, count(*) AS n, min(nr) AS first FROM truth GROUP BY x ORDER BY x")
        file.query(f"SELECT count(*) AS n, sum(nr)::BIGINT AS s FROM truth WHERE {one}")

    maybe = lambda make: [None if file.random.random() < 0.1 else make() for _ in range(3000)]  # noqa: E731
    below = file.random.randrange
    exact = lambda value, scale: Decimal(value).scaleb(-scale, Context(prec=38))  # noqa: E731
    file.arrow("t", pa.table({
        "i": pa.array(maybe(lambda: below(50)), pa.int64()), "j": pa.array([below(50) for _ in range(3000)], pa.int64()), "small": pa.array([below(100) for _ in range(3000)], pa.int32()),
        "d": pa.array(maybe(lambda: exact(below(5000), 2)), pa.decimal128(15, 2)), "w": pa.array(maybe(lambda: exact(below(-50, 50) * 10**25, 0)), pa.decimal128(38, 0)),
        "day": pa.array(maybe(lambda: dt.date(1995, 1, 1) + dt.timedelta(below(400)))), "s": pa.array(maybe(lambda: file.random.choice(["a", "b", "c", "dd"]))), "b": pa.array(maybe(lambda: file.random.random() < 0.3))}))
    parts = ["i <= 11", "i >= 40", "i = 5", "d BETWEEN 1 AND 11", "d > 25", f"w < -{10**26}", f"w > {10**26}", "i < j", "i = j", "b", "NOT b", "i + 1 > 45", "small > 90", "day < DATE '1995-07-20'", "s = 'b'", "s <> 'a'", "s IN ('a', 'dd')", "s IS NULL", "i % 3 = 1"]
    for form in ("{} OR {}", "{} OR {} OR {}", "({} OR {}) AND ({} OR {})", "({} AND {}) OR ({} AND {})", "NOT ({} OR {})", "({} OR {} AND {}) OR {}"):
        for _ in range(14):
            condition = form.format(*file.random.sample(parts, form.count("{}")))
            for rows in ("", "nr % 3 <> 0 AND "):
                file.query(f"SELECT count(*) AS n, sum(nr)::BIGINT AS s FROM t WHERE {rows}({condition})")
            file.query(f"SELECT {condition} AS x, count(*) AS n FROM t GROUP BY x ORDER BY x")


FILES = {name: functools.partial(uses, name) for name in KINDS} | {"zeros": zeros, "logic": logic}
