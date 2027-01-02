"""Times against exact arithmetic: beside constants that their unit cannot hold, and in buckets."""
import functools
import itertools
import math

import pyarrow as pa

TICKS = [-2, -1, 0, 1, 2, None]
UNITS = {"s": 1, "ms": 10**3, "us": 10**6, "ns": 10**9}
# Half a tick after the start of 1970 and half a tick before it. For nanoseconds, dates that they do not reach.
HALVES = {
    "s": ("TIMESTAMP '1970-01-01 00:00:00.5'", "TIMESTAMP '1969-12-31 23:59:59.5'"), "ms": ("TIMESTAMP '1970-01-01 00:00:00.0005'", "TIMESTAMP '1969-12-31 23:59:59.9995'"),
    "us": ("TIMESTAMP_NS '1970-01-01 00:00:00.0000005'", "TIMESTAMP_NS '1969-12-31 23:59:59.9999995'")}
FAR = [("TIMESTAMP '9999-12-31'", "TIMESTAMP '1500-01-01'"), ("DATE '9999-12-31'", "DATE '1500-01-01'"), ("CAST('9999-12-31' AS TIMESTAMP_S)", "CAST('1500-01-01' AS TIMESTAMP_S)")]


def both(a, b):
    """AND of SQL."""
    return False if a is False or b is False else None if a is None or b is None else True


def beside(a, b):
    """Conditions with two constants, and what they are for a time `t`. A constant is its text and its number, which is None for a NULL."""
    (x, low), (y, high) = a, b
    less = lambda p, q: None if p is None or q is None else p <= q  # noqa: E731
    between = lambda t: both(less(low, t), less(t, high))  # noqa: E731
    opposite = lambda value: None if value is None else not value  # noqa: E731
    in_both = lambda t: None if t is None or None in (low, high) and t not in (low, high) else t in (low, high)  # noqa: E731
    yield from ((f"t < {x}", lambda t: t < low), (f"t <= {x}", lambda t: t <= low), (f"{x} > t", lambda t: low > t), (f"{x} >= t", lambda t: low >= t), (f"NOT t > {x}", lambda t: not t > low),
                (f"t > {x}", lambda t: t > low), (f"t >= {x}", lambda t: t >= low), (f"{x} < t", lambda t: low < t), (f"{x} <= t", lambda t: low <= t), (f"NOT t <= {x}", lambda t: not t <= low),
                (f"t = {x}", lambda t: t == low), (f"NOT t <> {x}", lambda t: t == low), (f"t <> {x}", lambda t: t != low), (f"NOT t = {x}", lambda t: t != low)) if low is not None else ()
    yield from ((f"t BETWEEN {x} AND {y}", between), (f"t NOT BETWEEN {x} AND {y}", lambda t: opposite(between(t))), (f"t IN ({x}, {y})", in_both), (f"t NOT IN ({x}, {y})", lambda t: opposite(in_both(t))))
    if None not in (low, high):
        yield f"t BETWEEN SYMMETRIC {x} AND {y}", lambda t: None if t is None else min(low, high) <= t <= max(low, high)
    else:  # Either end can be the lower one, so every time could be in the range.
        yield f"t BETWEEN SYMMETRIC {x} AND {y}", lambda t: None


def constants(unit, pairs, file):
    file.arrow("t", pa.table({"i": pa.array(TICKS, pa.int64()), "t": pa.array(TICKS, pa.timestamp(unit))}))
    for late, early in pairs:
        numbers = (0.5, -0.5) if unit in HALVES else (math.inf, -math.inf)
        known = [(late, numbers[0]), (early, numbers[1]), ("TIMESTAMP '1970-01-01'", 0), ("NULL", None)]
        for a, b in itertools.product(known, repeat=2):
            conditions = list(beside(a, b))
            columns = {f"x{k}": pa.array([None if t is None and "IN (" not in sql and "BETWEEN" not in sql else f(t) for t in TICKS], pa.bool_()) for k, (sql, f) in enumerate(conditions)}
            file.table_of("SELECT i, " + ", ".join(f"{sql} AS x{k}" for k, (sql, _) in enumerate(conditions)) + " FROM t ORDER BY nr", pa.table({"i": pa.array(TICKS, pa.int64()), **columns}))
            # In a filter, a condition that has only one constant can drop out of the plan.
            for k, (sql, _) in enumerate(conditions):
                file.table_of(f"SELECT i FROM t WHERE {sql} ORDER BY nr", pa.table({"i": pa.array([t for t, true in zip(TICKS, columns[f"x{k}"].to_pylist()) if true], pa.int64())}))


DAY, MONDAY = 86_400 * 10**9, 10_959  # A day in nanoseconds, and 3 January 2000, where buckets begin, in days since 1970.
WIDTHS = {"7 microseconds": 7_000, "250 milliseconds": 250 * 10**6, "1500 milliseconds": 1500 * 10**6, "1 second": 10**9, "7 seconds": 7 * 10**9, "15 minutes": 900 * 10**9, "1 hour": 3600 * 10**9,
          "7 hours": 25_200 * 10**9, "36 hours": 129_600 * 10**9, "1 day": DAY, "5 days": 5 * DAY, "1 week": 7 * DAY, "107000 days": 107_000 * DAY, "200000 days": 200_000 * DAY}


def buckets(kind, file):
    """time_bucket, and date_trunc for the widths that have a name. A bucket that a unit cannot hold comes in microseconds."""
    size = DAY if kind == pa.date32() else 10**9 // UNITS[kind.unit]
    reach = min(2**63 // size, 10**7 * DAY // size)  # Not the ends of the type, where a bucket can begin before its first value.
    reach = reach // 2 if str(kind) == "timestamp[ns]" else min(reach, 700_000 * DAY // size)
    values = [None, 0, -1, 1, MONDAY * DAY // size, MONDAY * DAY // size - 1, *(file.random.randint(-reach, reach) for _ in range(300)), *(file.random.randint(-20_000 * DAY // size, 20_000 * DAY // size) for _ in range(300))]
    file.arrow("t", pa.table({"v": pa.array(values, pa.int32() if kind == pa.date32() else pa.int64()).cast(kind)}))
    calls = [(f"time_bucket(INTERVAL '{width}', v)", ticks) for width, ticks in WIDTHS.items()]
    calls += [(f"date_trunc('{unit}', v)", ticks) for unit, ticks in (("week", 7 * DAY), ("day", DAY), ("hour", DAY // 24), ("minute", DAY // 1440), ("second", DAY // 86_400)) if kind != pa.date32()]
    for call, width in calls:
        finer = kind != pa.date32() and width % size != 0
        def start(value):
            exact = value * size - (value * size - MONDAY * DAY) % width
            return exact // 1000 if finer else exact // size
        if any(value is not None and kind == pa.timestamp("ns") and not -(2**63) <= start(value) for value in values):
            continue
        result = pa.timestamp("us") if finer else kind
        answers = pa.array([None if value is None else start(value) for value in values], pa.int32() if kind == pa.date32() else pa.int64()).cast(result)
        for where, rows in (("", range(len(values))), (" WHERE nr % 5 = 1", range(1, len(values), 5))):
            file.table_of(f"SELECT nr, {call} AS b FROM t{where} ORDER BY nr", pa.table({"nr": pa.array(rows, pa.int64()), "b": answers.take(pa.array(rows, pa.int64()))}))


FILES = {f"halves_of_{unit}": functools.partial(constants, unit, [pair]) for unit, pair in HALVES.items()} | {"far_dates": functools.partial(constants, "ns", FAR)} | {
    f"buckets_of_{name}": functools.partial(buckets, kind) for name, kind in {"dates": pa.date32(), **{unit: pa.timestamp(unit) for unit in UNITS}}.items()}
