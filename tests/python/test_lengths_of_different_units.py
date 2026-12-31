# SPDX-License-Identifier: MIT
"""Two lengths of time are compared by how long they are, whatever their units are: everywhere, exactly, and also if one of them does
not fit into the unit of the other. The answers come from whole numbers of nanoseconds in Python."""
import itertools
import re

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

NANOS = {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}
SECOND = 10**9
# In nanoseconds. Each unit has those that it can say.
SMALL = [0, 1, -1, 1000, 10**6, -(10**6), SECOND // 2, SECOND, -SECOND, 3 * SECOND // 2, -3 * SECOND // 2, SECOND + 1, 2 * SECOND, 86400 * SECOND]
# The ends of each unit, and what lies between them.
LARGE = [sign * number * nanos for nanos in NANOS.values() for number in (2**63 - 1, 10**13) for sign in (1, -1)]
PAIRS = list(itertools.product(NANOS, NANOS))


def values(unit, large=True):
    ticks = [length // NANOS[unit] for length in SMALL + (LARGE if large else []) if length % NANOS[unit] == 0]
    return [tick * NANOS[unit] for tick in dict.fromkeys(ticks) if -(2**63) <= tick < 2**63]


def column(lengths, unit):
    return pa.array([None if length is None else length // NANOS[unit] for length in lengths], pa.duration(unit))


def constant(length, unit):
    """A constant of this unit. An INTERVAL is one of microseconds."""
    if length is None:
        return "NULL"
    ticks = length // NANOS[unit]
    if unit == "us":
        return f"INTERVAL '{ticks} microseconds'"
    kind = {"s": "TIMESTAMP_S", "ms": "TIMESTAMP_MS", "ns": "TIMESTAMP_NS"}[unit]
    seconds, rest = divmod(length, SECOND)
    day, clock = divmod(seconds, 86400)
    end = f"{'1970-01-01' if day == 0 else '1969-12-31' if day == -1 else '1970-01-02'} {clock // 3600:02}:{clock // 60 % 60:02}:{clock % 60:02}.{rest:09}"
    return f"({kind} '{end}' - {kind} '1970-01-01 00:00:00')"


def quoted(length):
    """The text of a length, which has no unit of its own."""
    if length is None:
        return "NULL"
    seconds, rest = divmod(abs(length), SECOND)
    return f"'{'-' if length < 0 else ''}{seconds}{f'.{rest:09}'.rstrip('0').rstrip('.')} seconds'"


def nanos(array):
    """The numbers of a column, and lengths as nanoseconds."""
    array = array.combine_chunks() if isinstance(array, pa.ChunkedArray) else array
    if pa.types.is_duration(array.type):
        return [None if tick is None else tick * NANOS[array.type.unit] for tick in array.cast(pa.int64()).to_pylist()]
    return array.to_pylist()


# The logic of SQL: None is unknown.
def compare(operator, x, y):
    if x is None or y is None:
        return None
    return {"=": x == y, "<>": x != y, "<": x < y, "<=": x <= y, ">": x > y, ">=": x >= y}[operator]


def negate(x):
    return None if x is None else not x


def both(x, y):
    return False if x is False or y is False else None if x is None or y is None else True


def either(*terms):
    return True if any(term is True for term in terms) else None if any(term is None for term in terms) else False


def every(*terms):
    return negate(either(*map(negate, terms)))


def between(x, low, high):
    return both(compare(">=", x, low), compare("<=", x, high))


def symmetric(x, a, b):
    return either(between(x, a, b), between(x, b, a))


def distinct(x, y):
    return x != y


OPERATORS = ["=", "<>", "<", "<=", ">", ">="]
TURNED = {"=": "=", "<>": "<>", "<": ">", "<=": ">=", ">": "<", ">=": "<="}
# x has one unit, and y and z have the other one.
SCALARS = {
    **{f"x {o} y": lambda x, y, z, o=o: compare(o, x, y) for o in OPERATORS}, **{f"y {o} x": lambda x, y, z, o=o: compare(o, y, x) for o in OPERATORS},
    "x BETWEEN y AND z": between, "x NOT BETWEEN y AND z": lambda x, y, z: negate(between(x, y, z)), "y BETWEEN x AND z": lambda x, y, z: between(y, x, z), "y BETWEEN z AND x": lambda x, y, z: between(y, z, x),
    "x BETWEEN SYMMETRIC y AND z": symmetric, "y BETWEEN SYMMETRIC x AND z": lambda x, y, z: symmetric(y, x, z), "x BETWEEN x AND y": lambda x, y, z: between(x, x, y),
    "x IN (y, z)": lambda x, y, z: either(compare("=", x, y), compare("=", x, z)), "x NOT IN (y, z)": lambda x, y, z: negate(either(compare("=", x, y), compare("=", x, z))),
    "y IN (x, z)": lambda x, y, z: either(compare("=", y, x), compare("=", y, z)), "(x, 1) IN ((y, 1), (z, 2))": lambda x, y, z: either(compare("=", x, y), both(compare("=", x, z), False)),
    "(x, y) = (y, x)": lambda x, y, z: compare("=", x, y), "x IS DISTINCT FROM y": lambda x, y, z: distinct(x, y), "y IS NOT DISTINCT FROM x": lambda x, y, z: not distinct(x, y),
    "CASE x WHEN y THEN 1 WHEN z THEN 2 ELSE 3 END": lambda x, y, z: 1 if compare("=", x, y) else 2 if compare("=", x, z) else 3,
    "CASE y WHEN x THEN 1 ELSE 3 END": lambda x, y, z: 1 if compare("=", x, y) else 3, "nullif(x, y)": lambda x, y, z: None if compare("=", x, y) else x,
    **{f"x {o} ANY([y, z])": lambda x, y, z, o=o: either(compare(o, x, y), compare(o, x, z)) for o in OPERATORS}, **{f"x {o} ALL([y, z])": lambda x, y, z, o=o: every(compare(o, x, y), compare(o, x, z)) for o in OPERATORS},
    "list_position([y, z], x)": lambda x, y, z: 1 if x == y and x is not None else 2 if x == z and x is not None else None if x is not None else "skip",
    "list_contains([y, z], x)": lambda x, y, z: "skip" if x is None else x in (y, z),
}
# These give one of the values, which has the finer unit.
CHOICES = {
    "greatest(x, y)": lambda x, y, z: max((v for v in (x, y) if v is not None), default=None), "least(x, y, z)": lambda x, y, z: min((v for v in (x, y, z) if v is not None), default=None),
    "coalesce(x, y)": lambda x, y, z: y if x is None else x, "CASE WHEN x < y THEN x ELSE y END": lambda x, y, z: x if compare("<", x, y) else y, "x + y": lambda x, y, z: None if x is None or y is None else x + y,
    "x - y": lambda x, y, z: None if x is None or y is None else x - y,
}


@pytest.fixture(scope="module")
def session():
    with qe.Session(qe.Runtime(cpu_threads=2)) as session:
        yield session


def rows_of(a, b, large=True):
    """Each value of one unit beside each of the other, and one more of that."""
    left, right = [*values(a, large), None], [*values(b, large), None]
    return [(x, y, right[(i * 7 + j * 3) % len(right)]) for i, x in enumerate(left) for j, y in enumerate(right)]


def check(got, expected, rows, what):
    wrong = [(row, g, e) for row, g, e in zip(rows, got, expected, strict=True) if e != "skip" and g != e]
    assert not wrong, (what, len(wrong), wrong[:3])


@pytest.mark.parametrize(("a", "b"), PAIRS)
def test_columns(session, a, b):
    for operations, large in ((SCALARS, True), (CHOICES, False)):
        rows = rows_of(a, b, large)
        x, y, z = (column(part, unit) for part, unit in zip(zip(*rows), (a, b, b)))
        session.register("t", pa.table({"n": range(len(rows)), "x": x, "y": y, "z": z}))
        for text, model in operations.items():
            result = pa.table(session.sql(f"SELECT n, {text} AS v FROM t ORDER BY n").collect())
            check(nanos(result["v"]), [model(*row) for row in rows], rows, (text, a, b))
            if result["v"].type == pa.bool_():
                kept = pa.table(session.sql(f"SELECT n FROM t WHERE {text} ORDER BY n").collect())["n"].to_pylist()
                assert kept == [n for n, row in enumerate(rows) if model(*row) is True], (text, a, b)


@pytest.mark.parametrize(("a", "b"), PAIRS)
def test_constants(session, tmp_path, a, b):
    """The same with constants of the other unit, over a table and over a file whose row groups the statistics can leave out."""
    left = sorted(values(a)) + [None]
    table = pa.table({"n": range(len(left)), "x": column(left, a)})
    pq.write_table(table, tmp_path / "t.parquet", row_group_size=3)
    session.register("t", table)
    session.execute(f"CREATE OR REPLACE VIEW f AS SELECT * FROM '{tmp_path}/t.parquet'")
    right = [*values(b, False), None]
    for number, y in enumerate(right):
        z = right[(number * 5 + 2) % len(right)]
        written = {text: "".join({"y": constant(y, b), "z": constant(z, b)}.get(part, part) for part in re.split(r"\b([yz])\b", text)) for text in SCALARS}
        if y is None or z is None:
            written = {text: sql for text, sql in written.items() if "list_" not in text and "NULL = NULL" not in sql}
        result = pa.table(session.sql(f"SELECT {', '.join(f'{sql} AS v{i}' for i, sql in enumerate(written.values()))} FROM t ORDER BY n").collect())
        for i, text in enumerate(written):
            check(nanos(result[f"v{i}"]), [SCALARS[text](x, y, z) for x in left], left, (text, a, b, y, z))
        for text, sql in written.items():
            if result[f"v{list(written).index(text)}"].type != pa.bool_():
                continue
            for source in ("f", "t"):
                kept = pa.table(session.sql(f"SELECT n FROM {source} WHERE {sql} ORDER BY n").collect())["n"].to_pylist()
                assert kept == [n for n, x in enumerate(left) if SCALARS[text](x, y, z) is True], (text, source, a, b, y, z)


@pytest.mark.parametrize(("a", "b"), PAIRS)
def test_quoted_constants(session, a, b):
    """A text beside a length is one too, and keeps the digits that the unit of the other does not have."""
    left = [*values(a), None]
    session.register("t", pa.table({"n": range(len(left)), "x": column(left, a)}))
    right = [*values(b), None]
    for number, y in enumerate(right):
        z = right[(number * 5 + 2) % len(right)]
        for other in (constant, lambda length, _: quoted(length)):
            # Texts that are alone in a list, or beside each other, are only texts.
            alone = other is not constant and z is not None
            if other is constant and z is not None and z not in values(b, False):
                continue
            fill = lambda text: "".join({"y": quoted(y), "z": other(z, b)}.get(part, part) for part in re.split(r"\b([yz])\b", text))  # noqa: B023, E731
            written = {text: fill(text) for text in SCALARS if not (("[" in text and (alone or None in (y, z))) or (None in (y, z) and "(x, y)" in text))}
            result = pa.table(session.sql(f"SELECT {', '.join(f'{sql} AS v{i}' for i, sql in enumerate(written.values()))} FROM t ORDER BY n").collect())
            for i, text in enumerate(written):
                check(nanos(result[f"v{i}"]), [SCALARS[text](x, y, z) for x in left], left, (text, a, b, y, z))
            for text in ("x < y", "x BETWEEN y AND z", "x IN (y, z)"):
                kept = pa.table(session.sql(f"SELECT n FROM t WHERE {fill(text)} ORDER BY n").collect())["n"].to_pylist()
                assert kept == [n for n, x in enumerate(left) if SCALARS[text](x, y, z) is True], (text, a, b, y, z)


@pytest.mark.parametrize(("a", "b"), PAIRS)
def test_results_of_quoted_constants(session, a, b):
    """The unit of the result is as fine as the text needs it."""
    left = [*values(a, False), None]
    session.register("t", pa.table({"n": range(len(left)), "x": column(left, a)}))
    texts = {**{text.replace("z", "x"): model for text, model in CHOICES.items()}, "y - x": lambda x, y, z: None if x is None else y - x, "CASE WHEN n % 2 = 0 THEN x ELSE y END": None,
             "x % y": lambda x, y, z: None if x is None else x - y * divide(x, y), "x // y": lambda x, y, z: None if x is None else divide(x, y)}
    for y in values(b, False):
        for text, model in texts.items():
            if y == 0 and ("%" in text or "//" in text) and model:
                continue
            result = pa.table(session.sql(f"SELECT {text.replace('y', quoted(y))} AS v FROM t ORDER BY n").collect())["v"]
            check(nanos(result), [model(x, y, x) if model else (y if n % 2 else x) for n, x in enumerate(left)], left, (text, a, b, y))


@pytest.mark.parametrize(("a", "b"), PAIRS)
def test_long_lists(session, a, b):
    left, right = [*values(a), None], values(b, False)
    session.register("t", pa.table({"n": range(len(left)), "x": column(left, a)}))
    for items in (right, [*right, None]):
        text = ", ".join(constant(item, b) for item in items)
        result = pa.table(session.sql(f"SELECT x IN ({text}) AS v, x NOT IN ({text}) AS w, x = ANY([{text}]) AS u FROM t ORDER BY n").collect())
        expected = [either(*(compare("=", x, item) for item in items)) for x in left]
        for name, wanted in (("v", expected), ("w", [*map(negate, expected)]), ("u", expected)):
            check(result[name].to_pylist(), wanted, left, (name, a, b))


@pytest.mark.parametrize(("a", "b"), PAIRS)
def test_values_in_lists_and_maps(session, a, b):
    rows = rows_of(a, b)
    x, y, z = zip(*rows)
    lists = pa.array([[t // NANOS[b] if t is not None else None for t in pair] for pair in zip(y, z)], pa.list_(pa.duration(b)))
    maps = pa.array([[(t // NANOS[b], i) for i, t in enumerate(dict.fromkeys(pair)) if t is not None] for pair in zip(y, z)], pa.map_(pa.duration(b), pa.int64()))
    session.register("t", pa.table({"n": range(len(rows)), "x": column(x, a), "l": lists, "m": maps}))
    texts = {
        "x = ANY(l)": lambda x, y, z: either(compare("=", x, y), compare("=", x, z)), "x > ALL(l)": lambda x, y, z: every(compare(">", x, y), compare(">", x, z)), "x <= ANY(l)": lambda x, y, z: either(compare("<=", x, y), compare("<=", x, z)),
        "list_contains(l, x)": SCALARS["list_contains([y, z], x)"], "list_position(l, x)": SCALARS["list_position([y, z], x)"],
        "m[x]": lambda x, y, z: None if x is None or x not in (y, z) else [t for t in dict.fromkeys((y, z))].index(x),
    }
    for text, model in texts.items():
        result = pa.table(session.sql(f"SELECT {text} AS v FROM t ORDER BY n").collect())
        check(result["v"].to_pylist(), [model(*row) for row in rows], rows, (text, a, b))
    # Constants that are looked for, among them those between two ticks.
    for wanted in values(a, False):
        result = pa.table(session.sql(f"SELECT list_contains(l, {constant(wanted, a)}) AS v, m[{constant(wanted, a)}] AS w, list_position(l, {constant(wanted, a)}) AS p, {constant(wanted, a)} = ANY(l) AS o FROM t ORDER BY n").collect())
        for name, text in (("v", "list_contains(l, x)"), ("w", "m[x]"), ("p", "list_position(l, x)"), ("o", "x = ANY(l)")):
            check(result[name].to_pylist(), [texts[text](wanted, *row[1:]) for row in rows], rows, (text, a, b, wanted))


@pytest.mark.parametrize(("a", "b"), PAIRS)
def test_two_tables(session, a, b):
    left, right = [*values(a), values(a)[1], None], [*values(b), values(b)[2], None]
    session.register("l", pa.table({"i": range(len(left)), "v": column(left, a)}))
    session.register("r", pa.table({"j": range(len(right)), "v": column(right, b)}))
    get = lambda sql: sorted(map(tuple, (row.values() for row in pa.table(session.sql(sql).collect()).to_pylist())), key=str)  # noqa: E731
    pairs = lambda operator: sorted(((i, j) for i, x in enumerate(left) for j, y in enumerate(right) if compare(operator, x, y)), key=str)  # noqa: E731
    for operator in OPERATORS:
        assert get(f"SELECT i, j FROM l JOIN r ON l.v {operator} r.v") == pairs(operator), (operator, a, b)
        assert get(f"SELECT i, j FROM l, r WHERE r.v {TURNED[operator]} l.v AND i >= 0") == pairs(operator), (operator, a, b)
    equal = pairs("=")
    assert get("SELECT i, j FROM l LEFT JOIN r ON l.v = r.v") == sorted(equal + [(i, None) for i in range(len(left)) if i not in {i for i, _ in equal}], key=str)
    assert get("SELECT i, j FROM l JOIN r ON l.v IS NOT DISTINCT FROM r.v") == sorted([(i, j) for i, x in enumerate(left) for j, y in enumerate(right) if x == y], key=str)
    matched = [i for i in range(len(left)) if i in {i for i, _ in equal}]
    known = [y for y in right if y is not None]
    assert get("SELECT i FROM l WHERE v IN (SELECT v FROM r)") == get("SELECT i FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.v = l.v)") == sorted([(i,) for i in matched], key=str)
    assert get("SELECT i FROM l WHERE v NOT IN (SELECT v FROM r WHERE v IS NOT NULL)") == sorted([(i,) for i, x in enumerate(left) if x is not None and i not in matched], key=str)
    assert get("SELECT i FROM l WHERE v >= ALL (SELECT v FROM r WHERE v IS NOT NULL)") == sorted([(i,) for i, x in enumerate(left) if x is not None and x >= max(known)], key=str)
    assert get("SELECT i FROM l WHERE v < (SELECT max(v) FROM r)") == sorted([(i,) for i, x in enumerate(left) if x is not None and x < max(known)], key=str)
    assert get("SELECT i, (SELECT count(*) FROM r WHERE r.v < l.v) AS n FROM l") == sorted([(i, 0 if x is None else sum(y < x for y in known)) for i, x in enumerate(left)], key=str)


@pytest.mark.parametrize(("a", "b"), PAIRS)
def test_results_of_two_tables(session, a, b):
    """The result has the finer unit here, so that a length has to fit there."""
    left, right = [*values(a, False), None], [*values(b, False), None]
    session.register("l", pa.table({"i": range(len(left)), "v": column(left, a)}))
    session.register("r", pa.table({"j": range(len(right)), "v": column(right, b)}))
    order = lambda lengths: sorted(lengths, key=lambda v: (v is None, v or 0))  # noqa: E731
    get = lambda sql: order(nanos(pa.table(session.sql(sql).collect())["v"]))  # noqa: E731
    assert get("SELECT v FROM l UNION SELECT v FROM r") == order({*left, *right})
    assert get("SELECT v FROM l UNION ALL SELECT v FROM r") == order(left + right)
    assert get("SELECT v FROM l INTERSECT SELECT v FROM r") == order({*left} & {*right})
    assert get("SELECT v FROM l EXCEPT SELECT v FROM r") == order({*left} - {*right})
    assert get("SELECT v FROM l JOIN r USING (v)") == order(({*left} & {*right}) - {None})
    assert get("SELECT v FROM l FULL JOIN r USING (v)") == order([*(({*left} | {*right}) - {None}), None, None])


YEAR = 31556952 * SECOND
# Some are too long for nanoseconds, and some for microseconds.
FAR = [0, SECOND, -3 * SECOND // 2, 7, 100 * YEAR, 270 * YEAR, -270 * YEAR, 330 * YEAR, -370 * YEAR, 9000 * YEAR, -9000 * YEAR, 300_000 * YEAR]


def divide(x, y):
    """Toward zero, as integers are divided."""
    return abs(x) // abs(y) * (1 if (x < 0) == (y < 0) else -1)


CALCULATIONS = {
    "t - t": lambda x, y: x - y, "t + l": lambda x, y: x + y, "l + t": lambda x, y: x + y, "t - l": lambda x, y: x - y, "l + l": lambda x, y: x + y, "l - l": lambda x, y: x - y,
    "l / l": lambda x, y: x / y, "l // l": divide, "l % l": lambda x, y: x - y * divide(x, y),
}


@pytest.mark.parametrize("calculation", CALCULATIONS)
@pytest.mark.parametrize(("a", "b"), PAIRS)
def test_only_the_result_has_to_fit(session, a, b, calculation):
    """Also if one of the two has no place in the unit of the result, as 1600-01-01 has none among nanoseconds."""
    first, operator, second = calculation.split()
    kinds = {"t": pa.timestamp, "l": pa.duration}
    unit = min(a, b, key=NANOS.get)
    divides = operator in ("/", "//", "%")
    pairs = [(x, y) for x in FAR for y in FAR if x % NANOS[a] == 0 == y % NANOS[b] and abs(x // NANOS[a]) < 2**63 > abs(y // NANOS[b]) and (y or not divides)]
    results = [CALCULATIONS[calculation](x, y) for x, y in pairs]
    fits = [operator == "/" or -(2**63) <= (result if operator == "//" else result // NANOS[unit]) < 2**63 for result in results]

    def calculate(some):
        x, y = (pa.array([None if v is None else v // NANOS[u] for v in part], pa.int64()).cast(kinds[kind](u)) for part, u, kind in zip(zip(*some), (a, b), (first, second)))
        session.register("t", pa.table({"n": range(len(some)), "x": x, "y": y}))
        return pa.table(session.sql(f"SELECT x {operator} y AS v FROM t ORDER BY n").collect())["v"]

    # A row with a NULL computes nothing, also beside one of the largest.
    good = [pair for pair, fit in zip(pairs, fits) if fit] + [(None, FAR[1]), (FAR[1], None)]
    expected = [result for result, fit in zip(results, fits) if fit] + [None, None]
    got = calculate(good)
    if operator == "/":
        assert all(g == e if e is None else g == pytest.approx(e, rel=1e-15) for g, e in zip(got.to_pylist(), expected, strict=True))
    else:
        assert got.type == (pa.int64() if operator == "//" else kinds["t" if "t" in (first, second) and calculation != "t - t" else "l"](unit))
        scale = 1 if operator == "//" else NANOS[unit]
        assert [None if v is None else v * scale for v in got.cast(pa.int64()).to_pylist()] == expected
    for pair in [pair for pair, fit in zip(pairs, fits) if not fit][:3]:
        with pytest.raises(ValueError, match="does not fit into|overflow"):
            calculate([(FAR[1], FAR[1]), pair])


def test_dates_and_times_of_day(session):
    """A date is the midnight on which it begins."""
    days = [0, 1, -1, 19723, -134774, 2932896]  # the last ones are 1601-01-01 and 9999-12-31
    for unit, stamp in itertools.product(NANOS, (0, 1_700_000_000, -5_000_000_000, 9_000_000_000)):
        ticks = stamp * SECOND // NANOS[unit]
        good = [day for day in days if abs((day * 86400 - stamp) * SECOND // NANOS[unit]) < 2**63]
        session.register("t", pa.table({"d": pa.array(good, pa.int32()).cast(pa.date32()), "t": pa.array([ticks] * len(good), pa.int64()).cast(pa.timestamp(unit))}))
        result = pa.table(session.sql("SELECT d - t AS a, t - d AS b FROM t").collect())
        expected = [(day * 86400 - stamp) * SECOND for day in good]
        assert nanos(result["a"]) == expected and nanos(result["b"]) == [-length for length in expected], (unit, stamp)
    times = {"s": pa.time32("s"), "ms": pa.time32("ms"), "us": pa.time64("us"), "ns": pa.time64("ns")}
    for (a, one), (b, other) in itertools.product(times.items(), repeat=2):
        table = pa.table({"x": pa.array([0, 86399 * SECOND // NANOS[a]], one.bit_width == 32 and pa.int32() or pa.int64()).cast(one), "y": pa.array([SECOND // NANOS[b], 0], other.bit_width == 32 and pa.int32() or pa.int64()).cast(other)})
        session.register("t", table)
        assert nanos(pa.table(session.sql("SELECT x - y AS v FROM t").collect())["v"]) == [-SECOND, 86399 * SECOND], (a, b)


@pytest.mark.parametrize("unit", NANOS)
def test_window_frames(session, unit):
    lengths = values(unit, False)
    session.register("t", pa.table({"n": range(len(lengths)), "x": column(lengths, unit)}))
    for before, after in itertools.product((0, 1000, SECOND // 2, SECOND, 3 * SECOND // 2), repeat=2):
        frame = f"{constant(before, 'us')} PRECEDING AND {constant(after, 'us')} FOLLOWING"
        result = pa.table(session.sql(f"SELECT count(*) OVER (ORDER BY x RANGE BETWEEN {frame}) AS v FROM t ORDER BY n").collect())
        assert result["v"].to_pylist() == [sum(x - before <= y <= x + after for y in lengths) for x in lengths], (unit, before, after)


@pytest.mark.parametrize(("a", "b"), PAIRS)
def test_lookups_in_python(session, a, b):
    """Of a `timedelta` or a column in lists and maps with another unit."""
    from datetime import timedelta
    known = [SECOND, -2 * SECOND]
    wanted = [length for length in values(a) if length is not None]
    lists = pa.array([[length // NANOS[b] for length in known]] * len(wanted), pa.list_(pa.duration(b)))
    maps = pa.array([[(length // NANOS[b], i) for i, length in enumerate(known)]] * len(wanted), pa.map_(pa.duration(b), pa.int64()))
    query = session.from_arrow(pa.table({"x": column(wanted, a), "l": lists, "m": maps}))
    x, items, places = qe.col("x"), qe.col("l"), qe.col("m")
    found = pa.table(query.select(items.list_contains(x).alias("a"), places.map_get(x).alias("b")).collect())
    assert found["a"].to_pylist() == [length in known for length in wanted] and found["b"].to_pylist() == [known.index(length) if length in known else None for length in wanted]
    for seconds, place in ((1, 0), (1.5, None), (-2, 1), (1.000001, None)):
        found = pa.table(query.limit(1).select(items.list_contains(timedelta(seconds=seconds)).alias("a"), places.map_get(timedelta(seconds=seconds)).alias("b")).collect())
        assert found.to_pylist() == [{"a": place is not None, "b": place}], seconds


def test_in_python(session):
    """Expressions of the Python API, where a `timedelta` has microseconds."""
    from datetime import timedelta
    half, x, y = timedelta(seconds=1.5), qe.col("x"), qe.col("y")
    for a, b in PAIRS:
        rows = rows_of(a, b)
        query = session.from_arrow(pa.table({name: column(part, unit) for name, part, unit in zip("xyz", zip(*rows), (a, b, b))}))
        expressions = {"=": x == y, "<": x < y, ">=": x >= y, "constant": x > half, "turned": half <= x, "is": x == half, "not": x != y, "in the case": qe.if_else(x == y, 1, 0)}
        got = pa.table(query.select(*(expression.alias(name) for name, expression in expressions.items())).collect())
        middle = 3 * SECOND // 2
        models = {"=": SCALARS["x = y"], "<": SCALARS["x < y"], ">=": SCALARS["x >= y"], "constant": lambda x, y, z: compare(">", x, middle), "turned": lambda x, y, z: compare(">=", x, middle), "is": lambda x, y, z: compare("=", x, middle),
                  "not": SCALARS["x <> y"], "in the case": lambda x, y, z: int(compare("=", x, y) is True)}
        for name, model in models.items():
            check(got[name].to_pylist(), [model(*row) for row in rows], rows, (name, a, b))
