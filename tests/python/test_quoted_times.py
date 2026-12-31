# SPDX-License-Identifier: MIT
"""A bare quoted time beside a column never loses digits. If the unit of the column holds the text, it takes the type of the column, and else the
coarsest unit that does. The answers come from whole numbers of nanoseconds in Python."""
import re

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

NANOS = {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}
# Of a second past midnight, on 1970-01-01 for a timestamp. Each has one more digit than a unit holds, or just fits.
TIMES = [0, 10**9, 10**9 + 1, 10**9 + 10**3, 10**9 + 5 * 10**5, 10**9 + 10**6, 3 * 10**9 // 2, 2 * 10**9 - 1, 2 * 10**9]
KINDS = {"TIMESTAMP": lambda unit: pa.timestamp(unit), "TIMESTAMPTZ": lambda unit: pa.timestamp(unit, "UTC"), "TIME": lambda unit: (pa.time32 if unit in ("s", "ms") else pa.time64)(unit)}
CASES = [(kind, unit) for kind in KINDS for unit in NANOS]


def text(kind, nanos):
    clock = f"00:00:{nanos // 10**9:02}{f'.{nanos % 10**9:09}'.rstrip('0').rstrip('.')}"
    return f"'{clock}'" if kind == "TIME" else f"'1970-01-01 {clock}{'+00' if kind == 'TIMESTAMPTZ' else ''}'"


def column(kind, unit, times):
    ticks = [None if time is None else time // NANOS[unit] for time in times]
    return pa.array(ticks, pa.int32() if kind == "TIME" and unit in ("s", "ms") else pa.int64()).cast(KINDS[kind](unit))


def nanos(array):
    array = array.combine_chunks() if isinstance(array, pa.ChunkedArray) else array
    if not pa.types.is_temporal(array.type):
        return array.to_pylist()
    wide = array.cast(pa.int32() if array.type.bit_width == 32 else pa.int64())
    return [None if tick is None else tick * NANOS[array.type.unit] for tick in wide.to_pylist()]


# x is the column, y a text and z another one.
CONDITIONS = {
    "x = y": lambda x, y, z: x == y, "y = x": lambda x, y, z: x == y, "x <> y": lambda x, y, z: x != y, "x < y": lambda x, y, z: x < y, "y < x": lambda x, y, z: y < x, "x <= y": lambda x, y, z: x <= y,
    "x > y": lambda x, y, z: x > y, "x >= y": lambda x, y, z: x >= y, "y >= x": lambda x, y, z: y >= x, "x BETWEEN y AND z": lambda x, y, z: y <= x <= z, "x NOT BETWEEN y AND z": lambda x, y, z: not y <= x <= z,
    "x BETWEEN SYMMETRIC y AND z": lambda x, y, z: min(y, z) <= x <= max(y, z), "y BETWEEN x AND z": lambda x, y, z: x <= y <= z, "x IN (y, z)": lambda x, y, z: x in (y, z), "x NOT IN (y, z)": lambda x, y, z: x not in (y, z),
    "list_contains([x], y)": lambda x, y, z: x == y, "y = ANY([x])": lambda x, y, z: x == y, "(x, 1) IN ((y, 1), (z, 1))": lambda x, y, z: x in (y, z), "y = (SELECT min(v) FROM (SELECT x AS v) AS q)": lambda x, y, z: x == y,
}
VALUES = {
    "x IS DISTINCT FROM y": lambda x, y, z: x != y, "x IS NOT DISTINCT FROM y": lambda x, y, z: x == y, "CASE x WHEN y THEN 1 WHEN z THEN 2 ELSE 3 END": lambda x, y, z: 1 if x == y else 2 if x == z else 3,
    "nullif(x, y)": lambda x, y, z: None if x == y else x,
}
# These give one of the values, in a type that holds the text.
RESULTS = {
    "coalesce(x, y)": lambda x, y, z: y if x is None else x, "greatest(x, y)": lambda x, y, z: y if x is None else max(x, y), "least(x, y, z)": lambda x, y, z: min(v for v in (x, y, z) if v is not None),
    "CASE WHEN n % 2 = 0 THEN x ELSE y END": None, "if(n % 2 = 0, x, y)": None, "[x, y][1 + n % 2]": None,
}


def unknown(operation, y, z):
    """The answer for a NULL in the column. A list finds no NULL, and a range that is empty has nothing in it."""
    return False if operation.startswith("list_contains") or (operation == "y BETWEEN x AND z" and y > z) else None


@pytest.fixture(scope="module")
def session():
    with qe.Session(qe.Runtime(cpu_threads=2)) as session:
        yield session


def fill(operation, kind, y, z):
    return re.sub(r"\b[yz]\b", lambda part: text(kind, y if part.group() == "y" else z), operation)


@pytest.mark.parametrize(("kind", "unit"), CASES)
def test_comparisons(session, tmp_path, kind, unit):
    """Over a table, and over a file whose row groups the statistics can leave out."""
    left = [time for time in TIMES if time % NANOS[unit] == 0] + [None]
    table = pa.table({"n": range(len(left)), "x": column(kind, unit, left)})
    pq.write_table(table, tmp_path / "t.parquet", row_group_size=1)
    session.register("t", table)
    wrong = []
    for number, y in enumerate(TIMES):
        z = TIMES[(number * 5 + 2) % len(TIMES)]
        for operation, model in (CONDITIONS | VALUES).items():
            sql = fill(operation, kind, y, z)
            expected = [unknown(operation, y, z) if x is None and operation in CONDITIONS else model(x, y, z) for x in left]
            got = nanos(pa.table(session.sql(f"SELECT {sql} AS v FROM t ORDER BY n").collect())["v"])
            wrong += [(sql, got, expected)] if got != expected else []
            if operation in CONDITIONS:
                for source in ("t", f"'{tmp_path}/t.parquet'"):
                    kept = pa.table(session.sql(f"SELECT n FROM {source} WHERE {sql} ORDER BY n").collect())["n"].to_pylist()
                    wrong += [(sql, source, kept)] if kept != [n for n, value in enumerate(expected) if value] else []
    assert not wrong, (len(wrong), wrong[:3])


# These become a range of the column if the constants allow it.
STEPS = {f"date_trunc('{step}', x) {form}": (step, model) for step in ("second", "minute", "day") for form, model in {
    "= y": lambda x, y, z: x == y, "<> y": lambda x, y, z: x != y, "< y": lambda x, y, z: x < y, "<= y": lambda x, y, z: x <= y, "> y": lambda x, y, z: x > y, ">= y": lambda x, y, z: x >= y,
    "BETWEEN y AND z": lambda x, y, z: y <= x <= z, "NOT BETWEEN y AND z": lambda x, y, z: not y <= x <= z, "BETWEEN SYMMETRIC y AND z": lambda x, y, z: min(y, z) <= x <= max(y, z), "IN (y, z)": lambda x, y, z: x in (y, z)}.items()}


@pytest.mark.parametrize("unit", NANOS)
@pytest.mark.parametrize("kind", ["TIMESTAMP", "TIMESTAMPTZ"])
def test_steps_of_a_time(session, tmp_path, kind, unit):
    left = [time for time in [*TIMES, 5 * 10**9 // 2] if time % NANOS[unit] == 0] + [None]
    pq.write_table(pa.table({"n": range(len(left)), "x": column(kind, unit, left)}), tmp_path / "t.parquet", row_group_size=1)
    for number, y in enumerate(TIMES):
        z = TIMES[(number * 5 + 2) % len(TIMES)]
        for operation, (step, model) in STEPS.items():
            sql = fill(operation, kind, y, z)
            expected = [None if x is None else model(x // 10**9 * 10**9 if step == "second" else 0, y, z) for x in left]
            result = pa.table(session.sql(f"SELECT {sql} AS v FROM '{tmp_path}/t.parquet' ORDER BY n").collect())["v"].to_pylist()
            kept = pa.table(session.sql(f"SELECT n FROM '{tmp_path}/t.parquet' WHERE {sql} ORDER BY n").collect())["n"].to_pylist()
            assert result == expected and kept == [n for n, value in enumerate(expected) if value], (sql, unit)


@pytest.mark.parametrize("unit", NANOS)
def test_a_far_date_beside_nanoseconds(session, unit):
    """Each constant has a unit of its own, so that one with nine digits does not keep another one out that lies beyond the year 2262."""
    left = [time for time in TIMES if time % NANOS[unit] == 0]
    session.register("t", pa.table({"n": range(len(left)), "x": column("TIMESTAMP", unit, left)}))
    fine, far = "'1970-01-01 00:00:01.000000001'", "'9999-12-31'"
    after = [n for n, time in enumerate(left) if time > 10**9]
    for typed in ("", "TIMESTAMP "):
        for condition, expected in ((f"x BETWEEN {typed}{fine} AND {far}", after), (f"x NOT BETWEEN {typed}{fine} AND {far}", [n for n in range(len(left)) if n not in after]), (f"x BETWEEN '0001-01-01' AND {typed}{fine}", [n for n, time in enumerate(left) if time <= 10**9 + 1]),
                                    (f"x IN ({typed}{fine}, {far}, '1970-01-01 00:00:02')", [n for n, time in enumerate(left) if time in (10**9 + 1, 2 * 10**9)]), (f"x >= {typed}{fine} AND x < {far}", after), (f"date_trunc('second', x) BETWEEN {typed}{fine} AND {far}", [n for n, time in enumerate(left) if time // 10**9 > 1])):
            assert pa.table(session.sql(f"SELECT n FROM t WHERE {condition} ORDER BY n").collect())["n"].to_pylist() == expected, condition


@pytest.mark.parametrize("kind", ["TIMESTAMP", "TIMESTAMPTZ"])
def test_dates_that_nanoseconds_do_not_reach(session, tmp_path, kind):
    """They begin in 1677 and end in 2262. A date beyond is before or after every value, as if TIMESTAMP stood in front of it."""
    ends = [-(2**63), -1, 0, 2**63 - 1]
    table = pa.table({"n": range(5), "x": column(kind, "ns", [*ends, None])})
    pq.write_table(table, tmp_path / "t.parquet", row_group_size=1)
    session.register("t", table)
    zone = "+00" if kind == "TIMESTAMPTZ" else ""
    for source in ("t", f"'{tmp_path}/t.parquet'"):
        for early, late in (("0001-01-01", "9999-12-31"), ("1677-09-21 00:12:43.145224", "2262-04-11 23:47:16.854776"), ("1600-06-01 12:00:00.123456", "2262-04-12")):
            early, late = f"'{early}{zone if ':' in early else ''}'", f"'{late}{zone if ':' in late else ''}'"
            for condition, expected in ((f"x < {late}", [0, 1, 2, 3]), (f"x > {late}", []), (f"{late} >= x", [0, 1, 2, 3]), (f"x = {late}", []), (f"x <> {early}", [0, 1, 2, 3]), (f"x > {early}", [0, 1, 2, 3]), (f"x BETWEEN {early} AND {late}", [0, 1, 2, 3]), (f"x NOT BETWEEN {early} AND {late}", []),
                                        (f"x BETWEEN '1970-01-01' AND {late}", [2, 3]), (f"x BETWEEN SYMMETRIC {late} AND '1970-01-01'", [2, 3]), (f"x IN ({early}, '1970-01-01', {late})", [2]), (f"x NOT IN ({early}, {late})", [0, 1, 2, 3]), (f"date_trunc('day', x) < {late}", [1, 2, 3])):
                found = pa.table(session.sql(f"SELECT n FROM {source} WHERE {condition}{' AND n > 0' if 'trunc' in condition else ''} ORDER BY n").collect())["n"].to_pylist()
                assert found == expected, (condition, source)
    # A result has to hold the values of the column too, and nothing holds nine digits so far away.
    for sql in ("SELECT coalesce(x, '9999-12-31') FROM t", "SELECT x < '9999-12-31 00:00:00.000000001' FROM t"):
        with pytest.raises(ValueError, match="out of range"):
            session.sql(sql).collect()


@pytest.mark.parametrize(("kind", "unit"), CASES)
def test_results(session, kind, unit):
    left = [time for time in TIMES if time % NANOS[unit] == 0] + [None]
    session.register("t", pa.table({"n": range(len(left)), "x": column(kind, unit, left)}))
    for number, y in enumerate(TIMES):
        z = TIMES[(number * 5 + 2) % len(TIMES)]
        for operation, model in RESULTS.items():
            sql = fill(operation, kind, y, z)
            digits = (y, z) if "z" in operation else (y,)
            result = pa.table(session.sql(f"SELECT {sql} AS v FROM t ORDER BY n").collect())["v"]
            finest = next(name for name in NANOS if NANOS[name] <= NANOS[unit] and all(time % NANOS[name] == 0 for time in digits))
            assert result.type == KINDS[kind](finest), (sql, str(result.type))
            assert nanos(result) == [model(x, y, z) if model else (y if n % 2 else x) for n, x in enumerate(left)], sql


@pytest.mark.parametrize(("kind", "unit"), [case for case in CASES if case[0] != "TIMESTAMPTZ"])  # which has one precision in SQL
def test_rows_of_values(session, kind, unit):
    """Also in VALUES, where a text stands below a typed one."""
    typed = f"{kind} {text(kind, 10**9)}::{kind}({ {'s': 0, 'ms': 3, 'us': 6, 'ns': 9}[unit]})"
    for y in TIMES:
        result = pa.table(session.sql(f"SELECT v FROM (VALUES ({typed}), ({text(kind, y)})) AS t(v)").collect())["v"]
        assert sorted(nanos(result)) == sorted([10**9, y]), (y, str(result.type))


def test_a_given_type_cuts(session):
    """A cast and a column of a table have their type already."""
    session.execute("CREATE OR REPLACE TABLE stored (v TIMESTAMP_S)")
    session.execute("INSERT INTO stored VALUES ('1970-01-01 00:00:01.5')")
    result = pa.table(session.sql("SELECT v, CAST('1970-01-01 00:00:01.5' AS TIMESTAMP_S) AS c FROM stored").collect())
    assert result.schema.types == [pa.timestamp("s")] * 2 and [nanos(column) for column in result.columns] == [[10**9]] * 2
