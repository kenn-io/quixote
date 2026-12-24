# SPDX-License-Identifier: MIT
"""Days between dates, and dates plus or minus days, against Python's own arithmetic.

A sum can leave the type. Such rows are also put where they must do no harm: under a null, and where a filter
drops them.
"""

import random

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 1_100  # more than four of the blocks that the engine evaluates at once
LEAST, GREATEST = -(2**31), 2**31 - 1


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        yield opened


def numbers(rng, least, greatest):
    pool = [lambda: rng.randint(-20_000, 20_000), lambda: rng.choice([least, least + 1, -1, 0, 1, greatest]), lambda: rng.randint(least, greatest)]
    return [rng.choice(pool)() for _ in range(ROWS)]


def column(values, valid, arrow, skip):
    """The values with a bitmap that hides some of them but leaves them in storage."""
    storage = pa.int32() if arrow in (pa.int32(), pa.date32()) else pa.int64()
    data = pa.array(values, storage).buffers()[1]
    bitmap = None if all(valid) else pa.array(valid).buffers()[1]
    return pa.Array.from_buffers(arrow, len(values), [bitmap, data]).slice(skip)


def days(result):
    """The numbers of the days: Python has no dates before the year 1 and after 9999."""
    column = pa.table(result)["x"]
    return column.cast(pa.int32()).to_pylist() if column.type == pa.date32() else column.to_pylist()


# The expression, the type of its second operand, and its value in Python.
OPERATORS = {
    "difference": (lambda a, b: a.date_diff_days(b), pa.date32(), lambda x, y: x - y),
    "plus int": (lambda a, b: a.date_add_days(b), pa.int32(), lambda x, y: x + y),
    "plus bigint": (lambda a, b: a.date_add_days(b), pa.int64(), lambda x, y: x + y),
}


@pytest.mark.parametrize("name", OPERATORS)
def test_dates(session, name):
    build, arrow, model = OPERATORS[name]
    rng = random.Random(name)
    a = numbers(rng, LEAST, GREATEST)
    b = numbers(rng, -(2**63), 2**63 - 1) if arrow == pa.int64() else numbers(rng, LEAST, GREATEST)
    want = [model(x, y) for x, y in zip(a, b, strict=True)]
    fails = [name != "difference" and not LEAST <= w <= GREATEST for w in want]
    assert any(fails) == (name != "difference")

    def run(valid_a, valid_b, keep, skip):
        table = pa.table({"a": column(a, valid_a, pa.date32(), skip), "b": column(b, valid_b, arrow, skip), "keep": pa.array(keep).slice(skip)})
        query = session.from_arrow(table)
        query = query if all(keep) else query.filter(qe.col("keep"))
        out = days(query.select(build(qe.col("a"), qe.col("b")).alias("x")).collect())
        assert out == [want[i] if valid_a[i] and valid_b[i] else None for i in range(skip, ROWS) if keep[i]]

    everything = [True] * ROWS
    for skip in (0, 3, 13):
        some = [rng.random() < 0.7 for _ in range(ROWS)]
        run([not f for f in fails], everything, everything, skip)
        run(some, [k and not f for k, f in zip([rng.random() < 0.8 for _ in range(ROWS)], fails, strict=True)], everything, skip)
        run(everything, everything, [k and not f for k, f in zip(some, fails, strict=True)], skip)
    if any(fails):
        with pytest.raises((ValueError, OverflowError)):
            run(everything, everything, everything, 0)


@pytest.mark.parametrize("arrow", [pa.int32(), pa.int64()])
def test_the_ends_of_the_range(session, arrow):
    """Sums at the ends, and sums of 64-bit numbers of days that wrap around."""
    width = 2**32 - 1
    pairs = [(LEAST, width), (LEAST, width + 1), (GREATEST, -width), (GREATEST, -width - 1), (LEAST, -1), (GREATEST, 1),
             (LEAST, 0), (GREATEST, 0), (0, GREATEST), (0, LEAST), (LEAST, 2**63 - 1), (LEAST, -(2**63)), (GREATEST, 2**63 - 1),
             (GREATEST, -(2**63)), (-1, -(2**63)), (1, 2**63 - 1)]  # fmt: skip
    for day, count in pairs:
        if arrow == pa.int32() and not LEAST <= count <= GREATEST:
            continue
        table = pa.table({"a": column([day] * 300, [True] * 300, pa.date32(), 0), "b": column([count] * 300, [True] * 300, arrow, 0)})
        plus = session.from_arrow(table).select(qe.col("a").date_add_days(qe.col("b")).alias("x"))
        if LEAST <= day + count <= GREATEST:
            assert days(plus.collect()) == [day + count] * 300
        else:
            with pytest.raises(ValueError, match="overflow"):
                plus.collect()


def test_a_computed_date_under_a_null_can_be_anything(session):
    n = 600
    known = [i % 3 == 0 for i in range(n)]
    far = [5 if k else (2**63 - 1, -(2**63))[i % 2] for i, k in enumerate(known)]
    session.register("far", pa.table({"k": range(n), "a": column(list(range(n)), [True] * n, pa.date32(), 0), "n": column(far, known, pa.int64(), 0)}))
    for expression, value in {
        "(a + n) + 1": lambda i: i + 6,
        "(a + n) - DATE '1969-12-31'": lambda i: i + 6,
        "DATE '1970-01-02' - (a + n)": lambda i: -i - 4,
        "coalesce(a + n, a) + 1": lambda i: i + 6,
    }.items():
        want = [value(i) if k else (i + 1 if "coalesce" in expression else None) for i, k in enumerate(known)]
        out = pa.table(session.sql(f"SELECT {expression} AS x FROM far ORDER BY k").collect())["x"]
        assert (out.cast(pa.int32()) if out.type == pa.date32() else out).to_pylist() == want, expression
    one = pa.table(session.sql("SELECT NULL::DATE + n AS a, NULL::DATE - a AS b, a + NULL::BIGINT AS c FROM far").collect())
    assert all(column.null_count == n for column in one.columns)
    # A sum that fails, where CASE does not take it.
    out = pa.table(session.sql("SELECT CASE WHEN k < 0 THEN a + (k + 3000000000) ELSE a END AS x FROM far ORDER BY k").collect())
    assert days(out) == list(range(n))


def test_in_sql(session):
    rows = [(9_000, 8_000, 5), (0, 0, -7), (None, 3, 4), (12, None, None), (-719_162, 2_932_896, 40)] * 130
    a, b, n = zip(*rows, strict=True)
    session.register("d", pa.table({"a": pa.array(a, pa.int32()).cast(pa.date32()), "b": pa.array(b, pa.int32()).cast(pa.date32()), "n": pa.array(n, pa.int32()), "k": range(len(rows))}))

    def both(x, y, value):
        return None if x is None or y is None else value(x, y)

    expected = {
        "a - b": [both(x, y, lambda x, y: x - y) for x, y, _ in rows],
        "b - DATE '1970-01-11'": [None if y is None else y - 10 for y in b],
        "DATE '1970-01-11' - b": [None if y is None else 10 - y for y in b],
        "a + n": [both(x, z, lambda x, z: x + z) for x, _, z in rows],
        "n + a": [both(x, z, lambda x, z: x + z) for x, _, z in rows],
        "a - n::BIGINT": [both(x, z, lambda x, z: x - z) for x, _, z in rows],
        "a + 7 - b": [both(x, y, lambda x, y: x + 7 - y) for x, y, _ in rows],
        "a - NULL::DATE": [None] * len(rows),
        # In milliseconds, where a day is found by rounding down.
        "a::DATE64 - b": [both(x, y, lambda x, y: x - y) for x, y, _ in rows],
    }
    for expression, want in expected.items():
        out = pa.table(session.sql(f"SELECT {expression} AS x FROM d ORDER BY k").collect())["x"]
        assert (out.cast(pa.int32()) if out.type == pa.date32() else out).to_pylist() == want, expression
    total = [x - y for x, y, _ in rows if x is not None and y is not None and x - y > 30]
    out = pa.table(session.sql("SELECT sum(a - b) AS s, count(*) AS c FROM d WHERE a - b > 30").collect())
    assert out.to_pylist() == [{"s": sum(total), "c": len(total)}]
    with pytest.raises(ValueError, match="overflow"):
        session.sql("SELECT DATE '9999-12-31' + (k + 2147483000) AS x FROM d").collect()
