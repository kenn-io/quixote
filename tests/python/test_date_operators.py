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
    with pytest.raises((ValueError, OverflowError)):
        session.sql("SELECT DATE '9999-12-31' + (k + 2147483000) AS x FROM d").collect()
