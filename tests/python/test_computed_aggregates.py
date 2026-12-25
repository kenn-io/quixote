# SPDX-License-Identifier: MIT
"""avg, min, max, sum and count of computed whole numbers and dates against Python's own arithmetic."""

from fractions import Fraction
import random

import pyarrow as pa
import pytest
import quixote as qe

ROWS = 5_000
TYPES = {"int8": 8, "int16": 16, "int32": 32, "int64": 64, "uint8": 8, "uint16": 16, "uint32": 32}


def limits(name):
    bits = TYPES[name]
    return (0, 2**bits - 1) if name[0] == "u" else (-(2 ** (bits - 1)), 2 ** (bits - 1) - 1)


def values(rng, name):
    """Numbers at both ends of the type and between them. `where` keeps some rows, and some batches have no value."""
    least, greatest = limits(name)
    pool = [lambda: least, lambda: greatest, lambda: rng.randint(least, greatest), lambda: rng.randint(max(least, -9), 9)]
    batch = 0
    out = []
    for i in range(ROWS):
        batch = i // 500
        out.append(None if batch % 4 == 1 or rng.random() < 0.2 else rng.choice(pool)())
    return out


def check(statement, table, expected):
    for threads in (1, 4):
        with qe.Session(qe.Runtime(cpu_threads=threads)) as session:
            session.register("t", pa.Table.from_batches(table.to_batches(max_chunksize=500)))
            assert pa.table(session.sql(statement).collect()).to_pylist() == [expected], (statement, threads)


# Adding 0 computes the column again, and nothing can leave the type.
@pytest.mark.parametrize("where", ["", " WHERE k % 3 <> 1", " WHERE k < 0", " WHERE k BETWEEN 500 AND 999"])
@pytest.mark.parametrize("name", TYPES)
def test_whole_numbers(name, where):
    rng = random.Random(name)
    x = values(rng, name)
    keep = {"": lambda k: True, " WHERE k % 3 <> 1": lambda k: k % 3 != 1, " WHERE k < 0": lambda k: False, " WHERE k BETWEEN 500 AND 999": lambda k: 500 <= k <= 999}[where]
    kept = [v for k, v in enumerate(x) if v is not None and keep(k)]
    table = pa.table({"k": range(ROWS), "x": pa.array(x, getattr(pa, name)()), "zero": pa.array([0] * ROWS, getattr(pa, name)())})
    # The nearest DOUBLE to the exact average.
    average = float(Fraction(sum(kept), len(kept))) if kept else None
    expected = {"a": average, "lo": min(kept, default=None), "hi": max(kept, default=None), "c": len(kept)}
    check(f"SELECT avg(x + zero) AS a, min(x + zero) AS lo, max(x + zero) AS hi, count(x + zero) AS c FROM t{where}", table, expected)
    check(f"SELECT avg(x) AS a, min(x) AS lo, max(x) AS hi, count(x) AS c FROM t{where}", table, expected)


def test_dates():
    rng = random.Random(1)
    a, b = [[None if rng.random() < 0.1 else rng.randint(-700_000, 2_900_000) for _ in range(ROWS)] for _ in range(2)]
    table = pa.table({"a": pa.array(a, pa.int32()).cast(pa.date32()), "b": pa.array(b, pa.int32()).cast(pa.date32())})
    days = [x - y for x, y in zip(a, b, strict=True) if x is not None and y is not None]
    expected = {"a": float(Fraction(sum(days), len(days))), "s": sum(days), "lo": min(days), "hi": max(days), "c": len(days)}
    check("SELECT avg(a - b) AS a, sum(a - b) AS s, min(a - b) AS lo, max(a - b) AS hi, count(a - b) AS c FROM t", table, expected)
    known = [x for x in a if x is not None]
    first, last = (pa.scalar(v, pa.int32()).cast(pa.date32()).as_py() for v in (min(known) + 7, max(known) + 7))
    check("SELECT min(a + 7) AS lo, max(a + 7) AS hi FROM t", table, {"lo": first, "hi": last})


def test_filter_clauses_and_other_aggregates():
    rng = random.Random(2)
    x = [None if rng.random() < 0.3 else rng.randint(0, 2**31 - 1) for _ in range(ROWS)]
    table = pa.table({"k": range(ROWS), "x": pa.array(x, pa.int32())})
    kept = [v for k, v in enumerate(x) if v is not None and k % 2]
    known = [v for v in x if v is not None]
    average = float(Fraction(sum(kept), len(kept)))
    check("SELECT avg(x + 0) FILTER (WHERE k % 2 = 1) AS a, min(x + 0) FILTER (WHERE k % 2 = 1) AS lo, max(x + 0) FILTER (WHERE k < 0) AS none FROM t",
          table, {"a": average, "lo": min(kept), "none": None})  # fmt: skip
    # Without an aggregate that needs a wide sum, and with a column that has nulls only in some batches.
    bits = 0
    for v in known:
        bits |= v
    check("SELECT bit_or(x + 0) AS b, max(x + 0) AS hi FROM t", table, {"b": bits, "hi": max(known)})
    filled = [7 if v is None else v for v in x]
    check("SELECT min(coalesce(x, 7)) AS lo, max(coalesce(x, 7)) AS hi, sum(coalesce(x, 7)) AS s FROM t", table,
          {"lo": min(filled), "hi": max(filled), "s": sum(filled)})  # fmt: skip


def test_a_failed_row_is_an_error_only_if_it_counts():
    table = pa.table({"k": pa.array(range(ROWS), pa.int64()), "zero": pa.array([0] * ROWS, pa.int64())})
    check("SELECT max(k // zero) AS x FROM t WHERE zero <> 0", table, {"x": None})
    check("SELECT avg(CASE WHEN zero <> 0 THEN k // zero ELSE 2 END) AS x FROM t", table, {"x": 2.0})
    with qe.Session(qe.Runtime(cpu_threads=1)) as session:
        session.register("t", table)
        for call in ("avg", "min", "max"):
            with pytest.raises(ValueError, match="division"):
                session.sql(f"SELECT {call}(k // zero) FROM t").collect()
