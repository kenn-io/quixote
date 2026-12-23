# SPDX-License-Identifier: MIT
"""Operators on DOUBLE and FLOAT against Python's own arithmetic, compared by their bits.

NaN compares as one value, equal to itself and greater than every number. Which bits a NaN has is left open.
"""

import math
import random
import struct

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 700  # more than two of the blocks that the engine evaluates at once
INF, NAN = math.inf, math.nan
TYPES = {"double": (pa.float64(), qe.Type.float64, "<d"), "float": (pa.float32(), qe.Type.float32, "<f")}
SPECIAL = [0.0, -0.0, INF, -INF, NAN, 1.0, -1.0, 0.5, -0.5, 1.5, 2.5, -2.5, 1e-310, 5e-324, 1.7e308, -1.7e308, 3e38, 1e-45,
           2.0**31, -(2.0**31), 2.0**31 - 1, 2.0**63, -(2.0**63), 2.0**53 + 2, 0.1, 1e16]  # fmt: skip


def narrow(value, kind):
    """The nearest number of the type. A sum, product or quotient of two FLOAT rounds the same by way of DOUBLE."""
    if kind == "double" or not math.isfinite(value):
        return value
    try:
        return struct.unpack("<f", struct.pack("<f", value))[0]
    except OverflowError:
        return math.copysign(INF, value)


def key(value):
    if isinstance(value, float):
        return "NaN" if math.isnan(value) else struct.pack("<d", value)
    return value


def divide(x, y):
    if y:
        return x / y if not (math.isinf(x) and math.isinf(y)) else NAN
    return NAN if x == 0 or math.isnan(x) else math.copysign(INF, x) * math.copysign(1.0, y)


def remainder(x, y):
    return NAN if y == 0 or math.isinf(x) or math.isnan(x) or math.isnan(y) else math.fmod(x, y)


def less(x, y):
    return x < y or (math.isnan(y) and not math.isnan(x))


def equal(x, y):
    return x == y or (math.isnan(x) and math.isnan(y))


def whole(function):
    return lambda x, y: x if not math.isfinite(x) else math.copysign(float(function(x)), x)


# The expression, and its value in Python, where None is a failure.
OPERATORS = {
    "add": (lambda a, b: a + b, lambda x, y: x + y),
    "subtract": (lambda a, b: a - b, lambda x, y: x - y),
    "multiply": (lambda a, b: a * b, lambda x, y: x * y),
    "divide": (lambda a, b: a / b, divide),
    "modulo": (lambda a, b: a % b, remainder),
    "int_divide": (lambda a, b: a.int_divide(b), lambda x, y: None if y == 0 else divide(x, y)),
    "less": (lambda a, b: a < b, less),
    "less_equal": (lambda a, b: a <= b, lambda x, y: not less(y, x)),
    "equal": (lambda a, b: a == b, equal),
    "not_equal": (lambda a, b: a != b, lambda x, y: not equal(x, y)),
    "negate": (lambda a, b: -a, lambda x, y: -x),
    "abs": (lambda a, b: a.abs(), lambda x, y: abs(x)),
    "floor": (lambda a, b: a.floor(), whole(math.floor)),
    "ceil": (lambda a, b: a.ceil(), whole(math.ceil)),
    "sign": (lambda a, b: a.sign(), lambda x, y: (x > 0) - (x < 0)),
}
UNARY = {"negate", "abs", "floor", "ceil", "sign"}


def operands(rng, kind):
    pool = [lambda: rng.choice(SPECIAL), lambda: rng.randint(-20, 20) / 2, lambda: rng.uniform(-1e10, 1e10)]
    return [narrow(rng.choice(pool)(), kind) for _ in range(ROWS)]


def array(values, valid, arrow, skip):
    """The values with a bitmap that hides some of them but leaves them in storage."""
    data = pa.array(values, arrow).buffers()[1]
    bitmap = None if all(valid) else pa.array(valid).buffers()[1]
    return pa.Array.from_buffers(arrow, len(values), [bitmap, data]).slice(skip)


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        yield opened


def check(session, rng, kind, build, model, unary=False):
    arrow, skip = TYPES[kind][0], rng.randrange(9)
    a, b = operands(rng, kind), operands(rng, kind)
    want = [model(x, y) for x, y in zip(a, b, strict=True)]
    want = [narrow(w, kind) if isinstance(w, float) else w for w in want]
    failed = [w is None for w in want]

    def rows(valid_a, valid_b, keep):
        valid_b = [True] * ROWS if unary else valid_b
        columns = {"a": array(a, valid_a, arrow, skip), "b": array(b, valid_b, arrow, skip), "keep": pa.array(keep).slice(skip)}
        query = session.from_arrow(pa.table(columns))
        query = query if all(keep) else query.filter(qe.col("keep"))
        out = pa.table(query.select(build(qe.col("a"), qe.col("b")).alias("x")).collect())["x"].to_pylist()
        expected = [want[i] if valid_a[i] and valid_b[i] else None for i in range(skip, ROWS) if keep[i]]
        assert [key(x) for x in out] == [key(x) for x in expected]

    everything, some = [True] * ROWS, [rng.random() < 0.7 for _ in range(ROWS)]
    # A row that fails is under a null, or the filter drops it.
    rows([not f for f in failed], everything, everything)
    rows([s and not f for s, f in zip(some, failed, strict=True)], [rng.random() < 0.7 for _ in range(ROWS)], everything)
    rows(everything, everything, [s and not f for s, f in zip(some, failed, strict=True)])
    if any(failed[skip:]):
        row = rng.choice([i for i in range(skip, ROWS) if failed[i]])
        with pytest.raises((ValueError, OverflowError, RuntimeError)):
            rows([i == row or not f for i, f in enumerate(failed)], everything, everything)


@pytest.mark.parametrize("kind", TYPES)
@pytest.mark.parametrize("operator", OPERATORS)
def test_operators(session, kind, operator):
    build, model = OPERATORS[operator]
    check(session, random.Random(f"{kind} {operator}"), kind, build, model, operator in UNARY)


INTEGERS = {"int8": (-(2**7), 2**7 - 1), "int32": (-(2**31), 2**31 - 1), "int64": (-(2**63), 2**63 - 1),
            "uint8": (0, 2**8 - 1), "uint32": (0, 2**32 - 1), "uint64": (0, 2**64 - 1)}  # fmt: skip


@pytest.mark.parametrize("kind", TYPES)
@pytest.mark.parametrize("to", INTEGERS)
def test_casts_to_integers(session, kind, to):
    least, greatest = INTEGERS[to]

    def cut(x, y):
        return math.trunc(x) if math.isfinite(x) and least <= math.trunc(x) <= greatest else None

    check(session, random.Random(f"{kind} {to}"), kind, lambda a, b: a.cast(getattr(qe.Type, to)), cut, unary=True)


@pytest.mark.parametrize("kind", TYPES)
def test_sql_rounds_half_to_even(session, kind):
    values = [narrow(v, kind) for v in [0.5, 1.5, 2.5, -0.5, -1.5, -2.5, 2.4, 2.6, 126.5, 127.4, -128.5, 1e6 + 0.5] * 50]
    session.register("halves", pa.table({"x": pa.array(values, TYPES[kind][0])}))
    result = pa.table(session.sql("SELECT CAST(x AS BIGINT) AS b, TRY_CAST(x AS TINYINT) AS t FROM halves").collect())
    assert result["b"].to_pylist() == [round(v) for v in values]
    assert result["t"].to_pylist() == [round(v) if -128 <= round(v) <= 127 else None for v in values]
    with pytest.raises(ValueError, match="cast overflow"):
        session.sql("SELECT CAST(x AS TINYINT) FROM halves").collect()


def test_casts_between_float_and_double(session):
    values = [v for v in SPECIAL if abs(v) < 3.5e38 or not math.isfinite(v)] * 30
    wide = pa.table({"x": pa.array(values, pa.float64())})
    out = pa.table(session.from_arrow(wide).select(qe.col("x").cast(qe.Type.float32).alias("x")).collect())["x"]
    assert out.type == pa.float32() and [key(x) for x in out.to_pylist()] == [key(narrow(v, "float")) for v in values]
    back = session.from_arrow(pa.table({"x": out})).select(qe.col("x").cast(qe.Type.float64).alias("x"))
    assert [key(x) for x in pa.table(back.collect())["x"].to_pylist()] == [key(narrow(v, "float")) for v in values]
    with pytest.raises(ValueError, match="cast overflow"):
        session.from_arrow(pa.table({"x": [1.0] * 400 + [1e39]})).select(qe.col("x").cast(qe.Type.float32)).collect()


def test_integers_become_the_nearest_number(session):
    values = [0, -1, 2**24 + 1, 2**53 + 1, -(2**53) - 1, 2**63 - 1, -(2**63), 2**62 + 2**37 + 1] * 40
    query = session.from_arrow(pa.table({"i": pa.array(values, pa.int64())}))
    out = pa.table(query.select(qe.col("i").cast(qe.Type.float64).alias("d"), qe.col("i").cast(qe.Type.float32).alias("f")).collect())
    assert out["d"].to_pylist() == [float(v) for v in values]
    exact = pa.array(values, pa.int64()).cast(pa.float32(), safe=False).to_pylist()
    assert out["f"].to_pylist() == exact


def test_each_operation_rounds(session):
    # With one rounding for both operations, x * x - y would be 2**-54 and not 0.
    x = 1 + 2.0**-27
    session.register("fused", pa.table({"x": [x] * 600, "y": [x * x] * 600}))
    result = pa.table(session.sql("SELECT x * x - y AS a, y - x * x AS b, x * x + -y AS c FROM fused").collect())
    assert {tuple(r.values()) for r in result.to_pylist()} == {(0.0, 0.0, 0.0)}


@pytest.mark.parametrize("where", ["", " WHERE i % 3 <> 1"])
def test_sums_add_in_order(session, where):
    """A computed value is added like a column: row by row, where another order would round differently."""
    rng = random.Random(where)
    x = [rng.choice([1e16, 1.0, -1e16, 0.1, 3e-5]) * rng.randint(1, 9) for _ in range(3000)]
    valid = [rng.random() < 0.8 for _ in x]
    table = pa.table({"i": range(3000), "x": pa.array([v if k else None for v, k in zip(x, valid, strict=True)], pa.float64())})
    session.register("ordered", table)
    kept = [v * 1.5 for i, (v, k) in enumerate(zip(x, valid, strict=True)) if k and (not where or i % 3 != 1)]
    total = 0.0
    for v in kept:
        total += v
    columns = "sum(x * d) AS s, avg(x * d) AS a, min(x * d) AS lo, max(x * d) AS hi, count(x * d) AS c"
    with qe.Session(qe.Runtime(cpu_threads=1)) as one:
        one.register("ordered", table)
        result = one.sql(f"SELECT {columns} FROM (SELECT i, x, CAST(1.5 AS DOUBLE) AS d FROM ordered){where}").collect()
    assert pa.table(result).to_pylist() == [
        {"s": total, "a": total / len(kept), "lo": min(kept), "hi": max(kept), "c": len(kept)}
    ]


@pytest.mark.parametrize("kind", TYPES)
def test_every_nan_has_the_same_text(session, kind):
    # With and without a sign, and with other bits, as a sum of two NaN can have. A zero keeps its sign.
    arrow, bits = TYPES[kind][0], [0x7FF8 << 48, 0xFFF8 << 48, (0x7FF8 << 48) + 1, (0xFFF8 << 48) + 1]
    if kind == "float":
        bits = [0x7FC0 << 16, 0xFFC0 << 16, (0x7FC0 << 16) + 1, (0xFFC0 << 16) + 1]
    nans = pa.array(bits * 100, pa.uint64() if kind == "double" else pa.uint32()).view(arrow)
    table = pa.table({"x": nans, "y": pa.concat_arrays([nans[1:], nans[:1]]), "z": pa.array([-0.0] * 400, arrow)})
    session.register("texts", table)
    for value in ("x", "-x", "x + y", "x * y", "x - z", "z / z"):
        text = pa.table(session.sql(f"SELECT DISTINCT CAST({value} AS VARCHAR) AS v FROM texts").collect())
        assert text["v"].to_pylist() == ["nan"], value
    assert pa.table(session.sql("SELECT count(DISTINCT x + y) AS n FROM texts").collect())["n"].to_pylist() == [1]
    assert pa.table(session.sql("SELECT DISTINCT CAST(z AS VARCHAR) AS v FROM texts").collect())["v"].to_pylist() == ["-0.0"]
