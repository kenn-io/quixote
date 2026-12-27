# SPDX-License-Identifier: MIT
"""Operators on whole numbers of every type against Python's own arithmetic.

A row can fail, as in x % 0. Such rows are also put where they must do no harm: under a null, and where a
filter drops them.
"""

import random

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 2_600  # more than two of the blocks that the engine evaluates at once
TYPES = {
    "int8": (pa.int8(), qe.Type.int8),
    "int16": (pa.int16(), qe.Type.int16),
    "int32": (pa.int32(), qe.Type.int32),
    "int64": (pa.int64(), qe.Type.int64),
    "uint8": (pa.uint8(), qe.Type.uint8),
    "uint16": (pa.uint16(), qe.Type.uint16),
    "uint32": (pa.uint32(), qe.Type.uint32),
    "uint64": (pa.uint64(), qe.Type.uint64),
}


def limits(name):
    bits = int(name.lstrip("uint"))
    return (0, 2**bits - 1) if name[0] == "u" else (-(2 ** (bits - 1)), 2 ** (bits - 1) - 1)


def wrap(value, name):
    least, greatest = limits(name)
    return (value - least) % (greatest - least + 1) + least


def quotient(a, b):
    return abs(a) // abs(b) * (1 if (a < 0) == (b < 0) else -1)


def fits(value, name):
    least, greatest = limits(name)
    return value if least <= value <= greatest else None


def shift_left(a, b, name):
    bits = int(name.lstrip("uint"))
    return None if a < 0 or b < 0 or (a and b >= bits) else fits(a << (b if a else 0), name)


def shift_right(a, b, name):
    return a >> b if 0 <= b < int(name.lstrip("uint")) else 0


# The expression, and its value in Python, where None is a failure.
OPERATORS = {
    "add": (lambda a, b: a + b, lambda a, b, t: fits(a + b, t)),
    "subtract": (lambda a, b: a - b, lambda a, b, t: fits(a - b, t)),
    "multiply": (lambda a, b: a * b, lambda a, b, t: fits(a * b, t)),
    "modulo": (lambda a, b: a % b, lambda a, b, t: a - b * quotient(a, b) if b else None),
    "int_divide": (lambda a, b: a.int_divide(b), lambda a, b, t: fits(quotient(a, b), t) if b else None),
    "less": (lambda a, b: a < b, lambda a, b, t: a < b),
    "less_equal": (lambda a, b: a <= b, lambda a, b, t: a <= b),
    "equal": (lambda a, b: a == b, lambda a, b, t: a == b),
    "not_equal": (lambda a, b: a != b, lambda a, b, t: a != b),
    "and": (lambda a, b: a.bitwise_and(b), lambda a, b, t: a & b),
    "or": (lambda a, b: a.bitwise_or(b), lambda a, b, t: a | b),
    "xor": (lambda a, b: a.bitwise_xor(b), lambda a, b, t: a ^ b),
    "not": (lambda a, b: a.bitwise_not(), lambda a, b, t: wrap(~a, t)),
    "shift_left": (lambda a, b: a.shift_left(b), shift_left),
    "shift_right": (lambda a, b: a.shift_right(b), shift_right),
    "abs": (lambda a, b: a.abs(), lambda a, b, t: fits(abs(a), t)),
    "sign": (lambda a, b: a.sign(), lambda a, b, t: (a > 0) - (a < 0)),
}
UNARY = {"not", "abs", "sign", "negate"}
SIGNED_ONLY = {"negate": (lambda a, b: -a, lambda a, b, t: fits(-a, t))}
DIVIDE = {"divide": (lambda a, b: a / b, lambda a, b, t: a / b)}
# Every operator with every type that has it: only signed numbers have a negative.
PAIRS = [
    (operator, name)
    for operator in [*OPERATORS, *SIGNED_ONLY, *DIVIDE]
    for name in TYPES
    if operator not in SIGNED_ONLY or name[0] == "i"
]


def operands(rng, name):
    least, greatest = limits(name)
    edges = [least, least + 1, greatest - 1, greatest, 0, 1, 2, 7, *([-1, -2, -7] if least else [])]
    return [rng.choice([rng.choice(edges), rng.randint(0, 9), rng.randint(least, greatest)]) for _ in range(ROWS)]


def array(values, valid, arrow, skip):
    """The values with a bitmap that hides some of them but leaves them in storage."""
    data = pa.array(values, arrow).buffers()[1]
    bitmap = None if all(valid) else pa.array(valid).buffers()[1]
    return pa.Array.from_buffers(arrow, len(values), [bitmap, data]).slice(skip)


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        yield opened


def check(session, rng, name, build, model, unary=False):
    a, b = operands(rng, name), operands(rng, name)
    want = [model(x, y, name) for x, y in zip(a, b, strict=True)]
    failed = [w is None for w in want]
    skip = rng.randrange(9)

    def rows(valid_a, valid_b, keep=None):
        valid_b = [True] * ROWS if unary else valid_b
        table = pa.table(
            {
                "a": array(a, valid_a, TYPES[name][0], skip),
                "b": array(b, valid_b, TYPES[name][0], skip),
                "keep": pa.array(keep or [True] * ROWS).slice(skip),
            }
        )
        query = session.from_arrow(table)
        if keep:
            query = query.filter(qe.col("keep"))
        out = pa.table(query.select(build(qe.col("a"), qe.col("b")).alias("x")).collect())
        out.validate(full=True)
        both = [x and y for x, y in zip(valid_a, valid_b, strict=True)]
        chosen = range(skip, ROWS) if not keep else [i for i in range(skip, ROWS) if keep[i]]
        assert out["x"].to_pylist() == [want[i] if both[i] else None for i in chosen]

    some = [rng.random() < 0.7 for _ in range(ROWS)]
    # Failures are under a null of the first operand, or the filter drops them.
    rows([not f for f in failed], [True] * ROWS)
    rows([s and not f for s, f in zip(some, failed, strict=True)], [rng.random() < 0.7 for _ in range(ROWS)])
    rows([True] * ROWS, [True] * ROWS, [s and not f for s, f in zip(some, failed, strict=True)])
    if any(failed[skip:]):
        row = rng.choice([i for i in range(skip, ROWS) if failed[i]])
        with pytest.raises((ValueError, OverflowError, ArithmeticError, RuntimeError)):
            rows([i == row or not f for i, f in enumerate(failed)], [True] * ROWS)


@pytest.mark.parametrize(("operator", "name"), PAIRS)
def test_operators(session, name, operator):
    build, model = {**OPERATORS, **SIGNED_ONLY, **DIVIDE}[operator]
    if operator == "divide":
        divide = lambda a, b, t: float(a) / float(b) if b else (float("inf") if a > 0 else float("-inf") if a else None)  # noqa: E731
        # 0 / 0 is NaN, which is equal to nothing; its rows are left out like failures.
        check_without_failures(session, random.Random(name), name, build, divide)
        return
    check(session, random.Random(f"{name} {operator}"), name, build, model, operator in UNARY)


def check_without_failures(session, rng, name, build, model):
    a, b = operands(rng, name), operands(rng, name)
    rows = [(x, y) for x, y in zip(a, b, strict=True) if model(x, y, name) is not None]
    arrow = TYPES[name][0]
    table = pa.table({"a": pa.array([x for x, _ in rows], arrow), "b": pa.array([y for _, y in rows], arrow)})
    out = pa.table(session.from_arrow(table).select(build(qe.col("a"), qe.col("b")).alias("x")).collect())
    assert out["x"].to_pylist() == [model(x, y, name) for x, y in rows]


SIGNED = ["int8", "int16", "int32", "int64"]
FAILS = {
    "modulo": "invalid modulo: division by zero or operand overflow",
    "int_divide": "invalid integer division: division by zero or operand overflow",
    "shift_left": "left shift out of range",
    "abs": "overflow",
    "add": r"integer overflow: a result of \+",
    "subtract": "integer overflow: a result of -",
    "multiply": r"integer overflow: a result of \*",
    "negate": "integer overflow: a result of -",
}


def one(session, name, operator, a, b=1):
    """The value for one pair, which stands behind others that cannot fail."""
    columns = {"a": pa.array([1] * 1500 + [a], TYPES[name][0]), "b": pa.array([1] * 1500 + [b], TYPES[name][0])}
    build = {**OPERATORS, **SIGNED_ONLY}[operator][0]
    query = session.from_arrow(pa.table(columns)).select(build(qe.col("a"), qe.col("b")).alias("x"))
    return pa.table(query.collect())["x"][-1].as_py()


@pytest.mark.parametrize("name", TYPES)
def test_division_by_zero(session, name):
    for operator in ("modulo", "int_divide"):
        for value in (0, 1, *limits(name)):
            with pytest.raises(ValueError, match=FAILS[operator]):
                one(session, name, operator, value, 0)


@pytest.mark.parametrize("name", SIGNED)
def test_the_smallest_value(session, name):
    least, greatest = limits(name)
    assert one(session, name, "modulo", least, -1) == 0
    assert one(session, name, "int_divide", least + 1, -1) == greatest
    assert one(session, name, "int_divide", least, 1) == least
    assert one(session, name, "abs", least + 1) == greatest
    for operator in ("int_divide", "abs", "negate", "multiply"):
        with pytest.raises(ValueError, match=FAILS[operator]):
            one(session, name, operator, least, -1)
    for operator, value in (("add", greatest), ("subtract", least)):
        with pytest.raises(ValueError, match=FAILS[operator]):
            one(session, name, operator, value, 1)


@pytest.mark.parametrize("name", TYPES)
def test_shifts_by_the_width_and_more(session, name):
    least, greatest = limits(name)
    bits = int(name.lstrip("uint"))
    for count in (bits, bits + 1, 100):
        assert one(session, name, "shift_right", greatest, count) == 0
        assert one(session, name, "shift_right", least, count) == 0
        assert one(session, name, "shift_left", 0, count) == 0
        with pytest.raises(ValueError, match=FAILS["shift_left"]):
            one(session, name, "shift_left", 1, count)
    assert one(session, name, "shift_right", least, bits - 1) == (-1 if least else 0)
    if least:
        assert one(session, name, "shift_right", greatest, -1) == 0
        for value, count in ((1, -1), (-1, 1), (1, bits - 1)):
            with pytest.raises(ValueError, match=FAILS["shift_left"]):
                one(session, name, "shift_left", value, count)


@pytest.mark.parametrize(("operator", "name"), PAIRS)
def test_any_value_can_lie_under_a_null(session, name, operator):
    """A cast leaves what does not fit its type under a null, such as the smallest BIGINT in an INTEGER."""
    build = {**OPERATORS, **SIGNED_ONLY, **DIVIDE}[operator][0]
    edges = [-(2**63), -(2**63) + 1, 2**63 - 1, 2**62, -(2**31), 2**32, -1, 0, 64, 300]
    pairs = [(x, y) for x in edges for y in edges]
    a, b = array([x for x, _ in pairs] + [6], [False] * 100 + [True], pa.int64(), 0), [y for _, y in pairs] + [2]
    for hidden_b in (True, False):
        # The second operand is null as well, or a number that fits, among them -1.
        if hidden_b:
            right = array(b, [False] * 100 + [True], pa.int64(), 0)
        else:
            right = pa.array([-1 if name[0] == "i" else 1] * 100 + [2], pa.int64())
        table = pa.table({"a": a, "b": right})
        target = TYPES[name][1]
        x = build(qe.col("a").cast(target), qe.col("b").cast(target)).alias("x")
        out = pa.table(session.from_arrow(table).select(x).collect())["x"].to_pylist()
        assert out[:100] == [None] * 100 and out[100] is not None


WIDENS = [("int8", "int64"), ("int64", "int8"), ("uint8", "int64"), ("int32", "int64"), ("uint32", "int64"),
          ("int8", "int16"), ("uint8", "int32"), ("int16", "uint8"), ("uint16", "uint8"), ("uint8", "uint32")]  # fmt: skip


@pytest.mark.parametrize(("left", "right"), WIDENS)
@pytest.mark.parametrize("operator", [name for name in OPERATORS if name not in UNARY])
def test_operands_of_two_types(session, left, right, operator):
    """The result has the wider type, and so has what a shift or a sum has room for."""
    build, model = OPERATORS[operator]
    rng = random.Random(f"{left} {right} {operator}")
    a, b = operands(rng, left), operands(rng, right)
    if operator.startswith("shift"):
        # Counts around the width of each type, and few that are out of any range.
        b = [rng.choice([0, 1, 5, 7, 8, 15, 16, 31, 32, 62, 63, 64]) for _ in b]
    result = session.from_arrow(pa.table({"a": pa.array(a[:1], TYPES[left][0]), "b": pa.array(b[:1], TYPES[right][0])}))
    name = result.select(build(qe.col("a"), qe.col("b")).alias("x")).schema.fields[0].type
    wide = next((n for n in (left, right) if TYPES[n][1] == name), "int64")
    assert operator in ("less", "less_equal", "equal", "not_equal") or TYPES[wide][1] == name
    want = [model(x, y, wide) for x, y in zip(a, b, strict=True)]
    valid = [w is not None for w in want]
    table = pa.table({"a": array(a, valid, TYPES[left][0], 3), "b": array(b, [True] * ROWS, TYPES[right][0], 3)})
    out = pa.table(session.from_arrow(table).select(build(qe.col("a"), qe.col("b")).alias("x")).collect())
    assert out["x"].to_pylist() == want[3:]
    if not all(valid):
        row = valid.index(False)
        table = pa.table({"a": pa.array([a[row]], TYPES[left][0]), "b": pa.array([b[row]], TYPES[right][0])})
        with pytest.raises((ValueError, OverflowError, ArithmeticError, RuntimeError)):
            session.from_arrow(table).select(build(qe.col("a"), qe.col("b")).alias("x")).collect()


@pytest.mark.parametrize(
    ("expression", "values", "arrow", "expected"),
    [
        ("v << 5", [4, 200], "uint8", [128, 6400]),
        ("v << 8", [4, 200], "uint8", [1024, 51200]),
        ("v << 4", [2**30, 1], "int32", [2**34, 16]),
        ("v >> 8", [-5, 5, -128], "int8", [-1, 0, -1]),
        ("v >> 32", [-7, 7], "int32", [-1, 0]),
        ("v >> 64", [-7, 7], "int32", [0, 0]),
        ("v % 300", [-128, 127], "int8", [-128, 127]),
        ("v * 1000", [-128, 127], "int8", [-128000, 127000]),
        ("v & 511", [-1, 5], "int8", [511, 5]),
        ("v // -1", [-128, 127], "int8", [128, -127]),
    ],
)
def test_literals_in_sql_are_wide(session, expression, values, arrow, expected):
    session.register("narrow", pa.table({"v": pa.array(values, TYPES[arrow][0])}))
    assert pa.table(session.sql(f"SELECT {expression} AS x FROM narrow").collect())["x"].to_pylist() == expected


@pytest.mark.parametrize("to", [*TYPES, "float64"])
@pytest.mark.parametrize("name", TYPES)
def test_casts(session, name, to):
    rng = random.Random(f"{name} {to}")
    target = qe.Type.float64 if to == "float64" else TYPES[to][1]
    model = (lambda a, b, t: float(a)) if to == "float64" else (lambda a, b, t: fits(a, to))
    check(session, rng, name, lambda a, b: a.cast(target), model, unary=True)
    values = operands(rng, name)
    some = [rng.random() < 0.8 for _ in values]
    table = pa.table({"a": array(values, some, TYPES[name][0], 5)})
    out = pa.table(session.from_arrow(table).select(qe.col("a").try_cast(target).alias("x")).collect())
    assert out["x"].to_pylist() == [model(v, 0, name) if s else None for v, s in zip(values[5:], some[5:], strict=True)]


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("i % 2", lambda i: i % 2),
        ("i // 7 * 7 + i % 7", lambda i: i),
        ("abs(3 - i)", lambda i: abs(3 - i)),
        ("(i & 6) | (i << 3)", lambda i: (i & 6) | (i << 3)),
        ("~(-i)", lambda i: i - 1),
        ("CAST(i AS SMALLINT) % CAST(5 AS TINYINT)", lambda i: i % 5),
    ],
)
def test_in_sql(session, expression, expected):
    n = 5_000
    session.register("numbers", pa.table({"i": pa.array(range(n), pa.int32())}))
    values = [expected(i) for i in range(n)]
    query = f"SELECT sum({expression}) AS s, count(*) FILTER (WHERE {expression} = 4) AS c FROM numbers"
    assert pa.table(session.sql(query).collect()).to_pylist() == [{"s": sum(values), "c": values.count(4)}]
    query = f"SELECT {expression} AS x FROM numbers WHERE i % 3 = 1"
    assert pa.table(session.sql(query).collect())["x"].to_pylist() == values[1::3]
