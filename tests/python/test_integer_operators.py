# SPDX-License-Identifier: MIT
"""Operators on whole numbers at the ends of each type, and their errors. tests/sql_templates/integers.py has all pairs of numbers."""

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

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


OPERATORS = {
    "add": lambda a, b: a + b,
    "subtract": lambda a, b: a - b,
    "multiply": lambda a, b: a * b,
    "modulo": lambda a, b: a % b,
    "int_divide": lambda a, b: a.int_divide(b),
    "less": lambda a, b: a < b,
    "less_equal": lambda a, b: a <= b,
    "equal": lambda a, b: a == b,
    "not_equal": lambda a, b: a != b,
    "and": lambda a, b: a.bitwise_and(b),
    "or": lambda a, b: a.bitwise_or(b),
    "xor": lambda a, b: a.bitwise_xor(b),
    "not": lambda a, b: a.bitwise_not(),
    "shift_left": lambda a, b: a.shift_left(b),
    "shift_right": lambda a, b: a.shift_right(b),
    "abs": lambda a, b: a.abs(),
    "sign": lambda a, b: a.sign(),
}
SIGNED_ONLY = {"negate": lambda a, b: -a}
DIVIDE = {"divide": lambda a, b: a / b}
# Every operator with every type that has it: only signed numbers have a negative.
PAIRS = [
    (operator, name)
    for operator in [*OPERATORS, *SIGNED_ONLY, *DIVIDE]
    for name in TYPES
    if operator not in SIGNED_ONLY or name[0] == "i"
]


def array(values, valid, arrow, skip):
    """The values with a bitmap that hides some of them but leaves them in storage."""
    data = pa.array(values, arrow).buffers()[1]
    bitmap = None if all(valid) else pa.array(valid).buffers()[1]
    return pa.Array.from_buffers(arrow, len(values), [bitmap, data]).slice(skip)


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        yield opened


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
    build = {**OPERATORS, **SIGNED_ONLY}[operator]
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
    build = {**OPERATORS, **SIGNED_ONLY, **DIVIDE}[operator]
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
