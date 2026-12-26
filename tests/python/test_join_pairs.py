"""Joins without an equality test one row of a side against a run of rows of the other side. Here they are compared, with
the order of their rows, with two loops in Python. How the runs are cut depends on the sizes of both sides and of their batches."""
import datetime
import decimal
import itertools
import math
import random

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

DAY = datetime.date(2000, 1, 1)
KINDS = ["inner", "left", "right", "full", "semi", "anti", "right_semi", "right_anti"]
# Rows on the left, rows on the right, and rows in each batch on the right.
SHAPES = {
    "few on the right": (700, 9, 4),
    "as many": (30, 30, 30),
    "more matches than a step keeps": (3000, 20, 20),
    "few on the left": (5, 900, 300),
    "more pairs than a step tests": (3, 20_000, 7000),
    "a batch for each row": (4, 60, 1),
    "one on each side": (1, 1, 1),
}


def number(value):
    """The key of a number in the order of SQL, where NaN is the greatest."""
    return (1, 0) if isinstance(value, float) and math.isnan(value) else (0, value)


def less(a, b):
    return a is not None and b is not None and number(a) < number(b)


def at_most(a, b):
    return a is not None and b is not None and number(a) <= number(b)


CONDITIONS = {
    "a < x": lambda left, right: less(left["a"], right["x"]),
    "a BETWEEN x AND y": lambda left, right: at_most(right["x"], left["a"]) and at_most(left["a"], right["y"]),
    "x BETWEEN a AND b": lambda left, right: at_most(left["a"], right["x"]) and at_most(right["x"], left["b"]),
    "a >= x AND b <> y": lambda left, right: at_most(right["x"], left["a"]) and None not in (left["b"], right["y"]) and number(left["b"]) != number(right["y"]),
    "a < x OR b > y": lambda left, right: less(left["a"], right["x"]) or less(right["y"], left["b"]),
    "a <> x OR b = y": lambda left, right: (None not in (left["a"], right["x"]) and number(left["a"]) != number(right["x"])) or (
        None not in (left["b"], right["y"]) and number(left["b"]) == number(right["y"])),
    "NOT (a <= x) OR y IS NULL": lambda left, right: less(right["x"], left["a"]) or right["y"] is None,
    "a IS DISTINCT FROM x AND a <= y": lambda left, right: at_most(left["a"], right["y"]) and (right["x"] is None or number(left["a"]) != number(right["x"])),
}
TYPES = {
    "integer": (pa.int32(), lambda n: n),
    "tinyint": (pa.int8(), lambda n: n),
    "bigint": (pa.int64(), lambda n: n * 2**58 - (n > 20)),
    "ubigint": (pa.uint64(), lambda n: n * 2**58),
    "double": (pa.float64(), lambda n: [math.nan, math.inf, -math.inf][n % 3] if n % 5 == 0 else n / 4),
    "decimal": (pa.decimal128(12, 2), lambda n: decimal.Decimal(n * 7919).scaleb(-2)),
    "wide decimal": (pa.decimal128(38, 2), lambda n: decimal.Decimal(n) * 10**30),
    "date": (pa.date32(), lambda n: DAY + datetime.timedelta(days=n)),
    "timestamp": (pa.timestamp("us"), lambda n: datetime.datetime(2000, 1, 1) + datetime.timedelta(microseconds=n)),
    "boolean": (pa.bool_(), lambda n: n % 2 == 1),
}


def side(names, rows, kind, seed, nulls=0.1):
    """Rows with a number each, and two columns of the type with small differences."""
    rng = random.Random(seed)
    type_, value = TYPES[kind]
    columns = {name: pa.array([None if rng.random() < nulls else value(rng.randrange(30)) for _ in range(rows)], type_) for name in names[1:]}
    return pa.table({names[0]: pa.array(range(rows), pa.int32()), **columns})


def expected(left, right, how, fits):
    """The numbers of the rows of both sides, in the order of a join."""
    left, right = left.to_pylist(), right.to_pylist()
    pairs = [[j for j, r in enumerate(right) if fits(l, r)] for l in left]
    seen = {j for matches in pairs for j in matches}
    if how in ("semi", "anti"):
        return [(i,) for i, matches in enumerate(pairs) if bool(matches) == (how == "semi")]
    if how in ("right_semi", "right_anti"):
        return [(j,) for j in range(len(right)) if (j in seen) == (how == "right_semi")]
    rows = [(i, j) for i, matches in enumerate(pairs) for j in (matches or ([None] if how in ("left", "full") else []))]
    return rows + ([(None, j) for j in range(len(right)) if j not in seen] if how in ("right", "full") else [])


def batches(table, rows):
    return pa.Table.from_batches(table.to_batches(max_chunksize=rows), table.schema)


def rows_of(result):
    return list(zip(*pa.table(result).to_pydict().values(), strict=True))


@pytest.mark.parametrize("how", KINDS)
@pytest.mark.parametrize("shape", SHAPES)
def test_each_kind_of_join_in_each_shape(shape, how):
    rows, others, batch = SHAPES[shape]
    left, right = side("iab", rows, "integer", 1), side("jxy", others, "integer", 2)
    numbers = {"semi": ["i"], "anti": ["i"], "right_semi": ["j"], "right_anti": ["j"]}.get(how, ["i", "j"])
    condition = (qe.col("a") >= qe.col("x")) & (qe.col("b") != qe.col("y"))
    with make_runtime(cpu_threads=3) as rt, qe.Session(rt) as s:
        query = s.from_arrow(left).join(s.from_arrow(batches(right, batch)), how=how, filter=condition)
        assert rows_of(query.select(*numbers).collect()) == expected(left, right, how, CONDITIONS["a >= x AND b <> y"])


def check_sql(left, right, conditions, batch=50, **runtime):
    """SQL can exchange the sides, so this does not look at the order."""
    with make_runtime(**runtime) as rt, qe.Session(rt) as s:
        s.register("l", left)
        s.register("r", batches(right, batch))
        for condition in conditions:
            result = rows_of(s.sql(f"SELECT i, j FROM l FULL JOIN r ON {condition}").collect())
            matches = expected(left, right, "full", CONDITIONS[condition])
            assert sorted(result, key=str) == sorted(matches, key=str), (condition, left.schema, right.schema, len(left))


@pytest.mark.parametrize("kind", TYPES)
def test_each_type_and_condition(kind):
    conditions = ["a <> x OR b = y"] if kind == "boolean" else CONDITIONS
    for nulls in (0, 0.2):
        for rows, others in ((60, 7), (7, 60)):
            check_sql(side("iab", rows, kind, 3, nulls), side("jxy", others, kind, 4, nulls), conditions)


def test_numbers_of_two_types():
    """The sides of a comparison can have different types, and one of them is then converted."""
    for one, other in itertools.permutations(["tinyint", "integer", "double", "decimal"], 2):
        check_sql(side("iab", 40, one, 5), side("jxy", 30, other, 6), CONDITIONS)


@pytest.mark.parametrize("shape", ["few on the right", "more pairs than a step tests"])
def test_more_pairs_than_memory(shape):
    """The pairs that fit wait for a batch, and there are more than the limit has room for."""
    rows, others, batch = SHAPES[shape]
    left, right = side("iab", rows, "integer", 7), side("jxy", others, "integer", 8)
    check_sql(left, right, ["a < x OR b > y"], batch, cpu_threads=2, memory_limit=8 << 20)
