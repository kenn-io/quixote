"""Random programs: both backends give the same rows, and later data change nothing that was known before."""
import math
import random

import pytest

from sancho.check import check
from sancho.compile import Compiler, Unsupported
from sancho.data import RunError
from sancho.reference import Reference
from sancho.syntax import SanchoError

from .later import changed_after, known_rows, some_moment
from .random_programs import Writer, data


def accepted(seed: int):
    try:
        return check(Writer(random.Random(seed)).program())
    except SanchoError:
        pytest.skip("the checker refuses this program")


def assert_same(left: list[dict], right: list[dict]) -> None:
    assert len(left) == len(right)
    for a, b in zip(left, right):
        for name, x in a.items():
            y = b[name]
            assert x == y or isinstance(x, float) and isinstance(y, float) and (x != x and y != y or math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-9)), (name, a, b)


@pytest.mark.parametrize("seed", range(150))
def test_both_backends(seed):
    program = accepted(seed)
    name, tables = list(program.names)[-1], data(random.Random(seed))
    try:
        want = Reference(program, tables).run(name)
        got = Compiler(program, tables).run(name)
    except (RunError, Unsupported):
        return
    assert got.schema == want.schema
    assert_same(got.to_pylist(), want.to_pylist())  # In order.


@pytest.mark.parametrize("seed", range(1000, 1060))
def test_nothing_known_changes_later(seed):
    program, pick = accepted(seed), random.Random(seed)
    tables = data(pick)
    moment = some_moment(program, tables, pick)
    if moment is None:
        return
    others = changed_after(program, tables, moment, pick)
    for name, table in program.names.items():
        if table.kind != "input" and table.status == "timed":
            assert_same(*(known_rows(table, Compiler(program, d).run(name), moment) for d in (tables, others)))
