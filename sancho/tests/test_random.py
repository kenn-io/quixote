"""Random programs: both backends give the same rows, and later data change nothing that was known before."""
import math
import random

import pyarrow.parquet as pq
import pytest

import quixote as qe
from sancho.check import check
from sancho.compile import Compiler, Unsupported
from sancho.core import Column, walk
from sancho.data import RunError
from sancho.reference import Reference
from sancho.syntax import SanchoError

from .later import changed_after, known_rows, some_moment
from .random_edges import EdgeWriter, edge_data, spoiled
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


def needed(program, name: str) -> dict:
    """The columns of each table that the result depends on. Quixote computes no others, so it misses an error in them."""
    found: dict = {}

    def ask(table, names) -> None:
        new = set(names) - found.setdefault(table, set())
        first = not found[table] and table not in asked
        asked.add(table)
        found[table] |= new
        if table.kind == "union":
            for source in table.sources:
                ask(source, new)
        elif table.kind != "input":
            always = [*table.where, *(e for _, e in table.keys), table.split, *(e for _, _, e, _ in table.roles), *table.having, *(e for e, _ in table.sort),
                      *(e for e, _ in table.expects), *((table.grid.begin, table.grid.stop) if table.grid else ())] if first else []
            if first:
                ask(table, table.first[1] if table.first else [])
                for source in table.sources:
                    ask(source, [])
            for value in [*always, *(value for column, value in table.equations if column in new)]:
                for part in walk(value) if value is not None else ():
                    line = getattr(part, "line", None) or getattr(getattr(part, "picked", None), "line", None)
                    if getattr(line, "table", None) is not None:
                        ask(line.table, [column for column, _ in line.keys])
                    if isinstance(part, Column):
                        row = part.row
                        ask(table if row.kind == "own" else table.sources[row.index] if row.kind == "source" else row.table, [part.name])

    asked: set = set()
    ask(program.names[name], program.names[name].result)
    return found


def compare(program, tables, given=None, session=None) -> None:
    """Both backends give the same rows in the same order, or both fail. Only what the compiler says it cannot do is skipped."""
    name = list(program.names)[-1]

    def interpret(**options):
        try:
            return Reference(program, tables, **options).run(name)
        except RunError as error:
            return error

    want = interpret()
    try:
        got = Compiler(program, given or tables, session=session).run(name)
    except Unsupported:
        return
    except RunError as error:
        got = error
    if isinstance(want, RunError) and not isinstance(got, RunError):
        want = interpret(only=needed(program, name))
    if isinstance(want, RunError) or isinstance(got, RunError):
        assert isinstance(want, RunError) and isinstance(got, RunError), f"only one fails: {want if isinstance(want, RunError) else got}"
        return
    assert got.schema == want.schema
    assert_same(got.to_pylist(), want.to_pylist())


@pytest.mark.parametrize("seed", range(150))
def test_both_backends(seed):
    compare(accepted(seed), data(random.Random(seed)))


@pytest.mark.parametrize("seed", range(120))
def test_both_backends_at_the_edges(seed, tmp_path):
    """Numbers, dates and orders at their limits, in each form that an input can have, and sometimes with data that do not fit."""
    try:
        program = check(EdgeWriter(random.Random(seed)).program())
    except SanchoError:
        pytest.skip("the checker refuses this program")
    pick = random.Random(seed)
    tables = edge_data(pick)
    if pick.random() < .1:
        tables = spoiled(pick, tables)
    given, session = dict(tables), qe.Session()
    for name, table in tables.items():
        form = pick.choice(["arrow", "query", "parquet"])
        if form == "query":
            session.register(name, table)
            given[name] = session.sql(f"FROM {name}")
        elif form == "parquet":
            pq.write_table(table, tmp_path / f"{name}.parquet")
            given[name] = [str(tmp_path / f"{name}.parquet")]
    compare(program, tables, given, session)


@pytest.mark.parametrize("writer, make, seed", [*((Writer, data, seed) for seed in range(1000, 1060)), *((EdgeWriter, edge_data, seed) for seed in range(60))],
                         ids=lambda value: getattr(value, "__name__", str(value)))
def test_nothing_known_changes_later(writer, make, seed):
    try:
        program = check(writer(random.Random(seed)).program())
    except SanchoError:
        pytest.skip("the checker refuses this program")
    pick = random.Random(seed)
    tables = make(pick)
    moment = some_moment(program, tables, pick)
    if moment is None:
        return
    others = changed_after(program, tables, moment, pick)
    for name, table in program.names.items():
        if table.kind != "input" and table.status == "timed":
            try:
                assert_same(*(known_rows(table, Compiler(program, d).run(name), moment) for d in (tables, others)))
            except RunError:
                continue  # Another test compares the errors.
