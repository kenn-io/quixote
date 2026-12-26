"""The example programs give the same rows as hand-written SQL in DuckDB."""
from __future__ import annotations

import datetime as dt
import functools
import math
import re
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest

from sancho.check import check
from sancho.compile import Compiler
from sancho.reference import Reference

from . import samples

duckdb = pytest.importorskip("duckdb")
EXAMPLES = Path(__file__).parent.parent / "examples"
# The small TPC-H data have no order this large and hardly a part this special, so both sides look for something more common.
MORE_COMMON = {"q02": ("15", "25"), "q17": ("MED BOX", "MED BAG"), "q18": ("300", "250"), "q20": ("forest", "f")}
IN_ORDER = {"01_filter_sort_limit", "22_names_without_the_key"}


def plain(value):
    return value.astimezone(dt.timezone.utc) if isinstance(value, dt.datetime) else value


def in_microseconds(table: pa.Table) -> pa.Table:
    """DuckDB has few functions for nanoseconds, and Python has no type for them."""
    kinds = [pa.timestamp("us", "UTC") if pa.types.is_timestamp(f.type) else pa.duration("us") if pa.types.is_duration(f.type) else f.type for f in table.schema]
    return table.cast(pa.schema([pa.field(f.name, kind) for f, kind in zip(table.schema, kinds)]))


def rows_of(table: pa.Table, names: list[str]) -> list[tuple]:
    table = in_microseconds(table)
    return [tuple(plain(row[name]) for name in names) for row in table.to_pylist()]


def order(row: tuple) -> tuple:
    """Floats last, so that rounding cannot reorder the rows."""
    row = [float(value) if isinstance(value, Decimal) else value for value in row]
    parts = [(value is None, isinstance(value, float), str(value) if not isinstance(value, float) else "", value if isinstance(value, float) else 0) for value in row]
    return tuple(sorted(enumerate(parts), key=lambda p: p[1][1]))


def close(a, b) -> bool:
    if a is None and isinstance(b, float) and not math.isfinite(b):
        return True  # Sancho has no value for a division by zero.
    if isinstance(a, dt.timedelta) and isinstance(b, dt.timedelta):
        return a == b
    if isinstance(a, (int, Decimal)) and isinstance(b, (int, Decimal)):
        return a == b
    if isinstance(a, (int, float, Decimal)) and isinstance(b, (int, float, Decimal)):
        a, b = float(a), float(b)
        return a == b or math.isnan(a) and math.isnan(b) or math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9)
    return a == b


def assert_same(got: list[tuple], want: list[tuple], in_order: bool = False) -> None:
    if not in_order:
        got, want = sorted(got, key=order), sorted(want, key=order)
    assert len(got) == len(want)
    for a, b in zip(got, want):
        assert all(map(close, a, b)), (a, b)


def ask_duckdb(sql: str, data: dict[str, pa.Table]):
    with duckdb.connect(config={"threads": 1}) as connection:
        connection.execute("SET TimeZone = 'UTC'")
        for name, table in data.items():
            connection.register(name, in_microseconds(table).append_column("row", pa.array(range(table.num_rows), pa.int64())))
        result = connection.execute(sql)
        return [column[0] for column in result.description], [tuple(map(plain, row)) for row in result.fetchall()]


# The interpreter looks at every pair of an order and a lineitem or a customer for these, so it gets a tenth of the rows.
EVERY_PAIR = {"q04", "q13"}


@functools.cache
def tpch(part: bool = False) -> tuple:
    connection = duckdb.connect(config={"threads": 1})
    try:
        connection.load_extension("tpch")
    except duckdb.Error:
        connection.install_extension("tpch")
        connection.load_extension("tpch")
    connection.execute("CALL dbgen(sf=0.01)")
    if part:
        connection.execute("DELETE FROM lineitem WHERE l_orderkey > 6000; DELETE FROM orders WHERE o_orderkey > 6000; DELETE FROM customer WHERE c_custkey > 300")
    data = {}
    for name in ("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"):
        table = connection.execute(f"SELECT * FROM {name}").to_arrow_table()
        data[name] = table.rename_columns([column.split("_", 1)[1] for column in table.column_names])
    return connection, data


def run_reference(program, data, table: str) -> pa.Table:
    return Reference(program, data).run(table)


def run_quixote(program, data, table: str) -> pa.Table:
    return Compiler(program, data).run(table)


BACKENDS = {"reference": run_reference, "quixote": run_quixote}


@pytest.fixture(params=BACKENDS)
def run(request):
    return BACKENDS[request.param]


def examples(folder: str) -> list:
    return [pytest.param(path, id=path.stem) for path in sorted((EXAMPLES / folder).glob("*.sancho")) if path.stem != "inputs"]


@pytest.mark.parametrize("path", examples("series"))
def test_series(path, run):
    data = samples.research() if path.stem == "13_research" else samples.market()
    names, want = ask_duckdb(path.with_suffix(".sql").read_text(), data)
    program = check(path.read_text(), str(path))
    table = [name for name, info in program.names.items() if set(info.result) == set(names)][-1]
    assert want
    assert_same(rows_of(run(program, data, table), names), want)


@pytest.mark.parametrize("path", examples("select"))
def test_select(path, run):
    program, found = check(path.read_text(), str(path)), 0
    for seed in range(12):
        data = samples.shop(seed)
        names, want = ask_duckdb(path.with_suffix(".sql").read_text(), data)
        assert_same(rows_of(run(program, data, "answer"), names), want, path.stem in IN_ORDER)
        found += len(want)
    assert found


@pytest.mark.parametrize("path", examples("tpch"))
def test_tpch(path, run):
    connection, data = tpch(run is run_reference and path.stem in EVERY_PAIR)
    program, sql = path.read_text(), path.with_suffix(".sql").read_text()
    if path.stem in MORE_COMMON:
        rare, common = MORE_COMMON[path.stem]
        equals = ("== ", "= ") if path.stem == "q02" else ("", "")
        assert equals[0] + rare in program and equals[1] + rare in sql
        program, sql = program.replace(equals[0] + rare, equals[0] + common), sql.replace(equals[1] + rare, equals[1] + common)
    cursor = connection.cursor()
    result = cursor.execute(sql)
    columns, want = [column[0] for column in result.description], [tuple(map(plain, row)) for row in result.fetchall()]
    got = run(check(program, str(path)), data, "answer")
    names = [name if name in got.column_names else "quantity" if name.startswith("sum(") else name.split("_", 1)[1] for name in columns]
    assert want and want != [(None,)]
    assert_same(rows_of(got, names), want, in_order=True)


@pytest.mark.parametrize("path", [*examples("series"), *examples("select")])
def test_the_same_from_two_files(path):
    """Two files with the same private names for their tables. Each means its own, and gives the same rows as the program itself."""
    text = re.sub(r'use "(.*?)"\n', lambda found: (path.parent / found[1]).read_text(), path.read_text())
    program = check(text)
    *others, last = program.names

    def renamed(name: str) -> str:
        """The program with a public name for its last table, and private ones for all others."""
        names = {**{other: f"_{other}" for other in others}, last: name}
        return re.sub(r"(?<![\w.])(" + "|".join(map(re.escape, names)) + r")\b", lambda found: names[found[1]], text)
    files = {"one": renamed("one_result"), "two": renamed("two_result")}
    both = check('use one_result from "one"\nuse two_result from "two"\ninput nothing\n  key id : int', None, files.__getitem__)
    data = samples.research() if path.stem == "13_research" else samples.market() if path.parent.name == "series" else samples.shop(1)
    inputs = {table.name: data[table.name.removesuffix(" of two").removeprefix("_")] for table in both.inputs if table.name != "nothing"}
    both.names |= {name: both.tables[name] for name in ("one_result", "two_result")}
    tables = [run_quixote(program, data, last), *(run_quixote(both, inputs, name) for name in ("one_result", "two_result"))]
    want, *found = ([column.to_pylist() for column in table.columns] for table in tables)  # A column with the name of a table has another one.
    assert found == [want, want]
