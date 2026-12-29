"""The answer to a program, from the core that the checker in C++ prints (README.md) and Arrow tables for its inputs."""
from __future__ import annotations

from fractions import Fraction

import pyarrow as pa

from .core import Aggregate, Expr, Lines, Members, Pick, Rows, Table
from .tables import Program
from .values import ProgramFails, Type, fits, to_float

__all__ = ["ProgramFails", "answer"]

ARROW = {"bool": pa.bool_(), "int": pa.int64(), "float": pa.float64(), "text": pa.string(), "instant": pa.timestamp("ns", "UTC")}


def answer(core: list[dict], data: dict[str, pa.Table]) -> pa.Table:
    """The rows of the last table of a program, or `ProgramFails`."""
    tables = read(core)
    rows = Program({table.name: rows_of(table, data[table.name]) for table in tables if table.kind == "input"}).rows(tables[-1])
    columns = tables[-1].columns
    return pa.table([pa.array([row.values[name] for row in rows], pa.int64() if kind.name == "instant" else ARROW[kind.name]).cast(ARROW[kind.name])
                     for name, kind in columns.items()], schema=pa.schema([pa.field(name, ARROW[kind.name], kind.optional) for name, kind in columns.items()]))


def rows_of(table: Table, data: pa.Table) -> list[dict]:
    """The rows of an input, with the columns that the program reads."""
    if missing := table.columns.keys() - data.column_names:
        raise ProgramFails(f"the table {table.name} has no column {min(missing)}")
    found = {name: values(f"{table.name}.{name}", kind, data.column(name)) for name, kind in table.columns.items()}
    return [{name: column[at] for name, column in found.items()} for at in range(len(data))]


def holds(kind: Type, have: pa.DataType) -> bool:
    """Whether every value of a column has the same value in the type of the program. One that is too large is an error of its own."""
    if kind.name == "float":
        return pa.types.is_floating(have) or pa.types.is_integer(have) and have.bit_width <= 32
    return {"bool": pa.types.is_boolean, "int": pa.types.is_integer, "text": pa.types.is_string,
            "instant": lambda t: pa.types.is_timestamp(t) and t.tz is not None}[kind.name](have)


def values(name: str, kind: Type, column: pa.ChunkedArray) -> list:
    if not holds(kind, column.type):
        raise ProgramFails(f"{name} is {column.type} in the data, which is no {kind}")
    if kind.name == "instant":
        ticks = {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}[column.type.unit]
        found = [None if value is None else value * ticks for value in column.cast(pa.int64()).to_pylist()]
    else:
        found = column.to_pylist()
    if None in found and not kind.optional:
        raise ProgramFails(f"a value of {name} is missing")
    return [None if value is None else to_float(value) if kind.name == "float" else fits(value, kind) for value in found]


def read(core: list[dict]) -> list[Table]:
    """The printed tables in the forms of `core.py`, without those that the last one does not need. A column or step that nobody reads is
    left out too, because an error in it does not count (6.6). So this goes from the last table to the first one."""
    kinds = {"input": "input", "rows": "each", "groups": "group", "one": "one"}
    tables = [Table(table["name"], kinds[table["kind"]], {}) for table in core]
    needed: dict[int, set[int]] = {len(core) - 1: set(range(len(core[-1]["columns"])))}  # The places of the columns that are read.
    for at in reversed(range(len(core))):
        if at in needed:
            Reader(core, tables, needed, at).fill()
    return [table for at, table in enumerate(tables) if at in needed]


class Reader:
    """Fills one table."""
    def __init__(self, core: list[dict], tables: list[Table], needed: dict[int, set[int]], at: int):
        self.core, self.tables, self.needed, self.at = core, tables, needed, at
        self.printed, self.made = core[at], tables[at]
        self.steps: set[int] = set()

    def fill(self) -> None:
        printed, made = self.printed, self.made
        name = [column["name"] for column in printed["columns"]]
        order = [*([printed["time"]] if "time" in printed else []), *printed["ties"]]
        made.seen = made.lines = Lines([name[i] for i in printed["series"]], [(name[i], False) for i in order], Type("instant") if printed["clock"] else None)
        keys = printed["keys"] if made.kind == "group" else []
        columns = sorted(self.needed[self.at] | {*printed["series"], *order, *keys})
        made.columns = {name[i]: type_of(printed["columns"][i]) for i in columns}
        if made.kind == "input":
            return
        made.sources, made.key = [self.reads(printed["source"])], [name[i] for i in keys]
        made.keys = [(name[i], self.expr(printed["columns"][i]["value"], 0)) for i in keys]
        whose = None if made.kind in ("group", "one") else 0
        values = [(name[i], self.expr(printed["columns"][i]["value"], whose)) for i in columns if i not in keys]
        steps = []
        for i in reversed(range(len(printed["steps"]))):
            if i in self.steps and "value" in printed["steps"][i]:
                steps.append((f"step {i}", self.expr(printed["steps"][i]["value"], whose)))
        made.roles = [*reversed(steps), *values]

    def reads(self, table: int, column: int | None = None) -> Table:
        self.needed.setdefault(table, set())
        if column is not None:
            self.needed[table].add(column)
        return self.tables[table]

    def column(self, printed: dict, table: int, whose) -> Expr:
        self.reads(table, printed["column"])
        return Expr("column", type_of(printed), [], (whose, self.core[table]["columns"][printed["column"]]["name"]))

    def expr(self, e: dict, whose) -> Expr:
        """`whose` is the row that `source` reads: 0 for the source row, "member" inside of an aggregate, and None for a group itself."""
        op, kind = e["op"], type_of(e)
        if op == "literal":
            return Expr("value", kind, [], literal(e["text"], kind))
        if op == "source":
            if whose is not None:
                return self.column(e, self.printed["source"], whose)
            return Expr("pick", kind, [self.column(e, self.printed["source"], "member")], Pick("first", Members("member")))  # A key: all have it.
        if op == "step":
            self.steps.add(e["step"])
            return Expr("column", kind, [], ("own", f"step {e['step']}"))
        if op == "found":
            lookup = self.printed["steps"][e["step"]]["lookup"]
            row, table = f"row of step {e['step']}", lookup["table"]
            series = [self.core[table]["columns"][i]["name"] for i in self.core[table]["series"]]
            rows = Rows(row, self.reads(table), list(zip(series, [self.expr(key, whose) for key in lookup["keys"]], strict=True)),
                        [("through" if lookup["through"] else "before", self.expr(lookup["upper"], whose))])
            return Expr("pick", kind, [self.column(e, table, row)], Pick("last", rows))
        if op in ("count", "min", "max"):
            return Expr("aggregate", kind, [self.expr(part, "member") for part in e.get("parts", [])], Aggregate(op, Members("member")))
        return Expr(op, kind, [self.expr(part, whose) for part in e["parts"]])


def type_of(printed: dict) -> Type:
    return Type(printed["type"], printed["optional"])


def literal(text: str, kind: Type):
    if kind.name == "bool":
        return text == "true"
    if kind.name in ("int", "float"):
        number = Fraction(text.replace("_", ""))
        return to_float(number) if kind.name == "float" else fits(int(number), kind)
    if kind.name == "text":
        return text
    raise NotImplementedError(f"a literal of the type {kind.name}")
