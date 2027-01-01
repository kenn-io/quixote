"""The answer to a program, from the core that the checker in C++ prints (README.md) and Arrow tables for its inputs."""
from __future__ import annotations

from decimal import Context, Decimal
from fractions import Fraction
import re

import pyarrow as pa

from .core import Aggregate, Expr, Lines, Members, Own, Pick, Rows, Table
from .tables import Program
from .values import NeverMissing, ProgramFails, Type, Unsettled, fits, to_float

__all__ = ["NeverMissing", "ProgramFails", "Unsettled", "answer"]

ARROW = {"bool": pa.bool_(), "int": pa.int64(), "float": pa.float64(), "text": pa.string(), "instant": pa.timestamp("ns", "UTC"),
         "date": pa.date32(), "time_of_day": pa.time64("ns"), "duration": pa.duration("ns")}
STORED = {"instant": pa.int64(), "date": pa.int32(), "time_of_day": pa.int64(), "duration": pa.int64()}  # As which whole numbers their values are computed.


def answer(core: list[dict], data: dict[str, pa.Table]) -> pa.Table:
    """The rows of the last table of a program, or `ProgramFails`."""
    # Two files can each have an input of one name, with the columns that they need. Here each is a table of its own.
    named = {f"{printed['name']} {at}": printed["name"] for at, printed in enumerate(core)}
    core = [{**printed, "name": name} for name, printed in zip(named, core)]
    tables = read(core)
    inputs = {table.name: data[named[table.name]] for table in tables if table.kind == "input"}
    for printed in core:
        if printed["name"] in inputs:
            must_fit(printed, inputs[printed["name"]])
    program = Program({table.name: rows_of(table, inputs[table.name]) for table in tables if table.kind == "input"})
    for table in tables:  # An error counts also in a table that is needed, but of which nobody asks for a row.
        rows = program.rows(table)
    if program.open:
        raise Unsettled(program.open)
    columns = tables[-1].columns
    return pa.table([array([row.values[name] for row in rows], kind) for name, kind in columns.items()],
                    schema=pa.schema([pa.field(name, arrow(kind), kind.optional) for name, kind in columns.items()]))


def arrow(kind: Type) -> pa.DataType:
    return pa.decimal128(kind.precision, kind.scale) if kind.name == "decimal" else ARROW[kind.name]


def array(values: list, kind: Type) -> pa.Array:
    if kind.name == "decimal":
        values = [None if value is None else Decimal(int(value * 10**kind.scale)).scaleb(-kind.scale, Context(prec=40)) for value in values]
    return pa.array(values, STORED.get(kind.name) or arrow(kind)).cast(arrow(kind))


def must_fit(printed: dict, data: pa.Table) -> None:
    """Every column that the program declares has to be there with a type that fits, also if nobody reads it. Its values do not matter then."""
    for column in printed["columns"]:
        name, kind = column["name"], type_of(column)
        if name not in data.column_names:
            raise ProgramFails(f"the table {printed['name']} has no column {name}")
        # The type "null" says nothing about the values, and another one only if there is a value. But a type that allows none to be missing has to fit.
        have = data.schema.field(name).type
        if not holds(kind, have) and not pa.types.is_null(have) and not (kind.optional and data.column(name).null_count == len(data)):
            raise ProgramFails(f"{printed['name']}.{name} is {data.schema.field(name).type} in the data, which is no {kind}")


def rows_of(table: Table, data: pa.Table) -> list[dict]:
    """The rows of an input, with the columns that the program reads."""
    found = {name: values(f"{table.name}.{name}", kind, data.column(name)) for name, kind in table.columns.items()}
    return [{name: column[at] for name, column in found.items()} for at in range(len(data))]


def holds(kind: Type, have: pa.DataType) -> bool:
    """Whether every value of a column has the same value in the type of the program. One that is too large is an error of its own."""
    if kind.name == "float":
        return pa.types.is_floating(have) or pa.types.is_integer(have) and have.bit_width <= 32
    if kind.name == "decimal":
        whole = kind.precision - kind.scale
        if pa.types.is_integer(have):
            return whole >= {8: 3, 16: 5, 32: 10, 64: 20 if pa.types.is_unsigned_integer(have) else 19}[have.bit_width]
        return pa.types.is_decimal(have) and have.scale <= kind.scale and have.precision - have.scale <= whole
    return {"bool": pa.types.is_boolean, "int": pa.types.is_integer, "text": pa.types.is_string,
            "instant": lambda t: pa.types.is_timestamp(t) and t.tz is not None, "date": pa.types.is_date, "time_of_day": pa.types.is_time, "duration": lambda t: pa.types.is_duration(t) or t == pa.month_day_nano_interval()}[kind.name](have)


def values(name: str, kind: Type, column: pa.ChunkedArray) -> list:
    if column.null_count == len(column):
        found = [None] * len(column)
    elif kind.name == "date":
        found = column.cast(pa.date32()).cast(pa.int32()).to_pylist()
    elif column.type == pa.month_day_nano_interval():  # What DuckDB has. The difference of two times has no months.
        found = [None if value is None else value.days * 86_400 * 10**9 + value.nanoseconds for value in column.to_pylist()]
    elif kind.name in ("instant", "time_of_day", "duration"):
        ticks = {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}[column.type.unit]
        found = [None if value is None else value * ticks for value in column.cast(pa.int32() if column.type.bit_width == 32 else pa.int64()).cast(pa.int64()).to_pylist()]
    else:
        found = column.to_pylist()
    if None in found and not kind.optional:
        raise ProgramFails(f"a value of {name} is missing")
    return [None if value is None else to_float(value) if kind.name == "float" else fits(Fraction(value) if kind.name == "decimal" else value, kind) for value in found]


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
        self.before_rows = False  # Whether an expression is computed before the steps are, as a condition is.

    def fill(self) -> None:
        printed, made = self.printed, self.made
        name = [column["name"] for column in printed["columns"]]
        order = [*([printed["time"]] if "time" in printed else []), *printed["ties"]]
        made.seen = made.lines = Lines([name[i] for i in printed["series"]], [(name[i], False) for i in order], type_of(printed["columns"][printed["time"]]) if printed["clock"] else None)
        made.timed, made.delay, made.period = "time" in printed, printed.get("delay", 0), period_of(printed)
        keys = printed["keys"] if made.kind == "group" else []
        columns = sorted(self.needed[self.at] | {*printed["series"], *order, *keys, *printed.get("for_each", [])})
        made.columns = {name[i]: type_of(printed["columns"][i]) for i in columns}
        if made.kind == "input":
            return
        made.sources, made.key = [self.reads(printed["source"])], [name[i] for i in keys]
        made.keys = [(name[i], self.expr(printed["columns"][i]["value"], 0)) for i in keys]
        whose = None if made.kind in ("group", "one") else 0
        self.before_rows = True
        made.where = [self.expr(e, 0) for e in printed.get("where", [])]
        self.before_rows = False
        # The rows are sorted by the roles first. Everything else can look at other rows.
        values = [(name[i], self.expr(printed["columns"][i]["value"], whose)) for i in columns if i not in keys]
        made.having = [self.expr(e, whose) for e in printed.get("having", [])]
        made.sort = [(self.expr(e, whose), down) for e, down in printed.get("sort", [])]
        made.sorted = "sorted" in printed
        if "first" in printed:
            made.first = printed["first"], [name[i] for i in printed["for_each"]]
        steps = []
        for i in reversed(range(len(printed["steps"]))):
            if i in self.steps and "value" in printed["steps"][i]:
                steps.append((f"step {i}", self.expr(printed["steps"][i]["value"], whose)))
        roles = {name[i] for i in [*printed["series"], *order]}
        made.roles = [value for value in values if value[0] in roles]
        made.equations = [*reversed(steps), *(value for value in values if value[0] not in roles)]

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
        if op == "missing":
            return Expr("value", kind)
        if op == "source":
            return self.column(e, self.printed["source"], whose)
        if op == "key":
            return Expr("column", kind, [], ("own", self.printed["columns"][e["key"]]["name"]))
        if op == "step":
            if self.before_rows:
                return Expr("line", kind, [self.expr(self.printed["steps"][e["step"]]["value"], whose)])
            self.steps.add(e["step"])
            return Expr("column", kind, [], ("own", f"step {e['step']}"))
        if op == "found":
            lookup = self.printed["steps"][e["step"]]["lookup"]
            row, table = f"row of step {e['step']}", lookup["table"]
            if "many" in lookup:
                return self.column(e, table, row)  # An aggregate goes along them.
            by_key = lookup["by"] == "key"
            series = [self.core[table]["columns"][i]["name"] for i in self.core[table]["keys" if by_key else "series"]]
            self.needed.setdefault(table, set()).update(self.core[table]["keys"] if by_key else [])
            rows = Rows(row, self.reads(table), list(zip(series, [self.expr(key, whose) for key in lookup["keys"]], strict=True)),
                        [(word, self.expr(bound, whose)) for word, bound in lookup["cut"]])
            return Expr("pick", kind, [self.column(e, table, row)], Pick("key" if by_key else "last", rows))
        if op == "floor" and len(e["parts"]) > 1 and type_of(e["parts"][1]).name == "period":
            period, *zone = [literal(part["text"], type_of(part)) for part in e["parts"][1:]]
            return Expr("floor_zoned", kind, [self.expr(e["parts"][0], whose)], (period, *zone)) if zone else Expr("floor_date", kind, [self.expr(e["parts"][0], whose)], period)
        if op in ("date", "midnight", "instant", "time_of_day"):  # The zone is the last part.
            return Expr("date_in" if op == "date" else op, kind, [self.expr(part, whose) for part in e["parts"][:-1]], e["parts"][-1]["text"])
        if op == "floor" and kind.name == "instant":
            return Expr("floor_instant", kind, [self.expr(e["parts"][0], whose)], int(e["parts"][1]["text"]))
        if op == "round" and len(e["parts"]) == 2:
            return Expr("round_to", kind, [self.expr(e["parts"][0], whose)], int(e["parts"][1]["text"]))
        if op in ("prior", "next"):
            return Expr("shift", kind, [self.expr(e["parts"][0], whose)], e["distance"] if op == "prior" else -e["distance"])
        if op in ("count", "any", "every", "sum", "mean", "min", "max", "quantile", "std", "corr", "first", "last", "time_mean", "arg_min", "arg_max"):
            line = self.along(e, whose) if "along" in e else Members("member")
            inside = whose if "along" in e else "member"  # Along rows of this table each of them becomes the current one. Beside others it stays.
            condition = self.expr(e["where"], inside) if "where" in e else None
            return Expr("aggregate", kind, [self.expr(part, inside) for part in e.get("parts", [])], Aggregate(op, line, condition, isinstance(line, Own), {"quantile": Fraction(repr(float(e["q"])))} if op == "quantile" else {"distinct": e.get("distinct", False)}))
        return Expr("missing" if op == "is_missing" else op, kind, [self.expr(part, whose) for part in e["parts"]])


    def along(self, e: dict, whose) -> Own | Rows:
        if e["along"] == "rows of step":
            lookup = self.printed["steps"][e["step"]]["lookup"]
            table = lookup["table"]
            series = [self.core[table]["columns"][i]["name"] for i in self.core[table]["series"]] if lookup["keys"] else []
            return Rows(f"row of step {e['step']}", self.reads(table), list(zip(series, [self.expr(key, whose) for key in lookup["keys"]], strict=True)),
                        [(word, self.expr(bound, whose)) for word, bound in lookup["cut"]], self.expr(lookup["where"], whose) if "where" in lookup else None, valid=lookup.get("valid", False))
        way, *of = e["along"].split(" ", 1)
        if way == "within":
            return Own("walked", way, within=[self.expr(peer, whose) for peer in e["within"]])
        if of == ["time"]:
            return Own("walked", way, span=e["length"])
        return Own("walked", way, count=e.get("length"), full=of == ["rows"] and way == "last")


def type_of(printed: dict) -> Type:
    name, _, zone = printed["type"].partition(" in ")
    name, *digits = re.findall(r"\w+", name)
    return Type(name, printed["optional"], *map(int, digits), **({"zone": zone.strip('"')} if zone else {}))


def period_of(printed: dict) -> tuple[int, int, str] | None:
    """The months, the days and the time zone of the periods that the times of a table begin."""
    if "period" not in printed:
        return None
    length, zone = printed["period"]
    return (*literal(length, Type("period")), zone)


def literal(text: str, kind: Type):
    if kind.name == "bool":
        return text == "true"
    if kind.name == "period":
        return tuple(map(int, text.split()))  # Months and days.
    if kind.name in ("int", "decimal", "float", "instant", "duration", "date", "time_of_day"):
        number = Fraction(text.replace("_", ""))
        return to_float(number) if kind.name == "float" else fits(number if kind.name == "decimal" else int(number), kind)
    if kind.name == "text":
        return text
    raise NotImplementedError(f"a literal of the type {kind.name}")
