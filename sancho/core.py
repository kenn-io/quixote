"""The core of Sancho: what a checked program consists of (appendix A of the specification).

The checker writes a program out into these forms. The reference interpreter and the
compiler read nothing else. An expression is always evaluated for a current row of the
table that is being made. That row has its own columns and one or two source rows, or the
members of a group. Aggregates and picks walk rows of a line and bind each to a `Row`.
"""
from __future__ import annotations

import itertools
from collections.abc import Callable
from dataclasses import dataclass, field, replace

INFINITY = float("inf")


@dataclass(frozen=True)
class Type:
    name: str
    precision: int = 0
    scale: int = 0
    zone: str | None = None
    optional: bool = False

    @property
    def base(self) -> Type:
        return replace(self, optional=False)

    def may_miss(self, optional: bool = True) -> Type:
        return replace(self, optional=optional)

    @property
    def is_number(self) -> bool:
        return self.name in ("int", "decimal", "float")

    def __str__(self) -> str:
        size = f"({self.precision}, {self.scale})" if self.name == "decimal" else ""
        zone = f' in "{self.zone}"' if self.zone else ""
        return self.name + size + zone + ("?" if self.optional else "")


BOOL, INT, FLOAT, TEXT = Type("bool"), Type("int"), Type("float"), Type("text")
INSTANT, DURATION, TIME, DATE = Type("instant"), Type("duration"), Type("time_of_day"), Type("date")
PERIOD, MISSING = Type("period"), Type("missing", optional=True)


# Tables

@dataclass
class ColumnInfo:
    name: str
    type: Type
    marked: bool = False  # hindsight


@dataclass(eq=False)
class TableInfo:
    """What the tables below know of a table, and how it is made."""
    name: str
    kind: str  # input, union, row, grid, pair, group, one
    line: int = 0
    columns: dict[str, ColumnInfo] = field(default_factory=dict)
    key: list[str] | None = None  # None if hidden, [] for at most one row
    exactly_one: bool = False
    series: list[str] = field(default_factory=list)
    order: list[tuple[str, bool]] = field(default_factory=list)  # name, down
    clock: Type | None = None
    status: str = "constant"  # constant, timed, open
    delay: int = 0
    multiple: int = 0  # Every time is a whole multiple of this duration, if not 0.
    hindsight: bool = False

    # How it is made, in the order of section 4
    sources: list[TableInfo] = field(default_factory=list)
    aliases: list[str] = field(default_factory=list)
    grid: Grid | None = None
    where: list[Expr] = field(default_factory=list)
    keys: list[tuple[str, Expr]] = field(default_factory=list)
    split: Expr | None = None
    roles: list[tuple[str, str, Expr, bool]] = field(default_factory=list)  # role, name, value, down
    stated_key: bool = False
    equations: list[tuple[str, Expr]] = field(default_factory=list)
    expects: list[tuple[Expr, int]] = field(default_factory=list)  # condition, line of the text
    having: list[Expr] = field(default_factory=list)
    sort: list[tuple[Expr, bool]] = field(default_factory=list)
    first: tuple[int, list[str]] | None = None
    result: list[str] = field(default_factory=list)  # The columns, in their order.
    source_rows: list[Row] = field(default_factory=list)
    time_key: str | None = None  # The group key that is the time.
    keep_all: set[str] = field(default_factory=set)  # Columns that came by `hindsight keep all`.
    definitions: dict[str, Definition] = field(default_factory=dict)
    uses: list[TableInfo] = field(default_factory=list)  # All tables that it reads.
    # What its own rows go along, if `keep only` hides the columns from the tables below.
    walked: tuple[list[str], list[tuple[str, bool]], Type | None] | None = None
    hidden_key: list[str] | None = None
    number: int = field(default_factory=lambda: next(_numbers))  # What tells tables apart: copies of a table with parameters share a name.

    def __repr__(self) -> str:
        return f"<{self.name} {id(self):x}>"

    @property
    def time(self) -> str | None:
        return self.order[0][0] if self.clock else None

    @property
    def own_key(self) -> list[str] | None:
        return self.hidden_key or self.key

    @property
    def own_series(self) -> list[str]:
        """The series that the lines of this table see."""
        return self.walked[0] if self.walked else self.series

    @property
    def own_order(self) -> list[tuple[str, bool]]:
        return self.walked[1] if self.walked else self.order

    @property
    def own_clock(self) -> Type | None:
        return self.walked[2] if self.walked else self.clock

    @property
    def own_time(self) -> str | None:
        return self.own_order[0][0] if self.own_clock else None

    @property
    def is_group(self) -> bool:
        return self.kind in ("group", "one")


@dataclass
class Definition:
    """A `define` or `measure` of a table: a tree that is written out where it is used."""
    name: str
    kind: str  # value, row, measure
    node: object
    reads: set[str] = field(default_factory=set)  # The columns and definitions of the table that it names.


@dataclass
class Grid:
    name: str
    begin: Expr
    stop: Expr
    closed: bool
    step: tuple[int, int] | int  # months and days, or nanoseconds


@dataclass
class Checked:
    """A program that was accepted. `tables` has every table that it needs, `names` those of the program itself."""
    names: dict[str, TableInfo] = field(default_factory=dict)
    parameters: dict[str, tuple[Type, Expr | None]] = field(default_factory=dict)
    tables: dict[str, TableInfo] = field(default_factory=dict)

    @property
    def inputs(self) -> list[TableInfo]:
        return [table for table in self.tables.values() if table.kind == "input"]


# Rows and lines of rows

_numbers = itertools.count(1)


@dataclass(eq=False)
class Row:
    """A row that an expression reads: the current one, one of its sources, or one that is walked."""
    kind: str  # own, source, bound
    table: TableInfo | None = None
    index: int = 0
    number: int = field(default_factory=lambda: next(_numbers))


OWN = Row("own")


class Line:
    row: Row


@dataclass(eq=False)
class Members(Line):
    """The members of a group."""
    row: Row


@dataclass(eq=False)
class Own(Line):
    """Rows of the table that is being made."""
    row: Row
    way: str  # last, next, history, within
    rows: int | None = None
    span: int | tuple[int, int] | None = None
    full: bool = False
    within: list[Expr] = field(default_factory=list)


@dataclass(eq=False)
class Rows(Line):
    """Rows of a table above, in its order."""
    row: Row
    table: TableInfo
    keys: list[tuple[str, Expr]] = field(default_factory=list)  # The column is the same as the value.
    cut: list[tuple[str, Expr]] = field(default_factory=list)  # from, after, before, through, at, known
    condition: Expr | None = None
    last: tuple[int, bool] | None = None


# Expressions

class Expr:
    type: Type

    def parts(self) -> list[Expr]:
        """The expressions directly inside."""
        return []


@dataclass(eq=False)
class Literal(Expr):
    value: object
    type: Type


@dataclass(eq=False)
class Parameter(Expr):
    name: str
    type: Type


@dataclass(eq=False)
class Column(Expr):
    row: Row
    name: str
    type: Type


@dataclass(eq=False)
class Call(Expr):
    """A function that is missing if an operand is, and `and`, `or`, `not`, `same`, `least`, `greatest`, `in`,
    `is_missing`, `if` and `otherwise`, which have rules of their own (section 2.3)."""
    name: str
    args: list[Expr]
    type: Type
    detail: object = None

    def parts(self) -> list[Expr]:
        return self.args


@dataclass(eq=False)
class Shift(Expr):
    """The value in a row some places before the current one, or after it if `count` is negative."""
    value: Expr
    count: int
    type: Type

    def parts(self) -> list[Expr]:
        return [self.value]


@dataclass(eq=False)
class AtRow(Expr):
    """The value with a walked row of this table as the current one."""
    row: Row
    value: Expr
    type: Type

    def parts(self) -> list[Expr]:
        return [self.value]


@dataclass(eq=False)
class Aggregate(Expr):
    """A function of the rows of a line. With `walks` each of them becomes the current row in turn."""
    function: str
    line: Line
    args: list[Expr]
    type: Type
    condition: Expr | None = None
    walks: bool = False
    distinct: bool = False
    down: bool = False
    options: dict[str, object] = field(default_factory=dict)

    def parts(self) -> list[Expr]:
        return [*self.args, *([self.condition] if self.condition else []), *line_parts(self.line)]


@dataclass(eq=False)
class Picked:
    """One row of a line or none: found by its key, or the first, last or only one."""
    way: str  # key, first, last, single
    line: Line
    condition: Expr | None = None
    never_misses: bool = False


@dataclass(eq=False)
class Pick(Expr):
    """A value of the row that was picked, missing if there is none."""
    picked: Picked
    value: Expr
    type: Type

    def parts(self) -> list[Expr]:
        return [self.value, *picked_parts(self.picked)]


@dataclass(eq=False)
class IsThere(Expr):
    """Whether a row was picked."""
    picked: Picked
    type: Type = BOOL

    def parts(self) -> list[Expr]:
        return picked_parts(self.picked)


def picked_parts(picked: Picked) -> list[Expr]:
    return [*([picked.condition] if picked.condition else []), *line_parts(picked.line)]


def line_parts(line: Line) -> list[Expr]:
    if isinstance(line, Own):
        return list(line.within)
    if isinstance(line, Rows):
        return [*(value for _, value in line.keys), *(value for _, value in line.cut),
                *([line.condition] if line.condition else [])]
    return []


def walk(expr: Expr):
    """The expression and everything inside it."""
    yield expr
    for part in expr.parts():
        yield from walk(part)


def rewrite(expr: Expr, change: Callable[[Expr], Expr | None]) -> Expr:
    """The expression with other parts wherever `change` gives one."""
    def put(e):
        if e is None or (new := change(e)) is not None:
            return new if e is not None else None
        if isinstance(e, Call):
            return replace(e, args=[put(arg) for arg in e.args])
        if isinstance(e, (Shift, AtRow)):
            return replace(e, value=put(e.value))
        if isinstance(e, Aggregate):
            return replace(e, line=put_line(e.line), args=[put(arg) for arg in e.args], condition=put(e.condition))
        if isinstance(e, (Pick, IsThere)):
            picked = replace(e.picked, line=put_line(e.picked.line), condition=put(e.picked.condition))
            return replace(e, picked=picked, value=put(e.value)) if isinstance(e, Pick) else replace(e, picked=picked)
        return e

    def put_line(line: Line) -> Line:
        if isinstance(line, Own):
            return replace(line, within=[put(e) for e in line.within])
        if isinstance(line, Rows):
            return replace(line, keys=[(name, put(e)) for name, e in line.keys], cut=[(op, put(e)) for op, e in line.cut], condition=put(line.condition))
        return line
    return put(expr)


def fingerprint(expr: Expr | Picked | Line, bound: dict[int, int] | None = None) -> str:
    """The same text for two expressions that have the same value for every row."""
    bound = bound or {}

    def name_row(row: Row) -> str:
        return row.kind if row.kind == "own" else f"source{row.index}" if row.kind == "source" else f"r{bound.get(row.number, row.number)}"

    def many(values) -> str:
        return ",".join(fingerprint(value, bound) for value in values)

    if isinstance(expr, Line):
        inner = {**bound, expr.row.number: -len(bound) - 1}
        if isinstance(expr, Members):
            return "members"
        if isinstance(expr, Own):
            return f"own({expr.way},{expr.rows},{expr.span},{expr.full},{many(expr.within)})"
        keys = ",".join(f"{column}={fingerprint(value, bound)}" for column, value in expr.keys)
        cut = ",".join(f"{op} {fingerprint(value, bound)}" for op, value in expr.cut)
        condition = fingerprint(expr.condition, inner) if expr.condition else ""
        return f"rows({expr.table.number};{keys};{cut};{condition};{expr.last})"
    if isinstance(expr, Picked):
        inner = {**bound, expr.line.row.number: -len(bound) - 1}
        condition = fingerprint(expr.condition, inner) if expr.condition else ""
        return f"{expr.way}({fingerprint(expr.line, bound)};{condition})"
    if isinstance(expr, Literal):
        return f"{expr.type.base}:{expr.value!r}"
    if isinstance(expr, Parameter):
        return f"${expr.name}"
    if isinstance(expr, Column):
        return f"{name_row(expr.row)}.{expr.name}"
    if isinstance(expr, Call):
        return f"{expr.name}[{expr.type.base},{expr.detail}]({many(expr.args)})"
    if isinstance(expr, Shift):
        return f"shift{expr.count}({fingerprint(expr.value, bound)})"
    if isinstance(expr, AtRow):
        return f"at({name_row(expr.row)};{fingerprint(expr.value, bound)})"
    if isinstance(expr, IsThere):
        return f"there({fingerprint(expr.picked, bound)})"
    if isinstance(expr, Pick):
        inner = {**bound, expr.picked.line.row.number: -len(bound) - 1}
        return f"pick({fingerprint(expr.picked, bound)};{fingerprint(expr.value, inner)})"
    inner = {**bound, expr.line.row.number: -len(bound) - 1}
    options = sorted(expr.options.items())
    condition = fingerprint(expr.condition, inner) if expr.condition else ""
    return (f"{expr.function}[{expr.type.base},{expr.walks},{expr.distinct},{expr.down},{options}]"
            f"({fingerprint(expr.line, bound)};{','.join(fingerprint(a, inner) for a in expr.args)};{condition})")
