"""What a program is written out into: the forms of appendix A as plain data. All names and types are settled here, and every `let` and
function of the program is gone. Whoever reads a printed core makes these objects of it."""
from __future__ import annotations

from dataclasses import dataclass, field

from .values import Type


@dataclass(eq=False)
class Expr:
    """An operation on the values of its parts, or one of the forms below. `info` is what else it needs:

    value        the value
    column       (whose row, name). Whose: "own" for the row that is being made, 0 or 1 for a source, or the name of a walked row
    shift        how many rows before the current one, less than 0 for rows after it
    at           the name of the walked row that becomes the current one
    aggregate    an Aggregate, with the arguments as parts
    pick, there  a Pick. `pick` is the value of its one part with that row
    line         a line of the table, its one part, where a condition of the same table reads it
    functions    what they were given as constants, such as a zone
    """
    op: str
    type: Type
    parts: list[Expr] = field(default_factory=list)
    info: object = None


@dataclass(eq=False)
class Members:
    """The members of a group."""
    row: object  # The name under which expressions read the walked row.


@dataclass(eq=False)
class Own:
    """Rows of the table that is being made."""
    row: object
    way: str  # last, next, history or within
    count: int | None = None
    span: int | tuple[int, int] | None = None  # nanoseconds, or months and days
    full: bool = False
    within: list[Expr] = field(default_factory=list)


@dataclass(eq=False)
class Rows:
    """Rows of a finished table: those with these keys, within the cut, for which the condition is true, and the last of them."""
    row: object
    table: Table
    keys: list[tuple[str, Expr]] = field(default_factory=list)
    cut: list[tuple[str, Expr]] = field(default_factory=list)  # from, after, before, through, at or known, and a time
    condition: Expr | None = None
    last: int | None = None
    full: bool = False
    valid: bool | int = False  # Whether the row that is valid where the cut begins belongs to them, too, or how many nanoseconds before that it can be.


@dataclass(eq=False)
class Aggregate:
    function: str
    line: Members | Own | Rows
    condition: Expr | None = None
    walks: bool = False  # Whether each row of the line becomes the current one in turn.
    options: dict[str, object] = field(default_factory=dict)  # Those of `aggregates.Options`.


@dataclass(eq=False)
class Pick:
    way: str  # first, last or single, or key for the only one with the values of a key, whatever the cut lets through
    line: Members | Own | Rows
    condition: Expr | None = None


@dataclass
class Lines:
    """How the rows of a table stand in lines (3.1)."""
    series: list[str] = field(default_factory=list)
    order: list[tuple[str, bool]] = field(default_factory=list)  # A column, and whether it goes down.
    clock: Type | None = None  # The type of the first order column, if that is a time.


@dataclass(eq=False)
class Table:
    name: str
    kind: str  # input, or (the rows of several tables), each, grid, pair, group or one
    columns: dict[str, Type]  # Of the result, in their order.
    sources: list[Table] = field(default_factory=list)
    grid: tuple[str, Expr, Expr, bool, object] | None = None  # The name, from, to, whether the end counts, and the step.
    where: list[Expr] = field(default_factory=list)
    keys: list[tuple[str, Expr]] = field(default_factory=list)  # Of the groups.
    split: Expr | None = None
    roles: list[tuple[str, Expr]] = field(default_factory=list)  # Columns that are made before the rows are sorted.
    key: list[str] = field(default_factory=list)  # Decides in a group table between rows that are the same in series and order.
    unique: list[str] | None = None  # Two rows that are the same in these columns are an error.
    lines: Lines = field(default_factory=Lines)  # While the table is made.
    equations: list[tuple[str, Expr]] = field(default_factory=list)
    expects: list[Expr] = field(default_factory=list)
    having: list[Expr] = field(default_factory=list)
    sort: list[tuple[Expr, bool]] = field(default_factory=list)
    sorted: bool = False  # Whether the rows are given out as the source gives them, because a `sort by` has put them in order there.
    timed: bool = False  # Then windows go by the time all the same.
    first: tuple[int, list[str]] | None = None
    seen: Lines = field(default_factory=Lines)  # For the tables below. `keep only` can take the lines away.
    delay: int = 0
    period: tuple[int, int, str] | None = None  # The months and the days of the periods that its times begin, and their time zone.
