"""The compiler: from the core of a program to Quixote plans.

A table becomes one query. A `Frame` is such a query while it is made: it knows in which
column each name, each looked-up row and each finished aggregate stands.

Rows leave windows and groups in any order, except that rows which tie keep the order of
the input. So a table carries the keys that give its sequence, sometimes in columns that
only the compiler sees, and is sorted only where the sequence matters.
"""
from __future__ import annotations

import functools
import itertools
import math
import os
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, replace

import pyarrow as pa
import pyarrow.compute as pc
import quixote as qe

from . import errors
from .core import (OWN, Aggregate, AtRow, Call, Checked, Column, Expr, IsThere, Literal, Members, Own, Parameter, Pick, Picked,
                   Rows, Shift, TableInfo, Type, fingerprint, rewrite, walk)
from .data import RunError, check_dates, check_schema, to_inside, to_outside, types_in_files
from .known import conjuncts
from .numeric import INT64, WIDE, as_float, compare, join_keys, looks_like_a_number, summed
from .reference import Reference
from .scalar import (DATE32, FIRST_DAY, LAST_DAY, Unsupported, all_of, day_plus, either, engine_type, floor_mod, if_present, literal,
                     reach_of, scalar, surely)
from .zones import FIRST, LAST, SECOND, date_of, zone

REACHED = {"instant", "date", "int", "duration", "decimal"}  # The types with a range that the compiler looks for.
WIDE_TYPE = Type("decimal", 19, 0)
NANOSECONDS = {"s": 10**9, "ms": 10**6, "us": 1000, "ns": 1}
IN_ORDER = {"first", "last", "arg_min", "arg_max", "decayed_mean", "place"}  # Their result depends on the order of the rows.
_numbers = itertools.count()


def new_name(prefix: str) -> str:
    return f"{prefix}#{next(_numbers)}"


def sort_keys(order: Iterable[tuple]) -> list[qe.SortKey]:
    """Keys of the engine for columns with their direction. Missing values come last, unless a third part says first."""
    return [qe.SortKey(name, descending=down, nulls_first=bool(first)) for name, down, *first in order]


def reverse(order: Iterable[tuple]) -> list[tuple]:
    """The same order from its end."""
    return [(name, not down, not (first and first[0])) for name, down, *first in order]


def reads(e: Expr) -> frozenset:
    """What an expression depends on: `row` for the current one, and the numbers of walked rows around it."""
    found = getattr(e, "_reads", None)
    if found is None:
        found = frozenset().union(*map(reads, e.parts())) if e.parts() else frozenset()
        if isinstance(e, Column):
            found = frozenset([e.row.number]) if e.row.kind == "bound" else frozenset(["row"])
        elif isinstance(e, AtRow):
            found = frozenset([e.row.number])
        elif isinstance(e, Shift):
            found |= {"row"}
        elif isinstance(e, (Aggregate, Pick, IsThere)):
            line = e.line if isinstance(e, Aggregate) else e.picked.line
            found -= {line.row.number}
            if not isinstance(line, Rows):
                found |= {"row"}
        e._reads = found
    return found


@dataclass
class Compiled:
    """A finished table. A stable sort by `sort` gives its sequence. Columns there can be hidden."""
    query: qe.Query
    sort: list[tuple[str, bool]] = field(default_factory=list)
    unique: bool = False  # No two rows are the same in series and order.
    steady: bool = True  # Whether the rows come in the same order on every run.
    reach: Callable[[str], tuple[int, int] | None] = lambda name: None  # The least and largest value of an int or a time.
    rows: Callable[[], int | None] = lambda: None  # How many rows it has at most.


@dataclass
class Piece:
    """An aggregate in terms of the engine: what it computes, and what to make of these columns."""
    parts: list[qe.Expr]
    finish: Callable[[list[qe.Expr]], qe.Expr]


def join_rows(left: qe.Query, right: qe.Query, left_on: list[str], right_on: list[str], how: str, near: qe.Expr | None) -> qe.Query:
    return left.join(right, left_on=left_on, right_on=right_on, how=how, filter=near)


class Compiler:
    def __init__(self, program: Checked, sources: dict[str, object], parameters: dict[str, object] | None = None,
                 session: qe.Session | None = None):
        self.program, self.session = program, session or qe.Session()
        self.shared = session is not None  # Whether the queries that are given can take part in a larger one.
        self.sources = sources
        self.parameters = Reference(program, {}, parameters).parameters
        self.moves = False  # Whether a join by keys can give its rows in another order than that of its left side.
        self.start()

    def start(self) -> None:
        self.done: dict[TableInfo, Compiled] = {}
        # A message, or what makes one of a wrong row, and a query that finds rows only if something is wrong.
        self.checks: list[tuple[str | Callable[[dict], str], qe.Query]] = []
        self.reasons: list[Callable[[], str | None]] = []  # Asked after an error: what the program did wrong, if it was this.
        self.once: dict[TableInfo, tuple[qe.Query, dict[str, str]]] = {}
        self.opened = 0  # Counts the tables that were opened for the table that is being made,
        self.numbered: set[int] = set()  # and says which of them need numbered rows.

    # Running

    def query(self, name: str) -> qe.Query:
        """The plan of a table, with its rows in their sequence."""
        table = self.program.names[name]
        compiled = self.table(table)
        query = compiled.query
        if compiled.sort:
            query = query.sort(*(column for column, _ in compiled.sort), descending=[down for _, down in compiled.sort])
        return query.select(*table.result)

    def written(self) -> int:
        """The bytes that queries of this runtime have written to disk."""
        return self.session.runtime.stats()["total_spilled_bytes"] if self.shared else 0

    def run(self, name: str, **options) -> pa.Table:
        """A table. A join that needs more memory than there is goes to disk, and does not keep the order of its rows. Numbers would keep
        it, but they take time. So they are used only after something was written, and the table is made again if that was for this one."""
        before = self.written()
        self.moves = before > 0
        try:
            result = self.collected(name, **options)
        except RunError:
            if self.moves or self.written() == before:
                raise
            result = None
        if result is None or not self.moves and self.written() != before:
            self.moves = True
            self.start()
            result = self.collected(name, **options)
        return result

    def collected(self, name: str, **options) -> pa.Table:
        try:
            query = self.query(name)
            for message, check in self.checks:
                wrong = check.limit(1).collect()
                if wrong.num_rows:
                    raise RunError(message if isinstance(message, str) else message(wrong.to_arrow().to_pylist()[0]))
            return to_outside(self.program.names[name], query.collect(**options).to_arrow())
        except ValueError as error:
            raise RunError(self.reason(error) or f"a value of {name} cannot be computed: {error}") from None

    def reason(self, error: ValueError) -> str | None:
        """What the program did to make the engine fail."""
        for ask in self.reasons:
            try:
                if found := ask():
                    return found
            except ValueError:
                continue  # Something else fails before it.
        if "already been executed" in str(error):
            return "the query for an input can run only once; give the table itself, or register it in the session"
        return None

    def table(self, table: TableInfo) -> Compiled:
        if table not in self.done:
            if table.kind in ("input", "union"):
                self.done[table] = self.input(table) if table.kind == "input" else self.union(table)
            else:
                self.done[table] = self.make(table)
        return self.done[table]

    def make(self, table: TableInfo) -> Compiled:
        """Makes a table, and again if it turns out that the rows of one that it reads must be numbered."""
        for other in table.uses:
            self.table(other)
        checks, outer = len(self.checks), (self.opened, self.numbered)
        self.numbered = set()
        while True:
            self.opened = 0
            try:
                made = Maker(self, table).make()
            except NeedsNumbers as need:
                self.numbered.add(need.args[0])
                del self.checks[checks:]
                continue
            self.opened, self.numbered = outer
            return made

    # Sources

    def input(self, table: TableInfo) -> Compiled:
        if table.name not in self.sources:
            raise RunError(f"there are no data for the input {table.name}")
        source = self.sources[table.name]
        if isinstance(source, qe.Query) and (not self.shared or "stream" in source.explain()):
            # It belongs to a session of its own, or it reads a stream, which can run only once.
            there = {f.name for f in source.schema.fields}
            source = (source.select(*table.columns) if there >= set(table.columns) else source.limit(0)).to_arrow()
        units: dict[str, pa.DataType] = {}
        if isinstance(source, pa.Table):
            check_schema(table, source.schema)
            inside = pa.table({name: to_inside(source.column(name), column.type.base) for name, column in table.columns.items()})
            for column in table.columns.values():
                if not column.type.optional and inside[column.name].null_count:
                    raise RunError(f"{table.name}.{column.name} has missing values, and its type {column.type} allows none; write `{column.type}?`")
                if column.type.name == "date":
                    check_dates(table, column.name, *pc.min_max(inside[column.name].cast(pa.int32())).as_py().values())
            name = new_name(table.name)
            self.session.register(name, inside)
            given = query = self.session.sql(f'FROM "{name}"')
        else:
            types, uneven = ({}, set()) if isinstance(source, qe.Query) else types_in_files(table, [source] if isinstance(source, (str, os.PathLike)) else source)
            if uneven:
                raise Unsupported(f"files of one input with different columns: some for {table.name} have no column {', '.join(map(repr, sorted(uneven)))}")
            query = source if isinstance(source, qe.Query) else self.session.scan_parquet(source)
            units = {name: kind for name, kind in types.items() if pa.types.is_duration(kind)}  # The engine reads durations as ints.
            given, query = query, self.converted(table, query, units)
            for column in table.columns.values():
                if column.type.name == "date":
                    day, first, last = qe.col(column.name), date_of(FIRST_DAY), date_of(LAST_DAY)
                    self.checks.append((f"{table.name}.{column.name} has a date that is not between the years 1 and 9999", given.select(day).filter((day < first) | (day > last))))
            empty = [f.name for f in query.schema.fields if f.nullable and not table.columns[f.name].type.optional]
            if empty:  # Asked of the data as they are, where the statistics of a file can answer.
                self.checks.append((functools.partial(self.missing, table), given.select(*empty).filter(either(*(qe.col(name).is_null() for name in empty)))))
        if table.key:
            twice = query.group_by(list(table.key), [qe.count_rows().alias("copies#")]).filter(qe.col("copies#") > 1)
            self.checks.append((f"two rows of {table.name} have the same key ({', '.join(table.key)})", twice))

        @functools.cache
        def reach(name: str) -> tuple[int, int] | None:
            """The least and largest value of a column. It is asked of the data as they are, as the statistics of a file can answer then."""
            kind = table.columns[name].type.base
            if kind.name not in REACHED:
                return None
            limits = given.select(qe.col(name).min().alias("low"), qe.col(name).max().alias("high")).collect().to_arrow()
            ends = limits if isinstance(source, pa.Table) else pa.table({end: to_inside(limits[end], kind) for end in ("low", "high")})
            low, high = (ends[end].cast(pa.int32()) if kind.name == "date" else ends[end] for end in ("low", "high"))
            if not low[0].is_valid:
                return 0, 0
            size = NANOSECONDS[units[name].unit] if name in units else 1
            return math.floor(low[0].as_py()) * size, math.ceil(high[0].as_py()) * size

        rows = functools.cache(lambda: given.select(qe.count_rows().alias("rows")).collect().to_arrow()["rows"][0].as_py())
        return Compiled(query, [*((name, False) for name in table.series), *table.order], reach=reach, rows=rows)

    @staticmethod
    def missing(table: TableInfo, row: dict) -> str:
        name = next(name for name in table.columns if name in row and row[name] is None)
        kind = table.columns[name].type
        return f"{table.name}.{name} has missing values, and its type {kind} allows none; write `{kind}?`"

    @staticmethod
    def converted(table: TableInfo, query: qe.Query, units: dict[str, pa.DataType]) -> qe.Query:
        schema = query.limit(0).collect().to_arrow().schema
        schema = pa.schema([field.with_type(units.get(field.name, field.type)) for field in schema])
        check_schema(table, schema)
        have = {f.name: f.type for f in query.schema.fields}
        columns = []
        for column in table.columns.values():
            value, kind = qe.col(column.name), column.type
            if kind.name == "instant":
                value = value.cast(qe.Type.timestamp("ns", have[column.name].tz)).cast(INT64)
            elif kind.name == "time_of_day":
                raise Unsupported(f"a time of day in the input {table.name}")
            elif kind.name == "duration":
                size = NANOSECONDS[units[column.name].unit]
                value = value if size == 1 else (value.cast(WIDE) * literal(size, WIDE_TYPE)).cast(INT64)
            elif have[column.name] != engine_type(kind):
                value = value.cast(engine_type(kind))
            columns.append(value.alias(column.name))
        return query.select(*columns)

    def union(self, table: TableInfo) -> Compiled:
        parts, made = [], []
        for source in table.sources:
            compiled = self.table(source)
            query = compiled.query
            if compiled.sort and (not compiled.steady or not table.order or self.further(source, compiled)):
                query = query.sort(*(name for name, _ in compiled.sort), descending=[down for _, down in compiled.sort])
            columns = []
            for name, column in table.columns.items():
                value = qe.col(name)
                if source.columns[name].type.base != column.type.base:
                    value = value.cast(engine_type(column.type))
                columns.append(value.alias(name))
            parts.append(query.select(*columns))
            made.append(compiled)

        def reach(name: str) -> tuple[int, int] | None:
            found = [compiled.reach(name) for compiled in made]
            return None if None in found else (min(low for low, _ in found), max(high for _, high in found))

        def rows() -> int | None:
            found = [compiled.rows() for compiled in made]
            return None if None in found else sum(found)

        return Compiled(qe.union_all(parts), [*((name, False) for name in table.series), *table.order], reach=reach, rows=rows)

    @staticmethod
    def further(table: TableInfo, compiled: Compiled) -> list[tuple[str, bool]]:
        """What orders the rows of a table that are the same in series and in the first order column."""
        known = {*table.series, *(name for name, _ in table.order[:1])}
        return [(name, down) for name, down in compiled.sort if name not in known]


class Ranges:
    """What the values of a table that is being made can be, from the ranges of the data that it is made of."""

    def __init__(self, compiler: Compiler, table: TableInfo):
        self.compiler, self.table = compiler, table
        self.values = {**dict(table.keys), **{name: value for _, name, value, _ in table.roles}, **dict(table.equations)}
        self.own = functools.cache(self.own)
        self.sizes: dict[str, int | None] = {}  # Of products that were asked for.

    def of(self, e: Expr) -> tuple[int, int] | None:
        """The least and the largest value of an expression, or None if nothing is known of them."""
        return reach_of(e, self.column, self.rows, self.size)

    def own(self, name: str) -> tuple[int, int] | None:
        """Of a column of the table itself."""
        grid = self.table.grid
        if grid is not None and name == grid.name:
            return self.of(Call("least", [grid.begin, grid.stop], grid.begin.type))
        return self.of(self.values[name]) if name in self.values else None

    def column(self, column: Column) -> tuple[int, int] | None:
        if isinstance(column, Held):
            return self.of(column.value) if column.value is not None else None
        if column.type.name not in REACHED:
            return None
        if column.row.kind == "own":
            return self.own(column.name)
        table = self.table.sources[column.row.index] if column.row.kind == "source" else column.row.table
        return self.compiler.table(table).reach(column.name) if table is not None else None

    def size(self, e: Call) -> int | None:
        """At most how large a product of decimals gets, asked of all rows of the table that its columns come from. They have to
        come from one row of it: nothing is known of the factors of two rows but their ranges."""
        rows: list[tuple] = []

        def about(part: Expr) -> qe.Expr:
            """How large it is at most, as a float."""
            if isinstance(part, Literal):
                return qe.lit(float(abs(part.value or 0)))  # What is missing has no size.
            if isinstance(part, Column) and part.row is OWN and part.name in self.values:
                return about(self.values[part.name])
            if isinstance(part, Column) and part.type.is_number and part.row.kind in ("source", "bound"):
                table = self.table.sources[part.row.index] if part.row.kind == "source" else part.row.table
                row = table, part.row.kind, part.row.index if part.row.kind == "source" else part.row.number
                if table is not None and rows in ([], [row]):
                    rows[:] = [row]
                    return qe.col(part.name).cast(qe.Type.float64).abs()
            if isinstance(part, Call) and part.name in ("add", "subtract", "multiply", "negate", "abs", "convert"):
                inside = [about(arg) for arg in part.args]
                return inside[0] * inside[1] if part.name == "multiply" else inside[0] + inside[1] if len(inside) == 2 else inside[0]
            raise LookupError
        key = fingerprint(e)
        if key not in self.sizes:
            try:
                expr = about(e).max()
                found = self.compiler.table(rows[0][0]).query.select(expr.alias("size")).collect().to_arrow()["size"][0].as_py() if rows else None
                self.sizes[key] = math.ceil(found * (1 + 1e-9)) + 1 if found is not None and math.isfinite(found) else None
            except LookupError:
                self.sizes[key] = None
        return self.sizes[key]

    def dated(self, line) -> bool:
        """Whether all rows of a line have a time for which time zones are defined."""
        table = line.table if isinstance(line, Rows) else self.table.sources[0] if isinstance(line, Members) else None
        clock, found = (table.clock, self.compiler.table(table).reach(table.time)) if table is not None else (self.table.own_clock, self.own(self.table.own_time))
        return clock.name != "date" or found is not None and FIRST // 86_400 <= found[0] and found[1] < LAST // 86_400

    def rows(self, e: Aggregate) -> int | None:
        """How many rows the line of an aggregate can have at most."""
        table = e.line.table if isinstance(e.line, Rows) else e.line.row.table
        return self.compiler.table(table).rows() if table is not None else self.most_rows()

    def most_rows(self) -> int | None:
        """How many rows the table can have."""
        found = [self.compiler.table(source).rows() for source in self.table.sources]
        if self.table.kind == "grid" or None in found:
            return None
        return 1 if self.table.kind == "one" else math.prod(found)


class Frame:
    """A query whose rows are the current rows of expressions."""

    def __init__(self, compiler: Compiler, query: qe.Query, columns: Iterable[str]):
        self.compiler, self.query, self.columns = compiler, query, list(columns)
        self.sources: list[dict[str, str]] = []
        self.own: dict[str, str] = {}
        self.bound: dict[int, dict[str, str]] = {}
        self.equations: dict[str, Expr] = {}
        self.finished: dict[str, str] = {}  # Fingerprints of what is computed already, above all windows and aggregates, and their columns.
        self.kept = False  # Whether functions of a row are among them.
        self.clock: Type | None = None  # Of the first order column.
        self.ranges: Ranges | None = None  # What the values of the table that is being made can be.
        self.rows: dict[str, tuple[dict[str, str], str | None]] = {}  # Picked rows: their columns, and whether they are there.
        self.times: str | None = None  # The time of the rows, if it is not the first column of their order.
        self.span: Callable[[], tuple[int, int] | None] = lambda: None  # The least and the largest time.
        self.series: list[str] = []
        self.order: list[tuple[str, bool]] = []
        self.further: list[tuple[str, bool]] | None = None  # What decides between such rows before their number does.
        self._ties: list[tuple[str, bool]] = []
        self.group: list[str] | None = None  # The columns of the group keys.
        self.apart: list[tuple[str, bool]] | None = None  # Columns that tell pairs of rows apart.
        self.before: list[tuple[str, bool]] = []
        self.identity: tuple[int, list] | None = None  # The number of an opened table.
        self.untouched: qe.Query | None = None  # The rows of an opened table, before anything is done to them.
        self.moved = False  # Whether the rows can have left the places that they had in the input. Then only a column can tell them.
        self.joined = False  # Whether a join has moved the rows of an opened table, whose places decided until then.

    @property
    def ties(self) -> list[tuple[str, bool]]:
        """What decides between rows that are the same in series and order. Asks for numbered rows if it needs them."""
        if self.further is None and not (self.joined and self.identity is not None):
            return self._ties
        return self.numbers_last(self._ties if self.further is None else self.further)

    def numbers_last(self, ties: list[tuple[str, bool]]) -> list[tuple[str, bool]]:
        number = (self.numbered(), False)
        return ties if number in ties else [*ties, number]

    @ties.setter
    def ties(self, ties: list[tuple[str, bool]]) -> None:
        self._ties, self.further = ties, None

    # Columns

    def add(self, expr: qe.Expr, prefix: str = "x") -> str:
        return self.add_all([expr], prefix)[0]

    def add_all(self, exprs: list[qe.Expr], prefix: str = "x") -> list[str]:
        names = [new_name(prefix) for _ in exprs]
        self.query = self.query.select(*self.columns, *(expr.alias(name) for name, expr in zip(names, exprs)))
        self.columns += names
        return names

    def replace(self, query: qe.Query, added: Iterable[str] = ()) -> None:
        self.query = query
        self.columns += added

    def filter(self, condition: qe.Expr) -> None:
        self.query = self.query.filter(condition)

    def column(self, e: Expr) -> str:
        """The name of a column that holds the value."""
        name = self.where(e) if isinstance(e, Column) else None
        if name is None:
            key = fingerprint(e)
            name = self.finished.get(key)
            if name is None:
                value = self.get(e)
                name = self.finished.get(key) or self.add(value)
                self.finished[key] = name
        return name

    def number(self, order: list[tuple[str, bool]]) -> str:
        """A column that counts the rows from 1, in an order that is the same on every run."""
        name = new_name("place")
        self.replace(self.query.window(qe.row_number().alias(name), order_by=sort_keys(order) or None), [name])
        return name

    def where(self, e: Column) -> str:
        if e.row.kind == "own":
            if e.name not in self.own:
                self.own[e.name] = self.column(self.equations[e.name])
            return self.own[e.name]
        return (self.sources[e.row.index] if e.row.kind == "source" else self.bound[e.row.number])[e.name]

    def reach_of(self, e: Expr) -> tuple[int, int] | None:
        return self.ranges.of(e)

    # Expressions

    def get(self, e: Expr) -> qe.Expr:
        if isinstance(e, Literal):
            return literal(e.value, e.type)
        if isinstance(e, Parameter):
            return self.parameter(e)
        if isinstance(e, Column):
            return qe.col(self.where(e))
        if isinstance(e, Call):
            if self.kept and (name := self.finished.get(fingerprint(e))) is not None:
                return qe.col(name)

            def reach(part: Expr) -> tuple[int, int]:
                found = self.reach_of(part)
                every = (-2**63, 2**63 - 1)
                return found or (every if part.type.name == "instant" else (-10**7, 10**7))
            if e.name == "fails":
                return self.fails(e.args[0])
            return scalar(e, [self.get(arg) for arg in e.args], reach, lambda: surely(e, self.reach_of))
        if isinstance(e, (Pick, IsThere)):
            return self.picked(e)
        key = fingerprint(e)
        if key not in self.finished:
            self.compute(e)
        return qe.col(self.finished[key])

    def here(self, e: Expr) -> bool:
        """Whether all that an expression reads stands in columns of this query, so that it can become one of them."""
        there = set(self.columns)
        return (reads(e) <= {"row", *(number for number, names in self.bound.items() if there.issuperset(names.values()))}
                and all(there.issuperset(names.values()) for names in self.sources))

    def fails(self, step: Call) -> qe.Expr:
        """Whether a function has no result although all its arguments are there."""
        there = [self.get(arg).is_not_null() for arg in step.args if arg.type.optional]
        if step.args[0].type.name == "text":  # What is no number at all is missing, and no error.
            there.append(looks_like_a_number(self.get(step.args[0]), step.name))
        if self.here(step):
            self.kept = True  # Who asks whether there is a result will ask for the result as well.
            self.column(step)
        return qe.coalesce(all_of(self.get(step).is_null(), *there), False)

    def doubtful(self, step: Expr) -> bool:
        """Whether a step that can fail can do so with these data."""
        if isinstance(step, Rows) or isinstance(step, Aggregate) and step.function == "decayed_mean":
            return not self.ranges.dated(step if isinstance(step, Rows) else step.line)
        return not surely(step, self.reach_of) if isinstance(step, (Call, Aggregate)) else True

    def error(self, e: Expr, condition: bool = False) -> Expr | None:
        return (errors.of_condition if condition else errors.error)(e, self.doubtful)

    def demand(self, parts: list[tuple[str, Expr]], condition: bool = False) -> None:
        """Lets the query fail if the evaluation of one of these is an error for a row. Until then the value is missing there."""
        found = [(what, e, wrong) for what, e in parts if (wrong := self.error(e, condition)) is not None]
        if not found:
            return
        bad = self.get(errors.either(*(wrong for *_, wrong in found)))
        before = self.copy()
        self.filter(qe.lit(1).int_divide(qe.if_else(bad, 0, 1)) == 1)

        def reason() -> str | None:
            """What was wrong, if it was one of these."""
            for what, e, wrong in found:
                if before.query.filter(before.get(wrong)).limit(1).collect().num_rows:
                    return f"{what}: {' or '.join(dict.fromkeys(errors.describe(step) for step in errors.steps(e) if errors.can_fail(step) and self.doubtful(step)))}"
            return None
        self.compiler.reasons.append(reason)

    def parameter(self, e: Parameter) -> qe.Expr:
        return literal(self.compiler.parameters[e.name], e.type)

    def compute(self, e: Expr) -> None:
        """Makes the column of a window, an aggregate or a lookup."""
        if (isinstance(e, Shift) or isinstance(e, Aggregate) and e.walks) and reads(e) - {"row"}:
            raise Unsupported("prior, next or a window over a value that reads a row of another table")
        if isinstance(e, Shift) or isinstance(e, Aggregate) and e.walks:
            self.windows([e])
        elif isinstance(e, Aggregate) and isinstance(e.line, Rows):
            self.of_rows([e])
        elif isinstance(e, Aggregate) and isinstance(e.line, Members):
            self.of_members([e])
        else:
            assert isinstance(e, Aggregate)
            self.own_rows([e])

    def prepare(self, exprs: Iterable[Expr]) -> None:
        """Computes everything that needs more than one row, with as few operators as possible: windows with the
        same order together, and aggregates of the same rows together."""
        levels: dict[int, dict[str, Expr]] = {}
        seen: dict[str, int] = {}

        def visit(e: Expr) -> int:
            """How many windows stand inside each other here."""
            if isinstance(e, Column):
                if e.row is OWN and e.name not in self.own and e.name in self.equations:
                    return visit(self.equations[e.name])
                return 0
            if isinstance(e, (Literal, Parameter)):
                return 0
            batched = (isinstance(e, Shift) or isinstance(e, Aggregate) and (e.walks or isinstance(e.line, Rows))) and reads(e) <= {"row"}
            if not batched:
                return max(map(visit, e.parts()), default=0)
            key = fingerprint(e)
            if key not in seen:
                own_row = {e.line.row.number} if isinstance(e, Aggregate) and not e.walks else set()
                level = max((visit(part) for part in e.parts() if not reads(part) & own_row), default=0)
                levels.setdefault(level, {})[key] = e
                seen[key] = level + 1
            return seen[key]

        for e in exprs:
            visit(e)
        for level in sorted(levels):
            nodes = [e for key, e in levels[level].items() if key not in self.finished]
            self.windows([e for e in nodes if isinstance(e, Shift) or e.walks])
            lines: dict[str, list[Aggregate]] = {}
            for e in nodes:
                if isinstance(e, Aggregate) and not e.walks:
                    lines.setdefault(fingerprint(e.line), []).append(e)
            for same in lines.values():
                self.of_rows(same)

    # Aggregates in general

    def masked(self, e: Aggregate, current: Frame) -> tuple[list[qe.Expr], qe.Expr | None, qe.Expr | None]:
        """The arguments, missing where the step does not take part; whether it does, and whether a full window has a gap here."""
        args = [current.get(arg) for arg in e.args]
        condition = current.get(e.condition) if e.condition is not None else None
        present = [arg.is_not_null() for arg, a in zip(args, e.args) if a.type.optional]
        gap = ~all_of(*present) if present else None
        if gap is not None and condition is not None:
            gap = qe.coalesce(condition, False) & gap
        parts = [*([condition] if condition is not None else []), *(present if len(args) > 1 or not args else [])]
        takes = all_of(*parts) if parts else None
        if takes is not None:
            args = [if_present(takes, arg, a.type) for arg, a in zip(args, e.args)]
        return args, takes, gap

    def piece(self, e: Aggregate, current: Frame, way: str, partition: list[str] | None = None) -> Piece | None:
        """The aggregate for a window over `partition`, a window join or a group; None if the engine has no such function there."""
        args, takes, _ = self.masked(e, current)
        name, kinds = e.function, [arg.type for arg in e.args]
        first = args[0] if args else None
        if e.distinct and name not in ("count", "min", "max", "any", "every"):
            return None
        if name == "count":
            if e.distinct:
                if way == "group" and not self.group:
                    return None  # Without keys the engine has no such aggregate.
                return Piece([first.count_distinct()], lambda c: qe.coalesce(c[0], 0))
            if first is None:
                some = qe.count_rows() if takes is None else qe.if_else(takes, 1, qe.lit_null(INT64)).count()
                return Piece([some], lambda c: qe.coalesce(c[0], 0))
            return Piece([first.count()], lambda c: qe.coalesce(c[0], 0))
        if name in ("sum", "overflows"):
            kind = Type("decimal", 38, kinds[0].scale) if kinds[0].name == "decimal" else kinds[0].base
            parts, total, too_large = summed(first, kind, surely(Aggregate("sum", e.line, e.args, kind), current.reach_of))
            return Piece(parts, total if name == "sum" else too_large)
        if name == "undated":
            day = qe.col(current.times or current.order[0][0])
            outside = (day < date_of(FIRST // 86_400)) | (day > date_of((LAST - 1) // 86_400))
            return Piece([qe.if_else(outside & first.is_not_null(), 1, qe.lit_null(INT64)).count()], lambda c: qe.coalesce(c[0], 0) > 0)
        if name in ("mean", "std"):
            values = [as_float(arg, kind) for arg, kind in zip(args, kinds)]
            if e.options.get("weighted"):  # The product is missing if one of the two is, so only the weight must know.
                x, w = (as_float(current.get(arg), kind) for arg, kind in zip(e.args, kinds))
                product = x * w
                parts = [current.get(e.condition)] if e.condition is not None else []
                if parts:
                    product = if_present(parts[0], product, e.type)
                if kinds[0].optional:
                    parts.append(x.is_not_null())
                weight = if_present(all_of(*parts), w, e.type) if parts else w
                return Piece([product.sum(), weight.sum()], lambda c: c[0] / qe.null_if(c[1], 0.0))
            return Piece([values[0].avg() if name == "mean" else values[0].stddev_samp()], lambda c: c[0])
        if name in ("min", "max"):
            return Piece([first.min() if name == "min" else first.max()], lambda c: c[0])
        if name in ("any", "every"):
            found = qe.if_else(first if name == "any" else ~first, 1, qe.lit_null(INT64)).count()
            return Piece([found], lambda c: (qe.coalesce(c[0], 0) > 0) if name == "any" else (qe.coalesce(c[0], 0) == 0))
        if name in ("first", "last") and way != "group":
            return Piece([first.first_value(ignore_nulls=True) if name == "first" else first.last_value(ignore_nulls=True)], lambda c: c[0])
        if name in ("median", "quantile") and way == "group":
            return Piece([as_float(first, kinds[0]).quantile_cont(e.options.get("share", 0.5))], lambda c: c[0])
        if name == "corr":
            x, y = (as_float(arg, kind) for arg, kind in zip(args, kinds))
            return Piece([x.min(), x.max(), y.min(), y.max(), x.corr(y)], lambda c: if_present((c[0] != c[1]) & (c[2] != c[3]), c[4], e.type)) if way == "group" else None
        return None

    def finish(self, items: list[tuple[Aggregate, Piece, list[str], qe.Expr | None]]) -> None:
        """Turns the columns of the engine into the results, missing where the last item is not true."""
        exprs = []
        for e, piece, names, full in items:
            value = piece.finish([qe.col(name) for name in names])
            exprs.append(value if full is None else if_present(full, value, e.type))
        for (e, *_), name in zip(items, self.add_all(exprs, "agg")):
            self.finished[fingerprint(e)] = name

    # Windows over the rows of this table

    def add_window(self, exprs: list[qe.Expr], partition: list[str], order: list[tuple[str, bool]], frame) -> list[str]:
        names = [new_name("w") for _ in exprs]
        keys = sort_keys(order)
        self.replace(self.query.window(*(expr.alias(name) for expr, name in zip(exprs, names)), partition_by=partition or None,
                                       order_by=keys or None, frame=frame), names)
        self.moved = True
        return names

    def along(self) -> list[tuple[str, bool]]:
        """The order of the rows of a series, with every tie decided. Where the engine has left a row says nothing."""
        return [*self.order, *self.ties]

    def sequence(self) -> list[tuple[str, bool]]:
        """The order of all rows, with every tie decided."""
        return [*((name, False) for name in self.series), *self.order, *self.ties]

    def frame_of(self, line: Own):
        """The frame of the engine for a window, or None if it has none."""
        if line.way == "history":
            return qe.rows_between(None, 0)
        if line.way == "within":
            return None
        if line.rows is not None:
            return qe.rows_between(1 - line.rows, 0) if line.way == "last" else qe.rows_between(1, line.rows)
        if isinstance(line.span, int):
            return (qe.range_between(1 - line.span, 0, exclude="following") if line.way == "last"
                    else qe.range_between(0, line.span, exclude="preceding"))
        months, days = line.span
        if line.way == "last" and not months:
            return qe.range_between((1 - days, "day"), 0, exclude="following")
        if line.way == "next":
            return qe.range_between(0, (months, "month") if months else (days, "day"), exclude="preceding")
        raise LookupError  # A month back is not a fixed number of days.

    def windows(self, nodes: list[Expr]) -> None:
        """Computes windows, those with the same order and frame in one operator."""
        batches: dict[tuple, list] = {}
        others: list[Aggregate] = []
        for e in nodes:
            made = self.window(e)
            if made is None:
                others.append(e)
                continue
            (partition, order, frame, how), piece, full = made
            batches.setdefault((tuple(partition), tuple(order), how), []).append((e, piece, full, frame))
        for (partition, order, _), items in batches.items():
            if isinstance(items[0][0], Aggregate) and self.by_time(items[0][0]):
                self.settle()
            exprs = [part for _, piece, full, _ in items for part in [*piece.parts, *(full or [])]]
            names = iter(self.add_window(exprs, list(partition), list(order), items[0][3]))
            finished = []
            for e, piece, full, _ in items:
                mine = [next(names) for _ in piece.parts]
                whole = None
                if full:
                    counts = [qe.col(next(names)) for _ in full]
                    whole = all_of(counts[0] == e.line.rows, *(count == 0 for count in counts[1:]))
                finished.append((e, piece, mine, whole))
            self.finish(finished)
        if others:
            self.own_rows(others)

    def window(self, e: Expr):
        """A window as (partition, order, frame, text of the frame), a piece, and counts that say whether it is full."""
        order = self.along()
        if isinstance(e, Shift):
            value = self.get(e.value)
            moved = value.lag(e.count) if e.count > 0 else value.lead(-e.count)
            return (self.series, order, None, "none"), Piece([moved], lambda c: c[0]), None
        line: Own = e.line
        if e.function in ("rank", "place"):
            return self.rank(e)
        partition, how = self.series, f"{line.way} {line.rows} {line.span}"
        if line.way == "within":
            partition = [self.column(part) for part in line.within]
            order = self.sequence() if e.function in IN_ORDER else []
        if e.function == "decayed_mean":
            if line.way != "history" or e.options["by_time"] and self.order[0][1]:
                return None
            args, _, _ = self.masked(e, self)
            value = as_float(args[0], e.args[0].type)
            if not e.options["by_time"]:
                option = {key: size for key, size in e.options.items() if key != "by_time"}
                return (partition, order, None, "none"), Piece([value.ewm_mean(**option)], lambda c: c[0]), None
            size = e.options["half_life"]
            if size % 1000:
                return None
            stamp = self.moments(self.order[0][0])
            return (partition, [(stamp, False)], None, "none"), Piece([value.ewm_mean(half_life=(size // 1000, "microsecond"))], lambda c: c[0]), None
        try:
            frame = self.frame_of(line)
        except LookupError:
            return None
        if line.span is not None:
            order = self.order[:1]
        if line.way == "within" and e.function in IN_ORDER:
            frame = qe.rows_between(None, None)
        piece = self.correlation(e, partition, order, frame) if e.function == "corr" else self.piece(e, self, "window", partition)
        if piece is None:
            return None
        full = None
        if line.full:
            _, _, gap = self.masked(e, self)
            full = [qe.count_rows()]
            if gap is not None:
                full.append(qe.if_else(gap, 1, qe.lit_null(INT64)).count())
        return (partition, order, frame, how), piece, full

    def correlation(self, e: Aggregate, partition: list[str], order: list[tuple[str, bool]], frame) -> Piece:
        """The engine has no correlation for windows. But the variance of a sum has the covariance in it, exactly enough if both
        sides vary about alike. So each side is taken at some scales, powers of 1024, and each row chooses those that suit its own
        window. Which ones occur is asked beforehand. Nothing outside of a window can matter for its result."""
        x, y = (as_float(arg, a.type) for arg, a in zip(self.masked(e, self)[0], e.args))
        ends = [x.min(), x.max(), y.min(), y.max()]

        def spread(low: qe.Expr, high: qe.Expr) -> qe.Expr:
            return qe.if_else(qe.greatest(-low, high) > 1e307, high / 2.0 - low / 2.0, high - low)

        def level(low: qe.Expr, high: qe.Expr) -> qe.Expr:
            return spread(low, high).ln() / (10 * math.log(2.0))
        asked = self.copy()
        if self.by_time(e):
            asked.settle()
        low_x, high_x, low_y, high_y = (qe.col(name) for name in asked.add_window(ends, partition, order, frame))
        varying = (low_x != high_x) & (low_y != high_y) & spread(low_x, high_x).is_finite() & spread(low_y, high_y).is_finite()
        found = asked.query.filter(varying).select(level(low_x, high_x).floor().alias("x"), level(low_y, high_y).floor().alias("y")).distinct().collect().to_arrow()
        scales = sorted(zip(found["x"].to_pylist(), found["y"].to_pylist())) or [(0.0, 0.0)]

        def scaled(side: qe.Expr, k: float) -> qe.Expr:
            """The side with a spread between 1 and 1024. No window with such a spread has a number beyond 2^64."""
            power = int(-10 * k)
            value = side * 2.0 ** (power // 2) * 2.0 ** (power - power // 2)
            return qe.if_else(value.abs() >= 2.0**64, 0.0, value)
        xs, ys = (sorted({pair[side] for pair in scales}) for side in (0, 1))
        parts = [*ends, *(scaled(x, k).stddev_samp() for k in xs), *(scaled(y, k).stddev_samp() for k in ys), *((scaled(x, a) + scaled(y, b)).stddev_samp() for a, b in scales)]

        def result(c: list[qe.Expr]) -> qe.Expr:
            at_x, at_y, value = level(c[0], c[1]), level(c[2], c[3]), qe.lit(math.nan)
            for n, (a, b) in enumerate(scales):
                sx, sy, both = c[4 + xs.index(a)], c[4 + len(xs) + ys.index(b)], c[4 + len(xs) + len(ys) + n]
                near = (at_x >= a - 1e-6) & (at_x < a + 1 + 1e-6) & (at_y >= b - 1e-6) & (at_y < b + 1 + 1e-6)
                value = qe.if_else(near, qe.greatest(qe.least((both * both - sx * sx - sy * sy) / (sx * sy * 2.0), 1.0), -1.0), value)
            finite = spread(c[0], c[1]).is_finite() & spread(c[2], c[3]).is_finite()
            return if_present((c[0] != c[1]) & (c[2] != c[3]), qe.if_else(finite, value, math.nan), e.type)
        return Piece(parts, result)

    def moments(self, column: str) -> str:
        """The times of a column as the engine's timestamps, for means that decay. A day is over at its end, and not all are equally long.
        One outside of the years of its zone is an error if its row takes part. Any other row only needs a place on the right side of them."""
        time = qe.col(column)
        if self.clock is not None and self.clock.name == "date":
            # No day ends as late as two days after the last one begins in UTC, or as early as two before the first.
            sides = qe.if_else(time < date_of(FIRST // 86_400), (FIRST - 2 * 86_400) * SECOND, (LAST + 2 * 86_400) * SECOND)
            time = qe.coalesce(end_of_day(time, self.clock, self.span()), sides)
        return self.add(time.cast(qe.Type.timestamp("ns")))

    @staticmethod
    def by_time(e: Aggregate) -> bool:
        """Whether the engine's window goes by the time alone. It has room for one order key and takes rows with the same time as they come."""
        return e.line.way != "within" and (e.line.span is not None or bool(e.options.get("by_time")))

    def settle(self) -> None:
        """Puts the rows where their place decides between those with the same time. Only for the very next window."""
        if keys := [*self.order[1:], *self.ties]:
            self.query = self.query.sort(*(name for name, _ in keys), descending=[down for _, down in keys])

    def rank(self, e: Aggregate):
        line: Own = e.line
        if line.way != "within":
            return None
        partition = [self.column(part) for part in line.within]
        args, takes, _ = self.masked(e, self)
        value = self.add(args[0])
        order = [(value, e.down)]
        if e.function == "place":
            order += self.sequence()
        function = qe.rank() if e.function == "rank" else qe.row_number()
        # Missing values come last, so they change the rank of no other row.
        there = qe.col(value).is_not_null()
        return (partition, order, None, "rank"), Piece([function], lambda c: if_present(there, c[0], e.type)), None

    def own_rows(self, nodes: list[Aggregate]) -> None:
        """An aggregate of rows of this table for which there is no window: a join of the table with itself."""
        for e in nodes:
            line: Own = e.line
            me = self.numbered()
            inside = [part for part in walk_all([*e.args, *([e.condition] if e.condition is not None else [])])]
            other = {}
            for part in inside:
                if isinstance(part, AtRow) and part.row is line.row:
                    other[fingerprint(part)] = self.column(part.value)
            if e.walks:
                walked = [self.column(arg) for arg in e.args]
                condition = self.column(e.condition) if e.condition is not None else None
            partition = self.series if line.way != "within" else [self.column(part) for part in line.within]
            along = [*self.order, *self.ties] if line.way != "within" else self.sequence()
            place = self.add_window([qe.row_number()], partition, along, None)[0] if along or line.way != "within" else None
            right = {name: new_name("r") for name in self.columns}
            query = self.query.select(*(qe.col(name).alias(new) for name, new in right.items()))
            a, b = (lambda n: qe.col(n)), (lambda n: qe.col(right[n]))
            near = None
            if line.way == "last" and line.rows:
                near = (b(place) <= a(place)) & (b(place) > a(place) - line.rows)
            elif line.way == "next" and line.rows:
                near = (b(place) > a(place)) & (b(place) <= a(place) + line.rows)
            elif line.way in ("last", "history"):
                near = b(place) <= a(place)
            elif line.way == "next":
                near = b(place) > a(place)
            if line.span is not None:
                time = self.order[0][0]
                near = near & self.within_span(a(time), b(time), line)
            left_on, right_on, flags = self.match_same(partition, [right[name] for name in partition], query)
            query = flags
            pairs = Frame(self.compiler, *self.join(query, left_on, right_on, near, [*self.columns, *right.values()]))
            pairs.inherit(self)
            pairs.beside(me, right[me])
            if e.function in ("rank", "place"):
                self.rank_by_pairs(e, pairs, me, walked[0], condition, place, right)
                continue
            args = []
            if e.walks:
                args = [Held(right[name], arg.type) for name, arg in zip(walked, e.args)]
                held = Held(right[condition], e.condition.type) if condition is not None else None
            else:
                held = e.condition
                args = e.args
                pairs.finished |= {key: right[name] for key, name in other.items()}
            again = Aggregate(e.function, e.line, args, e.type, held, False, e.distinct, e.down, e.options)
            pairs.order = [(right[place], False)] if place else []
            if e.options.get("by_time"):
                pairs.times = right[self.order[0][0]]
            self.attach(pairs, [(e, again)], me, line.rows if line.full else None)

    def rank_by_pairs(self, e: Aggregate, pairs: Frame, me: str, value: str, condition: str | None, place: str, right: dict[str, str]) -> None:
        """How many of the rows that a row looks at come before it, and one more."""
        def takes(value: str, condition: str | None) -> qe.Expr:
            there = qe.col(value).is_not_null()
            return there if condition is None else there & qe.coalesce(qe.col(condition), False)

        # The engine has no order for booleans.
        kind = e.args[0].type
        mine, other = (qe.col(name).cast(INT64) if kind.name == "bool" else qe.col(name) for name in (value, right[value]))
        theirs = right[condition] if condition is not None else None
        before = other > mine if e.down else other < mine
        if e.function == "place":
            before = before | (other == mine) & (qe.col(right[place]) < qe.col(place))
        tests = [takes(right[value], theirs) & before]
        full = e.line.rows if e.line.full else None
        if full:  # How many rows there are, and how many of them have no value.
            asked = qe.coalesce(qe.col(theirs), False) if theirs is not None else qe.lit(True)
            tests += [qe.lit(True), asked & other.is_null()]
        counts = [Aggregate("count", e.line, [], Type("int"), Held(pairs.add(qe.coalesce(test, False)), Type("bool"))) for test in tests]
        pairs.order = [(right[place], False)]
        self.attach(pairs, [(count, count) for count in counts], me, None)
        found = [qe.col(self.finished[fingerprint(count)]) for count in counts]
        good = takes(value, condition)
        if e.line.way == "next":
            good = qe.lit(False)  # The row itself is not among them.
        elif full:
            good = good & (found[1] == full) & (found[2] == 0)
        self.finished[fingerprint(e)] = self.add(if_present(good, found[0] + 1, e.type), "rank")

    def within_span(self, mine: qe.Expr, other: qe.Expr, line: Own) -> qe.Expr:
        sign = -1 if line.way == "last" else 1
        if isinstance(line.span, int):
            limit = mine + sign * line.span
            low, high = self.span() or (-2**63, 2**63 - 1)
            if low < line.span - 2**63 if sign < 0 else high > 2**63 - 1 - line.span:  # Where there is no such instant, there is no limit.
                return (mine < line.span - 2**63) | (other > limit) if sign < 0 else (mine > 2**63 - 1 - line.span) | (other <= limit)
        else:
            months, days = line.span
            limit = mine.date_add_interval("month", sign * months) if months else mine.date_add_days(sign * days)
        return other > limit if sign < 0 else other <= limit

    def numbered(self) -> str:
        """A column that tells the rows apart."""
        if "number" not in self.finished:
            if self.identity is not None:
                raise NeedsNumbers(self.identity[0])
            self.finished["number"] = self.number(self.apart or (self.ties if self.group is None else [(name, False) for name in self.group]))
        return self.finished["number"]

    def inherit(self, other: Frame) -> None:
        for name in ("sources", "own", "equations", "finished", "rows", "series"):
            setattr(self, name, getattr(other, name).copy())
        self.times, self.span, self.clock, self.ranges, self.kept = other.times, other.span, other.clock, other.ranges, other.kept
        self.bound = dict(other.bound)

    def beside(self, me: str, other: str) -> None:
        """Each row now stands beside others, so its number is no longer one of a row."""
        self.finished.pop("number", None)
        self.group, self.apart = [me], [(me, False), (other, False)]

    # Joins

    def match_same(self, left: list[str], right: list[str], query: qe.Query) -> tuple[list[str], list[str], qe.Query]:
        """Columns to join by so that missing values match each other."""
        fields = {f.name: f for f in self.query.schema.fields}
        others = {f.name: f for f in query.schema.fields}
        ours, theirs, add_left, add_right = [], [], [], []
        for a, b in zip(left, right):
            if not (fields[a].nullable and others[b].nullable):
                ours.append(a)
                theirs.append(b)
                continue
            filler = empty_value(fields[a].type)
            for name, names, adds in ((a, ours, add_left), (b, theirs, add_right)):
                value, missing = new_name("k"), new_name("k")
                adds += [qe.coalesce(qe.col(name), filler).alias(value), qe.if_else(qe.col(name).is_null(), 1, 0).alias(missing)]
                names += [value, missing]
        if add_left:
            self.query = self.query.select(*self.columns, *add_left)
            self.columns = [f.name for f in self.query.schema.fields]
            query = query.select(*others, *add_right)
        return ours, theirs, query

    def join(self, query: qe.Query, left_on: list[str], right_on: list[str], near: qe.Expr | None, columns: list[str], how: str = "inner"):
        if left_on:
            joined = self.matched(query, left_on, right_on, how, near)
        elif near is not None:
            joined = self.query.join(query, how=how, filter=near)
        elif how == "inner":
            joined = self.query.join(query, how="cross")
        else:
            one = new_name("one")
            other = new_name("one")
            self.query = self.query.select(*self.columns, qe.lit(1).alias(one))
            joined = self.matched(query.select(*(f.name for f in query.schema.fields), qe.lit(1).alias(other)), [one], [other], how)
        names = [f.name for f in joined.schema.fields if f.name in set(columns)]
        return joined.select(*names), names

    def matched(self, query: qe.Query, left_on: list[str], right_on: list[str], how: str, near: qe.Expr | None = None) -> qe.Query:
        """A join by keys."""
        if self.compiler.moves:
            self.moved = self.joined = True
        return join_rows(self.query, query, left_on, right_on, how, near)

    def attach(self, pairs: Frame, nodes: list[tuple[Aggregate, Aggregate]], me: str, full: int | None) -> None:
        """Groups pairs of a row and the rows that it looks at, and gives each row its results."""
        exprs, made = [], []
        for e, again in nodes:
            piece = pairs.group_piece(again)
            exprs.append(piece)
            made.append(e)
        counts = []
        if full:
            counts.append(qe.count_rows())
            for e, again in nodes:
                _, _, gap = pairs.masked(again, pairs)
                counts.append(qe.if_else(gap, 1, qe.lit_null(INT64)).count() if gap is not None else None)
        names = [[new_name("g") for _ in piece.parts] for piece in exprs]
        count_names = [new_name("g") if count is not None else None for count in counts]
        key = new_name("key")
        grouped = pairs.query.group_by([qe.col(me).alias(key)], [
            *(part.alias(name) for piece, mine in zip(exprs, names) for part, name in zip(piece.parts, mine)),
            *(count.alias(name) for count, name in zip(counts, count_names) if count is not None)])
        added = [name for mine in names for name in mine] + [name for name in count_names if name]
        joined = self.matched(grouped, [me], [key], "left").select(*self.columns, *added)
        self.replace(joined, added)
        items = []
        for i, (e, piece) in enumerate(zip(made, exprs)):
            whole = None
            if full:
                whole = qe.coalesce(qe.col(count_names[0]), 0) == full
                if count_names[i + 1]:
                    whole = whole & (qe.coalesce(qe.col(count_names[i + 1]), 0) == 0)
            items.append((e, piece, names[i], whole))
        self.finish(items)

    # Aggregates of groups

    def group_piece(self, e: Aggregate) -> Piece:
        """An aggregate for a group by `self.group`, whose members have the order `self.sequence()`."""
        piece = self.piece(e, self, "group")
        if piece is not None:
            return piece
        args, takes, _ = self.masked(e, self)
        name = e.function
        if e.distinct:  # Only the first row with each value takes part.
            value = self.add(args[0])
            again = self.add_window([qe.row_number()], [*self.group, value], self.sequence(), None)[0]
            once = Aggregate(name, e.line, [Held(self.add(if_present(qe.col(again) == 1, qe.col(value), e.args[0].type)), e.args[0].type.may_miss())], e.type,
                             None, False, False, e.down, e.options)
            return self.group_piece(once)
        sequence = [(column, down) for column, down in self.sequence() if column not in self.group]
        if name == "decayed_mean":
            return self.group_decayed_mean(e, args[0], sequence)
        keys = []
        value = args[0]
        if e.args[0].type.optional or takes is not None:  # Rows that do not take part come last.
            there = args[-1].is_not_null() if name in ("arg_min", "arg_max") else value.is_not_null()
            keys.append((self.add(qe.if_else(there & value.is_not_null(), 0, 1)), False))
        if name in ("arg_min", "arg_max"):
            keys.append((self.add(args[1]), name == "arg_max"))
            keys += sequence
        else:
            keys += reverse(sequence) if name == "last" else sequence
        if not keys:
            raise Unsupported(f"{name} of rows without an order")
        return Piece([value.first(order_by=sort_keys(keys))], lambda c: c[0])

    def group_decayed_mean(self, e: Aggregate, value: qe.Expr, sequence: list[tuple[str, bool]]) -> Piece:
        value = as_float(value, e.args[0].type)
        if e.options["by_time"]:
            stamp = self.moments(self.times or self.order[0][0])
            if e.options["half_life"] % 1000:
                raise Unsupported("a half-life that is not a whole number of microseconds")
            along, option = [(stamp, False)], {"half_life": (e.options["half_life"] // 1000, "microsecond")}
        else:
            along, option = sequence, {key: size for key, size in e.options.items() if key != "by_time"}
        column = self.add_window([value.ewm_mean(**option)], self.group, along, None)[0]
        if e.options["by_time"]:  # The mean at the latest time has all rows in it, wherever that row stands among the others.
            latest = self.add_window([qe.col(column).last_value()], self.group, along, qe.rows_between(None, None))[0]
            return Piece([qe.col(latest).max()], lambda c: c[0])
        last = qe.col(column).first(order_by=sort_keys(reverse(sequence)))
        return Piece([last], lambda c: c[0])

    def of_members(self, nodes: list[Aggregate]) -> None:
        """An aggregate of all members of the group, for each of its members."""
        for e in nodes:
            self.bound[e.line.row.number] = self.sources[0]
            copy = self.copy()
            piece = copy.group_piece(e)
            names = [new_name("g") for _ in piece.parts]
            keys = [new_name("key") for _ in self.group]
            parts = [part.alias(name) for part, name in zip(piece.parts, names)]
            if self.group:
                grouped = copy.query.group_by([qe.col(name).alias(key) for name, key in zip(self.group, keys)], parts)
            else:
                grouped = copy.query.select(*parts)
            left_on, right_on, grouped = self.match_same(self.group, keys, grouped)
            self.replace(self.join(grouped, left_on, right_on, None, [*self.columns, *names], "left")[0], names)
            self.finish([(e, piece, names, None)])

    def copy(self) -> Frame:
        frame = Frame(self.compiler, self.query, self.columns)
        frame.inherit(self)
        frame.order, frame.group, frame.apart, frame.moved, frame.identity = self.order, self.group, self.apart, self.moved, self.identity
        frame._ties, frame.further, frame.joined = self._ties, self.further, self.joined
        return frame

    # Rows of other tables

    def foreign(self, line: Rows) -> Frame:
        """The rows of another table, with names of their own."""
        table = line.table
        frame, names = open_table(self.compiler, table)
        frame.bound = {**self.bound, line.row.number: names}
        frame.clock, frame.ranges, frame.span = table.clock, self.ranges, lambda: self.compiler.table(table).reach(table.order[0][0])
        frame.order = [(names[name], down) for name, down in table.order]
        frame.ties = [key for key in frame.before if key[0] not in {name for name, _ in frame.order}]
        frame.moved = bool(frame.ties) or not self.compiler.table(table).steady
        return frame

    def analyze(self, line: Rows, further: Expr | None = None) -> Lookup:
        """Splits what must hold for a row into parts that the engine has operators for."""
        other, table, mine = self.foreign(line), line.table, frozenset([line.row.number])
        found = Lookup(line, other)
        names = other.bound[line.row.number]
        for column, value in line.keys:
            theirs = Column(line.row, column, table.columns[column].type)
            self.match(found, value, theirs, Call("same", [value, theirs], Type("bool")))
        parts = conjuncts(line.condition) if line.condition is not None else []
        if further is not None and line.last is None:
            parts += conjuncts(further)
        elif further is not None:
            found.later.append(further)
        for part in parts:
            if reads(part) <= mine:
                other.filter(other.get(part))
            elif isinstance(part, Call) and part.name in ("==", "same") and (sides := self.sides(part, mine)):
                self.match(found, *sides, part)
            else:
                found.rest.append(part)
        for op, value in line.cut:
            if op == "known":
                found.known.append(value)
            else:
                found.cut.append((op, value))
        return found

    def match(self, found: Lookup, left: Expr, right: Expr, part: Call) -> None:
        """Joins by an equation of a value of this row and one of the other."""
        if left.type.base == right.type.base:
            pair = self.column(left), found.other.column(right)
        else:
            a, b, exact = join_keys(self.get(left), found.other.get(right), left.type, right.type)
            pair = self.add(a), found.other.add(b)
            if not exact:
                found.rest.append(part)
        found.equal.append((*pair, part.name == "same" and left.type.optional and right.type.optional))

    @staticmethod
    def sides(part: Call, mine: frozenset) -> tuple[Expr, Expr] | None:
        """The side of an equation that is about this row, and the one that is about the other."""
        for left, right in (part.args, part.args[::-1]):
            if reads(right) == mine and not reads(left) & mine:
                return left, right
        return None

    def picked(self, e: Pick | IsThere) -> qe.Expr:
        picked, line = e.picked, e.picked.line
        if isinstance(line, Own) and (isinstance(e, Pick) or picked.way == "single"):
            return self.picked_own(e)
        if isinstance(e, IsThere) and picked.way in ("first", "last") and (isinstance(line, Own) or not line.cut):
            count = Aggregate("count", errors.all_there(line), [], Type("int"), picked.condition)
            return self.get(count) > 0
        key = fingerprint(picked)
        if key not in self.rows:
            self.rows[key] = self.find(picked)
        columns, there = self.rows[key]
        if isinstance(e, IsThere):
            return qe.col(there)
        self.bound[line.row.number] = columns
        value = self.get(e.value)
        return value if isinstance(e.value, Column) and e.value.row is line.row else if_present(qe.col(there), value, e.type)

    def find(self, picked: Picked) -> tuple[dict[str, str], str]:
        """Joins the row that is picked. Gives its columns, and a column that says whether there is one."""
        line = picked.line
        found = self.analyze(line, picked.condition)
        names = found.other.bound[line.row.number]
        if picked.way == "key":
            return self.find_by_key(found, names)
        if picked.way in ("first", "last") and self.can_asof(found) and not found.rest and line.last is None:
            return self.find_asof(found, names, picked.way == "first")
        return self.find_any(found, names, picked)

    def masked_row(self, names: dict[str, str], there: qe.Expr, table: TableInfo) -> tuple[dict[str, str], str]:
        """The columns of a row, missing where it is not there."""
        made = self.add_all([if_present(there, qe.col(new), table.columns[name].type) for name, new in names.items()] + [there], "p")
        return dict(zip(names, made)), made[-1]

    def find_by_key(self, found: Lookup, names: dict[str, str]) -> tuple[dict[str, str], str]:
        other, table = found.other, found.line.table
        mark = other.add(qe.lit(True), "there")
        left_on, right_on, query = self.key_columns(found)
        self.bound[found.line.row.number] = names
        # Where two numbers can be the same key only by rounding, the join itself has to tell them apart.
        near = all_of(*(self.get(part) for part in found.rest)) if found.rest else None
        joined, columns = self.join(query, left_on, right_on, near, [*self.columns, *other.columns], "left")
        self.query, self.columns = joined, columns
        there = qe.col(mark).is_not_null()
        if found.cut or found.known:
            there = there & qe.coalesce(all_of(*self.cut_tests(found, names)), False)
            return self.masked_row(names, there, table)
        return names, self.add(there, "there")

    def key_columns(self, found: Lookup) -> tuple[list[str], list[str], qe.Query]:
        plain = [(a, b) for a, b, null_safe in found.equal if not null_safe]
        safe = [(a, b) for a, b, null_safe in found.equal if null_safe]
        left, right, query = self.match_same([a for a, _ in safe], [b for _, b in safe], found.other.query)
        return [*(a for a, _ in plain), *left], [*(b for _, b in plain), *right], query

    def cut_tests(self, found: Lookup, names: dict[str, str]) -> list[qe.Expr]:
        table = found.line.table
        tests = []
        if found.cut:
            column, down = table.order[0]
            time, kind = qe.col(names[column]), table.columns[column].type
            for op, value in found.cut:
                symbol = {"from": ">=", "after": ">", "before": "<", "through": "<=", "at": "=="}[op]
                if down:
                    symbol = {">=": "<=", ">": "<", "<": ">", "<=": ">=", "==": "=="}[symbol]
                tests.append(compare(symbol, time, self.get(value), Held(names[column], kind), value))
        for value in found.known:
            time = qe.col(names[table.time])
            if table.clock.name == "date":
                time = end_of_day(time, table.clock, self.compiler.table(table).reach(table.time))
            tests.append(time <= self.earlier(value, table.delay))
        return tests

    def earlier(self, value: Expr, delay: int) -> qe.Expr:
        """An instant, less a delay. Missing if there is no such instant: then no row is known yet."""
        found, limits = self.get(value), self.reach_of(value)
        moved = found - delay
        return moved if not delay or limits is not None and limits[0] >= delay - 2**63 else if_present(found >= delay - 2**63, moved, value.type)

    def can_asof(self, found: Lookup) -> bool:
        table = found.line.table
        kinds = {f.name: f.type for f in found.other.query.schema.fields}
        plain = all(kinds[b].id not in (qe.TypeId.Float64, qe.TypeId.Decimal128) for _, b, _ in found.equal)
        if not table.order or table.order[0][1] or not plain:
            return False
        kind = table.columns[table.order[0][0]].type
        if kind.optional and not found.cut:
            return False  # Rows without a time come last, and only a cut leaves them out.
        same = all(value.type.base == kind.base for _, value in found.cut)
        sides = [op in ("from", "after", "at") for op, _ in found.cut] + [False] * len(found.known)
        if (sides.count(True) > 1 or sides.count(False) > 1) and any(op in ("after", "before") for op, _ in found.cut):
            return False  # Two limits on one side are one limit only if both count themselves.
        return same and kind.name in ("instant", "date", "int", "duration", "time_of_day") and not (found.known and table.clock.name == "date")

    def limits(self, found: Lookup) -> tuple[list, list]:
        """The cuts from below and from above, each as an expression of the engine and whether the limit itself counts."""
        lower, upper = [], []
        for op, value in found.cut:
            limit = self.get(value)
            if op in ("from", "after", "at"):
                lower.append((limit, op != "after"))
            if op in ("through", "before", "at"):
                upper.append((limit, op != "before"))
        for value in found.known:
            upper.append((self.earlier(value, found.line.table.delay), True))
        return lower, upper

    def find_asof(self, found: Lookup, names: dict[str, str], first: bool) -> tuple[dict[str, str], str]:
        table, other = found.line.table, found.other
        time = names[table.order[0][0]]
        kind = table.columns[table.order[0][0]].type
        lower, upper = self.limits(found)
        near, far = (lower, upper) if first else (upper, lower)
        limit, included = near[0] if near else (self.extreme(kind, -1 if first else 1), True)
        if len(near) > 1:  # They all count themselves, so the nearest one is the limit. One that is missing finds no row.
            limits = [limit for limit, _ in near]
            limit = if_present(all_of(*(limit.is_not_null() for limit in limits)), qe.greatest(*limits) if first else qe.least(*limits), kind)
        on = self.add(limit.cast(engine_type(kind)) if kind.name != "date" else limit, "on")
        other.in_place([right for _, right, _ in found.equal])
        left_on, right_on, query = self.key_columns(found)
        columns = [*self.columns, *other.columns]
        # Rows that nothing was done to are the same query for every look into this table, and the engine reads them once.
        same = other.untouched is not None and query is other.untouched
        if same:
            query, once = rows_once(self.compiler, table)
            right = {new: once[name] for name, new in names.items()}
            time, right_on = right[time], [right[name] for name in right_on]
        joined = self.query.asof_join(query, left_on=on, right_on=time, left_by=left_on or None, right_by=right_on or None,
                                      direction="forward" if first else "backward", strict=not included)
        if same:
            time = names[table.order[0][0]]
            joined = joined.select(*self.columns, *(qe.col(right.get(name, name)).alias(name) for name in names.values()))
            columns = [*self.columns, *names.values()]
        self.query, self.columns = joined.select(*columns), columns
        there = qe.col(time).is_not_null()
        if not far:
            return names, self.add(there, "there")
        tests = [(qe.col(time) <= limit if included else qe.col(time) < limit) if first else
                 (qe.col(time) >= limit if included else qe.col(time) > limit) for limit, included in far]
        return self.masked_row(names, there & qe.coalesce(all_of(*tests), False), table)

    def in_place(self, keys: list[str]) -> None:
        """Sorts the rows if their order does not already decide between those with the same keys and time."""
        further = [key for key in [*self.order[1:], *self.ties] if key[0] not in keys]
        if further and (self.moved or len(self.order) > 1):
            self.query = self.query.sort(*(name for name, _ in further), descending=[down for _, down in further])

    @staticmethod
    def extreme(kind: Type, sign: int) -> qe.Expr:
        return literal((LAST_DAY if kind.name == "date" else 2**63 - 1) if sign > 0 else FIRST_DAY if kind.name == "date" else -2**63, kind.base)

    def find_any(self, found: Lookup, names: dict[str, str], picked: Picked) -> tuple[dict[str, str], str]:
        """The first, last or only row of any rows: numbers them for each row of this frame."""
        line, me = found.line, self.numbered()
        table = line.table
        order = found.other.whole_order()
        pairs = self.pairs(found, names)
        if line.last is not None:
            self.keep_last(pairs, me, order, line.last[0])
        for part in found.later:
            pairs.filter(pairs.get(part))
        along = reverse(order) if picked.way == "last" else order
        number = pairs.add_window([qe.row_number()], [me], along, None)[0]
        key, mark = new_name("key"), new_name("there")
        chosen = pairs.query.filter(qe.col(number) == 1).select(qe.col(me).alias(key), *names.values(), qe.lit(True).alias(mark))
        columns = [*self.columns, *names.values(), mark]
        self.query = self.matched(chosen, [me], [key], "left").select(*columns)
        self.columns = columns
        return names, self.add(qe.col(mark).is_not_null(), "there")

    def whole_order(self) -> list[tuple[str, bool]]:
        """The order of the rows, with every tie decided by a column."""
        return [*self.order, *self.numbers_last(self.ties)]

    @staticmethod
    def keep_last(pairs: Frame, me: str, order: list[tuple[str, bool]], count: int) -> None:
        number = pairs.add_window([qe.row_number()], [me], reverse(order), None)[0]
        pairs.filter(qe.col(number) <= count)

    def pairs(self, found: Lookup, names: dict[str, str]) -> Frame:
        """Each row of this frame with each row that it looks at."""
        line, other = found.line, found.other
        self.bound[line.row.number] = names
        # What does not depend on the other row is computed before the rows are repeated.
        for part in found.rest:
            self.hoist(part, line.row.number)
        left_on, right_on, query = self.key_columns(found)
        near = self.near(found, names)
        left = self.copy()
        if left_on:
            left_on, right_on, query = left.bucket(found, names, left_on, right_on, query)
        pairs = Frame(self.compiler, *left.join(query, left_on, right_on, near, [*self.columns, *other.columns]))
        pairs.inherit(self)
        pairs.bound[line.row.number] = names
        pairs.beside(self.numbered(), other.numbered())
        for part in found.after:
            pairs.filter(pairs.get(part))
        return pairs

    def near(self, found: Lookup, names: dict[str, str]) -> qe.Expr | None:
        simple, found.after = [], []
        for part in found.rest:
            is_simple = all(isinstance(x, (Column, Call, Literal, Parameter)) or fingerprint(x) in self.finished for x in walk(part))
            (simple if is_simple else found.after).append(part)
        tests = [*self.cut_tests(found, names), *(self.get(part) for part in simple)]
        return all_of(*tests) if tests else None

    def hoist(self, e: Expr, number: int) -> None:
        """Computes the windows, aggregates and lookups inside that do not depend on the walked row, while there is one row for each."""
        if isinstance(e, (Literal, Parameter, Column)):
            return
        if not isinstance(e, Call) and reads(e) <= {"row", *self.bound} - {number}:
            self.get(e)
            return
        for part in e.parts():
            self.hoist(part, number)

    def bucket(self, found: Lookup, names: dict[str, str], left_on: list[str], right_on: list[str], query: qe.Query):
        """Joins by time as well if the range has a fixed length. Its rows lie in at most two buckets of that length,
        and those are far fewer than all rows of a series."""
        span, table = found.span(), found.line.table
        if span is None or table.columns[table.order[0][0]].type.name != "instant":
            return left_on, right_on, query
        base, start, stop = span
        size = max(stop - start, 1)
        begin, limits = self.get(base) + start, self.reach_of(base)
        if limits is None or limits[0] + min(start, 0) < size - 2**63 or limits[1] + max(start, 0) + size >= 2**63:
            return left_on, right_on, query  # The start of a bucket might be no instant.
        first = self.add(floor_to(begin, size), "bucket")
        step, bucket, theirs = new_name("step"), new_name("bucket"), new_name("bucket")
        steps = self.compiler.session.sql(f'SELECT i AS "{step}" FROM range(2) r(i)')
        both = self.query.join(steps, how="cross")
        self.query = both.select(*self.columns, (qe.col(first) + qe.col(step) * size).alias(bucket))
        self.columns.append(bucket)
        fields = [f.name for f in query.schema.fields]
        query = query.select(*fields, floor_to(qe.col(names[table.order[0][0]]), size).alias(theirs))
        return [*left_on, bucket], [*right_on, theirs], query

    def of_rows(self, nodes: list[Aggregate]) -> None:
        """Aggregates of the same rows of another table."""
        line = nodes[0].line
        found = self.analyze(line)
        names = found.other.bound[line.row.number]
        mine = frozenset([line.row.number])
        nodes = [node if node.line is line else rebind(node, line) for node in nodes]
        inside = [part for e in nodes for part in [*e.args, *([e.condition] if e.condition is not None else [])]]
        alone = all(reads(part) <= mine for part in inside)
        full = line.last[0] if line.last is not None and line.last[1] else None
        if alone and not found.rest:
            if not found.cut and not found.known and line.last is None:
                return self.of_group(found, nodes)
            if self.can_asof(found):
                if line.last is not None:
                    if not any(op in ("from", "after", "at") for op, _ in found.cut) and self.of_last_rows(found, names, nodes):
                        return None
                elif self.of_window_join(found, names, nodes):
                    return None
        return self.of_pairs(found, names, nodes, full)

    def of_group(self, found: Lookup, nodes: list[Aggregate]) -> None:
        """All rows with the same keys: a group for each key, and a join."""
        other = found.other
        other.group = [b for _, b, _ in found.equal]
        if any(e.function in IN_ORDER or e.distinct for e in nodes):
            other.ties = other.numbers_last(other.ties)
        pieces = [other.group_piece(e) for e in nodes]
        names = [[new_name("g") for _ in piece.parts] for piece in pieces]
        parts = [part.alias(name) for piece, mine in zip(pieces, names) for part, name in zip(piece.parts, mine)]
        keys = list(dict.fromkeys(other.group))
        other.query = other.query.group_by(keys, parts) if keys else other.query.select(*parts)
        left_on, right_on, query = self.key_columns(found)
        added = [name for mine in names for name in mine]
        self.query, self.columns = self.join(query, left_on, right_on, None, [*self.columns, *added], "left")
        self.finish([(e, piece, mine, None) for e, piece, mine in zip(nodes, pieces, names)])

    def of_window_join(self, found: Lookup, names: dict[str, str], nodes: list[Aggregate]) -> bool:
        """Rows in a time range around the row's own time."""
        table, other = found.line.table, found.other
        shape = found.range()
        if shape is None:
            return False
        base, start, end, closed = shape
        pieces = [self.piece(e, other, "join") for e in nodes]
        if any(piece is None for piece in pieces):
            return False
        time = names[table.order[0][0]]
        if any(e.function in IN_ORDER for e in nodes):
            other.in_place([right for _, right, _ in found.equal])
        on = self.column(base)
        left_on, right_on, query = self.key_columns(found)
        made = [[new_name("j") for _ in piece.parts] for piece in pieces]
        parts = [part.alias(name) for piece, mine in zip(pieces, made) for part, name in zip(piece.parts, mine)]
        added = [name for mine in made for name in mine]
        joined = self.query.window_join(query, *parts, start=start, end=end, closed=closed, left_on=on, right_on=time,
                                        left_by=left_on or None, right_by=right_on or None)
        self.query = joined.select(*self.columns, *added)
        self.columns = [*self.columns, *added]
        self.finish([(e, piece, mine, None) for e, piece, mine in zip(nodes, pieces, made)])
        return True

    def of_last_rows(self, found: Lookup, names: dict[str, str], nodes: list[Aggregate]) -> bool:
        """The last n rows up to a time: a window over the other table, and an as-of join to its last row."""
        count, full = found.line.last
        other, table = found.other, found.line.table
        other.series = [b for _, b, _ in found.equal]
        window = Own(found.line.row, "last", rows=count, full=full)
        walked = []
        for e in nodes:
            # The arguments read only the other row, which is the current one there.
            copy = Aggregate(e.function, window, e.args, e.type, e.condition, True, e.distinct, e.down, e.options)
            if other.window(copy) is None:
                return False
            walked.append(copy)
        other.windows(walked)
        columns = {f"agg {i}": other.finished[fingerprint(copy)] for i, copy in enumerate(walked)}
        rows, there = self.find_asof(found, {**names}, False)
        exprs = []
        for i, e in enumerate(nodes):
            value = qe.col(columns[f"agg {i}"])
            nothing = {"count": 0, "sum": 0, "any": False, "every": True, "overflows": False, "undated": False}.get(e.function) if not full else None
            if nothing is not None:
                value = qe.coalesce(value, literal(float(nothing) if e.type.name == "float" else nothing, e.type.base))
            exprs.append(value)
        for e, name in zip(nodes, self.add_all(exprs, "agg")):
            self.finished[fingerprint(e)] = name
        return True

    def of_pairs(self, found: Lookup, names: dict[str, str], nodes: list[Aggregate], full: int | None) -> None:
        """The general way: every row with every row that it looks at, and then a group for each row."""
        line, me = found.line, self.numbered()
        self.bound[line.row.number] = names
        for e in nodes:
            for part in [*e.args, *([e.condition] if e.condition is not None else [])]:
                self.hoist(part, line.row.number)
        order = found.other.whole_order()
        pairs = self.pairs(found, names)
        if line.last is not None:
            self.keep_last(pairs, me, order, line.last[0])
        pairs.series, pairs.order, pairs.ties = [], order, []
        pairs.times, pairs.clock, pairs.span = names.get(line.table.time), line.table.clock, lambda: self.compiler.table(line.table).reach(line.table.time)
        self.attach(pairs, [(e, e) for e in nodes], me, full)

    # Picked rows of this table

    def picked_own(self, e: Pick | IsThere) -> qe.Expr:
        """The first or last row of a window."""
        picked = e.picked
        line: Own = picked.line
        if picked.condition is not None or picked.way == "single" or isinstance(e, Pick) and not isinstance(e.value, AtRow):
            raise Unsupported("a row of this table picked with a condition")
        key = f"own {fingerprint(e)}"
        if key not in self.finished:
            try:
                frame = self.frame_of(line)
            except LookupError:
                raise Unsupported("a window of months back") from None
            partition, order = self.series, self.along()
            if line.span is not None:
                order = self.order[:1]
            if line.way == "within":
                partition, order, frame = [self.column(part) for part in line.within], self.sequence(), qe.rows_between(None, None)
            value = self.get(e.value.value) if isinstance(e, Pick) else qe.lit(True)
            function = value.first_value() if picked.way == "first" else value.last_value()
            if line.span is not None:
                self.settle()
            self.finished[key] = self.add_window([function], partition, order, frame)[0]
        value = qe.col(self.finished[key])
        return value if isinstance(e, Pick) else value.is_not_null()


@dataclass
class Lookup:
    """What must hold for the rows of a line."""
    line: Rows
    other: Frame
    equal: list[tuple[str, str, bool]] = field(default_factory=list)  # Columns of both sides, and whether missing matches missing.
    cut: list[tuple[str, Expr]] = field(default_factory=list)
    known: list[Expr] = field(default_factory=list)
    rest: list[Expr] = field(default_factory=list)
    after: list[Expr] = field(default_factory=list)  # Those of `rest` that need more than the two rows.
    later: list[Expr] = field(default_factory=list)  # A condition on the last n rows.

    def range(self):
        """The cut as distances from one time: (time, start, end, which ends count), if it has this form."""
        lower, upper = [], []
        for op, value in self.cut:
            base, shift = distance(value)
            if op in ("from", "after", "at"):
                lower.append((base, shift, op != "after"))
            if op in ("through", "before", "at"):
                upper.append((base, shift, op != "before"))
        for value in self.known:
            base, shift = distance(value)
            upper.append((base, shift - self.line.table.delay, True))
        if len(lower) > 1 or len(upper) > 1 or not lower + upper:
            return None
        bases = [base for base, _, _ in lower + upper]
        if isinstance(bases[0], Literal) or any(fingerprint(base) != fingerprint(bases[0]) for base in bases):
            return None
        is_date = bases[0].type.name == "date"

        def amount(shift):
            return (shift, "day") if is_date else shift
        start = amount(lower[0][1]) if lower else None
        end = amount(upper[0][1]) if upper else None
        ends = (not lower or lower[0][2], not upper or upper[0][2])
        return bases[0], start, end, {(True, True): "both", (True, False): "left", (False, True): "right", (False, False): "none"}[ends]

    def span(self):
        """The time, start and end of a range that is closed on both sides."""
        found = self.range() if self.cut else None
        return found[:3] if found and found[1] is not None and found[2] is not None and isinstance(found[1], int) else None


def distance(e: Expr) -> tuple[Expr, int]:
    """A time as another time and a fixed distance from it: nanoseconds, or days for a date."""
    if isinstance(e, Call) and e.name in ("add", "subtract") and isinstance(e.args[1], Literal) and e.args[0].type.name == "instant":
        base, shift = distance(e.args[0])
        return base, shift + (e.args[1].value if e.name == "add" else -e.args[1].value)
    if isinstance(e, Call) and e.name == "add_period" and not e.detail[0]:
        base, shift = distance(e.args[0])
        return base, shift + e.detail[1]
    return e, 0


class Held(Column):
    """A value that already stands in a column of the frame."""

    def __init__(self, name: str, kind: Type, value: Expr | None = None):
        super().__init__(_HELD, name, kind)
        self.value = value


class _Held:
    kind, number, index = "held", -1, 0


_HELD = _Held()
_where = Frame.where
Frame.where = lambda self, e: e.name if isinstance(e, Held) else _where(self, e)


def end_of_day(x: qe.Expr, clock: Type, reach: tuple[int, int] | None) -> qe.Expr:
    """The end of a date, missing outside of the years that time zones have."""
    return day_plus(x, zone(clock.zone).end, reach or (FIRST_DAY, LAST_DAY))


def floor_to(x: qe.Expr, size: int) -> qe.Expr:
    return x - floor_mod(x, size)


def walk_all(exprs: Iterable[Expr]) -> Iterable[Expr]:
    for e in exprs:
        yield from walk(e)


def rebind(e: Aggregate, line: Rows) -> Aggregate:
    """The same aggregate over the same rows under the number of another one."""
    def change(x: Expr) -> Expr | None:
        return Column(line.row, x.name, x.type) if isinstance(x, Column) and x.row is e.line.row else None
    return replace(e, line=line, args=[rewrite(arg, change) for arg in e.args], condition=rewrite(e.condition, change) if e.condition is not None else None)


def empty_value(kind: qe.Type):
    """Some value of a type of the engine."""
    if kind == qe.Type.float64:
        return 0.0
    if kind == qe.Type.utf8:
        return ""
    if kind == qe.Type.boolean:
        return False
    if kind == DATE32:
        return date_of(0)
    return qe.lit(0).cast(kind)


def rows_once(compiler: Compiler, table: TableInfo) -> tuple[qe.Query, dict[str, str]]:
    """The rows of a finished table as one query, the same for every join."""
    if table not in compiler.once:
        names = {name: new_name(name) for name in table.columns}
        compiler.once[table] = compiler.table(table).query.select(*(qe.col(name).alias(new) for name, new in names.items())), names
    return compiler.once[table]


def open_table(compiler: Compiler, table: TableInfo) -> tuple[Frame, dict[str, str]]:
    """The rows of a finished table, in columns with names of their own. `before` is their sequence, apart from the
    number of each row, which decides last."""
    compiled = compiler.table(table)
    hidden = [name for name, _ in compiled.sort if name not in table.columns]
    names = {name: new_name(name) for name in [*table.columns, *hidden]}
    frame = Frame(compiler, compiled.query.select(*(qe.col(name).alias(new) for name, new in names.items())), names.values())
    frame.before = [(names[name], down) for name, down in compiled.sort]
    frame.identity = compiler.opened, [] if compiled.steady else list(frame.before)
    if compiler.opened in compiler.numbered:
        frame.finished["number"] = frame.number(frame.identity[1])
    compiler.opened += 1
    frame.untouched = frame.query
    return frame, {name: names[name] for name in table.columns}


class NeedsNumbers(Exception):
    """Something needs the numbers of the rows of a table, and they can only be given when it is opened."""


class Maker:
    """Compiles one table: the eight steps of section 4."""

    def __init__(self, compiler: Compiler, table: TableInfo):
        self.compiler, self.table, self.ranges = compiler, table, Ranges(compiler, table)

    def make(self) -> Compiled:
        table = self.table
        frame = {"pair": self.pair, "grid": self.grid}.get(table.kind, self.rows)()
        frame.equations = self.ranges.values
        # An error counts in every column, also if nobody reads it.
        values = [*((name, value) for _, name, value, _ in table.roles), *table.equations]
        conditions, sorts = [("a condition", part) for e in table.having for part in conjuncts(e)], [("a sort", e) for e, _ in table.sort]
        everything = [e for _, e in [*values, *conditions, *sorts]] + [e for e, _ in table.expects]
        everything = [*(wrong for e in everything if (wrong := frame.error(e)) is not None), *everything]  # First what the values can be kept of.
        if table.is_group:
            frame = self.group(frame, everything)
        for _, name, value, _ in table.roles:
            frame.own[name] = frame.column(value)
        if table.stated_key and not self.follows(table):
            twice = frame.query.group_by([frame.own[name] for name in table.own_key], [qe.count_rows().alias("copies#")]).filter(qe.col("copies#") > 1)
            self.compiler.checks.append((f"two rows of {table.name} have the same key ({', '.join(table.own_key)})", twice))
        frame.series = [frame.own[name] for name in table.own_series]
        frame.order = [(frame.own[name], down) for name, down in table.own_order]
        frame.clock = table.own_clock
        frame.span = lambda: self.ranges.own(table.own_order[0][0])
        if table.kind == "row":
            source = table.sources[0]
            same = (source.series, source.order) == (table.own_series, table.own_order)
            known = {*frame.series, *(name for name, _ in frame.order)} if same else set()
            further = [key for key in frame.before if key[0] not in known]
            frame.further = further
            frame.moved |= bool(further)
        elif table.kind == "group":
            frame.ties = [(name, False) for name in ([frame.own[name] for name in table.own_key] if table.own_key else frame.group)]
        frame.prepare(everything)
        for name, value in table.equations:
            if name not in frame.own:
                frame.own[name] = frame.column(value)
        frame.demand([(f"{table.name}.{name}", value) for name, value in values])
        for condition, line in table.expects:
            frame.demand([(f"line {line}", condition)], condition=True)
            wrong = frame.query.filter(~qe.coalesce(frame.get(condition), False))
            self.compiler.checks.append((f"line {line}: `expect` is not true for a row of {table.name}", wrong))
        for what, condition in conditions:
            frame.demand([(f"{table.name}, {what}", condition)])
            frame.filter(frame.get(condition))
        frame.demand([(f"{table.name}, {what}", e) for what, e in sorts])
        return self.publish(frame)

    def follows(self, table: TableInfo) -> bool:
        """Whether a stated key needs no check: if it tells the rows of every source apart, it tells apart what is made of them."""
        if table.kind not in ("row", "pair"):
            return False
        roles = {name: value for _, name, value, _ in table.roles}
        known = {(value.row.index, value.name) for value in (roles.get(name) for name in table.own_key)
                 if isinstance(value, Column) and value.row.kind == "source"}
        same = [{(side.row.index, side.name) for side in part.args} for where in table.where for part in conjuncts(where)
                if isinstance(part, Call) and part.name == "==" and all(isinstance(side, Column) and side.row.kind == "source" for side in part.args)]
        for _ in same:
            for pair in same:
                if pair & known:
                    known |= pair
        for index, source in enumerate(table.sources):
            names = {name for i, name in known if i == index}
            keys = [set(source.key)] if source.key else []
            if self.compiler.table(source).unique and not source.walked:
                keys.append({*source.series, *(name for name, _ in source.order)})
            if not any(key <= names for key in keys):
                return False
        return True

    def unique(self) -> bool:
        """Whether series and order tell all rows apart. Said only of groups, whose keys do that and keep their values here."""
        table = self.table
        names = {*table.own_series, *(name for name, _ in table.own_order)}
        return table.kind == "group" and table.split is None and names >= {name for name, _ in table.keys} and bool(names)

    def publish(self, frame: Frame) -> Compiled:
        table, unique = self.table, self.unique()
        series, order = table.own_series, table.own_order
        sequence = [*((frame.own[name], False) for name in series), *((frame.own[name], down) for name, down in order)]
        if not unique and (frame.moved or table.sort):
            sequence += frame.ties
        steady = not frame.moved
        sort = [(frame.column(e), down) for e, down in table.sort]
        if table.first is not None:
            count, names = table.first
            # Every tie is decided here, so that it does not matter how the engine finds the first rows.
            along = [*sort, *((frame.own[name], False) for name in series), *((frame.own[name], down) for name, down in order), *frame.ties]
            if names:
                number = frame.add_window([qe.row_number()], [frame.own[name] for name in names], along, None)[0]
                frame.filter(qe.col(number) <= count)
                steady = False
            else:
                frame.query = frame.query.sort(*(name for name, _ in along), descending=[down for _, down in along]).limit(count)
                steady = True
            sequence = along[len(sort):]
        first: dict[str, bool] = {}
        for name, down in [*sort, *sequence]:  # A column that comes again decides nothing any more.
            first.setdefault(name, down)
        keys = list(first.items())
        names = {}
        for name in table.columns:
            names.setdefault(frame.own[name], name)
        hidden = [column for column, _ in keys if column not in names]
        query = frame.query.select(*(qe.col(frame.own[name]).alias(name) for name in table.columns), *hidden)
        return Compiled(query, [(names.get(column, column), down) for column, down in keys], unique and not sort, steady, self.ranges.own, self.ranges.most_rows)

    # Steps 1 and 2

    def rows(self) -> Frame:
        frame, names = open_table(self.compiler, self.table.sources[0])
        frame.sources, frame.ranges = [names], self.ranges
        frame.moved = not self.compiler.table(self.table.sources[0]).steady
        if self.table.is_group:  # The members keep the sequence of the source.
            frame.order, frame.further = frame.before, []
        self.where(frame)
        return frame

    def where(self, frame: Frame, conditions: list[Expr] | None = None) -> None:
        for condition in conditions if conditions is not None else self.table.where:
            for part in conjuncts(condition):
                frame.demand([(f"{self.table.name}, `where`", part)])
                if not self.semi_join(frame, part):
                    frame.filter(frame.get(part))

    @staticmethod
    def semi_join(frame: Frame, part: Expr) -> bool:
        """`where exists(…)` keeps rows with a partner, without looking for all of them."""
        found = part.args[0] if isinstance(part, Call) and part.name == "not" else part
        if not isinstance(found, IsThere) or not isinstance(found.picked.line, Rows) or found.picked.way == "key":
            return False
        line = found.picked.line
        if line.cut or line.last is not None:
            return False
        lookup = frame.analyze(line, found.picked.condition)
        if any(not isinstance(x, (Column, Call, Literal, Parameter)) for rest in lookup.rest for x in walk(rest)):
            return False
        frame.bound[line.row.number] = lookup.other.bound[line.row.number]
        near = all_of(*(frame.get(rest) for rest in lookup.rest)) if lookup.rest else None
        left_on, right_on, query = frame.key_columns(lookup)
        how = "semi" if found is part else "anti"
        frame.query = frame.matched(query, left_on, right_on, how, near) if left_on else frame.query.join(query, how=how, filter=qe.lit(True) if near is None else near)
        return True

    def pair(self) -> Frame:
        table = self.table
        frames, sequence = [], []
        for index in (0, 1):
            frame, names = open_table(self.compiler, table.sources[index])
            sequence += [*frame.before, (frame.numbered(), False)]
            frames.append((frame, names))
        (left, left_names), (right, right_names) = frames
        left.sources, left.ranges, right.ranges = [left_names, right_names], self.ranges, self.ranges
        rows = table.source_rows
        equal, rest = [], []

        def side(e: Expr) -> set[int]:
            return {part.row.index for part in walk(e) if isinstance(part, Column) and part.row.kind == "source"}

        simple = (Column, Call, Literal, Parameter)
        parts = [part for condition in table.where for part in conjuncts(condition)]
        # From the first condition that can be an error on, they are asked one after the other, of the pairs that are left.
        first = next((i for i, part in enumerate(parts) if left.error(part) is not None), len(parts))
        for part in parts[:first]:
            is_simple = all(isinstance(x, simple) for x in walk(part))
            if is_simple and side(part) == {0}:
                left.filter(left.get(part))
            elif is_simple and side(part) == {1}:
                right.sources = left.sources
                right.filter(right.get(part))
            elif is_simple and isinstance(part, Call) and part.name == "==" and sorted(map(sorted, map(side, part.args))) == [[0], [1]]:
                a, b = part.args if side(part.args[0]) == {0} else part.args[::-1]
                right.sources = left.sources
                x, y, exact = join_keys(left.get(a), right.get(b), a.type, b.type)
                equal.append((left.add(x), right.add(y)))
                if not exact:
                    rest.append(part)
            else:
                rest.append(part)
        del rows
        near = [part for part in rest if all(isinstance(x, simple) for x in walk(part))]
        test = all_of(*(left.get(part) for part in near)) if near else None
        joined = Frame(self.compiler, *left.join(right.query, [a for a, _ in equal], [b for _, b in equal], test, [*left.columns, *right.columns]))
        joined.sources, joined.ranges = left.sources, self.ranges
        joined.ties = sequence
        joined.moved = True
        joined.finished["number"] = joined.number(sequence)
        self.where(joined, [*(part for part in rest if not any(part is other for other in near)), *parts[first:]])
        return joined

    def grid(self) -> Frame:
        table, grid = self.table, self.table.grid
        frame, names = open_table(self.compiler, table.sources[0])
        frame.sources, frame.ranges = [names], self.ranges
        frame.demand([(f"{table.name}.{grid.name}", grid.begin), (f"{table.name}.{grid.name}", grid.stop)])
        sequence = [*frame.before, (frame.numbered(), False)]
        begin, stop = frame.column(grid.begin), frame.column(grid.stop)
        a, b = qe.col(begin), qe.col(stop)
        if isinstance(grid.step, int):
            # In steps, as two instants can lie further apart than an Int64 holds. This can be one point too many.
            step = grid.step
            length = qe.if_else(b < a, -1, (b.int_divide(step).cast(WIDE) - a.int_divide(step).cast(WIDE)).cast(INT64) + 1)
        else:
            months, step = grid.step
            if months:
                length, step = (b.year().cast(INT64) * 12 + b.month().cast(INT64)) - (a.year().cast(INT64) * 12 + a.month().cast(INT64)), months
            else:
                length = b.date_diff_days(a)
        # One point more than needed, and then the test of the last one.
        count = frame.add(qe.if_else(length < 0, 0, (length if isinstance(grid.step, int) else length.int_divide(step)) + 1), "count")
        most = frame.query.select(qe.col(count).max().alias("most")).collect().to_arrow().column("most")[0].as_py() or 0
        number = new_name("i")
        steps = self.compiler.session.sql(f'SELECT i AS "{number}" FROM range({most}) r(i)')
        query = frame.query.join(steps, how="inner", filter=qe.col(number) < qe.col(count))
        frame.replace(query.select(*frame.columns, number), [number])
        i = qe.col(number)
        point = a.cast(WIDE) + i.cast(WIDE) * literal(grid.step, WIDE_TYPE) if isinstance(grid.step, int) else a.date_add_interval("month", i * step) if grid.step[0] else a.date_add_days(i * step)
        name = frame.add(point, grid.name)
        if isinstance(grid.step, int):  # The one point too many can be no instant any more.
            frame.filter(qe.col(name) <= b.cast(WIDE) if grid.closed else qe.col(name) < b.cast(WIDE))
            name = frame.add(qe.col(name).cast(INT64), grid.name)
        else:
            frame.filter(qe.col(name) <= b if grid.closed else qe.col(name) < b)
        frame.own[grid.name] = name
        frame.ties = [*sequence, (number, False)]
        frame.moved = True
        frame.finished["number"] = frame.number(frame.ties)
        self.where(frame)
        return frame

    # Step 3

    def group(self, members: Frame, everything: list[Expr]) -> Frame:
        table = self.table
        members.demand([(f"{table.name}.{name}", value) for name, value in table.keys])
        keys = {name: members.column(value) for name, value in table.keys}
        members.own = dict(keys)
        members.group = list(dict.fromkeys(keys.values()))
        if table.sources[0].time:
            source = table.sources[0]
            members.times, members.clock, members.span = members.sources[0][source.time], source.clock, lambda: self.compiler.table(source).reach(source.time)
        if table.split is not None:  # Here the members follow the series and order of the source, however it is sorted.
            names = members.sources[0]
            stated = [*((names[name], False) for name in table.sources[0].series), *((names[name], down) for name, down in table.sources[0].order)]
            members.order = [*stated, *(key for key in members.order if key[0] not in dict(stated))]
            members.series = members.group
            members.demand([(f"{table.name}, `split when`", table.split)], condition=True)
            begins = members.add(qe.if_else(qe.coalesce(members.get(table.split), False), 1, 0))
            number = members.add_window([qe.col(begins).sum()], members.group, members.along(), qe.rows_between(None, 0))[0]
            members.series = []
            members.group = [*members.group, members.add(qe.col(number).cast(INT64), "session")]
        nodes: dict[str, Aggregate] = {}

        def collect(e: Expr) -> None:
            if isinstance(e, Aggregate) and isinstance(e.line, Members):
                nodes.setdefault(fingerprint(e), e)
                return
            for part in e.parts():
                collect(part)

        for e in everything:
            collect(e)
        for e in nodes.values():
            members.bound[e.line.row.number] = members.sources[0]
        members.prepare([part for e in nodes.values() for part in [*e.args, *([e.condition] if e.condition is not None else [])]])
        pieces = {key: members.group_piece(e) for key, e in nodes.items()}
        columns = {key: [new_name("g") for _ in piece.parts] for key, piece in pieces.items()}
        parts = [part.alias(name) for key, piece in pieces.items() for part, name in zip(piece.parts, columns[key])]
        if members.group:
            query = members.query.group_by(members.group, parts)
            names = [*members.group, *(name for mine in columns.values() for name in mine)]
        else:
            parts = parts or [qe.count_rows().alias(new_name("g"))]
            query = members.query.select(*parts)
            names = [f.name for f in query.schema.fields]
        frame = Frame(self.compiler, query, names)
        frame.moved, frame.ranges = True, self.ranges
        frame.group = members.group
        frame.own = dict(keys)
        frame.equations = {name: value for name, value in members.equations.items() if name not in keys}
        frame.finish([(e, pieces[key], columns[key], None) for key, e in nodes.items()])
        return frame
