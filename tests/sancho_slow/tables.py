"""The meaning of a program: section 4 for tables, section 6 and appendix A for expressions. Row by row, and every row anew."""
from __future__ import annotations

from dataclasses import replace
import datetime
import math
import operator

from . import functions, zones
from .aggregates import Options, Step, aggregate, mean
from .core import Aggregate, Expr, Members, Own, Pick, Rows, Table
from .lines import (cut_rows, end_of_time, first_for_each, groups, has_no_range, known_at, last_rows, last_span, moved, next_rows, next_span, peers, series_of, shifted,
                    stretches, valid_row, with_keys)
from .values import (EPOCH, NeverMissing, ProgramFails, TooLarge, Type, among, all_same, arithmetic, both, compare, converted, either, fits, negated, rounded, same,
                     stably_sorted, to_float)


class Row:
    """A row that is finished or being made. `line` are the rows of its series, and `at` is its place there."""
    def __init__(self, values: dict | None = None, sources: list[Row] | None = None, members: list[Row] | None = None):
        self.values, self.sources, self.members = values or {}, sources or [], members or []
        self.line: list[Row] = [self]
        self.at = 0


def put_in_lines(lines: list[list[Row]]) -> None:
    for line in lines:
        for at, row in enumerate(line):
            row.line, row.at = line, at


def column(name: str):
    return lambda row: row.values[name]


def by_order(table_lines) -> list[tuple]:
    return [(column(name), down) for name, down in table_lines.order]


def by_time(table: Table) -> list[tuple]:
    """How `first` and `last` go over the rows of a table that stand as it gives them: those of one time, and all without a time, stay so."""
    return by_order(table.seen)[:1] if table.timed else []


def by_lines(table_lines) -> list[tuple]:
    return [*((column(name), False) for name in table_lines.series), *by_order(table_lines)]


def by_key(expressions: list[Expr]):
    """Every lookup by key in them. Each is made for every row or member, also where nobody asks for its value."""
    for e in expressions:
        line = e.info.line if isinstance(e.info, (Aggregate, Pick)) else None
        yield from by_key([*e.parts, *([e.info.condition] if line and e.info.condition else []), *([part for _, part in (*line.keys, *line.cut)] if isinstance(line, Rows) else [])])
        if e.op == "pick" and e.info.way == "key":
            yield e.info


def of_row_only(e: Expr, name: str) -> bool:
    """Whether an expression reads nothing but this walked row."""
    return e.info[0] == name if e.op == "column" else e.op not in ("pick", "there", "aggregate", "shift", "line", "at") and all(of_row_only(part, name) for part in e.parts)


def in_parts(e: Expr | None) -> list[Expr]:
    """A condition as its parts, all of which have to be true."""
    return [] if e is None else [part for one in e.parts for part in in_parts(one)] if e.op == "and" else [e]


class Program:
    """The tables of a program with data for its inputs: for each a list of rows, each a dictionary."""
    def __init__(self, data: dict[str, list[dict]]):
        self.data = data
        self.open: str | None = None  # Why the program can also end with an error, if nothing that somebody asks for has one.
        self.made: dict[int, list[Row]] = {}
        self.found: dict[tuple, dict[tuple, list[Row]]] = {}

    def rows(self, table: Table) -> list[Row]:
        if id(table) not in self.made:
            self.made[id(table)] = Making(self, table).finished()
        return self.made[id(table)]

    def rows_with(self, table: Table, names: list[str], values: list) -> list[Row]:
        """The rows of a table that have the same values in these columns, by time. Those of one time, and all without a time, stand as the table gives them."""
        def mark(values: list) -> tuple:  # Equal for values that are the same, so that not every lookup has to look at every row.
            return tuple("NaN" if value != value else value for value in values)

        def of_row(row: Row) -> list:
            return [row.values[name] for name in names]
        known = (id(table), *names)
        if known not in self.found:
            self.found[known] = {}
            for row in stably_sorted(self.rows(table), by_time(table)):
                self.found[known].setdefault(mark(of_row(row)), []).append(row)
        return with_keys(self.found[known].get(mark(values), []), values, of_row)


class Making:
    """One table while it is made. `rows` are those of section 4 after step 4."""
    def __init__(self, program: Program, table: Table):
        self.program, self.table = program, table
        self.rows: list[Row] = []
        self.by_time: list[Row] = []  # The same rows for `within`.
        self.along: dict[tuple[int, int, bool], object] = {}  # The values of windows, which can stand inside of one another, by the expression and the row.
        self.for_all_rows = False  # Whether something is computed for each row, also where nobody asks for it.

    # Section 4

    def finished(self) -> list[Row]:
        table = self.table
        self.rows = self.bindings()
        for e in table.where:
            self.keep(e)
        rows = self.grouped(self.rows)
        for name, e in table.roles:
            for row in rows:
                row.values[name] = self.value(e, row, {})
        self.must_be_unique(rows)
        self.rows = rows
        if table.timed or not table.sorted:
            self.rows = stably_sorted(rows, [*by_lines(table.lines), *((column(name), False) for name in table.key)])
        self.by_time = stably_sorted(rows if table.sorted else self.rows, by_time(table))
        put_in_lines(series_of(self.rows, self.series_values) if table.lines.series or table.lines.order else [self.rows])
        if not table.sorted:
            rows = self.rows
        for name, e in table.equations:
            self.look_along_all(e)
            for row, value in [(row, self.value(e, row, {})) for row in rows]:
                row.values[name] = value
        if not all(self.holds(e, row, {}) for e in table.expects for row in rows):
            raise ProgramFails(f"{table.name}: a row does not have what the program expects")
        rows = [row for row in rows if all(self.holds(e, row, {}) for e in table.having)]
        keyed = [(row, [self.value(e, row, {}) for e, _ in table.sort]) for row in rows]
        rows = [row for row, _ in stably_sorted(keyed, [(lambda pair, at=at: pair[1][at], down) for at, (_, down) in enumerate(table.sort)])]
        if table.first:
            count, names = table.first
            rows = first_for_each(rows, count, lambda row: [row.values[name] for name in names])
        return [Row({name: row.values[name] for name in table.columns}) for row in rows]

    def keep(self, e: Expr) -> None:
        """Drops the rows for which a condition is not true. The second part of an `and` is only about those that the first one leaves."""
        if e.op == "and":
            for part in e.parts:
                self.keep(part)
            return
        self.look_along_all(e)
        self.rows = [row for row in self.rows if self.holds(e, row, {})]

    def look_along_all(self, e: Expr) -> None:
        self.for_all_rows = True
        self.look_along(e)
        self.for_all_rows = False

    def look_along(self, e: Expr) -> None:
        """Computes every aggregate and every lookup by key for every row or group, and what windows look along. So an error in it counts, also where no row looks at it,
        or in the branch of an `if` that is not taken (6.6). The engine can also calculate a line that a condition reads before it looks at the condition."""
        line = e.info.line if isinstance(e.info, (Aggregate, Pick)) else None
        if isinstance(line, Members):  # Whatever stands inside is about them.
            asked = list(by_key([*e.parts, *([e.info.condition] if e.info.condition else [])]))
            for row in self.rows:
                for member in row.members if asked else ():
                    for pick in asked:
                        self.picked(pick, row, {line.row: member})
                self.value(e, row, {})
            return
        if isinstance(line, Rows) and e.op == "aggregate":
            self.look_at_other_rows(e)
        inner = [*e.parts, *([e.info.condition] if line and e.info.condition else [])]
        inner += line.within if isinstance(line, Own) else [*(part for _, part in (*line.keys, *line.cut)), *([line.condition] if line.condition else [])] if isinstance(line, Rows) else []
        for part in inner:
            self.look_along(part)
        for row in self.rows if e.op in ("shift", "aggregate", "line") or e.op == "pick" and e.info.way == "key" else ():
            if e.op == "pick":
                self.picked(e.info, row, {})
            elif e.op != "aggregate":
                self.value(e.parts[0], row, {})
            elif e.info.walks:
                if e.info.condition is None or self.holds(e.info.condition, row, {}):
                    for part in e.parts:
                        self.value(part, row, {})
                # Also where a full window is still too short, and nobody sees the value.
                self.aggregated(replace(e.info, line=replace(line, full=False)), e.parts, e.type, row, {})
            else:
                self.value(e, row, {})

    def look_at_other_rows(self, e: Expr) -> None:
        """What an aggregate over another table computes from a row of that table alone can be computed for all of its rows, before anybody chooses some. So it
        is open whether an error in a row that nobody asks for counts, but for an int that does not fit: that counts only in the others. If somebody has to look
        for the row that is valid at the beginning, it is open for the rows before it, too, if there is a range that begins."""
        name, chooses = e.info.line.row, in_parts(e.info.condition)
        guards = [part for part in chooses if of_row_only(part, name)]
        for row in self.program.rows(e.info.line.table):
            walked = {name: row}
            try:
                for part in in_parts(e.info.line.condition):
                    if of_row_only(part, name):
                        self.value(part, row, walked)
            except ProgramFails as error:
                self.program.open = str(error)
            try:
                if not all(self.holds(part, row, walked) for part in guards):
                    continue
            except ProgramFails as error:
                if not isinstance(error, TooLarge):
                    self.program.open = str(error)
                continue
            for part in e.parts:
                try:
                    if of_row_only(part, name):
                        self.value(part, row, walked)
                except TooLarge:
                    pass
                except ProgramFails as error:
                    self.program.open = str(error)
        if e.info.line.valid:
            line = replace(e.info.line, valid=False, cut=[(word, bound) for word, bound in e.info.line.cut if word not in ("from", "after")])
            try:
                for row in self.rows:
                    if not has_no_range([(word, self.value(bound, row, {})) for word, bound in e.info.line.cut]):
                        self.aggregated(replace(e.info, line=line, function="count"), e.parts, Type("int"), row, {})
            except ProgramFails as error:
                self.program.open = str(error)

    def series_values(self, row: Row) -> list:
        return [row.values[name] for name in self.table.lines.series]

    def must_be_unique(self, rows: list[Row]) -> None:
        if self.table.unique is not None:
            seen = series_of(rows, lambda row: [row.values[name] for name in self.table.unique])
            if any(len(line) > 1 for line in seen):
                raise ProgramFails(f"{self.table.name}: two rows have the same key")

    def bindings(self) -> list[Row]:
        table = self.table
        if table.kind == "input":
            return [Row(dict(values)) for values in self.program.data[table.name]]
        sources = [self.program.rows(source) for source in table.sources]
        if table.kind == "or":
            return [Row({name: converted(row.values[name], source.columns[name], want) for name, want in table.columns.items()})
                    for source, rows in zip(table.sources, sources) for row in rows]
        if table.kind == "pair":
            return [Row(sources=[a, b]) for a in sources[0] for b in sources[1]]
        if table.kind == "grid":
            return [made for row in sources[0] for made in self.points(row)]
        return [Row(sources=[row]) for row in sources[0]]

    def points(self, source: Row) -> list[Row]:
        """The rows `t = A + k D` of a grid for one row of its source."""
        name, begin, stop, closed, step = self.table.grid
        start = Row(sources=[source])
        first, last = self.value(begin, start, {}), self.value(stop, start, {})
        made: list[Row] = []
        while True:
            k = len(made)
            point = moved(first, step * k if isinstance(step, int) else (step[0] * k, step[1] * k), 1)
            if point is None or point > last or point == last and not closed:
                return made
            made.append(Row({name: point}, [source]))

    def grouped(self, rows: list[Row]) -> list[Row]:
        table = self.table
        for _, e in table.keys if table.kind == "group" else ():
            self.look_along_all(e)
        if table.kind in ("one", "group") and not table.split:
            rows = stably_sorted(rows, [(lambda row, value=value: value(row.sources[0]), down) for value, down in by_time(table.sources[0])])
        if table.kind == "one":
            return [Row(members=[row.sources[0] for row in rows])]
        if table.kind != "group":
            return rows
        made = []
        for keys, line in groups(rows, lambda row: [self.value(e, row, {}) for _, e in table.keys]):
            parts = [line]
            if table.split:
                walked = stably_sorted(line, [(lambda row, value=value: value(row.sources[0]), down) for value, down in by_lines(table.sources[0].seen)])
                put_in_lines([walked])
                parts = stretches(walked, lambda row: self.holds(table.split, row, {}))
            for part in parts:
                made.append(Row({name: key for (name, _), key in zip(table.keys, keys)}, members=[row.sources[0] for row in part]))
        return made

    # Section 6

    def holds(self, e: Expr, row: Row, walked: dict) -> bool:
        """What a condition takes: exactly what is true. The first operand of an `and` that is not true settles it (2.3)."""
        if e.op == "and":
            return all(self.holds(part, row, walked) for part in e.parts)
        return self.value(e, row, walked) is True

    def value(self, e: Expr, row: Row, walked: dict):
        """The value of an expression for the current row and the walked rows of the aggregates around it."""
        found = self.computed(e, row, walked)
        # What nobody asks for can be about a row for which a condition around it is not true.
        if found is None and not e.type.optional and not self.for_all_rows:
            raise NeverMissing(f"`{e.op}` of the type {e.type} is missing in a row of {self.table.name}")
        return found

    def computed(self, e: Expr, row: Row, walked: dict):
        if e.op == "value":
            return e.info
        if e.op == "line":
            return self.value(e.parts[0], row, walked)
        if e.op == "column":
            whose, name = e.info
            return (row if whose == "own" else row.sources[whose] if isinstance(whose, int) else walked[whose]).values[name]
        if (e.op == "shift" or e.op == "aggregate" and e.info.walks) and not walked:
            if (at := (id(e), id(row), self.for_all_rows)) not in self.along:
                self.along[at] = self.looked(e, row, walked)
            return self.along[at]
        if e.op in ("shift", "aggregate"):
            return self.looked(e, row, walked)
        if e.op == "at":
            return self.value(e.parts[0], walked[e.info], walked)
        if e.op in ("pick", "there"):
            picked = self.picked(e.info, row, walked)
            if e.op == "there":
                return picked is not None
            return None if picked is None else self.value(e.parts[0], row, {**walked, e.info.line.row: picked})
        if e.op in ("and", "or"):
            settle, result = (both, True) if e.op == "and" else (either, False)
            for part in e.parts:
                result = settle(result, lambda: self.value(part, row, walked))
            return result
        if e.op == "if":
            return self.value(e.parts[1 if self.value(e.parts[0], row, walked) is True else 2], row, walked)
        if e.op == "otherwise":
            first = self.value(e.parts[0], row, walked)
            return first if first is not None else self.value(e.parts[1], row, walked)
        return operation(e, [self.value(part, row, walked) for part in e.parts])

    def looked(self, e: Expr, row: Row, walked: dict):
        if e.op == "aggregate":
            return self.aggregated(e.info, e.parts, e.type, row, walked)
        other = shifted(row.line, row.at, e.info)
        return None if other is None else self.value(e.parts[0], other, walked)

    def picked(self, pick: Pick, row: Row, walked: dict) -> Row | None:
        if pick.way == "key" and len(self.program.rows_with(pick.line.table, [name for name, _ in pick.line.keys], [self.value(e, row, walked) for _, e in pick.line.keys])) > 1:
            raise ProgramFails(f"{pick.line.table.name} has several rows with one key")
        found, _ = self.line(pick.line, row, walked)
        found = [r for r in found if pick.condition is None or self.holds(pick.condition, row, {**walked, pick.line.row: r})]
        if pick.way == "single" and len(found) > 1:
            raise ProgramFails("there are two rows where the program takes a single one")
        return None if not found else found[-1 if pick.way == "last" else 0]

    def aggregated(self, a: Aggregate, args: list[Expr], result: Type, row: Row, walked: dict):
        if a.function == "time_mean":
            return self.over_time(a, args[0], row, walked)
        line, short = self.line(a.line, row, walked)
        if short:
            return None
        steps, current = [], None
        end = self.end_of(a.line) if a.options.get("half_life_time") is not None else lambda r: 0
        for place, r in enumerate(line):
            here, rows = (r, walked) if a.walks else (row, {**walked, a.line.row: r})
            if a.condition is not None and not self.holds(a.condition, here, rows):
                continue
            values = [self.value(arg, here, rows) for arg in args]
            if any(value is None for value in values):
                continue
            steps.append(Step(values, place, end(r)))
            current = steps[-1] if r is row else current
        options = Options(**a.options, kinds=[arg.type for arg in args], current=current, length=len(line), last_end=max((step.end for step in steps), default=None))
        return aggregate(a.function, steps, options, result)

    def over_time(self, a: Aggregate, arg: Expr, row: Row, walked: dict):
        """A mean over time, moment by moment: between two times at which something changes, the value is that of the last row that has come."""
        rows, time = self.line(a.line, row, walked)[0], column(a.line.table.seen.order[0][0])
        bounds = {word: self.value(e, row, walked) for word, e in a.line.cut}
        if not rows or None in bounds.values():
            return None
        ends, most = bounds.get("through", bounds.get("before")), None if isinstance(a.line.valid, bool) else a.line.valid
        begins = bounds.get("from", bounds.get("after", time(rows[0])))

        def of(other: Row) -> object:
            rows_then = {**walked, a.line.row: other}
            return None if a.condition is not None and not self.holds(a.condition, row, rows_then) else self.value(arg, row, rows_then)

        def holds(moment, still) -> object:
            last = [r for r in rows if time(r) <= moment][-1:]
            return None if not last or most is not None and not still(moment - time(last[0]), most) else of(last[0])

        for other in rows:  # An error counts also in a value that holds for no time.
            of(other)
        changes = [begins, ends, *(time(r) for r in rows), *(time(r) + most for r in rows if most is not None)]
        moments = sorted({moment for moment in changes if begins <= moment <= ends})
        stretches = [(holds(start, operator.lt), end - start) for start, end in zip(moments, moments[1:])]
        known = [(value, length) for value, length in stretches if value is not None]
        return mean([value for value, _ in known], [length for _, length in known]) if known else holds(ends, operator.le)

    def end_of(self, line: Members | Own | Rows):
        """The end of the time of a walked row."""
        lines = self.table.lines if isinstance(line, Own) else (line.table if isinstance(line, Rows) else self.table.sources[0]).seen
        return lambda row: end_of_time(row.values[lines.order[0][0]], lines.clock)

    def line(self, line: Members | Own | Rows, row: Row, walked: dict) -> tuple[list[Row], bool]:
        """The rows of a line, and whether a full window is too short."""
        if isinstance(line, Members):
            return row.members, False
        if isinstance(line, Own):
            rows = self.window(line, row, walked)
            return rows, line.full and len(rows) < line.count
        table = line.table
        rows = self.program.rows_with(table, [name for name, _ in line.keys], [self.value(e, row, walked) for _, e in line.keys])
        chosen, valid = rows, None
        if line.valid:  # The condition says first which rows there are.
            chosen = [r for r in rows if line.condition is None or self.holds(line.condition, row, {**walked, line.row: r})]
        if line.cut:
            time, clock = table.seen.order[0][0], table.seen.clock
            cut = [(word, self.value(e, row, walked)) for word, e in line.cut], column(time), lambda r: known_at(r.values[time], clock, table.period) + table.delay
            rows = cut_rows(rows, *cut)
            valid = valid_row(chosen, *cut, None if line.valid is True else line.valid) if line.valid else None
        if line.condition is not None:
            rows = [r for r in rows if self.holds(line.condition, row, {**walked, line.row: r})]
        if valid and all(r is not valid for r in rows):
            rows = [valid, *rows]
        if line.last is None:
            return rows, False
        return rows[max(0, len(rows) - line.last):], line.full and len(rows) < line.last

    def window(self, line: Own, row: Row, walked: dict) -> list[Row]:
        if line.way == "within":
            return peers(self.by_time, row, lambda r: [self.value(e, r, walked) for e in line.within])
        if line.way == "history":
            return row.line[:row.at + 1]
        if line.count is not None:
            return (last_rows if line.way == "last" else next_rows)(row.line, row.at, line.count)
        return (last_span if line.way == "last" else next_span)(row.line, row.at, line.span, column(self.table.lines.order[0][0]))


# Operations and functions that are missing if an argument is, and those with a rule of their own (2.3)

COMPARISONS = {"==": lambda c: c == 0, "!=": lambda c: c != 0, "<": lambda c: c < 0, "<=": lambda c: c <= 0, ">": lambda c: c > 0, ">=": lambda c: c >= 0}
OF_FLOATS = {"sqrt": math.sqrt, "exp": math.exp, "ln": math.log, "log10": math.log10}


def date(day: int) -> datetime.date:
    return datetime.date.fromordinal(day + EPOCH)


# Each takes the values, the types of the arguments, the type of the result and the constants.
STRICT = {
    "minus": lambda v, t, r, i: negated(v[0], r),
    "not": lambda v, t, r, i: not v[0],
    "abs": lambda v, t, r, i: abs(v[0]) + 0.0 if r.name == "float" else fits(abs(v[0]), r),
    "sign": lambda v, t, r, i: functions.sign(v[0]),
    "mod": lambda v, t, r, i: functions.mod(*v, r),
    "floor": lambda v, t, r, i: functions.whole(v[0], math.floor),
    "ceil": lambda v, t, r, i: functions.whole(v[0], math.ceil),
    "round": lambda v, t, r, i: functions.whole(v[0], rounded),
    "round_to": lambda v, t, r, i: functions.round_to(v[0], i, r),
    "float": lambda v, t, r, i: functions.float_in(v[0]) if t[0].name == "text" else to_float(v[0]),
    "int": lambda v, t, r, i: functions.to_int(v[0], t[0]),
    "decimal": lambda v, t, r, i: functions.to_decimal(v[0], t[0], r),
    "text": lambda v, t, r, i: functions.written(v[0], t[0]),
    "length": lambda v, t, r, i: len(v[0]),
    "lower": lambda v, t, r, i: functions.lower(v[0]),
    "upper": lambda v, t, r, i: functions.upper(v[0]),
    "trim": lambda v, t, r, i: v[0].strip(functions.WHITE),
    "left": lambda v, t, r, i: v[0][:max(v[1], 0)],
    "right": lambda v, t, r, i: v[0][max(len(v[0]) - v[1], 0):] if v[1] > 0 else "",
    "substring": lambda v, t, r, i: functions.substring(*v),
    "replace": lambda v, t, r, i: v[0].replace(v[1], v[2]) if v[1] else v[0],
    "concat": lambda v, t, r, i: "".join(v),
    "starts_with": lambda v, t, r, i: v[0].startswith(v[1]),
    "ends_with": lambda v, t, r, i: v[0].endswith(v[1]),
    "contains": lambda v, t, r, i: v[1] in v[0],
    "like": lambda v, t, r, i: functions.like(*v),
    "year": lambda v, t, r, i: date(v[0]).year,
    "quarter": lambda v, t, r, i: (date(v[0]).month + 2) // 3,
    "month": lambda v, t, r, i: date(v[0]).month,
    "day": lambda v, t, r, i: date(v[0]).day,
    "weekday": lambda v, t, r, i: date(v[0]).isoweekday(),
    "floor_instant": lambda v, t, r, i: fits(v[0] // i * i, r),
    "floor_date": lambda v, t, r, i: functions.floor_date(v[0], *i),
    "floor_zoned": lambda v, t, r, i: fits(zones.beginning(i[1], functions.floor_date(zones.local(i[1], v[0])[0], *i[0])), r),
    "date_in": lambda v, t, r, i: zones.local(i, v[0])[0],
    "time_of_day": lambda v, t, r, i: zones.local(i, v[0])[1],
    "midnight": lambda v, t, r, i: fits(zones.beginning(i, v[0]), r),
    "instant": lambda v, t, r, i: fits(zones.instant_at(i, *v), r),
    "convert": lambda v, t, r, i: converted(v[0], t[0], r),
    **{name: lambda v, t, r, i, f=f: functions.of_float(f, v[0]) for name, f in OF_FLOATS.items()},
    **{sign: lambda v, t, r, i, test=test: test(compare(*v)) for sign, test in COMPARISONS.items()},
    **{sign: lambda v, t, r, i, sign=sign: arithmetic(sign, v[0], t[0], v[1], t[1], r) for sign in "+-*/^"},
}


def operation(e: Expr, values: list):
    if e.op == "same":
        return same(*values)
    if e.op == "missing":
        return values[0] is None
    if e.op == "in":
        return among(values[0], values[1:])
    if e.op in ("least", "greatest"):
        return functions.chosen(values, [part.type for part in e.parts], e.type, 1 if e.op == "greatest" else -1)
    if any(value is None for value in values):
        return None
    return STRICT[e.op](values, [part.type for part in e.parts], e.type, e.info)
