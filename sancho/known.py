"""When a value is known: the rules that refuse a program that looks ahead (section 7).

Every bound is a number of nanoseconds after the end of the time that it is measured from.
What no rule covers has no bound, so a rule that is missing here refuses a program and never
lets one through.
"""
from __future__ import annotations

from .core import (INFINITY, OWN, Aggregate, Call, Column, Expr, IsThere, Literal, Members, Own, Pick, Picked, Rows,
                   Shift, TableInfo, Type)
from .syntax import SanchoError
from .zones import zone

NEVER = -INFINITY
UNITS = [("h", 3600 * 10**9), ("min", 60 * 10**9), ("s", 10**9), ("ms", 10**6), ("us", 10**3), ("ns", 1)]


def show_duration(nanoseconds: float) -> str:
    if nanoseconds == 0:
        return "0 s"
    parts, rest = [], int(abs(nanoseconds))
    for unit, size in UNITS:
        count, rest = divmod(rest, size)
        if count:
            parts.append(f"{count} {unit}")
    return ("-" if nanoseconds < 0 else "") + " ".join(parts)


def conjuncts(expr: Expr) -> list[Expr]:
    if isinstance(expr, Call) and expr.name == "and":
        return [part for arg in expr.args for part in conjuncts(arg)]
    return [expr]


class Known:
    """The bounds of the expressions of one table. `mode` says what they are measured from:
    `source` the time of a source row, `native` the time that the header gives, `time` the time of the row."""

    def __init__(self, table: TableInfo):
        self.table = table
        self.equations: dict[str, Expr] = {}
        self.marked: set[str] = set()
        self.roles: set[str] = set()  # Keys, series and order, and the points of a grid.
        self.native: tuple[object, str] | None = None  # The row and the name of the native time.
        self.native_delay = INFINITY  # d
        self.replaced: Expr | None = None  # The equation of a time that replaces the native one.
        self.delay = INFINITY  # delta of this table
        self.shown: set[int] = set()  # The sources of a pair whose time is not after that of the row.

    # Lambda: how long the value may still depend on new data

    def until(self, expr: Expr, mode: str) -> float:
        if isinstance(expr, Column):
            return self.column_until(expr, mode)
        if isinstance(expr, Shift):
            if expr.count < 0:
                return INFINITY
            return max(self.here(mode), self.until(expr.value, mode))
        if isinstance(expr, Aggregate):
            inside = [*expr.args, *([expr.condition] if expr.condition else [])]
            return max(self.line_until(expr.line, mode), *(self.until(e, mode) for e in inside), NEVER)
        if isinstance(expr, (Pick, IsThere)):
            inside = [expr.value] if isinstance(expr, Pick) else []
            inside += [expr.picked.condition] if expr.picked.condition else []
            return max(self.line_until(expr.picked.line, mode), *(self.until(e, mode) for e in inside), NEVER)
        return max((self.until(part, mode) for part in expr.parts()), default=NEVER)

    def here(self, mode: str) -> float:
        """The delay of the rows of this table, or of the source while they are made."""
        if mode == "time":
            return self.delay
        if mode == "native":
            return self.native_delay
        return max((source.delay for source in self.table.sources if source.status == "timed"), default=NEVER)

    def column_until(self, expr: Column, mode: str) -> float:
        row = expr.row
        if row.kind == "bound" and row.table is not None:
            return self.foreign(row.table, expr.name)
        if row.kind == "own":
            if expr.name in self.marked:
                return INFINITY
            if expr.name in self.roles:
                if mode == "time":
                    return self.delay
                return self.native_delay if self.native else self.until(self.equations[expr.name], "source")
            return self.until(self.equations[expr.name], mode)
        source = self.table.sources[row.index]
        if source.status != "timed":
            return self.foreign(source, expr.name)
        if source.columns[expr.name].marked:
            return INFINITY
        if mode == "source" or self.table.kind == "pair":
            return source.delay
        return self.here(mode)

    @staticmethod
    def foreign(table: TableInfo, name: str) -> float:
        """A column of a row of another table, not counting when the row itself is known."""
        return INFINITY if table.status == "open" or table.columns[name].marked else NEVER

    def line_until(self, line, mode: str) -> float:
        if isinstance(line, Members):
            return NEVER
        if isinstance(line, Own):
            if line.way == "next":
                return INFINITY
            if line.way == "within":
                time = self.table.time
                if not any(self.is_time(e) for e in line.within) or time is None:
                    return INFINITY
                return max(self.here(mode), *(self.until(e, mode) for e in line.within))
            return self.here(mode)
        table, parts = line.table, [*(e for _, e in line.keys), *(e for _, e in line.cut), *([line.condition] if line.condition else [])]
        inside = max((self.until(e, mode) for e in parts), default=NEVER)
        if table.status == "constant":
            return inside
        return INFINITY if table.status == "open" else max(inside, self.cut_until(line, mode))

    def is_time(self, expr: Expr) -> bool:
        return isinstance(expr, Column) and (
            expr.row is OWN and expr.name == self.table.time
            or self.replaced is None and self.native is not None and (expr.row, expr.name) == self.native)

    def cut_until(self, line: Rows, mode: str) -> float:
        """h: when all rows that pass the cut are known."""
        table, bounds = line.table, [INFINITY]
        cuts = [*line.cut, *(("at", value) for column, value in line.keys if column == table.time)]
        for op, value in cuts:
            if op == "known":
                bounds.append(self.up(value, mode))
            elif op in ("through", "at"):
                bounds.append(self.up(value, mode) + table.delay)
            elif op == "before" and table.clock.name == "date":
                bounds.append(self.up_day_before(value, mode) + table.delay)
            elif op == "before":
                multiple = self.multiple(value)
                step = table.multiple if table.multiple and multiple and multiple % table.multiple == 0 else 0
                bounds.append(self.up(value, mode) - step + table.delay)
        return min(bounds)

    # Bounds of times

    def up(self, expr: Expr, mode: str) -> float:
        return self.bounds(expr, mode)[1]

    def down(self, expr: Expr, mode: str) -> float:
        return self.bounds(expr, mode)[0]

    def up_day_before(self, expr: Expr, mode: str) -> float:
        """The upper bound of a date less one day."""
        return self.minus_days(expr, mode)[1]

    def minus_days(self, expr: Expr, mode: str) -> tuple[float, float]:
        expr = self.written_out(expr)
        if isinstance(expr, Call) and expr.name == "date_in":
            return NEVER, self.up(expr.args[0], mode) + zone(expr.type.zone).comes_back
        if self.bounds(expr, mode) == (0, 0) and expr.type.zone:
            return NEVER, 0
        if isinstance(expr, Call) and expr.name == "add_period" and min(expr.detail) < 0 and max(expr.detail) <= 0:
            return self.bounds(expr, mode)
        return NEVER, INFINITY

    def written_out(self, expr: Expr) -> Expr:
        """The equation in place of a name of this table, unless it is a role."""
        while True:
            if isinstance(expr, Call) and expr.name == "present_value":  # That it is there does not make it another time.
                expr = expr.args[0]
            elif isinstance(expr, Column) and expr.row is OWN and expr.name not in self.roles and expr.name not in self.marked:
                expr = self.equations[expr.name]
            else:
                return expr

    def bounds(self, expr: Expr, mode: str) -> tuple[float, float]:
        """The least and the most that the end of `expr` lies after the end of the time that is measured from."""
        expr = self.written_out(expr)
        if expr.type.name not in ("instant", "date") or expr.type.name == "date" and not expr.type.zone:
            return NEVER, INFINITY
        if isinstance(expr, Column):
            return self.column_bounds(expr, mode)
        if isinstance(expr, Shift):
            return (NEVER, 0) if expr.count > 0 and mode == "time" and self.is_time(expr.value) else (NEVER, INFINITY)
        if isinstance(expr, Pick):
            return NEVER, self.picked_up(expr.picked, expr.value, mode)
        if not isinstance(expr, Call):
            return NEVER, INFINITY
        name, args = expr.name, expr.args
        if name in ("add", "subtract") and expr.type.name == "instant":
            time, length = (args[0], args[1]) if args[0].type.name == "instant" else (args[1], args[0])
            if not isinstance(length, Literal) or length.value is None:
                return NEVER, INFINITY
            low, high = self.bounds(time, mode)
            step = length.value if name == "add" else -length.value
            return low + step, high + step
        if name == "floor_instant":
            low, high = self.bounds(args[0], mode)
            return low - expr.detail, high
        if name == "date_in":
            low, high = self.bounds(args[0], mode)
            return low, high + zone(expr.type.zone).longest_day
        if name == "add_period":
            months, days = expr.detail
            if months <= 0 and days <= 0 and (months or days):
                return self.minus_days(args[0], mode)
            low, high = self.bounds(args[0], mode)
            return (low, high + days * zone(expr.type.zone).day_step) if months == 0 and days >= 0 else (NEVER, INFINITY)
        if name == "floor_date":
            return NEVER, self.up(args[0], mode)
        if name == "midnight" and args[0].type.zone == expr.detail:
            return NEVER, self.up_day_before(args[0], mode)
        if name == "instant_at" and args[0].type.zone == expr.detail:
            return NEVER, self.up(args[0], mode)
        if name in ("least", "greatest", "if", "otherwise"):
            values = args[1:] if name == "if" else args
            lows, highs = zip(*(self.bounds(arg, mode) for arg in values))
            if name == "least":
                present = [high for arg, high in zip(values, highs) if not arg.type.optional]
                return min(lows), min(present) if present else max(highs)
            return min(lows), max(highs)
        return NEVER, INFINITY

    def column_bounds(self, expr: Column, mode: str) -> tuple[float, float]:
        if expr.row.kind == "source":
            source = self.table.sources[expr.row.index]
            if self.table.kind == "pair":
                return (NEVER, 0) if expr.row.index in self.shown and expr.name == source.time else (NEVER, INFINITY)
            if mode == "source":
                return (0, 0) if expr.name == source.time else (NEVER, INFINITY)
        if mode == "time" and expr.row is OWN and expr.name == self.table.time:
            return 0, 0
        if self.native is not None and (expr.row, expr.name) == self.native:
            if mode == "native" or self.replaced is None:
                return 0, 0
            low, high = self.bounds(self.replaced, "native")
            return -high, -low
        return NEVER, INFINITY

    def picked_up(self, picked: Picked, value: Expr, mode: str) -> float:
        line = picked.line
        if not isinstance(line, Rows) or not isinstance(value, Column) or value.row is not line.row or value.name != line.table.time:
            return INFINITY
        bounds = [INFINITY]
        for op, bound in [*line.cut, *(("at", e) for column, e in line.keys if column == line.table.time)]:
            if op in ("through", "at"):
                bounds.append(self.up(bound, mode))
            elif op == "before":
                bounds.append(self.up_day_before(bound, mode) if line.table.clock.name == "date" else self.up(bound, mode))
        return min(bounds)

    def multiple(self, expr: Expr) -> int:
        """A duration of which the instant is a whole multiple since 1970, or 0 if none is known."""
        expr = self.written_out(expr)
        if isinstance(expr, Column):
            if expr.row.kind == "source":
                source = self.table.sources[expr.row.index]
                return source.multiple if expr.name == source.time else 0
            return self.multiple(self.equations[expr.name]) if expr.row is OWN and expr.name in self.equations else 0
        if not isinstance(expr, Call):
            return 0
        if expr.name == "floor_instant":
            return expr.detail
        if expr.name in ("add", "subtract") and isinstance(expr.args[1], Literal) and expr.args[0].type.name == "instant":
            multiple = self.multiple(expr.args[0])
            return multiple if multiple and expr.args[1].value % multiple == 0 else 0
        return 0

    # Why a program is refused

    def reason(self, expr: Expr, mode: str, limit: float) -> str:
        """In words, what makes a value depend on data after `limit`."""
        if isinstance(expr, Column):
            if expr.row is OWN and expr.name not in self.roles and expr.name not in self.marked:
                return self.reason(self.equations[expr.name], mode, limit)
            table = expr.row.table or (self.table.sources[expr.row.index] if expr.row.kind == "source" else None)
            if table is not None and table.status == "open":
                return f"{table.name} is complete only at the end of the data"
            return f"{expr.name} is marked `hindsight`"
        if isinstance(expr, Shift) and expr.count < 0:
            return "`next` looks at a later row"
        line = expr.line if isinstance(expr, Aggregate) else expr.picked.line if isinstance(expr, (Pick, IsThere)) else None
        for part in expr.parts():
            if self.until(part, mode) > limit:
                return self.reason(part, mode, limit)
        if isinstance(line, Own):
            if line.way == "next":
                return "`next` looks at later rows"
            names = "all" if not line.within else "these names"
            return f"`within {names}` takes rows of all times, not only of this one"
        if isinstance(line, Rows):
            end = self.cut_until(line, mode)
            if line.table.status == "open":
                return f"{line.table.name} is complete only at the end of the data"
            if end == INFINITY:
                return f"the rows of {line.table.name} have no end in time that the checker can compare with this row"
            late = show_duration(end - limit) if limit > NEVER else show_duration(end)
            return f"it uses rows of {line.table.name} that can become known up to {late} after this row"
        return "it depends on later data"


def native_time(known: Known, table: TableInfo) -> None:
    """The native time of a table and its delay d (section 7.3)."""
    if table.kind == "pair" or table.kind == "one":
        return
    source = table.sources[0]
    if table.kind == "row":
        if source.clock:
            known.native = (table.source_rows[0], source.time)
            known.native_delay = source.delay
        return
    if table.kind == "grid":
        known.native = (OWN, table.grid.name)
        if source.status == "constant":
            known.native_delay = 0
        else:
            known.native_delay = max(0, source.delay - known.down(table.grid.begin, "source"))
        return
    if table.split is not None:
        return
    for name, value in table.keys:
        delay = key_delay(value, source)
        if delay is not None and name == table.time_key:
            known.native, known.native_delay = (OWN, name), delay


def period_days(months: int, days: int) -> int:
    return days or {1: 31, 3: 92, 12: 366}[months]


def key_delay(value: Expr, source: TableInfo) -> float | None:
    """The delay of groups by this key, if it is made from the time of the source."""
    def is_time(expr: Expr) -> bool:
        return isinstance(expr, Column) and expr.row.kind == "source" and expr.name == source.time

    if source.clock is None:
        return None
    if is_time(value):
        return source.delay
    if not isinstance(value, Call):
        return None
    inner = value.args[0] if value.args else None
    if value.name == "date_in" and is_time(inner):
        return source.delay
    if value.name == "floor_instant" and is_time(inner):
        return source.delay + value.detail
    if value.name == "floor_zoned" and is_time(inner):
        (months, days), name = value.detail
        rules = zone(name)
        return source.delay + rules.longest_day + (period_days(months, days) - 1) * rules.day_step
    if value.name == "floor_date" and inner.type.zone and (
            is_time(inner) or isinstance(inner, Call) and inner.name == "date_in" and is_time(inner.args[0])):
        return source.delay + (period_days(*value.detail) - 1) * zone(inner.type.zone).day_step
    return None


def settle(known: Known, table: TableInfo, stated: int | None, lines: dict, time_line: int, stated_line: int) -> None:
    """Finds the delay of a table with a clock, and refuses the table if it looks ahead."""
    def fail(message: str, line: int, hint: str | None = None):
        error = SanchoError(message, None, hint)
        error.line, error.column = line, 3
        raise error

    whole = f"or write `hindsight table {table.name}` if that is meant"
    sources = table.sources
    for source in sources:
        if source.status == "open":
            fail(f"{table.name} has a time, but {source.name} is complete only at the end of the data", table.line, whole[3:].capitalize())
    constant = all(source.status == "constant" for source in sources)
    native_time(known, table)

    # What decides which rows there are, up to step 4
    early: list[tuple[str, Expr, str]] = []
    first_mode = "source" if table.is_group or table.kind == "grid" else "time" if table.kind == "pair" else "native"
    if table.kind == "grid":
        early += [("the start of the points", table.grid.begin, "source"), ("the end of the points", table.grid.stop, "source")]
        first_mode = "native"
    early += [("`where`", e, first_mode) for e in table.where]
    early += [(f"the group key {name}", e, "source") for name, e in table.keys]
    early += [("`split when`", table.split, "source")] if table.split is not None else []
    role_mode = "time" if table.kind == "pair" else "native"
    early += [(f"the {role} {name}", e, role_mode) for role, name, e, _ in table.roles]

    if table.kind == "pair":
        find_shown(known, table)
        timed = [i for i, source in enumerate(sources) if source.status == "timed"]
        if not constant:
            for i in timed:
                if i not in known.shown:
                    fail(f"nothing says that the row of {table.aliases[i]} is not later than the time of the pair", time_line or table.line,
                         "take the later of the two times, with a condition such as `a.date <= b.date`, " + whole)
            known.delay = max(sources[i].delay for i in timed)
    elif known.replaced is None:
        known.delay = known.native_delay
    elif not constant and known.native is not None:
        known.delay = max(0, known.native_delay - known.down(known.replaced, "native"))
        if known.delay == INFINITY:
            fail(f"the time of {table.name} can lie any length of time before its data", time_line,
                 "a time is the time of the source, or one a fixed length away from it, " + whole)
    if constant:
        known.delay = 0
        for what, expr, mode in early:
            if known.until(expr, "source" if mode == "native" else mode) > NEVER:
                fail(f"{what} uses data that change with time, but {sources[0].name} does not say when", lines.get(id(expr), table.line),
                     "pick such rows with `having`")
    if known.delay == INFINITY:
        fail(f"nothing says when a row of {table.name} is complete", time_line or table.line, whole[3:].capitalize())
    if not constant:
        for what, expr, mode in early:
            limit = known.delay if mode == "time" else known.native_delay if mode == "native" else sources[0].delay
            if known.until(expr, mode) > limit:
                fail(f"{what} looks ahead: " + known.reason(expr, mode, limit), lines.get(id(expr), table.line), whole[3:].capitalize())
    if stated is not None:
        if stated < known.delay:
            fail(f"a row of {table.name} is known {show_duration(known.delay)} after its time, not {show_duration(stated)}", stated_line,
                 "`known` can only make this longer")
        known.delay = stated

    # From step 5 on
    time = table.time
    for name, expr in table.equations:
        late = known.until(expr, "time") > known.delay
        if late and name not in known.marked:
            after = f" ({show_duration(known.delay)} after {time})" if known.delay else f" (at {time})"
            fail(f"{name} is not known yet when its row is{after}: " + known.reason(expr, "time", known.delay), lines.get(id(expr), table.line),
                 f"cut the rows at the time of this row, or write `hindsight {name} = …` if that is meant")
        if not late and name in known.marked:
            if name not in table.keep_all:
                fail(f"{name} is known with its row and needs no `hindsight`", lines.get(id(expr), table.line), "remove the mark")
            known.marked.discard(name)  # `hindsight keep all` is only for the columns that need it.
            table.columns[name].marked = False
    for expr in table.having:
        if known.until(expr, "time") > known.delay:
            fail("`having` looks ahead: " + known.reason(expr, "time", known.delay), lines.get(id(expr), table.line), whole[3:].capitalize())
    for expr, _ in table.sort:
        if known.until(expr, "time") > known.delay:
            fail("`sort by` shows the future: " + known.reason(expr, "time", known.delay), lines.get(id(expr), table.line), whole[3:].capitalize())
    if table.first is not None:
        line = lines.get("first", table.line)
        if time not in table.first[1]:
            fail(f"which rows are the first is settled only at the end of the data", line,
                 f"write `first {table.first[0]} rows for each {time}`, " + whole)
        for name in table.first[1]:
            if name in known.marked:
                fail(f"{name} is marked `hindsight`, so the choice of rows would show the future", line, whole[3:].capitalize())
    table.status, table.delay = "timed", int(known.delay)
    table.multiple = known.multiple(Column(OWN, time, Type("instant"))) if table.clock.name == "instant" else 0


def find_shown(known: Known, table: TableInfo) -> None:
    def time_of(expr: Expr) -> int | None:
        if isinstance(expr, Column) and expr.row.kind == "source" and expr.name == table.sources[expr.row.index].time:
            return expr.row.index
        return None

    start = time_of(known.replaced) if known.replaced is not None else None
    if start is None:
        return
    known.shown.add(start)
    pairs = []
    for expr in (part for where in table.where for part in conjuncts(where)):
        if isinstance(expr, Call) and expr.name in ("==", "<", "<=", ">", ">=") and expr.args[0].type.base == expr.args[1].type.base:
            left, right = time_of(expr.args[0]), time_of(expr.args[1])
            if left is None or right is None:
                continue
            if expr.name in ("==", "<", "<="):
                pairs.append((left, right))
            if expr.name in ("==", ">", ">="):
                pairs.append((right, left))
    for _ in table.sources:
        known.shown |= {early for early, late in pairs if late in known.shown}
