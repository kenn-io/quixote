"""The reference interpreter: section 4 to 6 of the specification, step by step.

It is slow and simple on purpose. The compiler is right if it gives the same rows.
"""
from __future__ import annotations

import math
import re
from collections import defaultdict
from dataclasses import dataclass, field
from decimal import Context, Decimal, ROUND_HALF_UP
from fractions import Fraction

import pyarrow as pa

from .core import (Aggregate, AtRow, Call, Checked, Column, Expr, IsThere, Line, Literal, Members, Own, Parameter, Pick, Picked,
                   Rows, Shift, TableInfo, Type, fingerprint, walk)
from .data import RunError, given_values, rows_of, table_of
from .known import conjuncts
from .zones import add_period, date_of, floor_date, zone

EXACT = Context(prec=100)
SMALLEST, LARGEST = -2**63, 2**63 - 1


# Order and equality (section 2.2)

def is_nan(value) -> bool:
    return isinstance(value, float) and math.isnan(value)


def compare(a, b) -> int:
    """NaN is the same as NaN and larger than every number."""
    if is_nan(a) or is_nan(b):
        return is_nan(a) - is_nan(b)
    return (a > b) - (a < b)


def identity(value):
    """Equal for two values that are the same, missing and NaN included."""
    if value is None or isinstance(value, (bool, str)):
        return (type(value).__name__, value)
    return ("number", "nan") if is_nan(value) else ("number", value)


def sort_rows(rows: list, keys: list[tuple]) -> list:
    """A stable sort by functions of a row. Missing values come last, up and down."""
    for read, down in reversed(keys):
        there = [row for row in rows if read(row) is not None]
        there.sort(key=lambda row: (is_nan(read(row)), 0 if is_nan(read(row)) else read(row)), reverse=down)
        rows = there + [row for row in rows if read(row) is None]
    return rows


@dataclass(eq=False)
class Current:
    """A row of the table that is being made."""
    sources: list[dict]
    members: list[dict] | None = None
    own: dict = field(default_factory=dict)
    line: list[Current] = field(default_factory=list)  # The rows of its series, in their order.
    place: int = 0
    everything: list[Current] = field(default_factory=list)


class Reference:
    def __init__(self, program: Checked, inputs: dict[str, pa.Table | list[dict]], parameters: dict[str, object] | None = None):
        self.program, self.inputs = program, inputs
        self.parameters = given_values(program, parameters)
        for name, (_, default) in program.parameters.items():
            if name not in self.parameters:
                self.parameters[name] = self.value(default, Current([]), {})
        self.done: dict[TableInfo, list[dict]] = {}
        self.lines: dict = {}

    def run(self, name: str) -> pa.Table:
        table = self.program.names[name]
        return table_of(table, [{n: row[n] for n in table.result} for row in self.rows(table)])

    def rows(self, table: TableInfo) -> list[dict]:
        if table not in self.done:
            for other in table.uses:
                self.rows(other)
            make = {"input": self.input, "union": self.union}.get(table.kind, self.make)
            self.done[table] = make(table)
        return self.done[table]

    def input(self, table: TableInfo) -> list[dict]:
        if table.name not in self.inputs:
            raise RunError(f"there are no data for the input {table.name}")
        data = self.inputs[table.name]
        rows = data if isinstance(data, list) else rows_of(table, data)
        if table.key:
            self.check_key(table, rows, table.key)
        return self.in_order(table, rows)

    @staticmethod
    def check_key(table: TableInfo, rows: list[dict], key: list[str]) -> None:
        seen = set()
        for row in rows:
            value = tuple(identity(row[name]) for name in key)
            if value in seen:
                raise RunError(f"two rows of {table.name} have the same key ({', '.join(key)})")
            seen.add(value)

    @staticmethod
    def in_order(table: TableInfo, rows: list[dict]) -> list[dict]:
        names = [*((name, False) for name in table.series), *table.order]
        return sort_rows(rows, [(lambda row, name=name: row[name], down) for name, down in names]) if names else rows

    def union(self, table: TableInfo) -> list[dict]:
        rows = []
        for source in table.sources:
            for row in self.rows(source):
                rows.append({name: self.convert(row[name], column.type) for name, column in table.columns.items() if name in row})
        return self.in_order(table, rows)

    # Making a table (section 4)

    def make(self, table: TableInfo) -> list[dict]:
        rows = self.bindings(table)
        rows = [row for row in rows if all(self.holds(e, row, {}) for e in table.where)]
        if table.is_group:
            rows = self.groups(table, rows)
        for _, name, value, _ in table.roles:
            for row in rows:
                row.own[name] = self.value(value, row, {})
        if table.stated_key:
            self.check_key(table, [row.own for row in rows], table.own_key)
        self.arrange(table, rows)
        for name, value in table.equations:
            values = [self.value(value, row, {}) for row in self.ordered]
            for row, result in zip(self.ordered, values):
                row.own[name] = result
        rows = self.ordered
        for condition, line in table.expects:
            if not all([self.holds(condition, row, {}) for row in rows]):
                raise RunError(f"line {line}: `expect` is not true for a row of {table.name}")
        rows = [row for row in rows if all(self.holds(e, row, {}) for e in table.having)]
        if table.sort:
            keys = [({id(row): self.value(e, row, {}) for row in rows}, down) for e, down in table.sort]
            rows = sort_rows(rows, [(lambda row, values=values: values[id(row)], down) for values, down in keys])
        if table.first:
            count, names = table.first
            seen, kept = defaultdict(int), []
            for row in rows:
                group = tuple(identity(row.own[name]) for name in names)
                seen[group] += 1
                if seen[group] <= count:
                    kept.append(row)
            rows = kept
        return [row.own for row in rows]

    def bindings(self, table: TableInfo) -> list[Current]:
        sources = [self.rows(source) for source in table.sources]
        if table.kind == "pair":
            return [Current([a, b]) for a in sources[0] for b in sources[1]]
        rows = [Current([row]) for row in sources[0]]
        if table.kind != "grid":
            return rows
        points, grid = [], table.grid
        for row in rows:
            begin, stop = self.value(grid.begin, row, {}), self.value(grid.stop, row, {})
            count = 0
            while True:
                step = grid.step
                try:
                    point = begin + count * step if isinstance(step, int) else add_period(begin, count * step[0], count * step[1])
                except ValueError:  # After the last date that there is.
                    break
                if point > stop or point == stop and not grid.closed:
                    break
                points.append(Current(row.sources, own={grid.name: point}))
                count += 1
        return points

    def groups(self, table: TableInfo, rows: list[Current]) -> list[Current]:
        if table.kind == "one":
            return [Current([], [row.sources[0] for row in rows])]
        found: dict[tuple, tuple[dict, list[Current]]] = {}
        for row in rows:
            own = {name: self.value(value, row, {}) for name, value in table.keys}
            key = tuple(identity(value) for value in own.values())
            found.setdefault(key, (own, []))[1].append(row)
        groups = []
        for own, members in found.values():
            if table.split is None:
                groups.append(Current([], [member.sources[0] for member in members], dict(own)))
                continue
            source = table.sources[0]
            names = [*((name, False) for name in source.series), *source.order]
            members = sort_rows(members, [(lambda row, name=name: row.sources[0][name], down) for name, down in names])
            for place, member in enumerate(members):
                member.line, member.place = members, place
            for place, member in enumerate(members):
                if self.holds(table.split, member, {}) or place == 0:
                    groups.append(Current([], [], dict(own)))
                groups[-1].members.append(member.sources[0])
        return groups

    def arrange(self, table: TableInfo, rows: list[Current]) -> None:
        """Puts the rows into their order and into the lines of their series."""
        order = [*((name, False) for name in table.own_series), *table.own_order]
        if table.kind == "group":
            order += [(name, False) for name in table.own_key or [name for name, _ in table.keys]]
        if order:
            rows = sort_rows(rows, [(lambda row, name=name: row.own[name], down) for name, down in order])
        lines: dict[tuple, list[Current]] = {}
        for row in rows:
            line = lines.setdefault(tuple(identity(row.own[name]) for name in table.own_series), [])
            row.line, row.place, row.everything = line, len(line), rows
            line.append(row)
        self.table, self.ordered, self.peers = table, rows, {}

    # Expressions (section 6). `bound` has the walked rows of the aggregates around.

    def holds(self, condition: Expr, row: Current, bound: dict[int, object]) -> bool:
        """Whether a condition is true. The first operand of an `and` that is not true settles it."""
        return all(self.value(part, row, bound) is True for part in conjuncts(condition))

    def value(self, e: Expr, row: Current, bound: dict[int, object]):
        if isinstance(e, Literal):
            return e.value
        if isinstance(e, Column):
            if e.row.kind == "own":
                return row.own[e.name]
            return (row.sources[e.row.index] if e.row.kind == "source" else bound[e.row.number])[e.name]
        if isinstance(e, Call):
            return self.call(e, row, bound)
        if isinstance(e, AtRow):
            return self.value(e.value, bound[e.row.number], bound)
        if isinstance(e, Shift):
            assert row.line, "the rows have no order yet"
            place = row.place - e.count
            return self.value(e.value, row.line[place], bound) if 0 <= place < len(row.line) else None
        if isinstance(e, Pick):
            found = self.pick(e.picked, row, bound)
            return None if found is None else self.value(e.value, row, {**bound, e.picked.line.row.number: found})
        if isinstance(e, IsThere):
            return self.pick(e.picked, row, bound) is not None
        if isinstance(e, Aggregate):
            return self.aggregate(e, row, bound)
        assert isinstance(e, Parameter)
        return self.parameters[e.name]

    def pick(self, picked: Picked, row: Current, bound: dict[int, object]):
        rows = self.line(picked.line, row, bound)
        if picked.condition is not None:
            number = picked.line.row.number
            rows = [r for r in rows if self.holds(picked.condition, row, {**bound, number: r})]
        if picked.way == "single" and len(rows) > 1:
            raise RunError("`single` found two rows")
        if not rows:
            return None
        return rows[-1] if picked.way == "last" else rows[0]

    def line(self, line: Line, row: Current, bound: dict[int, object]) -> list:
        if isinstance(line, Members):
            return row.members
        if isinstance(line, Own):
            return self.own_line(line, row, bound)
        return self.table_line(line, row, bound)

    def own_line(self, line: Own, row: Current, bound: dict[int, object]) -> list[Current]:
        assert row.line, "the rows have no order yet"
        before, after = row.line[:row.place + 1], row.line[row.place + 1:]
        if line.way == "history":
            return before
        if line.way == "within" and any(isinstance(part, Column) and part.row.number in bound for e in line.within for part in walk(e)):
            # What they have the same can change with a row around.
            mine = tuple(identity(self.value(e, row, bound)) for e in line.within)
            return [other for other in row.everything if tuple(identity(self.value(e, other, bound)) for e in line.within) == mine]
        if line.way == "within":
            name = fingerprint(line)
            if name not in self.peers:
                groups = defaultdict(list)
                keys = {}
                for other in row.everything:
                    keys[id(other)] = tuple(identity(self.value(e, other, bound)) for e in line.within)
                    groups[keys[id(other)]].append(other)
                self.peers[name] = keys, groups
            keys, groups = self.peers[name]
            return groups[keys[id(row)]]
        if line.rows is not None:
            return before[-line.rows:] if line.way == "last" else after[:line.rows]
        time = self.table.own_time

        def shift(value: int, sign: int) -> float:
            try:
                return value + sign * line.span if isinstance(line.span, int) else add_period(value, sign * line.span[0], sign * line.span[1])
            except ValueError:  # There is no such date, and so no limit.
                return sign * math.inf

        if line.way == "last":
            limit = shift(row.own[time], -1)
            return [other for other in before if other.own[time] > limit]
        limit = shift(row.own[time], 1)
        return [other for other in after if other.own[time] <= limit]

    def table_line(self, line: Rows, row: Current, bound: dict[int, object]) -> list[dict]:
        table, names = line.table, tuple(name for name, _ in line.keys)
        index = self.lines.get((table, names))
        if index is None:
            index = self.lines[table, names] = defaultdict(list)
            rows = sort_rows(self.rows(table), [(lambda r, name=name: r[name], down) for name, down in table.order])
            for other in rows:
                index[tuple(identity(other[name]) for name in names)].append(other)
        rows = index.get(tuple(identity(self.value(e, row, bound)) for _, e in line.keys), [])
        for op, e in line.cut:
            limit = self.value(e, row, bound)
            if limit is None:
                return []
            if op == "known":
                rows = [r for r in rows if self.known(table, r) <= limit]
                continue
            name, down = table.order[0]
            test = {"from": lambda c: c >= 0, "after": lambda c: c > 0, "before": lambda c: c < 0, "through": lambda c: c <= 0, "at": lambda c: c == 0}[op]
            sign = -1 if down else 1
            rows = [r for r in rows if r[name] is not None and test(sign * compare(r[name], limit))]
        if line.condition is not None:
            rows = [r for r in rows if self.holds(line.condition, row, {**bound, line.row.number: r})]
        return rows[-line.last[0]:] if line.last else rows

    @staticmethod
    def known(table: TableInfo, row: dict) -> int:
        time = row[table.time]
        return (end_of_day(time, table.clock) if table.clock.name == "date" else time) + table.delay

    # Aggregates (section 6.2)

    def aggregate(self, e: Aggregate, row: Current, bound: dict[int, object]):
        rows = self.line(e.line, row, bound)
        full = e.line.rows if isinstance(e.line, Own) and e.line.full else e.line.last[0] if isinstance(e.line, Rows) and e.line.last and e.line.last[1] else 0
        if full and len(rows) < full:
            return None
        steps, mine, gap = [], None, False
        number = e.line.row.number
        for place, other in enumerate(rows):
            now, inside = (other, bound) if e.walks else (row, {**bound, number: other})
            if e.condition is not None and not self.holds(e.condition, now, inside):
                continue
            args = [self.value(arg, now, inside) for arg in e.args]
            if any(arg is None for arg in args):
                gap = True
                continue
            if other is row:
                mine = len(steps)
            steps.append((place, other, args))
        if full and gap:
            return None
        if e.distinct:
            seen, first = set(), []
            for step in steps:
                if identity(step[2][0]) not in seen:
                    seen.add(identity(step[2][0]))
                    first.append(step)
            steps = first
        if e.function in ("rank", "place"):
            return self.rank(e, steps, mine)
        if e.function == "decayed_mean":
            return self.decayed_mean(e, rows, steps)
        return self.combine(e, [args for _, _, args in steps])

    @staticmethod
    def rank(e: Aggregate, steps: list, mine: int | None):
        if mine is None:
            return None
        value, sign = steps[mine][2][0], -1 if e.down else 1
        before = sum(1 for _, _, args in steps if sign * compare(args[0], value) < 0)
        if e.function == "place":
            before += sum(1 for _, _, args in steps[:mine] if compare(args[0], value) == 0)
        return before + 1

    def decayed_mean(self, e: Aggregate, rows: list, steps: list):
        if not steps:
            return None
        if e.options["by_time"]:
            if isinstance(e.line, Own):
                clock, times = self.table.own_clock, [rows[place].own[self.table.own_time] for place, _, _ in steps]
            else:
                source = e.line.table if isinstance(e.line, Rows) else self.table.sources[0]
                clock, times = source.clock, [rows[place][source.time] for place, _, _ in steps]
            if clock.name == "date":
                times = [end_of_day(day, clock) for day in times]  # A day is over at its end, and not all are equally long.
            latest = max(times)  # Members of several series do not come in the order of time.
            ages = [latest - time for time in times]
            weights = [2.0 ** (-age / e.options["half_life"]) for age in ages]
        else:
            ages = [steps[-1][0] - place for place, _, _ in steps]
            base = 1 - 2 / (e.options["span"] + 1) if "span" in e.options else 0.5 ** (1 / e.options["half_life"])
            weights = [base ** age for age in ages]
        values = [float(args[0]) for _, _, args in steps]
        return add_floats([w * v for w, v in zip(weights, values)]) / math.fsum(weights)

    def combine(self, e: Aggregate, steps: list[list]):
        name, first = e.function, [args[0] for args in steps if args]
        if name == "count":
            return len(steps)
        if name == "sum":
            if e.type.name == "float":
                return add_floats([float(v) for v in first])
            return self.fit(sum(first, 0) if e.type.name != "decimal" else self.add_decimals(first, e.type), e.type)
        if name == "any":
            return any(first)
        if name == "every":
            return all(first)
        if not steps:
            return None
        if name in ("min", "max", "arg_min", "arg_max"):
            best = steps[0]
            sign = 1 if name.endswith("min") else -1
            for args in steps[1:]:
                if sign * compare(args[-1], best[-1]) < 0:
                    best = args
            return best[0]
        if name in ("first", "last"):
            return first[0 if name == "first" else -1]
        if name in ("median", "quantile"):
            values = [row[0] for row in sort_rows([[v] for v in first], [(lambda r: r[0], False)])]
            place = e.options.get("share", 0.5) * (len(values) - 1)
            low, part = int(place), place - int(place)
            if part == 0 or low + 1 == len(values):
                return float(values[low])
            a, b = values[low], values[low + 1]
            if not (math.isfinite(a) and math.isfinite(b)):
                return float(a) * (1 - part) + float(b) * part
            return nearest(Fraction(a) + (Fraction(b) - Fraction(a)) * Fraction(part))
        if name == "mean" and e.options.get("weighted"):
            if any(not math.isfinite(v) for args in steps for v in args):
                total = add_floats([float(w) for _, w in steps])
                return add_floats([float(x) * float(w) for x, w in steps]) / total if total else None
            total = sum(Fraction(w) for _, w in steps)
            return nearest(sum(Fraction(x) * Fraction(w) for x, w in steps) / total) if total else None
        values = [float(v) for v in first]
        if name in ("mean", "std") and any(not math.isfinite(v) for v in values):
            return None if name == "std" and len(values) < 2 else math.nan if name == "std" else add_floats(values) / len(values)
        if name == "mean":
            return float(sum(map(Fraction, first)) / len(first))
        if name == "std":
            if len(first) < 2:
                return None
            mean = sum(map(Fraction, first)) / len(first)
            return root(sum((Fraction(v) - mean) ** 2 for v in first) / (len(first) - 1))
        assert name == "corr"
        if any(all(compare(step[i], steps[0][i]) == 0 for step in steps) for i in (0, 1)):
            return None  # A value that does not vary goes with nothing, whatever the other one is.
        pairs = [(Fraction(x), Fraction(y)) for x, y in steps if math.isfinite(x) and math.isfinite(y)]
        if len(pairs) < len(steps):
            return math.nan
        mx, my = (sum(p[i] for p in pairs) / len(pairs) for i in (0, 1))
        sx, sy = sum((x - mx) ** 2 for x, _ in pairs), sum((y - my) ** 2 for _, y in pairs)
        both = sum((x - mx) * (y - my) for x, y in pairs)
        return root(both * both / (sx * sy)) * (-1.0 if both < 0 else 1.0) if sx and sy else None

    @staticmethod
    def add_decimals(values: list, kind: Type) -> Decimal:
        total = Decimal(0)
        for value in values:
            total = EXACT.add(total, Decimal(value))
        return total

    # Functions (section 2.4 and appendix B)

    def convert(self, value, kind: Type):
        if value is None or kind.name not in ("float", "decimal"):
            return value
        return self.fit(float(value) if kind.name == "float" else Decimal(value), kind)

    @staticmethod
    def fit(value, kind: Type):
        """The value in its type, or an error if it does not fit."""
        if value is None:
            return None
        if kind.name in ("int", "duration", "instant") and not SMALLEST <= value <= LARGEST:
            raise RunError(f"a result does not fit {kind.base}")
        if kind.name == "decimal":
            value = EXACT.quantize(value, Decimal(1).scaleb(-kind.scale))
            if value.copy_abs().scaleb(kind.scale, EXACT) >= Decimal(10) ** kind.precision:
                raise RunError(f"a result does not fit {kind.base}")
        return value

    def call(self, e: Call, row: Current, bound: dict[int, object]):
        name = e.name
        if name in ("and", "or"):
            result = name == "and"
            for arg in e.args:
                value = self.value(arg, row, bound)
                if value is (name == "or"):
                    return value
                result = None if value is None else result
            return result
        if name == "if":
            return self.value(e.args[1 if self.value(e.args[0], row, bound) else 2], row, bound)
        if name == "otherwise":
            value = self.value(e.args[0], row, bound)
            return self.value(e.args[1], row, bound) if value is None else value
        args = [self.value(arg, row, bound) for arg in e.args]
        if name == "same":
            return identity(args[0]) == identity(args[1])
        if name == "is_missing":
            return args[0] is None
        if name in ("least", "greatest"):
            there = [arg for arg in args if arg is not None]
            best = there[0] if there else None
            for arg in there[1:]:
                if (compare(arg, best) < 0) == (name == "least") and compare(arg, best):
                    best = arg
            return best
        if name == "in":
            if args[0] is None:
                return None
            if any(arg is not None and compare(args[0], arg) == 0 for arg in args[1:]):
                return True
            return None if any(arg is None for arg in args[1:]) else False
        if any(arg is None for arg in args):
            return None
        try:
            return self.fit(self.strict(name, args, e), e.type)
        except ValueError as error:
            raise RunError(str(error)) from None

    def strict(self, name: str, args: list, e: Call):
        a = args[0]
        b = args[1] if len(args) > 1 else None
        kind = e.type.name
        if name in ("==", "!=", "<", "<=", ">", ">="):
            c = compare(a, b)
            return {"==": c == 0, "!=": c != 0, "<": c < 0, "<=": c <= 0, ">": c > 0, ">=": c >= 0}[name]
        if name == "not":
            return not a
        if name == "present_value" or name == "strip_zone":
            return a
        if name == "convert":
            return self.convert(a, e.type)
        if name in ("add", "subtract", "multiply"):
            if kind == "float":
                a, b = float(a), float(b)
            elif kind == "decimal":
                a, b = Decimal(a), Decimal(b)
                return {"add": EXACT.add, "subtract": EXACT.subtract, "multiply": EXACT.multiply}[name](a, b)
            elif name == "multiply" and (isinstance(a, float) or isinstance(b, float)):
                if not math.isfinite(a) or not math.isfinite(b):
                    raise ValueError("a duration times infinity or NaN")
                return round_away(Fraction(a) * Fraction(b))
            return a + b if name == "add" else a - b if name == "subtract" else a * b
        if name == "divide":
            if b == 0:
                return None
            if isinstance(a, float) or isinstance(b, float):
                a, b = float(a), float(b)
                return a / b if math.isfinite(a) and math.isfinite(b) else a / b
            return float(Fraction(a) / Fraction(b))
        if name == "power":
            a, b = float(a), float(b)
            if a == 0 and b < 0 or a < 0 and math.isfinite(b) and b != int(b):
                return None
            try:
                return a ** b
            except OverflowError:
                return -math.inf if a < 0 and b % 2 else math.inf
        if name in ("negate", "abs"):
            if isinstance(a, Decimal):  # Python rounds these two to 28 digits.
                return a.copy_negate() if name == "negate" else a.copy_abs()
            return -a if name == "negate" else abs(a)
        if name == "sign":
            return 0 if is_nan(a) else (a > 0) - (a < 0)
        if name == "mod":
            if b == 0:
                return None
            if kind == "float":
                a, b = float(a), float(b)
                return math.nan if not (math.isfinite(a) and math.isfinite(b)) else float(Fraction(a) - Fraction(b) * math.floor(Fraction(a) / Fraction(b)))
            result = Fraction(a) - Fraction(b) * math.floor(Fraction(a) / Fraction(b))
            return int(result) if kind == "int" else EXACT.divide(Decimal(result.numerator), Decimal(result.denominator))
        if name in ("floor", "ceil", "round"):
            if is_nan(a) or a in (math.inf, -math.inf):
                raise ValueError(f"{name} of infinity or NaN")
            return math.floor(a) if name == "floor" else math.ceil(a) if name == "ceil" else round_away(Fraction(a))
        if name == "round_to":
            if isinstance(a, int):
                return a
            if isinstance(a, float):
                digits = min(e.detail, 1074)  # No float has more of them.
                return a if not math.isfinite(a) else float(Fraction(round_away(Fraction(a) * 10 ** digits), 10 ** digits))
            return a.quantize(Decimal(1).scaleb(-min(e.detail, e.type.scale)), ROUND_HALF_UP, EXACT)
        if name in ("sqrt", "ln", "log10", "exp"):
            a = float(a)
            if name == "exp":
                try:
                    return math.exp(a)
                except OverflowError:
                    return math.inf
            if is_nan(a) or a == math.inf:
                return a
            if a < 0 or a == 0 and name != "sqrt":
                return None
            return {"sqrt": math.sqrt, "ln": math.log, "log10": math.log10}[name](a)
        if name.startswith("to_"):
            return self.conversion(name, a, e)
        return self.text(name, args) if isinstance(a, str) else self.time(name, args, e)

    @staticmethod
    def conversion(name: str, a, e: Call):
        if name == "to_text":
            return str(a).lower() if isinstance(a, bool) else str(date_of(a)) if e.args[0].type.name == "date" else str(a)
        if isinstance(a, str):
            if not re.fullmatch(r"-?\d[\d_]*(\.\d+)?(e-?\d+)?", a, re.A):
                return None
            number = a.replace("_", "")
            if name == "to_int":
                return int(number) if re.fullmatch(r"-?\d+", number, re.A) and SMALLEST <= int(number) <= LARGEST else None
            a = float(number) if name == "to_float" else Decimal(number)
        if name == "to_float":
            return float(a)
        if name == "to_int":
            if a != a or a in (math.inf, -math.inf) or a != int(a):
                raise ValueError("int(…) of a number that is not whole")
            return int(a)
        if isinstance(a, float) and not math.isfinite(a):
            raise ValueError("decimal(…) of infinity or NaN")
        exact = Decimal(a)
        if exact and exact.adjusted() >= 38:
            raise ValueError(f"a result does not fit {e.type.base}")
        rounded = exact.quantize(Decimal(1).scaleb(-e.type.scale), ROUND_HALF_UP, EXACT)
        if not isinstance(a, float) and rounded != exact:
            raise ValueError("decimal(…) would lose digits")
        return rounded

    @staticmethod
    def text(name: str, args: list):
        a = args[0]
        if name == "like":
            return re.fullmatch("".join(".*" if c == "%" else "." if c == "_" else re.escape(c) for c in args[1]), a, re.S) is not None
        if name == "left":
            return a[:max(0, args[1])]
        if name == "right":
            return a[max(0, len(a) - max(0, args[1])):]
        if name == "substring":
            start, stop = args[1] - 1, args[1] - 1 + args[2]
            return a[max(0, start):max(0, stop)] if args[2] > 0 else ""
        simple = {"length": len, "lower": str.lower, "upper": str.upper, "trim": str.strip}
        if name in simple:
            return simple[name](a)
        if name == "concat":
            return "".join(args)
        if name == "replace":
            return a.replace(args[1], args[2]) if args[1] else a
        return {"starts_with": a.startswith, "ends_with": a.endswith, "contains": lambda b: b in a}[name](args[1])

    @staticmethod
    def time(name: str, args: list, e: Call):
        a, detail = args[0], e.detail
        if name == "add_period":
            return add_period(a, *detail)
        if name == "floor_instant":
            return a // detail * detail
        if name == "floor_date":
            return floor_date(a, *detail)
        if name == "floor_zoned":
            rules = zone(detail[1])
            return rules.begin(floor_date(rules.date(a), *detail[0]))
        if name == "date_in":
            return zone(e.type.zone).date(a)
        if name == "time_of_day":
            return zone(detail).time_of_day(a)
        if name == "midnight":
            return zone(detail).begin(a)
        if name == "instant_at":
            return zone(detail).instant(a, args[1])
        date = date_of(a)
        return {"year": date.year, "quarter": (date.month + 2) // 3, "month": date.month, "day": date.day, "weekday": date.isoweekday()}[name]


def add_floats(values: list[float]) -> float:
    if all(map(math.isfinite, values)):
        try:
            return math.fsum(values)
        except OverflowError:
            return math.inf if sum(map(Fraction, values)) > 0 else -math.inf
    return sum(values)


def end_of_day(day: int, clock: Type) -> int:
    try:
        return zone(clock.zone).end(day)
    except ValueError as error:
        raise RunError(str(error)) from None


def nearest(value: Fraction) -> float:
    """The nearest float, or infinity for what is beyond them all."""
    try:
        return float(value)
    except OverflowError:
        return math.inf if value > 0 else -math.inf


def round_away(value: Fraction) -> int:
    """To the nearest whole number, halves away from zero."""
    whole = math.floor(abs(value) + Fraction(1, 2))
    return whole if value >= 0 else -whole


def root(value: Fraction) -> float:
    """The square root of a number that can be too large or too small for a float itself."""
    half = (value.numerator.bit_length() - value.denominator.bit_length()) // 2
    try:
        return math.ldexp(math.sqrt(value / Fraction(4) ** half), half) if value else 0.0
    except OverflowError:
        return math.inf
