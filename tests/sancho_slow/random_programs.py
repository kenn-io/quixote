#!/usr/bin/env python3
"""Writes random programs in Sancho as tests for `sqltest`, with the answers of the slow interpreter in this folder.

    uv run --no-sync python tests/sancho_slow/random_programs.py --seed 7 build/dev/sqltest build/generated-sancho
    build/dev/sqltest build/generated-sancho
    build/dev/sqltest --stress build/generated-sancho

The tables come from DuckDB, and what a program means comes from the checker in C++, through `sqltest --list`. So a wrong answer is
a fault of the planner, the engine or the interpreter. The same seed gives the same files.

Each file has its programs twice, before and after a change of all data that become known after some moment. If a row that was known by then
is another one afterwards, the checker has accepted a program that looks ahead, and this program says so (later_data.py).
"""
import argparse
from collections import Counter
import itertools
import json
import math
from pathlib import Path
import subprocess
import sys

import duckdb
import pyarrow as pa

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent), str(HERE.parent / "sql_templates"), str(HERE.parents[1] / "scripts")]
from check_sql_tests import rows_of  # noqa: E402
from generate import MARK, File, insert  # noqa: E402
from sancho_slow import later_data  # noqa: E402
from sancho_slow.answers import ProgramFails, Unsettled, answer  # noqa: E402

# The types of a table that fit each type of an input, with values that it can hold. There is no zero: -0.0 and 0.0 are one value,
# and which of them a `max` gives is nobody's promise.
VALUES = {
    "text": {"VARCHAR": ["A", "B", "C", "é", ""]},
    "instant": {"TIMESTAMPTZ": [f"2026-01-05 14:30:{second:02d}+00" for second in range(12)]},
    "bool": {"BOOLEAN": [True, False]},
    "int": {"BIGINT": [1, -2, 3, 2**53 + 1, -(2**63)], "SMALLINT": [1, -2, 300], "UBIGINT": [1, 2, 2**63 - 1]},
    "float": {"DOUBLE": [1.5, -3.25, 0.1, 7.0, 1e300, 1e-300, math.nan, math.inf, -math.inf], "FLOAT": [1.5, -3.25, math.nan, math.inf],
              "INTEGER": [1, -2, 2**31 - 1]},
    "decimal": {"DECIMAL(9, 2)": [0.5, -12.25, 1234567.89, 3], "DECIMAL(4, 1)": [0.1, -0.3, 999.9], "SMALLINT": [1, -2, 300]},
}
WRITTEN = {"decimal": "decimal(9, 2)"}  # In an input, where a type is not written as it is called here.
def always(_):
    return True


# Functions of one row: for each type of a result the name and the types of the arguments. The result can be missing if one of these can,
# or with "all" only if all can. `ln`, `log10` and `exp` are not here, because two libraries can differ in the last digit of them.
FUNCTIONS = {
    "bool": [(name, ["text", "text"], any) for name in ("starts_with", "ends_with", "contains")],
    "int": [("abs", ["int"], any), ("least", ["int", "int"], all), ("greatest", ["int", "int", "int"], all), ("sign", ["float"], any), ("sign", ["decimal"], any),
            ("mod", ["int", "divisor"], any), ("round", ["decimal"], any), ("floor", ["decimal"], any), ("ceil", ["decimal"], any), ("length", ["text"], any), ("int", ["text"], always)],
    "decimal": [("abs", ["decimal"], any), ("greatest", ["decimal", "int"], all), ("mod", ["decimal", "divisor"], any), ("round", ["decimal", "digits"], any)],
    "float": [("abs", ["float"], any), ("least", ["float", "float"], all), ("greatest", ["int", "float"], all), ("sqrt", ["float"], always), ("sqrt", ["int"], always),
              ("mod", ["float", "divisor"], any), ("round", ["float", "digits"], any)],
    "text": [("least", ["text", "text"], all), ("greatest", ["text", "text"], all), ("lower", ["text"], any), ("upper", ["text"], any), ("concat", ["text", "text"], any),
             ("left", ["text", "int"], any), ("substring", ["text", "int", "int"], any), ("replace", ["text", "text", "text"], any), ("text", ["int"], any), ("text", ["decimal"], any), ("text", ["float"], any), ("text", ["bool"], any), ("text", ["instant"], any), ("text", ["width"], any)],
    "instant": [("least", ["instant", "instant"], all), ("floor", ["instant", "width"], any)],
}
WIDTHS = ["2 s", "5 s", "7 s", "1.5 s", "1 min", "7 min", "1 h"]
WRITTEN_OUT = {"width": WIDTHS, "divisor": ["3", "-7", "10"], "digits": ["0", "1", "2"]}
SHORT = ["500 ms", "1 s", "1.5 s", "2 s", "3 s", "4 s"]  # So that much is known before the last row of the data, and much is not.
NAMES = ["low", "a", "b_1", "twice", "x_y", "key", "last", "price", "size", "note", "first"]


class Table:
    """A table that the program can use. `columns` has the type of each column, with a `?` if it can be missing."""
    def __init__(self, name, columns, series=(), time=None, keys=(), exact=()):
        self.name, self.columns = name, columns
        self.single = None  # "exactly" or "most" if it has only one row, or at most one.
        self.marked = set()  # Columns with `hindsight`, which no other can use without a mark.
        self.exact = exact  # Numbers of which a sum is exact, so it does not depend on the order in which the engine adds them.
        self.series, self.time, self.keys = list(series), time, list(keys)
        self.values, self.new_value = {}, None  # Of an input: the values of each column, and a function that draws one for a column.
        self.create = ""

    def fixed(self):
        """The columns that a table made of its rows always has."""
        return dict.fromkeys([*self.keys, *self.series, *([self.time] if self.time else [])])


def make_input(file, name, timed=False):
    """A table of the session, and the lines about it. If it is `timed`, it has a series, a time and some rows."""
    pick, chance = file.random.choice, file.random.random
    columns = {}
    series, time, keys = [], None, []
    if timed or chance() < 0.85:
        columns["sym"] = "text"
        series = ["sym"] if timed or chance() < 0.85 else []
    if timed or chance() < 0.85:
        columns["ts"] = "instant"
        time = "ts" if timed or chance() < 0.9 else None
    if series and not timed and chance() < 0.25:
        columns["venue"] = "text"
        series.append("venue")
    if chance() < 0.3:
        columns["id"] = "int"
        keys = ["id"]
    others = {"price": "float", "x_y": "float", "last": "float", "size": "int", "flag": "bool", "note": "text", "cost": "decimal", "fee": "decimal"}
    columns |= {column: others[column] for column in file.random.sample(sorted(others), pick([1, 2, 3, 4]))}
    optional = [column for column in columns if column not in (time, *keys, *(series if timed else [])) and chance() < 0.4]

    kinds = {column: pick(sorted(VALUES[kind])) for column, kind in columns.items()}
    count = pick([8, 30, 60] if timed else [0, 1, 3, 8, 30])
    values, few = {}, {column: VALUES[kind][kinds[column]] for column, kind in columns.items()}
    new_keys = itertools.count(1000)

    def new_value(column):
        if column in keys:
            return next(new_keys)
        return None if column in optional and chance() < 0.25 else pick(few[column])

    for column in columns:
        values[column] = [new_value(column) for _ in range(count)]
        if column in keys:
            kinds[column], values[column] = "BIGINT", file.random.sample(range(count), count)
    create = f"TABLE {name} ({', '.join(f'{column} {kind}' for column, kind in kinds.items())})"
    file.statement(f"CREATE {create}")
    if count:
        file.insert(name, zip(*values.values()))

    lines, below = [f"input {name}"], []
    roles = {"series": [], "key": []}
    for column, kind in columns.items():
        role = "series" if column in series else "key" if column in keys else "time" if column == time else ""
        if role and chance() < 0.3:
            below.append((role, column))  # Beside the type, or in a line below.
            role = ""
        elif role in roles:
            roles[role].append(column)
        lines.append(f"  {role} {column} : {WRITTEN.get(kind, kind)}".replace("   ", "  ") + "?" * (column in optional))
    if time and chance() < (0.4 if timed else 0.25):
        below.append(("known", f"{time} + {pick(SHORT if timed else WIDTHS)}"))
    for role, column in below:
        lines.append(f"  {role} {column}")
        if role in roles:
            roles[role].append(column)
    table = Table(name, {column: kind + "?" * (column in optional) for column, kind in columns.items()}, roles["series"], time, roles["key"],
                  [column for column, kind in kinds.items() if kind in ("FLOAT", "BIGINT", "INTEGER", "SMALLINT") or kind.startswith("DECIMAL")])
    table.values, table.new_value, table.create = values, new_value, create
    return table, lines


def bare(kind):
    return kind.removesuffix("?")


def missing(*values):
    """A `?` if one of these values can be missing. Each is a text and its type."""
    return "?" * any(kind.endswith("?") for _, kind in values)


class Lines:
    """The lines of one table. `scope` has the type of each name that they can read, and `made` of each column of the result."""
    def __init__(self, random, source, inputs, widths=WIDTHS):
        self.random, self.source, self.inputs, self.widths = random, source, inputs, widths
        visible = {column: kind for column, kind in source.columns.items() if column not in source.marked}
        self.scope = {**visible, **{f"{source.name}.{column}": kind for column, kind in visible.items()}}
        self.made, self.text, self.fresh, self.marked = {}, [], 0, set()
        self.time = source.time  # That of the table that is made.
        self.members = False  # Whether the names stand for a member of a group.
        self.busy = True  # Whether a line is being made that a `let` cannot stand above.
        self.looking = False  # Whether a value can look at other rows of this table.
        self.now = source.time  # The time of a row that the names stand for.
        self.asked = {}  # The types of names that are known to be there in the row of an `if`, but not in the rows around it.

    def names(self, *kinds):
        return [(name, kind) for name, kind in self.scope.items() if bare(kind) in kinds]

    def value(self, kind, depth=0):
        """A value of this type as text, which can stand beside any operator, and its type."""
        if kind in WRITTEN_OUT:
            return self.random.choice(WRITTEN_OUT[kind]), kind
        pick, chance = self.random.choice, self.random.random()
        if self.looking and depth < 4 and self.random.random() < 0.25 and (made := self.along(kind, depth + 1)):
            return made
        if depth < 4 and self.random.random() < 0.06 and (made := self.found(kind)):
            return made
        if depth < 4 and self.random.random() < 0.06 and (made := self.over(kind)):
            return made
        there = self.names(kind)
        if depth > 2 or chance < 0.4 or kind in ("text", "instant") and there and chance < 0.8:
            written = {"float": ["2.5e0", "float(3)"], "int": ["3", "-7"], "decimal": ["0.25", "-7.5", "10.0"], "bool": ["true"], "text": ['"A"', '"é"']}.get(kind, [])
            if not there and not written:
                return None
            return pick([*there, *there, *((text, kind) for text in written)])
        if chance < 0.55 and (made := self.chosen(kind, depth + 1)):
            return made
        if chance < 0.62 and (made := self.called(kind, depth + 1)):
            return made
        if kind == "bool":
            return self.condition(depth + 1)
        if kind == "instant" and there and chance < 0.8:
            time = pick(there)
            return f"({time[0]} {pick('+-')} {pick(WIDTHS)})", time[1]
        if kind in ("text", "instant"):
            return self.value(kind, 3)
        if kind == "float" and chance < 0.68 and (times := self.names("instant")):
            a, b = pick(times), pick(times)
            return f"(({a[0]} - {b[0]}) / {pick(WIDTHS)})", "float" + missing(a, b)
        a, b = self.value(kind, depth + 1), self.value(kind, depth + 1)
        if chance < 0.65:
            return f"(-{a[0]})" if a[0][0] != "-" else a[0], a[1]
        if kind == "float" and chance < 0.75:
            of, divisor = pick([a, self.value("int", depth + 1)]), pick([b, self.value("int", 3), ("4", "int")])
            return f"({of[0]} / {divisor[0]})", "float" + ("?" if divisor[0] != "4" else missing(of))
        if kind == "float" and chance < 0.8:
            return f"({self.value('decimal', depth + 1)[0]} / {self.value('decimal', depth + 1)[0]})", "float?"
        if kind == "decimal" and chance < 0.9:
            b = self.value("int", 3)  # As exact as a decimal.
        if kind == "float" and chance < 0.95:
            # Beside a float, a whole number and a decimal are floats.
            b = pick([self.value("int", depth + 1), ("0.5", "float"), ("1_000.25", "float")])
        sides = [a, b]
        self.random.shuffle(sides)
        return f"({sides[0][0]} {pick('+-*')} {sides[1][0]})", kind + missing(a, b)

    def found(self, kind):
        """A column of a row of another table, which is found by its key, or is the only one, or is the last of a series."""
        pick, chance = self.random.choice, self.random.random
        table = pick(self.inputs)
        columns = [(name, own) for name, own in table.columns.items() if bare(own) == kind and name not in table.marked]
        if not columns:
            return None
        name, own = pick(columns)
        if table.single:
            return f"{table.name}.{name}", own if table.single == "exactly" else kind + "?"
        last = table.series and table.time and chance() < 0.5
        keys = [self.names(bare(table.columns[key])) for key in (table.series if last else table.keys)]
        if not keys or not all(keys) or any(bare(table.columns[key]) == "float" for key in (table.series if last else table.keys)):
            return None
        keys = [pick(there)[0] for there in keys]
        cut = pick([" through ", " before ", " known by ", " at "]) + self.now if self.now and table.time else ""
        of = f"last({table.name} of {keys[0] if len(keys) == 1 else f'({", ".join(keys)})'}{cut})" if last else f"{table.name}[{', '.join(keys)}]"
        if last or not cut:
            return f"{of}.{name}", kind + "?"
        # A cut behind a key belongs to the row, so the row has to have a name.
        self.fresh += 1
        if self.members or self.busy:
            return None
        self.text.append(f"  let row_{self.fresh} = {of}{cut}")
        return f"row_{self.fresh}.{name}", kind + "?"

    def over(self, kind):
        """An aggregate over rows of another table: of a series, or those that have something in common with this row."""
        pick, chance = self.random.choice, self.random.random
        table = pick(self.inputs)
        columns = {name: own for name, own in table.columns.items() if name not in table.marked}
        if self.members or kind == "instant" or not columns:
            return None
        cut = ""
        if self.now and table.time:
            until = pick([f" through {self.now}", f" before {self.now}", f" known by {self.now}", f" through {self.now} - {pick(WIDTHS)}", f" before {self.now} + {pick(WIDTHS)} known by {self.now}"])
            cut = pick(["", "", f" from {self.now} - {pick(WIDTHS)}", f" after {self.now} - {pick(WIDTHS)}", f" from floor({self.now}, {pick(WIDTHS)})"]) + until
        elif table.time and chance() < 0.3 and (times := self.names("instant")):
            cut = f" {pick(['from', 'after', 'before', 'through'])} {pick(times)[0]}"
        keys = [self.names(bare(columns.get(key, "none"))) for key in table.series]
        if keys and all(keys) and chance() < 0.6:
            keys = [pick(there)[0] for there in keys]
            rows = f"{table.name} of {keys[0] if len(keys) == 1 else f'({", ".join(keys)})'}{cut}"
        else:
            same = [(name, there) for name, own in columns.items() if bare(own) in ("int", "text", "decimal", "bool") and (there := self.names(bare(own)))]
            conditions = [f"o.{name} == {pick(there)[0]}" for name, there in self.random.sample(same, min(len(same), pick([0, 1, 1, 2])))]
            for _ in range(pick([0, 0, 1, 2])):
                name, own = pick(sorted(columns.items()))
                others = [text for text, _ in self.names(bare(own))] + {"int": ["3"], "text": ['"A"'], "float": ["2.5e0"], "decimal": ["0.25"]}.get(bare(own), [])
                conditions.append(pick([f"o.{name} is present", *(f"o.{name} {pick(['<', '>=', '!='])} {other}" for other in others)]))
            self.random.shuffle(conditions)
            if not conditions and self.now:
                return None
            rows = f"{table.name} as o{cut}{' where ' * bool(conditions)}{pick([' and ', ' and ', ' and ', ' or ']).join(conditions)}"
        if kind == "bool":
            return f"exists({rows})", "bool"
        if kind == "int" and chance() < 0.4:
            return f"count({rows})", "int"
        exact = [name for name in columns if bare(columns[name]) == kind and (kind in ("int", "decimal") or name in table.exact)]
        own = [name for name in columns if bare(columns[name]) == kind]
        if self.busy or not own:
            return None
        self.fresh += 1
        many = f"rows_{self.fresh}"
        self.text.append(f"  let {many} = {rows}")
        where = ""
        if chance() < 0.3:
            name, of = pick(sorted(columns.items()))
            others = [text for text, _ in self.names(bare(of))]
            where = f" where {many}.{name} {pick(['==', '<=', '>'])} {pick(others)}" if others else f" where {many}.{name} is present"
        if exact and chance() < 0.5:
            return pick([(f"sum({many}.{pick(exact)}{where})", kind), (f"mean({many}.{pick(exact)}{where})", "float?")]) if kind == "float" else (f"sum({many}.{pick(exact)}{where})", kind)
        if chance() < 0.3:
            by = pick(sorted(columns))
            return f"{pick(['arg_min', 'arg_max'])}({many}.{pick(own)}, {many}.{by}{where})", kind + "?"
        return f"{pick(['first', 'last', 'min', 'max'])}({many}.{pick(own)}{where})", kind + "?"

    def along(self, kind, depth, early=True):
        """A value of other rows of this table. If it is `early`, it is known when the row is."""
        if early and not self.time and self.source.time:
            return None
        pick, chance = self.random.choice, self.random.random
        here, self.scope = self.scope, {**self.scope, **self.asked}
        try:
            of = self.value(kind, depth) if kind != "width" else None
            if not of:
                return None
            if self.time and chance() < 0.4:
                away = pick(["", "", ", 1", ", 2", ", 7"])
                return f"{'prior' if early or chance() < 0.3 else 'next'}({of[0]}{away})", bare(kind) + "?"
            peers = [name for name, own in self.scope.items() if bare(own) != "instant"]
            within = ", ".join([*([self.time] if early and self.time else []), *self.random.sample(peers, min(len(peers), pick([0, 1, 1, 2])))])
            if not self.time or chance() < 0.3:
                window, behind = "", f" within {'all' if not within else f'({within})' if ',' in within else within}"
            else:
                size = pick(["1 rows", "2 rows", "3 rows", "20 rows", "up to 2 rows", "up to 5 rows", pick(WIDTHS), pick(WIDTHS)])
                window, behind = "history of " if chance() < 0.25 else f"last {size} of ", ""
                if not early and "up" not in window and chance() < 0.7:
                    window = f"next {size.removeprefix('up to ')} of "
            full = window.startswith("last") and "rows" in window and "up" not in window
            where = f" where {condition[0]}" if chance() < 0.25 and (condition := self.condition(2)) else ""
            optional = "?" if full or where or window.startswith("next") else ""
            if kind == "int" and chance() < 0.5:
                rows = window + "this" if window else "this"
                return f"count({pick([window + of[0], rows])}{behind}{where})", "int" + "?" * full
            exact = [f"{self.source.name}.{column}" for column in self.source.exact if f"{self.source.name}.{column}" in self.scope and bare(self.source.columns[column]) == kind]
            if kind in ("int", "decimal") and chance() < 0.4:
                return f"sum({window}{of[0]}{behind}{where})", kind + "?" * full
            if kind == "float" and exact and chance() < 0.6:
                argument = pick(exact)
                if chance() < 0.5:
                    return f"sum({window}{argument}{behind}{where})", kind + "?" * full
                return f"mean({window}{argument}{behind}{where})", "float" + (optional or missing(("", self.scope[argument])))
            if chance() < 0.3 and (by := self.value(pick(["int", "float", "text"]), 2)):
                return f"{pick(['arg_min', 'arg_max'])}({window}{of[0]}, {by[0]}{behind}{where})", bare(kind) + (optional or missing(of, by))
            return f"{pick(['first', 'last', 'min', 'max'])}({window}{of[0]}{behind}{where})", bare(kind) + (optional or missing(of))
        finally:
            self.scope = here

    def called(self, kind, depth):
        """A function of one row."""
        if kind not in FUNCTIONS:
            return None
        name, kinds, which = self.random.choice(FUNCTIONS[kind])
        values = [self.value(own, depth) for own in kinds]
        if None in values:
            return None
        return f"{name}({', '.join(text for text, _ in values)})", kind + "?" * which(own.endswith("?") for _, own in values)

    def chosen(self, kind, depth):
        """One of two values."""
        pick, chance = self.random.choice, self.random.random()
        a, b = self.value(kind, depth), self.value(kind, depth)
        if not a or not b:
            return None
        if chance < 0.4:
            return (f"({a[0]} otherwise {b[0]})", b[1]) if a[1].endswith("?") else None
        if chance < 0.6 and (optional := [name for name, own in self.scope.items() if own == f"{kind}?"]):
            # In one of the branches it is known to be there.
            name = pick(optional)
            before, asked = self.scope[name], self.asked
            self.scope[name], self.asked = kind, {**asked, name: before}
            a = self.value(kind, depth)
            self.scope[name], self.asked = before, asked
            return (f"({a[0]} if {name} is present else {b[0]})", kind + missing(a, b)) if pick([True, False]) else (f"({b[0]} if {name} is missing else {a[0]})", kind + missing(a, b))
        condition = self.condition(depth)
        if condition[1] == "bool?":
            condition = (f"({condition[0]} otherwise {pick(['true', 'false'])})", "bool")
        if chance < 0.7:
            b = ("missing", kind + "?")
        return f"({a[0]} if {condition[0]} else {b[0]})", kind + missing(a, b)

    def condition(self, depth=0):
        pick, chance = self.random.choice, self.random.random()
        if depth < 3 and chance < 0.3:
            a, b = self.condition(depth + 1), self.condition(depth + 1)
            return f"({a[0]} {pick(['and', 'or'])} {b[0]})", "bool" + missing(a, b)
        if chance < 0.4:
            a = self.condition(depth + 1) if depth < 3 else ("true", "bool")
            return f"(not {a[0]})", a[1]
        kind = pick(["float", "float", "int", "decimal", "text", "instant", "bool"])
        a = self.value(kind, 2)
        if not a:
            return "true", "bool"
        if chance < 0.5:
            return f"({a[0]} is {pick(['present', 'missing'])})", "bool"
        b = self.value(kind, 2) or a
        if chance < 0.6:
            return f"({a[0]} same as {pick([b[0], 'missing'])})", "bool"
        if chance < 0.7:
            c = pick([self.value(kind, 2) or a, ("missing", "?")])
            return f"({a[0]} {pick(['in', 'not in'])} ({b[0]}, {c[0]}))", "bool" + missing(a, b, c)
        if chance < 0.8:
            c = self.value(kind, 2) or a
            return f"({a[0]} {pick(['from', 'after'])} {b[0]} {pick(['before', 'through'])} {c[0]})", "bool" + missing(a, b, c)
        if kind == "text" and chance < 0.9:
            return f"({a[0]} like {pick(['"_"', '"%A%"', b[0]])})", "bool" + missing(a, b)
        return f"({a[0]} {pick(['==', '!=', '<', '<=', '>', '>='])} {b[0]})", "bool" + missing(a, b)

    def any(self):
        """A value and its type."""
        if self.random.random() < 0.4 and self.scope:
            return self.random.choice(sorted(self.scope.items()))
        value, kind = self.value(self.random.choice(["float", "float", "int", "decimal", "bool", "text"]))
        return value[1:-1] if value[0] == "(" and value[-1] == ")" else value, kind

    def name(self):
        """One that means nothing yet, or replaces a column of the source."""
        free = [name for name in NAMES if name not in self.made and name not in self.source.columns]
        old = [name for name in self.source.columns if name not in self.made]
        if old and self.random.random() < 0.15:
            return self.random.choice(old)
        self.fresh += 1
        return self.random.choice(free) if free and self.random.random() < 0.7 else f"v{self.fresh}"

    def moment(self, depth=0):
        """A moment near the time of the row. The checker has to know whether that is early enough for a lookup, and refuses many."""
        pick, form = self.random.choice, self.random.randrange(8 if depth < 2 else 3)
        a = pick([(self.source.time, "instant"), *self.names("instant")])
        if form == 0:
            return a
        if form == 1:
            return f"{a[0]} {pick('+-')} {pick(self.widths)}", a[1]
        if form == 2:
            return f"floor({a[0]}, {pick(self.widths)})", a[1]
        a, b = self.moment(depth + 1), self.moment(depth + 1)
        if form == 3:
            return f"floor({a[0]}, {(width := pick(self.widths))}) {pick('+-')} {pick([width, pick(self.widths)])}", a[1]
        if form in (4, 5):
            return f"{pick(['least', 'least', 'greatest'])}({a[0]}, {b[0]})", "instant" + "?" * (a[1] == b[1] == "instant?")
        if form == 6 and a[1] == "instant?":
            return f"(({a[0]}) otherwise ({b[0]}))", b[1]
        condition = self.condition(2)
        condition = f"{condition[0]} otherwise false" if condition[1] == "bool?" else condition[0]
        return f"({a[0]} if {condition} else {b[0]})", "instant" + missing(a, b)

    def lookup(self, early=True):
        """The last row of another table, or nothing. If it is `early`, it is known when the row is."""
        pick, chance = self.random.choice, self.random.random
        there = [table for table in self.inputs if table.series and table.time and all(bare(table.columns[key]) == "text" for key in table.series)]
        # Where both sides can be missing, there is no lookup yet.
        keys = [name for name, kind in self.names("text") if name in self.source.columns and kind == "text"]
        if not there or not keys:
            return None
        table, time = pick(there), self.source.time
        series = [pick(keys) for _ in table.series]
        of = series[0] if len(series) == 1 else f"({', '.join(series)})"
        if not time:
            cut = ""
        elif not early:
            cut = pick(["", f" from {time}", f" after {time} through {time} + {pick(WIDTHS)}", f" before {time} + {pick(WIDTHS)}", f" at {time} + {pick(WIDTHS)}"])
        else:
            cut = pick([f" through {time}", f" before {time}", f" known by {time}", f" known by {time}", f" through {time} - {pick(WIDTHS)}", f" at {time} - {pick(WIDTHS)}",
                        f" before floor({time}, {pick(WIDTHS)})", f" before {time} + {pick(WIDTHS)} known by {time}", f" known by {time} - {pick(WIDTHS)}"])
            if self.looking and chance() < 0.3:
                cut = pick([f" through prior({time})", f" before floor(prior({time}, 2), {pick(WIDTHS)})", f" known by prior({time}) + {pick(WIDTHS)} through {time}"])
            if self.widths is SHORT:
                cut = f" {pick(['through', 'before', 'at', 'known by'])} {self.moment()[0]}"
                if chance() < 0.3:
                    # Often the bars before a point of another grid.
                    cut = f" before floor({time}, {pick(SHORT)}){pick(['', f' {pick('+-')} {pick(SHORT)}'])}"
            if chance() < 0.3 and not cut.startswith(" at"):
                cut = f" {pick(['from', 'after'])} {time} - {pick(WIDTHS)}{cut}"
        return table, f"last({table.name} of {of}{cut})"

    def equation(self, name, value, kind):
        self.text.append(f"  {name} = {value}")
        self.made[name] = self.scope[name] = kind

    def where(self):
        return f"where {self.condition()[0]}"

    def rows(self):
        self.busy = False
        self.made = {column: self.source.columns[column] for column in self.source.fixed()}
        free = [column for column in self.source.columns if column not in self.made and column not in self.source.marked]
        self.random.shuffle(free)
        for _ in range(self.random.choice([1, 2, 3, 5])):
            # From here on no `where` can follow.
            self.looking = self.looking or self.random.random() < 0.3
            chance = self.random.random()
            if self.looking and chance < 0.06 and self.time and (made := self.along(self.random.choice(["int", "float", "text"]), 1, early=False)):
                self.fresh += 1
                self.text.append(f"  hindsight later_{self.fresh} = {made[0]}")
                self.made[f"later_{self.fresh}"] = made[1]
                self.marked.add(f"later_{self.fresh}")
                continue
            if chance < 0.04 and self.source.time and (found := self.lookup(early=False)):
                table, text = found
                self.fresh += 1
                self.text.append(f"  hindsight later_{self.fresh} = {text}.{(column := self.random.choice(sorted(table.columns)))}")
                self.made[f"later_{self.fresh}"] = bare(table.columns[column]) + "?"
                self.marked.add(f"later_{self.fresh}")
                continue
            if chance < 0.25 and (found := self.lookup()):
                table, text = found
                if table.marked:
                    continue
                if chance < 0.05:
                    column = self.random.choice(sorted(table.columns))
                    self.equation(self.name(), f"{text}.{column}", bare(table.columns[column]) + "?")
                    continue
                self.fresh += 1
                row = f"row_{self.fresh}"
                self.text.append(f"  let {row} = {text}")
                self.scope |= {f"{row}.{column}": bare(kind) + "?" for column, kind in table.columns.items()}
            elif chance < 0.35:
                self.fresh += 1
                value, kind = self.any()
                self.text.append(f"  let v{self.fresh} = {value}")
                self.scope[f"v{self.fresh}"] = kind
            elif chance < 0.45 and not self.looking:
                self.text.append(f"  {self.where()}")
            elif chance < 0.55 and free and (column := free.pop()) not in self.made:
                self.text.append(f"  keep {column}")
                self.made[column] = self.source.columns[column]
            else:
                self.equation(self.name(), *self.any())
        if self.random.random() < 0.4:
            marked = {column for column in self.source.marked if column not in self.made}
            self.marked |= marked
            self.text.insert(self.random.randrange(len(self.text) + 1), "  hindsight keep all" if marked else "  keep all")
            self.made = {**self.source.columns, **self.made}
        return self.source.series, self.source.time

    def groups(self, keys, calculated, time):
        members, self.time, self.busy = self.scope, time, False
        self.members = True
        own = {key: self.source.columns[key] for key in keys} | calculated
        self.made = dict(own)
        for _ in range(self.random.choice([1, 2, 4])):
            self.scope = {name: kind for name, kind in members.items() if name not in self.made or name in keys}
            argument, kind = self.any()
            kind = bare(kind) + "?" * (not keys or kind.endswith("?"))
            if self.source.exact and self.random.random() < 0.3:
                argument = self.random.choice(self.source.exact)
                own_kind = bare(self.source.columns[argument])
                forms = [(f"sum({self.source.name}.{argument})", own_kind), (f"mean({self.source.name}.{argument})", "float" + "?" * (not keys or self.source.columns[argument].endswith("?")))]
            else:
                by = self.value(self.random.choice(["int", "float", "text"]), 2) or ("1", "int")
                forms = [(f"first({argument})", kind), (f"last({argument})", kind), (f"arg_min({argument}, {by[0]})", bare(kind) + missing(("", kind), by)),
                         (f"arg_max({argument}, {by[0]})", bare(kind) + missing(("", kind), by)), ("count()", "int"), (f"count({argument})", "int"), (f"min({argument})", kind), (f"max({argument})", kind)]
            value, kind = self.random.choice(forms)
            if self.random.random() < 0.2:
                condition = self.condition(2)[0]
                value, kind = f"{value[:-1]}{' ' * (value != 'count()')}where {condition})", kind if value[:3] in ("cou", "sum") else bare(kind) + "?"
            self.scope = own = {name: kind for name, kind in self.made.items() if name in own or name not in self.source.columns}
            self.members, before, self.now = False, self.now, self.time
            if self.random.random() < 0.3 and bare(kind) in ("int", "decimal", "float"):
                other = self.value(bare(kind), 2)
                value, kind = f"{value} {self.random.choice('+-*')} {other[0]}", bare(kind) + missing(("", kind), other)
            self.equation(self.name(), value, kind)
            self.members, self.now = True, before
        self.members, self.now = False, self.time
        self.looking = bool(keys)
        for _ in range(self.random.choice([0, 0, 1, 2]) if keys else 0):
            self.scope = {name: kind for name, kind in self.made.items() if name in own or name not in self.source.columns}
            self.equation(self.name(), *self.any())


    def ends(self, series, time, keys):
        """The lines at the end of a table. Gives the series, the time and the key that are left."""
        pick, chance = self.random.choice, self.random.random
        self.busy = True
        self.looking = bool(keys or self.time or self.source.keys)
        if chance() < 0.3:
            self.text.append(f"  having {self.condition()[0]}")
        there = [name for name in self.made if name not in self.marked]
        if chance() < 0.4:
            values = [pick([*there, self.any()[0]]) for _ in range(pick([1, 1, 2]))]
            self.text.append(f"  sort by {', '.join(value + pick(['', ' down']) for value in values)}")
        if chance() < 0.3:
            # Which rows are the first of all is not known before the end.
            each = [*([time] if time else []), *self.random.sample(others := [name for name in there if name != time], min(len(others), pick([0, 0, 1, 2])))]
            self.text.append(f"  first {pick(['1 row', '2 rows', '5 rows'])}{' for each ' * bool(each)}{', '.join(each)}")
        if chance() < 0.2 and self.made:
            left = self.random.sample([*self.made], pick(range(1, len(self.made) + 1)))
            self.text.append(f"  keep only {', '.join(left)}")
            self.made = {name: self.made[name] for name in left}
            keys = keys if set(keys) <= set(left) else []
            if not {*series, *([time] if time else [])} <= set(left):
                series, time = [], None
            self.marked = self.marked & set(left) if time else set()
        return series, time, keys


def make_early_or_late(random, inputs, input_lines):
    """A program with values of other tables that are known in time, just in time, or not at all. The checker has to know which. If it is wrong, a
    row changes with later data. `make_program` gets there too seldom. The inputs are `timed`."""
    pick, chance = random.choice, random.random
    timed, tables, text, of = list(inputs), list(inputs), [*input_lines], pick(inputs)
    if chance() < 0.6:
        width, value = pick(SHORT), pick(sorted(of.columns))
        text += [f"table bars: each group of {of.name} by {', '.join(of.series)}, start = floor({of.time}, {width})", f"  latest = last({of.name}.{value})", "  rows = count()", ""]
        columns = {**{key: "text" for key in of.series}, "start": "instant", "latest": of.columns[value], "rows": "int"}
        tables.append(Table("bars", columns, of.series, "start", [*of.series, "start"]))
        timed.append(tables[-1])
    if chance() < 0.15:
        found = Lines(random, of, [of], SHORT).lookup(early=False)
        text += [f"table marked: each row of {of.name}", f"  hindsight later = {found[1]}.{of.time}", ""]
        tables = [Table("marked", {**{key: of.columns[key] for key in of.fixed()}, "later": "instant?"}, of.series, of.time)]
        timed.append(tables[-1])
    source = pick(timed)
    lines = Lines(random, source, tables, SHORT)
    sym, time = source.series[0], source.time
    text.append(f"table result: each row of {source.name}")
    if source.name == "marked" and chance() < 0.2:
        text.append("  seen = later")
    for number in range(pick([1, 1, 2])):
        table, found = lines.lookup()
        if chance() < 0.15:
            # A key or a bound out of a row that can come later. The cut itself is early enough.
            late, row = lines.lookup(early=False)
            text.append(f"  let late_{number} = {row}")
            key, bound = pick([(f"late_{number}.{late.series[0]}", ""), (sym, f" from late_{number}.{late.time}")])
            found = f"last({table.name} of {key}{bound} known by {time})"
            if chance() < 0.3:
                lines.scope |= {f"late_{number}.{column}": bare(kind) + "?" for column, kind in late.columns.items()}
        elif table.name == "bars" and chance() < 0.3:
            found = f"last(bars of {sym} before floor({time}, {width}) {pick('+-')} {pick(SHORT)})"
        elif chance() < 0.1:
            # Before the first row there is no other one, and then the least moment is the later one.
            text.append(f"  let before_{number} = last({table.name} of {sym} before {time})")
            found = f"last({table.name} of {sym} {pick(['through', 'before', 'known by'])} least(before_{number}.{table.time}, {time} + {pick(SHORT)}))"
        text.append(f"  let found_{number} = {found}")
        column = f"found_{number}.{pick(sorted(table.columns))}"
        text.append(f"  where {column} is {pick(['present', 'missing'])}" if chance() < 0.15 else f"  v{number} = {column}")
        lines.scope[f"found_{number}.{table.time}"] = "instant?"
    if chance() < 0.2:
        table, found = lines.lookup(early=False)
        text.append(f"  hindsight later_on = {found}.{pick(sorted(table.columns))}")
    return "\n".join(text)


def make_program(random, inputs, input_lines):
    tables, text = list(inputs), [*input_lines]
    for number in range(random.choice([1, 1, 2, 3])):
        source, name = random.choice(tables[-2:]), f"r{number}"
        lines, chance = Lines(random, source, tables), random.random()
        where = f" {lines.where()}" if random.random() < 0.2 else ""
        if chance < 0.6:
            header = f"each row of {source.name}"
            series, time = lines.rows()
            keys = source.keys
        else:
            instants = {column for column, kind in source.columns.items() if bare(kind) == "instant"}
            keys = [] if chance < 0.7 else random.sample(free := sorted(source.columns.keys() - source.marked), min(len(free), random.choice([1, 1, 2])))
            if len(instants.intersection(keys)) > 1:
                keys = keys[:1]
            written, time, own = [*keys], next((key for key in keys if key == source.time), None), {}
            if keys and not time and source.time and random.random() < 0.6:
                time, own["start"] = "start", "instant"
                written.insert(random.randrange(len(keys) + 1), f"start = floor({source.time}, {random.choice(WIDTHS)})")
            elif keys and not instants.intersection(keys) and random.random() < 0.2 and (value := lines.value("bool", 1)):
                own["which"] = value[1]
                written.append(f"which = {value[0]}")
            header = f"each group of {source.name} by {', '.join(written)}" if keys else f"one group of {source.name}"
            lines.groups(keys, own, time)
            keys = [text.split(" = ")[0] for text in written]
            series = [key for key in keys if key != time] if time else []
        series, time, keys = lines.ends(series, time, keys)
        text += [f"table {name}: {header}{where}", *lines.text, ""]
        tables.append(Table(name, lines.made, series, time, keys))
        tables[-1].marked = lines.marked
        if header.startswith("one group") or header.startswith("each row") and source.single:
            whole = header.startswith("one group") or source.single == "exactly" and not where and not any(line.startswith("  where") for line in lines.text)
            tables[-1].single = "exactly" if whole and not any(line.startswith(("  having", "  first ")) and " = " not in line for line in lines.text) else "most"
    return "\n".join(text).rstrip()


def cores(sqltest, path):
    """What the checker says of each program of a file, or nothing where it refuses one."""
    listed = subprocess.run([sqltest, "--list", path], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8")
    return [test.get("core") for test in map(json.loads, listed.stdout.splitlines()) if "program" in test]


def an_answer(file, core):
    """That of the interpreter for the tables as they are now, or nothing where the engine may say something else."""
    if core is None:
        return None
    data = {table["name"]: file.duckdb.table(table["name"]).to_arrow_table() for table in core if table["kind"] == "input"}
    try:
        result = answer(core, data)
    except Unsettled:
        return None
    except ProgramFails:
        # A whole number is too large. The interpreter computes each step in its turn, and the engine can see that nothing depends on it,
        # so it can have an answer. The other way round, it may not fail where the interpreter does not.
        return None
    zero = any(value == 0.0 for column in result.columns if pa.types.is_floating(column.type) for value in column.to_pylist())
    return None if zero else result


def write_answers(file, programs, answers):
    for program, result in zip(programs, answers, strict=True):
        if result is None:
            continue
        names, rows = rows_of(result)
        header = [f"{name} {kind}{'?' * field.nullable}" for (name, kind), field in zip(names, result.schema)]
        file.parts.append("\n".join(["program", program, "----", "  ".join(header), *map("  ".join, rows)]) + "\n")


def write_file(sqltest, path, seed, count, counts):
    file = File(path.stem, seed, duckdb, path)
    random = file.random
    inputs, lines = [], []
    late = path.stem.startswith("early_or_late")
    for name in random.sample(["trades", "quotes", "t_3"], random.choice([1, 2, 3])):
        table, text = make_input(file, name, timed=late)
        inputs.append(table)
        lines += [*text, ""]
    programs = [(make_early_or_late if late else make_program)(random, inputs, lines) for _ in range(count)]
    path.write_text("\n".join([*file.parts, *(f"program error Invalid\n{program}\n----\n?\n" for program in programs)]), encoding="utf-8")
    listed = cores(sqltest, path)
    before = [an_answer(file, core) for core in listed]
    write_answers(file, programs, before)
    counts["answers"] += sum(result is not None for result in before)

    # The same programs again, after all data have changed that become known after some moment. The engine sees the last of the changes.
    delays = {table["name"]: table.get("delay", 0) for core in listed if core for table in core if table["kind"] == "input"}
    wrong = {}
    for more in reversed(range(8 if late else 1)):
        moment = later_data.a_moment(random)
        execute = file.duckdb.execute if more else file.statement
        for table in inputs:
            if table.time:
                rows = later_data.changed(random, table.values, table.new_value, table.time, delays.get(table.name, 0), moment)
                execute(f"CREATE OR REPLACE {table.create}")
                if rows:
                    execute(insert(table.name, rows))
        after = [an_answer(file, core) if later_data.timed(core) else None for core in listed]
        for program, core, a, b in zip(programs, listed, before, after, strict=True):
            if a is not None and b is not None and (difference := later_data.compare(core, a, b, moment, counts)):
                wrong[program] = difference
    write_answers(file, programs, after)
    path.write_text("\n".join(file.parts), encoding="utf-8")
    for program, difference in wrong.items():
        print(f"{path}: {difference}\n\n{program}\n", file=sys.stderr)
    return len(wrong)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("sqltest", help="the test program")
    parser.add_argument("folder", type=Path)
    parser.add_argument("--seed", default="1")
    parser.add_argument("--files", type=int, default=20)
    parser.add_argument("--programs", type=int, default=20, help="in each file (default: %(default)s)")
    arguments = parser.parse_args()
    arguments.folder.mkdir(parents=True, exist_ok=True)
    for old in arguments.folder.glob("*"):
        if old.suffix != ".test" or not old.read_text(encoding="utf-8").startswith(MARK):
            sys.exit(f"{old} is not from here, so this folder is for something else")
        old.unlink()
    counts = Counter()
    wrong = sum(write_file(arguments.sqltest, arguments.folder / f"{'programs' if number % 4 else 'early_or_late'}_{number}.test", arguments.seed, arguments.programs, counts) for number in range(arguments.files))
    answered = counts.pop("answers")
    print(f"{answered} programs with an answer, of {arguments.files * arguments.programs}. With other data after a moment: {dict(counts)}")
    if wrong:
        sys.exit(f"{wrong} programs look ahead")
    if answered < arguments.files * arguments.programs / 2:
        sys.exit("most programs are refused, so this tests little")


if __name__ == "__main__":
    main()
