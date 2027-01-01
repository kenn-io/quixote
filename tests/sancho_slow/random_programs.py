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
import re
from pathlib import Path
import subprocess
import sys
import tempfile

import duckdb
import pyarrow as pa

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent), str(HERE.parent / "sql_templates"), str(HERE.parents[1] / "scripts")]
from check_sql_tests import rows_of  # noqa: E402
from generate import MARK, File, insert  # noqa: E402
from sancho_slow import every_place, later_data, random_anywhere, random_chains, random_days, random_definitions, random_files, random_names, random_rows, random_tables, roles  # noqa: E402
from sancho_slow.answers import NeverMissing, ProgramFails, Unsettled, answer  # noqa: E402
from sancho_slow.random_errors import error_programs  # noqa: E402
from sancho_slow.random_statistics import statistic, steady_programs  # noqa: E402
from sancho_slow.random_valid import valid_programs  # noqa: E402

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
LONG = ["2500000 h", "2400000 h", "1600000 h", "2562047 h", "9223372036854775807 ns", "1 ns"]  # Two of them do not fit into 64 bits together.
SHORT = ["500 ms", "1 s", "1.5 s", "2 s", "3 s", "4 s"]  # So that much is known before the last row of the data, and much is not.
NAMES = ["low", "a", "b_1", "twice", "x_y", "key", "last", "price", "size", "note", "first"]


class Table:
    """A table that the program can use. `columns` has the type of each column, with a `?` if it can be missing."""
    def __init__(self, name, columns, series=(), time=None, keys=(), exact=(), small=()):
        self.name, self.columns = name, columns
        self.single = None  # "exactly" or "most" if it has only one row, or at most one.
        self.marked = set()  # Columns with `hindsight`, which no other can use without a mark.
        self.exact = exact  # Numbers of which a sum is exact, so it does not depend on the order in which the engine adds them.
        self.small = small  # Those of them that are less than 1000 and have few digits after the point.
        self.series, self.time, self.keys = list(series), time, list(keys)
        # Of an input: the values of each column, a function that draws one for a column, when a time is known, and one that is known later than a moment.
        self.values, self.new_value, self.known_at, self.later_time = {}, None, later_data.ticks, None
        self.since = later_data.ticks(later_data.START.isoformat())  # No new row is before.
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
            # Nobody checks a key. If it stands there twice, that is an error for whoever asks for it.
            kinds[column], values[column] = "BIGINT", file.random.sample(range(count), count) if chance() < 0.8 else [pick(range(count)) for _ in range(count)]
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
        below.append(("known", f"{time} + {pick(LONG[:3] if chance() < 0.1 else SHORT if timed else WIDTHS)}"))
    for role, column in below:
        lines.append(f"  {role} {column}")
        if role in roles:
            roles[role].append(column)
    table = Table(name, {column: kind + "?" * (column in optional) for column, kind in columns.items()}, roles["series"], time, roles["key"],
                  [column for column, kind in kinds.items() if kind in ("FLOAT", "BIGINT", "INTEGER", "SMALLINT") or kind.startswith("DECIMAL")],
                  [column for column, kind in kinds.items() if kind in ("FLOAT", "SMALLINT", "DECIMAL(4, 1)")])
    table.values, table.new_value, table.create = values, new_value, create
    table.later_time = lambda moment: later_data.later_time(file.random, moment)
    return table, lines


def bare(kind):
    return kind.removesuffix("?")


def missing(*values):
    """A `?` if one of these values can be missing. Each is a text and its type."""
    return "?" * any(kind.endswith("?") for _, kind in values)


def with_the_valid_row(random, cut, share=0.4):
    """The same cut, often with the row that was valid when it begins, and sometimes with a limit for how long a row is valid."""
    if not cut.startswith((" from ", " after ")) or random.random() > share:
        return cut
    limit = f" for up to {random.choice([*SHORT, *WIDTHS])}" if random.random() < 0.4 else ""
    head, known, by = cut.partition(" known by ")
    return f" valid{head}{limit}{known}{by}" if random.random() < 0.5 else f" valid{cut}{limit}"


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
        keys = [self.key(table.columns[key], there) for key, there in zip(table.series if last else table.keys, keys)]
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
            keys = [self.key(columns[key], there) for key, there in zip(table.series, keys)]
            chosen, cut = "", with_the_valid_row(self.random, cut)
            if chance() < 0.4:  # What the row of the other table has by itself, or what has to be the same as here.
                name, own = pick(sorted(columns.items()))
                other = pick([text for text, _ in self.names(bare(own))] or ["missing"])
                chosen = f" where o.{name} {'==' if other != 'missing' else 'is not'} {other}" if chance() < 0.4 and other != "missing" else f" where o.{name} is present"
            rows = f"{table.name} of {keys[0] if len(keys) == 1 else f'({", ".join(keys)})'}{' as o' * bool(chosen)}{cut}{chosen}"
        else:
            same = [(name, there) for name, own in columns.items() if bare(own) in ("int", "text", "decimal", "bool") and (there := self.names(bare(own)))]
            conditions = [f"o.{name} == {pick(there)[0]}" for name, there in self.random.sample(same, min(len(same), pick([0, 1, 1, 2])))]
            for _ in range(pick([0, 0, 1, 2])):
                name, own = pick(sorted(columns.items()))
                others = [text for text, _ in self.names(bare(own))] + {"int": ["3"], "text": ['"A"'], "float": ["2.5e0"], "decimal": ["0.25"]}.get(bare(own), [])
                conditions.append(pick([f"o.{name} is present", *(f"o.{name} {pick(['<', '>=', '!='])} {other}" for other in others)]))
            if same and chance() < 0.15 and (made := self.supposed(bare(columns[same[0][0]]))):
                # To the right of an `and` its left side is known, and not the other way round.
                conditions += [f"o.{same[0][0]} == {made[0]}", *([f"{made[1]} is present"] if chance() < 0.7 else [])]
            self.random.shuffle(conditions)
            if not conditions and self.now:
                return None
            rows = f"{table.name} as o{cut}{' where ' * bool(conditions)}{pick([' and ', ' and ', ' and ', ' or ']).join(conditions)}"
        if kind == "bool" and (self.busy or chance() < 0.5):
            return f"exists({rows})", "bool"
        if kind == "int" and chance() < 0.4:
            return f"count({rows})", "int"
        exact = [name for name in columns if bare(columns[name]) == kind and (kind in ("int", "decimal") or name in table.exact)]
        own = [name for name in columns if bare(columns[name]) == kind]
        numbers = [name for name in columns if bare(columns[name]) in ("int", "decimal", "float")]
        if self.busy or not own and not (kind == "float" and numbers) and kind != "bool":
            return None
        self.fresh += 1
        many = f"rows_{self.fresh}"
        self.text.append(f"  let {many} = {rows}")
        where = ""
        if chance() < 0.3:
            name, of = pick(sorted(columns.items()))
            others = [text for text, _ in self.names(bare(of))]
            where = f" where {many}.{name} {pick(['==', '<=', '>'])} {pick(others)}" if others else f" where {many}.{name} is present"
        if kind == "bool":
            name, of = pick(sorted(columns.items()))
            others = [text for text, _ in self.names(bare(of))]
            return f"{pick(['any', 'every'])}({many}.{name} {f'{pick(['==', '<=', '>'])} {pick(others)}' if others else 'is present'}{where})", "bool"
        if kind == "int" and chance() < 0.25:
            return f"count(distinct {many}.{pick(sorted(columns))}{where})", "int"
        if kind == "float" and numbers and (chance() < 0.3 or not own):
            which = f"{many}.{pick(sorted(columns))} is present" if chance() < 0.7 or not (there := self.names("int", "float")) else f"{many}.{pick(numbers)} > {pick(there)[0]}"
            small, exact = ([f"{many}.{name}" for name in some if name in columns] for some in (table.small, table.exact))
            before, arguments, after, _ = statistic(self.random, kind, small, exact, f"{many}.{pick(numbers)}", which)
            return f"{before}{arguments}{where}{after}", "float?"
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
            if chance() < 0.1 and (made := self.supposed("int" if behind else kind)):
                # What stands behind `within` counts for all rows, so the `where` beside it does not help. For the argument it does.
                if behind:
                    behind = f" within ({within}, {made[0]})" if within else f" within {made[0]}"
                else:
                    of = made[0], bare(kind)
                where = f" where {made[1]} is present" if chance() < 0.6 else where
            optional = "?" if full or where or window.startswith("next") else ""
            if kind == "bool" and chance() < 0.4:
                return f"{pick(['any', 'every'])}({window}{of[0]}{behind}{where})", "bool" + "?" * full
            if chance() < 0.15:
                return (f"count(distinct {window}{of[0]}{behind}{where})", "int" + "?" * full) if kind == "int" else None
            if kind == "int" and chance() < 0.5:
                rows = window + "this" if window else "this"
                return f"count({pick([window + of[0], rows])}{behind}{where})", "int" + "?" * full
            exact = [f"{self.source.name}.{column}" for column in self.source.exact if f"{self.source.name}.{column}" in self.scope and bare(self.source.columns[column]) == kind]
            if kind in ("int", "decimal") and chance() < 0.4:
                return f"sum({window}{of[0]}{behind}{where})", kind + "?" * full
            if kind in ("bool", "float") and chance() < 0.3 and (of := self.value(pick(["int", "float", "decimal"]), 3)):
                numbers = ([f"{self.source.name}.{column}" for column in columns if f"{self.source.name}.{column}" in self.scope] for columns in (self.source.small, self.source.exact))
                before, arguments, after, own = statistic(self.random, kind, *numbers, of[0], self.condition(2)[0])
                return f"{before}{window}{arguments}{behind}{where}{after}", own or "float" + (optional or missing(of))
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

    def supposed(self, kind):
        """A value that has a meaning only if some name is there, and the name. The checker refuses it unless the program has asked, in a place that
        counts for this one: `(1 if flag else 2)`. Without such a name nothing."""
        there = [(name, bare(own)) for name, own in self.scope.items() if own.endswith("?")]
        values = {"int": ("1", "2"), "text": ('"A"', '"B"'), "float": ("1.5e0", "2.5e0"), "instant": (self.now, f"{self.now} - 1 s")}
        if not there or kind not in values or kind == "instant" and not self.now:
            return None
        name, own = self.random.choice(there)
        yes, no = values[kind]
        return f"({yes} if {name if own == 'bool' else f'{name} == {name}'} else {no})", name

    def ask(self, name):
        """Says for the whole table that a column is there, if a `where` can do that, or leaves it."""
        if name in self.source.columns and self.random.random() < 0.5:
            self.text.insert(0, f"  where {name} is present")

    def key(self, kind, there):
        """A value for a key or a series of another table: mostly a name out of `there`."""
        if self.random.random() < 0.06 and (made := self.supposed(bare(kind))):
            self.ask(made[1])
            return made[0]
        return self.random.choice(there)[0]

    def moment(self, depth=0):
        """A moment near the time of the row. The checker has to know whether that is early enough for a lookup, and refuses many."""
        pick, form = self.random.choice, self.random.randrange(8 if depth < 2 else 3)
        a = pick([(self.source.time, "instant"), *self.names("instant"), *([(f"prior({self.source.time})", "instant?")] if self.looking else [])])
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
        self.now = time
        series = [self.key("text", [(name, "text") for name in keys]) for _ in table.series]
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
            if chance() < 0.06 and (made := self.supposed("instant")):
                self.ask(made[1])
                cut = f" {pick(['through', 'before', 'known by'])} {made[0]}"
            if chance() < 0.3 and not cut.startswith(" at"):
                cut = f" {pick(['from', 'after'])} {time} - {pick(WIDTHS)}{cut}"
        return table, f"last({table.name} of {of}{cut})"

    def equation(self, name, value, kind):
        self.text.append(f"  {name} = {value}")
        self.made[name] = self.scope[name] = kind

    def where(self):
        """A `where`. Often a part of it looks into another table, because then it matters in which order the engine goes through the parts."""
        pick, chance, parts = self.random.choice, self.random.random, [self.condition()[0]]
        if chance() < 0.5:
            kind = pick(["int", "float", "text", "bool"])
            if chance() < 0.4 and (row := self.lookup()) and not row[0].marked:
                value = f"{row[1]}.{(column := pick(sorted(row[0].columns)))}"
                kind = bare(row[0].columns[column])
            else:
                value = next((made[0] for made in (self.found(kind), self.over(kind)) if made), None)
            if value:
                other = self.value(kind, 2)
                parts.append(f"{value} is present" if chance() < 0.4 or not other else f"{value} {pick(['==', '!=', '<', '>='])} {other[0]}")
                # A number that does not fit is an error, but not in a row that a part before has dropped.
                if numbers := self.names("int") if chance() < 0.6 else []:
                    parts.append(f"{pick(numbers)[0]} {pick('+-*')} {pick([*numbers, ('2', 'int')])[0]} {pick(['!=', '<', '>='])} 3")
        self.random.shuffle(parts)
        return f"where {' and '.join(parts)}"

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
                forms = [("sum(", f"{self.source.name}.{argument}", ")", own_kind), ("mean(", f"{self.source.name}.{argument}", ")", "float" + "?" * (not keys or self.source.columns[argument].endswith("?")))]
            elif self.random.random() < 0.3 and (of := self.value(self.random.choice(["int", "float", "decimal"]), 2)):
                small, exact = ([f"{self.source.name}.{column}" for column in columns if f"{self.source.name}.{column}" in self.scope] for columns in (self.source.small, self.source.exact))
                form = statistic(self.random, self.random.choice(["bool", "float", "float"]), small, exact, of[0], self.condition(2)[0])
                forms = [(*form[:3], form[3] or "float" + "?" * (not keys or of[1].endswith("?")))]
            else:
                by = self.value(self.random.choice(["int", "float", "text"]), 2) or ("1", "int")
                pair = f"{argument}, {by[0]}", ")", bare(kind) + missing(("", kind), by)
                forms = [*((f"{name}(", argument, ")", kind) for name in ("first", "last", "min", "max")), ("arg_min(", *pair), ("arg_max(", *pair), ("count(", "", ")", "int"), ("count(", argument, ")", "int"), ("count(distinct ", argument, ")", "int"),
                         *((name, argument, ")", "bool") for name in ("any(", "every(", "any(", "every(") if bare(kind) == "bool")]
            before, of, after, kind = self.random.choice(forms)
            if self.random.random() < 0.2:
                of += f"{' ' * bool(of)}where {self.condition(2)[0]}"
                kind = kind if before in ("count(", "count(distinct ", "any(", "every(", "sum(") or "is missing" in after else bare(kind) + "?"
            value = f"{before}{of}{after}"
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
    """A program with values of other rows and tables that are known in time, just in time, or not at all. The checker has to know which. If it is
    wrong, a row changes with later data. `make_program` gets there too seldom. The inputs are `timed`."""
    pick, chance = random.choice, random.random
    timed, tables, text, of = list(inputs), list(inputs), [*input_lines], pick(inputs)
    long = chance() < 0.08  # Two of these widths together do not fit into 64 bits.
    if long or chance() < 0.6:
        width, value = pick(LONG[:3] if long else SHORT), pick(sorted(of.columns))
        text += [f"table bars: each group of {of.name} by {', '.join(of.series)}, start = floor({of.time}, {width})", f"  latest = last({of.name}.{value})", "  rows = count()"]
        columns = {**{key: "text" for key in of.series}, "start": "instant", "latest": of.columns[value], "rows": "int"}
        if chance() < 0.6:
            # Each member has a time of its own, up to the width later than that of its bar.
            members = Lines(random, of, inputs, SHORT)
            table, found = members.lookup()
            column = pick(sorted(table.columns))
            text.append(f"  near = last({found}.{column})")
            columns["near"] = bare(table.columns[column]) + "?"
            if chance() < 0.3:
                return "\n".join(text)
        tables.append(Table("bars", columns, of.series, "start", [*of.series, "start"]))
        timed.append(tables[-1])
        text.append("")
        if long or chance() < 0.25:
            text += [f"table wider: each group of bars by {', '.join(of.series)}, start = floor(start, {pick(LONG[:3] if long else SHORT)})", "  rows = sum(rows)", ""]
            tables.append(Table("wider", {**{key: "text" for key in of.series}, "start": "instant", "rows": "int"}, of.series, "start", [*of.series, "start"]))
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
    lines.looking = chance() < 0.4  # A `where` stands above all that looks along the rows.
    too_late = []  # Moments out of rows that can come later.
    for number in range(pick([0, 1, 1, 2])):
        table, found = lines.lookup()
        if chance() < 0.15:
            # A key or a bound out of a row that can come later. The cut itself is early enough.
            late, row = lines.lookup(early=False)
            text.append(f"  let late_{number} = {row}")
            too_late.append(f"late_{number}.{late.time}")
            key, bound = pick([(f"late_{number}.{late.series[0]}", ""), (sym, f" from late_{number}.{late.time}")])
            found = f"last({table.name} of {key}{bound} known by {time})"
            if lines.looking and chance() < 0.3:
                text.append(f"  w{number} = {pick(['prior(', 'max(history of ', 'last(last up to 2 rows of '])}late_{number}.{late.time})")
            if chance() < 0.3:
                lines.scope |= {f"late_{number}.{column}": bare(kind) + "?" for column, kind in late.columns.items()}
        elif table.name == "bars" and chance() < 0.5:
            found = pick([f"bars[{sym}, {pick([lines.moment()[0], f'floor({time}, {width})', f'floor({time}, {width}) - {width}'])}]",
                          f"last(bars of {sym} before floor({time}, {width}) {pick('+-')} {pick(SHORT)})"])
        elif lines.looking and chance() < 0.3:
            # The first row of a series has none before it, and then the least moment is the other one.
            found = f"last({table.name} of {sym} {pick(['through', 'before', 'known by'])} {pick([f'prior({time}) + {pick(SHORT)}', f'least(prior({time}), {time} + {pick(SHORT)})'])})"
        elif table.keys == ["id"] and chance() < 0.3:
            found = f"{table.name}[{random.randrange(8)}]{pick(['', f' known by {time}'])}"
        text.append(f"  let found_{number} = {found}")
        column = f"found_{number}.{pick(sorted(table.columns))}"
        text.append(f"  where {column} is {pick(['present', 'missing'])}" if chance() < 0.15 and not lines.looking else f"  v{number} = {column}")
        lines.scope[f"found_{number}.{table.time}"] = "instant?"
    if chance() < 0.5:
        # Many rows: a series, or those for which something is true. That can read a column with a mark, or a row that comes later.
        table, found = lines.lookup()
        rows = found.removeprefix("last(").removesuffix(")")
        if chance() < 0.6:
            name, key, cut = re.fullmatch(r"(\w+) of (\S+)(.*)", rows).groups()
            if chance() < 0.4:
                late, row = lines.lookup(early=False)
                text.append(f"  let too_late = {row}")
                too_late.append(f"too_late.{late.time}")
            conditions = [f"o.{table.series[0]} == {key}", f"o.{table.time} != {time}", *(f"o.{table.time} < {moment}" for moment in too_late)]
            if table.name == "marked":
                conditions.append("o.later is present")
            rows = f"{name} as o{cut} where {pick([' and ', ' or ']).join(random.sample(conditions, pick([1, 2])))}"
        else:
            name, key, cut = re.fullmatch(r"(\w+) of (\S+)(.*)", rows).groups()
            rows = f"{name} of {key}{with_the_valid_row(random, cut)}"
        text.append(f"  let many = {rows}")
        column, by = pick(sorted(table.columns)), pick(sorted(table.columns))
        chosen = f"{pick(['arg_min', 'arg_max'])}(many.{column}, many.{by})"
        text.append(f"  m = {pick(['count(many)', 'exists(many)', f'last(many.{column})', f'max(many.{column})', f'count(many.{column} where many.{table.time} < {time})', chosen, chosen])}")
    if chance() < 0.25:
        # A list without a time is known from the beginning. What decides which of its rows count can still come later.
        late, row = lines.lookup(early=chance() < 0.5)
        text.append(f"  let limit = {row}")
        moment = pick([time, f"limit.{late.time}", "later" if source.name == "marked" else time])
        text.append(f"  let some = fixed as f where f.since {pick('<>')} {moment}")
        text.append(f"  listed = {pick(['count(some)', 'exists(some)', 'max(some.n)'])}")
    lines.looking = True
    for number in range(pick([0, 1, 1])):
        if value := lines.along(pick(["int", "float", "text"]), 1, early=chance() < 0.4):
            text.append(f"  a{number} = {value[0]}")
    marked = chance() < 0.5
    if marked:
        table, found = lines.lookup(early=False)
        # The next row always comes later. So some marks hide a difference in each run, and a checker that forgets one is noticed.
        text.append(f"  hindsight later_on = {pick([f'{found}.{pick(sorted(table.columns))}', f'next({time})', f'next({pick(sorted(source.columns))})'])}")
    # What decides which rows there are, and in which order.
    late = lines.along(pick(["int", "float", "text"]), 1, early=False) if chance() < 0.25 else None
    if late and (has := chance() < 0.5):
        text.append(f"  having ({late[0]}) is {pick(['present', 'missing'])}")
    first = chance() < 0.25
    if late and not has:
        text.append(f"  sort by {late[0]}")
    elif first:
        text.append(f"  sort by {pick([time, time, sym])} down")
    if first:
        each = [time, "later_on"] if marked and chance() < 0.6 else random.sample([sym, time], pick([0, 1, 1, 2]))
        text.append(f"  first {pick(['1 row', '2 rows'])}{' for each ' * bool(each)}{', '.join(each)}")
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
            elif keys and random.random() < 0.15 and (made := lines.supposed("int")):
                own["which"] = "int"
                written.append(f"which = {made[0]}")
                where = f" where {made[1]} is present" if random.random() < 0.5 else where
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


LENGTH = re.compile(r"(?:(?<= [+-] )|(?<=last )|(?<=up to )|(?<=^  first ))(\d+(?:\.\d+)?) (ms|s|min|h|rows?)\b")


def with_long_lengths(random, program):
    """The same with some lengths of time near the limit, so that their sums do not fit. The delays stay, as all programs of a file have the same inputs."""
    return "\n".join(line if line.startswith("  known") else re.sub(r"\b\d+(\.\d+)? (ms|s|min|h)\b", lambda match: random.choice(LONG) if random.random() < 0.5 else match[0], line)
                     for line in program.split("\n"))


def with_parameters(random, program):
    """The same program with parameters in the place of some lengths of time and sizes of windows. Each has the value that stood there, so the checker
    has to judge it in the same way."""
    given = []

    def one(match):
        if random.random() < 0.5:
            return match[0]
        number, unit = match.groups()
        name = f"given_{len(given) + 1}"
        if unit.startswith("row"):
            given.append(f"parameter {name} : int = {number}")
            return f"{name} {unit}"
        if match.string[:match.start()].endswith("last ") or "." in number or random.random() < 0.5:
            given.append(f"parameter {name} : duration = {number} {unit}")
            return name
        given.append(f"parameter {name} : int = {number}")
        return f"{name} * 1 {unit}"

    lines = [line if line.startswith("  known") else LENGTH.sub(one, line) for line in program.split("\n")]
    return "\n".join([*given, *([""] if given else []), *lines])


# What can stand in a function: the value of a column, the delay of an input, and the key of a group that is made from a time. The table gets its time
# from the last two. Then the names in it that the function can get as values. A value that looks into a table or along rows stays.
CALCULATED = re.compile(r"^(?P<column>  (?:hindsight )?\w+ = |  known )(?P<value>.+)$|(?P<key>(?: by |, )\w+ = )(?P<of_time>(?:floor|date)\((?:[^()]|\([^()]*\))*\))(?=,| where |$)")
NAME = re.compile(r'"(?:[^"\\]|\\.)*"|\d[\w.]*(?: (?:ns|us|ms|s|min|h|days?|weeks?|months?|quarters?|years?)\b)?|(?<![\w.])[A-Za-z_]\w*(?:\.\w+)?(?![\w(\[])')
NO_NAMES = {"and", "or", "not", "if", "else", "otherwise", "is", "in", "like", "same", "true", "false", "missing", "present", "distinct"}
NO_VALUE = re.compile(r"\b(of|as|from|after|before|through|where|within|known|this|rows?|down|at)\b|\[")


def with_functions(random, program, share=0.3):
    """The same program with some calculations in functions. Whatever is a name there is a parameter, or stays if it is a value of the whole program."""
    lines, functions = [], 0
    of_program = set(re.findall(r"^(?:let|parameter) (\w+)", program, re.MULTILINE))
    above = 0  # Where the declaration that is being read begins.

    def in_function(found):
        nonlocal functions, above
        before, value = (found["column"], found["value"]) if found["column"] else (found["key"], found["of_time"])
        if NO_VALUE.search(re.sub(r'"[^"]*"', "", value)) or random.random() > share:
            return found[0]
        given = {}

        def one(match):
            name = match[0]
            if not (name[0].isalpha() or name[0] == "_") or name in NO_NAMES or name in of_program and random.random() < 0.7:
                return name
            row, dot, column = name.partition(".")
            if dot and random.random() < 0.4:  # The row itself.
                return f"{given.setdefault(row, f'its_{len(given)}')}.{column}"
            return given.setdefault(name, f"its_{len(given)}")

        body = NAME.sub(one, value)
        if not given:
            return found[0]
        functions += 1
        name, parameters = f"part_{functions}", ", ".join(given.values())
        made = [f"function {name}({parameters}) = {body}"]
        if random.random() < 0.3:  # One that uses the other.
            made.append(f"function outer_{functions}({parameters}) = {name}({parameters})")
            name = f"outer_{functions}"
        lines[above:above] = made
        above += len(made)
        return f"{before}{name}({', '.join(given)})"

    for line in program.split("\n"):
        if line and not line.startswith(" "):
            above = len(lines)
        lines.append(CALCULATED.sub(in_function, line))
    return "\n".join(lines)


# The functions of many rows, and those that look along them.
OF_MANY = re.compile(r"\b(count|any|every|sum|mean|min|max|median|quantile|std|corr|first|last|arg_min|arg_max)\(")
INSIDE = r"(?:[^()\[\]]|\((?:[^()\[\]]|\([^()\[\]]*\))*\))*"
LOOKED_UP = re.compile(rf"\blast\((?P<by_time>\w+) of (?P<series>{INSIDE})\)\.\w+|\b(?P<by_key>\w+)\[(?P<keys>{INSIDE})\]\.\w+")
ALONG = re.compile(r"\b(prior|next|exists)\(|\b(of|as|from|after|before|through|within|known|this|rows?|at)\b|\[")


def without_calls(value):
    """What stands outside of the functions of many rows."""
    while found := OF_MANY.search(value):
        end = next(at for at in range(found.end(), len(value) + 1) if value[found.end() - 1:at].count("(") == value[found.end() - 1:at].count(")"))
        value = f"{value[:found.start()]}0{value[end:]}"
    return value


def without_lookups(value, tables):
    """The same with what a row of one of these tables above is found by in the place of its column."""
    def read(found):
        if (found["by_time"] or found["by_key"]) not in tables:
            return found[0]
        return f"({re.sub(r'\b(through|before|from|after|at|known by)\b', ',', found['series'] or found['keys'])})"

    return LOOKED_UP.sub(read, value)


def brackets(text):
    """The places of all pairs of brackets around a value that are not those of a function or of a list."""
    pairs, opened = [], []
    for found in re.finditer(r'"[^"\n]*"|[()\n]', text):
        if found[0] == "(":
            opened.append(found.start())
        elif found[0] == ")" and opened:
            pairs.append((opened.pop(), found.start()))
        elif found[0] == "\n":
            opened = []
    return [(a, b) for a, b in pairs if not re.search(r"\w *$", text[:a]) or re.search(r"\b(if|else|and|or|not|otherwise|where) *$", text[:a])]


def with_its_condition(value):
    """`sum(a where b)` as the measure `sum(a)` and the condition of its use, `(where b)`. Nothing if the value is not one function of many rows with a condition."""
    found = OF_MANY.match(value)
    if not found or without_calls(value) != "0":
        return None
    where = next((at for at in range(found.end(), len(value)) if value[at:].startswith("where ") and value[found.end():at].count("(") == value[found.end():at].count(")")), None)
    return where and (f"{value[:where].rstrip()})", f"(where {value[where + len('where '):]}")


def with_definitions(random, program, share=0.4):
    """The same program with some calculations in a `define` or `measure` of the table that they read. It has to be one that reads only columns of that table,
    because a definition means those, whatever has their names where it is used."""
    blocks = [block.split("\n") for block in re.split(r"\n\n+", program.strip("\n"))]
    of_program = set(re.findall(r"^(?:let|parameter) (\w+)", program, re.MULTILINE))
    columns, given, made, above = {}, {}, 0, {}  # For each table above those columns that its text names, its definitions, and the tables above it.

    def names(value):
        return [name for name in re.findall(NAME, re.sub(r'"[^"]*"', "", value)) if (name[0].isalpha() or name[0] == "_") and name not in {*NO_NAMES, "where"}]

    for block in blocks:
        head = re.match(r"(?:hindsight )?(input|table) (\w+)(?:: (each row|each group|one group) of (\w+))?", block[0])
        if not head:
            continue
        kind, name, form, source = head.groups()
        above[name] = set(above)
        if kind == "input":
            columns[name] = {found[1] for line in block[1:] if (found := re.match(r"  (?:(?:key|series|time) )?(\w+) *:", line))}
            continue
        known, own = columns.get(source, set()), set()
        keys = re.search(r" by (.*?)(?: where .*)?$", block[0]) if form == "each group" else None
        own |= {re.match(r"(?:time )?(\w+)", key)[1] for key in keys[1].split(", ")} if keys and "(" not in keys[1] else set()
        for at, line in enumerate(block[1:], 1):
            found = re.match(r"(  (?:hindsight |let )?)(\w+)( = )(.+)$", line)
            if not found:
                continue
            value = found[4]
            known_here = without_lookups(value, above.get(source, set()))
            read = [word.removeprefix(source + ".") for word in names(known_here)]
            simple = not ALONG.search(re.sub(r'"[^"]*"', "", known_here)) and all(word in known and word not in own and word not in of_program for word in read)
            many = bool(OF_MANY.search(known_here))
            parted = with_its_condition(value) if form != "each row" else None  # Few values have one that fits here, so those are taken more often.
            fits = many and not names(without_calls(known_here)) if form != "each row" else not many and " where " not in known_here
            if simple and read and fits and random.random() < (0.9 if parted else share):
                parted = parted if random.random() < 0.7 else None
                made += 1
                before = source + "." if random.random() < 0.2 else ""
                condition = ""
                if parted:
                    value, condition = parted
                named = f"defined_{made}"
                while not many and random.random() < 0.6:  # A part of it is a definition of its own, best one beside an `otherwise`.
                    parts = [(a, b + 1, value[a + 1:b]) for a, b in brackets(value)]
                    beside = [(a, b, part) for a, b, part in parts if value[:a].endswith(" otherwise ") or value[b:].startswith(" otherwise ")]
                    beside += [(*found.span(), found[0]) for found in re.finditer(r"(?<![\w.])[A-Za-z_][\w.]*(?= otherwise )", value) if found[0].removeprefix(source + ".") in known]
                    if not (parts := beside or parts):
                        break
                    a, b, part = random.choice(parts)
                    made += 1
                    given.setdefault(source, []).append(f"  define defined_{made} = {part}")
                    value = f"{value[:a]}defined_{made}{value[b:]}"
                given.setdefault(source, []).append(f"  {'measure' if many else 'define'} {named} = {value}")
                block[at] = f"{found[1]}{found[2]}{found[3]}{before}{named}{condition}"
            own.add(found[2])
        only = [set(re.findall(r"\w+", line[len("  keep only "):])) for line in block if line.startswith("  keep only ")]
        columns[name] = {found[1] for line in block[1:] if (found := re.match(r"  (?:hindsight )?(\w+) = ", line))} | (own if keys else set())
        columns[name] = columns[name] & only[0] if only else columns[name]
    return "\n\n".join("\n".join([*block, *given.get((re.match(r"(?:hindsight )?(?:input|table) (\w+)", block[0]) or ["", ""])[1], [])]) for block in blocks)


def without_brackets(random, program):
    """The same program without one pair of brackets that no word stands before. It can mean something else then, or lack a pair that it needs."""
    pairs = brackets(program)
    if not pairs:
        return program
    beside = [(a, b) for a, b in pairs if program[:a].endswith(" otherwise ") or program[b + 1:].startswith(" otherwise ") or " otherwise " in program[a:b]]
    a, b = random.choice(beside if beside and random.random() < 0.7 else pairs)  # There a missing pair matters most.
    return program[:a] + program[a + 1:b] + program[b + 1:]


def with_other_letters(random, program):
    """The same program with the names of some time zones in other letters. Their case does not matter."""
    return re.sub(r'"[A-Z]\w+/\w+"', lambda zone: random.choice([zone[0], zone[0].lower(), zone[0].upper()]), program)


SHOWN = 10  # So many failures of a file the test program shows.


def as_tests(head, programs):
    """A file in which each program has to fail with a message that there is not. So the test program says of each what happened."""
    return "\n".join([*head, *(f"program error Invalid\n{program}\n----\nno message says this\n" for program in programs)])


def faults(sqltest, path, programs, head):
    """The programs at which the process ends, or at which something goes wrong that is not a mistake in the program or its data, with what the test program says.

    This does not look for signs of a fault, because then it misses those that nobody has thought of. Each program has to be accounted for: it is refused with
    a message about one of its lines, it has an answer, or it fails with such a message."""
    path.write_text(as_tests(head, programs), encoding="utf-8")
    ran = subprocess.run([sqltest, "--list", path], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        tests = [test for test in map(json.loads, ran.stdout.splitlines()) if "program" in test]
    except ValueError:
        tests = []
    accepted = [program for program, test in zip(programs, tests) if "core" in test]
    fine = ran.returncode == 0 and len(tests) == len(programs) and all("core" in test or test["refused"].startswith("Sancho error at line ") for test in tests)
    if fine and accepted:
        with tempfile.TemporaryDirectory(dir=path.parent) as folder:
            for at in range(0, len(accepted), SHOWN):
                (Path(folder) / f"{at}.test").write_text(as_tests(head, accepted[at:at + SHOWN]), encoding="utf-8")
            ran = subprocess.run([sqltest, "-j", "2", folder], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        fine = ran.returncode == 1 and ran.stdout.count(b"  this has to fail, and it did not\n") + ran.stdout.count(b"\n    Invalid: Sancho error at line ") == len(accepted)
    if fine:
        return {}
    half = len(programs) // 2
    # What happens only now and then may not happen again in either half. Then it is one of all these.
    found = {**faults(sqltest, path, programs[:half], head), **faults(sqltest, path, programs[half:], head)} if half else {}
    return found or dict.fromkeys(programs, f"the process ends, or the engine is at fault (exit code {ran.returncode}):\n{ran.stdout[-1500:].decode(errors='replace')}")


def cores(sqltest, path):
    """What the checker says of each program of a file, or nothing where it refuses one."""
    listed = subprocess.run([sqltest, "--list", path], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8")
    return [test.get("core") for test in map(json.loads, listed.stdout.splitlines()) if "program" in test]


ITSELF = re.compile(r"line (\d+), column (\d+): " + random_names.WITH_ITSELF)
SIGN = re.compile(r"(?P<sign>same as|[<>=!]=?|from|after|before|through|in) ")
BEHIND_A_SIDE = re.compile(r",| (?:and|or|if|else|otherwise|where|from|after|before|through|known|for|is|down)\b")
SECOND_BOUND = re.compile(r" (?:before|through) ")


def end_of_side(line, at):
    """Where the value ends that begins there."""
    depth = 0
    while at < len(line) and (depth or line[at] not in ")]" and not BEHIND_A_SIDE.match(line, at)):
        if line[at] == '"':
            at = line.index('"', at + 1)
        depth += (line[at] in "([") - (line[at] in ")]")
        at += 1
    return at


def other_side(line, begin):
    """The line with the right side of the comparison whose sign stands there written in another way, which has the same value."""
    sign = SIGN.match(line, begin)
    at = sign.end() + (sign["sign"] == "in")
    sides = [(at, end_of_side(line, at))]
    if sign["sign"] == "in":
        while line[sides[-1][1]] == ",":
            sides.append((sides[-1][1] + 2, end_of_side(line, sides[-1][1] + 2)))
    elif second := SECOND_BOUND.match(line, sides[0][1]):
        sides.append((second.end(), end_of_side(line, second.end())))
    for begins, ends in reversed(sides):
        if (value := line[begins:ends]) != "missing":
            line = f"{line[:begins]}({value} if true else {value}){line[ends:]}"
    return line


def with_two_values(sqltest, path, programs, head):
    """The same programs, but none compares a value with itself, which is refused. `x == x` stands in many of them, since it is true unless `x` is missing."""
    programs = list(programs)
    for _ in range(12):
        path.write_text(as_tests(head, programs), encoding="utf-8")
        listed = subprocess.run([sqltest, "--list", path], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8")
        wrong = False
        for at, test in enumerate(test for test in map(json.loads, listed.stdout.splitlines()) if "program" in test):
            if found := ITSELF.search(test.get("refused", "")):
                lines = programs[at].split("\n")
                lines[int(found[1]) - 1] = other_side(lines[int(found[1]) - 1], int(found[2]) - 1)
                programs[at], wrong = "\n".join(lines), True
        if not wrong:
            break
    return programs


def the_same(sqltest, path, pairs, head):
    """The programs that mean something else than the same without functions and definitions, with what the checker says of both."""
    path.write_text(as_tests(head, [program for pair in pairs for program in pair]), encoding="utf-8")
    listed = subprocess.run([sqltest, "--list", path], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8")
    tests, found = [test for test in map(json.loads, listed.stdout.splitlines()) if "program" in test], {}
    for (program, _), a, b in zip(pairs, tests[::2], tests[1::2], strict=True):
        # A definition is checked where it stands. So it does not know what the table around its use has asked, and it can have an `otherwise` that is of no use there.
        settled = "can be missing, and then neither side is right" in a.get("refused", "") or "this is never missing, so `otherwise`" in b.get("refused", "")
        # A function can get the same value twice. Whoever writes its body out compares that value with itself.
        settled = settled or any(random_names.WITH_ITSELF in one.get("refused", "") for one in (a, b))
        if a.get("core") != b.get("core") and not settled:
            found[program] = f"another program than without functions and definitions:\n  {a.get('refused', a.get('core'))}\n  {b.get('refused', b.get('core'))}"
    return found


def in_files(sqltest, path, random, programs, counts):
    """The programs that mean something else when they are cut into files, with what the checker says of both. A message has to name the same place."""
    cuts = [(program, made) for program in programs if (made := random_files.cut(random, program))]
    if not cuts:
        return {}
    text = [MARK, ""]
    for _, made in cuts:
        for name, content in made.files.items():
            text += [f"file {name}", content, "----", ""]
        text += ["program", made.program, "----", "x", "", "program", made.whole, "----", "x", ""]
    path.write_text("\n".join(text), encoding="utf-8")
    listed = subprocess.run([sqltest, "--list", path], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8")
    tests, found = [test for test in map(json.loads, listed.stdout.splitlines()) if "program" in test], {}
    for (_, made), a, b in zip(cuts, tests[::2], tests[1::2], strict=True):
        counts["cut into files"] += 1
        counts["cut into files, and refused"] += "refused" in b
        counts["cut into files, and with names that meet"] += bool(made.renamed)
        first, second = random_files.of_both(made, a, b)
        if first != second:
            shown = "".join(f"--- {name}\n{content}\n" for name, content in made.files.items())
            found[f"{shown}--- the program\n{made.program}"] = f"another program than without files, where these have other names: {made.renamed}\n  {first}\n  {second}"
    return found


def not_refused(sqltest, path, programs, head):
    """Those of the programs that are not refused with the words beside them, with what the checker says."""
    path.write_text(as_tests(head, [program for program, _ in programs]), encoding="utf-8")
    listed = subprocess.run([sqltest, "--list", path], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8")
    tests = [test for test in map(json.loads, listed.stdout.splitlines()) if "program" in test]
    return {program: f"this has to be refused with '{words}':\n  {test.get('refused', 'accepted')}" for (program, words), test in zip(programs, tests, strict=True) if words not in test.get("refused", "")}


def names_that_meet(sqltest, path, random, count):
    """The programs of random_names.py in which a name means something else than whoever reads them thinks, with what the checker says."""
    programs = [made for _ in range(count) if (made := random_names.a_program(random))]
    text = [MARK, ""]
    for first, second, _ in programs:
        text += [f"file {random_names.LIBRARY}", first.library, "----", ""] if first.library else []
        text += ["program", *first.splitlines(), "----", "x", "", "program", second, "----", "x", ""]
    path.write_text("\n".join(text), encoding="utf-8")
    listed = subprocess.run([sqltest, "--list", path], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8")
    tests = [test for test in map(json.loads, listed.stdout.splitlines()) if "program" in test]
    found = {str(first): random_names.difference(a, b, words) for (first, _, words), a, b in zip(programs, tests[::2], tests[1::2], strict=True)}
    refused = sum("refused" in test and random_names.WITH_ITSELF not in test["refused"] for test in tests[1::2])
    if refused > count / 10:
        found["any program"] = f"{refused} of {count} programs are refused although their names cannot meet, so this tests little"
    return {program: difference for program, difference in found.items() if difference}


def names_of_rows(sqltest, path, random, count):
    """The programs of random_rows.py about which the checker says something else than the rule there, with what it says."""
    pairs = [made for _ in range(count) if (made := random_rows.a_pair(random))]
    path.write_text(as_tests([], [text for right, lost, _ in pairs for text in (right, lost)]), encoding="utf-8")
    listed = subprocess.run([sqltest, "--list", path], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8")
    tests = [test for test in map(json.loads, listed.stdout.splitlines()) if "program" in test]
    asked = [(text, wrong) for right, lost, wrong in pairs for text, wrong in ((right, False), (lost, wrong))]
    found = {text: random_rows.difference(test, wrong) for (text, wrong), test in zip(asked, tests, strict=True)}
    accepted = sum("core" in test for test in tests[::2])
    if accepted < len(pairs) / 2 or sum(wrong for *_, wrong in pairs) < len(pairs) / 5:
        found["any program"] = f"{accepted} of {len(pairs)} right programs are accepted, and few others are wrong, so this tests little"
    return {program: difference for program, difference in found.items() if difference}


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


def adds_floats(core):
    """Whether something in a program adds up floats. The last digit of that depends on the order in which the threads come."""
    if isinstance(core, list):
        return any(map(adds_floats, core))
    return isinstance(core, dict) and (core.get("op") in ("sum", "mean", "std", "corr") and core["parts"][0]["type"] == "float" or any(map(adds_floats, core.values())))


def write_errors(sqltest, file, count, counts):
    """Programs about numbers that do not fit. Each has its answer in the file, or has to end with an error, as the interpreter says. Returns how many end the process."""
    inputs, programs = error_programs(file.random, 3 * count)
    for table in inputs:
        file.statement(f"CREATE {table.create}")
        file.insert(table.name, zip(*table.values.values(), strict=True))
    texts = [text for text, _ in programs]
    wrong = faults(sqltest, file.path, texts, file.parts)
    for program, difference in wrong.items():
        print(f"{file.path}: {difference}\n\n{program}\n", file=sys.stderr, flush=True)
    file.path.write_text(as_tests(file.parts, [text if text not in wrong else "It is at fault." for text in texts]), encoding="utf-8")
    data = {table.name: file.duckdb.table(table.name).to_arrow_table() for table in inputs}
    for (text, settled), core in zip(programs, cores(sqltest, file.path), strict=True):
        if not core:
            continue
        try:
            write_answers(file, [text], [answer(core, data)])
            counts["with an error that nobody asks for, or none"] += 1
        except ProgramFails:
            # Where it is open, the interpreter goes on, so this is an error that counts.
            if settled:
                file.parts.append(f"program error Invalid\n{text}\n----\nSancho error at line\n")
                counts["with an error that somebody asks for"] += 1
        except Unsettled:
            counts["of which it is open"] += 1
    file.path.write_text("\n".join(file.parts), encoding="utf-8")
    return len(wrong)


def write_answers(file, programs, answers):
    for program, result in zip(programs, answers, strict=True):
        if result is None:
            continue
        names, rows = rows_of(result)
        header = [f"{name} {kind}{'?' * field.nullable}" for (name, kind), field in zip(names, result.schema)]
        file.parts.append("\n".join(["program", program, "----", "  ".join(header), *map("  ".join, rows)]) + "\n")


def write_file(sqltest, path, seed, count, counts):
    file = File(path.stem, seed, duckdb, path)
    if path.stem.startswith("errors"):
        return write_errors(sqltest, file, count, counts)
    random = file.random
    inputs, lines, pairs, wrong = [], [], [], {}

    def report(found):  # At once, so that nothing which happens later can lose it.
        for program, difference in found.items():
            print(f"{path}: {difference}\n\n{program}\n", file=sys.stderr, flush=True)
        wrong.update(found)

    late, days, anywhere, chains, places, definitions, made, valid, steady = (path.stem.startswith(name) for name in ("early_or_late", "days", "anywhere", "chains", "places", "definitions", "tables", "valid", "steady"))
    many = 21 * count if anywhere or places or valid else 3 * count if late else count  # Most of those with early and late values are refused.
    if days or places or valid or steady:
        if days:
            place, inputs, programs = random_days.day_programs(random, many)
        else:
            inputs, programs = (every_place.place_programs if places else valid_programs if valid else steady_programs)(random, many)
        for table in inputs:
            file.statement(f"CREATE {table.create}")
            file.insert(table.name, zip(*table.values.values()))
    else:
        for name in random.sample(["trades", "quotes", "t_3"], random.choice([1, 2, 3])):
            table, text = make_input(file, name, timed=late or anywhere or definitions or made)
            inputs.append(table)
            lines += [*text, ""]
        if late:
            file.statement("CREATE TABLE fixed AS SELECT * FROM (VALUES (1, TIMESTAMPTZ '2026-01-05 14:30:02+00'), (2, TIMESTAMPTZ '2026-01-05 14:30:05.5+00'), (3, NULL), "
                           "(4, TIMESTAMPTZ '2026-01-05 14:30:09+00')) AS t(n, since)")
            lines += ["input fixed", "  n : int", "  since : instant?", ""]
        if definitions or made:  # Whether both texts of a pair mean the same is known soon, so that is asked of many more.
            pairs = [(random_tables if made else random_definitions).a_pair(random, inputs, lines) for _ in range(20 * count)]
            if made:
                report(names_that_meet(sqltest, path, random, 50 * count))
                counts["programs of names that meet"] += 50 * count
                report(names_of_rows(sqltest, path, random, 50 * count))
                counts["programs that lose the name of the rows"] += 50 * count
                report(not_refused(sqltest, path, [random_tables.has_to_be_refused(random, inputs, lines) for _ in range(5 * count)], file.parts))
            report(the_same(sqltest, path, pairs, file.parts))
            counts["pairs with names that meet"] += len(pairs)
            programs = [program for program, _ in pairs if program not in wrong][:count]
            count = len(programs)
        else:
            make = make_early_or_late if late else random_anywhere.a_program if anywhere else random_chains.a_program if chains else make_program
            programs = [make(random, inputs, lines) for _ in range(many)]
        programs = with_two_values(sqltest, path, programs, file.parts)
    if many > count:  # Whether the process ends is known soon, so that is asked of many more. Those that have an answer go on.
        report(faults(sqltest, path, programs, file.parts))
        programs = [program for program in programs if program not in wrong]
        path.write_text(as_tests(file.parts, programs), encoding="utf-8")
        programs = [*(program for program, core in zip(programs, cores(sqltest, path), strict=True) if core), *programs][:count]
        count = len(programs)
    changes = 0 if made else 1  # Those below do not know tables with parameters.
    programs = [with_long_lengths(random, program) if random.random() < 0.08 * changes else program for program in programs]
    programs = [with_parameters(random, program) if random.random() < 0.25 * changes else program for program in programs]
    programs = [with_other_letters(random, program) if random.random() < 0.1 * changes else program for program in programs]
    programs = [without_brackets(random, program) if random.random() < 0.15 * changes else program for program in programs]
    plain = programs
    programs = [with_definitions(random, program) if random.random() < 0.3 * changes else program for program in programs]
    programs = [with_functions(random, program) if random.random() < 0.3 * changes else program for program in programs]
    changed = [pair for pair in zip(programs, plain, strict=True) if pair[0] != pair[1]]
    report(the_same(sqltest, path, changed, file.parts))
    counts["with and without definitions"] += len(changed)
    report(in_files(sqltest, path, random, [*programs, *(program for pair in pairs for program in pair)], counts))
    # `keep only` at the end chooses columns, and changes nothing else. The checker makes a table of its own for it, so the programs without it stand here, too.
    whole = {number: programs[number].rpartition("\n")[0] for number in range(count) if programs[number].rpartition("\n")[2].startswith("  keep only ")}
    programs += whole.values()
    report(faults(sqltest, path, programs, file.parts))
    path.write_text(as_tests(file.parts, [program if program not in wrong else "It is at fault." for program in programs]), encoding="utf-8")
    listed = cores(sqltest, path)
    for program, core in zip(programs, listed, strict=True):
        try:
            if core:
                roles.compare(program, core)
        except Exception as error:  # Also if it cannot read a program that the checker accepts.
            report({program: f"{type(error).__name__}: {error}"})

    def answers(asked=lambda core: core):
        found = []
        for program, core in zip(programs, listed, strict=True):
            try:
                # The other kinds only add floats of which every order gives the same.
                found.append(an_answer(file, core) if asked(core) and not ((definitions or made) and adds_floats(core)) else None)
            except NeverMissing as error:
                report({program: str(error)})
                found.append(None)
        return found

    before = answers()
    write_answers(file, programs, before)
    counts["answers"] += (answered := sum(result is not None for result in before[:count]))
    counts["ordinary"] += answered if path.stem.startswith("programs") else 0
    for chosen, all_columns in zip(whole, range(count, len(programs)), strict=True):
        a, b = before[chosen], before[all_columns]
        counts["with and without `keep only`"] += a is not None and b is not None
        if listed[chosen] and (not listed[all_columns] or a is not None and b is not None and any(str(later_data.listed(a[name])) != str(later_data.listed(b[name])) for name in a.column_names)):
            report({programs[chosen]: f"other rows than without the last line:\n  {a}\n  {b}"})

    # The same programs again, after all data have changed that become known after some moment. The engine sees the last of the changes.
    delays = {table["name"]: table.get("delay", 0) for core in listed if core for table in core if table["kind"] == "input"}
    for more in reversed(range(8 if late or days else 1)):
        moment = place.moment() if days else later_data.a_moment(random)
        execute = file.duckdb.execute if more else file.statement
        for table in inputs:
            if table.time:
                rows = later_data.changed(random, table, delays.get(table.name, 0), moment)
                execute(f"CREATE OR REPLACE {table.create}")
                if rows:
                    execute(insert(table.name, rows))
        after = answers(later_data.timed)
        for program, core, a, b in zip(programs, listed, before, after, strict=True):
            if a is not None and b is not None and (difference := later_data.compare(core, a, b, moment, counts)):
                report({program: difference})
    write_answers(file, programs, after)
    path.write_text("\n".join(file.parts), encoding="utf-8")
    return len(wrong)


KINDS = ["early_or_late", "programs", "days", "programs", "anywhere", "chains", "places", "definitions", "tables", "valid", "steady", "early_or_late", "errors"]  # Of the files.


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
    wrong = sum(write_file(arguments.sqltest, arguments.folder / f"{KINDS[number % len(KINDS)]}_{number}.test", arguments.seed, arguments.programs, counts) for number in range(arguments.files))
    answered, ordinary = counts.pop("answers"), counts.pop("ordinary")
    print(f"{answered} programs with an answer, of {arguments.files * arguments.programs}. With other data after a moment: {dict(counts)}")
    if wrong:
        sys.exit(f"{wrong} programs look ahead, change with `keep only`, miss a value that is never missing, have other roles than the text says, change with a function or a definition, or end the process")
    if ordinary < arguments.files // len(KINDS) * KINDS.count("programs") * arguments.programs / 2:  # In the other files many are refused on purpose.
        sys.exit("most programs are refused, so this tests little")


if __name__ == "__main__":
    main()
