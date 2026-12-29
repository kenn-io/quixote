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
from generate import MARK, File  # noqa: E402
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
             ("left", ["text", "int"], any), ("substring", ["text", "int", "int"], any), ("replace", ["text", "text", "text"], any), ("text", ["int"], any), ("text", ["decimal"], any), ("text", ["float"], any), ("text", ["bool"], any), ("text", ["instant"], any)],
    "instant": [("least", ["instant", "instant"], all)],
}
WRITTEN_OUT = {"divisor": ["3", "-7", "10"], "digits": ["0", "1", "2"]}
NAMES = ["low", "a", "b_1", "twice", "x_y", "key", "last", "price", "size", "note", "first"]


class Table:
    """A table that the program can use. `columns` has the type of each column, with a `?` if it can be missing."""
    def __init__(self, name, columns, series=(), time=None, keys=(), exact=()):
        self.name, self.columns = name, columns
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
    def __init__(self, random, source, inputs):
        self.random, self.source, self.inputs = random, source, inputs
        self.scope = {**source.columns, **{f"{source.name}.{column}": kind for column, kind in source.columns.items()}}
        self.made, self.text, self.fresh = {}, [], 0

    def names(self, *kinds):
        return [(name, kind) for name, kind in self.scope.items() if bare(kind) in kinds]

    def value(self, kind, depth=0):
        """A value of this type as text, which can stand beside any operator, and its type."""
        if kind in WRITTEN_OUT:
            return self.random.choice(WRITTEN_OUT[kind]), kind
        pick, chance = self.random.choice, self.random.random()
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
        if kind in ("text", "instant"):
            return self.value(kind, 3)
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
            before, self.scope[name] = self.scope[name], kind
            a = self.value(kind, depth)
            self.scope[name] = before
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
        b = self.value(kind, 2)
        if chance < 0.6:
            return f"({a[0]} same as {pick([b[0], 'missing'])})", "bool"
        if chance < 0.7:
            c = pick([self.value(kind, 2), ("missing", "?")])
            return f"({a[0]} {pick(['in', 'not in'])} ({b[0]}, {c[0]}))", "bool" + missing(a, b, c)
        if chance < 0.8:
            c = self.value(kind, 2)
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

    def lookup(self):
        """The last row of an input, or nothing."""
        there = [table for table in self.inputs if table.series and table.time]
        # Where both sides can be missing, there is no lookup yet.
        keys = [name for name, kind in self.names("text") if name in self.source.columns and kind == "text"]
        if not self.source.time or not there or not keys:
            return None
        table = self.random.choice(there)
        series = [self.random.choice(keys) for _ in table.series]
        of = series[0] if len(series) == 1 else f"({', '.join(series)})"
        return table, f"last({table.name} of {of} {self.random.choice(['through', 'before'])} {self.source.time})"

    def equation(self, name, value, kind):
        self.text.append(f"  {name} = {value}")
        self.made[name] = self.scope[name] = kind

    def where(self):
        return f"where {self.condition()[0]}"

    def rows(self):
        self.made = {column: self.source.columns[column] for column in self.source.fixed()}
        free = [column for column in self.source.columns if column not in self.made]
        self.random.shuffle(free)
        for _ in range(self.random.choice([1, 2, 3, 5])):
            chance = self.random.random()
            if chance < 0.25 and (found := self.lookup()):
                table, text = found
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
            elif chance < 0.45:
                self.text.append(f"  {self.where()}")
            elif chance < 0.55 and free and (column := free.pop()) not in self.made:
                self.text.append(f"  keep {column}")
                self.made[column] = self.source.columns[column]
            else:
                self.equation(self.name(), *self.any())
        if self.random.random() < 0.4:
            self.text.insert(self.random.randrange(len(self.text) + 1), "  keep all")
            self.made = {**self.source.columns, **self.made}
        return self.source.series, self.source.time

    def groups(self, keys):
        members = self.scope
        own = {key: self.source.columns[key] for key in keys}
        self.made = dict(own)
        for _ in range(self.random.choice([1, 2, 4])):
            self.scope = {name: kind for name, kind in members.items() if name not in self.made or name in own}
            argument, kind = self.any()
            kind = bare(kind) + "?" * (not keys or kind.endswith("?"))
            if self.source.exact and self.random.random() < 0.3:
                argument = self.random.choice(self.source.exact)
                own_kind = bare(self.source.columns[argument])
                forms = [(f"sum({self.source.name}.{argument})", own_kind), (f"mean({self.source.name}.{argument})", "float" + "?" * (not keys or self.source.columns[argument].endswith("?")))]
            else:
                forms = [("count()", "int"), (f"count({argument})", "int"), (f"min({argument})", kind), (f"max({argument})", kind)]
            value, kind = self.random.choice(forms)
            self.scope = own = {name: kind for name, kind in self.made.items() if name in own or name not in self.source.columns}
            if self.random.random() < 0.3 and bare(kind) in ("int", "decimal", "float"):
                other = self.value(bare(kind), 2)
                value, kind = f"{value} {self.random.choice('+-*')} {other[0]}", bare(kind) + missing(("", kind), other)
            self.equation(self.name(), value, kind)


def make_lookups(random, inputs, input_lines):
    """A program that shows what it finds in other tables. If it found a later row, that would change with later data. `make_program` shows
    seldom what it has found. The inputs are `timed`."""
    source = random.choice(inputs)
    lines = [f"table result: each row of {source.name}"]
    for number in range(random.choice([1, 2])):
        table, found = Lines(random, source, inputs).lookup()
        lines.append(f"  v{number} = {found}.{random.choice(sorted(table.columns))}")
    return "\n".join([*input_lines, *lines])


def make_program(random, inputs, input_lines):
    tables, text = list(inputs), [*input_lines]
    for number in range(random.choice([1, 1, 2, 3])):
        source, name = random.choice(tables[-2:]), f"r{number}"
        lines, chance = Lines(random, source, inputs), random.random()
        where = f" {lines.where()}" if random.random() < 0.2 else ""
        if chance < 0.6:
            header = f"each row of {source.name}"
            series, time = lines.rows()
            keys = source.keys
        else:
            instants = {column for column, kind in source.columns.items() if bare(kind) == "instant"}
            keys = [] if chance < 0.7 else random.sample(sorted(source.columns), min(len(source.columns), random.choice([1, 1, 2])))
            if len(instants.intersection(keys)) > 1:
                keys = keys[:1]
            header = f"each group of {source.name} by {', '.join(keys)}" if keys else f"one group of {source.name}"
            lines.groups(keys)
            time = next((key for key in keys if key == source.time), None)
            series = [key for key in keys if key != time] if time else []
        text += [f"table {name}: {header}{where}", *lines.text, ""]
        tables.append(Table(name, lines.made, series, time, keys))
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
    lookups = path.stem.startswith("lookups")
    for name in random.sample(["trades", "quotes", "t_3"], random.choice([1, 2, 3])):
        table, text = make_input(file, name, timed=lookups)
        inputs.append(table)
        lines += [*text, ""]
    programs = [(make_lookups if lookups else make_program)(random, inputs, lines) for _ in range(count)]
    path.write_text("\n".join([*file.parts, *(f"program error Invalid\n{program}\n----\n?\n" for program in programs)]), encoding="utf-8")
    listed = cores(sqltest, path)
    before = [an_answer(file, core) for core in listed]
    write_answers(file, programs, before)
    counts["answers"] += sum(result is not None for result in before)

    # The same programs again, after all data have changed that become known after some moment.
    moment = later_data.a_moment(random)
    for table in inputs:
        if table.time:
            rows = later_data.changed(random, table.values, table.new_value, table.time, 0, moment)
            file.statement(f"CREATE OR REPLACE {table.create}")
            if rows:
                file.insert(table.name, rows)
    after = [an_answer(file, core) if later_data.timed(core) else None for core in listed]
    wrong = {}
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
    wrong = sum(write_file(arguments.sqltest, arguments.folder / f"{'programs' if number % 4 else 'lookups'}_{number}.test", arguments.seed, arguments.programs, counts) for number in range(arguments.files))
    answered = counts.pop("answers")
    print(f"{answered} programs with an answer, of {arguments.files * arguments.programs}. With other data after a moment: {dict(counts)}")
    if wrong:
        sys.exit(f"{wrong} programs look ahead")
    if answered < arguments.files * arguments.programs / 2:
        sys.exit("most programs are refused, so this tests little")


if __name__ == "__main__":
    main()
