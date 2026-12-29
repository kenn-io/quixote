#!/usr/bin/env python3
"""Writes random programs in Sancho as tests for `sqltest`, with the answers of the slow interpreter in this folder.

    uv run --no-sync python tests/sancho_slow/random_programs.py --seed 7 build/dev/sqltest build/generated-sancho
    build/dev/sqltest build/generated-sancho
    build/dev/sqltest --stress build/generated-sancho

The tables come from DuckDB, and what a program means comes from the checker in C++, through `sqltest --list`. So a wrong answer is
a fault of the planner, the engine or the interpreter. The same seed gives the same files.
"""
import argparse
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
from sancho_slow.answers import answer  # noqa: E402

ARROW = {"bool": pa.bool_(), "int": pa.int64(), "float": pa.float64(), "text": pa.string(), "instant": pa.timestamp("ns", "UTC")}
# The types of a table that fit each type of an input, with values that it can hold. There is no zero: -0.0 and 0.0 are one value,
# and which of them a `max` gives is nobody's promise.
VALUES = {
    "text": {"VARCHAR": ["A", "B", "C", "é", ""]},
    "instant": {"TIMESTAMPTZ": [f"2026-01-05 14:30:{second:02d}+00" for second in range(12)]},
    "bool": {"BOOLEAN": [True, False]},
    "int": {"BIGINT": [1, -2, 3, 2**53 + 1, -(2**63)], "SMALLINT": [1, -2, 300], "UBIGINT": [1, 2, 2**63 - 1]},
    "float": {"DOUBLE": [1.5, -3.25, 0.1, 7.0, 1e300, 1e-300, math.nan, math.inf, -math.inf], "FLOAT": [1.5, -3.25, math.nan, math.inf],
              "INTEGER": [1, -2, 2**31 - 1]},
}
NAMES = ["low", "a", "b_1", "twice", "x_y", "key", "last", "price", "size", "note", "first"]


class Table:
    """A table that the program can use: the type of each column, and what the lines below have to know."""
    def __init__(self, name, columns, optional=(), series=(), time=None, keys=()):
        self.name, self.columns, self.optional = name, columns, set(optional)
        self.series, self.time, self.keys = list(series), time, list(keys)

    def fixed(self):
        """The columns that a table made of its rows always has."""
        return dict.fromkeys([*self.keys, *self.series, *([self.time] if self.time else [])])


def make_input(file, name):
    """A table of the session, and the lines about it."""
    pick, chance = file.random.choice, file.random.random
    columns = {}
    series, time, keys = [], None, []
    if chance() < 0.85:
        columns["sym"] = "text"
        series = ["sym"] if chance() < 0.85 else []
    if chance() < 0.85:
        columns["ts"] = "instant"
        time = "ts" if chance() < 0.9 else None
    if series and chance() < 0.25:
        columns["venue"] = "text"
        series.append("venue")
    if chance() < 0.3:
        columns["id"] = "int"
        keys = ["id"]
    others = {"price": "float", "x_y": "float", "last": "float", "size": "int", "flag": "bool", "note": "text"}
    columns |= {column: others[column] for column in file.random.sample(sorted(others), pick([1, 2, 3, 4]))}
    optional = [column for column in columns if column not in (time, *keys) and chance() < 0.4]

    kinds = {column: pick(sorted(VALUES[kind])) for column, kind in columns.items()}
    count = pick([0, 1, 3, 8, 30])
    values = {}
    for column, kind in columns.items():
        few = VALUES[kind][kinds[column]]
        values[column] = [None if column in optional and chance() < 0.25 else pick(few) for _ in range(count)]
        if column in keys:
            kinds[column], values[column] = "BIGINT", file.random.sample(range(count), count)
    file.statement(f"CREATE TABLE {name} ({', '.join(f'{column} {kind}' for column, kind in kinds.items())})")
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
        lines.append(f"  {role} {column} : {kind}".replace("   ", "  ") + "?" * (column in optional))
    for role, column in below:
        lines.append(f"  {role} {column}")
        if role in roles:
            roles[role].append(column)
    return Table(name, columns, optional, roles["series"], time, roles["key"]), lines


class Lines:
    """The lines of one table. `scope` has the type of each name that they can read, and `made` of each column of the result."""
    def __init__(self, random, source, inputs):
        self.random, self.source, self.inputs = random, source, inputs
        self.scope = {**source.columns, **{f"{source.name}.{column}": kind for column, kind in source.columns.items()}}
        self.made, self.text, self.fresh = {}, [], 0

    def names(self, *kinds):
        return [name for name, kind in self.scope.items() if kind in kinds]

    def number(self, depth=0):
        """A value of the type float."""
        pick, chance = self.random.choice, self.random.random()
        floats, ints = self.names("float"), self.names("int")
        if depth > 2 or chance < 0.4:
            return pick([*floats, *floats, *(f"float({name})" for name in ints), "2.5e0", "float(3)"])
        if chance < 0.5:
            return f"-({self.number(depth + 1)})"
        # Beside a float, a whole number and a decimal are floats.
        sides = [self.number(depth + 1), pick([self.number(depth + 1), "0.5", "3", "1_000.25", *ints])]
        self.random.shuffle(sides)
        text = f" {pick('+-*')} ".join(sides)
        return f"({text})" if depth else text

    def any(self):
        """A value and its type."""
        if self.random.random() < 0.5 and self.scope:
            name = self.random.choice(sorted(self.scope))
            return name, self.scope[name]
        return self.number(), "float"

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
        keys = [name for name in self.names("text") if name in self.source.columns and name not in self.source.optional]
        if not self.source.time or not there or not keys:
            return None
        table = self.random.choice(there)
        series = [self.random.choice(keys) for _ in table.series]
        of = series[0] if len(series) == 1 else f"({', '.join(series)})"
        return table, f"last({table.name} of {of} {self.random.choice(['through', 'before'])} {self.source.time})"

    def equation(self, name, value, kind):
        self.text.append(f"  {name} = {value}")
        self.made[name] = self.scope[name] = kind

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
                    self.equation(self.name(), f"{text}.{column}", table.columns[column])
                    continue
                self.fresh += 1
                row = f"row_{self.fresh}"
                self.text.append(f"  let {row} = {text}")
                self.scope |= {f"{row}.{column}": kind for column, kind in table.columns.items()}
            elif chance < 0.4:
                self.fresh += 1
                self.text.append(f"  let v{self.fresh} = {(value := self.any())[0]}")
                self.scope[f"v{self.fresh}"] = value[1]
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
            value, kind = self.random.choice([("count()", "int"), (f"count({argument})", "int"), (f"min({argument})", kind), (f"max({argument})", kind)])
            self.scope = own = {name: kind for name, kind in self.made.items() if name in own or name not in self.source.columns}
            if self.random.random() < 0.3 and kind in ("int", "float"):
                value, kind = f"float({value}) {self.random.choice('+-*')} {self.number(2)}", "float"
            self.equation(self.name(), value, kind)


def make_program(random, inputs, input_lines):
    tables, text = list(inputs), [*input_lines]
    for number in range(random.choice([1, 1, 2, 3])):
        source, name = random.choice(tables[-2:]), f"r{number}"
        lines, chance = Lines(random, source, inputs), random.random()
        if chance < 0.6:
            header = f"each row of {source.name}"
            series, time = lines.rows()
            keys = source.keys
        else:
            instants = {column for column, kind in source.columns.items() if kind == "instant"}
            keys = [] if chance < 0.7 else random.sample(sorted(source.columns), min(len(source.columns), random.choice([1, 1, 2])))
            if len(instants.intersection(keys)) > 1:
                keys = keys[:1]
            header = f"each group of {source.name} by {', '.join(keys)}" if keys else f"one group of {source.name}"
            lines.groups(keys)
            time = next((key for key in keys if key == source.time), None)
            series = [key for key in keys if key != time] if time else []
        text += [f"table {name}: {header}", *lines.text, ""]
        # What can be missing, the checker knows better.
        tables.append(Table(name, lines.made, set(lines.made), series, time, keys))
    return "\n".join(text).rstrip()


def cores(sqltest, path):
    """What the checker says of each program of a file, or nothing where it refuses one."""
    listed = subprocess.run([sqltest, "--list", path], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8")
    return [test.get("core") for test in map(json.loads, listed.stdout.splitlines()) if "program" in test]


def write_file(sqltest, path, seed, count):
    file = File(path.stem, seed, duckdb, path)
    random = file.random
    inputs, lines = [], []
    for name in random.sample(["trades", "quotes", "t_3"], random.choice([1, 2, 3])):
        table, text = make_input(file, name)
        inputs.append(table)
        lines += [*text, ""]
    programs = [make_program(random, inputs, lines) for _ in range(count)]
    path.write_text("\n".join([*file.parts, *(f"program error Invalid\n{program}\n----\n?\n" for program in programs)]), encoding="utf-8")
    answered = 0
    for program, core in zip(programs, cores(sqltest, path), strict=True):
        if core is None:
            continue
        data = {table["name"]: file.duckdb.table(table["name"]).to_arrow_table() for table in core if table["kind"] == "input"}
        for table in core:
            if table["kind"] == "input":
                schema = pa.schema([(column["name"], ARROW[column["type"]]) for column in table["columns"]])
                data[table["name"]] = data[table["name"]].select(schema.names).cast(schema)
        result = answer(core, data)
        if any(value == 0.0 for column in result.columns if pa.types.is_floating(column.type) for value in column.to_pylist()):
            continue
        names, rows = rows_of(result)
        header = [f"{name} {kind}{'?' * field.nullable}" for (name, kind), field in zip(names, result.schema)]
        file.parts.append("\n".join(["program", program, "----", "  ".join(header), *map("  ".join, rows)]) + "\n")
        answered += 1
    path.write_text("\n".join(file.parts), encoding="utf-8")
    return answered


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
    answered = sum(write_file(arguments.sqltest, arguments.folder / f"programs_{number}.test", arguments.seed, arguments.programs) for number in range(arguments.files))
    print(f"{answered} programs with an answer, of {arguments.files * arguments.programs}")
    if answered < arguments.files * arguments.programs / 2:
        sys.exit("most programs are refused, so this tests little")


if __name__ == "__main__":
    main()
