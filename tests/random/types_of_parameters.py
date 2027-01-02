#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Checks the types that the ADBC driver announces for the parameters of a statement, above all those inside of lists, structs and maps.

    uv run --no-sync python tests/random/types_of_parameters.py --seed 7 --seconds 60
    uv run --no-sync python tests/random/types_of_parameters.py --part before --before ../main/.venv/bin/python

    types   A statement is made from a type, such as a list of structs. Several values of that type meet in it: in UNION, CASE, IF, coalesce, VALUES, a
            list, a map or a comparison. Parts of them are parameters, NULL or [], and one value has everything. So the right types are known. Nothing in the
            statement says what some parts are, and these are an INTEGER. Then it runs with a NULL or a value for each parameter.
    before  Values with parameters go through casts, functions, groupings, joins, windows and INSERT. Nobody knows the right types there. But what runs in
            another version has to run in this one: --before names the Python of an environment that has it, with adbc-driver-manager, pyarrow and numpy.

A change to how the planner finds these types should run both. Each of them has found faults that the other one cannot see.
"""
from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
import datetime as dt
import json
import re
import subprocess
import sys

import pyarrow as pa
from trial import Trial, Turn

import quixote.adbc

STATEMENTS = 200  # in one turn
USES = [
    "len(?)", "(?)[1]", "(?)[1][1]", "(?).a", "(?).l", "? IS NULL", "typeof(?)", "upper(?)", "? || 'a'", "? = 1", "[?]", "array_length(?)", "flatten(?)", "map_keys(?)",
    "list_contains(?, NULL)", "list_concat(?, [NULL])", "list_concat(?, [[NULL]])", "coalesce(?, [NULL])", "coalesce(?, ['x'])", "coalesce(?, [[NULL]])",
    "coalesce(?, [{'a': NULL}])", "coalesce(?, {'a': NULL, 'l': []})", "coalesce(?, {'a': NULL, 'l': [NULL]})", "coalesce(?, MAP {'k': NULL})", "? = ['x']", "? = [['x']]",
    "? = {'a': 'x', 'l': ['y']}", "? = MAP {'k': 'x'}", "? = {'b': 'x'}", "coalesce(?, {'a': 1, 'b': NULL})", "coalesce(?, {'a': 2.5::DOUBLE, 'b': 'x'})", "CAST(? AS TEXT)",
    "CAST(? AS DATE)", "CAST(? AS TEXT[])", "CAST(? AS TEXT[][])", "CAST(? AS STRUCT(a TEXT, l TEXT[]))", "CAST(? AS MAP(TEXT, TEXT))",
]
NESTED_TABLE = "CREATE TABLE nested (v VARCHAR[], s STRUCT(a VARCHAR, l VARCHAR[]), m MAP(VARCHAR, VARCHAR))"


@dataclass
class Leaf:
    arrow: pa.DataType
    written: str
    value: object


LEAVES = {
    "INTEGER": Leaf(pa.int32(), "1::INTEGER", 5), "VARCHAR": Leaf(pa.string(), "'x'", "p"), "DATE": Leaf(pa.date32(), "DATE '2024-01-01'", dt.date(2024, 2, 3)),
    "BOOLEAN": Leaf(pa.bool_(), "true", False), "DOUBLE": Leaf(pa.float64(), "0.5::DOUBLE", 2.5),
    "unknown": Leaf(pa.int32(), "NULL", None),  # Nothing in the statement says what it is.
}


@dataclass
class Shape:
    """A type: a leaf, or a list, a struct or a map with text keys of others."""
    kind: str
    parts: list[tuple[str, Shape]]

    def arrow(self) -> pa.DataType:
        if self.kind in LEAVES:
            return LEAVES[self.kind].arrow
        inner = [(name, part.arrow()) for name, part in self.parts]
        return pa.list_(inner[0][1]) if self.kind == "list" else pa.map_(pa.string(), inner[0][1]) if self.kind == "map" else pa.struct(inner)

    def has_map(self) -> bool:
        return self.kind == "map" or any(part.has_map() for _, part in self.parts)


def make_shape(turn: Turn, depth: int) -> Shape:
    kind = turn.pick(["leaf", "list", "struct", "map"]) if depth else "leaf"
    if kind == "leaf":
        return Shape(turn.pick(list(LEAVES)), [])
    names = turn.random.sample(["a", "b", "c"], turn.random.randint(1, 3)) if kind == "struct" else [""]
    return Shape(kind, [(name, make_shape(turn, depth - 1)) for name in names])


def write(turn: Turn, shape: Shape, parameters: float, untyped: float, found: list[Shape]) -> str:
    """A value of the type. Its parts are parameters, which `found` gets, or have no type, as often as the shares say."""
    share = turn.random.random()
    if share < parameters:
        found.append(shape)
        return "?"
    if share < parameters + untyped:
        return "[]" if shape.kind == "list" and turn.chance(0.4) else "NULL"
    if shape.kind in LEAVES:
        return LEAVES[shape.kind].written
    if shape.kind == "list":
        return "[" + ", ".join(write(turn, shape.parts[0][1], parameters, untyped, found) for _ in range(turn.random.randint(1, 2))) + "]"
    if shape.kind == "map":
        return "MAP {'k': " + write(turn, shape.parts[0][1], parameters, untyped, found) + "}"
    return "{" + ", ".join(f"'{name}': {write(turn, part, parameters, untyped, found)}" for name, part in shape.parts) + "}"


def statement_of_known_types(turn: Turn) -> tuple[str, list[Shape]] | None:
    shape = make_shape(turn, turn.random.randint(1, 3))
    found: list[Shape] = []
    count = turn.random.randint(2, 4)
    whole = turn.random.randrange(count)
    values = [write(turn, shape, 0, 0, []) if i == whole else write(turn, shape, turn.pick([0, 0.3]), turn.pick([0.2, 0.5]), found) for i in range(count)]
    if not found:
        return None
    place = turn.pick(["union", "unions", "coalesce", "case", "if", "list", "values", "map", "comparison"])
    if place == "values":
        return "VALUES " + ", ".join(f"({value})" for value in values), found
    if place == "comparison" and (count > 2 or shape.kind in LEAVES or shape.has_map()):
        return None
    first, used = {
        "union": (values[0], 1), "unions": (values[0], 1), "coalesce": (f"coalesce({', '.join(values)})", count), "case": (f"CASE WHEN 1 = 9 THEN {values[0]} ELSE {values[1]} END", 2),
        "if": (f"IF(1 = 9, {values[0]}, {values[1]})", 2), "list": (f"[{', '.join(values)}]", count), "map": (f"MAP(['k'], [{values[0]}])", 1), "comparison": (f"({values[0]}) = ({values[1]})", 2)}[place]
    columns = [first, *(f"MAP {{'k': {value}}}" if place == "map" else value for value in values[used:])]
    queries = [f"SELECT {column} AS x" for column in columns]
    if turn.chance(0.4):  # Beside a parameter whose type is clear, above all the one that the planner tries first.
        clear = turn.pick(["INTEGER", "INTEGER", "DATE", "VARCHAR"])
        queries = [f"{query}, {f'CAST(? AS {clear})' if i == 0 else 'NULL'} AS y" for i, query in enumerate(queries)]
        found.insert(first.count("?"), Shape(clear, []))
    if place == "unions":
        queries[:2] = [f"({queries[0]} UNION ALL {queries[1]})"]
    statement = " UNION ALL ".join(queries)
    if turn.chance(0.1):
        statement, found = f"SELECT x, CAST(? AS BOOLEAN) AS z FROM ({statement}) o", [Shape("BOOLEAN", []), *found]
    return statement, found


def in_words(types: list[pa.DataType]) -> list[str]:
    """Without what ADBC does not promise: the names of the parts of lists and maps, and whether they can be NULL."""
    return [str(kind).replace("element:", "item:").replace(" not null", "") for kind in types]


def check_known_types(trial: Trial, turn: Turn, cursor) -> None:
    for _ in range(STATEMENTS):
        made = statement_of_known_types(turn)
        if made is None:
            continue
        statement, shapes = made
        expected = in_words([shape.arrow() for shape in shapes])
        values = [LEAVES[shape.kind].value if shape.kind in LEAVES and turn.chance(0.7) else None for shape in shapes]
        try:
            with trial.watched(statement, f"with {values}"):
                announced = in_words(cursor.adbc_prepare(statement).types)
                cursor.execute(statement, values)
                cursor.fetchall()
        except Exception as error:
            trial.report("REFUSED", statement, f"with {values}", expected, error)
            continue
        if announced == expected:
            trial.counts["right"] += 1
        else:
            trial.report("ANOTHER TYPE", statement, "the types of the parameters", expected, announced)


class Writer:
    """Values with parameters in them that go through functions. `kind` says what the leaves are: a text, a whole number or a date."""

    def __init__(self, turn: Turn, kind: str):
        self.turn, self.kind, self.pick = turn, kind, turn.pick
        self.leaves = {"text": ["'x'", "'y'"], "number": ["1", "CAST(2 AS INTEGER)"], "date": ["DATE '2024-01-01'"]}[kind]

    def a_leaf(self) -> str:
        return self.pick([*self.leaves, "NULL", "NULL", "?", "?"])

    def a_list(self, depth: int = 2) -> str:
        if not depth:
            return f"[{self.a_leaf()}]"
        one, other = self.a_list(depth - 1), self.a_list(depth - 1)
        return self.pick([
            f"[{self.a_leaf()}, {self.a_leaf()}]", "[]", "[NULL]", "?", f"coalesce(?, {one})", f"coalesce({one}, {other})", f"CASE WHEN true THEN {one} ELSE {other} END",
            f"IF(true, {one}, {other})", f"list_concat({one}, {other})", f"list_append({one}, {self.a_leaf()})", f"list_sort({one})", f"({one})[1:1]", f"map_values({self.a_map(depth - 1)})",
            f"({self.a_struct(depth - 1)}).l", f"nullif({one}, {other})", f"flatten([{one}, {other}])", f"list_distinct({one})", f"greatest({one}, {other})",
            f"list_transform({one}, e -> e)", f"list_filter({one}, e -> e IS NULL)", f"(SELECT {one})"])

    def a_struct(self, depth: int = 2) -> str:
        if not depth:
            return f"{{'a': {self.a_leaf()}, 'l': [{self.a_leaf()}]}}"
        one, other = self.a_struct(depth - 1), self.a_struct(depth - 1)
        return self.pick([f"{{'a': {self.a_leaf()}, 'l': {self.a_list(depth - 1)}}}", "?", f"coalesce(?, {one})", f"IF(true, {one}, {other})", f"CASE WHEN true THEN {one} ELSE {other} END",
                          f"[{one}, {other}][1]", one])

    def a_map(self, depth: int = 2) -> str:
        if not depth:
            return f"MAP {{'k': {self.a_leaf()}}}"
        one, other = self.a_map(depth - 1), self.a_map(depth - 1)
        return self.pick([f"MAP(['k'], [{self.a_leaf()}])", f"MAP {{'k': {self.a_leaf()}}}", "?", f"coalesce(?, {one})", f"IF(true, {one}, {other})", f"map_from_entries(map_entries({one}))", one])

    def a_cast(self) -> str:
        a, b = self.pick(["TEXT", "INTEGER", "DATE", "DOUBLE"]), self.pick(["TEXT", "INTEGER", "DATE", "DOUBLE"])
        return self.pick([f"CAST({self.a_list()} AS {a}[])", f"TRY_CAST({self.a_list()} AS {a}[])", f"({self.a_struct()})::STRUCT(a {a}, l {b}[])", f"({self.a_map()})::MAP(TEXT, {a})",
                          f"({self.a_map()})::MAP(INTEGER, {a})", f"map_entries({self.a_map()})::STRUCT(key {a}, value {b})[]"])

    def statement(self) -> str:
        make, full = self.pick([(self.a_list, f"[{self.leaves[0]}]"), (self.a_struct, f"{{'a': {self.leaves[0]}, 'l': [NULL]}}"), (self.a_map, f"MAP {{'k': {self.leaves[0]}}}")])
        value = self.pick([make(), make(), make(), self.a_cast(), self.a_cast(), self.a_cast(), f"map_entries({self.a_map()})", f"({self.a_list()})[1]", f"({self.a_struct()}).a", f"({make()})::VARCHAR",
                           f"{self.a_list()} {self.pick(['=', '<', 'IS DISTINCT FROM'])} {self.a_list()}", f"{self.a_list()} IN ({self.a_list()}, {self.a_list()})", f"{self.a_leaf()} = ANY({self.a_list()})",
                           f"{self.a_list()} BETWEEN {self.a_list()} AND {self.a_list()}", f"list_contains({self.a_list()}, {self.a_leaf()})", f"list_position({self.a_list()}, {self.a_leaf()})",
                           f"list_zip({self.a_list()}, {self.a_list()})", f"list_aggregate({self.a_list()}, 'max')", f"array_to_string({self.a_list()}, ',')", f"typeof({make()})", f"unnest({self.a_list()})",
                           f"coalesce({self.a_leaf()}, {self.a_leaf()})", f"nullif({self.a_leaf()}, {self.a_leaf()})"])
        source = self.pick([
            f"SELECT {value} AS x", f"SELECT {value} AS x", f"SELECT {value} AS x", f"SELECT x, count(*) AS n FROM (SELECT {make()} AS x) q GROUP BY x", f"SELECT max({make()}) AS x",
            f"SELECT a.x FROM (SELECT {make()} AS x, 1 AS i) a JOIN (SELECT {make()} AS x, 1 AS i) b USING (i)", f"SELECT lag({make()}, 1, {make()}) OVER (ORDER BY range) AS x FROM range(3)",
            f"SELECT list({make()}) AS x FROM range(2)", f"SELECT x FROM (SELECT {make()} AS x) q WHERE x IS NOT DISTINCT FROM {make()}"])
        if self.turn.chance(0.35):
            return f"SELECT o.*, CAST(? AS {self.pick(['DATE', 'TEXT'])}) AS p FROM ({source}) o"
        texts = Writer(self.turn, "text")
        return self.pick([
            source, source, source, f"SELECT {make()} AS x UNION ALL SELECT {full}", f"SELECT {make()} AS x UNION ALL SELECT {make()} UNION ALL SELECT {full}", f"SELECT (SELECT {make()}) AS x UNION ALL SELECT {full}",
            f"(SELECT {make()} AS x UNION SELECT {make()}) EXCEPT SELECT {full}", f"WITH q AS (SELECT {make()} AS x) SELECT x FROM q UNION ALL SELECT {make()}", f"VALUES ({make()}), ({make()}), ({make()})",
            f"INSERT INTO nested (v, s, m) SELECT {texts.a_list()}, {texts.a_struct()}, {texts.a_map()}", f"INSERT INTO nested (v) VALUES ({texts.a_list()}), ({texts.a_list()})"])


def repeat_parameters(turn: Turn, statement: str) -> str:
    """The same with a few numbered parameters that stand in several places, also in places that take values of every type."""
    uses = ", ".join(f"{use} AS m{i}" for i, use in enumerate(turn.random.sample(USES, turn.pick([0, 1, 2, 2, 3]))))
    if uses and statement.startswith("SELECT ") and " UNION " not in statement:
        statement = f"SELECT o.*, {uses} FROM ({statement}) o" if turn.chance(0.6) else f"SELECT {uses}, o.* FROM ({statement}) o"
    count = turn.pick([1, 1, 2, 3])
    numbers = {}  # In the order of their first places, without a gap.
    return re.sub(r"\?", lambda _: f"${numbers.setdefault(turn.random.randint(1, count), len(numbers) + 1)}", statement)


def count_parameters(statement: str) -> int:
    return statement.count("?") or max((int(number) for number in re.findall(r"\$(\d)", statement)), default=0)


def answers(cursor, statements: list[str]) -> Iterator[list]:
    """For each one the types of its parameters, or null if it is refused, and whether it runs with a NULL for each."""
    for statement in statements:
        try:
            types = in_words(cursor.adbc_prepare(statement).types)
        except Exception:
            types = None
        try:
            cursor.execute(statement, (None,) * count_parameters(statement))
            if not statement.startswith("INSERT"):
                cursor.fetchall()
            yield [types, None]
        except Exception as error:
            yield [types, str(error).split("\n")[0]]


def answer_for_another_version() -> None:
    """What the other version runs: statements come in as one line of JSON for each turn, and answers go out in the same way."""
    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute(NESTED_TABLE)
        for line in sys.stdin:
            print(json.dumps(list(answers(cursor, json.loads(line)))), flush=True)


def check_against(trial: Trial, turn: Turn, cursor, other: subprocess.Popen) -> None:
    writers = [Writer(turn, kind) for kind in ("text", "text", "number", "date")]
    statements = [statement for _ in range(STATEMENTS) if "?" in (statement := turn.pick(writers).statement())]
    statements = [repeat_parameters(turn, statement) if turn.chance(0.5) else statement for statement in statements]
    print(json.dumps(statements), file=other.stdin, flush=True)
    here = []
    for statement in statements:
        with trial.watched(statement, "here"):
            here += answers(cursor, [statement])
    with trial.watched("; ".join(statements), "one of these in the other version"):
        there = json.loads(other.stdout.readline())
    for statement, (types, error), (types_there, error_there) in zip(statements, here, there, strict=True):
        if error and not error_there:
            trial.report("RAN BEFORE", statement, f"the types were {types_there} and are {types}", "an answer, as in the other version", error)
        elif types is None and types_there is not None:
            trial.report("HAD TYPES BEFORE", statement, "the types of the parameters", types_there, "none")
        else:
            trial.counts["right" if not error else "fails in both"] += 1
            trial.counts["runs only here"] += bool(error_there and not error)


def main() -> int:
    trial = Trial(__doc__, parts=("types", "before"), more=lambda parser: parser.add_argument("--before", metavar="PYTHON", help="the Python of an environment with the version to compare with. Without it, only the part `types` runs"))
    before = trial.arguments.before
    if trial.parts == ["before"] and not before:
        sys.exit("--part before needs --before PYTHON")
    parts = [part for part in trial.parts if part == "types" or before]
    other = subprocess.Popen([before, __file__, "--answer"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) if "before" in parts else None
    try:
        with quixote.adbc.connect() as connection, connection.cursor() as cursor:
            cursor.execute(NESTED_TABLE)
            for turn in trial.turns():
                if parts[turn.number % len(parts)] == "types":
                    check_known_types(trial, turn, cursor)
                else:
                    check_against(trial, turn, cursor, other)
    finally:
        if other:
            other.stdin.close()
            other.wait()
    return trial.finish()


if __name__ == "__main__":
    sys.exit(answer_for_another_version() if sys.argv[1:] == ["--answer"] else main())
