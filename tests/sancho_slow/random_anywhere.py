"""Random programs with every kind of value in every place.

Each program is right but for one to four values, and these can be anything that has the type: the row before of a value of another table, an aggregate in
the bound of a lookup, many rows as a key. Most of the programs have no meaning, and the checker refuses them. That is right. It is not right if the
process ends, or if a program is accepted that nobody has thought of and has other rows than the interpreter says. `random_programs.py` writes them into
its files `anywhere_*.test`."""
from __future__ import annotations

from contextlib import contextmanager

from .random_statistics import statistic

LITERALS = {"int": ["1", "-3", "0"], "float": ["1.5e0", "0.0e0"], "decimal": ["0.25", "-2.5"], "text": ['"A"', '""'], "bool": ["true", "false"], "duration": ["1 s", "2 min", "1 ns"]}
KINDS = ["int", "float", "decimal", "text", "bool", "instant", "duration"]
COMMON = ["int", "float", "text", "bool", "instant"]
WINDOWS = ["", "", "", "history of ", "last 2 rows of ", "last up to 3 rows of ", "last 2 s of ", "next 2 rows of ", "next 2 s of "]


def bare(kind: str) -> str:
    kind = kind.removesuffix("?")
    return "decimal" if kind.startswith("decimal") else kind


def in_brackets(values) -> str:
    return values[0] if len(values) == 1 and values[0].isidentifier() else f"({', '.join(values)})"


class Anywhere:
    def __init__(self, random, tables, source):
        self.random, self.tables, self.source = random, tables, source
        self.strange = random.choice([1, 1, 2, 2, 3, 4])  # So many more values may be anything.
        self.names = {"": source.columns}  # What stands in front of the columns that have a meaning in this place.
        self.keys: dict | None = None  # The keys of the group, where a value has to be of the group and not of one member.
        self.every = {source.name: source.columns, **{table.name: table.columns for table in tables}}  # All names. Some mean nothing here.
        self.lines: list[str] = []  # What the line needs above it.
        self.fresh = 0
        # The last digit of a sum of floats depends on the order in which they are added. So only columns of floats with an exact sum are added up, and inside
        # of any other sum there are no floats.
        self.exact = {id(table.columns): [name for name in table.exact if bare(table.columns[name]) == "float"] for table in tables}
        self.numbers = {id(table.columns): (table.small, table.exact) for table in tables}
        self.adding = False

    def pick(self, among):
        return self.random.choice(among)

    def one_in(self, n: int) -> bool:
        return self.random.randrange(n) == 0

    def name(self, start: str) -> str:
        self.fresh += 1
        return f"{start}{self.fresh}"

    @contextmanager
    def among(self, names, keys=None):
        """What has a meaning in a place."""
        before = self.names, self.keys
        self.names, self.keys = names, keys
        yield
        self.names, self.keys = before

    def literal(self, kind: str) -> str:
        return self.pick(LITERALS[kind]) if kind in LITERALS else "2026-01-05T14:30:02Z"

    def plain(self, kind: str) -> str:
        """A value that is right here."""
        if self.keys is not None:
            there = [name for name, own in self.keys.items() if bare(own) == kind]
            inside = [name for name, own in self.source.columns.items() if bare(own) == kind]
            return self.pick(there) if there and self.one_in(2) else f"{self.pick(['first', 'last', 'max'])}({self.pick(inside)})" if inside else self.literal(kind)
        # The names that came last are the nearest, and most conditions are about them.
        for columns in reversed([[f"{name}.{column}" if name else column for column, own in columns.items() if bare(own) == kind] for name, columns in self.names.items()]):
            if columns and not self.one_in(4):
                return self.pick(columns)
        return self.literal(kind)

    def value(self, kind: str) -> str:
        if self.strange <= 0 or self.one_in(3):
            return self.plain(kind)
        self.strange -= 1
        if self.one_in(25):
            kind = self.pick([other for other in KINDS if not self.adding or other != "float"])
        return self.pick([self.beside, self.beside, self.beside, self.aggregate, self.aggregate, self.aggregate, self.found, self.found, self.made, self.made, self.elsewhere])(kind)

    def beside(self, kind: str) -> str:
        return f"{self.pick(['prior', 'prior', 'next'])}({self.value(kind)}{self.pick(['', '', '', ', 2', ', 1'])})"

    def elsewhere(self, kind: str) -> str:
        """A name that can mean nothing here, or that is not a value: a table, a row or many rows."""
        there = [f"{name}.{column}" for name, columns in self.every.items() for column, own in columns.items() if bare(own) == kind]
        return self.pick([*there, *self.every, "this", "missing"])

    def made(self, kind: str) -> str:
        """An operation or a function of one row."""
        a, b = self.value(kind), self.value(kind)
        forms = [f"({a} if {self.value('bool')} else {b})", f"({a} otherwise {b})"]
        if kind == "bool":
            other = self.pick(COMMON)
            c, d = self.value(other), self.value(other)
            forms += [f"({a} and {b})", f"({a} or {b})", f"(not {a})", f"({c} == {d})", f"({c} < {d})", f"({c} is present)", f"({c} is missing)", f"({c} same as {d})", f"({c} in ({d}, {self.literal(other)}))"]
        elif kind in ("int", "float", "decimal"):
            forms += [f"({a} + {b})", f"({a} * {b})", f"(-{a})", f"abs({a})", f"greatest({a}, {b})"]
        elif kind == "instant":
            forms += [f"({a} - {self.value('duration')})", f"({a} + 1 s)", f"floor({a}, 2 s)", f"least({a}, {b})"]
        elif kind == "duration":
            forms += [f"({self.value('instant')} - {self.value('instant')})", f"({a} + {b})", f"({a} * {self.value('int')})"]
        else:
            forms += [f"least({a}, {b})", f"greatest({a}, {b})"]
        return self.pick(forms)

    def aggregate(self, kind: str) -> str:
        """Over the members of the group, a window over the rows of this table, or many rows of another."""
        others = self.one_in(2) and self.many()
        if others and (kind in ("bool", "int") and self.one_in(2) or not self.columns_of(others, kind)):
            return f"exists({others})" if kind == "bool" else f"count({others})"
        if others and not others.isidentifier():  # Many rows need a name before one of their columns can be asked for.
            name = self.name("many_")
            self.every[name] = self.columns_of(others)
            self.lines.append(f"  let {name} = {others}")
            others = name
        columns = self.every[others] if others else self.source.columns
        with self.among({others or "": columns}):
            after = ")"
            exact = self.exact[id(columns)] if kind == "float" else []
            name = self.pick(["min", "max", "first", "last", "arg_min", "arg_max", *(["any", "every"] * 2 if kind == "bool" else []), *(["count", "sum", "mean", "mean"] if kind == "duration" else ["count", "sum", "sum", "sum"] if kind in ("int", "decimal") else ["count", "sum", "sum", "mean", "mean"] if exact else [])])
            if kind in ("bool", "float") and self.one_in(4):
                before, self.adding = self.adding, False
                small, some = ([f"{others}.{column}" if others else column for column in numbers] for numbers in self.numbers[id(columns)])
                name, argument, after, _ = statistic(self.random, kind, small, some, self.value(self.pick(["int", "float", "decimal"])), self.value("bool"))
                name, arguments, self.adding = name.removesuffix("("), [argument], before
            elif exact and name in ("sum", "mean"):
                arguments = [f"{others}.{self.pick(exact)}" if others else self.pick(exact)]
            else:
                before, self.adding = self.adding, self.adding or name == "sum"
                arguments = [self.value(self.pick(COMMON) if name == "count" else kind), *([self.value(self.pick(COMMON))] if name.startswith("arg") else [])]
                self.adding = before
            window = self.pick(WINDOWS) if self.keys is None and not others or self.one_in(8) else ""
            within = f" within {in_brackets([self.value(self.pick(['text', 'text', 'int', 'instant'])) for _ in range(self.pick([1, 1, 2]))]) if not self.one_in(6) else 'all'}" if self.one_in(5 if not others else 12) else ""
            where = f" where {self.value('bool')}" if self.one_in(4) else ""
            distinct = "distinct " if name == "count" and self.one_in(2) else ""
        return f"{name}({distinct}{window}{', '.join(arguments)}{within}{where}{after}"

    def columns_of(self, many: str, kind: str | None = None):
        """Of what `many` has written, all columns or those of a type."""
        columns = self.every[many.split()[0]]
        return columns if kind is None else [name for name, own in columns.items() if bare(own) == kind]

    def many(self, series: bool | None = None) -> str:
        """Many rows of another table, or a name for them."""
        named = [name for name in self.every if name.startswith("many_")]
        if named and series is None and self.one_in(3):
            return self.pick(named)
        table = self.pick(self.tables)
        if table.series and (self.one_in(2) if series is None else series):
            return f"{table.name} of {in_brackets([self.value(bare(table.columns[key])) for key in table.series])}{self.cut(table)}"
        name = self.name("o")
        cut = self.cut(table)
        with self.among({**self.names, name: table.columns}, self.keys):
            condition = f" where {self.value('bool')}" if not self.one_in(4) else ""
        return f"{table.name} as {name}{cut}{condition}"

    def cut(self, table) -> str:
        if not table.time or self.one_in(12):
            return ""
        near = self.value("instant") if not self.source.time or self.keys is not None or self.one_in(2) else self.source.time
        return self.pick([f" through {near}"] * 3 + [f" before {near}", f" known by {near}", f" at {near}", f" from {self.value('instant')} before {near}", f" valid from {self.value('instant')} through {near}{self.pick(['', ' for up to 2 s'])}"])

    def found(self, kind: str) -> str:
        """A column of one row of another table."""
        there = [(table, name) for table in self.tables for name, own in table.columns.items() if bare(own) == kind]
        if not there:
            return self.literal(kind)
        table, name = self.pick(there)
        if table.keys and self.one_in(3):
            return f"{table.name}[{', '.join(self.value(bare(table.columns[key])) for key in table.keys)}].{name}"
        many = self.many()
        row = f"{self.pick(['last', 'last', 'last', 'first'])}({many})"
        there = self.columns_of(many, kind) or [name for name, own in self.columns_of(many).items() if not self.adding or bare(own) != "float"]
        if not there:
            return self.literal(kind)
        name = self.pick(there)
        if self.one_in(2):
            return f"{row}.{name}"
        named = self.name("row_")
        self.every[named] = self.columns_of(many)
        self.lines.append(f"  let {named} = {row}")
        return f"{named}.{name}"


def a_program(random, inputs, input_lines) -> str:
    pick = random.choice
    source = pick(inputs)
    here = Anywhere(random, inputs, source)
    kind = pick([*COMMON, "duration"])
    keys = [name for name, own in source.columns.items() if bare(own) in ("text", "int", "bool")]
    place = pick(["column"] * 4 + ["where", "having", "sort by", "key", "header"])
    groups = place in ("having", "key") or random.random() < 0.3
    header, count = f"each row of {source.name}", "  n = 1"
    if groups:
        by = [pick(keys), *([source.time] if source.time and random.random() < 0.7 else [])] if keys and (place == "key" or random.random() < 0.8) else []
        made = [f"made = {here.value(kind)}"] if place == "key" else []
        header, count = f"each group of {source.name} by {', '.join([*by, *made])}" if by or made else f"one group of {source.name}", "  n = count()"
        if place != "header":
            here.keys = {name: source.columns[name] for name in by}
    if place == "header":
        header += f" where {here.value('bool')}"
    lines = {
        "column": lambda: [f"  x = {here.value(kind)}"], "where": lambda: [f"  where {here.value('bool')}", count], "having": lambda: [count, f"  having {here.value('bool')}"],
        "sort by": lambda: [count, f"  sort by {here.value(kind)}{pick(['', ' down'])}", *(["  first 2 rows"] if random.random() < 0.5 else [])],
    }.get(place, lambda: [count])()
    return "\n".join([*input_lines, f"table result: {header}", *here.lines, *lines])
