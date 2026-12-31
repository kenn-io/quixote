"""Random programs in which every name of the language can meet every other one.

A program is made of things first, without names: columns, lines, rows, tables, parameters. Then each thing gets a name from one small pool, and only those that the
language keeps apart get different ones. The program is written twice from the same things:

- `Reader` writes the first text, with definitions, functions and a table with parameters. It has the rules of the reference about what a name means, and
  nothing else: it asks for each name whether whoever reads the text there would take it for this thing. If not, it writes `T.price`, or the things get other names.
- `Unfolded` writes the second text without any of them. No name is there twice, so there is nothing to mistake.

Often the first text is in two files. The table with parameters stands in the library, with all that it reads, and the program takes some of that. What it does not
take can have the name of anything in the program: of a value, a table, a column or a row there, and of the table that is being made.

The checker has to make the same of both. Where the reader cannot know what a name means, the first text has to be refused, and with the words that this says.

**Whoever adds something to the language that has a name adds it to KINDS and to `a_program`.**
"""
from __future__ import annotations

import contextlib
import itertools
import json
from types import SimpleNamespace

POOL = ["price", "size", "fee", "near", "top", "note", "low", "bid", "q", "id", "total", "count", "last"]
FUNCTIONS = ["count", "last"]  # Those of the language. What is used like a function cannot have their names.
KINDS = {  # Everything that has a name, and what else can have the same one.
    "value": "a `let` in the first column. It is apart from tables and functions",
    "function": "with parameters of its own", "parameter of a function": "",
    "input": "", "column": "of an input, also its series and its time",
    "definition": "a value for a row of an input", "row": "a definition that finds a row of another table", "measure": "",
    "only": "a table with one row", "pattern": "a table with parameters", "made": "a table that is made with one",
    "table parameter": "", "value parameter": "",
    "line": "a column of a table", "let": "a value in a table", "found": "a row in a table, by `let`", "many": "rows in a table, by `let`", "key": "of groups",
    "own": "a definition at the end of a table with parameters. One that is a row is a `row`", "alias": "a row in a condition, as in `trades as t where t.price > price`",
    "below": "a `let` in the first column that stands below the text",
}


class Clash(Exception):
    """In this place the name means something else, and there is no other way to write it. The things need other names."""


class Refused(Exception):
    """A name that whoever reads the text cannot understand. The words are a part of the message."""


class Thing:
    numbers = itertools.count()

    def __init__(self, kind, **more):
        assert kind in KINDS, kind
        self.kind, self.name, self.only, self.simple = kind, "", f"u{next(self.numbers)}", True
        self.apart = set()
        self.__dict__.update(more)

    def __repr__(self):
        return f"<{self.kind} {self.name or self.only}>"


def apart(*groups):
    """All things of these groups have different names."""
    things = [thing for group in groups for thing in ([group] if isinstance(group, Thing) else group)]
    for a, b in itertools.combinations(things, 2):
        if a is not b:
            a.apart.add(b)
            b.apart.add(a)


def give_names(random, things, alone, meet=()):
    """`alone` is how many of 100 things get a name that nothing else has. Those of each pair in `meet` get the same one, if they can have it."""
    def free(thing):
        called = thing.kind in ("function", "measure", "pattern") or thing.kind.endswith("parameter")
        return [name for name in POOL if all(other.name != name for other in thing.apart) and not (called and name in FUNCTIONS)]
    for thing in things:
        thing.name = ""
    for a, b in meet:
        if not a.name and not b.name and a not in b.apart and (both := [name for name in free(a) if name in free(b)]):
            a.name = b.name = random.choice(both)
    for thing in random.sample(things, len(things)):
        if not thing.name:
            names = free(thing)
            thing.name = random.choice(names) if names and random.randrange(100) >= alone else thing.only


# --- What stands in the texts. Each has `write(to)`, where `to` is a Reader or an Unfolded.

class Text:
    """Without any names."""
    simple = True

    def __init__(self, text):
        self.text = text

    def write(self, to):
        return self.text


class Itself:
    """A table with one row, by itself: that row."""
    simple = False

    def __init__(self, table):
        self.table = table

    def write(self, to):
        return to.itself(self.table)


class Of:
    """A column, or a definition or a measure, of the row or the rows that the text is about. A measure can have a `condition`."""
    def __init__(self, thing, whole=False, condition=None):
        self.thing, self.whole, self.condition, self.simple = thing, whole, condition, thing.kind == "column" or thing.simple

    def write(self, to):
        return to.of_table(self.thing, self.whole, self.condition)


class Own:
    """A line above, or a key."""
    simple = True

    def __init__(self, thing):
        self.thing = thing

    def write(self, to):
        return to.own(self.thing)


class Value:
    """Of the whole program, or a parameter."""
    def __init__(self, thing):
        self.thing, self.simple = thing, thing.simple

    def write(self, to):
        return to.value(self.thing)


class Below(Value):
    """A value that stands below the text, so nobody can read it there."""
    def write(self, to):
        return to.below(self.thing)


class Call:
    def __init__(self, function, arguments):
        self.function, self.arguments, self.simple = function, arguments, all(argument.simple for argument in arguments)

    def write(self, to):
        if isinstance(to, Unfolded) and to.rows:  # What the function compares stands in the text there, so it counts as in If.
            with to.beside(to.rows[-1].table):
                return to.call(self.function, [argument.write(to) for argument in self.arguments])
        return to.call(self.function, [argument.write(to) for argument in self.arguments])


class Joined:
    """Some of the others with signs between them. `form` has a {} for each."""
    def __init__(self, form, *parts, simple=True):
        self.form, self.parts, self.simple = form, parts, simple and all(part.simple for part in parts)

    def write(self, to):
        return self.form.format(*(part.write(to) for part in self.parts))


class If(Joined):
    """If this stands in a condition about a row and does not ask about it, a name in there can be meant for that row. So one that its table has, too, is refused."""
    def __init__(self, value, condition, other):
        super().__init__("({} if {} else {})", value, condition, other)

    def write(self, to):
        row = to.rows[-1] if to.rows else None
        value, condition, other = self.parts
        if row is None or any(getattr(part, "front", None) is row for part in parts_of(condition)):
            return super().write(to)
        before = value.write(to)
        with to.beside(row.table):
            asked = condition.write(to)
        return self.form.format(before, asked, other.write(to))


class ColumnOf:
    """`near.bid` for a row or rows that a line, a definition, a condition or a table with one row gives."""
    def __init__(self, front, column):
        self.front, self.column, self.simple = front, column, front.kind in ("alias", "found")

    def write(self, to):
        return f"{to.front(self.front)}.{to.spell(self.column)}"


class Rows:
    """`trades of sym through ts`, in brackets of its own: the last row, or a count of those for which something is true."""
    simple = False

    def __init__(self, table, series, time, cut, alias=None, condition=None, column=None):
        self.table, self.series, self.time, self.cut, self.alias, self.condition, self.column = table, series, time, cut, alias, condition, column

    def write(self, to):
        cut = f"{self.cut} {self.time.write(to)}" if self.time else ""
        if not self.alias:
            rows = f"{to.table(self.table)} of {self.series.write(to)} {cut}"
            return f"(last({rows}).{to.spell(self.column)} otherwise 0)" if self.column else rows
        with to.inside(self.alias):
            condition = self.condition.write(to)
        return f"count({to.table(self.table)} as {to.spell(self.alias)} {cut} where {condition})"


# --- The two ways to write them.

class Reader:
    """What a name means to whoever reads the text at some place. `about` are the tables whose row the text can be about, `own` the lines above, `above` what the
    program has above the text, and `given` says that the text does not know its table. `call` is how the text calls that, or nothing if it cannot."""
    def __init__(self, random, about, own=(), above=(), parameters=(), given=False, members=False, call="", refuses=None):
        self.random, self.about, self.own_ones, self.above, self.parameters = random, about, list(own), list(above), list(parameters)
        self.given, self.members, self.table_name, self.refuses, self.rows = given, members, call, refuses, []
        self.theirs = None  # The table for whose row a name by itself can be meant, see If.

    def spell(self, thing):
        return thing.name

    @contextlib.contextmanager
    def inside(self, alias):
        self.rows.append(alias)
        try:
            yield
        finally:
            self.rows.pop()

    @contextlib.contextmanager
    def beside(self, table):
        self.theirs, outer = table, self.theirs
        try:
            yield
        finally:
            self.theirs = outer

    def meaning(self, name, before_dot):
        """The thing that this name is, or nothing."""
        if before_dot:
            for row in reversed(self.rows):
                if row.name == name:
                    return row
        for parameter in self.parameters:
            if parameter.name == name:
                return parameter
        for line in self.own_ones:
            if line.name == name and (line.kind in ("found", "many") if before_dot else True):
                if self.members and any(self.its(table, name, before_dot) for table in self.about):
                    raise Clash  # `max(price)` can be a column of the source or the line above.
                return line
        if before_dot and name == self.table_name:
            return self
        over = next((thing for thing in self.above if thing.name == name), None)
        its = [self.its(table, name, before_dot) for table in self.about]
        if over and (self.given or not self.table_name) and any(its):
            raise Refused(f"'{name}' is a {'value' if over.kind in ('value', 'below') else 'table'} above and also {'defined in' if any(thing and thing.kind == 'row' for thing in its) else 'a column of'} '")
        if any(its):
            if any(thing is not its[0] for thing in its):
                raise Clash
            return its[0]
        return over

    @staticmethod
    def its(table, name, before_dot):
        return next((thing for thing in table.things if thing.name == name and (thing.kind == "row" or not before_dot)), None)

    def means(self, thing, before_dot, otherwise):
        """The name if it means this thing here, or `otherwise`. Without that the things need other names. Some texts stay as they are and have to be refused."""
        # A table that looks into itself has any of the names. What a parameter gets is written out, so its name does not count.
        other = self.theirs if not before_dot and thing not in self.parameters else None
        theirs = other and (other.kind == "pattern" or any(one.name == thing.name for one in other.things))
        try:
            if self.meaning(thing.name, before_dot) is thing:
                if not theirs:
                    return thing.name
                if self.refuses is not None and not self.refuses and other.kind != "pattern" and self.random.random() < 0.2:
                    self.refuses.append(f"has '{thing.name}' as well")
                    return thing.name
        except Refused as words:
            if self.refuses is not None and not self.refuses and self.random.random() < (0.05 if self.given else 0.5):
                self.refuses.append(str(words))
                return thing.name
        if otherwise is None:
            raise Clash
        return otherwise()

    def of_its_table(self, thing):
        """`T.price`, unless a row of a condition around it has the name of the table."""
        if not self.table_name or self.meaning(self.table_name, True) not in (self, *self.parameters):  # In the text of the pattern this name is a parameter.
            raise Clash
        return f"{self.table_name}.{thing.name}"

    def of_table(self, thing, whole, condition):
        # `volume(where price > 1)` can only be a measure. A function with this name would be called without the word.
        taken = any(parameter.name == thing.name for parameter in self.parameters)
        name = self.of_its_table(thing) if whole or condition and taken else thing.name if condition else self.means(thing, False, lambda: self.of_its_table(thing))
        return f"{name}(where {condition.write(self)})" if condition else name

    def own(self, thing):
        return self.means(thing, False, None)

    def value(self, thing):
        return self.means(thing, False, None)

    def below(self, thing):
        """The name means nothing here, unless it means something else."""
        try:
            if self.meaning(thing.name, False) is not None:
                raise Clash
            self.refuses.append(f"there is no '{thing.name}' here")
        except Refused as words:  # For a table that has it. One before that may not.
            self.refuses += [str(words), f"there is no '{thing.name}' here", f"'{thing.name}' is a table with many rows", f"'{thing.name}' is a row, and one value"]
        return thing.name

    def table(self, thing):
        return thing.name  # In front of `of` or `as` nothing else can stand.

    def itself(self, table):
        return self.means(table, False, None)

    def front(self, thing):
        return self.means(thing, True, (lambda: self.of_its_table(thing)) if thing.kind == "row" else None)

    def call(self, function, arguments):
        return f"{function.name}({', '.join(arguments)})"


class Unfolded:
    """Everything by hand, with names that are there once. `stands_for` has what the parameters get, as texts, and `bodies` those of the definitions of the table."""
    def __init__(self, stands_for=None, bodies=None, row="", outer=()):
        self.stands_for, self.bodies, self.row, self.outer, self.rows = stands_for or {}, bodies or {}, row, outer, []

    def spell(self, thing):
        return thing.only

    inside = Reader.inside

    @contextlib.contextmanager
    def beside(self, table):
        # Only a table that looks into itself has the same names here.
        self.row, outer = f"{self.table(table)}." if table.kind == "pattern" else self.row, self.row
        try:
            yield
        finally:
            self.row = outer

    def of_table(self, thing, whole, condition):
        if thing.kind in ("column", "line", "key"):
            return f"{self.row}{thing.only}"
        body = self.bodies.get(thing) or thing.body
        if thing.kind != "measure":
            return f"({body.write(self)})"
        outer = [*([condition.write(self)] if condition else []), *self.outer]
        return f"({body.write(Unfolded(self.stands_for, self.bodies, self.row, outer))})"

    def own(self, thing):
        return thing.only

    def value(self, thing):
        return self.stands_for.get(thing, thing.only)

    below = value

    def table(self, thing):
        return self.stands_for.get(thing, thing.only)

    itself = table

    def front(self, thing):
        body = (self.bodies.get(thing) or thing.body) if thing.kind == "row" else None
        return self.table(thing) if body is None else body.write(self) if isinstance(body, Itself) else f"last({body.write(self)})"

    def call(self, function, arguments):
        a, b = (f"({argument})" for argument in arguments)
        return f"({function.form.format(a, b)})"


class Aggregate:
    """The body of a measure. The conditions of its uses come behind its own."""
    simple = True

    def __init__(self, function, value, condition):
        self.function, self.value, self.condition = function, value, condition

    def write(self, to):
        conditions = [*([self.condition.write(to)] if self.condition else []), *getattr(to, "outer", ())]
        text = ""
        for one in conditions:
            text = f"({text}) and ({one})" if text else one
        return f"{self.function}({self.value.write(to)}{f' where {text}' if text else ''})"


# --- The programs.

class Maker:
    """Makes values. What they can read changes from place to place."""
    def __init__(self, random):
        self.random = random
        self.functions, self.things_with_names = [], []

    def new(self, kind, **more):
        thing = Thing(kind, **more)
        self.things_with_names.append(thing)
        return thing

    def atom(self, reads):
        """`reads` has what there is: ways to make a value, each with how often it is taken."""
        ways = [way for way in reads for _ in range(3)] + [lambda: Text(self.random.choice(["1", "2", "30"]))]
        return self.random.choice(ways)()

    def condition(self, reads):
        left, right = self.atom(reads), self.atom(reads)
        while alike(left, right):  # That would be refused, and test nothing.
            right = self.atom(reads)
        return Joined("({} " + self.random.choice(["<", ">", "!=", ">="]) + " {})", left, right)

    def expression(self, reads, depth=0):
        pick = self.random.choice
        way = pick(["atom", "atom", "sum", "if", "call"]) if depth < 2 else "atom"
        if way == "sum":
            return Joined("({} " + pick("+-*") + " {})", self.expression(reads, depth + 1), self.expression(reads, depth + 1))
        if way == "if":
            return If(self.expression(reads, depth + 1), self.condition(reads), self.expression(reads, depth + 1))
        if way == "call" and self.functions:
            return Call(pick(self.functions), [self.expression(reads, depth + 1), self.expression(reads, depth + 1)])
        return self.atom(reads)


def alike(a, b):
    """Whether both are the same value of the same row."""
    if type(a) is not type(b) or isinstance(a, Text):
        return False
    if isinstance(a, Joined):
        return a.form == b.form and all(one is other or alike(one, other) for one, other in zip(a.parts, b.parts))
    return all(getattr(a, name, None) is getattr(b, name, None) for name in ("thing", "front", "column", "function", "table", "condition"))


def simple(ways):
    """Those of these ways whose values look into no other table. Some places cannot have such a value yet."""
    def only(way):
        def made():
            for _ in range(20):
                if (value := way()).simple:
                    return value
            return Text("4")
        return made
    return [only(way) for way in ways]


def a_program(random):
    """Its first text with the library, if it has one, its second text, and the words of which one has to be in the refusal of the first, or none."""
    pick, chance = random.choice, random.random
    make = Maker(random)
    new = make.new

    cut = chance() < 0.6  # Whether the pattern stands in a library.
    fixed = chance() < 0.3  # Whether it is always about the same table, and not about one that is given.

    # What stands above the text of the pattern.
    early = [new("value") for _ in range(pick([0, 1, 1, 2]))]
    later_values = [new("value") for _ in range(pick([0, 1]))]  # Below the inputs, and above the pattern.

    def some_functions(values):
        out = []
        for _ in range(pick([0, 1])):
            out.append(new("function", form=pick(["{0} - {1}", "{0} * {1} + 1", "{0} if {0} > {1} else {1}"]), parameters=(first := new("parameter of a function"), second := new("parameter of a function"))))
            apart(first, second, values)
        return out
    functions = some_functions(early)
    sym, time, columns = new("column"), new("column"), [new("column"), new("column")]  # All inputs that can be given have these.
    look = new("input", things=[new("column") for _ in range(4)], timed=True)
    look_sym, look_time, *look_columns = look.things
    apart(look.things)
    shared = []  # Definitions that each of the inputs has, with a body of its own.
    for _ in range(pick([0, 1, 2])):
        shared.append(new(pick(["definition", "definition", "measure"])))
    if chance() < 0.5:
        shared.append(new("row", simple=False))
    inputs = [new("input", timed=True, things=[sym, time, *columns, *([new("column")] if chance() < 0.6 else []), *shared]) for _ in range(pick([1, 2]))]
    if chance() < 0.3 and not any(thing.kind == "row" for thing in shared):  # Without a time nothing is too early.
        inputs[-1] = new("input", timed=False, things=[sym, *columns, new("column"), *shared])
    timed = all(table.timed for table in inputs)
    plain = new("input", timed=False, things=[new("column")])  # Without a time, so the only row of a table that is made from it is no later data.
    only = new("only", n=(first := new("line")), things=[first])

    # With a library, the program has such things for itself, too, and it takes some of the others. Without one it sees them all.
    source = inputs[0] if fixed else None
    in_library = [table for table in inputs if not cut or table is source or chance() < 0.5]
    in_program = [table for table in inputs if table not in in_library]
    of_library = [*early, look, *in_library, plain, only, *later_values]
    taken = {thing for thing in (*of_library, *functions) if not cut or chance() < 0.3 or thing in in_library and not fixed}
    of_program, own_values, own_functions = [], [], []
    if cut:
        own_values = [new("value") for _ in range(pick([0, 1, 1, 2]))]
        own_functions = some_functions([*own_values, *(thing for thing in taken if thing.kind == "value")])
        own_look, own_plain = new("input", timed=True, things=look.things), new("input", timed=False, things=plain.things)
        own_only = new("only", n=only.n, things=only.things)
        of_program = [*own_values, own_look, *in_program, own_plain, own_only]
    seen = [*(thing for thing in of_library if thing in taken), *of_program]
    seen_values, seen_only = ([thing for thing in seen if thing.kind == kind] for kind in ("value", "only"))
    seen_look = [table for table in ([look, own_look] if cut else [look]) if table in seen]
    seen_functions = [*(function for function in functions if function in taken), *own_functions]
    hidden = fixed and source not in seen  # The program cannot say which table the pattern is about.

    def value_of(among):
        return [lambda: Value(pick(among))] if among else []

    def of_source(kinds, whole=0.2):
        there = [thing for thing in (*columns, *shared) if thing.kind in kinds]
        return [lambda: Of(pick(there), chance() < whole)] if there else []

    def count(reads, tables, now, its_columns=None, given=False):
        """`count(quotes as q through ts where q.bid > price)`: what stands in the condition can be about both rows."""
        def made():
            table = pick(tables)
            alias = new("alias", table=second_is if table is second else table)
            row = [lambda: ColumnOf(alias, pick(its_columns or look_columns))]
            condition = Joined("({} " + pick(["<", ">", ">="]) + " {})", row[0](), make.expression([*simple(reads), *row], 1))
            if not given:  # What is given can have any name for a row, whatever the text calls so.
                aliases.append(alias)
            return Rows(table, None, now, pick(["through", "before"]), alias, condition)
        return [made]

    def last(tables, series, now):
        return [lambda: Rows(pick(tables), series, now, pick(["through", "before"]), column=pick(look_columns))]

    aliases = []
    now, series = Of(time), Of(sym)
    bodies = {table: {} for table in inputs}
    for table in inputs:
        make.functions = functions if table in in_library else seen_functions
        for at, thing in enumerate(shared):
            above = shared[:at]
            reads = [lambda: Of(pick(columns), chance() < 0.2), *value_of(early if table in in_library else seen_values), *([lambda above=above: Of(pick([t for t in above if t.kind == "definition"]), chance() < 0.2)] if any(t.kind == "definition" for t in above) else [])]
            if thing.kind == "definition":
                bodies[table][thing] = make.expression(simple(reads))
            elif thing.kind == "measure":
                value = make.expression(simple(reads), 1)
                bodies[table][thing] = Aggregate("sum", Joined("({} + {})", Of(columns[0]), value), make.condition(simple(reads)) if chance() < 0.4 else None)
            else:
                bodies[table][thing] = Rows(look if table in in_library else pick(seen_look), series, now, pick(["through", "before"]))
    make.functions = functions

    # The pattern: its parameters, its lines, and what it defines.
    pattern, given = new("pattern"), source or new("table parameter")
    second = new("table parameter") if chance() < 0.5 else None
    second_is = pick(seen_only if chance() < 0.6 or not timed else seen_look) if second else None
    second_kind = second_is.kind if second else ""
    grouped = chance() < 0.4
    values = [new("value parameter", simple=grouped or chance() < 0.3) for _ in range(pick([1, 1, 2] if fixed else [0, 1, 2]))]  # Whether what it gets looks into no other table.
    width = new("value parameter") if chance() < 0.3 and timed and not grouped else None  # The size of a window.
    above = [*early, *later_values, look, *in_library, plain, only]
    visible = [*early, *later_values]
    lines, marked = [], set()  # Each is a thing with `value`, or with `rows`.

    def one_row():
        fronts = [only, *([second] if second_kind == "only" else [])]
        return [lambda: Joined("{}", ColumnOf(pick(fronts), only.n), simple=False)]

    def row_defined():
        there = [thing for thing in shared if thing.kind == "row"]
        return [lambda: Joined("({} otherwise 0)", ColumnOf(pick(there), pick(look_columns)), simple=False)] if there else []

    from_source = [*of_source(["column", "definition"]), *value_of(visible), *value_of(values), *one_row()]
    looks_around = [*from_source, *row_defined()]
    others = [look, *([second] if second_kind == "input" else [])]
    if timed:
        looks_around += [*count(from_source, others, now), *last(others, series, now)]
    keys = []
    if grouped:
        keys = [new("key", form="series"), new("key", form="time")] if timed and chance() < 0.6 else [new("key", form=pick(["2", "3"]))]
        for key in keys:
            key.value = Joined("{}", series) if key.form == "series" else Joined("floor({}, 5 s)", now) if key.form == "time" else Joined("floor(({}) / " + key.form + ")", make.expression(simple(from_source)))
    for _ in range(pick([1, 2, 3, 4])):
        before = [line for line in lines if line.kind in ("line", "let")]
        rows = [line for line in lines if line.kind == "found"]
        kind = pick(["line", "line", "line", "let", "found" if timed and not grouped else "line"])
        line = new(kind)
        own = [lambda before=before: Own(pick(before))] if before else []
        if kind == "found":
            line.rows = Rows(pick(others), series, now, pick(["through", "before"]))
        elif grouped:
            measures = [thing for thing in shared if thing.kind == "measure"]
            if measures and chance() < 0.5:
                value = Of(pick(measures), chance() < 0.2, make.condition(simple(of_source(["column", "definition"]))) if chance() < 0.5 else None)
            else:
                value = Aggregate(pick(["sum", "max", "min"]), Members(Joined("({} + {})", Of(columns[0]), make.expression(simple(from_source), 1))), None)
            line.value = Joined("({} + {})", value, make.atom([*own, *value_of(visible), *([lambda: Own(pick(keys))] if len(keys) == 1 else [])]))
        else:
            reads = [*looks_around, *own, *([lambda rows=rows: Joined("({} otherwise 0)", ColumnOf(pick(rows), pick(look_columns)))] if rows else [])]
            line.value = make.expression(reads)
            if timed and chance() < 0.2:  # A name is looked up along the rows, too.
                form = pick(["(prior({}) otherwise 0)", "max({} within ({}, {}))", "max(history of {} where {})"])
                more = [now, make.atom(simple(reads))] if "within" in form else [make.condition(simple(reads))] if "where" in form else []
                line.value = Joined(form if "where" not in form else f"({form} otherwise 0)", line.value if not more else make.expression(simple(reads), 1), *more)
            if width and chance() < 0.5:
                line.value = Joined("max(last up to {} rows of {})", Value(width), line.value)
        lines.append(line)
    # A parameter has to stand somewhere.
    used = written_with(lines, keys)
    for value in values:
        if value not in used:
            line = new("line")
            line.value = Aggregate("max", Members(Joined("({} + {})", Of(columns[0]), Value(value))), None) if grouped else Value(value)
            lines.append(line)
    if width and width not in used:
        lines.append(line := new("line"))
        line.value = Joined("max(last up to {} rows of {})", Value(width), Of(columns[0]))
    if second and second not in used:
        lines.append(line := new("line"))
        if second_kind == "only":
            line.value = Joined("({} + 1)", ColumnOf(second, only.n), simple=False)
        else:
            line.value = Rows(second, series, now, "through", column=pick(look_columns)) if not grouped else None
            if grouped:  # In a table of groups the rows are found for a group.
                lines.pop()
                second = second_is = None
    keeps_all = not grouped and chance() < 0.4
    where = make.condition(simple(from_source)) if chance() < 0.25 else None
    if not any(line.kind == "line" for line in lines):
        lines.append(line := new("line"))
        line.value = Joined("count()") if grouped else Text("7")

    # What the uses give. A default is about the given table, too.
    def argument_for(value, table=None):
        """Of a use for this table, or a default. The functions of the language have to work below the text, too."""
        make.functions, values_there, tables, onlys = (seen_functions, seen_values, seen_look, seen_only) if table else (functions, early, [look], [only])
        there = [*of_source(["column", "definition"], 0 if table and hidden else 0.2), *value_of(values_there), *one_row_of(onlys)]
        if value.simple:
            return make.expression(simple(there), 1)
        looks = [*last(tables, series, now), *count(there, tables, now, given=table is not None)] if (table.timed if table else timed) else []
        return make.expression([*there, *looks], 1)
    default = {}
    if values and not width and chance() < 0.5:
        default[values[-1]] = argument_for(values[-1])
        if second_kind == "only" and not values[-1].simple:  # It can use the name of a table that is given.
            default[values[-1]] = Joined("({} + {})", ColumnOf(second, only.n), default[values[-1]])
    below = [new("below") for _ in range(pick([0, 1, 2]))]
    if below and chance() < 0.05:
        lines.append(line := new("line"))
        line.value = Below(pick(below))
    uses = []
    for number in range(pick([1, 2, 2])):
        table = source or (inputs[number % len(inputs)] if number < len(inputs) else pick(inputs))
        arguments = {}
        for value in values:
            if value in default and (not number or chance() < 0.5):
                continue
            if chance() < 0.3 and table.timed and not value.simple and not default:
                arguments[value] = Joined("next({})", Of(pick(columns)))
                arguments[value] = Joined("({} otherwise 0)", arguments[value])
                arguments[value].ahead = True
            else:
                arguments[value] = argument_for(value, table)
        uses.append(new("made", of=table, arguments=arguments, width=pick(["2", "3"])))

    # Which lines use later data, for each use. The text has a mark where one of them does.
    marks = [marked_lines(lines, use) for use in uses]
    wrong = []
    all_marks = set().union(*marks)
    if not grouped and not any(marks) and chance() < 0.03 and (free := [line for line in lines if line.kind == "line"]):
        all_marks = {free[0]}
        wrong.append("no table that is made with `")
    # At the end a table can choose from its rows, by what its lines say. It cannot do that by later data.
    ahead = any(getattr(value, "ahead", False) for use in uses for value in use.arguments.values())
    said = [line for line in lines if line.kind in ("line", "let")]
    having = make.condition([lambda: Own(pick(said)), *value_of(visible)]) if said and not ahead and not wrong and chance() < 0.2 else None
    if all_marks and keeps_all:
        keeps_all = False

    # Definitions of the table that is made: they read its columns.
    made_columns = [line for line in lines if line.kind == "line" and line not in all_marks] + (keys[-1:] if len(keys) == 1 else [])
    made_columns += [*columns] if keeps_all else []
    handed_on = [thing for thing in shared if thing.kind == "definition"] if keeps_all else []
    own_ones = []
    make.functions = functions
    for _ in range(pick([0, 1, 2]) if made_columns else 0):
        if chance() < 0.25:
            own_ones.append(new("row", simple=False, body=Itself(only)))
            continue
        ways = [lambda: Of(pick(made_columns), chance() < 0.2), *value_of(visible), lambda: ColumnOf(pick([only, *([second] if second_kind == "only" else [])]), only.n)]
        ways += [lambda: Of(pick(handed_on), chance() < 0.2)] if handed_on else []
        before, rows = [thing for thing in own_ones if thing.kind == "own"], [thing for thing in own_ones if thing.kind == "row"]
        ways += [lambda before=before: Of(pick(before), chance() < 0.2)] if before else []
        ways += [lambda rows=rows: ColumnOf(pick(rows), only.n)] if rows else []
        if not grouped and timed:
            ways += count([lambda: Of(pick(made_columns)), *value_of(visible)], [look], now)
            ways += count([lambda: Of(pick(made_columns)), *value_of(visible)], [pattern], now, made_columns)  # The table looks into itself.
        thing = new("own")
        thing.body = Joined("({} + {})", Of(pick(made_columns)), make.expression(ways))
        thing.simple = thing.body.simple
        own_ones.append(thing)

    # The last table reads what the last use has made.
    result = new("made", things=[])
    ends = []
    for _ in range(pick([1, 2, 3])):
        line = new(pick(["line", "line", "let"]))
        there = [*made_columns, *own_ones, *own_ones, *handed_on]
        first = pick(there) if there else None
        first = Text("1") if first is None else ColumnOf(first, only.n) if first.kind == "row" else Of(first, chance() < 0.3)
        line.value = Joined("({} + {})", first, pick([Text("1"), *(Value(value) for value in [*seen_values, *below])]))
        ends.append(line)
    if not any(line.kind == "line" for line in ends):
        ends.append(line := new("line"))
        line.value = Text("5")

    # --- What the language keeps apart.
    parameters = [*([] if fixed else [given]), *([second] if second else []), *values, *([width] if width else [])]
    apart(of_library, functions, pattern)  # What one file sees, and nothing else.
    apart(seen, seen_functions, pattern, uses, below, result)
    apart(parameters, of_library, functions, pattern)
    for table in inputs:
        apart(table.things)
    roles = [sym, time]
    apart(lines, keys, parameters)
    apart(own_ones, parameters)
    definitions = [thing for thing in shared]
    for thing in (*lines, *keys):
        apart_from(thing, [*roles, *definitions] if not grouped else definitions)
        if keeps_all and thing.kind != "line":
            apart_from(thing, columns + [column for table in inputs for column in table.things])
    of_made = [*(line for line in lines if line.kind == "line"), *keys, *([] if grouped else roles), *([thing for table in inputs for thing in table.things] if keeps_all else [])]
    for at, thing in enumerate(own_ones):
        apart_from(thing, [*of_made, *own_ones[:at], *own_ones[at + 1:], *([pattern, *uses] if thing.kind == "row" else [])])
    apart(ends)
    for thing in ends:
        apart_from(thing, [*([] if grouped else roles), *keys, *own_ones, *definitions])
    for row in (thing for thing in shared if thing.kind == "row"):  # Else `trades.price` could be a column of the table or of the row.
        apart_from(row, [*inputs, *(uses if keeps_all else [])])
    for alias in aliases:
        apart_from(alias, [*parameters, *lines, *keys, pattern, *([source] if fixed else [])])
    # A line that takes the place of a column which is kept hides it from the definitions.
    if keeps_all:
        for line in lines:
            apart_from(line, [thing for table in inputs for thing in table.things])

    # What only one of the two files sees. A few of them meet for sure.
    inside = [thing for thing in (*of_library, *functions, *lines, *own_ones, *(source.things if hidden else [])) if thing not in taken]
    outside = [*of_program, *own_functions, *uses, *below, result]
    meet = [(source, own_only)] if hidden and chance() < 0.5 else []
    meet += [(pick(source.things) if hidden and chance() < 0.5 else pick(inside), pick(outside)) for _ in range(pick([0, 1, 2, 3]) if cut else 0)]
    for alone in range(0, 80, 2):
        give_names(random, make.things_with_names, alone, meet if alone < 40 else ())
        refuses = list(wrong)
        try:
            first = first_text(random, locals())
            break
        except Clash:
            continue
    else:
        return None
    return first, second_text(locals()), refuses


def one_row_of(tables):
    return [lambda table=table: Joined("{}", ColumnOf(table, table.n), simple=False) for table in tables]


def apart_from(thing, others):
    for other in others:
        if other is not thing:
            thing.apart.add(other)
            other.apart.add(thing)


class Members:
    """What stands in an aggregate over the members of a group, where the lines above cannot be read."""
    simple = True

    def __init__(self, value):
        self.value = value

    def write(self, to):
        if not isinstance(to, Reader):
            return self.value.write(to)
        before, to.members = to.members, True
        try:
            return self.value.write(to)
        finally:
            to.members = before


def parts_of(value):
    """All that stands in a value, with itself."""
    yield value
    for part in (*getattr(value, "parts", ()), *getattr(value, "arguments", ()), getattr(value, "condition", None), getattr(value, "value", None), getattr(value, "series", None), getattr(value, "time", None)):
        if part is not None and not isinstance(part, Thing):
            yield from parts_of(part)


def written_with(lines, keys):
    """The parameters that stand in these."""
    out = set()
    for thing in (*lines, *keys):
        for part in parts_of(getattr(thing, "value", None) or thing.rows):
            for name in ("thing", "front", "table"):
                if isinstance(there := getattr(part, name, None), Thing):
                    out.add(there)
    return out


def marked_lines(lines, use):
    """The columns that read what comes after their row, if the parameters are these."""
    ahead = set()
    for line in lines:
        parts = list(parts_of(getattr(line, "value", None) or line.rows))
        if any(getattr(part, "thing", None) in ahead or getattr(use.arguments.get(getattr(part, "thing", None)), "ahead", False) for part in parts):
            ahead.add(line)
    return {line for line in ahead if line.kind == "line"}


class InFiles(str):
    """A program with the library that it uses."""
    library = ""

    def __str__(self):
        return f"--- {LIBRARY}\n{self.library}\n--- the program\n{str.__str__(self)}" if self.library else str.__str__(self)


LIBRARY = "library.sancho"


def first_text(random, made):
    m = SimpleNamespace(**made)
    refuses = m.refuses

    def declared(values, functions, look, inputs, plain, only, number, before=()):
        """What a file has above its tables. `before` is what it takes."""
        text = [f"let {value.name} = {number[value]}" for value in values]
        for function in functions:
            a, b = (parameter.name for parameter in function.parameters)
            text.append(f"function {function.name}({a}, {b}) = {function.form.format(a, b)}")
        text.append("")
        text += input_text(look, m.look_sym, m.look_time)
        for table in inputs:
            text += input_text(table, m.sym, m.time if table.timed else None)
            for at, thing in enumerate(m.shared):
                its = SimpleNamespace(things=[thing for thing in table.things if thing not in m.shared[at:]])
                # The program above an input is all that has come before it.
                reader = Reader(random, [its], above=[*before, *values, look, *inputs[:inputs.index(table)]], call=table.name)
                body = m.bodies[table][thing].write(reader)
                if thing.kind == "row":
                    text.append(f"  define {thing.name} = last({body})")
                else:
                    text.append(f"  {'measure' if thing.kind == 'measure' else 'define'} {thing.name} = {body}")
            text.append("")
        return text + [*input_text(plain, None, None), "", f"table {only.name}: one group of {plain.name}", f"  {only.n.name} = count()", ""]
    number = numbers(m)
    text = declared(m.early, m.functions, m.look, m.in_library, m.plain, m.only, number)
    text += [f"let {value.name} = {number[value]}" for value in m.later_values]

    def in_pattern(own, members=False, call=m.given.name):
        return Reader(random, [use.of for use in m.uses], own, m.above, m.parameters, given=not m.fixed, members=members, call=call, refuses=refuses)
    header = [parameter.name for parameter in m.parameters if parameter not in m.default]
    condition = f" where {m.where.write(in_pattern([]))}" if m.where else ""
    # A default means something only for the tables that take it.
    header += [f"{parameter.name} = {value.write(Reader(random, [use.of for use in m.uses if parameter not in use.arguments], above=m.above, parameters=m.parameters, given=not m.fixed, call=m.given.name, refuses=refuses))}" for parameter, value in m.default.items()]
    kind = f"each row of {m.given.name}"
    if m.grouped:
        kind = f"each group of {m.given.name} by " + ", ".join(f"{key.name} = {key.value.write(in_pattern([]))}" for key in m.keys)
    text.append(f"table {m.pattern.name}({', '.join(header)}): {kind}{condition}")
    for at, line in enumerate(m.lines):
        reader = in_pattern([*m.lines[:at], *m.keys])
        text.append(f"  {line_text(line, reader, line in m.all_marks)}")
    if m.keeps_all:
        text.append("  keep all")
    if m.having:
        text.append(f"  having {m.having.write(in_pattern([*m.lines, *m.keys]))}")
    for at, thing in enumerate(m.own_ones):
        text.append(f"  define {thing.name} = {thing.body.write(DefinitionReader(random, m, at, refuses))}")
    text.append("")
    library = ""
    if m.cut:
        library = "\n".join(text)
        names = [thing.name for thing in (*m.of_library, *m.functions, m.pattern) if thing in m.taken or thing is m.pattern]
        random.shuffle(names)
        at = random.randrange(len(names))
        text = [f'use {", ".join(some)} from "{LIBRARY}"' for some in (names[:at], names[at:]) if some]
        text += declared(m.own_values, m.own_functions, m.own_look, m.in_program, m.own_plain, m.own_only, number, [thing for thing in m.seen if thing in m.taken])
    text += [f"let {value.name} = {number[value]}" for value in m.below]
    for at, use in enumerate(m.uses):
        reader = Reader(random, [use.of], above=[*m.seen, *m.below, *m.uses[:at]], call="" if m.hidden else use.of.name, refuses=refuses if m.hidden else None)
        given = [(parameter, text_of) for parameter, text_of in [*([] if m.fixed else [(m.given, use.of.name)]), *([(m.second, m.second_is.name)] if m.second else [])]]
        given += [(value, use.arguments[value].write(reader)) for value in m.values if value in use.arguments]
        given += [(m.width, use.width)] if m.width else []
        if m.default:  # It stands last in the header.
            given.sort(key=lambda one: one[0] in m.default)
        by_place = random.randrange(1, len(given) + 1) if given else 0
        tail = given[by_place:]
        random.shuffle(tail)
        text.append(f"table {use.name} = {m.pattern.name}({', '.join([one for _, one in given[:by_place]] + [f'{parameter.name}: {one}' for parameter, one in tail])})")
    last = m.uses[-1]
    text += ["", f"table {m.result.name}: each row of {last.name}"]
    of_last = SimpleNamespace(things=[*m.of_made, *m.handed_on, *m.own_ones])
    for at, line in enumerate(m.ends):
        reader = Reader(random, [of_last], m.ends[:at], [*m.seen, *m.below, *m.uses], call=last.name)
        text.append(f"  {line_text(line, reader)}")
    program = InFiles("\n".join(text))
    program.library = library
    return program


def numbers(m):
    """What each value is. No two are the same."""
    return {value: first + at for first, values in ((3, m.early), (30, m.later_values), (50, m.own_values), (300, m.below)) for at, value in enumerate(values)}


class DefinitionReader(Reader):
    """A definition of the pattern is about the table that is made, which whoever reads it calls like the pattern."""
    def __init__(self, random, m, at, refuses):
        # `keep all` hands on the definitions, too. Without it a table of rows has the series and the time, if there is one.
        tables = [use.of if m.keeps_all else SimpleNamespace(things=[m.sym, m.time] if use.of.timed and not m.grouped else []) for use in m.uses]
        super().__init__(random, tables, above=m.above, parameters=m.parameters, given=not m.fixed, call=m.pattern.name, refuses=refuses)
        self.its_own = [*(line for line in m.lines if line.kind == "line"), *m.keys, *m.own_ones[:at]]

    def meaning(self, name, before_dot):
        if not any(parameter.name == name for parameter in self.parameters) and (own := next((thing for thing in self.its_own if thing.name == name and (thing.kind == "row" or not before_dot)), None)):
            return own
        return super().meaning(name, before_dot)


def input_text(table, sym, time):
    lines = [f"input {table.name}"]
    for thing in table.things:
        if thing.kind == "column":
            lines.append(f"  {'series ' if thing is sym and time else 'time ' if thing is time else ''}{thing.name} : {'text' if thing is sym else 'instant' if thing is time else 'int'}")
    return lines


def line_text(line, to, mark=False):
    if line.kind == "found":
        return f"let {to.spell(line)} = last({line.rows.write(to)})"
    return f"{'hindsight ' if mark else ''}{'let ' if line.kind == 'let' else ''}{to.spell(line)} = {line.value.write(to)}"


def second_text(made):
    m = SimpleNamespace(**made)
    text = [*(f"let {value.only} = {number}" for value, number in numbers(m).items()), ""]
    # The inputs of the library stand first, as in both files together.
    inputs = [(m.look, m.look_sym, m.look_time), *((table, m.sym, m.time if table.timed else None) for table in m.in_library), (m.plain, None, None)]
    if m.cut:
        inputs += [(m.own_look, m.look_sym, m.look_time), *((table, m.sym, m.time if table.timed else None) for table in m.in_program), (m.own_plain, None, None)]
    for table, sym, time in inputs:
        names = {thing: thing.name for thing in (table, *table.things)}
        for thing in names:
            thing.name = thing.only
        text += [*input_text(table, sym, time), ""]
        for thing, name in names.items():
            thing.name = name
    for only, plain in ((m.only, m.plain), *([(m.own_only, m.own_plain)] if m.cut else [])):
        text += [f"table {only.only}: one group of {plain.only}", f"  {only.n.only} = count()", ""]
    for number, use in enumerate(m.uses):
        bodies = m.bodies[use.of]
        plain = Unfolded({m.second: m.second_is.only} if m.second else {}, bodies)
        stands_for = {parameter: f"({(use.arguments.get(parameter) or m.default[parameter]).write(plain)})" for parameter in m.values}
        stands_for |= {**({} if m.fixed else {m.given: use.of.only}), **({m.second: m.second_is.only} if m.second else {}), **({m.width: use.width} if m.width else {})}
        to = Unfolded(stands_for, bodies)
        kind = f"each row of {use.of.only}"
        if m.grouped:
            kind = f"each group of {use.of.only} by " + ", ".join(f"{key.only} = {key.value.write(to)}" for key in m.keys)
        text.append(f"table {use.only}: {kind}{f' where {m.where.write(to)}' if m.where else ''}")
        text += [f"  {line_text(line, to, line in m.marks[number])}" for line in m.lines]
        text += ["  keep all"] if m.keeps_all else []
        text += [f"  having {m.having.write(to)}"] if m.having else []
        text.append("")
    last = m.uses[-1]
    bodies = m.bodies[last.of]
    stands_for = {m.pattern: last.only, **({m.second: m.second_is.only} if m.second else {})}
    text.append(f"table {m.result.only}: each row of {last.only}")
    text += [f"  {line_text(line, Unfolded(stands_for, bodies))}" for line in m.ends]
    return "\n".join(text)


def without_names(core):
    """What the checker makes of a program, but for the names. Each is a place in a list, and these stay."""
    if isinstance(core, list):
        return [without_names(part) for part in core]
    return {key: without_names(value) for key, value in core.items() if key != "name"} if isinstance(core, dict) else core


WITH_ITSELF = "both sides are the same value"


def difference(first, second, words):
    """What is wrong with what the checker says of both texts, or nothing. `words` have to be in the refusal of the first."""
    if any(WITH_ITSELF in one.get("refused", "") for one in (first, second)):
        return None  # In one text two arguments are the same, and in the other they stand beside each other.
    if words:
        return None if any(one in first.get("refused", "") for one in words) else f"this has to be refused with {' or '.join(map(repr, words))}:\n  {first.get('refused', 'accepted')}"
    if "core" in first and "core" in second:
        a, b = without_names(first["core"]), without_names(second["core"])
        return None if a == b else f"another program than without names that meet:\n  {json.dumps(a)}\n  {json.dumps(b)}"
    if "core" in first or "core" in second:
        return f"only one of both texts is refused:\n  {first.get('refused', 'the first is accepted')}\n  {second.get('refused', 'the second is accepted')}"
    return None
