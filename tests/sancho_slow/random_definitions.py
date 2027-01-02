"""Random programs whose definitions, measures and functions meet other names. Each is there twice.

In the first text the names of rows, values, definitions, functions and parameters come from one small pool, which has the names of the columns too. The second
text says the same without definitions and functions: they are written out in brackets, the columns stand behind the name of their row, and no name is there twice.
The checker has to make the same of both. If a name in a body gets its meaning only where the body is used, the first text means something else.
"""
import copy
import itertools

POOL = ["price", "size", "last", "x_y", "fee", "cost", "flag", "note", "near", "q", "id", "top"]  # The first are columns of many tables.


class Short:
    """How the body of a definition writes things in the first text."""
    hidden = frozenset()  # Names that mean something else here, so a column with one of them needs the name of its table.
    theirs = frozenset()  # Those of the rows that a condition around this is about.

    def __init__(self, table):
        self.table = table

    def column(self, name, whole):
        return f"{self.table}.{name}" if whole or name in self.hidden else name

    def of_row(self, name):
        return name

    def constant(self, name):
        return name

    def use(self, made, whole, condition):
        name = f"{self.table}.{made.name}" if whole or made.name in self.hidden else made.name
        return f"{name}(where {condition(self)})" if condition else name

    def call(self, function, arguments):
        return f"{function.name}({', '.join(argument(self) for argument in arguments)})"

    def conditions(self, own):
        return f" where {own(self)}" if own else ""

    def beside(self, names):
        """The same in a comparison about this row alone, in the condition of rows that have these names, too. By itself such a name is refused."""
        other = copy.copy(self)
        other.hidden = self.hidden | names
        return other

    def about(self, names):
        """The same in a comparison about rows that have these names. In there an `if` can ask about this row alone."""
        other = copy.copy(self)
        other.theirs = self.theirs | names
        return other

    def asking(self):
        return self.beside(self.theirs) if self.theirs else self


class Written:
    """The same in the second text, for the row or the rows called `row`. `outer` are the conditions that the uses around it have."""
    rows = itertools.count()

    def __init__(self, row, outer=(), many=False):
        self.row, self.outer, self.many = row, outer, many

    def column(self, name, whole):
        return f"{self.row}.{name}"

    def of_row(self, name):
        return f"row_{next(self.rows)}"

    def constant(self, name):
        return f"all_{name}"

    def use(self, made, whole, condition):
        plain = self.inside(())
        return f"({made.body(self.inside((*([lambda _: condition(plain)] if condition else []), *self.outer)) if made.measure else plain)})"

    def inside(self, outer):
        """The same with these conditions around it."""
        return Written(self.row, outer, self.many)

    def call(self, function, arguments):
        given = [f"({argument(self)})" for argument in arguments]
        return f"({function.body(given, self)})"

    def beside(self, names):
        return self

    about = beside

    def asking(self):
        return self

    def parameter(self, name):  # Only of tables with parameters, see random_tables.py. Here to find out what a value reads.
        return f"{self.row}.{name}"

    def line(self, name, is_column):
        return name

    def conditions(self, own):
        all_of_them = [*([own] if own else []), *self.outer]
        text = ""
        for one in all_of_them:
            text = f"({text}) and ({one(self)})" if text else one(self)
        return f" where {text}" if text else ""


class Named:
    def __init__(self, name, body, kind, measure=False, written=""):
        self.name, self.body, self.kind, self.measure = name, body, kind, measure
        self.counts, self.finds = " as " in written, "last(" in written  # What it looks for in other tables. Some places cannot have that yet.


def reads(value):
    return "?." in value(Written("?"))


class Maker:
    def __init__(self, random, table, others, constants, functions):
        self.random, self.table, self.others, self.constants, self.functions = random, table, others, constants, functions
        self.made, self.flat, self.inside = [], False, False  # In a measure no count of other rows can stand, and in the condition of one no lookup.
        self.shared = set()  # Names that a value with no name in front cannot have, because the rows that are looked at have them, too.
        self.theirs = set()  # The same for what an `if` asks.
        self.hidden = [name for name in POOL if name in table.columns and name not in (*table.keys, *table.series)] or POOL  # The table of the use can hide these.
        self.rows = POOL  # Names for rows.
        self.free = [name for name in random.sample(POOL, len(POOL)) if name not in table.columns and name not in [c for c, _ in constants] and name not in [f.name for f in functions]]

    def columns(self, kind, table=None):
        return [name for name, is_a in (table or self.table).columns.items() if is_a == kind]

    def constant_of(self, kind):
        # A column of the table comes before a value for the whole program.
        return [name for name, is_a in self.constants if is_a == kind and name not in self.table.columns and name not in self.shared]

    def atom(self, kind):
        """A value of a row that is never missing."""
        pick, choices = self.random.choice, []
        if columns := self.columns(kind):
            column, whole = pick(columns), self.random.random() < 0.2
            choices += [lambda to: to.column(column, whole)] * 4
        if kind in ("int", "float") and (columns := self.columns(kind + "?")):
            optional, other = pick(columns), {"int": "0", "float": "2.5e0"}[kind]
            choices += [lambda to: f"({to.column(optional, False)} otherwise {other})"] * 2
        if constants := self.constant_of(kind):
            constant = pick(constants)
            choices += [lambda to: to.constant(constant)] * 2
        if defined := [made for made in self.made if made.kind == kind and not made.measure and not (made.counts and self.flat) and not ((made.counts or made.finds) and self.inside)]:
            made, whole_name = pick(defined), self.random.random() < 0.2
            choices += [lambda to: to.use(made, whole_name, None)] * 3
        if kind in ("int", "float"):
            number = {"int": pick(["1", "2", "-1"]), "float": pick(["1.5e0", "2e0"])}[kind]
            choices.append(lambda to: number)
        return pick(choices) if choices else None

    def value(self, kind, depth=0):
        random, pick = self.random, self.random.choice
        way = pick(["atom", "atom", "sum", "if", "call", "count", "row"]) if depth < 2 else "atom"
        if way == "sum" and kind in ("int", "float"):
            a, b, sign = self.value(kind, depth + 1), self.value(kind, depth + 1), pick("+-*")
            return lambda to: f"({a(to)}) {sign} ({b(to)})"
        if way == "if" and kind in ("int", "float"):
            a, b = self.value(kind, depth + 1), self.value(kind, depth + 1)
            before, self.shared = self.shared, self.shared | self.theirs
            condition = self.condition(depth + 1)
            self.shared = before
            return lambda to: f"({a(to)}) if {condition(to.asking())} else ({b(to)})"
        if way == "call" and (functions := [function for function in self.functions if function.kind == kind]):
            function = pick(functions)
            before, self.shared = self.shared, self.shared | self.theirs  # The second text has the function written out, so what it compares stands there.
            arguments = [self.value(kind, depth + 1), self.value(kind, depth + 1)]
            self.shared = before
            return lambda to: to.call(function, arguments)
        if way == "row" and not self.inside and (theirs := [(other, name) for other in self.others for name in (*self.columns(kind, other), *self.columns(kind + "?", other))]):
            (other, name), cut, none = pick(theirs), pick(["through", "before"]), {"int": "0", "float": "2.5e0"}[kind]
            return lambda to: f"(last({other.name} of {to.column(self.table.series[0], False)} {cut} {to.column(self.table.time, False)}).{name} otherwise {none})"
        if way == "count" and kind == "int" and not self.flat and not self.inside:
            self.inside = True
            count = self.count(depth)
            self.inside = False
            return count
        return self.atom(kind) or (lambda to: {"int": "3", "float": "3e0"}[kind])

    def count(self, depth):
        """How many rows of a table there are with a condition. They have a name of the pool there."""
        random = self.random
        other, name, cut = random.choice(self.others), random.choice(self.hidden if random.random() < 0.6 else self.rows), random.choice(["through", "before"])
        kind = random.choice(["int", "float"])
        theirs, sign = self.columns(kind, other), random.choice(["<", ">=", "=="])
        self.theirs = shared = {*other.columns, *POOL} if other is self.table else {*other.columns}
        ours = self.value(kind, depth + 1)
        self.shared = shared
        more = self.condition(depth + 1) if random.random() < 0.6 else None
        self.shared = self.theirs = set()
        their = random.choice(theirs) if theirs else None
        time, own_time = other.time, self.table.time

        def text(to):
            row = to.of_row(name)
            parts = [f"{row}.{their} {sign} ({ours(to.about(shared))})" if their else f"{row}.{time} is present", *([more(to.beside(shared))] if more else [])]
            return f"count({other.name} as {row} {cut} {to.column(own_time, False)} where {' and '.join(f'({part})' for part in parts)})"
        return text

    def condition(self, depth=0):
        kind, sign = self.random.choice(["int", "float"]), self.random.choice(["<", ">", "!="])
        a, b = self.atom(kind) or self.atom("int"), self.value(kind, depth + 1)
        if self.atom(kind) is None:
            b = self.value("int", depth + 1)
        return lambda to: f"({a(to)}) {sign} ({b(to)})"

    def aggregate(self, kind):
        random = self.random
        name = random.choice(["sum", "max", "min", "count", "bare"] if kind == "int" else ["sum", "max", "mean"])
        value, own = self.value(kind, 1), self.condition(1) if random.random() < 0.4 else None
        if name != "bare" and not reads(value):  # Else nothing says in the second text which rows it is about.
            name, value = "count" if kind == "int" else "sum", lambda to: to.column(self.table.time, False)
            if kind == "float":
                return lambda to: f"float(count({value(to)}{to.conditions(own)}))"
        if name in ("count", "bare"):
            return lambda to: f"count({'' if name == 'count' or not getattr(to, 'many', False) else to.row}{f'{value(to)}' if name == 'count' else ''}{to.conditions(own)})".replace("( where", "(where")
        return lambda to: f"{name}({value(to)}{to.conditions(own)})"

    def measure_of(self, kind):
        random = self.random
        parts, signs = [], []
        for _ in range(random.choice([1, 2])):
            above = [made for made in self.made if made.measure and made.kind == kind]
            if above and random.random() < 0.6:
                made, whole, condition = random.choice(above), random.random() < 0.2, self.condition(1) if random.random() < 0.6 else None
                parts.append(lambda to, made=made, whole=whole, condition=condition: to.use(made, whole, condition))
            else:
                parts.append(self.aggregate(kind))
            signs.append(random.choice("+-*"))
        return lambda to: f"({parts[0](to)})" + "".join(f" {sign} ({part(to)})" for sign, part in zip(signs, parts[1:]))

    def define(self):
        measure, kind = self.random.random() < 0.4, self.random.choice(["int", "float"])
        name = next(name for name in reversed(self.free) if name != "last" or not measure)  # `last(where …)` is the function.
        self.free.remove(name)
        self.flat = measure  # Else there would be an aggregate in another one.
        body = self.measure_of(kind) if measure else self.value(kind)
        self.flat = False
        self.made.append(Named(name, body, kind, measure, body(Written("?"))))


def make_function(random, name, constants):
    parameters = random.sample([p for p in POOL if p not in [c for c, _ in constants]], 2)
    kind, sign, twice = random.choice(["int", "float"]), random.choice("+-*"), random.random() < 0.4
    fitting = [constant for constant, is_a in constants if is_a == kind]
    constant = random.choice(fitting) if fitting and random.random() < 0.5 else None

    def body(given, to):
        text = f"{given[0]} {sign} {given[1]}"
        text = f"({text}) + {to.constant(constant)}" if constant else text
        return f"({text}) if {given[0]} > {given[1]} else {given[0]}" if twice else text
    return Named(name, body, kind), f"function {name}({', '.join(parameters)}) = {body(parameters, Short(None))}"


def a_pair(random, inputs, input_lines):
    """A program in both texts. Every input needs a series and a time."""
    pick = random.choice
    blocks = [block.split("\n") for block in "\n".join(input_lines).strip("\n").split("\n\n")]
    at = random.randrange(len(inputs))
    table = inputs[at]
    names = random.sample(POOL, len(POOL))
    constants = [(names.pop(), pick(["int", "float"])) for _ in range(pick([0, 1, 2]))]
    numbers = {name: pick(["2", "-3"]) if kind == "int" else pick(["0.5e0", "4e0"]) for name, kind in constants}
    functions, above = [], []
    for _ in range(pick([0, 1, 1, 2])):
        function, line = make_function(random, next(name for name in names if name != "last"), constants)
        names.remove(function.name)
        functions.append(function)
        above.append(line)
    maker = Maker(random, table, inputs[:at + 1], constants, functions)
    for _ in range(pick([1, 2, 3, 4])):
        if len(maker.free) > 1:
            maker.define()
    short = Short(table.name)
    blocks[at] += [f"  {'measure' if made.measure else 'define'} {made.name} = {made.body(short)}" for made in maker.made]

    # The table that uses them. The lines above the use give names of the pool other meanings.
    source, handed_on = table.name, []
    if random.random() < 0.25:  # With a column of its own, which can have the name of a value for the whole program.
        source = "handed_on"
        new = pick([name for name in POOL if name not in table.columns and name not in [other.name for other in maker.made]])
        handed_on = [f"table handed_on: each row of {table.name}", "  keep all", f"  {new} = -7", ""]
    made, whole = pick(maker.made), random.random() < 0.2
    # `max(1)` does not say of which rows, and what looks for something itself is not supported yet for each of many.
    forms = ["group"] + ["many"] * (not made.finds) if made.measure else ["own", "own", "row"] + ["in a condition"] * (not made.counts and not made.finds) + ["group"] * (reads(made.body) and not made.counts) + ["many"] * (reads(made.body) and not made.counts and not made.finds)
    form = pick(forms)
    of = {"own": source, "group": source}.get(form, pick(inputs).name)
    of_table = next(t for t in inputs if t.name == (table.name if of == source else of))
    defined = [other.name for other in maker.made]
    taken = {*of_table.columns, *(defined if of in (source, table.name) else [])}
    row = pick([name for name in POOL if name not in taken] or ["row_of_it"])
    others = [name for name in POOL if name != row and name not in (*defined, *of_table.keys, *of_table.series)]
    hiding = [f"  {pick(['', 'let '])}{name} = {pick(['-1', '9e0', 'true'])}" for name in random.sample(others, min(len(others), pick([0, 2, 4, 6])))]
    series, time = of_table.series, of_table.time
    looks = f"of {series[0] if len(series) == 1 else '(' + ', '.join(series) + ')'} through {time}"
    maker.flat, maker.constants = True, []  # This condition stands in the table itself, where a line above can hide a value for the whole program.
    extra = maker.condition(1) if made.measure and random.random() < 0.5 else None

    def use(to, name):
        condition = f"(where {extra(to)})" if extra else ""
        return f"{name}{condition}"

    header = f"table result: each row of {of}"
    if form == "own":
        lines, first, second = [*hiding], f"{source}.{made.name}" if whole else made.name, f"({made.body(Written(source))})"
    elif form == "row":
        lines = [f"  let {row} = last({source} {looks})", f"  where {row} is present", *hiding]
        first, second = f"{row}.{made.name}", f"({made.body(Written(row))})"
    elif form == "in a condition":
        lines = [*hiding]
        first, second = (f"count({source} as {name} through {time} where ({text}) > 1)" for name, text in
                         ((row, f"{row}.{made.name}"), ("row_of_it", f"({made.body(Written('row_of_it'))})")))
    else:
        rows = row if form == "many" else source
        header = f"table result: each group of {source} by {', '.join(series)}" if form == "group" else header
        lines = [f"  let {row} = {source} {looks}"] if form == "many" else []
        lines += [] if form == "group" else hiding
        plain = Written(rows, many=form == "many")
        if made.measure:
            first = use(Qualified(rows), f"{rows}.{made.name}")
            second = f"({made.body(Written(rows, (extra,) if extra else (), form == 'many'))})"
        else:
            first, second = f"max({rows}.{made.name})", f"max({made.body(plain)})"
    texts = []
    for definitions, value in ((True, first), (False, second)):
        its_blocks = ["\n".join(block if definitions else [line for line in block if not line.startswith(("  define ", "  measure "))]) for block in blocks]
        values = [f"let {name if definitions else 'all_' + name} = {numbers[name]}" for name, _ in constants]
        texts.append("\n".join([*values, *(above if definitions else []), "", "\n\n".join(its_blocks), "", *handed_on, header, *lines, f"  y_ = {value}"]))
    return texts


class Qualified(Short):
    """A condition at a use, where a column needs the name of its rows and a definition too."""
    def column(self, name, whole):
        return f"{self.table}.{name}"

    def use(self, made, whole, condition):
        return super().use(made, True, condition)
