"""Random programs with a table that has parameters. Each is there twice.

In the first text the names of the parameters, lines, rows, values and definitions come from one small pool, which has the names of the columns of the given tables
too. The second text says the same without parameters: each table is written out by hand, the columns of its source stand behind the name of that, and nothing else
has a name that could mean two things. The checker has to make the same of both.
"""
import copy

from sancho_slow.random_definitions import POOL, Maker, Short, Written, make_function


class InPattern(Short):
    """How the text of the table with parameters writes things. `table` is the parameter that stands for its source."""
    def line(self, name, is_column):
        return name

    def parameter(self, name):
        return name


class ByHand(Written):
    """The same for one table that is written out: `given` has what each parameter gets, and `lines` the names of those that are no columns."""
    def __init__(self, row, given, outer=(), many=False):
        super().__init__(row, outer, many)
        self.given = given

    def inside(self, outer):
        return ByHand(self.row, self.given, outer, self.many)

    def line(self, name, is_column):
        return name if is_column else f"let_{name}"

    def parameter(self, name):
        return f"({self.given[name](Written(self.row))})"


class Lines(Maker):
    """Makes the lines of such a table. They read what is above them, the parameters, and the columns and definitions of the source."""
    def __init__(self, *arguments):
        super().__init__(*arguments)
        self.above, self.values, self.parameters = [], [], set()  # (name, kind, whether it is a column), (parameter, kind), all names of parameters
        self.members = False  # Whether what comes stands in an aggregate over the members of a group, which cannot read the lines.

    def atom(self, kind):
        pick = self.random.choice
        lines, values = [line for line in self.above if line[1] == kind], [name for name, is_a in self.values if is_a == kind]
        way = pick(["line", "value", "value", "other", "other"])
        if way == "line" and lines and not self.members:
            name, _, is_column = pick(lines)
            return lambda to: to.line(name, is_column)
        if way == "value" and values:
            name = pick(values)
            return lambda to: to.parameter(name)
        found = super().atom(kind)
        return hides(found, self.taken()) if found else None

    def taken(self):
        return self.parameters | {name for name, *_ in self.above}

    def count(self, depth):
        # In a table the name of a row can be none of the names above it, and none of a parameter.
        self.rows = [name for name in POOL if name not in self.taken()]
        self.hidden = [name for name in self.rows if name in self.table.columns] or self.rows
        return super().count(depth)

    def of_group(self, kind):
        self.members = self.flat = True
        value = hides(self.measure_of(kind), self.taken())
        self.members = self.flat = False
        if (lines := [line for line in self.above if line[1] == kind]) and self.random.random() < 0.4:
            (name, _, is_column), sign = self.random.choice(lines), self.random.choice("+-*")
            return lambda to: f"{to.line(name, is_column)} {sign} ({value(to)})"
        return value


def hides(value, hidden):
    """The same where these names mean something else."""
    def text(to):
        to = copy.copy(to)
        to.hidden = to.hidden | hidden if hasattr(to, "hidden") else hidden
        return value(to)
    return text


def a_pair(random, inputs, input_lines):
    """A program in both texts. Every input needs a series and a time."""
    pick, chance = random.choice, random.random
    blocks = [block.split("\n") for block in "\n".join(input_lines).strip("\n").split("\n\n")]
    at = random.randrange(len(inputs))
    table = inputs[at]
    names = random.sample([name for name in POOL if name != "last"], len(POOL) - 1)
    # A value above that is also a column of the given table would be refused.
    free = [name for name in names if name not in table.columns]
    constants = [(free.pop(), pick(["int", "float"])) for _ in range(min(len(free), pick([0, 1, 2])))]
    numbers = {name: pick(["2", "-3"]) if kind == "int" else pick(["0.5e0", "4e0"]) for name, kind in constants}
    functions, above = [], []
    if free and chance() < 0.4:
        function, line = make_function(random, free.pop(), constants)
        functions.append(function)
        above.append(line)
    taken = {name for name, _ in constants} | {function.name for function in functions}
    defining = Maker(random, table, inputs[:at + 1], constants, functions)
    for _ in range(pick([0, 1, 2])):
        if len(defining.free) > 1:
            defining.define()
    blocks[at] += [f"  {'measure' if made.measure else 'define'} {made.name} = {made.body(Short(table.name))}" for made in defining.made]
    defined = {made.name for made in defining.made}
    names = [name for name in names if name not in taken]
    source, pattern = pick([["T"], names])[0], "made_of"
    names = [name for name in names if name != source]
    values = [(name, pick(["int", "float"])) for name in random.sample(names, min(len(names), pick([0, 1, 1, 2])))]
    parameters = {source, *(name for name, _ in values)}
    width = "width" if chance() < 0.5 else None

    lines = Lines(random, table, inputs, constants, functions)
    lines.made, lines.values, lines.parameters = defining.made, values, parameters
    groups = chance() < 0.5
    own = [name for name in names if name not in parameters | defined and name not in (*table.keys, *table.series, table.time)]
    written = []  # Each line as (what stands before it, name, value, whether it is a column).
    for name in random.sample(own, min(len(own), pick([1, 2, 3, 4]))):
        kind, column = pick(["int", "float"]), chance() < 0.7
        written.append((name, lines.of_group(kind) if groups else lines.value(kind), column))
        lines.above.append((name, kind, column))
    if not any(column for *_, column in written):
        written.append(("y_", (lambda to: "count()") if groups else (lambda to: "1"), True))
    for name, _ in values:  # A parameter has to stand somewhere.
        if not any(f"<{name}>" in value(Marked()) for _, value, _ in written):
            written.append((f"with_{name}", (lambda to, name=name: f"max({to.parameter(name)})") if groups else (lambda to, name=name: to.parameter(name)), True))

    def header(of, wide):
        series = ", ".join(table.series)
        return f"each group of {of} by {series}, start = floor({table.time}, {wide})" if groups else f"each row of {of}"

    def body(to):
        return [f"  {'' if is_column else 'let '}{to.line(name, is_column)} = {value(to)}" for name, value, is_column in written]

    arguments = Maker(random, table, inputs, constants, functions)
    arguments.made = [made for made in defining.made if not made.measure]
    arguments.flat, arguments.inside = groups, chance() < 0.7  # A parameter can stand in an aggregate, or in the condition of a count.
    arguments.rows = arguments.hidden = [name for name in POOL if name not in parameters]
    width = width if groups else None
    uses = []
    for number in range(pick([1, 1, 2])):
        given = {name: arguments.value(kind, 1) for name, kind in values}
        wide = pick(["1 min", "5 s", "1 h"])
        uses.append((f"made_{number}", given, wide))
    default = pick(values)[0] if values and chance() < 0.4 else None
    if default:  # It stands last, and the first table takes it.
        values = [value for value in values if value[0] != default] + [value for value in values if value[0] == default]
    short = Short(table.name)
    # A default stands in the text of the pattern, and its names are columns of the table that is given.
    listed = [source, *([width] if width else []), *(name if name != default else f"{name} = {hides(uses[0][1][name], parameters)(Short(source))}" for name, _ in values)]
    first = [f"table {pattern}({', '.join(listed)}): {header(source, width or '7 s')}", *body(InPattern(source)), ""]
    # The pattern does not see what stands below it. If it did, some of its names would mean this.
    first += [f"let {name} = {pick(['-77', '1e6', 'true'])}" for name in random.sample(free, min(len(free), pick([0, 1, 2]))) if name not in defined | parameters]
    second = []
    for number, (name, given, wide) in enumerate(uses):
        order = [(None, table.name), *([("width", wide)] if width else []), *((parameter, given[parameter](short)) for parameter, _ in values if parameter != default or number)]
        named = random.randrange(1, len(order) + 1)
        tail = order[named:]
        random.shuffle(tail)
        first.append(f"table {name} = {pattern}({', '.join([text for _, text in order[:named]] + [f'{parameter}: {text}' for parameter, text in tail])})")
        second += [f"table {name}: {header(table.name, wide if width else '7 s')}", *body(ByHand(table.name, given)), ""]
    texts = []
    for made, tables in ((True, first), (False, second)):
        values_above = [f"let {name if made else 'all_' + name} = {numbers[name]}" for name, _ in constants]
        its_blocks = ["\n".join(block if made else [line for line in block if not line.startswith(("  define ", "  measure "))]) for block in blocks]
        texts.append("\n".join([*values_above, *(above if made else []), "", "\n\n".join(its_blocks), "", *tables]).rstrip("\n"))
    return texts


class Marked(InPattern):
    """Only to see which parameters a value reads."""
    def __init__(self):
        super().__init__("?")

    def parameter(self, name):
        return f"<{name}>"
