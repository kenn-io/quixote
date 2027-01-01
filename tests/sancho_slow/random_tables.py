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

    def other(self, parameter, table):
        return parameter

    def size(self, parameter, given):
        return parameter


class ByHand(Written):
    """The same for one table that is written out: `given` has what each parameter gets."""
    def __init__(self, row, given, outer=(), many=False):
        super().__init__(row, outer, many)
        self.given = given

    def inside(self, outer):
        return ByHand(self.row, self.given, outer, self.many)

    def line(self, name, is_column):
        return name if is_column else f"let_{name}"

    def parameter(self, name):
        return f"({self.given[name](Written(self.row))})"

    def other(self, parameter, table):
        return table

    def size(self, parameter, given):
        return given


class Lines(Maker):
    """Makes the lines of such a table. They read what is above them, the parameters, and the columns and definitions of the source."""
    def __init__(self, *arguments):
        super().__init__(*arguments)
        self.above, self.values, self.parameters = [], [], set()  # (name, kind, whether it is a column), (parameter, kind), all names of parameters
        self.members = False  # Whether what comes stands in an aggregate over the members of a group, which cannot read the lines.

    def atom(self, kind):
        pick = self.random.choice
        lines, values = [line for line in self.above if line[1] == kind and line[0] not in self.shared], [name for name, is_a in self.values if is_a == kind]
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


def from_rows(random, table, name, parameter, other, size):
    """What finds a row or rows of a second table, which is a parameter, and what reads them. Or a window along the rows of this one, whose size is one."""
    pick, way = random.choice, random.choice(["row", "rows", "window"])
    column, cut = pick(sorted(other.columns)), pick(["through", "before"])
    if way == "window":
        own = pick(sorted(table.columns))
        return None, lambda to: f"max(last up to {to.size(parameter, size)} rows of {to.column(own, True)})"

    def found(to):
        rows = f"{to.other(parameter, other.name)} of {to.column(table.series[0], False)} {cut} {to.column(table.time, False)}"
        return f"last({rows})" if way == "row" else rows
    return found, lambda to: f"{to.line(name, False)}.{column}" if way == "row" else f"max({to.line(name, False)}.{column})"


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
    spare = [name for name in names if name not in {name for name, _ in values} | defined]
    second_one = spare.pop() if spare and chance() < 0.4 else None  # A second table or a size, which is a parameter too.
    parameters = {source, *(name for name, _ in values), *([second_one] if second_one else [])}
    width = "width" if chance() < 0.5 else None

    lines = Lines(random, table, inputs, constants, functions)
    lines.made, lines.values, lines.parameters = defining.made, values, parameters
    groups = not second_one and chance() < 0.5
    own = [name for name in names if name not in parameters | defined and name not in (*table.keys, *table.series, table.time)]
    written = []  # Each line as (what stands before it, name, value, whether it is a column).
    for name in random.sample(own, min(len(own), pick([1, 2, 3, 4]))):
        kind, column = pick(["int", "float"]), chance() < 0.7
        written.append((name, lines.of_group(kind) if groups else lines.value(kind), column))
        lines.above.append((name, kind, column))
    if not any(column for *_, column in written):
        written.append(("only", (lambda to: "count()") if groups else (lambda to: "1"), True))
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
    more = None
    if second_one:
        other, size = pick(inputs), str(pick([1, 2, 5]))
        found, read = from_rows(random, table, "found", second_one, other, size)
        more = second_one, other.name if found else size
        written += [*([("found", found, False)] if found else []), ("read", read, True)]
    # The table defines something from its own columns at the end. The last table reads it.
    mine = [name for name, _, is_column in written if is_column]
    ending = None
    if chance() < 0.5 and len(rest := [name for name in names if name not in parameters | defined | {name for name, *_ in written} and name not in table.columns]) > 0:
        a, b, whole = pick(mine), pick(mine), chance() < 0.2
        ending = rest[0], lambda to: f"1 if {to.column(a, whole)} is present else 2 if {to.column(b, False)} is present else 3"
    # A default stands in the text of the pattern, and its names are columns of the table that is given.
    listed = [source, *([more[0]] if more else []), *([width] if width else []), *(name if name != default else f"{name} = {hides(uses[0][1][name], parameters)(Short(source))}" for name, _ in values)]
    first = [f"table {pattern}({', '.join(listed)}): {header(source, width or '7 s')}", *body(InPattern(source)), *([f"  define {ending[0]} = {ending[1](Short(pattern))}"] if ending else []), ""]
    # The pattern does not see what stands below it. If it did, some of its names would mean this.
    first += [f"let {name} = {pick(['-77', '1e6', 'true'])}" for name in random.sample(free, min(len(free), pick([0, 1, 2]))) if name not in defined | parameters]
    second = []
    for number, (name, given, wide) in enumerate(uses):
        order = [(source, table.name), *([more] if more else []), *([("width", wide)] if width else []), *((parameter, given[parameter](short)) for parameter, _ in values if parameter != default or number)]
        named = random.randrange(1, len(order) + 1)
        tail = order[named:]
        random.shuffle(tail)
        first.append(f"table {name} = {pattern}({', '.join([text for _, text in order[:named]] + [f'{parameter}: {text}' for parameter, text in tail])})")
        second += [f"table {name}: {header(table.name, wide if width else '7 s')}", *body(ByHand(table.name, given)), ""]
    if ending:  # Above the use stand lines that have the names of columns which the definition reads.
        last = uses[-1][0]
        others = [f"  let {name} = 'nothing'".replace("'", '"') for name in random.sample(mine, min(len(mine), pick([0, 1, 2]))) if name != ending[0]]
        of_last = [f"table result: each row of {last}", *others]
        first += ["", *of_last, f"  y_ = {pick([ending[0], f'{last}.{ending[0]}'])}"]
        second += [*of_last, f"  y_ = ({ending[1](Written(last))})"]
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


def has_to_be_refused(random, inputs, input_lines):
    """A program that is wrong because of a name in the text of the pattern, and what the message has to say."""
    pick = random.choice
    table = pick(inputs)
    series, time = table.series[0], table.time
    columns = [(name, kind.removesuffix("?")) for name, kind in table.columns.items() if name not in (series, time)]
    name, kind = pick(columns)
    if random.random() < 0.4:  # Another name in the same places, which has a meaning only below the pattern.
        name, below = pick([name for name in POOL if name not in table.columns]), True
    else:
        below = False
    rows, groups = "each row of T", f"each group of T by {series}"
    header, lines = pick([
        (rows, f"y = {name}"), (rows, f"y = {name} is present"), (rows, f"let y = {name}\n  z = 1"), (rows, f"where {name} is present\n  y = 1"),
        (rows, f"y = prior({name})"), (rows, f"y = max(last up to 2 rows of {name})"), (rows, f"y = count(history of this where {name} is present)"),
        (rows, f"y = count(T as o through {time} where o.{series} same as {series} and {name} is present)"),
        (rows, f"y = count(T as {name} through {time} where {name} is present)"), (rows, f"y = 1 if {name} is present else 2"),
        (rows, f"y = greatest(1, 1 if {name} is missing else 2)"), (rows, f"keep all\n  define d = 1 if {name} is present else 2"),
        (rows, f"{name} = 1 if {name} is present else 2"), (groups, f"y = max({name})"), (groups, f"y = count(where {name} is present)"),
        (groups, f"where {name} is present\n  y = count()"), (groups, f"{name} = max({name})"),
        (f"{groups}, y = {name}", "z = count()"), (f"{groups}, y = 1 if {name} is present else 2", "z = count()"),
    ])
    value = f"let {name} = " + {"int": "2", "float": "2e0", "bool": "true", "text": '"A"'}.get(kind, "1")
    head, use, words = f"table made_of(T): {header}\n  {lines}", table.name, f"'{name}' is a value above and also a column of '"
    way = random.random()
    if way < 0.1:
        head = f"table made_of(T, v = {name}): each row of T\n  y = v"
    elif way < 0.25:  # What is given has columns of the source, and a definition is about the table that is made.
        below, value = False, "let nobody = 1"
        head, use, words = "table made_of(T, v): each row of T\n  keep all\n  define d = 1 if v is present else 2", f"{table.name}, {pick(columns)[0]}", "'v' is made from columns of the source here"
    if way > 0.9:  # In `both.x`, `both` can be a table above with one row, or a row that the given table defines.
        at = next(at for at, line in enumerate(input_lines) if line == f"input {table.name}")
        end = next((n for n in range(at, len(input_lines)) if not input_lines[n]), len(input_lines))
        its = [*input_lines[:end], f"  define both = last({table.name} of {series} through {time})", *input_lines[end:]]
        lines = pick([f"y = both.{time}", f"y = prior(both.{time})", f"let y = 1\n  z = both.{time} is present", f"keep all\n  define d = both.{time}", f"where both.{time} is present\n  y = 1"])
        head, above = f"table made_of(T): each row of T\n  {lines}", f"table both: one group of {table.name}\n  {time} = max({time})"
        return "\n".join([*its, above, "", head, "", f"table made_0 = made_of({table.name})"]), f"'both' is a table above and also defined in '"
    if below:
        words = f"there is no '{name}'"
        if way > 0.8:  # A table with one row has columns without a lookup.
            head, value, words = "table made_of(T): each row of T\n  y = whole.n", f"table whole: one group of {table.name}\n  n = count()", "there is no 'whole' here"
        return "\n".join([*input_lines, head, "", value, "", f"table made_0 = made_of({use})"]), words
    return "\n".join([value, "", *input_lines, head, "", f"table made_0 = made_of({use})"]), words
