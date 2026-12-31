"""Random programs that ask something about the rows of another table, and whose names both tables have.

In a condition about `quotes` a name by itself is that of the current row. Whoever leaves out the name of the rows by mistake gets the same result for all of them,
so the checker refuses that. `has_to_be_refused` has the rule a second time, over the trees that the programs are made of:

    Each single condition in what is asked about the rows reads one of their columns, or has no name by itself that they have, too. A single condition is a comparison
    or a function that is true or false, wherever it stands, and a name where a condition stands. A name can also stand beside something about the rows, as in
    `near.open otherwise open`. And each argument of a function over the rows reads one of their columns, too.

A right program becomes a wrong one if a column loses the name of its rows. The checker has to say the same as this file about both.

**Whoever adds something to the language that can hold a condition adds it to `Maker`.**
"""
from __future__ import annotations

from types import SimpleNamespace

# `limit` is a value of the whole program, `fee` a line above, and `large` a definition. The quotes have columns and a definition with these names.
HEAD = """let limit = 3

function larger(x, y) = x if x > y else y
function positive(x) = x > 0
function both(x, y) = x and y
function chosen(c, x, y) = x if c else y
function sum_of(v, c) = sum(v where c)

input trades
  series sym : text
  time ts : instant
  size : int?
  price : int
  open : bool?
  venue : text
  halted : bool
  define large = size > 100

input quotes
  series sym : text
  time ts : instant
  size : int?
  bid : int
  open : bool?
  venue : text
  halted : bool
  limit : int
  fee : int
  define large = size > 100
  measure total = sum(bid)
"""
SHARED = {"int": ["size", "size", "limit", "fee"], "bool": ["open", "large", "halted"], "text": ["venue", "venue", "sym"]}
MISSING = ["size", "open", "large"]  # These can be.
# What looks along the rows of the trades, or finds rows by itself, has names of its own. No name in there can be meant for the quotes around it.
OF_ITS_OWN = ["(prior(1 if size is present else 2) otherwise 0)", "(prior(price if halted else 3) otherwise 0)", "(next(price if halted else 3) otherwise 0)",
              "max(history of (1 if size is present else 2))", "count(history of this where size > 100)",
              "sum(last up to 3 rows of (price if halted else 2))", "count(this within ts where size > 1)", "(max(size within ts) otherwise 1)", "count(quotes of sym as z through ts where z.size > size)"]
COLUMNS = ["size", "open", "large", "halted", "venue", "sym"]  # Those that `trades.` can stand in front of.


class Leaf:
    """A name or a value. `of` says whose it is: "theirs", "bare" for a name by itself that both tables have, or "other"."""
    parts, asks, here = (), False, True

    def __init__(self, kind, of, name):
        self.kind, self.of, self.name = kind, of, name
        self.missing = of != "other" and name in MISSING or name == "trades.size"

    def write(self, rows):
        return f"{rows}.{self.name}" if self.of == "theirs" else self.name


class Part:
    """`form` has a {} for each part. `asks` says that it is a comparison or a function that is true or false, `here` that no function makes it."""
    def __init__(self, op, kind, form, *parts, asks=False, missing=None, here=True):
        self.op, self.kind, self.form, self.parts, self.asks, self.here = op, kind, form, parts, asks, here
        self.missing = any(part.missing for part in parts) if missing is None else missing

    def write(self, rows):
        return self.form.format(*(part.write(rows) for part in self.parts))


class Called:
    """A function of the program. `body` is what it is written out, which is what counts, and `form` the call."""
    def __init__(self, form, parts, body):
        self.form, self.given, self.body = form, parts, body

    def write(self, rows):
        return self.form.format(*(part.write(rows) for part in self.given))


# --- The rule.

def written_out(part):
    return written_out(part.body) if isinstance(part, Called) else part


def leaves(part):
    part = written_out(part)
    return [part] if isinstance(part, Leaf) else [leaf for one in part.parts for leaf in leaves(one)]


def reads_rows(part):
    return any(leaf.of == "theirs" for leaf in leaves(part))


def single_conditions(part, asked, decides=True, beside=False, asker=None):
    """Each one with whether it decides, or else stands in a value, whether a name can stand there, and whether the text that asks it is no function."""
    part = written_out(part)
    op = getattr(part, "op", None)
    choice = op in ("otherwise", "if")
    if op in ("and", "or", "not"):
        for one in part.parts:
            yield from single_conditions(one, True, decides, False, part)
    elif choice:
        first, *others = part.parts
        truth = part.kind == "bool"  # Then its values are conditions as well. Those of a number are values.
        stays = decides and asked
        yield from single_conditions(first, truth or op == "if", stays, beside and op == "otherwise", part)
        for one in others:
            yield from single_conditions(one, truth, stays, beside or reads_rows(first), part)
    else:
        if asked or part.asks:
            yield part, decides and asked, beside, (asker if isinstance(part, Leaf) and asker else part).here
        for one in part.parts:
            yield from single_conditions(one, False, False, False, part)


def has_to_be_refused(conditions, arguments):
    """`conditions` and `arguments` are those of one function over the rows."""
    def same_for_all(part):
        return not reads_rows(part) and any(leaf.of == "bare" for leaf in leaves(part))

    for part in [*conditions, *arguments]:
        for one, decides, beside, here in single_conditions(part, part in conditions or part.kind == "bool"):
            if same_for_all(one) and not (beside and isinstance(one, Leaf)) and (decides or here):
                return True
    return any(same_for_all(part) for part in arguments if part.kind != "bool")


# --- The programs.

class Maker:
    def __init__(self, random, above, looks):
        self.random = random
        self.above = above  # Whether there are lines above, so that `fee` is one of them.
        self.looks = looks  # Whether something can look along the rows here, or find others.

    def leaf(self, kind):
        pick = self.random.choice
        name = pick(SHARED[kind])
        of = pick(["theirs", "theirs", "theirs", "bare", "other", "other"])
        if kind == "int" and self.looks and self.random.random() < 0.15:
            return Leaf(kind, "other", pick(OF_ITS_OWN))
        if of == "bare" and name == "fee" and not self.above:
            of = "theirs"
        if of == "other":
            name = pick({"int": ["1", "2", "30", "trades.size", "price"], "bool": ["(price > 2)", "(trades.size > 2 otherwise true)", "exists(quotes of sym through ts)"], "text": ['"N"', "trades.sym"]}[kind])
        return Leaf(kind, of, name)

    def number(self, depth=0):
        pick = self.random.choice
        way = pick(["leaf", "leaf", "sum", "abs", "greatest", "otherwise", "if", "if", "larger", "chosen"]) if depth < 3 else "leaf"
        if way == "sum":
            return Part(way, "int", "({} " + pick("+-*") + " {})", self.number(depth + 1), self.number(depth + 1))
        if way == "abs":
            return Part(way, "int", "abs({})", self.number(depth + 1))
        if way == "greatest":
            return Part(way, "int", pick(["greatest", "least"]) + "({}, {})", self.number(depth + 1), self.number(depth + 1))
        if way == "otherwise":
            return self.otherwise(self.number, depth)
        if way == "if":
            return Part(way, "int", "({1} if {0} else {2})", self.settled(depth + 1), self.number(depth + 1), self.number(depth + 1))
        if way == "larger":
            a, b = self.present(depth + 1), self.present(depth + 1)
            return self.called("larger({}, {})", (a, b), Part("if", "int", "", Part("compare", "bool", "", a, b, asks=True, here=False), a, b, here=False))
        if way == "chosen":
            c, a, b = self.settled(depth + 1), self.number(depth + 1), self.number(depth + 1)
            return self.called("chosen({}, {}, {})", (c, a, b), Part("if", "int", "", c, a, b, here=False))
        return self.leaf("int")

    @staticmethod
    def called(form, parts, body):
        made = Called(form, parts, body)
        made.kind, made.missing = body.kind, body.missing
        return made

    def otherwise(self, make, depth):
        """The first part has to be one that can be missing."""
        for _ in range(8):
            if (first := make(depth + 1)).missing:
                return Part("otherwise", first.kind, "({} otherwise {})", first, second := make(depth + 1), missing=second.missing)
        return first

    def present(self, depth):
        part = self.number(depth)
        return Part("otherwise", "int", "({} otherwise 0)", part, missing=False) if part.missing else part

    def settled(self, depth):
        """A condition that is never missing, as an `if` needs it."""
        part = self.condition(depth)
        return Part("otherwise", "bool", "({} otherwise {})", part, Leaf("bool", "other", self.random.choice(["true", "false"])), missing=False) if part.missing else part

    def condition(self, depth=0):
        pick = self.random.choice
        way = pick(["compare", "compare", "leaf", "and", "or", "not", "if", "otherwise", "otherwise", "present", "in", "text", "same", "of conditions", "positive", "both", "chosen"]) if depth < 3 else pick(["compare", "leaf"])
        one, two = self.condition, self.number
        if way == "compare":
            return Part(way, "bool", "({} " + pick(["<", ">", "==", "!=", ">="]) + " {})", two(depth + 1), two(depth + 1), asks=True)
        if way in ("and", "or"):
            return Part(way, "bool", "({} " + way + " {})", one(depth + 1), one(depth + 1))
        if way == "not":
            return Part(way, "bool", "(not {})", one(depth + 1))
        if way == "if":
            return Part(way, "bool", "({1} if {0} else {2})", self.settled(depth + 1), one(depth + 1), one(depth + 1))
        if way == "otherwise":
            return self.otherwise(one, depth)
        if way == "present":
            return Part(way, "bool", "({} is " + pick(["present", "missing"]) + ")", two(depth + 1), asks=True, missing=False)
        if way == "in":
            return Part(way, "bool", "({} in ({}, {}))", two(depth + 1), two(depth + 1), two(depth + 1), asks=True)
        if way == "text":
            return Part(way, "bool", pick(["({} == {})", "({} like {})", "starts_with({}, {})", "contains({}, {})"]), self.leaf("text"), self.leaf("text"), asks=True)
        if way == "same":
            return Part(way, "bool", "({} same as {})", two(depth + 1), two(depth + 1), asks=True, missing=False)
        if way == "of conditions":
            return Part(way, "bool", "({} " + pick(["==", "!="]) + " {})", one(depth + 1), one(depth + 1), asks=True)
        if way == "positive":
            x = two(depth + 1)
            return self.called("positive({})", (x,), Part("compare", "bool", "", x, Leaf("int", "other", "0"), asks=True, here=False))
        if way == "both":
            a, b = one(depth + 1), one(depth + 1)
            return self.called("both({}, {})", (a, b), Part("and", "bool", "", a, b, here=False))
        if way == "chosen":
            c, a, b = self.settled(depth + 1), one(depth + 1), one(depth + 1)
            return self.called("chosen({}, {}, {})", (c, a, b), Part("if", "bool", "", c, a, b, here=False))
        return self.leaf("bool")


def an_asked(random, maker, names):
    """A function over the rows: its text with `ROWS` for them, its conditions, and its arguments. `names` says whether there can be a name for them."""
    pick = random.choice
    form = pick(["count(ROWS where {})", "count(ROWS where {})", "sum({} where {})", "max({})", "time_mean({} where {})", "min({} where {})", "arg_max({}, {})", "arg_min({}, {} where {})", "last({!} where {})", "first({!})", "sum_of({}, {})",
                 *(["ROWS.total(where {})"] if names else [])])
    wheres = form.count("where {}") + form.startswith("sum_of")
    values = form.count("{}") + form.count("{!}") - wheres
    arguments = [maker.condition() if "{!}" in form else maker.number() for _ in range(values)]
    return SimpleNamespace(form=form.replace("{!}", "{}"), arguments=arguments, conditions=[maker.condition() for _ in range(wheres)])


def a_pair(random):
    """A right program, and the same where one column has lost the name of its rows, each with whether it has to be refused. There is none if nothing can lose it."""
    pick = random.choice
    place = pick(["line", "line", "let", "alias", "exists", "define", "define", "made"])
    maker = Maker(random, above=place != "define", looks=place in ("line", "let", "made"))
    if place in ("alias", "exists"):  # The condition of the rows themselves.
        asked = SimpleNamespace(form="", arguments=[], conditions=[maker.condition()])
    else:
        asked = an_asked(random, maker, names=place in ("line", "made"))
    roots = [*asked.arguments, *asked.conditions]
    every = [leaf for root in roots for leaf in leaves(root)]
    # Those that make it wrong get the name of the table, or are no name any more.
    while has_to_be_refused(asked.conditions, asked.arguments):
        if not (bare := [leaf for leaf in every if leaf.of == "bare"]):
            return None
        leaf = pick(bare)
        leaf.name, leaf.of = (f"trades.{leaf.name}" if leaf.name in COLUMNS else "4"), "other"

    def text():
        unnamed = place in ("define", "let")
        rows = "(quotes of sym through ts)" if unnamed else "near"
        if place in ("alias", "exists"):
            body = [f"  n = {'exists' if place == 'exists' else 'count'}(quotes of sym as near through ts where {asked.conditions[0].write('near')})"]
        else:
            value = asked.form.replace("count(ROWS where {})", "count(quotes of sym as near through ts where {})" if unnamed else "count(near where {})").replace("ROWS", rows)
            if value.startswith("count(quotes"):
                rows = "near"
            body = [f"  n = {value.format(*(root.write(rows) for root in roots))}"]
        if any("next(" in leaf.name for leaf in every):
            body[0] = body[0].replace("  n =", "  hindsight n =")
        above = ["  let near = quotes of sym through ts"] if place in ("line", "made") else []
        if place == "define":
            return "\n".join([HEAD, "table more: each row of trades", "  keep all", "", body[0].replace("  n =", "  define n ="), "", "table result: each row of more", "  m = n"]).replace("trades.", "more.")
        head = "table made(T): each row of T" if place == "made" else "table result: each row of trades"
        lines = "\n".join([head, "  fee = 5", *above, *body])
        return f"{HEAD}\n{lines.replace('trades.', 'T.')}\n\ntable result = made(trades)" if place == "made" else f"{HEAD}\n{lines}"

    right = text()
    can_lose = [leaf for leaf in every if leaf.of == "theirs" and (maker.above or leaf.name != "fee")]
    if not can_lose:
        return None
    pick(can_lose).of = "bare"
    return right, text(), has_to_be_refused(asked.conditions, asked.arguments)


def difference(test, refused):
    """What is wrong with what the checker says of a program that has to be refused or not, or nothing. A program can be refused for another reason, too."""
    words = test.get("refused", "")
    said = "' as well\n" in words
    if said == refused or (words and not said):
        return None
    return f"this has to be refused, because a condition says nothing about the rows, and it is not: {words or 'accepted'}" if refused else f"nothing is wrong with the names here:\n  {words}"
