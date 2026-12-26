"""Tokens and parser of Sancho (sections 3 and 10 of the specification).

A program is read line by line. A line in the first column opens a declaration, a line
indented by two or three spaces belongs to it, and one indented by four or more continues
the line before. `parse` gives a `Program` of declarations whose expressions are `Node`s.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field


class SanchoError(Exception):
    """A mistake in a program: what is wrong, where, and what to write instead."""

    def __init__(self, message: str, where: Node | Token | None = None, hint: str | None = None):
        super().__init__(message)
        self.message, self.hint = message, hint
        self.line = getattr(where, "line", 0)
        self.column = getattr(where, "column", 0)
        self.file: str | None = None
        self.uses: list[tuple[str, str | None, int]] = []  # Definitions whose use led here: name, file, line.

    def __str__(self) -> str:
        file = f"{self.file}, " if self.file else ""
        place = f"{file}line {self.line}, column {self.column}: " if self.line else ""
        uses = "".join(f"\n    in {name}, used in {f'{used}, ' if used else ''}line {line}" for name, used, line in self.uses)
        return place + self.message + (f"\n    {self.hint}" if self.hint else "") + uses


DURATIONS = {"ns": 1, "us": 10**3, "ms": 10**6, "s": 10**9, "min": 60 * 10**9, "h": 3600 * 10**9}
PERIODS = {"day": (0, 1), "week": (0, 7), "month": (1, 0), "quarter": (3, 0), "year": (12, 0)}
PERIODS |= {name + "s": size for name, size in PERIODS.items()}
RESERVED = set("and or not if else otherwise is in like from after before through where within all of as "
               "true false missing present this".split())

TOKEN = re.compile(r'''(?P<space>[ ]+)|(?P<comment>--.*)
|(?P<instant>\d{4}-\d\d-\d\dT\d\d:\d\d(:\d\d(\.\d+)?)?(Z|[+-]\d\d:\d\d))|(?P<date>\d{4}-\d\d-\d\d)
|(?P<clock>\d\d:\d\d(:\d\d(\.\d+)?)?)|(?P<float>\d[\d_]*(\.\d+)?[eE][-+]?\d+)|(?P<decimal>\d[\d_]*\.\d+)|(?P<int>\d[\d_]*)
|(?P<text>"([^"\\]|\\["\\n])*")|(?P<name>[A-Za-z_][A-Za-z_0-9]*)|(?P<symbol>==|!=|<=|>=|[-+*/^()\[\],.:=<>?])''', re.X)


# What somebody writes who knows SQL or Python, and what to write here. `a b` is one sign or word after another.
CHOICE = "write `a if condition else b`"
GUESSES = {
    **dict.fromkeys(("desc", "descending"), "write `sort by size down`"), **dict.fromkeys(("asc", "ascending"), "upward needs no word: `sort by size`"),
    "< >": "unequal is `!=`", "!": "write `not`; unequal is `!=`", "&": "write `and`", "|": "write `or`; texts are joined by `concat(a, b)`",
    "* *": "a power is `x ^ 2`", "%": "write `mod(a, b)`", "/ /": "write `floor(a / b)`", "( *": "write `count()`", ": :": "a type is a function, as in `float(x)`",
    "'": "a text stands in double quotes", "“": "a text stands in plain double quotes", "`": "names need no quotes",
    ";": "a line ends without a mark", "#": "a comment begins with `--`", "in [": "write `x in (1, 2)`",
    **dict.fromkeys(("when", "then", "if", "?"), CHOICE), "between": "write `x from 1 through 2`", "not present": "write `x is missing`", "is not": "write `x is present`",
    "as of": "write `through ts`, or `before ts` without that instant", "until": "write `before ts`, or `through ts` with that instant",
    "as": "a name stands first, as in `name = value`, and a type is a function, as in `float(x)`",
    "over": "write `sum(size within sym)`, `sum(history of size)` or `sum(last 20 rows of size)`", "filter": "the condition stands inside: `count(where size > 1)`",
    "join": "a row looks into other tables by itself: `customers[id].name`, or `last(quotes of sym through ts)`",
    "union": "write `each row of trades or quotes`", "where": "a condition of a table stands on a line of its own",
    **dict.fromkeys(("second", "seconds", "sec", "minute", "minutes", "hour", "hours"), "write `5 s`, `5 min` or `5 h`"),
}
VALUES = {**dict.fromkeys(("null", "none", "nan", "na"), "write `missing`"), "true": "write `true`", "false": "write `false`"}
STARTS = {  # The first words of a line below a table
    "order by": "for the order of the result write `sort by size`; `order size` says how the rows follow each other", "sort": "write `sort by size`",
    "group by": "groups stand in the first line of a table: `table t: each group of trades by sym`", "limit": "for the first rows write `first 5 rows`",
    "select": "write a line for each column, such as `paid = price * size`, or `keep price, size`",
    **dict.fromkeys(("drop", "exclude"), "write `keep all except size`"),
}
LINES = "where keep having sort first define measure known expect key series time order".split()
PROGRAM = "a program is made of tables, such as `table t: each row of trades`, and indented lines below that give each row its values"
HEADER = "a table says first what one row of it is: `each row of trades`, `each group of trades by sym` or `one group of trades`"


def guess(found: str, before: str = "", after: str = "", hint: str | None = None) -> str | None:
    """What to write instead of a sign or a word, unless there is a hint of its own."""
    word = found.lower()
    if found != word and (word in RESERVED or word in LINES):
        return f"write `{word}` in small letters"
    return GUESSES.get(f"{word} {after}") or GUESSES.get(f"{before} {word}") or hint or GUESSES.get(word) or VALUES.get(word)


@dataclass
class Token:
    kind: str
    text: str
    line: int
    column: int


class Node:
    """A part of an expression: its kind, its place in the text, and fields that depend on the kind."""

    def __init__(self, kind: str, where: Token | Node, **fields):
        self.kind, self.line, self.column = kind, where.line, where.column
        self.__dict__.update(fields)

    def __repr__(self) -> str:
        fields = {k: v for k, v in self.__dict__.items() if k not in ("kind", "line", "column")}
        return f"{self.kind}({', '.join(f'{k}={v!r}' for k, v in fields.items())})"


@dataclass
class InputColumn:
    name: str
    type: Node
    role: str | None
    down: bool


@dataclass
class Input:
    name: str
    where: Token
    columns: list[InputColumn] = field(default_factory=list)
    known: Node | None = None
    definitions: list[Node] = field(default_factory=list)


@dataclass
class Table:
    name: str
    where: Token
    hindsight: bool
    header: Node
    parameters: list[tuple[str, Node | None]] | None = None  # Name and default, if it is a table with parameters.
    lines: list[Node] = field(default_factory=list)
    definitions: list[Node] = field(default_factory=list)


@dataclass
class Program:
    text: str
    functions: dict[str, Node] = field(default_factory=dict)
    inputs: dict[str, Input] = field(default_factory=dict)
    tables: dict[str, Table] = field(default_factory=dict)
    uses: list[Node] = field(default_factory=list)
    order: list[object] = field(default_factory=list)  # All declarations as in the text.


def tokenize(text: str, line: int) -> list[Token]:
    tokens, at = [], 0
    while at < len(text):
        match = TOKEN.match(text, at)
        if not match:
            place = Token("", "", line, at + 1)
            if text[at] == '"':
                raise SanchoError("this text does not end on its line", place, 'inside a text write \\" for a quotation mark')
            raise SanchoError(f"unexpected character {text[at]!r}", place, guess(text[at]))
        if match.lastgroup not in ("space", "comment"):
            tokens.append(Token(match.lastgroup, match.group(), line, at + 1))
        at = match.end()
    return tokens


def split_lines(text: str) -> list[tuple[bool, list[Token]]]:
    """The logical lines: whether each belongs to the declaration above, and its tokens."""
    lines = []
    for number, raw in enumerate(text.split("\n"), 1):
        if "\t" in raw:
            raise SanchoError("a tab", Token("", "", number, raw.index("\t") + 1), "indent with spaces")
        tokens = tokenize(raw, number)
        if not tokens:
            continue
        indent = tokens[0].column - 1
        if indent >= 4 and lines:
            lines[-1][1].extend(tokens)
        elif indent == 1:
            raise SanchoError("a line of a table is indented by two spaces", tokens[0])
        else:
            lines.append((indent > 0, tokens))
    return lines


class Parser:
    def __init__(self, tokens: list[Token], tables: set[str]):
        last = tokens[-1]
        self.tokens = [*tokens, Token("end", "", last.line, last.column + len(last.text))]
        self.at, self.tables = 0, tables

    # Tokens

    @property
    def token(self) -> Token:
        return self.tokens[self.at]

    def ahead(self, count: int = 1) -> Token:
        return self.tokens[min(self.at + count, len(self.tokens) - 1)]

    def sees(self, *texts: str) -> bool:
        return self.token.kind in ("name", "symbol") and self.token.text in texts

    def follows(self, *texts: str) -> bool:
        return self.ahead().kind in ("name", "symbol") and self.ahead().text in texts

    def take(self, *texts: str) -> Token | None:
        if not self.sees(*texts):
            return None
        self.at += 1
        return self.tokens[self.at - 1]

    def need(self, *texts: str, hint: str | None = None) -> Token:
        return self.take(*texts) or self.fail(f"expected {' or '.join(map(repr, texts))}, found {self.found()}", hint)

    def found(self) -> str:
        return repr(self.token.text) if self.token.kind != "end" else "the end of the line"

    def fail(self, message: str, hint: str | None = None):
        before = self.tokens[self.at - 1].text if self.at else ""
        raise SanchoError(message, self.token, guess(self.token.text, before, self.ahead().text, hint))

    def end(self) -> None:
        if self.token.kind != "end":
            self.fail(f"unexpected {self.found()}", "compare with `==`" if self.sees("=") else None)

    def is_name(self, count: int = 0) -> bool:
        token = self.ahead(count)
        return token.kind == "name" and token.text not in RESERVED

    def name(self, what: str = "a name") -> str:
        if not self.is_name():
            if self.token.kind == "name":
                self.fail(f"{self.token.text!r} is a word of the language and cannot be {what}", "choose another name")
            self.fail(f"expected {what}, found {self.found()}")
        self.at += 1
        return self.tokens[self.at - 1].text

    def names(self, what: str = "a name") -> list[str]:
        names = [self.name(what)]
        while self.take(","):
            names.append(self.name(what))
        return names

    # Expressions, from the weakest binding to the strongest

    def expression(self) -> Node:
        start, value = self.token, self.either()
        if self.take("if"):
            condition = self.either()
            self.need("else", hint="without another value write `else missing`")
            return Node("if", start, condition=condition, yes=value, no=self.expression())
        return value

    def either(self) -> Node:
        start, value = self.token, self.both()
        while self.take("or"):
            value = Node("or", start, left=value, right=self.both())
        return value

    def both(self) -> Node:
        start, value = self.token, self.negation()
        while self.take("and"):
            value = Node("and", start, left=value, right=self.negation())
        return value

    def negation(self) -> Node:
        start = self.token
        if self.take("not"):
            return Node("not", start, value=self.negation())
        return self.comparison()

    def comparison(self) -> Node:
        start, value = self.token, self.sum()
        if symbol := self.take("==", "!=", "<", "<=", ">", ">="):
            result = Node("compare", start, op=symbol.text, left=value, right=self.sum())
            if self.sees("==", "!=", "<", "<=", ">", ">="):
                self.fail("comparisons cannot be chained", "write `a < b and b < c`, or `b from a before c`")
            return result
        if self.sees("same") and self.follows("as"):
            self.at += 2
            return Node("same", start, left=value, right=self.sum())
        if self.take("is"):
            if self.token.text in ("null", "None"):
                self.fail(f"{self.token.text!r} is called missing here", "write `is missing`")
            return Node(self.need("missing", "present").text, start, value=value)
        if self.sees("from", "after", "before", "through"):
            lower, upper = self.bounds()
            return Node("between", start, value=value, lower=lower, upper=upper)
        negated = self.sees("not") and self.follows("in", "like") and self.take("not")
        if self.take("in"):
            if not self.sees("("):
                self.fail("`in` compares with a list of values",
                          "for rows of another table write `exists(T as r where r.x == x)` or `T[x] is present`")
            result = Node("in", start, value=value, members=self.bracketed())
        elif self.take("like"):
            result = Node("like", start, value=value, pattern=self.sum())
        else:
            if self.sees("="):
                self.fail("'=' defines a name", "compare with '=='")
            return value
        return Node("not", start, value=result) if negated else result

    def bounds(self) -> tuple[tuple[str, Node] | None, tuple[str, Node] | None]:
        lower = (word.text, self.sum()) if (word := self.take("from", "after")) else None
        upper = (word.text, self.sum()) if (word := self.take("before", "through")) else None
        return lower, upper

    def bracketed(self) -> list[Node]:
        self.need("(")
        values = [self.expression()]
        while self.take(","):
            values.append(self.expression())
        self.need(")")
        return values

    def sum(self) -> Node:
        start, value = self.token, self.product()
        while symbol := self.take("+", "-"):
            value = Node("arithmetic", start, op=symbol.text, left=value, right=self.product())
        return value

    def product(self) -> Node:
        start, value = self.token, self.unary()
        while symbol := self.take("*", "/"):
            value = Node("arithmetic", start, op=symbol.text, left=value, right=self.unary())
        return value

    def unary(self) -> Node:
        start = self.token
        if self.take("-"):
            return Node("minus", start, value=self.unary())
        value = self.filled()
        if self.take("^"):
            return Node("arithmetic", start, op="^", left=value, right=self.unary())
        return value

    def filled(self) -> Node:
        start, value = self.token, self.postfix()
        while self.take("otherwise"):
            minus = self.token
            other = Node("minus", minus, value=self.postfix()) if self.take("-") else self.postfix()
            value = Node("otherwise", start, left=value, right=other)
        return value

    def postfix(self) -> Node:
        start, value = self.token, self.primary()
        while self.take("."):
            value = Node("column", start, of=value, name=self.name("a column"), condition=None)
            if self.sees("(") and self.follows("where"):
                self.at += 2
                value.condition = self.expression()
                self.need(")")
        return value

    def primary(self) -> Node:
        token = self.token
        if token.kind in ("int", "decimal") and self.ahead().text in (*DURATIONS, *PERIODS):
            return self.quantity()
        if token.kind in ("int", "decimal", "float", "text", "date", "clock", "instant"):
            self.at += 1
            return Node("literal", token, type=token.kind, text=token.text)
        if word := self.take("true", "false"):
            return Node("literal", token, type="bool", text=word.text)
        if self.take("missing"):
            return Node("literal", token, type="missing", text="missing")
        if self.take("("):
            value = self.expression()
            self.need(")")
            return value
        if self.is_name() and token.text in self.tables and self.ahead().text in ("[", "of", "as"):
            return self.rows()
        if self.is_name() and self.follows("("):
            return self.call()
        if self.is_name():
            if token.text in ("last", "next", "history") and (self.ahead().kind == "int" or self.ahead().text in ("of", "up")):
                self.fail(f"`{token.text} … of` picks many rows and belongs into a function",
                          "for example `mean(last 20 rows of price)`, or `let recent = last 20 rows of this`")
            if self.ahead().text in ("[", "of"):
                self.fail(f"there is no table {token.text!r} above", "a table can only look into tables above it")
            self.at += 1
            return Node("name", token, name=token.text)
        self.fail(f"expected a value, found {self.found()}", "`this` stands after `of`, or in `this within k`" if self.sees("this") else None)

    def quantity(self) -> Node:
        token, unit = self.token, self.ahead().text
        self.at += 2
        number = token.text.replace("_", "")
        if unit in PERIODS:
            if token.kind != "int":
                raise SanchoError("a period is a whole number of days or months", token)
            months, days = PERIODS[unit]
            size = (int(number) * months, int(number) * days)
            return Node("literal", token, type="period", text=f"{token.text} {unit}", value=size)
        whole, _, digits = number.partition(".")
        value, rest = divmod(int(whole + digits) * DURATIONS[unit], 10 ** len(digits))
        if rest:
            raise SanchoError("a duration is a whole number of nanoseconds", token)
        return Node("literal", token, type="duration", text=f"{token.text} {unit}", value=value)

    # Rows of other tables

    def rows(self) -> Node:
        start, table = self.token, self.name("a table")
        if self.take("["):
            keys = [self.expression()]
            while self.take(","):
                keys.append(self.expression())
            self.need("]")
            return Node("lookup", start, table=table, keys=keys, cut=self.cut())
        keys, alias, condition = None, None, None
        if self.take("of"):
            keys = self.bracketed() if self.sees("(") else [self.postfix()]
        if self.take("as"):
            alias = self.name("a name for the row")
        cut = self.cut()
        if self.sees("where") and alias:
            self.at += 1
            condition = self.either()
        last = None
        if self.sees("last") and (self.sees_size(1) or self.ahead().text == "up"):
            last = self.last_rows()
        return Node("rows", start, table=table, keys=keys, alias=alias, cut=cut, condition=condition, last=last)

    def last_rows(self) -> tuple[Node, bool]:
        """The number of rows, and whether all of them must be there."""
        self.need("last")
        full = not self.up_to()
        count = self.size()
        self.need("rows", "row")
        return count, full

    def up_to(self) -> bool:
        if not self.take("up"):
            return False
        self.need("to")
        return True

    def size(self) -> Node:
        """A number or a length that is written out, or the name of a constant."""
        token = self.token
        if token.kind in ("int", "decimal"):
            if self.ahead().text in (*DURATIONS, *PERIODS):
                return self.quantity()
            self.at += 1
            return Node("literal", token, type=token.kind, text=token.text)
        if self.is_name():
            return Node("name", token, name=self.name())
        self.fail(f"expected a number, found {self.found()}")

    def sees_size(self, count: int = 0) -> bool:
        """A number, or a name before `rows` or `of`."""
        return self.ahead(count).kind in ("int", "decimal") or self.is_name(count) and self.ahead(count + 1).text in ("rows", "row", "of")

    def cut(self) -> list[tuple[str, Node]]:
        parts = []
        if self.sees("at"):
            self.at += 1
            parts.append(("at", self.sum()))
        else:
            parts.extend(part for part in self.bounds() if part)
        if self.sees("known") and self.follows("by"):
            self.at += 2
            parts.append(("known", self.sum()))
        return parts

    # Calls and windows

    def window(self) -> Node | None:
        """`last 20 rows of`, `last 5 min of`, `next …`, `history of`; or None if something else stands here."""
        start = self.token
        if self.sees("history") and self.follows("of"):
            self.at += 2
            return Node("window", start, way="history", rows=None, span=None, full=False)
        counted = self.sees_size(1) or self.sees("last") and self.follows("up")
        if not self.sees("last", "next") or not counted:
            return None
        way = self.need("last", "next").text
        up_to = self.up_to()
        size = self.size()
        if self.take("rows", "row"):
            self.need("of")
            return Node("window", start, way=way, rows=size, span=None, full=way == "last" and not up_to)
        if size.kind == "literal" and size.type not in ("duration", "period"):
            self.fail("expected a number of rows or a length of time",
                      f"for example `{way} 20 rows of price` or `{way} 10 min of price`")
        if up_to:
            self.fail("`up to` is for a number of rows", "a length of time takes what is there")
        self.need("of")
        return Node("window", start, way=way, rows=None, span=size, full=False)

    def peers(self) -> list[Node]:
        """What the rows have in common; nothing for `all`."""
        if self.take("all"):
            return []
        if self.sees("("):
            return self.bracketed()
        return [self.postfix()]

    def call(self) -> Node:
        start, function = self.token, self.name("a function")
        self.need("(")
        call = Node("call", start, function=function, arguments=[], options={}, distinct=False, down=False, window=None,
                    within=None, condition=None)
        if not self.sees(")") and not self.sees("where"):
            if self.sees("distinct") and (self.ahead().kind not in ("symbol", "end") or self.follows("(")):
                call.distinct = bool(self.take("distinct"))
            call.window = self.window()
            while True:
                if self.ahead().text == ":" and self.token.kind == "name":
                    option = self.name("an option")
                    self.need(":")
                    if option in call.options:
                        self.fail(f"{option!r} is given twice")
                    call.options[option] = self.expression()
                else:
                    if call.options:
                        self.fail("arguments with a name come last")
                    call.arguments.append(self.expression())
                if self.sees("down"):
                    call.down = bool(self.take("down"))
                if not self.take(","):
                    break
            if self.take("within"):
                if call.window:
                    self.fail("a call has a window or `within`, not both")
                call.within = self.peers()
        if self.take("where"):
            call.condition = self.expression()
        self.need(")")
        return call

    # Declarations

    def type(self) -> Node:
        start, name = self.token, self.name("a type")
        size, zone = None, None
        if self.take("("):
            digits = []
            for close in (",", ")"):
                if self.token.kind != "int":
                    self.fail("expected a number of digits", "for example decimal(12, 2)")
                digits.append(int(self.token.text))
                self.at += 1
                self.need(close)
            size = tuple(digits)
        if self.take("in"):
            if self.token.kind != "text" and not self.is_name():
                self.fail("expected a time zone", 'for example date in "America/New_York"')
            zone = self.primary()
        return Node("type", start, name=name, size=size, zone=zone, optional=bool(self.take("?")))

    def source(self) -> list[str | Node]:
        tables = [self.table_name()]
        while self.take("or"):
            tables.append(self.table_name())
        return tables

    def table_name(self) -> str | Node:
        token, name = self.token, self.name("a table")
        if name not in self.tables:
            raise SanchoError(f"there is no table {name!r} above", token, "a table can only be made from tables above it")
        return self.apply(token) if self.sees("(") else name

    def apply(self, name: Token) -> Node:
        """The use of a table with parameters, such as `bars(trades, 1 min)`."""
        first = self.at
        self.need("(")
        arguments, named = [], {}
        while True:
            if self.token.kind == "name" and self.ahead().text == ":":
                option = self.name("a parameter")
                if option in named:
                    raise SanchoError(f"{option!r} is given twice", name)
                self.need(":")
                named[option] = self.expression()
            else:
                if named:
                    self.fail("arguments with a name come last")
                arguments.append(self.expression())
            if not self.take(","):
                break
        self.need(")")
        words = [token.text for token in self.tokens[first + 1:self.at - 1]]
        text = re.sub(r" ([,:])", r"\1", " ".join(words))
        return Node("apply", name, name=name.text, arguments=arguments, named=named, text=f"{name.text}({text})")

    def header(self) -> Node:
        start = self.token
        if self.take("one"):
            self.need("group")
            self.need("of")
            header = Node("one", start, sources=self.source())
        else:
            self.take("each") or self.fail(f"expected 'each' or 'one', found {self.found()}", HEADER)
            kind = self.need("row", "group", "pair").text
            self.need("of")
            header = {"pair": self.pair, "group": self.group, "row": self.row}[kind](start)
        header.condition = self.expression() if self.take("where") else None
        return header

    def pair(self, start: Token) -> Node:
        sources, aliases = [self.table_name()], []
        self.need("as")
        aliases.append(self.name("a name for the row"))
        self.need(",")
        sources.append(self.table_name())
        self.need("as")
        aliases.append(self.name("a name for the row"))
        if aliases[0] == aliases[1]:
            raise SanchoError("the two rows of a pair need different names", start)
        return Node("pair", start, sources=sources, aliases=aliases)

    def group(self, start: Token) -> Node:
        header = Node("group", start, sources=self.source(), keys=[], split=None)
        self.need("by")
        while True:
            is_time = self.sees("time") and self.is_name(1) and bool(self.take("time"))
            token, name = self.token, self.name("a group key")
            if self.sees("("):
                self.fail("a group key that is calculated has a name", "write `by sym, start = floor(ts, 5 min)`")
            value = self.expression() if self.take("=") else None
            header.keys.append(Node("key", token, name=name, value=value, time=is_time))
            if not self.take(","):
                break
        if self.take("split"):
            self.need("when")
            header.split = self.expression()
        return header

    def row(self, start: Token) -> Node:
        header = Node("row", start, sources=self.source(), grid=None)
        if self.take(","):
            token, name = self.token, self.name("a name for the points")
            self.need("from")
            begin = self.sum()
            closed = self.need("before", "through").text == "through"
            stop = self.sum()
            self.need("every")
            header.grid = Node("grid", token, name=name, begin=begin, stop=stop, closed=closed, step=self.size())
        return header

    def line(self) -> Node:
        """One line of a table. A word of the language is a name here if `=` or `:` follows."""
        start = self.token
        plain = self.ahead().text not in ("=", ":")
        if self.take("where"):
            return Node("where", start, value=self.expression())
        if plain and self.take("let"):
            name = self.name()
            self.need("=")
            return Node("let", start, name=name, value=self.own_rows() or self.expression())
        if plain and self.take("having"):
            return Node("having", start, value=self.expression())
        if plain and self.sees("sort") and self.follows("by"):
            self.at += 2
            keys = [(self.expression(), bool(self.take("down")))]
            while self.take(","):
                keys.append((self.expression(), bool(self.take("down"))))
            return Node("sort", start, keys=keys)
        if self.sees("first") and self.sees_size(1):
            self.at += 1
            count = self.size()
            self.need("rows", "row")
            names = []
            if self.take("for"):
                self.need("each")
                names = self.names("a column")
            return Node("first", start, rows=count, names=names)
        if plain and self.take("known"):
            return Node("known", start, value=self.expression())
        if plain and self.sees("define", "measure") and self.is_name(1):
            return self.definition()
        if plain and self.take("expect"):
            return Node("expect", start, value=self.expression())
        hindsight = plain and bool(self.take("hindsight"))
        start, plain = self.token, self.ahead().text not in ("=", ":")
        if plain and self.take("keep"):
            return self.keep(start, hindsight)
        if plain and (hint := STARTS.get(f"{start.text} {self.ahead().text}".lower()) or STARTS.get(start.text.lower())):
            raise SanchoError(f"a table has no line {start.text!r}", start, hint)
        role = None
        if plain and self.sees("key", "series", "time", "order") and self.is_name(1):
            role = self.need("key", "series", "time", "order").text
        token, name = self.token, self.name("a column")
        stated = self.type() if self.take(":") else None
        if role:
            value = self.expression() if self.take("=") else None
            return Node("role", token, role=role, name=name, type=stated, value=value, down=bool(self.take("down")),
                        hindsight=hindsight)
        if not self.sees("="):
            raise SanchoError(f"expected '=' after {name!r}, found {self.found()}", self.token, guess(name, hint="a line of a table is `name = value`"))
        self.need("=")
        return Node("equation", token, name=name, type=stated, value=self.expression(), hindsight=hindsight)

    def definition(self) -> Node:
        """`define net = …` or `measure revenue = …`: a name that travels with the table."""
        word = self.need("define", "measure")
        token, name = self.token, self.name()
        self.need("=")
        return Node(word.text, token, name=name, value=self.expression())

    def keep(self, start: Token, hindsight: bool) -> Node:
        if self.sees("only") and self.is_name(1):
            self.at += 1
            if hindsight:
                self.fail("`keep only` picks columns and takes no mark")
            return Node("only", start, names=self.names("a column"))
        if self.take("all"):
            left_out = self.names("a column") if self.take("except") else []
            return Node("keep", start, names=None, left_out=left_out, hindsight=hindsight)
        return Node("keep", start, names=self.names("a column"), left_out=[], hindsight=hindsight)

    def own_rows(self) -> Node | None:
        """`last 20 rows of this`, `this within date`: rows of the table that is being made."""
        start = self.token
        if self.sees("this") and self.follows("within"):
            self.at += 2
            return Node("own", start, window=None, within=self.peers())
        before = self.at
        window = self.window() if self.sees("last", "next", "history") else None
        if window and self.take("this"):
            return Node("own", start, window=window, within=None)
        self.at = before
        return None


END_ORDER = {"having": 1, "sort": 2, "first": 3, "only": 4}


def parse(text: str, exported=None) -> Program:
    """`exported` gives the names of the tables in another file, for `use`."""
    program, current = Program(text), None
    names: dict[str, int] = {}
    outside: set[str] = set()
    for belongs, tokens in split_lines(text):
        own = {name for name, _ in current.parameters or []} if belongs and isinstance(current, Table) else set()
        parser = Parser(tokens, {*program.inputs, *program.tables, *outside, *own})
        start = tokens[0]
        if belongs:
            if current is None:
                raise SanchoError("this line belongs to no table", start, "the first line of a declaration is not indented")
            if isinstance(current, Input):
                input_line(parser, current)
            else:
                table_line(parser, current)
        elif parser.sees("use") and (parser.ahead().kind == "text" or parser.is_name(1)):
            use = use_line(parser)
            if program.order:
                raise SanchoError("`use` stands above everything else", start)
            program.uses.append(use)
            if exported is not None:
                outside |= exported(use)
        else:
            current = declaration(parser, program, names)
        parser.end()
    for table in program.inputs.values():
        if not table.columns:
            raise SanchoError(f"the input {table.name} has no columns", table.where)
    return program


def use_line(parser: Parser) -> Node:
    start = parser.need("use")
    names = None
    if parser.token.kind != "text":
        names = parser.names()
        parser.need("from")
    if parser.token.kind != "text":
        parser.fail("expected a file", 'for example use "market.sancho"')
    parser.at += 1
    return Node("use", start, names=names, file=parser.tokens[parser.at - 1].text[1:-1])


def declaration(parser: Parser, program: Program, names: dict[str, int]) -> Input | Table | None:
    hindsight = bool(parser.take("hindsight"))
    kinds = ("table",) if hindsight else ("let", "parameter", "function", "input", "table")
    of_table = parser.token.text in LINES or parser.follows("=")
    word = parser.need(*kinds, hint="the lines of a table are indented by two spaces" if of_table else PROGRAM)
    token, name = parser.token, parser.name()
    if name in names:
        raise SanchoError(f"{name!r} is already defined in line {names[name]}", token, "choose another name")
    names[name] = token.line
    current = None
    if word.text == "let":
        parser.need("=")
        result = Node("constant", token, name=name, value=parser.expression())
    elif word.text == "parameter":
        parser.need(":")
        stated = parser.type()
        result = Node("parameter", token, name=name, type=stated, value=parser.expression() if parser.take("=") else None)
    elif word.text == "function":
        parser.need("(")
        parameters = parser.names("a parameter")
        if len(set(parameters)) < len(parameters):
            raise SanchoError("two parameters have the same name", token)
        parser.need(")")
        parser.need("=")
        result = program.functions[name] = Node("function", token, name=name, parameters=parameters, body=parser.expression())
    elif word.text == "input":
        result = current = program.inputs[name] = Input(name, token)
    elif parser.take("="):  # table minutes = bars(trades, 1 min)
        source = parser.token
        if parser.sees("each", "one") and not parser.follows("("):
            parser.fail("a colon stands before the rows of a table", f"write `table {name}: {source.text} …`")
        made = parser.table_name()
        if not isinstance(made, Node):
            raise SanchoError("this gives a table a second name", source, "write `table NAME: each row of …`, or use a table with parameters")
        if hindsight:
            raise SanchoError("the mark `hindsight` stands where the table is defined", token)
        result = program.tables[name] = Table(name, token, False, made)
    else:
        parameters = None
        if parser.take("("):
            parameters = []
            while True:
                parameter = parser.name("a parameter")
                parameters.append((parameter, parser.expression() if parser.take("=") else None))
                if not parser.take(","):
                    break
            parser.need(")")
            parser.tables = {*parser.tables, *(parameter for parameter, _ in parameters)}
        parser.need(":")
        result = current = program.tables[name] = Table(name, token, hindsight, parser.header(), parameters)
    program.order.append(result)
    return current


def table_line(parser: Parser, table: Table) -> None:
    line = parser.line()
    if line.kind in ("define", "measure"):
        table.definitions.append(line)
        return
    if table.definitions:
        raise SanchoError("this line comes too late", line, "`define` and `measure` stand at the end of a table")
    if table.lines:
        before = table.lines[-1].kind
        if END_ORDER.get(before, 0) > END_ORDER.get(line.kind, 0):
            raise SanchoError("this line comes too late", line,
                              "a table has its columns first, then `having`, `sort by`, `first`, `keep only`")
        if line.kind in ("sort", "first", "only") and before == line.kind:
            raise SanchoError("a table has this line once", line)
    table.lines.append(line)


def input_line(parser: Parser, table: Input) -> None:
    start = parser.token
    if parser.sees("define", "measure") and parser.ahead().text != ":":
        table.definitions.append(parser.definition())
        return
    if table.definitions:
        raise SanchoError("this line comes too late", start, "`define` and `measure` stand at the end of an input")
    if parser.sees("known") and parser.ahead().text != ":":
        parser.need("known")
        if table.known:
            raise SanchoError("an input has one `known`", start)
        table.known = parser.expression()
        return
    role = None
    if parser.sees("key", "series", "time", "order") and parser.ahead().text != ":":
        role = parser.need("key", "series", "time", "order").text
    token, name = parser.token, parser.name("a column")
    if any(name == column.name for column in table.columns):
        raise SanchoError(f"the column {name!r} is defined twice", token)
    parser.need(":")
    kind = parser.type()
    table.columns.append(InputColumn(name, kind, role, bool(parser.take("down"))))
