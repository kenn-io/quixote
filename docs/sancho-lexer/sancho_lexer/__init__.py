# SPDX-License-Identifier: MIT
"""Colors for programs in Sancho, for Pygments.

Most words of Sancho mean something only in their place, and a column can have the same name: `time at : instant`, `last = price`.
So this reads tokens as src/sancho/syntax.cc does, and then decides for each word by its neighbors. Categories that Pygments does not
have, such as `Keyword.Role`, become a CSS class beside the usual one: `k k-Role`.
"""
import re

from pygments.lexer import Lexer
from pygments.token import Comment, Error, Keyword, Literal, Name, Number, Operator, Punctuation, String, Whitespace

ROW = Keyword.Declaration  # What a program is made of, and what one row is.
ROLE = Keyword.Role
TIME = Keyword.Time  # Which rows a row may see.
HINDSIGHT = Keyword.Hindsight
MISSING = Keyword.Missing  # Everything about missing values, also the `?` of a type.
DURATION = Number.Duration
TOGETHER = {ROW, TIME, MISSING, DURATION}  # `each group of`, `known by`, `is missing` and `5 min` are one piece each.

DECLARATIONS = {"use", "let", "parameter", "function", "input", "table"}
ROLES = {"key", "series", "order", "time"}
UNITS = {"ns", "us", "ms", "s", "min", "h", "day", "days", "week", "weeks", "month", "months", "quarter", "quarters", "year", "years"}
TYPES = {"bool", "int", "decimal", "float", "text", "date", "instant", "time_of_day", "duration", "period"}
# These cannot be names, wherever they stand.
RESERVED = {
    **dict.fromkeys(["from", "after", "before", "through"], TIME),
    **dict.fromkeys(["otherwise", "is", "missing", "present"], MISSING),
    **dict.fromkeys(["and", "or", "not", "if", "else", "in", "like"], Operator.Word),
    **dict.fromkeys(["where", "within", "all", "of", "as"], Keyword),
    **dict.fromkeys(["true", "false"], Keyword.Constant),
    "this": Name.Builtin.Pseudo,
}

_TOKEN = re.compile(r"""
    (?P<comment>--.*)
  | (?P<space>[ \r]+)
  | (?P<moment>(?:\d{4}-\d\d-\d\d|\d\d:\d\d)[\dA-Za-z_\-+:.]*)
  | (?P<number>\d[\d_]*(?P<fraction>\.\d+)?(?P<exponent>[eE][+-]?\d+)?)
  | (?P<text>"(?:[^"\\]|\\["\\n])*")
  | (?P<name>[A-Za-z_][A-Za-z0-9_]*)
  | (?P<operator>==|!=|<=|>=|[-+*/^<>=])
  | (?P<sign>[()\[\],.:?])
  | (?P<unknown>.)
""", re.VERBOSE | re.DOTALL)
_CATEGORY = {"comment": Comment.Single, "space": Whitespace, "moment": Literal.Date, "number": Number.Integer, "text": String.Double,
             "name": Name, "operator": Operator, "sign": Punctuation, "unknown": Error}


class _Token:
    def __init__(self, kind: str, text: str, at: int = -1):
        self.kind, self.text, self.at, self.category = kind, text, at, _CATEGORY.get(kind)


_NONE = _Token("none", "")


class _Line:
    """The words of a declaration, or of one line that belongs to it, with the lines that continue it."""

    def __init__(self, belongs: bool):
        self.belongs, self.words = belongs, []

    def __getitem__(self, i: int) -> _Token:
        return self.words[i] if 0 <= i < len(self.words) else _NONE

    def mark(self, category, first: int, count: int = 1):
        for word in self.words[first:first + count]:
            word.category = category

    def ends_value(self, i: int) -> bool:
        """Two values never stand side by side. So a word directly after one belongs to the language."""
        t = self[i]
        return t.text in (")", "]", "?", "missing", "present") or t.kind in ("number", "moment", "text") or (
            t.kind == "name" and (t.category in Name or t.category in (DURATION, Keyword.Constant, Keyword.Type)))


class SanchoLexer(Lexer):
    name = "Sancho"
    aliases = ["sancho"]
    filenames = ["*.sancho"]

    def get_tokens_unprocessed(self, text):
        tokens, line, inside, at = [], _Line(False), "", 0
        for physical in re.findall(r"[^\n]*\n|[^\n]+", text):
            found = []
            for m in _TOKEN.finditer(physical.removesuffix("\n")):
                found.append(_Token(m.lastgroup, m[0], at + m.start()))
                if m["fraction"] or m["exponent"]:
                    found[-1].category = Number.Float
            words = [t for t in found if t.kind not in ("space", "comment")]
            indent = len(physical) - len(physical.lstrip(" "))
            if words:
                if indent < 4 or not line.words:
                    inside = _categorize(line, inside)
                    line = _Line(indent > 0)
                line.words += words
            tokens += found
            at += len(physical)
            if physical.endswith("\n"):
                tokens.append(_Token("space", "\n", at - 1))
        _categorize(line, inside)

        i = 0
        while i < len(tokens):
            t, end = tokens[i], i + 1
            while t.category in TOGETHER and end < len(tokens):
                gap = tokens[end].kind == "space" and tokens[end].text != "\n"
                if end + gap >= len(tokens) or tokens[end + gap].category is not t.category:
                    break
                end += gap + 1
            if t.kind == "text":
                for m in re.finditer(r"\\.|[^\\]+", t.text):
                    yield t.at + m.start(), String.Escape if m[0][0] == "\\" else String.Double, m[0]
            else:
                yield t.at, t.category, "".join(part.text for part in tokens[i:end])
            i = end


def _categorize(line: _Line, inside: str) -> str:
    """Gives each word of a line its category, and returns the declaration that the next line can belong to."""
    if not line.words:
        return inside
    at = 0
    if line[0].text == "hindsight" and line[1].text not in ("=", ":"):
        line.mark(HINDSIGHT, 0)
        at = 1
    first, named = line[at].text, line[at + 1].text in ("=", ":")
    if not line.belongs:
        inside = first
        if first in DECLARATIONS:
            at = _declaration(line, at)
    elif named:  # At the beginning of a line every word before one of these signs is a name.
        line.mark(Name.Attribute, at)
        at += 1
    elif first in ROLES:
        line.mark(ROLE, at)
        if line[at + 2].text in ("=", ":"):
            line.mark(Name.Attribute, at + 1)
        at += 2
    elif first in ("let", "define", "measure"):
        line.mark(Keyword if first == "let" else ROW, at)
        line.mark(Name.Attribute, at + 1)
        at += 2
    elif first == "known":
        line.mark(TIME, at)
        at += 1
    elif first in ("keep", "expect", "having", "sort", "first"):
        line.mark(Keyword, at)
        at += 1
        if (first, line[at].text) in (("keep", "only"), ("keep", "all"), ("sort", "by")):
            line.mark(Keyword, at)
            at += 1
            if line[at - 1].text == "all" and line[at].text == "except":
                line.mark(Keyword, at)
    _expression(line, at, inside)
    return inside


def _declaration(line: _Line, at: int) -> int:
    """Returns where the names and values of the declaration begin."""
    word = line[at].text
    line.mark(Keyword if word == "let" else ROW, at)
    if word == "use":
        for i, t in enumerate(line.words):
            if t.text == "from":
                line.mark(ROW, i)
        return len(line.words)
    line.mark({"function": Name.Function, "input": Name.Class, "table": Name.Class}.get(word, Name.Attribute), at + 1)
    at += 2
    if word == "table":
        header = depth = 0
        for i in range(at, len(line.words)):
            depth += (line[i].text in ("(", "[")) - (line[i].text in (")", "]"))
            if line[i].text == ":" and not depth:
                header = i + 1
                break
        if header:
            _header(line, header)
    return at


def _header(line: _Line, at: int):
    """What one row is: `each row of T`, `each group of T by …`, `one group of T`, `each pair of T as a, U as b`."""
    if line[at].text in ("each", "one") and line[at + 1].text in ("row", "group", "pair") and line[at + 2].text == "of":
        line.mark(ROW, at, 3)
        at += 3
    keys, depth = False, 0
    for i in range(at, len(line.words)):
        word = line[i].text
        depth += (word in ("(", "[")) - (word in (")", "]"))
        if depth:
            continue
        if keys and line[i - 1].text in ("by", ","):
            timed = word == "time" and line[i + 1].kind == "name"
            if timed:
                line.mark(ROLE, i)
            if line[i + timed + 1].text == "=":
                line.mark(Name.Attribute, i + timed)
        elif word == "by" and line.ends_value(i - 1):
            line.mark(ROW, i)
            keys = True
        elif word == "or" and not keys and line[i - 2].text in ("of", "or"):
            line.mark(ROW, i)
        elif word == "split" and line[i + 1].text == "when":
            line.mark(ROW, i, 2)
        elif word == "every" and line.ends_value(i - 1):
            line.mark(TIME, i)


def _expression(line: _Line, start: int, inside: str):
    depth = 0
    for i in range(start, len(line.words)):
        word, before, after = line[i].text, line[i - 1], line[i + 1]
        depth += (word in ("(", "[")) - (word in (")", "]"))
        if word == "?":
            line.mark(MISSING, i)
        if line[i].kind != "name" or line[i].category is not Name or before.text == ".":
            continue
        if before.kind == "number" and word in UNITS:
            line.mark(DURATION, i - 1, 2)
        elif word in TYPES and before.text == ":" and not depth and line[i - 2].category is Name.Attribute:
            line.mark(Keyword.Type, i)
        elif word in RESERVED:
            line.mark(RESERVED[word], i)
        elif word == "known" and after.text == "by":
            line.mark(TIME, i, 2)
        elif word == "valid" and after.text in ("from", "after") and line.ends_value(i - 1):
            line.mark(TIME, i)
        elif word == "for" and after.text == "up" and line.ends_value(i - 1):
            line.mark(TIME, i, 3)
        elif word == "same" and after.text == "as":
            line.mark(Operator.Word, i, 2)
        elif word == "at" and line.ends_value(i - 1):
            line.mark(TIME, i)
        elif word in ("down", "row", "rows") and line.ends_value(i - 1):
            line.mark(Keyword, i)
        elif word == "for" and after.text == "each":
            line.mark(Keyword, i, 2)
        elif word in ("last", "next") and (after.kind == "number" or after.text == "up" or line[i + 2].text in ("rows", "row", "of")):
            line.mark(Keyword, i, 3 if after.text == "up" else 1)
        elif word == "history" and after.text == "of" or word == "distinct" and (after.kind in ("name", "number") or after.text == "("):
            line.mark(Keyword, i)
        elif after.text == "(":
            line.mark(Name.Function, i)
        elif after.text == ":" and depth:
            line.mark(Name.Label, i)  # An option, such as `weight:`.
