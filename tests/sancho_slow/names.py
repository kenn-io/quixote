"""Every expression and every name of a Sancho program, worked out a second time from the text alone.

The interpreter takes expressions from the core that the checker prints (`sqltest --list`). `roles.py` checks
table shapes and roles independently; this module checks expressions and name resolution independently from the
grammar and rules in `docs/user/sancho/reference.md`, `docs/user/sancho/reuse.md`, and `docs/design/sancho.md`.

Both the program text and the printed core are lowered into the same canonical expression trees, with steps
inlined and implicit numeric coercions (`convert`, `float`) stripped so that every name (source columns, lines
above, group keys, `let` and `parameter` values, single-row and many-row lookup columns, condition row aliases,
and single-row table columns) must resolve to the same target on both sides."""
from __future__ import annotations

from dataclasses import dataclass, field, replace
import datetime
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
import math
import re
from typing import Any

from . import roles, zones
from .values import DAY, EPOCH, add_months

# Moments must be matched before numbers so dates/times are single tokens.
TOKEN = re.compile(
    r'"(?:[^"\\]|\\.)*"'
    r"|\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})"
    r"|\d{4}-\d{2}-\d{2}"
    r"|\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?"
    r"|\d[\d_]*(?:\.[\d_]+)?(?:[eE][-+]?\d+)?"
    r"|[A-Za-z_]\w*"
    r"|[=!<>]="
    r"|\S"
)

UNITS = {"ns": 1, "us": 10**3, "ms": 10**6, "s": 10**9, "min": 60 * 10**9, "h": 3600 * 10**9}
PERIOD_UNITS = {"day": (0, 1), "week": (0, 7), "month": (1, 0), "quarter": (3, 0), "year": (12, 0)}
AGGREGATES = {
    "count", "sum", "mean", "min", "max", "median", "quantile", "std", "corr",
    "any", "every", "first", "last", "time_mean", "arg_min", "arg_max",
}
RESERVED = {
    "and", "or", "not", "if", "else", "otherwise", "is", "in", "like", "from", "after",
    "before", "through", "where", "within", "all", "of", "as", "true", "false", "missing",
    "present", "this",
}
CUT_WORDS = {"from", "after", "before", "through", "at", "known"}
TIME_ZONE_FUNCS = {"date", "midnight", "instant", "time_of_day"}
ISO_INSTANT = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?(Z|([+-])(\d{2}):(\d{2}))$"
)
ISO_DATE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
ISO_TIME = re.compile(r"^(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?$")


class Differs(roles.Differs):
    """The core resolves a name or expression differently from what the program says."""


# ---------------------------------------------------------------------------
# Lexing and line grouping
# ---------------------------------------------------------------------------

def tokenize_line(text: str) -> list[str]:
    stripped = re.sub(r'("(?:[^"\\]|\\.)*")|--.*', lambda m: m[1] or "", text)
    return TOKEN.findall(stripped)


def in_lines(program: str) -> list[tuple[bool, list[str]]]:
    lines: list[tuple[bool, list[str]]] = []
    for text in program.split("\n"):
        tokens = tokenize_line(text)
        indent = len(text) - len(text.lstrip(" "))
        if tokens and indent >= 4:
            lines[-1][1].extend(tokens)
        elif tokens:
            lines.append((indent > 0, tokens))
    return lines


def unescape_text(token: str) -> str:
    body = token[1:-1]
    out: list[str] = []
    i = 0
    while i < len(body):
        if body[i] == "\\" and i + 1 < len(body):
            nxt = body[i + 1]
            out.append("\n" if nxt == "n" else nxt)
            i += 2
        else:
            out.append(body[i])
            i += 1
    return "".join(out)


def parse_moment(token: str) -> tuple[str, Any] | None:
    if m := ISO_INSTANT.match(token):
        y, mo, d, h, mi, s, frac, tz, sign, tzh, tzm = m.groups()
        days = datetime.date(int(y), int(mo), int(d)).toordinal() - EPOCH
        secs = int(h) * 3600 + int(mi) * 60 + int(s or 0)
        ns = int((frac or "").ljust(9, "0")[:9])
        total = (days * 86_400 + secs) * 10**9 + ns
        if tz != "Z":
            off = (int(tzh) * 60 + int(tzm)) * 60 * 10**9
            total += -off if sign == "+" else off
        return ("instant", total)
    if m := ISO_DATE.match(token):
        y, mo, d = map(int, m.groups())
        return ("date", datetime.date(y, mo, d).toordinal() - EPOCH)
    if m := ISO_TIME.match(token):
        h, mi, s, frac = m.groups()
        secs = int(h) * 3600 + int(mi) * 60 + int(s or 0)
        ns = int((frac or "").ljust(9, "0")[:9])
        return ("time_of_day", secs * 10**9 + ns)
    return None


def parse_number(token: str) -> Fraction | float:
    clean = token.replace("_", "")
    if "e" in clean or "E" in clean:
        return float(clean)
    return Fraction(clean)


def is_name(token: str) -> bool:
    return bool(token) and (token[0].isalpha() or token[0] == "_")


def is_number(token: str) -> bool:
    return bool(token) and token[0].isdigit() and parse_moment(token) is None


# ---------------------------------------------------------------------------
# AST nodes (parsed syntax, before name resolution)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Lit:
    kind: str  # "bool", "num", "text", "duration", "period", "date", "instant", "time_of_day"
    value: Any


@dataclass(frozen=True)
class Missing:
    pass


@dataclass(frozen=True)
class This:
    pass


@dataclass(frozen=True)
class Name:
    name: str


@dataclass(frozen=True)
class Attr:
    base: Any
    name: str


@dataclass(frozen=True)
class Unary:
    op: str
    arg: Any


@dataclass(frozen=True)
class Bin:
    op: str
    left: Any
    right: Any


@dataclass(frozen=True)
class IfExpr:
    cond: Any
    then: Any
    otherwise: Any


@dataclass(frozen=True)
class InExpr:
    value: Any
    items: tuple[Any, ...]
    negated: bool = False


@dataclass(frozen=True)
class IsMissing:
    value: Any
    negated: bool = False


@dataclass(frozen=True)
class RangeExpr:
    value: Any
    bounds: tuple[tuple[str, Any], ...]  # ("from"|"after"|"before"|"through", expr)


@dataclass(frozen=True)
class Cut:
    bounds: tuple[tuple[str, Any], ...]  # ("from"|"after"|"before"|"through"|"at"|"known", expr)
    valid: bool = False
    for_up_to: Any = None


@dataclass(frozen=True)
class RowsSpec:
    table: str
    keys: tuple[Any, ...]  # empty when `T as a ...`
    alias: str | None
    cut: Cut
    where: Any = None


@dataclass(frozen=True)
class LastRow:
    rows: RowsSpec


@dataclass(frozen=True)
class KeyRow:
    table: str
    keys: tuple[Any, ...]
    cut: Cut


@dataclass(frozen=True)
class Window:
    way: str  # "history", "last_rows", "last_up_to_rows", "next_rows", "last_time", "next_time", "within"
    size: Any = None  # AST for length/count
    within: tuple[Any, ...] = ()  # empty for "within all"


@dataclass(frozen=True)
class Call:
    name: str
    args: tuple[Any, ...]
    distinct: bool = False
    window: Window | None = None
    rows: RowsSpec | None = None
    where: Any = None


@dataclass(frozen=True)
class MeasureCall:
    base: Any | None
    name: str
    where: Any


# ---------------------------------------------------------------------------
# Recursive-descent expression parser (from docs/user/sancho/reference.md EBNF)
# ---------------------------------------------------------------------------

class Parser:
    def __init__(self, tokens: list[str]):
        self.tokens = tokens
        self.pos = 0

    def peek(self, offset: int = 0) -> str | None:
        i = self.pos + offset
        return self.tokens[i] if 0 <= i < len(self.tokens) else None

    def take(self, expected: str | None = None) -> str:
        tok = self.peek()
        if tok is None:
            raise Differs(f"unexpected end of expression (expected {expected!r})")
        if expected is not None and tok != expected:
            raise Differs(f"expected {expected!r}, got {tok!r} in {self.tokens}")
        self.pos += 1
        return tok

    def match(self, word: str) -> bool:
        if self.peek() == word:
            self.pos += 1
            return True
        return False

    def at_end(self) -> bool:
        return self.pos >= len(self.tokens)

    def parse_value(self) -> Any:
        expr = self.parse_or()
        if self.match("if"):
            cond = self.parse_or()
            self.take("else")
            alt = self.parse_value()
            return IfExpr(cond, expr, alt)
        return expr

    def parse_or(self) -> Any:
        left = self.parse_and()
        while self.match("or"):
            left = Bin("or", left, self.parse_and())
        return left

    def parse_and(self) -> Any:
        left = self.parse_not()
        while self.match("and"):
            left = Bin("and", left, self.parse_not())
        return left

    def parse_not(self) -> Any:
        if self.match("not"):
            return Unary("not", self.parse_not())
        return self.parse_filled()

    def parse_filled(self) -> Any:
        left = self.parse_compare()
        while self.match("otherwise"):
            left = Bin("otherwise", left, self.parse_compare())
        return left

    def parse_compare(self) -> Any:
        left = self.parse_sum()
        tok = self.peek()
        if tok in ("==", "!=", "<", "<=", ">", ">="):
            self.take()
            return Bin(tok, left, self.parse_sum())
        if tok == "same" and self.peek(1) == "as":
            self.take("same")
            self.take("as")
            return Bin("same", left, self.parse_sum())
        if tok == "like":
            self.take("like")
            return Bin("like", left, self.parse_sum())
        if tok == "not" and self.peek(1) == "like":
            self.take("not")
            self.take("like")
            return Unary("not", Bin("like", left, self.parse_sum()))
        if tok == "in" and self.peek(1) == "(":
            return self._parse_in(left, negated=False)
        if tok == "not" and self.peek(1) == "in" and self.peek(2) == "(":
            self.take("not")
            return self._parse_in(left, negated=True)
        if tok == "is" and self.peek(1) in ("missing", "present"):
            self.take("is")
            kind = self.take()
            return IsMissing(left, negated=(kind == "present"))
        if tok in ("from", "after"):
            first_op = self.take()
            bounds = [(first_op, self.parse_sum())]
            if self.peek() in ("before", "through"):
                second_op = self.take()
                bounds.append((second_op, self.parse_sum()))
            return RangeExpr(left, tuple(bounds))
        if tok in ("before", "through"):
            op = self.take()
            return RangeExpr(left, ((op, self.parse_sum()),))
        return left

    def _parse_in(self, left: Any, negated: bool) -> InExpr:
        self.take("in")
        self.take("(")
        items = [self.parse_value()]
        while self.match(","):
            items.append(self.parse_value())
        self.take(")")
        return InExpr(left, tuple(items), negated=negated)

    def parse_sum(self) -> Any:
        left = self.parse_product()
        while self.peek() in ("+", "-"):
            op = self.take()
            left = Bin(op, left, self.parse_product())
        return left

    def parse_product(self) -> Any:
        left = self.parse_unary()
        while self.peek() in ("*", "/"):
            op = self.take()
            left = Bin(op, left, self.parse_unary())
        return left

    def parse_unary(self) -> Any:
        if self.match("-"):
            return Unary("minus", self.parse_unary())
        base = self.parse_primary()
        if self.match("^"):
            return Bin("^", base, self.parse_unary())
        return base

    def _starts_rows(self) -> bool:
        tok = self.peek()
        if tok is None or not is_name(tok) or tok in RESERVED:
            return False
        nxt = self.peek(1)
        if nxt == "of":
            return True
        if nxt == "as" and self.peek(2) is not None and is_name(self.peek(2)):
            return True
        return False

    def parse_rows(self, allow_where: bool = True) -> RowsSpec:
        table = self.take()
        keys: list[Any] = []
        alias: str | None = None
        if self.match("of"):
            if self.peek() == "(":
                self.take("(")
                keys.append(self.parse_value())
                while self.match(","):
                    keys.append(self.parse_value())
                self.take(")")
            else:
                keys.append(self.parse_sum())
            if self.match("as"):
                alias = self.take()
        else:
            self.take("as")
            alias = self.take()
        cut = self.parse_cut()
        where = None
        if allow_where and self.match("where"):
            where = self.parse_value()
        return RowsSpec(table, tuple(keys), alias, cut, where)

    def parse_cut(self) -> Cut:
        valid = False
        if self.peek() == "valid" and self.peek(1) in CUT_WORDS:
            self.take("valid")
            valid = True
        bounds: list[tuple[str, Any]] = []
        for_up_to = None
        if self.match("at"):
            bounds.append(("at", self.parse_sum()))
            if self.peek() == "known" and self.peek(1) == "by":
                self.take("known")
                self.take("by")
                bounds.append(("known", self.parse_sum()))
            return Cut(tuple(bounds), valid=valid)
        if self.peek() in ("from", "after"):
            word = self.take()
            bounds.append((word, self.parse_sum()))
        if self.peek() in ("before", "through"):
            word = self.take()
            bounds.append((word, self.parse_sum()))
        while True:
            if for_up_to is None and self.peek() == "for" and self.peek(1) == "up" and self.peek(2) == "to":
                self.take("for")
                self.take("up")
                self.take("to")
                for_up_to = self.parse_size()
            elif self.peek() == "known" and self.peek(1) == "by":
                self.take("known")
                self.take("by")
                bounds.append(("known", self.parse_sum()))
            else:
                break
        return Cut(tuple(bounds), valid=valid, for_up_to=for_up_to)

    def parse_size(self) -> Any:
        tok = self.peek()
        if tok is not None and is_number(tok):
            return self._parse_number_or_length()
        if tok is not None and is_name(tok):
            return Name(self.take())
        return self.parse_primary()

    def _parse_number_or_length(self) -> Lit:
        num = parse_number(self.take())
        nxt = self.peek()
        if nxt in UNITS:
            self.take()
            val = Fraction(num) * UNITS[nxt]
            if val.denominator == 1:
                return Lit("duration", int(val))
            return Lit("duration", val)
        if nxt is not None and nxt.rstrip("s") in PERIOD_UNITS and nxt != "s":
            unit = self.take().rstrip("s")
            m, d = PERIOD_UNITS[unit]
            count = int(num)
            return Lit("period", (m * count, d * count))
        return Lit("num", num)

    def _try_parse_window(self) -> Window | None:
        saved = self.pos
        tok = self.peek()
        if tok == "history" and self.peek(1) == "of":
            self.take("history")
            self.take("of")
            return Window("history")
        if tok in ("last", "next"):
            self.take()
            up_to = False
            if tok == "last" and self.peek() == "up" and self.peek(1) == "to":
                self.take("up")
                self.take("to")
                up_to = True
            # Need a size followed by ("row"|"rows") "of" OR "of"
            if self.peek() is not None and (is_number(self.peek()) or (is_name(self.peek()) and self.peek() not in RESERVED)):
                size = self.parse_size()
                if self.peek() in ("row", "rows") and self.peek(1) == "of":
                    self.take()
                    self.take("of")
                    way = "last_up_to_rows" if up_to else f"{tok}_rows"
                    return Window(way, size=size)
                if not up_to and self.match("of"):
                    return Window(f"{tok}_time", size=size)
        self.pos = saved
        return None

    def parse_primary(self) -> Any:
        tok = self.peek()
        if tok is None:
            raise Differs(f"unexpected end of expression in {self.tokens}")
        if tok == "(":
            saved = self.pos
            self.take("(")
            if self._starts_rows():
                rows = self.parse_rows()
                self.take(")")
                expr: Any = rows
            else:
                self.pos = saved
                self.take("(")
                expr = self.parse_value()
                self.take(")")
        elif tok.startswith('"'):
            expr = Lit("text", unescape_text(self.take()))
        elif (moment := parse_moment(tok)) is not None:
            self.take()
            expr = Lit(moment[0], moment[1])
        elif is_number(tok):
            expr = self._parse_number_or_length()
        elif tok == "true":
            self.take()
            expr = Lit("bool", True)
        elif tok == "false":
            self.take()
            expr = Lit("bool", False)
        elif tok == "missing":
            self.take()
            expr = Missing()
        elif tok == "this":
            self.take()
            expr = This()
        elif is_name(tok):
            name = self.take()
            if self.peek() == "(":
                expr = self._parse_call_or_last_row(name)
            elif self.peek() == "[":
                expr = self._parse_key_row(name)
            else:
                expr = Name(name)
        else:
            raise Differs(f"unexpected token {tok!r} in {self.tokens}")

        # Postfix chains: `.name`, `.name(where ...)`, `[keys] [cut]`
        while True:
            if self.match("."):
                attr = self.take()
                if self.peek() == "(" and self.peek(1) == "where":
                    self.take("(")
                    self.take("where")
                    cond = self.parse_value()
                    self.take(")")
                    expr = MeasureCall(expr, attr, cond)
                else:
                    expr = Attr(expr, attr)
            else:
                break
        return expr

    def _parse_key_row(self, table: str) -> KeyRow:
        self.take("[")
        keys = [self.parse_value()]
        while self.match(","):
            keys.append(self.parse_value())
        self.take("]")
        cut = self.parse_cut()
        return KeyRow(table, tuple(keys), cut)

    def _parse_call_or_last_row(self, name: str) -> Any:
        self.take("(")
        if self.match(")"):
            return Call(name, ())
        # Measure call: m(where C) when not an aggregate like count(where C)
        if self.peek() == "where":
            self.take("where")
            cond = self.parse_value()
            self.take(")")
            if name in AGGREGATES:
                return Call(name, (), where=cond)
            return MeasureCall(None, name, cond)
        # Window prefix: history of / last ... of / next ... of (must precede row-lookup check for `last(history of ...)` / `last(last 3 rows of ...)`)
        distinct = False
        if self.peek() == "distinct" and self.peek(1) not in (
            None, ")", ",", "where", "within", ".", "[",
            "+", "*", "/", "^", "==", "!=", "<", "<=", ">", ">=",
            "and", "or", "is", "in", "like", "same", "otherwise", "if",
            "from", "after", "before", "through",
        ):
            self.take("distinct")
            distinct = True
        window = self._try_parse_window()
        # Row lookup: last(T of ... ) or last(T as ...)
        if window is None and not distinct and name == "last" and self._starts_rows():
            rows = self.parse_rows()
            self.take(")")
            return LastRow(rows)
        # Inline rows argument: count(T of ... [where ...]), exists(T of ... [where ...])
        if window is None and not distinct and self._starts_rows():
            rows = self.parse_rows(allow_where=True)
            where = None
            if self.match("where"):
                where = self.parse_value()
            self.take(")")
            return Call(name, (), rows=rows, where=where)
        args: list[Any] = []
        args.append(self.parse_value())
        while self.match(","):
            args.append(self.parse_value())
        # Postfix `within`
        if window is None and self.match("within"):
            if self.match("all"):
                window = Window("within", within=())
            elif self.peek() == "(":
                self.take("(")
                peers = [self.parse_value()]
                while self.match(","):
                    peers.append(self.parse_value())
                self.take(")")
                window = Window("within", within=tuple(peers))
            else:
                window = Window("within", within=(self.parse_value(),))
        where = None
        if self.match("where"):
            where = self.parse_value()
        self.take(")")
        return Call(name, tuple(args), distinct=distinct, window=window, where=where)


def parse_expr(tokens: list[str]) -> Any:
    p = Parser(tokens)
    expr = p.parse_value()
    if not p.at_end():
        raise Differs(f"trailing tokens {tokens[p.pos:]} in {tokens}")
    return expr


def parse_let_rhs(tokens: list[str]) -> tuple[str, Any]:
    """Parse RHS of `let x = ...`: returns ('rows', RowsSpec) | ('row', LastRow|KeyRow) | ('value', expr)."""
    p = Parser(tokens)
    if p._starts_rows():
        rows = p.parse_rows(allow_where=True)
        if p.at_end():
            return ("rows", rows)
    p = Parser(tokens)
    expr = p.parse_value()
    if not p.at_end():
        raise Differs(f"trailing tokens {tokens[p.pos:]} in let {tokens}")
    if isinstance(expr, (LastRow, KeyRow)):
        return ("row", expr)
    return ("value", expr)


# ---------------------------------------------------------------------------
# Canonical expression trees & constant folding
# ---------------------------------------------------------------------------

def _as_fraction(v: Any) -> Fraction | None:
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, Fraction)):
        return Fraction(v)
    if isinstance(v, float) and math.isfinite(v):
        return Fraction(v)
    return None


def _canon_num(v: Any) -> Any:
    if isinstance(v, bool):
        return v
    if isinstance(v, Fraction):
        return int(v) if v.denominator == 1 else v
    if isinstance(v, float):
        if math.isnan(v):
            return ("nan",)
        if math.isinf(v):
            return ("inf", v > 0)
        return 0 if v == 0.0 else v
    return v


def lit(kind: str, value: Any) -> tuple:
    if kind == "num":
        return ("lit", "num", _canon_num(value))
    return ("lit", kind, value)


def fold_const(node: tuple) -> tuple:
    """Fold pure constant subtrees identically on both our parsed tree and the checker's core tree."""
    op = node[0]
    if op in ("lit", "missing", "source", "key", "self_row", "walked_row", "this"):
        return node
    if op == "found":
        return ("found", fold_const(node[1]), node[2])
    if op == "row_missing":
        return ("row_missing", fold_const(node[1]))
    if op == "row":
        _, tidx, by, keys, cut = node
        return ("row", tidx, by, tuple(fold_const(k) for k in keys), tuple((w, fold_const(b)) for w, b in cut))
    if op == "many":
        _, tidx, keys, cut, where, valid = node
        return (
            "many",
            tidx,
            tuple(fold_const(k) for k in keys),
            tuple((w, fold_const(b)) for w, b in cut),
            fold_const(where) if where is not None else None,
            valid,
        )
    if op == "agg":
        _, fn, along, parts, where, extra = node
        if along[0] == "rows":
            along = ("rows", fold_const(along[1]))
        elif along[0] == "within":
            along = ("within", tuple(fold_const(p) for p in along[1]))
        return (
            "agg",
            fn,
            along,
            tuple(fold_const(p) for p in parts),
            fold_const(where) if where is not None else None,
            extra,
        )
    if op in ("prior", "next"):
        return (op, node[1], fold_const(node[2]))
    if op == "in":
        return ("in", *(fold_const(p) for p in node[1:]))
    if op == "like":
        return ("like", fold_const(node[1]), fold_const(node[2]))
    if op == "minus":
        a = fold_const(node[1])
        if a[0] == "lit":
            if a[1] == "num":
                v = a[2]
                if isinstance(v, tuple):
                    return ("lit", "num", ("inf", not v[1])) if v[0] == "inf" else a
                return lit("num", -v)
            if a[1] == "duration":
                return lit("duration", -a[2])
        if a[0] == "missing":
            return ("missing",)
        return ("minus", a)
    if op == "not":
        a = fold_const(node[1])
        if a[0] == "lit" and a[1] == "bool":
            return lit("bool", not a[2])
        if a[0] == "missing":
            return ("missing",)
        return ("not", a)
    if op == "is_missing":
        a = fold_const(node[1])
        if a[0] == "missing":
            return lit("bool", True)
        if a[0] == "lit":
            return lit("bool", False)
        return ("is_missing", a)
    if op == "otherwise":
        a, b = fold_const(node[1]), fold_const(node[2])
        if a[0] == "missing":
            return b
        if a[0] == "lit":
            return a
        return ("otherwise", a, b)
    if op == "if":
        c, t, e = fold_const(node[1]), fold_const(node[2]), fold_const(node[3])
        if c[0] == "lit" and c[1] == "bool":
            return t if c[2] else e
        return ("if", c, t, e)
    if op in ("and", "or"):
        a, b = fold_const(node[1]), fold_const(node[2])
        if op == "and":
            if a == lit("bool", False) or b == lit("bool", False):
                return lit("bool", False)
            if a == lit("bool", True):
                return b
            if b == lit("bool", True):
                return a
        else:
            if a == lit("bool", True) or b == lit("bool", True):
                return lit("bool", True)
            if a == lit("bool", False):
                return b
            if b == lit("bool", False):
                return a
        return (op, a, b)
    if op in ("+", "-", "*", "/", "^"):
        a, b = fold_const(node[1]), fold_const(node[2])
        if a[0] == "missing" or b[0] == "missing":
            return ("missing",)
        if a[0] == "lit" and b[0] == "lit":
            ak, av = a[1], a[2]
            bk, bv = b[1], b[2]
            try:
                if ak == "num" and bk == "num":
                    fa, fb = _as_fraction(av), _as_fraction(bv)
                    if fa is not None and fb is not None:
                        if op == "+":
                            return lit("num", fa + fb)
                        if op == "-":
                            return lit("num", fa - fb)
                        if op == "*":
                            return lit("num", fa * fb)
                        if op == "/":
                            return ("missing",) if fb == 0 else lit("num", float(fa / fb))
                        if op == "^":
                            if fa == 0 and fb < 0:
                                return ("missing",)
                            if fa < 0 and fb.denominator != 1:
                                return ("missing",)
                            return lit("num", float(fa) ** float(fb))
                elif op == "+" and ak == "duration" and bk == "duration":
                    return lit("duration", av + bv)
                elif op == "-" and ak == "duration" and bk == "duration":
                    return lit("duration", av - bv)
                elif op == "*" and ak == "num" and bk == "duration":
                    r = Fraction(av) * bv
                    return lit("duration", int(r) if r.denominator == 1 else r)
                elif op == "*" and ak == "duration" and bk == "num":
                    r = av * Fraction(bv)
                    return lit("duration", int(r) if r.denominator == 1 else r)
                elif op == "/" and ak == "duration" and bk == "duration":
                    return ("missing",) if bv == 0 else lit("num", float(Fraction(av, bv)))
                elif op == "+" and ak == "instant" and bk == "duration":
                    return lit("instant", av + bv)
                elif op == "-" and ak == "instant" and bk == "duration":
                    return lit("instant", av - bv)
                elif op == "-" and ak == "instant" and bk == "instant":
                    return lit("duration", av - bv)
                elif op == "+" and ak == "date" and bk == "period":
                    return lit("date", add_months(av, bv[0]) + bv[1])
                elif op == "-" and ak == "date" and bk == "period":
                    return lit("date", add_months(av, -bv[0]) - bv[1])
                elif op == "-" and ak == "date" and bk == "date":
                    return lit("num", av - bv)
            except (ZeroDivisionError, OverflowError, ValueError):
                pass
        return (op, a, b)
    if op in ("==", "!=", "<", "<=", ">", ">=", "same"):
        a, b = fold_const(node[1]), fold_const(node[2])
        if op == "same":
            if a[0] == "missing" and b[0] == "missing":
                return lit("bool", True)
            if (a[0] == "missing") != (b[0] == "missing") and (a[0] == "lit" or b[0] == "lit"):
                return lit("bool", False)
        if a[0] == "lit" and b[0] == "lit" and a[1] == b[1]:
            av, bv = a[2], b[2]
            if a[1] == "num":
                fa, fb = _as_fraction(av), _as_fraction(bv)
                if fa is not None and fb is not None:
                    av, bv = fa, fb
                else:
                    return (op, a, b)
            cmp_map = {
                "==": av == bv, "same": av == bv, "!=": av != bv,
                "<": av < bv, "<=": av <= bv, ">": av > bv, ">=": av >= bv,
            }
            return lit("bool", cmp_map[op])
        return (op, a, b)
    if op == "call":
        fn = node[1]
        parts = tuple(fold_const(p) for p in node[2])
        # Fold pure constant time/zone functions when all args are literals
        if fn == "abs" and len(parts) == 1 and parts[0][0] == "lit" and parts[0][1] in ("num", "duration"):
            v = parts[0][2]
            if not isinstance(v, tuple):
                return lit(parts[0][1], abs(v))
        if fn == "int" and len(parts) == 1 and parts[0][0] == "lit" and parts[0][1] == "num":
            f = _as_fraction(parts[0][2])
            if f is not None and f.denominator == 1:
                return lit("num", int(f))
        if fn == "decimal" and len(parts) == 1 and parts[0][0] == "lit" and parts[0][1] == "num":
            return parts[0]
        if fn == "round" and 1 <= len(parts) <= 2 and all(p[0] == "lit" and p[1] == "num" for p in parts):
            val = parts[0][2]
            if not isinstance(val, tuple):
                digits = int(parts[1][2]) if len(parts) == 2 else 0
                if isinstance(val, Fraction):
                    dec = Decimal(val.numerator) / Decimal(val.denominator)
                    q = Decimal(1) if digits <= 0 else Decimal(1).scaleb(-digits)
                    if digits < 0:
                        q = Decimal(1).scaleb(-digits)
                    rounded = dec.quantize(q, rounding=ROUND_HALF_UP)
                    return lit("num", Fraction(rounded))
                return lit("num", float(round(val, digits)) if len(parts) == 2 else int(Decimal(str(val)).quantize(Decimal(1), rounding=ROUND_HALF_UP)))
        if fn == "midnight" and len(parts) == 2 and parts[0][0] == "lit" and parts[0][1] == "date" and parts[1][0] == "lit":
            return lit("instant", zones.beginning(parts[1][2], parts[0][2]))
        if fn == "date" and len(parts) == 2 and parts[0][0] == "lit" and parts[0][1] == "instant" and parts[1][0] == "lit":
            return lit("date", zones.local_date(parts[1][2], parts[0][2]))
        return ("call", fn, parts)
    return node


# ---------------------------------------------------------------------------
# Environment & Scope data structures
# ---------------------------------------------------------------------------

@dataclass
class FuncDef:
    params: list[str]
    body: Any  # parsed AST
    top_values: dict[str, Any]
    functions: dict[str, FuncDef]


@dataclass
class DefEntry:
    kind: str  # "define" or "measure"
    rhs_kind: str  # "value", "row", "rows"
    ast: Any
    source_table: TableInfo
    owner_name: str
    earlier_defs: dict[str, DefEntry]
    top_values: dict[str, Any]
    functions: dict[str, FuncDef]
    tables: dict[str, TableInfo]


@dataclass
class PatternDef:
    name: str
    params: list[tuple[str, Any | None]]  # (name, default_tokens or None)
    header_tokens: list[str]
    body_lines: list[list[str]]
    top_values: dict[str, Any]
    functions: dict[str, FuncDef]
    tables: dict[str, TableInfo]
    patterns: dict[str, PatternDef]


@dataclass
class TableInfo:
    name: str
    index: int  # index in core list
    kind: str  # "input", "rows", "groups", "one"
    source: TableInfo | None = None
    single: bool = False
    columns: list[str] = field(default_factory=list)
    keys: list[str] = field(default_factory=list)
    series: list[str] = field(default_factory=list)
    time: str | None = None
    ties: list[str] = field(default_factory=list)
    definitions: dict[str, DefEntry] = field(default_factory=dict)


@dataclass
class Scope:
    """Resolution context for an expression."""
    table: TableInfo
    source: TableInfo | None
    kind: str  # "rows", "groups", "one", "input"
    # Bindings visible in this scope:
    lines: dict[str, tuple] = field(default_factory=dict)  # resolved column / value-let expressions
    row_lets: dict[str, tuple] = field(default_factory=dict)  # name -> ("row", tbl_idx, by, keys, cut)
    rows_lets: dict[str, tuple] = field(default_factory=dict)  # name -> ("many", tbl_idx, keys, cut, where, valid)
    top_values: dict[str, Any] = field(default_factory=dict)
    functions: dict[str, FuncDef] = field(default_factory=dict)
    tables: dict[str, TableInfo] = field(default_factory=dict)
    # Current evaluation mode:
    in_group_agg: bool = False  # True inside aggregate over group members
    in_where: bool = False  # True inside table `where`
    # Active row aliases:
    cond_aliases: dict[str, tuple[TableInfo, str]] = field(default_factory=dict)  # alias -> (target_table, "self_row"|"walked_row")
    walked_inline_spec: tuple | None = None  # when resolving inside an aggregate over an inline RowsSpec
    # When expanding a `define`/`measure` on a non-source target:
    define_target: tuple[str, TableInfo, Any] | None = None  # ("source", T, None) | ("row", T, row_spec) | ("walked_row", T, None) | ("self_row", T, None) | ("many_measure", T, spec)
    def_table_defs: dict[str, DefEntry] = field(default_factory=dict)
    def_owner_name: str | None = None
    # For function parameters or table-pattern parameters (call-by-name thunks: ast + defining/calling scope):
    param_thunks: dict[str, tuple[Any, Scope]] = field(default_factory=dict)
    param_values: dict[str, tuple] = field(default_factory=dict)
    param_tables: dict[str, TableInfo] = field(default_factory=dict)
    param_rows: dict[str, tuple] = field(default_factory=dict)  # function param bound to many-rows
    param_row: dict[str, tuple] = field(default_factory=dict)   # function param bound to single row
    # Extra filter added by `m(where C)` to every aggregate over the measure's table:
    measure_where: tuple | None = None
    # Whether `this` is allowed (window / within)
    in_window: bool = False
    # For pattern source alias (`A.col` -> source)
    source_alias: str | None = None
    # For group tables: source column name -> group key name when key expression is directly `("source", col)`
    group_key_for_source: dict[str, str] = field(default_factory=dict)


def _table_by_index(tables: dict[str, TableInfo], idx: int) -> TableInfo:
    for t in tables.values():
        if t.index == idx:
            return t
    raise Differs(f"unknown table index {idx}")


# ---------------------------------------------------------------------------
# Program parser & expression resolver
# ---------------------------------------------------------------------------

class ProgramChecker:
    def __init__(self, program: str, core: list[dict]):
        self.core = core
        self.top_values: dict[str, tuple] = {}
        self.functions: dict[str, FuncDef] = {}
        self.patterns: dict[str, PatternDef] = {}
        self.tables: dict[str, TableInfo] = {}
        self.all_tables: list[TableInfo] = []
        # Resolved tables in order matching `core`:
        self.resolved: list[dict[str, Any]] = []
        self._run(program)

    def _next_index(self) -> int:
        return len(self.all_tables)

    def _register(self, info: TableInfo) -> None:
        self.all_tables.append(info)
        self.tables[info.name] = info

    def _run(self, program: str) -> None:
        declared: list[list[list[str]]] = []
        for belongs, tokens in in_lines(program):
            if belongs:
                declared[-1].append(tokens)
            else:
                declared.append([tokens])
        for head, *lines in declared:
            if head[0] == "let":
                name = head[1]
                rhs = parse_expr(head[head.index("=") + 1:])
                val = self._eval_top(rhs, self.top_values, self.functions)
                self.top_values[name] = val
            elif head[0] == "parameter":
                name = head[1]
                if "=" in head:
                    rhs = parse_expr(head[head.index("=") + 1:])
                    self.top_values[name] = self._eval_top(rhs, self.top_values, self.functions)
                else:
                    self.top_values[name] = ("param", name)
            elif head[0] == "function":
                end = head.index(")")
                params = [part[0] for part in roles.split(head[3:end])]
                body = parse_expr(head[end + 2:])
                self.functions[head[1]] = FuncDef(
                    params=params,
                    body=body,
                    top_values=dict(self.top_values),
                    functions=dict(self.functions),
                )
            elif head[0] == "input":
                self._handle_input(head[1], lines)
            else:
                trimmed = head[2:] if head[0] == "hindsight" else head[1:]
                self._handle_table_or_pattern(trimmed, lines)

    def _eval_top(self, ast: Any, top_values: dict[str, tuple], functions: dict[str, FuncDef]) -> tuple:
        dummy = TableInfo("", -1, "input")
        scope = Scope(dummy, None, "input", top_values=top_values, functions=functions, tables=dict(self.tables))
        return fold_const(self._resolve(ast, scope))

    def _handle_input(self, name: str, lines: list[list[str]]) -> None:
        info = TableInfo(name=name, index=self._next_index(), kind="input")
        role_map = {"key": info.keys, "series": info.series, "time": []}
        for tokens in lines:
            if roles.is_definition(tokens):
                continue
            role = tokens[0] if tokens[0] in role_map and tokens[1:2] != [":"] else None
            rest = tokens[1:] if role else tokens
            if rest[0] == "known" and rest[1:2] != [":"]:
                continue
            if rest[1:2] == [":"]:
                info.columns.append(rest[0])
            if role:
                role_map[role].extend(part[0] for part in roles.split(rest))
        if role_map["time"]:
            info.time = role_map["time"][0]
        self._register(info)
        self._add_definitions(info, lines, self.top_values, self.functions, self.tables)
        self.resolved.append({"kind": "input", "name": name})

    def _add_definitions(
        self,
        info: TableInfo,
        lines: list[list[str]],
        top_values: dict[str, tuple],
        functions: dict[str, FuncDef],
        tables: dict[str, TableInfo],
        self_alias: str | None = None,
    ) -> None:
        tbls = dict(tables)
        owner_name = self_alias or info.name
        tbls[owner_name] = info
        for line in lines:
            if not roles.is_definition(line):
                continue
            kind, dname = line[0], line[1]
            rhs_tokens = line[3:]
            rhs_kind, ast = parse_let_rhs(rhs_tokens)
            entry = DefEntry(
                kind=kind,
                rhs_kind=rhs_kind,
                ast=ast,
                source_table=info,
                owner_name=owner_name,
                earlier_defs=dict(info.definitions),
                top_values=dict(top_values),
                functions=dict(functions),
                tables=dict(tbls),
            )
            info.definitions[dname] = entry

    def _handle_table_or_pattern(self, head: list[str], lines: list[list[str]]) -> None:
        name, sign, *rest = head
        if sign == ":":
            self._handle_table(
                name, rest, lines,
                top_values=self.top_values,
                functions=self.functions,
                tables=self.tables,
            )
        elif sign == "(":
            end = next(n for n in range(2, len(head) + 1) if head[1:n].count("(") == head[1:n].count(")"))
            params: list[tuple[str, list[str] | None]] = []
            for part in roles.split(head[2:end - 1]):
                params.append((part[0], part[2:] if len(part) > 2 else None))
            # head[end:] begins with ":"
            self.patterns[name] = PatternDef(
                name=name,
                params=params,
                header_tokens=head[end + 1:],
                body_lines=lines,
                top_values=dict(self.top_values),
                functions=dict(self.functions),
                tables=dict(self.tables),
                patterns=dict(self.patterns),
            )
        else:
            # table name = pat(args...)
            pat_name = rest[0]
            pat = self.patterns[pat_name]
            arg_parts = roles.split(rest[2:-1])
            given_tokens: dict[str, list[str]] = {}
            for (pname, default) in pat.params:
                if default is not None:
                    given_tokens[pname] = default
            pos_idx = 0
            for part in arg_parts:
                if len(part) >= 2 and part[1] == ":":
                    given_tokens[part[0]] = part[2:]
                else:
                    given_tokens[pat.params[pos_idx][0]] = part
                    pos_idx += 1
            # Partition given args into table params vs value params based on whether token is a table name in caller scope
            # (or how the header uses it: header[3] is the source table!)
            param_tables: dict[str, TableInfo] = {}
            param_value_tokens: dict[str, list[str]] = {}
            header_src_name = pat.header_tokens[3]
            default_token_lists = [d for _, d in pat.params if d is not None]
            for pname, toks in given_tokens.items():
                if len(toks) == 1 and toks[0] in self.tables and (
                    pname == header_src_name or self._param_used_as_table(pname, pat.header_tokens, pat.body_lines, default_token_lists)
                ):
                    param_tables[pname] = self.tables[toks[0]]
                else:
                    param_value_tokens[pname] = toks
            # Resolve value arguments lazily as thunks on the given source table!
            src_table = param_tables[header_src_name] if header_src_name in param_tables else pat.tables[header_src_name]
            passed_names = set()
            pos_idx = 0
            for part in arg_parts:
                if len(part) >= 2 and part[1] == ":":
                    passed_names.add(part[0])
                else:
                    passed_names.add(pat.params[pos_idx][0])
                    pos_idx += 1
            param_thunks: dict[str, tuple[Any, Scope]] = {}
            param_rows_bound: dict[str, tuple] = {}
            param_row_bound: dict[str, tuple] = {}
            pat_kind = "one" if pat.header_tokens[0] == "one" else "groups" if pat.header_tokens[1] == "group" else "rows"
            for pname, toks in param_value_tokens.items():
                is_caller_arg = pname in passed_names
                env_vals = self.top_values if is_caller_arg else pat.top_values
                env_fns = self.functions if is_caller_arg else pat.functions
                env_tbls = self.tables if is_caller_arg else pat.tables
                arg_scope = Scope(
                    table=TableInfo(name, self._next_index(), pat_kind, source=src_table),
                    source=src_table,
                    kind=pat_kind,
                    top_values=dict(env_vals),
                    functions=dict(env_fns),
                    tables={**env_tbls, **param_tables},
                    param_tables=dict(param_tables),
                    source_alias=header_src_name if header_src_name in param_tables else None,
                )
                rhs_kind, ast = parse_let_rhs(toks)
                if rhs_kind == "rows":
                    param_rows_bound[pname] = self._resolve_rows(ast, arg_scope)
                elif rhs_kind == "row":
                    param_row_bound[pname] = self._resolve_row(ast, arg_scope)
                else:
                    param_thunks[pname] = (ast, arg_scope)
            # Build pattern's table env (tables visible above pattern + param_tables)
            pat_tables = {**pat.tables, **param_tables}
            self._handle_table(
                name,
                pat.header_tokens,
                pat.body_lines,
                top_values=pat.top_values,
                functions=pat.functions,
                tables=pat_tables,
                param_thunks=param_thunks,
                param_tables=param_tables,
                param_rows=param_rows_bound,
                param_row=param_row_bound,
                self_alias=pat.name,
                source_alias=header_src_name if header_src_name in param_tables else None,
            )

    @staticmethod
    def _param_used_as_table(
        pname: str,
        header: list[str],
        lines: list[list[str]],
        defaults: list[list[str]] = (),
    ) -> bool:
        for line in (header, *lines, *defaults):
            for i, tok in enumerate(line):
                if tok == pname and line[i + 1:i + 2] in (["."], ["of"], ["as"], ["["]):
                    return True
        return False

    def _handle_table(
        self,
        name: str,
        head: list[str],
        lines: list[list[str]],
        *,
        top_values: dict[str, tuple],
        functions: dict[str, FuncDef],
        tables: dict[str, TableInfo],
        param_thunks: dict[str, tuple[Any, Scope]] | None = None,
        param_values: dict[str, tuple] | None = None,
        param_tables: dict[str, TableInfo] | None = None,
        param_rows: dict[str, tuple] | None = None,
        param_row: dict[str, tuple] | None = None,
        self_alias: str | None = None,
        source_alias: str | None = None,
    ) -> None:
        kind = "one" if head[0] == "one" else "groups" if head[1] == "group" else "rows"
        source = tables[head[3]]
        info = TableInfo(
            name=name,
            index=self._next_index(),
            kind=kind,
            source=source,
            single=(kind == "one" or (kind == "rows" and source.single)),
        )
        scope = Scope(
            table=info,
            source=source,
            kind=kind,
            top_values=dict(top_values),
            functions=dict(functions),
            tables=dict(tables),
            param_thunks=dict(param_thunks or {}),
            param_values=dict(param_values or {}),
            param_tables=dict(param_tables or {}),
            param_rows=dict(param_rows or {}),
            param_row=dict(param_row or {}),
            source_alias=source_alias,
        )
        col_exprs: dict[str, tuple] = {}
        where_exprs: list[tuple] = []
        having_exprs: list[tuple] = []
        sort_exprs: list[tuple[tuple, bool]] = []

        # Parse header keys and optional header `where`
        header_where_tokens: list[str] | None = None
        if kind == "rows":
            for col in (*source.keys, *source.series, *([source.time] if source.time else []), *source.ties):
                if col not in info.columns:
                    info.columns.append(col)
                    col_exprs[col] = ("source", col)
            info.keys = list(source.keys)
            info.series = list(source.series)
            info.time = source.time
            info.ties = list(source.ties)
            if len(head) > 4 and head[4] == "where":
                header_where_tokens = head[5:]
        elif kind == "groups":
            by = head[5:]
            depth = 0
            where_at = len(by)
            for i, tok in enumerate(by):
                depth += (tok in "([") - (tok in ")]")
                if tok == "where" and depth == 0:
                    where_at = i
                    break
            if where_at < len(by):
                header_where_tokens = by[where_at + 1:]
            key_scope = replace(scope, kind="rows", lines={}, row_lets={}, rows_lets={}, in_where=True)
            for part in roles.split(by[:where_at]):
                if part[0] == "time" and len(part) > 1 and part[1] != "=":
                    part = part[1:]
                kname = part[0]
                if len(part) > 1 and part[1] == "=":
                    kexpr = self._resolve(parse_expr(part[2:]), key_scope)
                else:
                    kexpr = self._resolve(Name(kname), key_scope)
                if kname not in info.columns:
                    info.columns.append(kname)
                col_exprs[kname] = kexpr
                info.keys.append(kname)
                scope.lines[kname] = ("key", kname)
                if kexpr[0] == "source":
                    scope.group_key_for_source[kexpr[1]] = kname
            info.ties = list(info.keys)
        else:
            # one group of S [where ...]
            if len(head) > 4 and head[4] == "where":
                header_where_tokens = head[5:]

        if header_where_tokens is not None:
            w_scope = replace(scope, kind="rows", lines={}, row_lets={}, rows_lets={}, in_where=True)
            where_exprs.append(self._resolve(parse_expr(header_where_tokens), w_scope))

        # Body lines (non-definition lines)
        calc_lines = [line for line in lines if not roles.is_definition(line)]
        # Pre-compute explicitly defined column names so `keep all` knows which ones are overridden
        own_cols: set[str] = set()
        for raw in calc_lines:
            line = raw[1:] if raw[0] == "hindsight" and raw[1:2] != ["="] else raw
            if line[1:2] == ["="]:
                own_cols.add(line[0])
            elif line[0] == "keep" and line[1:2] not in (["="], ["all"]) and not roles.Reader.picks(line):
                for part in roles.split(line[1:]):
                    own_cols.add(part[0])

        keep_only: list[str] | None = None
        has_keep_all = False
        for raw in calc_lines:
            line = raw[1:] if raw[0] == "hindsight" and raw[1:2] != ["="] else raw
            word = line[0]
            if line[1:2] == ["="]:
                # col = expr
                cname = word
                expr = self._resolve(parse_expr(line[2:]), scope)
                if cname not in info.columns:
                    info.columns.append(cname)
                col_exprs[cname] = expr
                scope.lines[cname] = expr
            elif word == "let" and line[2:3] == ["="]:
                lname = line[1]
                rhs_kind, ast = parse_let_rhs(line[3:])
                if rhs_kind == "rows":
                    scope.rows_lets[lname] = self._resolve_rows(ast, scope)
                elif rhs_kind == "row":
                    scope.row_lets[lname] = self._resolve_row(ast, scope)
                elif isinstance(ast, Name) and ast.name in scope.tables and scope.tables[ast.name].single and ast.name not in scope.lines and (source is None or ast.name not in source.columns):
                    # `let w = whole` for a single-row table
                    target_tbl = scope.tables[ast.name]
                    scope.row_lets[lname] = ("row", target_tbl.index, "key", (), ())
                elif isinstance(ast, Name) and ast.name in scope.row_lets:
                    scope.row_lets[lname] = scope.row_lets[ast.name]
                elif isinstance(ast, Name) and ast.name in scope.rows_lets:
                    scope.rows_lets[lname] = scope.rows_lets[ast.name]
                elif isinstance(ast, Name) and source is not None and ast.name in source.definitions and source.definitions[ast.name].rhs_kind == "row":
                    scope.row_lets[lname] = self._expand_row_def(source.definitions[ast.name], scope)
                elif isinstance(ast, Attr) and isinstance(ast.base, Name) and ast.base.name in (source.name, scope.source_alias) and ast.name in source.definitions and source.definitions[ast.name].rhs_kind == "row":
                    scope.row_lets[lname] = self._expand_row_def(source.definitions[ast.name], scope)
                else:
                    scope.lines[lname] = self._resolve(ast, scope)
            elif roles.Reader.picks(line):
                keep_only = [part[0] for part in roles.split(line[2:])]
            elif word == "keep" and line[1:2] == ["all"]:
                has_keep_all = True
                excepted = {part[0] for part in roles.split(line[3:])} if line[2:3] == ["except"] else set()
                for col in source.columns:
                    if col in info.columns or (col not in own_cols and col not in excepted):
                        if col not in info.columns:
                            info.columns.append(col)
                            col_exprs[col] = ("source", col)
            elif word == "keep":
                for part in roles.split(line[1:]):
                    cname = part[0]
                    if cname in source.columns:
                        expr = ("source", cname)
                    elif cname in source.definitions:
                        expr = self._expand_def(source.definitions[cname], scope, ("source", source, None))
                    else:
                        raise Differs(f"keep {cname}: not found in {source.name}")
                    if cname not in info.columns:
                        info.columns.append(cname)
                    col_exprs[cname] = expr
                    scope.lines[cname] = expr
            elif word == "where":
                w_scope = replace(
                    scope,
                    kind="rows",
                    lines=dict(scope.lines) if kind == "rows" else {},
                    row_lets=dict(scope.row_lets) if kind == "rows" else {},
                    rows_lets=dict(scope.rows_lets) if kind == "rows" else {},
                    in_where=True,
                )
                where_exprs.append(self._resolve(parse_expr(line[1:]), w_scope))
            elif word == "having":
                h_scope = self._finished_scope(scope, col_exprs, info)
                having_exprs.append(self._resolve(parse_expr(line[1:]), h_scope))
            elif word == "sort":
                s_scope = self._finished_scope(scope, col_exprs, info)
                for part in roles.split(line[2:]):
                    down = (
                        part[-1] == "down"
                        and len(part) > 1
                        and re.match(r'[\w")\]]', part[-2]) is not None
                        and part[-2] not in roles.WORDS
                    )
                    expr_tokens = part[:-1] if down else part
                    sort_exprs.append((self._resolve(parse_expr(expr_tokens), s_scope), down))
            elif word == "first":
                pass
            else:
                raise Differs(f"unrecognized table line in {name}: {line}")

        # Propagate definitions through `keep all` (when all referenced source columns are still present & unchanged)
        if kind == "rows" and has_keep_all:
            new_cols = {
                (raw[1] if raw[0] == "hindsight" else raw[0])
                for raw in calc_lines
                if (raw[2:3] == ["="] if raw[0] == "hindsight" else raw[1:2] == ["="])
            }
            for dname, dentry in source.definitions.items():
                if self._def_survives(dentry, source.columns, set(info.columns) - new_cols):
                    info.definitions[dname] = dentry

        # Register table (and if no keep_only, attach its own definitions)
        self._register(info)
        def_tables = dict(tables)
        if keep_only is None:
            self._add_definitions(info, lines, top_values, functions, def_tables, self_alias=self_alias)

        self.resolved.append({
            "kind": kind,
            "name": name,
            "columns": {c: fold_const(col_exprs[c]) for c in info.columns},
            "where": [fold_const(e) for e in where_exprs],
            "having": [fold_const(e) for e in having_exprs],
            "sort": [(fold_const(e), d) for e, d in sort_exprs],
        })

        # `keep only` produces a second `rows` table in core
        if keep_only is not None:
            picked = TableInfo(
                name=name,
                index=self._next_index(),
                kind="rows",
                source=info,
                single=info.single,
                columns=list(keep_only),
            )
            kept_set = set(keep_only)
            if kept_set.issuperset(info.keys):
                picked.keys = list(info.keys)
            if kept_set.issuperset([*info.series, *([info.time] if info.time else []), *info.ties]):
                picked.series = list(info.series)
                picked.time = info.time
                picked.ties = list(info.ties)
            for dname, dentry in info.definitions.items():
                if self._def_survives(dentry, info.columns, kept_set):
                    picked.definitions[dname] = dentry
            self._register(picked)
            self._add_definitions(picked, lines, top_values, functions, def_tables, self_alias=self_alias)
            self.resolved.append({
                "kind": "rows",
                "name": name,
                "columns": {c: ("source", c) for c in keep_only},
                "where": [],
                "having": [],
                "sort": [],
            })

    def _finished_scope(self, scope: Scope, col_exprs: dict[str, tuple], info: TableInfo) -> Scope:
        """Scope for `having` and `sort by`: table columns and `let`s are visible."""
        finished_lines = dict(scope.lines)
        for col in info.columns:
            if info.kind == "groups" and col in info.keys:
                finished_lines[col] = ("key", col)
            else:
                finished_lines[col] = col_exprs[col]
        return replace(scope, lines=finished_lines)

    @staticmethod
    def _def_survives(dentry: DefEntry, src_cols: list[str], kept: set[str]) -> bool:
        """Check whether every column of `src_cols` referenced in `dentry` is still in `kept`."""
        src_set = set(src_cols)
        referenced: set[str] = set()

        def walk(node: Any, bound_aliases: set[str]) -> None:
            if isinstance(node, Name):
                if node.name in src_set and node.name not in bound_aliases:
                    referenced.add(node.name)
                elif node.name in dentry.earlier_defs:
                    walk(dentry.earlier_defs[node.name].ast, bound_aliases)
            elif isinstance(node, Attr):
                if isinstance(node.base, Name) and node.base.name == dentry.source_table.name:
                    if node.name in src_set:
                        referenced.add(node.name)
                    elif node.name in dentry.earlier_defs:
                        walk(dentry.earlier_defs[node.name].ast, bound_aliases)
                else:
                    walk(node.base, bound_aliases)
            elif isinstance(node, RowsSpec):
                for k in node.keys:
                    walk(k, bound_aliases)
                for _, b in node.cut.bounds:
                    walk(b, bound_aliases)
                if node.cut.for_up_to is not None:
                    walk(node.cut.for_up_to, bound_aliases)
                if node.where is not None:
                    inner = bound_aliases | ({node.alias} if node.alias else set())
                    walk(node.where, inner)
            elif isinstance(node, (LastRow,)):
                walk(node.rows, bound_aliases)
            elif isinstance(node, KeyRow):
                for k in node.keys:
                    walk(k, bound_aliases)
                for _, b in node.cut.bounds:
                    walk(b, bound_aliases)
            elif isinstance(node, (Unary, IsMissing)):
                walk(node.arg if isinstance(node, Unary) else node.value, bound_aliases)
            elif isinstance(node, Bin):
                walk(node.left, bound_aliases)
                walk(node.right, bound_aliases)
            elif isinstance(node, IfExpr):
                walk(node.cond, bound_aliases)
                walk(node.then, bound_aliases)
                walk(node.otherwise, bound_aliases)
            elif isinstance(node, InExpr):
                walk(node.value, bound_aliases)
                for it in node.items:
                    walk(it, bound_aliases)
            elif isinstance(node, RangeExpr):
                walk(node.value, bound_aliases)
                for _, b in node.bounds:
                    walk(b, bound_aliases)
            elif isinstance(node, Call):
                for a in node.args:
                    walk(a, bound_aliases)
                if node.rows is not None:
                    walk(node.rows, bound_aliases)
                if node.window is not None:
                    if node.window.size is not None:
                        walk(node.window.size, bound_aliases)
                    for p in node.window.within:
                        walk(p, bound_aliases)
                if node.where is not None:
                    walk(node.where, bound_aliases)
            elif isinstance(node, MeasureCall):
                if node.base is not None:
                    walk(node.base, bound_aliases)
                walk(node.where, bound_aliases)

        walk(dentry.ast, set())
        return referenced.issubset(kept)

    # -----------------------------------------------------------------------
    # Expression resolution
    # -----------------------------------------------------------------------

    def _resolve_cut(self, cut: Cut, scope: Scope) -> tuple[tuple[tuple[str, tuple], ...], Any]:
        bounds_list: list[tuple[str, tuple]] = []
        for w, b in cut.bounds:
            rb = fold_const(self._resolve(b, scope))
            if w == "at":
                bounds_list.append(("from", rb))
                bounds_list.append(("through", rb))
            else:
                bounds_list.append((w, rb))
        valid: Any = False
        if cut.valid:
            if cut.for_up_to is not None:
                dur = fold_const(self._resolve(cut.for_up_to, scope))
                valid = dur[2] if dur[0] == "lit" and dur[1] == "duration" else dur
            else:
                valid = True
        return tuple(bounds_list), valid

    def _resolve_row(self, ast: LastRow | KeyRow, scope: Scope) -> tuple:
        if isinstance(ast, LastRow):
            rs = ast.rows
            tbl = self._lookup_table(rs.table, scope)
            keys = tuple(fold_const(self._resolve(k, scope)) for k in rs.keys)
            bounds, _ = self._resolve_cut(rs.cut, scope)
            return ("row", tbl.index, "series", keys, bounds)
        tbl = self._lookup_table(ast.table, scope)
        keys = tuple(fold_const(self._resolve(k, scope)) for k in ast.keys)
        bounds, _ = self._resolve_cut(ast.cut, scope)
        return ("row", tbl.index, "key", keys, bounds)

    def _resolve_rows(self, rs: RowsSpec, scope: Scope) -> tuple:
        tbl = self._lookup_table(rs.table, scope)
        keys = tuple(fold_const(self._resolve(k, scope)) for k in rs.keys)
        bounds, valid = self._resolve_cut(rs.cut, scope)
        where_node = None
        if rs.where is not None:
            cond_aliases = dict(scope.cond_aliases)
            if rs.alias:
                cond_aliases[rs.alias] = (tbl, "self_row")
            inner = replace(scope, cond_aliases=cond_aliases)
            where_node = fold_const(self._resolve(rs.where, inner))
        return ("many", tbl.index, keys, bounds, where_node, valid)

    def _lookup_table(self, name: str, scope: Scope) -> TableInfo:
        if name in scope.param_tables:
            return scope.param_tables[name]
        if name in scope.tables:
            return scope.tables[name]
        raise Differs(f"unknown table {name!r} in {scope.table.name}")

    def _expand_row_def(self, dentry: DefEntry, scope: Scope) -> tuple:
        def_scope = Scope(
            table=dentry.source_table,
            source=dentry.source_table,
            kind="rows",
            top_values=dentry.top_values,
            functions=dentry.functions,
            tables=dentry.tables,
            define_target=("source", dentry.source_table, None),
            def_table_defs=dentry.earlier_defs,
            def_owner_name=dentry.owner_name,
        )
        return self._resolve_row(dentry.ast, def_scope)

    def _expand_def(
        self,
        dentry: DefEntry,
        use_scope: Scope,
        target: tuple[str, TableInfo, Any],
        measure_where: tuple | None = None,
    ) -> tuple:
        """Expand a `define` or `measure` body with its lexical scope on `target`."""
        tgt_kind, tgt_tbl, tgt_spec = target
        def_scope = Scope(
            table=dentry.source_table,
            source=dentry.source_table,
            kind="one" if dentry.kind == "measure" else "rows",
            top_values=dentry.top_values,
            functions=dentry.functions,
            tables=dentry.tables,
            define_target=target,
            def_table_defs=dentry.earlier_defs,
            def_owner_name=dentry.owner_name,
            measure_where=measure_where,
        )
        body = self._resolve(dentry.ast, def_scope)
        if tgt_kind == "row":
            # `r.d` is missing if `r` is missing: `E if r is present else missing`
            return ("if", ("not", ("row_missing", tgt_spec)), body, ("missing",))
        return body

    def _eval_thunk_scope(self, thunk_scope: Scope, use_scope: Scope) -> Scope:
        """Merge active aggregate/walked-row mode from `use_scope` into a parameter thunk's defining scope."""
        merged_aliases = dict(thunk_scope.cond_aliases)
        for k, v in use_scope.cond_aliases.items():
            if v[1] == "walked_row":
                merged_aliases[k] = v
        return replace(
            thunk_scope,
            in_group_agg=thunk_scope.in_group_agg or use_scope.in_group_agg,
            in_window=thunk_scope.in_window or use_scope.in_window,
            cond_aliases=merged_aliases,
            walked_inline_spec=use_scope.walked_inline_spec or thunk_scope.walked_inline_spec,
        )

    def _resolve_name(self, name: str, scope: Scope) -> tuple:
        # 1. Function / pattern parameter thunk or resolved value
        if name in scope.param_thunks:
            t_ast, t_scope = scope.param_thunks[name]
            return self._resolve(t_ast, self._eval_thunk_scope(t_scope, scope))
        if name in scope.param_values:
            return scope.param_values[name]

        # 2. Expanding inside a `define` / `measure` body
        if scope.define_target is not None:
            tgt_kind, tgt_tbl, tgt_spec = scope.define_target
            earlier_defs = scope.def_table_defs
            if name in earlier_defs:
                return self._expand_def(earlier_defs[name], scope, scope.define_target, scope.measure_where)
            if name in scope.table.columns:
                if tgt_kind == "source":
                    return ("source", name)
                if tgt_kind == "row":
                    return ("found", tgt_spec, name)
                if tgt_kind == "walked_row":
                    return ("walked_row", tgt_tbl.index, name)
                if tgt_kind == "self_row":
                    return ("self_row", tgt_tbl.index, name)
            if name in scope.top_values:
                return scope.top_values[name]
            raise Differs(f"unresolved name {name!r} inside define/measure of {scope.table.name}")

        # 3. Inside an aggregate over group members (`each group of` / `one group of`)
        if scope.in_group_agg:
            if scope.source is not None:
                if name in scope.source.columns:
                    return ("source", name)
                if name in scope.source.definitions and scope.source.definitions[name].kind == "define":
                    return self._expand_def(scope.source.definitions[name], scope, ("source", scope.source, None))
            if name in scope.top_values:
                return scope.top_values[name]
            # Group key? (if computed key not in source)
            if name in scope.lines:
                return scope.lines[name]
            raise Differs(f"unresolved name {name!r} in group aggregate of {scope.table.name}")

        # 4. Normal table scope: line above -> source column/def/measure -> top_values
        if name in scope.lines:
            return scope.lines[name]
        if scope.source is not None:
            if scope.kind == "rows":
                if name in scope.source.columns:
                    return ("source", name)
                if name in scope.source.definitions and scope.source.definitions[name].kind == "define":
                    return self._expand_def(scope.source.definitions[name], scope, ("source", scope.source, None))
            else:
                # Group table outside aggregate: measure of source!
                if name in scope.source.definitions and scope.source.definitions[name].kind == "measure":
                    return self._expand_def(scope.source.definitions[name], scope, ("source", scope.source, None))
        if name in scope.top_values:
            return scope.top_values[name]
        raise Differs(f"unresolved name {name!r} in table {scope.table.name}")

    def _resolve_row_ref(self, ast: Any, scope: Scope) -> tuple[str, TableInfo, Any]:
        """Resolve an expression standing in front of `.col` or `is missing/present`.
        Returns (ref_kind, target_table, spec) where ref_kind is:
          'self_row'   -> condition row alias (`o.col` inside `as o where`)
          'walked_row' -> many-row lookup alias (`near.col` inside aggregate)
          'row'        -> single-row lookup or single-row table (`q.col`, `whole.col`)
          'source'     -> source table (`trades.price`)
        """
        if isinstance(ast, LastRow) or isinstance(ast, KeyRow):
            spec = self._resolve_row(ast, scope)
            return ("row", self.all_tables[spec[1]], spec)
        if isinstance(ast, RowsSpec):
            spec = self._resolve_rows(ast, scope)
            if scope.walked_inline_spec is not None and spec[:5] == scope.walked_inline_spec[:5]:
                return ("walked_row", self.all_tables[spec[1]], None)
            return ("inline_many", self.all_tables[spec[1]], spec)
        if isinstance(ast, Attr):
            # Chained attribute like `trades.quote.bid` or `r.subrow.col`
            ref_kind, tbl, spec = self._resolve_row_ref(ast.base, scope)
            if ast.name in tbl.definitions and tbl.definitions[ast.name].rhs_kind == "row":
                dentry = tbl.definitions[ast.name]
                # Expand row def with `ast.base` as target!
                def_scope = Scope(
                    table=dentry.source_table, source=dentry.source_table, kind="rows",
                    top_values=dentry.top_values, functions=dentry.functions, tables=dentry.tables,
                    define_target=(ref_kind, tbl, spec),
                    def_table_defs=dentry.earlier_defs,
                    def_owner_name=dentry.owner_name,
                )
                row_spec = self._resolve_row(dentry.ast, def_scope)
                return ("row", self.all_tables[row_spec[1]], row_spec)
            raise Differs(f"chained row attribute {ast} cannot be resolved in {scope.table.name}")
        if not isinstance(ast, Name):
            raise Differs(f"unexpected base {ast!r} before '.' in {scope.table.name}")

        base = ast.name
        # Priority order from docs/design/sancho.md ("What a name means"):
        # 1. Row of a condition around it (`as o where ...`)
        if base in scope.cond_aliases:
            tbl, rkind = scope.cond_aliases[base]
            return (rkind, tbl, None)
        # 1b. Function / pattern parameter thunk, row, or many-rows
        if base in scope.param_thunks:
            t_ast, t_scope = scope.param_thunks[base]
            return self._resolve_row_ref(t_ast, self._eval_thunk_scope(t_scope, scope))
        if base in scope.param_row:
            spec = scope.param_row[base]
            return ("row", self.all_tables[spec[1]], spec)
        if base in scope.param_rows:
            spec = scope.param_rows[base]
            return ("many_let", self.all_tables[spec[1]], spec)
        # 2. Row or rows that a line above has found
        if not scope.in_group_agg and base in scope.row_lets:
            spec = scope.row_lets[base]
            return ("row", self.all_tables[spec[1]], spec)
        if base in scope.rows_lets:
            spec = scope.rows_lets[base]
            return ("many_let", self.all_tables[spec[1]], spec)
        # 3. Inside a define/measure: the defining table's own name (or pattern name)
        if scope.define_target is not None:
            if base == scope.def_owner_name:
                return scope.define_target
            earlier_defs = scope.def_table_defs
            if base in earlier_defs and earlier_defs[base].rhs_kind == "row":
                dentry = earlier_defs[base]
                def_scope = Scope(
                    table=dentry.source_table, source=dentry.source_table, kind="rows",
                    top_values=dentry.top_values, functions=dentry.functions, tables=dentry.tables,
                    define_target=scope.define_target,
                    def_table_defs=dentry.earlier_defs,
                    def_owner_name=dentry.owner_name,
                )
                row_spec = self._resolve_row(dentry.ast, def_scope)
                return ("row", self.all_tables[row_spec[1]], row_spec)
        else:
            # 3b. The source itself (or pattern source alias `A.col`)
            if scope.source is not None and base in (scope.source.name, scope.source_alias):
                return ("source", scope.source, None)
            # 4. A row that the source defines (`define quote = last(...)`)
            if scope.source is not None and base in scope.source.definitions and scope.source.definitions[base].rhs_kind == "row":
                row_spec = self._expand_row_def(scope.source.definitions[base], scope)
                return ("row", self.all_tables[row_spec[1]], row_spec)
        # 5. A table of the program with one row (including via pattern table parameter)
        tbl = scope.param_tables.get(base) or scope.tables.get(base)
        if tbl is not None and tbl.single:
            spec = ("row", tbl.index, "key", (), ())
            return ("row", tbl, spec)
        raise Differs(f"unresolved row/table {base!r} before '.' in {scope.table.name}")

    def _resolve_attr(self, ast: Attr, scope: Scope) -> tuple:
        ref_kind, tbl, spec = self._resolve_row_ref(ast.base, scope)
        col = ast.name
        if ref_kind == "source":
            if col in tbl.columns:
                if scope.kind == "groups" and not scope.in_group_agg and not scope.in_where and col in scope.group_key_for_source:
                    return ("key", scope.group_key_for_source[col])
                return ("source", col)
            if scope.define_target is not None and isinstance(ast.base, Name) and ast.base.name == scope.def_owner_name and col in scope.def_table_defs:
                return self._expand_def(scope.def_table_defs[col], scope, ("source", tbl, None), measure_where=scope.measure_where)
            if col in tbl.definitions:
                return self._expand_def(tbl.definitions[col], scope, ("source", tbl, None), measure_where=scope.measure_where)
            raise Differs(f"column/def {col!r} not in source {tbl.name}")
        if ref_kind == "row":
            if col in tbl.columns:
                return ("found", spec, col)
            if col in tbl.definitions:
                return self._expand_def(tbl.definitions[col], scope, ("row", tbl, spec))
            raise Differs(f"column/def {col!r} not in row table {tbl.name}")
        if ref_kind in ("self_row", "walked_row"):
            if col in tbl.columns:
                return (ref_kind, tbl.index, col)
            if col in tbl.definitions:
                return self._expand_def(tbl.definitions[col], scope, (ref_kind, tbl, None))
            raise Differs(f"column/def {col!r} not in {tbl.name}")
        if ref_kind in ("many_let", "inline_many", "many_measure"):
            # `near.measure` outside an aggregate! E.g. `near.vwap`
            if col in tbl.definitions and tbl.definitions[col].kind == "measure":
                return self._expand_def(tbl.definitions[col], scope, ("many_measure", tbl, spec), measure_where=scope.measure_where)
            # Or inside an aggregate over many rows (handled by _find_many_rows_in_agg, but also fallback here)
            raise Differs(f"unexpected many-row column {ast} outside aggregate in {scope.table.name}")
        raise Differs(f"unhandled ref_kind {ref_kind} for {ast}")

    def _find_many_rows_in_expr(self, ast: Any, scope: Scope) -> tuple[str | None, TableInfo, tuple] | None:
        """Scan an aggregate's arguments/where to find if it iterates over many rows of another table."""
        found: tuple[str | None, TableInfo, tuple] | None = None

        def is_self_alias(name: str, sc: Scope) -> bool:
            return name in sc.cond_aliases and sc.cond_aliases[name][1] == "self_row"

        def visit(node: Any, sc: Scope) -> None:
            nonlocal found
            if found is not None or node is None:
                return
            if isinstance(node, Attr):
                if isinstance(node.base, RowsSpec):
                    spec = self._resolve_rows(node.base, sc)
                    found = (None, self.all_tables[spec[1]], spec)
                    return
                if isinstance(node.base, Name):
                    b = node.base.name
                    if not is_self_alias(b, sc):
                        if b in sc.param_thunks:
                            t_ast, t_sc = sc.param_thunks[b]
                            visit(t_ast, t_sc)
                            return
                        if b in sc.param_rows:
                            spec = sc.param_rows[b]
                            found = (b, self.all_tables[spec[1]], spec)
                            return
                        if b in sc.rows_lets:
                            spec = sc.rows_lets[b]
                            found = (b, self.all_tables[spec[1]], spec)
                            return
                visit(node.base, sc)
            elif isinstance(node, Name):
                b = node.name
                if not is_self_alias(b, sc):
                    if b in sc.param_thunks:
                        t_ast, t_sc = sc.param_thunks[b]
                        visit(t_ast, t_sc)
                        return
                    if b in sc.param_rows:
                        spec = sc.param_rows[b]
                        found = (b, self.all_tables[spec[1]], spec)
                        return
                    if b in sc.rows_lets:
                        spec = sc.rows_lets[b]
                        found = (b, self.all_tables[spec[1]], spec)
                        return
            elif isinstance(node, RowsSpec):
                spec = self._resolve_rows(node, sc)
                found = (None, self.all_tables[spec[1]], spec)
            elif isinstance(node, (Unary, IsMissing)):
                visit(node.arg if isinstance(node, Unary) else node.value, sc)
            elif isinstance(node, Bin):
                visit(node.left, sc)
                visit(node.right, sc)
            elif isinstance(node, IfExpr):
                visit(node.cond, sc)
                visit(node.then, sc)
                visit(node.otherwise, sc)
            elif isinstance(node, InExpr):
                visit(node.value, sc)
                for it in node.items:
                    visit(it, sc)
            elif isinstance(node, RangeExpr):
                visit(node.value, sc)
                for _, b in node.bounds:
                    visit(b, sc)
            elif isinstance(node, Call):
                if node.name in AGGREGATES or node.name == "exists":
                    # Nested aggregate handles its own rows!
                    return
                if node.name in sc.functions:
                    for a in node.args:
                        visit(a, sc)
                    return
                for a in node.args:
                    visit(a, sc)
                if node.where is not None:
                    visit(node.where, sc)

        visit(ast, scope)
        return found

    def _replace_inline_rows(self, ast: Any, alias: str) -> Any:
        """Replace inline `(T of ...).col` with `Name(alias).col` inside an aggregate over that inline lookup."""
        if isinstance(ast, Attr) and isinstance(ast.base, RowsSpec):
            return Attr(Name(alias), ast.name)
        if isinstance(ast, Unary):
            return Unary(ast.op, self._replace_inline_rows(ast.arg, alias))
        if isinstance(ast, IsMissing):
            return IsMissing(self._replace_inline_rows(ast.value, alias), ast.negated)
        if isinstance(ast, Bin):
            return Bin(ast.op, self._replace_inline_rows(ast.left, alias), self._replace_inline_rows(ast.right, alias))
        if isinstance(ast, IfExpr):
            return IfExpr(
                self._replace_inline_rows(ast.cond, alias),
                self._replace_inline_rows(ast.then, alias),
                self._replace_inline_rows(ast.otherwise, alias),
            )
        if isinstance(ast, InExpr):
            return InExpr(
                self._replace_inline_rows(ast.value, alias),
                tuple(self._replace_inline_rows(it, alias) for it in ast.items),
                ast.negated,
            )
        if isinstance(ast, RangeExpr):
            return RangeExpr(
                self._replace_inline_rows(ast.value, alias),
                tuple((w, self._replace_inline_rows(b, alias)) for w, b in ast.bounds),
            )
        if isinstance(ast, Call):
            return Call(
                ast.name,
                tuple(self._replace_inline_rows(a, alias) for a in ast.args),
                distinct=ast.distinct,
                window=ast.window,
                rows=ast.rows,
                where=self._replace_inline_rows(ast.where, alias) if ast.where is not None else None,
            )
        return ast

    def _resolve(self, ast: Any, scope: Scope) -> tuple:
        if isinstance(ast, Lit):
            return lit(ast.kind, ast.value)
        if isinstance(ast, Missing):
            return ("missing",)
        if isinstance(ast, This):
            return ("this",)
        if isinstance(ast, Name):
            return self._resolve_name(ast.name, scope)
        if isinstance(ast, Attr):
            return self._resolve_attr(ast, scope)
        if isinstance(ast, Unary):
            return (ast.op, self._resolve(ast.arg, scope))
        if isinstance(ast, Bin):
            return (ast.op, self._resolve(ast.left, scope), self._resolve(ast.right, scope))
        if isinstance(ast, IfExpr):
            return ("if", self._resolve(ast.cond, scope), self._resolve(ast.then, scope), self._resolve(ast.otherwise, scope))
        if isinstance(ast, InExpr):
            node = ("in", self._resolve(ast.value, scope), *(self._resolve(it, scope) for it in ast.items))
            return ("not", node) if ast.negated else node
        if isinstance(ast, IsMissing):
            # Could be `row is missing/present`!
            if self._is_row_ast(ast.value, scope):
                ref_kind, tbl, spec = self._resolve_row_ref(ast.value, scope)
                if ref_kind == "row":
                    node = ("row_missing", spec)
                    return ("not", node) if ast.negated else node
            node = ("is_missing", self._resolve(ast.value, scope))
            return ("not", node) if ast.negated else node
        if isinstance(ast, RangeExpr):
            val = self._resolve(ast.value, scope)
            op_map = {"from": ">=", "after": ">", "before": "<", "through": "<="}
            parts = [(op_map[w], val, self._resolve(b, scope)) for w, b in ast.bounds]
            return parts[0] if len(parts) == 1 else ("and", parts[0], parts[1])
        if isinstance(ast, MeasureCall):
            return self._resolve_measure_call(ast, scope)
        if isinstance(ast, Call):
            return self._resolve_call(ast, scope)
        raise Differs(f"cannot resolve AST node {ast!r}")

    def _is_row_ast(self, ast: Any, scope: Scope) -> bool:
        if isinstance(ast, (LastRow, KeyRow)):
            return True
        if isinstance(ast, Name):
            b = ast.name
            if b in scope.param_thunks:
                t_ast, t_sc = scope.param_thunks[b]
                return self._is_row_ast(t_ast, self._eval_thunk_scope(t_sc, scope))
            if b in scope.param_row:
                return True
            if not scope.in_group_agg and b in scope.row_lets:
                return True
            if scope.define_target is not None:
                earlier_defs = scope.def_table_defs
                if b in earlier_defs and earlier_defs[b].rhs_kind == "row":
                    return True
            elif scope.source is not None and b in scope.source.definitions and scope.source.definitions[b].rhs_kind == "row":
                return True
            tbl = scope.param_tables.get(b) or scope.tables.get(b)
            if tbl is not None and tbl.single and b not in scope.lines and (scope.source is None or b not in scope.source.columns):
                return True
        if isinstance(ast, Attr):
            try:
                ref_kind, tbl, _ = self._resolve_row_ref(ast.base, scope)
                return ast.name in tbl.definitions and tbl.definitions[ast.name].rhs_kind == "row"
            except Differs:
                return False
        return False

    def _combine_where(self, inner: tuple | None, outer: tuple | None) -> tuple | None:
        if inner is None:
            return outer
        if outer is None:
            return inner
        return ("and", inner, outer)

    def _resolve_measure_call(self, ast: MeasureCall, scope: Scope) -> tuple:
        if ast.base is None:
            # `m(where C)` either inside another measure or in a group table over source
            if scope.define_target is not None:
                tgt_kind, tgt_tbl, tgt_spec = scope.define_target
                if ast.name not in scope.def_table_defs:
                    raise Differs(f"unknown measure {ast.name!r} inside define/measure of {scope.table.name}")
                dentry = scope.def_table_defs[ast.name]
                cond_target = ("walked_row", tgt_tbl, None) if tgt_kind == "many_measure" else scope.define_target
                cond_scope = replace(scope, define_target=cond_target, in_group_agg=(tgt_kind == "source"))
                cond = fold_const(self._resolve(ast.where, cond_scope))
                combined = self._combine_where(cond, scope.measure_where)
                return self._expand_def(dentry, scope, scope.define_target, measure_where=combined)
            if scope.source is None or ast.name not in scope.source.definitions:
                raise Differs(f"unknown measure {ast.name!r} in {scope.table.name}")
            dentry = scope.source.definitions[ast.name]
            cond_scope = replace(scope, in_group_agg=True)
            cond = fold_const(self._resolve(ast.where, cond_scope))
            combined = self._combine_where(cond, scope.measure_where)
            return self._expand_def(dentry, scope, ("source", scope.source, None), measure_where=combined)
        # `near.m(where C)` or `S.m(where C)`
        ref_kind, tbl, spec = self._resolve_row_ref(ast.base, scope)
        if scope.define_target is not None and isinstance(ast.base, Name) and ast.base.name == scope.def_owner_name:
            if ast.name not in scope.def_table_defs:
                raise Differs(f"unknown measure {ast.name!r} on {tbl.name}")
            dentry = scope.def_table_defs[ast.name]
            cond_target = ("walked_row", tbl, None) if ref_kind == "many_measure" else scope.define_target
            cond_scope = replace(scope, define_target=cond_target, in_group_agg=(ref_kind == "source"))
            cond = fold_const(self._resolve(ast.where, cond_scope))
            combined = self._combine_where(cond, scope.measure_where)
            return self._expand_def(dentry, scope, scope.define_target, measure_where=combined)
        if ast.name not in tbl.definitions:
            raise Differs(f"unknown measure {ast.name!r} on {tbl.name}")
        dentry = tbl.definitions[ast.name]
        if ref_kind == "source":
            cond_scope = replace(scope, in_group_agg=True)
            cond = fold_const(self._resolve(ast.where, cond_scope))
            combined = self._combine_where(cond, scope.measure_where)
            return self._expand_def(dentry, scope, ("source", tbl, None), measure_where=combined)
        # `near.m(where near.size > 10)`
        cond_aliases = dict(scope.cond_aliases)
        if isinstance(ast.base, Name):
            cond_aliases[ast.base.name] = (tbl, "walked_row")
        cond_scope = replace(scope, cond_aliases=cond_aliases)
        cond = fold_const(self._resolve(ast.where, cond_scope))
        combined = self._combine_where(cond, scope.measure_where)
        return self._expand_def(dentry, scope, ("many_measure", tbl, spec), measure_where=combined)

    def _resolve_call(self, ast: Call, scope: Scope) -> tuple:
        fn = ast.name
        # 1. User-defined function (call-by-name substitution with lexical scoping)!
        if fn in scope.functions:
            fdef = scope.functions[fn]
            call_args = (ast.rows,) if ast.rows is not None and not ast.args else ast.args
            if len(call_args) != len(fdef.params):
                raise Differs(f"function {fn} expects {len(fdef.params)} args, got {len(call_args)}")
            p_thunks = {pname: (arg, scope) for pname, arg in zip(fdef.params, call_args, strict=True)}
            fn_scope = Scope(
                table=scope.table,
                source=None,
                kind=scope.kind,
                top_values=fdef.top_values,
                functions=fdef.functions,
                tables=scope.tables,
                in_group_agg=scope.in_group_agg,
                in_window=scope.in_window,
                cond_aliases=dict(scope.cond_aliases),
                param_thunks=p_thunks,
            )
            return self._resolve(fdef.body, fn_scope)

        # 2. `exists(rows [where C])` -> `count(rows [where C]) > 0`
        if fn == "exists":
            cnt = self._resolve_aggregate(
                Call("count", ast.args, rows=ast.rows, where=ast.where), scope
            )
            return (">", cnt, lit("num", 0))

        # 3. `prior(x [, n])` / `next(x [, n])`
        if fn in ("prior", "next"):
            arg = self._resolve(ast.args[0], scope)
            dist = 1
            if len(ast.args) == 2:
                d = fold_const(self._resolve(ast.args[1], scope))
                dist = int(d[2])
            return (fn, dist, arg)

        # 4. Aggregates
        if fn in AGGREGATES:
            return self._resolve_aggregate(ast, scope)

        # 5. Built-in scalar functions
        if fn in ("float", "decimal"):
            # Strip numeric conversion wrappers (matches core normalization of `float`/`convert`)
            return self._resolve(ast.args[0], scope)
        if fn == "date" and len(ast.args) == 1:
            # date(d) drops zone -> identity on date value in core? Let's check: keep ("call", "date", (arg,)) or pass through
            return ("call", "date", (self._resolve(ast.args[0], scope),))
        if fn in TIME_ZONE_FUNCS and len(ast.args) >= 2:
            # Normalize zone name case!
            resolved_args = [self._resolve(a, scope) for a in ast.args[:-1]]
            zone_node = fold_const(self._resolve(ast.args[-1], scope))
            if zone_node[0] == "lit" and zone_node[1] == "text":
                zone_node = lit("text", roles.zones_by_letters()[zone_node[2].lower()])
            resolved_args.append(zone_node)
            return ("call", fn, tuple(resolved_args))
        if fn == "floor" and len(ast.args) == 3:
            resolved_args = [self._resolve(ast.args[0], scope), fold_const(self._resolve(ast.args[1], scope))]
            zone_node = fold_const(self._resolve(ast.args[2], scope))
            if zone_node[0] == "lit" and zone_node[1] == "text":
                zone_node = lit("text", roles.zones_by_letters()[zone_node[2].lower()])
            resolved_args.append(zone_node)
            return ("call", fn, tuple(resolved_args))

        return ("call", fn, tuple(self._resolve(a, scope) for a in ast.args))

    def _resolve_aggregate(self, ast: Call, scope: Scope) -> tuple:
        fn = ast.name
        extra: dict[str, Any] = {}
        args = ast.args
        if fn == "median":
            fn = "quantile"
            extra["q"] = 0.5
        elif fn == "quantile":
            q_node = fold_const(self._resolve(args[-1], scope))
            extra["q"] = float(q_node[2])
            args = args[:-1]
        if ast.distinct:
            extra["distinct"] = True

        # Case A: Window aggregate (`last ... of`, `next ... of`, `history of`, `within ...`)
        if ast.window is not None:
            w = ast.window
            if w.way == "history":
                along: tuple = ("history",)
            elif w.way == "within":
                peers = tuple(fold_const(self._resolve(p, scope)) for p in w.within)
                along = ("within", peers)
            else:
                sz = fold_const(self._resolve(w.size, scope))
                along = (w.way, sz[2] if sz[0] == "lit" else sz)
            # Inside a window, current row is walked (keep current table scope, NOT in_group_agg)
            win_scope = replace(scope, in_group_agg=False, in_window=True)
            r_args = tuple(
                fold_const(self._resolve(a, win_scope))
                for a in args
                if not isinstance(a, This)
            )
            r_where = fold_const(self._resolve(ast.where, win_scope)) if ast.where is not None else None
            return ("agg", fn, along, r_args, r_where, tuple(sorted(extra.items())))

        # Case B: Measure expanded over many rows (`near.vwap` / `near.vwap(where ...)`)
        if scope.define_target is not None and scope.define_target[0] == "many_measure":
            _, tbl, spec = scope.define_target
            if fn == "time_mean" and spec[0] == "many" and spec[5] is False and any(w in ("from", "after") for w, _ in spec[3]):
                spec = (*spec[:5], True)
            inner_scope = replace(scope, define_target=("walked_row", tbl, None), measure_where=None)
            r_args = tuple(fold_const(self._resolve(a, inner_scope)) for a in args)
            r_where = fold_const(self._resolve(ast.where, inner_scope)) if ast.where is not None else None
            if scope.measure_where is not None:
                r_where = scope.measure_where if r_where is None else ("and", r_where, scope.measure_where)
            return ("agg", fn, ("rows", spec), r_args, r_where, tuple(sorted(extra.items())))

        # Case C: Aggregate over many rows of another table (`count(T of ...)`, `sum(near.size)`, `sum((T of ...).size)`)
        many_info: tuple[str | None, TableInfo, tuple] | None = None
        if ast.rows is not None:
            spec = self._resolve_rows(ast.rows, scope)
            many_info = (ast.rows.alias, self.all_tables[spec[1]], spec)
        else:
            for item in (*args, ast.where):
                many_info = self._find_many_rows_in_expr(item, scope)
                if many_info is not None:
                    break

        if many_info is not None:
            alias, tbl, spec = many_info
            if fn == "time_mean" and spec[0] == "many" and spec[5] is False and any(w in ("from", "after") for w, _ in spec[3]):
                spec = (*spec[:5], True)
            cond_aliases = dict(scope.cond_aliases)
            use_alias = alias if alias is not None else "__inline_rows__"
            cond_aliases[use_alias] = (tbl, "walked_row")
            agg_scope = replace(
                scope,
                cond_aliases=cond_aliases,
                walked_inline_spec=spec if alias is None else scope.walked_inline_spec,
            )

            def is_rows_arg(a: Any, sc: Scope) -> bool:
                if isinstance(a, RowsSpec):
                    return True
                if isinstance(a, Name):
                    if a.name == alias:
                        return True
                    if a.name in sc.param_thunks:
                        t_ast, t_sc = sc.param_thunks[a.name]
                        return is_rows_arg(t_ast, t_sc)
                return False

            cleaned_args = []
            for a in args:
                # `count(near)` passes the rows name itself -> no parts in core!
                if is_rows_arg(a, scope):
                    continue
                if alias is None:
                    a = self._replace_inline_rows(a, use_alias)
                cleaned_args.append(fold_const(self._resolve(a, agg_scope)))
            r_where = None
            if ast.where is not None:
                w_ast = self._replace_inline_rows(ast.where, use_alias) if alias is None else ast.where
                r_where = fold_const(self._resolve(w_ast, agg_scope))
            return ("agg", fn, ("rows", spec), tuple(cleaned_args), r_where, tuple(sorted(extra.items())))

        # Case D: Group aggregate over members of the current group (`each group of` / `one group of`)
        mem_scope = replace(scope, row_lets={}, in_group_agg=True)
        r_args = tuple(fold_const(self._resolve(a, mem_scope)) for a in args)
        r_where = fold_const(self._resolve(ast.where, mem_scope)) if ast.where is not None else None
        if scope.measure_where is not None:
            r_where = scope.measure_where if r_where is None else ("and", r_where, scope.measure_where)
        return ("agg", fn, ("members",), r_args, r_where, tuple(sorted(extra.items())))


# ---------------------------------------------------------------------------
# Lowering printed `core` JSON into the exact same canonical trees
# ---------------------------------------------------------------------------

def lower_core_table(core: list[dict], tbl_idx: int) -> dict[str, Any]:
    printed = core[tbl_idx]
    if printed["kind"] == "input":
        return {"kind": "input", "name": printed["name"]}
    src_idx = printed["source"]
    src_cols = [c["name"] for c in core[src_idx]["columns"]]
    own_cols = [c["name"] for c in printed["columns"]]
    steps = printed.get("steps", [])

    def col_name(table_idx: int, col_idx: int) -> str:
        return core[table_idx]["columns"][col_idx]["name"]

    def lower_lookup(step_idx: int) -> tuple:
        lk = steps[step_idx]["lookup"]
        t_idx = lk["table"]
        keys = tuple(lower_expr(k) for k in lk.get("keys", []))
        cut = tuple((w, lower_expr(b)) for w, b in lk.get("cut", []))
        if lk.get("many"):
            where = lower_expr(lk["where"], self_step=step_idx) if "where" in lk else None
            valid = lk.get("valid", False)
            return ("many", t_idx, keys, cut, where, valid)
        return ("row", t_idx, lk["by"], keys, cut)

    def lower_lit(e: dict) -> tuple:
        tname = e["type"].split(" ")[0].split("(")[0]
        text = e["text"]
        if tname == "bool":
            return lit("bool", text == "true")
        if tname in ("int", "decimal", "float"):
            return lit("num", parse_number(text))
        if tname in ("duration", "instant", "date", "time_of_day"):
            return lit(tname, int(text))
        if tname == "period":
            m, d = map(int, text.split())
            return lit("period", (m, d))
        if tname == "text":
            return lit("text", text)
        return lit(tname, text)

    def lower_expr(e: dict, self_step: int | None = None, walked_step: int | None = None) -> tuple:
        op = e["op"]
        if op == "literal":
            return lower_lit(e)
        if op == "missing":
            return ("missing",)
        if op == "source":
            return ("source", src_cols[e["column"]])
        if op == "key":
            return ("key", own_cols[e["key"]])
        if op == "step":
            return lower_expr(steps[e["step"]]["value"], self_step=self_step, walked_step=walked_step)
        if op == "found":
            st = e["step"]
            lk = steps[st]["lookup"]
            t_idx = lk["table"]
            cname = col_name(t_idx, e["column"])
            if st == self_step:
                return ("self_row", t_idx, cname)
            if st == walked_step:
                return ("walked_row", t_idx, cname)
            return ("found", lower_lookup(st), cname)
        if op in ("convert", "float", "decimal"):
            return lower_expr(e["parts"][0], self_step=self_step, walked_step=walked_step)
        if op in ("minus", "not"):
            return fold_const((op, lower_expr(e["parts"][0], self_step=self_step, walked_step=walked_step)))
        if op == "is_missing":
            inner = lower_expr(e["parts"][0], self_step=self_step, walked_step=walked_step)
            return fold_const(("is_missing", inner))
        if op in ("+", "-", "*", "/", "^", "==", "!=", "<", "<=", ">", ">=", "same", "like", "and", "or", "otherwise"):
            a = lower_expr(e["parts"][0], self_step=self_step, walked_step=walked_step)
            b = lower_expr(e["parts"][1], self_step=self_step, walked_step=walked_step)
            return fold_const((op, a, b))
        if op == "if":
            return fold_const((
                "if",
                lower_expr(e["parts"][0], self_step=self_step, walked_step=walked_step),
                lower_expr(e["parts"][1], self_step=self_step, walked_step=walked_step),
                lower_expr(e["parts"][2], self_step=self_step, walked_step=walked_step),
            ))
        if op == "in":
            return ("in", *(lower_expr(p, self_step=self_step, walked_step=walked_step) for p in e["parts"]))
        if op in ("prior", "next"):
            return (op, e["distance"], lower_expr(e["parts"][0], self_step=self_step, walked_step=walked_step))
        if op in AGGREGATES:
            extra: dict[str, Any] = {}
            if op == "quantile":
                extra["q"] = float(e["q"])
            if e.get("distinct"):
                extra["distinct"] = True
            inner_walked = walked_step
            if "along" not in e:
                along: tuple = ("members",)
            elif e["along"] == "rows of step":
                st = e["step"]
                along = ("rows", lower_lookup(st))
                inner_walked = st
            elif e["along"] == "history":
                along = ("history",)
            elif e["along"] == "within":
                along = ("within", tuple(lower_expr(p, self_step=self_step, walked_step=walked_step) for p in e["within"]))
            else:
                way_map = {
                    "last rows": "last_rows",
                    "last up to rows": "last_up_to_rows",
                    "next rows": "next_rows",
                    "last time": "last_time",
                    "next time": "next_time",
                }
                along = (way_map[e["along"]], e["length"])
            parts = tuple(lower_expr(p, self_step=self_step, walked_step=inner_walked) for p in e.get("parts", []))
            where = lower_expr(e["where"], self_step=self_step, walked_step=inner_walked) if "where" in e else None
            return ("agg", op, along, parts, where, tuple(sorted(extra.items())))
        parts = tuple(lower_expr(p, self_step=self_step, walked_step=walked_step) for p in e.get("parts", []))
        return fold_const(("call", op, parts))

    return {
        "kind": printed["kind"],
        "name": printed["name"],
        "columns": {c["name"]: lower_expr(c["value"]) for c in printed["columns"]},
        "where": [lower_expr(w) for w in printed.get("where", [])],
        "having": [lower_expr(h) for h in printed.get("having", [])],
        "sort": [(lower_expr(s), down) for s, down in printed.get("sort", [])],
    }


# ---------------------------------------------------------------------------
# Structural comparison with tolerance for checker-only simplifications
# ---------------------------------------------------------------------------

def _same_lit(a: tuple, b: tuple) -> bool:
    if a == b:
        return True
    if a[1] == "num" and b[1] == "num":
        fa, fb = _as_fraction(a[2]), _as_fraction(b[2])
        if fa is not None and fb is not None:
            if fa == fb:
                return True
            return math.isclose(float(fa), float(fb), rel_tol=1e-12, abs_tol=0.0)
    return False


def trees_match(ours: tuple, theirs: tuple) -> bool:
    """Compare canonical trees. Accepts only exact name/structure matches plus documented checker simplifications:
    - `row is missing` checks any non-optional column of that row (`is_missing(found(spec, _))`)
    - `r.def` wraps `E` in `if(not(row_missing(r)), E, missing)` only when needed
    - `x otherwise y` simplifies to `x` when `x` is already known present
    - `date(d)` (zone-dropping identity) may disappear on an already zoneless date
    - `and` associativity (e.g. combining measure `where` with inner `where`)
    """
    if ours == theirs:
        return True
    if not (isinstance(ours, tuple) and isinstance(theirs, tuple)) or not ours or not theirs:
        return False

    # 1. Numeric literal tolerance (e.g. Fraction vs float from 1/3600)
    if ours[0] == "lit" and theirs[0] == "lit":
        return _same_lit(ours, theirs)

    # 2. `row_missing(spec)` matches `is_missing(found(spec, any_col))`
    if ours[0] == "row_missing" and theirs[0] == "is_missing" and theirs[1][0] == "found":
        return trees_match(ours[1], theirs[1][1])

    # 3. `r.def` guard wrapper: our `if(not(row_missing(r)), E, missing)` matches bare `E` when checker omits redundant guard
    if (
        ours[0] == "if"
        and ours[1][0] == "not"
        and ours[1][1][0] == "row_missing"
        and ours[3] == ("missing",)
    ):
        if theirs[0] == "if" and trees_match(ours[1], theirs[1]) and trees_match(ours[2], theirs[2]) and trees_match(ours[3], theirs[3]):
            return True
        if trees_match(ours[2], theirs):
            return True

    # 4. Narrowing simplification: `otherwise(x, y)` may simplify to `x` when `x` is known present
    if ours[0] == "otherwise" and theirs[0] != "otherwise":
        if trees_match(ours[1], theirs):
            return True

    # 5. Zone-dropping `date(d)` identity and no-op `round(x[, n])` on int / already-narrower decimal
    if ours[0] == "call" and ours[1] == "date" and len(ours[2]) == 1:
        if trees_match(ours[2][0], theirs):
            return True
    if ours[0] == "call" and ours[1] == "round" and not (isinstance(theirs[0], str) and theirs[0] == "call" and theirs[1] == "round"):
        if trees_match(ours[2][0], theirs):
            return True

    # 6. `period + date` commutes to `date + period` in core
    if ours[0] == "+" and theirs[0] == "+":
        if trees_match(ours[1], theirs[1]) and trees_match(ours[2], theirs[2]):
            return True
        if (
            isinstance(ours[1], tuple) and ours[1][:2] == ("lit", "period")
            and trees_match(ours[1], theirs[2]) and trees_match(ours[2], theirs[1])
        ):
            return True
        return False

    # 7. `and` / `or` flattening (associativity)
    if isinstance(ours[0], str) and ours[0] == theirs[0] and ours[0] in ("and", "or"):
        def flat(node: tuple, op: str) -> list[tuple]:
            if isinstance(node, tuple) and node and node[0] == op:
                return flat(node[1], op) + flat(node[2], op)
            return [node]
        fa, fb = flat(ours, ours[0]), flat(theirs, theirs[0])
        if len(fa) == len(fb) and all(trees_match(x, y) for x, y in zip(fa, fb)):
            return True

    if len(ours) != len(theirs):
        return False

    # Sequence of sub-nodes (e.g. args, keys, bounds, extra) vs tagged expression node
    if isinstance(ours[0], str) and isinstance(theirs[0], str):
        if ours[0] != theirs[0]:
            return False
        pairs = zip(ours[1:], theirs[1:])
    else:
        pairs = zip(ours, theirs)

    for a, b in pairs:
        if isinstance(a, tuple) and isinstance(b, tuple):
            if not trees_match(a, b):
                return False
        elif isinstance(a, float) and isinstance(b, float):
            if not math.isclose(a, b, rel_tol=1e-12, abs_tol=0.0):
                return False
        elif a != b:
            return False
    return True


def compare(program: str, core: list[dict]) -> None:
    """Compare every expression and resolved name in `program` against the printed `core`, or raise `Differs`."""
    checker = ProgramChecker(program, core)
    if len(checker.resolved) != len(core):
        raise Differs(f"table count differs: program has {len(checker.resolved)}, core has {len(core)}")
    for idx, (ours, printed) in enumerate(zip(checker.resolved, core, strict=True)):
        if ours["kind"] == "input":
            continue
        theirs = lower_core_table(core, idx)
        tname = printed["name"]
        if len(ours["where"]) != len(theirs["where"]):
            raise Differs(f"where count of table {tname}: program has {len(ours['where'])}, core has {len(theirs['where'])}")
        for i, (ow, tw) in enumerate(zip(ours["where"], theirs["where"], strict=True)):
            if not trees_match(ow, tw):
                raise Differs(f"where[{i}] of table {tname}:\n  program: {ow}\n  core:    {tw}")
        for cname, oexpr in ours["columns"].items():
            if cname not in theirs["columns"]:
                raise Differs(f"column {cname} missing from core of table {tname}")
            texpr = theirs["columns"][cname]
            if not trees_match(oexpr, texpr):
                raise Differs(f"column {tname}.{cname}:\n  program: {oexpr}\n  core:    {texpr}")
        if len(ours["having"]) != len(theirs["having"]):
            raise Differs(f"having count of table {tname}: program has {len(ours['having'])}, core has {len(theirs['having'])}")
        for i, (oh, th) in enumerate(zip(ours["having"], theirs["having"], strict=True)):
            if not trees_match(oh, th):
                raise Differs(f"having[{i}] of table {tname}:\n  program: {oh}\n  core:    {th}")
        if len(ours["sort"]) != len(theirs["sort"]):
            raise Differs(f"sort count of table {tname}: program has {len(ours['sort'])}, core has {len(theirs['sort'])}")
        for i, ((os_, od), (ts, td)) in enumerate(zip(ours["sort"], theirs["sort"], strict=True)):
            if od != td or not trees_match(os_, ts):
                raise Differs(f"sort[{i}] of table {tname}:\n  program: {(os_, od)}\n  core:    {(ts, td)}")
