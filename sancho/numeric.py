"""Numbers in Quixote expressions: the one place that knows how int, decimal and float meet, and where a result has no room.

Nothing here fails. A result that does not fit its type, or a conversion that would lose something, is missing. That it is
an error is a condition of its own (`errors.py`), and a table asks for it where it needs the value.
"""
from __future__ import annotations

import math
from decimal import Decimal

import quixote as qe

from .core import FLOAT, Expr, Literal, Type

INT64, FLOAT64, BOOLEAN = qe.Type.int64, qe.Type.float64, qe.Type.boolean
WIDE = qe.Type.decimal128(19, 0)  # Holds every int.
WHOLE = {"int", "duration", "instant"}  # What is an Int64 in the engine.
NUMBER = {"to_int": r"^-?\d[\d_]*$", "to_decimal": r"^-?\d[\d_]*(\.\d+)?([eE][-+]?\d+)?$", "to_float": r"^-?\d[\d_]*(\.\d+)?([eE][-+]?\d+)?$"}


def number_type(kind: Type) -> qe.Type:
    return qe.Type.decimal128(kind.precision, kind.scale) if kind.name == "decimal" else FLOAT64 if kind.name == "float" else INT64


def as_float(x: qe.Expr, kind: Type) -> qe.Expr:
    return x if kind.name == "float" else x.cast(FLOAT64)


def present(condition: qe.Expr, value: qe.Expr, kind: Type) -> qe.Expr:
    return qe.if_else(condition, value, qe.lit_null(number_type(kind)))


# Where two types meet

def meet(left: Type, right: Type) -> tuple[Type, bool]:
    """The type that numbers of two types become to be one key of a join, and whether different numbers stay different there.
    If not, an exact comparison has to follow."""
    if left.base == right.base:
        return left.base, True
    if "float" not in (left.name, right.name):
        scale = max(left.scale, right.scale)
        whole = max(19 if kind.name == "int" else kind.precision - kind.scale for kind in (left, right))
        if scale + whole <= 38:
            return Type("decimal", scale + whole, scale), True
    return FLOAT, False


def join_keys(a: qe.Expr, b: qe.Expr, left: Type, right: Type) -> tuple[qe.Expr, qe.Expr, bool]:
    """Two values in one type of the engine, and whether they are equal only if the numbers are."""
    if left.base == right.base or not left.is_number:
        return a, b, True
    kind, exact = meet(left, right)
    a, b = (x if have.base == kind else x.cast(number_type(kind)) for x, have in ((a, left), (b, right)))
    return a, b, exact


MIRRORED = {"==": "==", "!=": "!=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}


def compare(op: str, a: qe.Expr, b: qe.Expr, one: Expr, other: Expr) -> qe.Expr:
    """Compares two values by what they are, also if their types differ."""
    left, right = one.type, other.type
    if left.is_number and left.base != right.base:
        # A constant below 2^53 is the same number as a float, and no int that is rounded comes near it.
        small = any(isinstance(e, Literal) and e.value is not None and abs(e.value) < 2**53 for e in (one, other))
        if {left.name, right.name} == {"int", "float"} and not small:
            return compare_exactly(op, a, b, left) if left.name == "int" else compare_exactly(MIRRORED[op], b, a, right)
        if {left.name, right.name} == {"decimal", "float"}:
            return compare_digits(op, a, b, left) if left.name == "decimal" else compare_digits(MIRRORED[op], b, a, right)
        # The engine compares decimals of different scales exactly.
        a, b = (as_float(x, kind) if "float" in (left.name, right.name) else x.cast(WIDE) if kind.name == "int" else x for x, kind in ((a, left), (b, right)))
    elif left.name == "bool" and op not in ("==", "!="):
        a, b = a.cast(INT64), b.cast(INT64)  # The engine has no order for booleans.
    return {"==": a == b, "!=": a != b, "<": a < b, "<=": a <= b, ">": a > b, ">=": a >= b}[op]


def compare_exactly(op: str, whole: qe.Expr, x: qe.Expr, kind: Type) -> qe.Expr:
    """An int and a float. As floats, two different numbers beyond 2^53 can be the same."""
    low, high = x.floor(), x.ceil()
    near = {"==": (low == x) & (whole == low.cast(INT64)), "!=": (low != x) | (whole != low.cast(INT64)), "<": whole < high.cast(INT64),
            "<=": whole <= low.cast(INT64), ">": whole > low.cast(INT64), ">=": whole >= high.cast(INT64)}[op]
    # Beyond all ints, where NaN is as well, and below them.
    result = qe.if_else(x < 2.0**63, qe.if_else(x < -2.0**63, qe.lit(op in ("!=", ">", ">=")), near), qe.lit(op in ("!=", "<", "<=")))
    unknown = x.is_null() | whole.is_null() if kind.optional else x.is_null()
    return qe.if_else(unknown, qe.lit_null(BOOLEAN), result)


def compare_digits(op: str, d: qe.Expr, x: qe.Expr, kind: Type) -> qe.Expr:
    """A decimal and a float. If the nearest float to the decimal is another one, that decides. If not, the digits of the float do,
    cut off after as many as the decimal has. It has no more of them if it is a whole number of 2^-scale."""
    near, cut = d.cast(FLOAT64), x.try_cast(qe.Type.decimal128(38, kind.scale))
    part = x * 2.0**kind.scale
    ends, positive = part == part.floor(), x > 0.0
    # Without room for the float it is the larger one of the two, by its size.
    less = qe.if_else(near == x, qe.if_else(cut.is_null(), positive, qe.if_else(ends | ~positive, d < cut, d <= cut)), near < x)
    same = (near == x) & ends & qe.coalesce(d == cut, False)
    found = {"==": same, "!=": ~same, "<": less, "<=": less | same, ">": ~(less | same), ">=": ~less}[op]
    return qe.if_else(x.is_null() | d.is_null(), qe.lit_null(BOOLEAN), found)


# Arithmetic

def arithmetic(name: str, a: qe.Expr, b: qe.Expr, kinds: list[Type], kind: Type, fits: bool = False) -> qe.Expr:
    """`fits` says that every result fits its type."""
    def apply(x, y):
        return x + y if name == "add" else x - y if name == "subtract" else x * y

    if kind.name == "float":
        return apply(as_float(a, kinds[0]), as_float(b, kinds[1]))
    if name == "multiply" and "float" in (kinds[0].name, kinds[1].name):  # a duration
        return (as_float(a, kinds[0]) * as_float(b, kinds[1])).round().try_cast(INT64)
    if kind.name in WHOLE:
        return apply(a, b) if fits else apply(a.cast(WIDE), b.cast(WIDE)).try_cast(INT64)  # The engine wraps an Int64 around.
    # An int counts as decimal(19, 0).
    scales = [k.scale for k in kinds]
    a, b = (x.cast(WIDE) if k.name == "int" else x for x, k in zip((a, b), kinds))
    result = apply(a, b).cast(number_type(kind))
    if fits:
        return result
    if name == "multiply":
        return present(product_fits(a, b, scales, kind), result, kind)
    return present(sum_fits(a, b if name == "add" else -b, scales, 38 - kind.scale), result, kind)


# Whether a result has room in a decimal of 38 digits. The engine fails if it has not, so nothing here may come that far.

def units(count: int, scale: int) -> qe.Expr:
    """So many units of the last digit."""
    return qe.lit(Decimal(f"{count}e-{scale}")).cast(qe.Type.decimal128(38, scale))


def shifted(x: qe.Expr, digits: int, scale: int) -> qe.Expr:
    """The same digits with the point further to the left."""
    return (x * qe.lit(Decimal(f"1e-{digits}"))).cast(qe.Type.decimal128(38, scale + digits))


def sum_fits(a: qe.Expr, b: qe.Expr, scales: list[int], whole: int) -> qe.Expr:
    """Whether a + b has at most so many digits before the point. Both have their own scale."""
    if scales[0] == scales[1]:  # Each alone has room, and from the limit there is room for the other.
        most = 10**(whole + scales[0]) - 1
        return qe.if_else(b >= units(0, scales[1]), a <= units(most, scales[0]) - b, a >= units(-most, scales[0]) - b)
    if scales[0] > scales[1]:
        a, b = b, a
    # The one with fewer digits after the point has room for ten times the limit.
    limit = qe.lit(Decimal(10**whole))
    return qe.if_else(a.abs() >= qe.lit(Decimal(2 * 10**whole)), False, (a + limit > -b) & (a - limit < -b))


def product_fits(a: qe.Expr, b: qe.Expr, scales: list[int], kind: Type) -> qe.Expr:
    """The same for a * b. Close to the limit the factor with more digits is taken apart into its last digit and the others."""
    whole, digits = 38 - kind.scale, lambda scale: qe.Type.decimal128(38, scale)

    def exactly(x: qe.Expr, y: qe.Expr, at: int, other: int) -> qe.Expr:
        x, y, scale = x.cast(digits(at)), y.cast(digits(other)), kind.scale
        if at:
            head = x.cast(digits(at - 1))
            last = (x - head.cast(digits(at))).cast(digits(at))
        else:
            last = (x % units(10, 0)).cast(digits(0))
            head = shifted((x - last).cast(digits(0)), 1, 0).cast(digits(0))  # The number of tens.
        rest = (last * y).cast(digits(scale))
        if not scale:
            return sum_fits((head * y).cast(digits(0)), shifted(rest, 1, 0), [0, 1], whole - 1)
        y = y if at else (y * qe.lit(Decimal(10))).cast(digits(other - 1))
        return sum_fits((head * y).cast(digits(scale - 1)), rest, [scale - 1, scale], whole)
    sizes = [x.cast(FLOAT64).abs() * 10.0**scale for x, scale in zip((a, b), scales)]
    about, limit = a.cast(FLOAT64).abs() * b.cast(FLOAT64).abs(), 10.0**whole
    exact = qe.if_else(sizes[0] >= sizes[1], exactly(a, b, *scales), exactly(b, a, *scales[::-1]))
    return qe.if_else(about < limit * (1 - 1e-12), True, qe.if_else(about > limit * (1 + 1e-12), False, exact))


def without_sign(name: str, a: qe.Expr, kind: Type, fits: bool = False) -> qe.Expr:
    """`negate` and `abs`. The least int has no counterpart."""
    if kind.name in WHOLE and not fits:
        a = a.cast(WIDE)
        return (-a if name == "negate" else a.abs()).try_cast(INT64)
    return -a if name == "negate" else a.abs()


def modulo(a: qe.Expr, b: qe.Expr, kinds: list[Type], kind: Type) -> qe.Expr | None:
    """The rest with the sign of b, or None if the engine has no room for it."""
    if kind.name == "float":
        a, b = as_float(a, kinds[0]), as_float(b, kinds[1])
    elif kind.name == "decimal":
        scale = max(k.scale for k in kinds)
        digits = scale + max(19 if k.name == "int" else k.precision - k.scale for k in kinds)
        if digits > 38:
            return None
        a, b = a.cast(qe.Type.decimal128(digits, scale)), b.cast(qe.Type.decimal128(digits, scale))
    zero = {"float": 0.0, "decimal": Decimal(0), "int": 0}[kind.name]
    rest = a % qe.null_if(b, zero)  # Has the sign of a. The result has that of b.
    rest = qe.if_else((rest != zero) & ((rest < zero) != (b < zero)), rest + b, rest).cast(number_type(kind))
    return qe.if_else(b.is_infinite() & a.is_not_null(), math.nan, rest) if kind.name == "float" else rest  # Infinity times nothing is no number.


def rounded(a: qe.Expr, digits: int, have: Type, kind: Type, fits: bool = False) -> qe.Expr:
    """`round(x, n)`. 999.96 has no room for its result in a decimal(5, 2)."""
    if have.name != "decimal" or digits >= have.scale:
        return a if have.name in ("int", "decimal") else a.round(min(digits, 1074))  # No float has more of them.
    room = qe.lit(Decimal(f"{10**have.precision - 5 * 10 ** (have.scale - digits - 1)}e-{have.scale}"))
    value = a.round(digits).cast(number_type(kind))
    return value if fits else present(a.abs() < room, value, kind)


# Conversions

def looks_like_a_number(a: qe.Expr, name: str) -> qe.Expr:
    return a.regexp_like(NUMBER[name])


def conversion(name: str, a: qe.Expr, have: Type, kind: Type) -> qe.Expr | None:
    """`int`, `float` and `decimal`, or None if the engine has no room for the way there."""
    if have.name == "text":
        return from_text(name, a, kind)
    if name == "to_float":
        return as_float(a, have)
    if name == "to_int":
        return a if have.name == "int" else present(a == a.trunc(), a.trunc().try_cast(INT64), kind)
    if have.name == "int":
        return a.try_cast(number_type(kind))
    if have.name == "decimal":
        value = a.try_cast(number_type(kind))
        return value if have.scale <= kind.scale else present(value == a, value, kind)
    # The cast of a float cuts off. One digit more is enough to round what the float really is.
    if kind.precision < 38:
        return a.try_cast(qe.Type.decimal128(kind.precision + 1, kind.scale + 1)).round(kind.scale).try_cast(number_type(kind))
    if kind.scale > 21:  # A float below 2^53 and one digit more need more than 38 digits.
        return None
    # From 2^53 on a float is a whole number, and needs no digit more, for which there might be no room.
    near = a.try_cast(qe.Type.decimal128(38, kind.scale + 1)).round(kind.scale).cast(number_type(kind))
    return qe.if_else(a.abs() < 2.0**53, near, a.try_cast(number_type(kind)))


def from_text(name: str, a: qe.Expr, kind: Type) -> qe.Expr:
    plain, number = a.replace("_", "").replace("E", "e").replace("e+", "e"), looks_like_a_number(a, name)
    value = plain.try_cast(number_type(kind))
    if name == "to_float":  # The engine has no float for a number beyond them all.
        value = qe.coalesce(value, qe.if_else(plain.starts_with("-"), -math.inf, math.inf))
    if name == "to_decimal":
        # The engine rounds, and gives nothing for what is too large. Digits that would be lost have to be zeros. An exponent
        # moves the point: 1.50e-3 has one digit after it that counts, and three more places.
        zeros = plain.regexp_like(rf"^-?\d+(\.\d{{0,{kind.scale}}}0*)?$")
        after, ending = plain.regexp_extract(r"\.(\d+)e", 1), plain.regexp_extract(r"([0.]*)e", 1).replace(".", "")
        places = after.length() - ending.length() - plain.regexp_extract(r"e(-?\d+)$", 1).try_cast(INT64)
        number = number & qe.if_else(plain.contains("e"), plain.regexp_like(r"^-?[0.]+e") | qe.coalesce(places <= kind.scale, False), zeros)
    return present(number, value, kind)


# Sums

def summed(x: qe.Expr, kind: Type, fits: bool):
    """A sum: the aggregates of the engine, what makes the result of them, and what says that it has no room. `fits` says that
    it always has."""
    zero = qe.lit(Decimal(0)).cast(number_type(kind)) if kind.name == "decimal" else qe.lit(0.0 if kind.name == "float" else 0)
    if kind.name == "float" or fits:
        return [x.sum()], lambda c: qe.coalesce(c[0].cast(number_type(kind)), zero), lambda c: qe.lit(False)
    if kind.name in WHOLE:  # The engine adds an Int64 without a look at what no longer fits.
        return ([x.cast(WIDE).sum()], lambda c: qe.if_else(c[0].is_null(), zero, c[0].try_cast(INT64)),
                lambda c: c[0].is_not_null() & c[0].try_cast(INT64).is_null())
    # The engine fails at once if a decimal sum has no room, also if nobody needs it. So the lower 19 digits and those above
    # them are added apart, which has room for all rows that there can be.
    whole, x, scale = number_type(kind), x.cast(number_type(kind)), kind.scale
    if scale < 19:
        high, one = shifted(x, 19, scale).cast(whole), units(1, scale)  # Cut off
        low = (x - (high * qe.lit(Decimal(10**19))).cast(whole)).cast(whole)
        room = lambda c: sum_fits(c[0].cast(whole), shifted(c[1], 19, scale), [scale, scale + 19], 19 - scale)
        back = lambda head: (head * qe.lit(Decimal(10**19))).cast(whole)
        carry = lambda rest: shifted(rest, 19, scale).cast(whole)
    else:
        upper = qe.Type.decimal128(38, scale - 19)
        high, one = x.cast(upper), units(1, scale - 19)
        low = x - high.cast(whole)
        room = lambda c: sum_fits(c[0], c[1].cast(whole), [scale - 19, scale], 38 - scale)
        back = lambda head: head.cast(whole)
        carry = lambda rest: rest.cast(upper)

    def total(c: list[qe.Expr]) -> qe.Expr:
        """Both together, like on paper: what the lower part has too much goes to the upper one. And then one unit goes back,
        or the upper part alone might have no room."""
        head, rest = c[0] + carry(c[1]), c[1] - back(carry(c[1]))
        moved = qe.if_else(head >= units(0, 0), one, -one)
        return (back(head - moved) + (rest + back(moved)).cast(whole)).cast(whole)
    sure = lambda c: qe.coalesce(room(c), True)
    return [high.sum(), low.sum()], lambda c: qe.if_else(sure(c), qe.coalesce(total(c), zero), qe.lit_null(whole)), lambda c: ~sure(c)
