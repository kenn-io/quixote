"""The functions of appendix B. Each takes the values and the types of its arguments, and the type of the result.

All of them give missing for a missing argument, but `least` and `greatest`. "Round" means to the nearest, halves away from zero."""
from __future__ import annotations

import datetime
import math
import re
from fractions import Fraction

from . import zones
from .values import DAY, EPOCH, LEAST, MOST, ProgramFails, Type, add_months, compare, converted, fits, rounded, to_float

LITERAL = re.compile(r"-?(\d[\d_]*(\.\d+)?)([eE][-+]?\d+)?", re.ASCII)
WHITE = "".join(map(chr, (*range(9, 14), *range(28, 33), 0x85, 0xA0, 0x1680, *range(0x2000, 0x200B), 0x2028, 0x2029, 0x202F, 0x205F, 0x3000)))


def whole(x, step) -> int:
    """`floor`, `ceil` and `round`: an int, and an error if it does not fit."""
    if isinstance(x, float) and not math.isfinite(x):
        raise ProgramFails(f"{x} has no whole number")
    return fits(int(step(Fraction(x))), Type("int"))


def round_to(x, digits: int, kind: Type):
    digits = min(digits, 1074)  # No float and no decimal has more of them after the point.
    if isinstance(x, float):
        return x if not math.isfinite(x) else to_float(Fraction(rounded(Fraction(x) * 10**digits), 10**digits))
    return fits(Fraction(rounded(Fraction(x) * 10**digits), 10**digits), kind) if kind.name == "decimal" else x


def mod(a, b, kind: Type):
    """a - b * floor(a / b) with the exact quotient, so with the sign of b."""
    if b == 0:
        return None
    if isinstance(a, float) or isinstance(b, float):
        a, b = to_float(a), to_float(b)
        if b == 0:
            return None
        if not math.isfinite(a) or b != b:
            return math.nan
        if math.isinf(b):
            return a if a == 0 or (a > 0) == (b > 0) else b
        return to_float(Fraction(a) - Fraction(b) * (Fraction(a) / Fraction(b)).__floor__())
    return fits(Fraction(a) - Fraction(b) * (Fraction(a) / Fraction(b)).__floor__(), kind) if kind.name == "decimal" else a % b


def sign(x) -> int:
    return compare(x, 0)  # So NaN, the largest value, has 1.


def of_float(f, x):
    """`sqrt`, `exp`, `ln` and `log10`, missing where there is no value."""
    x = to_float(x)
    if f in (math.log, math.log10) and x <= 0 or f is math.sqrt and x < 0:
        return None
    try:
        return f(x) + 0.0
    except OverflowError:
        return math.inf


def to_int(x, kind: Type):
    if kind.name == "text":
        return number_in(x) if (n := number_in(x)) is not None and n.denominator == 1 and re.fullmatch(r"-?\d[\d_]*", x, re.ASCII) and LEAST <= n <= MOST else None
    if isinstance(x, float) and not math.isfinite(x) or Fraction(x).denominator != 1:
        raise ProgramFails(f"{x} is not whole")
    return fits(int(x), Type("int"))


def to_decimal(x, kind: Type, want: Type):
    if kind.name == "text":
        n = number_in(x)
        return n if n is not None and (n * 10**want.scale).denominator == 1 and abs(n) * 10**want.scale < 10**want.precision else None
    if isinstance(x, float):
        if not math.isfinite(x):
            raise ProgramFails(f"{x} is no decimal")
        return fits(Fraction(rounded(Fraction(x) * 10**want.scale), 10**want.scale), want)
    return fits(Fraction(x), want)


def number_in(x: str) -> Fraction | None:
    """The number if the whole text is a literal of one, with an optional minus."""
    return Fraction(x.replace("_", "")) if LITERAL.fullmatch(x) else None


def float_in(x: str) -> float | None:
    n = number_in(x)
    return None if n is None else to_float(n)


def written(x, kind: Type) -> str:
    """A value as its literal."""
    if kind.name == "bool":
        return "true" if x else "false"
    if kind.name in ("int", "text"):
        return str(x)
    if kind.name == "decimal":
        digits = str(abs(int(x * 10**kind.scale))).rjust(kind.scale + 1, "0")
        return "-" * (x < 0) + (digits[:-kind.scale] + "." + digits[-kind.scale:] if kind.scale else digits)
    if kind.name == "float":
        return "nan" if x != x else str(x) if math.isinf(x) else shortest(x)
    if kind.name == "date":
        return datetime.date.fromordinal(x + EPOCH).isoformat()
    if kind.name == "time_of_day":
        return clock(x)
    if kind.name == "instant":
        day, time = divmod(x, DAY)
        return f"{datetime.date.fromordinal(day + EPOCH).isoformat()}T{clock(time)}Z"
    if kind.name == "duration":
        for unit, size in (("h", 3600 * 10**9), ("min", 60 * 10**9), ("s", 10**9), ("ms", 10**6), ("us", 10**3), ("ns", 1)):
            if x % size == 0:
                return f"{x // size} {unit}"
    raise ProgramFails(f"a {kind} has no text")


def shortest(x: float) -> str:
    """A float literal has an exponent (10.1), with the fewest digits that give the value back."""
    digits, _, exponent = f"{x!r}".partition("e")
    whole_, _, rest = digits.lstrip("-").partition(".")
    number = (whole_ + rest).lstrip("0") or "0"
    power = int(exponent or 0) - len(rest)
    while len(number) > 1 and number.endswith("0"):
        number, power = number[:-1], power + 1
    if number == "0":
        return "0e0"
    return "-" * (x < 0) + number[0] + ("." + number[1:] if number[1:] else "") + f"e{power + len(number) - 1}"


def clock(time: int) -> str:
    seconds, rest = divmod(time, 10**9)
    text = f"{seconds // 3600:02}:{seconds // 60 % 60:02}"
    if seconds % 60 or rest:
        text += f":{seconds % 60:02}"
    return text + (f".{rest:09}".rstrip("0") if rest else "")


def lower(x: str) -> str:
    """Each letter by itself, and one letter for one. Only İ has two in Python."""
    return "".join(letter.lower()[0] for letter in x)


def upper(x: str) -> str:
    """The same. Where Python has two letters, as for ß, the letter stays, or is the one with which a word would begin (ᾀ, ᾈ)."""
    return "".join(next((large for large in (letter.upper(), letter.title()) if len(large) == 1), letter) for letter in x)


def substring(x: str, start: int, count: int) -> str:
    """Places count from 1, and those outside of the text are left out."""
    return x[max(start, 1) - 1:max(start + count, 1) - 1] if count > 0 else ""


def like(x: str, pattern: str) -> bool:
    """Whether the whole text matches, where `%` is any text and `_` one code point."""
    ends = {0}  # Where a match of the pattern so far can end.
    for sign_ in pattern:
        if sign_ == "%":
            ends = set(range(min(ends), len(x) + 1)) if ends else ends
        else:
            ends = {i + 1 for i in ends if i < len(x) and (sign_ == "_" or x[i] == sign_)}
    return len(x) in ends


def floor_date(day: int, months: int, days: int) -> int:
    """The first date of the day, week, month, quarter or year."""
    if days == 1:
        return day
    if days == 7:
        return fits(day - (day + 3) % 7, Type("date"))  # 1970-01-01 was a Thursday.
    date = datetime.date.fromordinal(day + EPOCH)
    return datetime.date(date.year, (date.month - 1) // months * months + 1, 1).toordinal() - EPOCH


def chosen(values: list, kinds: list[Type], want: Type, sign_: int):
    """`least` and `greatest` skip missing values. The chosen one gets the common type."""
    best = None
    for value, kind in zip(values, kinds):
        value = converted(value, kind, want)
        if value is not None and (best is None or compare(value, best) * sign_ > 0):
            best = value
    return best
