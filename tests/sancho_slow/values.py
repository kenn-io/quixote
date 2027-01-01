"""Values, their order and their arithmetic: sections 2.1 to 2.4.

A value stands here as
    missing             None                           instant, duration, time_of_day   int, nanoseconds
    bool, int, text     bool, int, str                 date                             int, days since 1970-01-01
    float               float, -0.0 as 0.0             period                           (months, days)
    decimal(p, s)       Fraction, a multiple of 10^-s
So what a number means depends on its type, and every operation gets the types with the values."""
from __future__ import annotations

import datetime
import functools
import math
from dataclasses import dataclass
from fractions import Fraction

LEAST, MOST = -(2**63), 2**63 - 1
EPOCH = datetime.date(1970, 1, 1).toordinal()
FIRST_DAY, LAST_DAY = 1 - EPOCH, datetime.date(9999, 12, 31).toordinal() - EPOCH
DAY = 86_400 * 10**9


class Unsettled(Exception):
    """The language does not say what the last digits of a number are, so there is no one right answer."""


class NeverMissing(Exception):
    """A value is missing whose type says that it never is. So the checker has accepted a program that it does not understand."""


class ProgramFails(Exception):
    """An error of section 6.6: the program ends without a result."""


class TooLarge(ProgramFails):
    """An int that does not fit in a sum, a difference, a product or a minus."""


@dataclass(frozen=True)
class Type:
    name: str  # bool, int, decimal, float, text, date, instant, time_of_day, duration, period or missing
    optional: bool = False
    precision: int = 0
    scale: int = 0
    zone: str | None = None

    def __str__(self) -> str:
        size = f"({self.precision}, {self.scale})" if self.name == "decimal" else ""
        return self.name + size + (f' in "{self.zone}"' if self.zone else "") + ("?" if self.optional else "")


NUMBERS = ("int", "decimal", "float")


# Order and equality (2.2)

def compare(a, b) -> int:
    """-1, 0 or 1 for two values that are there. Numbers of different types compare by their exact value; NaN equals NaN and is the largest."""
    if isinstance(a, float) or isinstance(b, float):
        for x, y, sign in ((a, b, 1), (b, a, -1)):
            if x != x:
                return 0 if y != y else sign
        for x, y, sign in ((a, b, 1), (b, a, -1)):
            if isinstance(x, float) and math.isinf(x):
                return 0 if x == y else sign if x > 0 else -sign
        a, b = Fraction(a), Fraction(b)
    return (a > b) - (a < b)


def same(a, b) -> bool:
    """Whether two values are the same thing: missing is the same as missing, and different from every value."""
    if a is None or b is None:
        return a is b
    return compare(a, b) == 0


def all_same(a, b) -> bool:
    return len(a) == len(b) and all(map(same, a, b))


def stably_sorted(rows: list, keys: list[tuple]) -> list:
    """The rows sorted by `(value of a row, whether it goes down)`. Missing stands last, up and down, and rows that are the same stay as they were."""
    def order(left, right) -> int:
        for value, down in keys:
            a, b = value(left), value(right)
            if a is None or b is None:
                if a is not b:
                    return 1 if a is None else -1
                continue
            if result := compare(a, b):
                return -result if down else result
        return 0
    return sorted(rows, key=functools.cmp_to_key(order))


# Numbers (2.4)

def rounded(x: Fraction) -> int:
    """The nearest whole number, halves away from zero."""
    whole = (2 * abs(x) + 1) // 2
    return int(-whole if x < 0 else whole)


def to_float(x) -> float:
    """The nearest float, and infinity beyond the largest one."""
    if isinstance(x, float):
        return x + 0.0
    x = Fraction(x)
    try:
        return x.numerator / x.denominator + 0.0
    except OverflowError:
        return -math.inf if x < 0 else math.inf


def fits(value, kind: Type):
    """The value, or an error if it does not fit its type: a result is never a wrong number."""
    if value is None:
        return None
    if kind.name in ("int", "instant", "duration") and not LEAST <= value <= MOST:
        raise ProgramFails(f"{value} does not fit {kind}")
    if kind.name == "decimal":
        scaled = Fraction(value) * 10**kind.scale
        if scaled.denominator != 1 or abs(scaled) >= 10**kind.precision:
            raise ProgramFails(f"{value} does not fit {kind}")
        return Fraction(value)
    if kind.name == "date" and not FIRST_DAY <= value <= LAST_DAY:
        raise ProgramFails(f"{value} is no day of the years 1 to 9999")
    if kind.name == "float":
        return float(value) + 0.0
    return value


def whole(value, kind: Type):
    """The result of a sum, a difference, a product or a minus that is no float."""
    try:
        return fits(value, kind)
    except ProgramFails as error:
        raise TooLarge(*error.args) if kind.name == "int" else error


def converted(value, have: Type, want: Type):
    """A value in the common type of several (5.4): a number as a decimal or a float, a day with or without its zone."""
    if value is None or have.name == want.name != "decimal":
        return value
    if want.name == "float":
        return to_float(value)
    return fits(Fraction(value), want) if want.name == "decimal" else value


def ieee(operation, a: float, b: float) -> float:
    try:
        return operation(a, b) + 0.0
    except OverflowError:
        return math.inf


def add_months(day: int, months: int) -> int:
    """The same day of a later or earlier month, or the last day of a shorter one."""
    date = datetime.date.fromordinal(day + EPOCH)
    month = date.year * 12 + date.month - 1 + months
    year, month = month // 12, month % 12 + 1
    if not 1 <= year <= 9999:
        raise ProgramFails("a day outside of the years 1 to 9999")
    last = (datetime.date(year + month // 12, month % 12 + 1, 1) - datetime.timedelta(1)).day if (year, month) != (9999, 12) else 31
    return datetime.date(year, month, min(date.day, last)).toordinal() - EPOCH


def arithmetic(sign: str, a, left: Type, b, right: Type, result: Type):
    """`a + b`, `a - b`, `a * b`, `a / b` and `a ^ b`, missing if a side is."""
    if a is None or b is None:
        return None
    names = {left.name, right.name}
    if sign == "/":
        # Whole numbers of one unit, such as 0.01. A float has room for so many.
        if "float" not in names and max(abs(a), abs(b)) * 10 ** max(left.scale, right.scale) >= 2**51:
            raise Unsettled(f"{a} / {b}")
        return divided(a, b)
    if sign == "^":
        return power(to_float(a), to_float(b))
    if left.name == "date" and right.name == "period":
        months, days = (n if sign == "+" else -n for n in b)
        return fits((add_months(a, months) if months else a) + days, result)
    if left.name == "date":
        return a - b  # A number of days.
    if names == {"duration", "float"}:  # Only a product.
        x, length = (a, b) if left.name == "float" else (b, a)
        if not math.isfinite(x):
            raise ProgramFails(f"a duration times {x}")
        return fits(rounded(Fraction(x) * length), result)
    if "float" in names:
        a, b = to_float(a), to_float(b)
        return ieee({"+": float.__add__, "-": float.__sub__, "*": float.__mul__}[sign], a, b)
    return whole(a + b if sign == "+" else a - b if sign == "-" else a * b, result)


def divided(a, b) -> float | None:
    """Always a float. For whole numbers and decimals the exact quotient, rounded once."""
    if b == 0:
        return None
    if isinstance(a, float) or isinstance(b, float):
        a, b = to_float(a), to_float(b)
        return None if b == 0 else ieee(float.__truediv__, a, b)
    return to_float(Fraction(a) / Fraction(b))


def power(a: float, b: float) -> float | None:
    """Missing where there is no value: a negative number to a fractional power, and 0 to a negative one."""
    if a < 0 and math.isfinite(b) and b != int(b) or a == 0 and b < 0:
        return None
    try:
        return math.pow(a, b) + 0.0
    except OverflowError:
        return -math.inf if a < 0 and int(b) % 2 else math.inf


def negated(a, kind: Type):
    return None if a is None else -a + 0.0 if kind.name == "float" else whole(-a, kind)


# Missing values (2.3)

def both(a: bool | None, b) -> bool | None:
    """`a and b`. The right side is a function, as it is not computed if the left one settles the result."""
    if a is False:
        return False
    second = b()
    return False if second is False else None if a is None or second is None else True


def either(a: bool | None, b) -> bool | None:
    if a is True:
        return True
    second = b()
    return True if second is True else None if a is None or second is None else False


def among(x, members: list) -> bool | None:
    """`x in (…)`."""
    if x is None:
        return None
    if any(m is not None and compare(x, m) == 0 for m in members):
        return True
    return None if any(m is None for m in members) else False
