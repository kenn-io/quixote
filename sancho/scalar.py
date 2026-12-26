"""Functions of one row as Quixote expressions.

An instant, a duration and a time of day are Int64 nanoseconds inside a plan, and a date
is a Date32. The engine knows no time zones, so a zone becomes a list of offsets for the
range of times that the data have.
"""
from __future__ import annotations

import datetime
import math
from decimal import Decimal

import quixote as qe

from .core import Aggregate, Call, Expr, IsThere, Literal, Pick, Type, fingerprint, walk
from .zones import DAY, EPOCH, FIRST, LAST, SECOND, date_of, zone

INT64, FLOAT64, UTF8, DATE32, BOOLEAN = qe.Type.int64, qe.Type.float64, qe.Type.utf8, qe.Type.date32, qe.Type.boolean
STAMP = qe.Type.timestamp("ns")
WIDE = qe.Type.decimal128(19, 0)  # Holds every int.
EVER = (FIRST * SECOND, LAST * SECOND - 1)  # The instants for which zones are defined.
FIRST_DAY, LAST_DAY = datetime.date.min.toordinal() - EPOCH, datetime.date.max.toordinal() - EPOCH
SPACE = "\t\n\v\f\r\x1c\x1d\x1e\x1f \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"


class Unsupported(Exception):
    """A program that is right but that the compiler cannot run yet."""


def engine_type(kind: Type) -> qe.Type:
    if kind.name == "decimal":
        return qe.Type.decimal128(kind.precision, kind.scale)
    return {"bool": BOOLEAN, "float": FLOAT64, "text": UTF8, "date": DATE32}.get(kind.name, INT64)


def literal(value, kind: Type) -> qe.Expr:
    if value is None:
        return qe.lit_null(engine_type(kind))
    if kind.name == "date":
        return qe.lit(date_of(value))
    if kind.name == "decimal":
        return qe.lit(Decimal(value)).cast(engine_type(kind))
    return qe.lit(float(value) if kind.name == "float" else value)


def either(*parts: qe.Expr) -> qe.Expr:
    result = parts[0]
    for part in parts[1:]:
        result = result | part
    return result


def all_of(*parts: qe.Expr) -> qe.Expr:
    result = parts[0]
    for part in parts[1:]:
        result = result & part
    return result


def if_present(condition: qe.Expr, value: qe.Expr, kind: Type) -> qe.Expr:
    return qe.if_else(condition, value, qe.lit_null(engine_type(kind)))


def as_float(x: qe.Expr, kind: Type) -> qe.Expr:
    return x if kind.name == "float" else x.cast(FLOAT64)


def floor_mod(x: qe.Expr, size: int, low: int = -1) -> qe.Expr:
    """What is left over the whole multiples of a positive size. `low` is the least value that x can have."""
    rest = x % size
    return rest if low >= 0 else qe.if_else(rest < 0, rest + size, rest)


def require(x: qe.Expr, good: qe.Expr) -> qe.Expr:
    """An Int64 value, and an error for a row where the condition is not true."""
    return x.int_divide(qe.if_else(good | x.is_null(), 1, 0))


def insist(value: qe.Expr, good: qe.Expr, kind: qe.Type) -> qe.Expr:
    """The value, and an error for a row where the condition is false. Without an answer it counts as true."""
    one = qe.lit(1).int_divide(qe.if_else(qe.coalesce(good, True), 1, 0))
    return qe.if_else(one == 1, value, qe.lit_null(kind))


# What can fail for a row. Behind `and` and `or` it must not run where the answer is already known.
RISKY = {"add", "subtract", "multiply", "negate", "abs", "to_int", "to_decimal", "floor", "ceil", "round", "round_to", "add_period", "date_in", "time_of_day", "floor_instant", "floor_zoned", "midnight",
         "instant_at"}


def risks(e: Expr) -> set[str]:
    """The parts of an expression that can fail."""
    def risky(part: Expr) -> bool:
        if isinstance(part, Aggregate):
            return part.function == "sum" and part.type.name in ("int", "duration")
        return isinstance(part, Call) and part.name in RISKY and part.type.name != "float" or isinstance(part, (Pick, IsThere)) and part.picked.way == "single"

    return {fingerprint(part) for part in walk(e) if risky(part)}


def can_fail(e: Expr, reach) -> bool:
    """Whether a value can be an error for some row. It cannot where the ranges of the data rule that out; `reach` gives them."""
    def surely(part: Expr) -> bool:
        name, kind = part.name, part.type
        if name not in ("add", "subtract", "multiply", "negate", "abs", "add_period", "floor_instant", "date_in", "time_of_day", "floor_zoned", "midnight", "instant_at"):
            return False
        if name in ("date_in", "time_of_day", "floor_zoned"):
            before = reach(part.args[0])
            return before is not None and before[0] >= EVER[0] + 400 * DAY and before[1] <= EVER[1] - DAY
        if name in ("midnight", "instant_at"):
            before = reach(part.args[0])
            return before is not None and before[0] >= FIRST // 86_400 and before[1] < LAST // 86_400
        found = reach(part)
        if found is None:
            return False
        if kind.name == "decimal":
            return max(-found[0], found[1]) < 10 ** (kind.precision - kind.scale)
        least, most = (FIRST_DAY, LAST_DAY) if kind.name == "date" else (-2**63, 2**63 - 1)
        return least <= found[0] and found[1] <= most

    for part in walk(e):
        if isinstance(part, Call) and part.name in RISKY and part.type.name != "float" and not surely(part) or isinstance(part, (Pick, IsThere)) and part.picked.way == "single":
            return True
        if isinstance(part, Aggregate) and part.function == "sum" and part.type.name != "float":
            found, most = reach(part), 10 ** (38 - part.type.scale) if part.type.name == "decimal" else 2**63
            if found is None or max(-found[0], found[1]) >= most:
                return True
    return False


MIRRORED = {"==": "==", "!=": "!=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}


def compare(op: str, a: qe.Expr, b: qe.Expr, one: Expr, other: Expr) -> qe.Expr:
    """Compares two values by what they are, also if their types differ."""
    left, right = one.type, other.type
    # A constant below 2^53 is the same number as a float, and no int that is rounded comes near it.
    small = any(isinstance(e, Literal) and e.type.is_number and e.value is not None and abs(e.value) < 2**53 for e in (one, other))
    if {left.name, right.name} == {"int", "float"} and not small:
        return compare_exactly(op, a, b, left) if left.name == "int" else compare_exactly(MIRRORED[op], b, a, right)
    a, b = alike(a, b, left, right)
    if left.name == right.name == "bool" and op not in ("==", "!="):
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


def alike(a: qe.Expr, b: qe.Expr, left: Type, right: Type) -> tuple[qe.Expr, qe.Expr]:
    """Two values in one type of the engine, so that it can compare them."""
    if left.base == right.base or not left.is_number:
        return a, b
    if "float" in (left.name, right.name):
        return as_float(a, left), as_float(b, right)
    if left.name == right.name == "decimal":
        return a, b
    return tuple(x.cast(WIDE) if kind.name == "int" else x for x, kind in ((a, left), (b, right)))  # Decimals compare whatever their scale is.


def scalar(e: Call, args: list[qe.Expr], reach, known=lambda: None) -> qe.Expr:
    """The expression of a call. `reach` gives the least and the largest value of an instant or a date, and `known` those of
    the result, or None."""
    name, kinds = e.name, [arg.type for arg in e.args]
    a, b = args[0], args[1] if len(args) > 1 else None
    kind = e.type
    if name in ("and", "or"):
        result, met = a, risks(e.args[0])
        for part, value in zip(e.args[1:], args[1:]):
            both = result & value if name == "and" else result | value
            if not risks(part) <= met:  # What the left side has needed as well cannot fail only now.
                both = qe.if_else(qe.coalesce(result, True), both, False) if name == "and" else qe.if_else(qe.coalesce(result, False), True, both)
            result = both
        return result
    if name == "not":
        return ~a
    if name == "if":
        return qe.if_else(a, args[1], args[2])
    if name == "otherwise":
        return qe.coalesce(a, b)
    if name == "is_missing":
        return a.is_null()
    if name in ("present_value", "strip_zone"):
        return a
    if name in ("==", "!=", "<", "<=", ">", ">="):
        return compare(name, a, b, *e.args)
    if name == "same":
        if "missing" in (kinds[0].name, kinds[1].name):
            return (b if kinds[0].name == "missing" else a).is_null()
        equal = compare("==", a, b, *e.args)
        if not (kinds[0].optional or kinds[1].optional):
            return equal
        return qe.if_else(a.is_null() | b.is_null(), a.is_null() & b.is_null(), equal)
    if name == "in":
        some = [(value, arg) for value, arg in zip(args[1:], e.args[1:]) if arg.type.name != "missing"]
        parts = [compare("==", a, value, e.args[0], arg) for value, arg in some]
        if len(some) < len(args) - 1:
            parts.append(qe.lit_null(BOOLEAN))
        return either(*parts)
    if name == "convert":
        return a.cast(engine_type(kind))
    if name in ("least", "greatest"):
        return (qe.least if name == "least" else qe.greatest)(*args)
    if name in ("add", "subtract", "multiply"):
        limits = known() if kind.name in ("int", "duration", "instant") else None
        return arithmetic(name, a, b, kinds, kind, limits is not None and limits[0] >= -2**63 and limits[1] < 2**63)
    if name == "divide":
        top, bottom = as_float(a, kinds[0]), as_float(b, kinds[1])
        sure = isinstance(e.args[1], Literal) and e.args[1].value
        return top / (bottom if sure else qe.null_if(bottom, 0.0))
    if name == "power":
        x, y = as_float(a, kinds[0]), as_float(b, kinds[1])
        none = (x == 0.0) & (y < 0.0) | (x < 0.0) & y.is_finite() & (y != y.floor())
        return if_present(~none, x.power(y), kind)
    if name in ("negate", "abs"):
        if kind.name in ("int", "duration"):  # The least int has no counterpart.
            a = a.cast(WIDE)
            return (-a if name == "negate" else a.abs()).cast(INT64)
        return -a if name == "negate" else a.abs()
    if name == "sign":
        return a.sign().cast(INT64)
    if name == "mod":
        if kind.name == "float":
            a, b = as_float(a, kinds[0]), as_float(b, kinds[1])
        elif kind.name == "decimal":
            scale = max(k.scale for k in kinds)
            digits = scale + max(19 if k.name == "int" else k.precision - k.scale for k in kinds)
            if digits > 38:
                raise Unsupported("mod(…) of numbers that together have more than 38 digits")
            a, b = a.cast(qe.Type.decimal128(digits, scale)), b.cast(qe.Type.decimal128(digits, scale))
        zero = {"float": 0.0, "decimal": Decimal(0), "int": 0}[kind.name]
        rest = a % qe.null_if(b, zero)  # Has the sign of a. The result has that of b.
        rest = qe.if_else((rest != zero) & ((rest < zero) != (b < zero)), rest + b, rest).cast(engine_type(kind))
        return qe.if_else(b.is_infinite() & a.is_not_null(), math.nan, rest) if kind.name == "float" else rest  # Infinity times nothing is no number.
    if name in ("floor", "ceil", "round"):
        if kinds[0].name == "int":
            return a
        return {"floor": a.floor, "ceil": a.ceil, "round": a.round}[name]().cast(INT64)
    if name == "round_to":
        return a if kinds[0].name == "int" else a.round(e.detail).cast(engine_type(kind))
    if name in ("sqrt", "ln", "log10", "exp"):
        x = as_float(a, kinds[0])
        if name == "exp":
            return x.exp()
        return if_present(x >= 0.0 if name == "sqrt" else x > 0.0, {"sqrt": x.sqrt, "ln": x.ln, "log10": x.log10}[name](), kind)
    if name.startswith("to_"):
        return conversion(name, a, kinds[0], kind)
    if kinds[0].name == "text":
        return text(name, e, args)
    return time(name, e, args, reach)


def arithmetic(name: str, a: qe.Expr, b: qe.Expr, kinds: list[Type], kind: Type, fits: bool = False) -> qe.Expr:
    """`fits` says that every result fits its type."""
    def apply(x, y):
        return x + y if name == "add" else x - y if name == "subtract" else x * y

    if kind.name == "float":
        return apply(as_float(a, kinds[0]), as_float(b, kinds[1]))
    if kind.name == "decimal":
        # An int counts as decimal(19, 0).
        a, b = (x.cast(qe.Type.decimal128(19, 0)) if k.name == "int" else x for x, k in zip((a, b), kinds))
        return apply(a, b).cast(engine_type(kind))
    if kinds[0].name == kinds[1].name == "date":
        return a.date_diff_days(b)
    if name == "multiply" and "float" in (kinds[0].name, kinds[1].name):
        return (as_float(a, kinds[0]) * as_float(b, kinds[1])).round().cast(INT64)
    if kind.name in ("int", "duration", "instant") and not fits:
        return apply(a.cast(WIDE), b.cast(WIDE)).cast(INT64)  # The engine wraps around where a result does not fit an Int64.
    return apply(a, b)


def conversion(name: str, a: qe.Expr, have: Type, kind: Type) -> qe.Expr:
    if name == "to_text":
        if have.name in ("instant", "duration", "time_of_day"):
            raise Unsupported(f"text(…) of {have.base}")
        return a.cast(UTF8)
    if have.name == "text":
        number = r"^-?\d[\d_]*$" if name == "to_int" else r"^-?\d[\d_]*(\.\d+)?(e-?\d+)?$"
        plain = a.replace("_", "")
        value = plain.try_cast(engine_type(kind))
        if name == "to_decimal":
            # The engine rounds, and gives nothing for what is too large. Digits that would be lost have to be zeros. An exponent
            # moves the point: 1.50e-3 has one digit after it that counts, and three more places.
            zeros = plain.regexp_like(rf"^-?\d+(\.\d{{0,{kind.scale}}}0*)?$")
            after, ending = plain.regexp_extract(r"\.(\d+)e", 1), plain.regexp_extract(r"([0.]*)e", 1).replace(".", "")
            places = after.length() - ending.length() - plain.regexp_extract(r"e(-?\d+)$", 1).try_cast(INT64)
            exact = qe.if_else(a.contains("e"), plain.regexp_like(r"^-?[0.]+e") | qe.coalesce(places <= kind.scale, False), zeros)
            value = insist(value, value.is_not_null() & exact, engine_type(kind))
        return if_present(a.regexp_like(number), value, kind)
    if name == "to_float":
        return as_float(a, have)
    if name == "to_int":
        if have.name == "int":
            return a
        return require(a.trunc().cast(INT64), a == a.trunc())
    if have.name == "float":
        if kind.scale > 21:  # The engine multiplies by a power of ten that a float cannot hold from here on.
            raise Unsupported("decimal(…) of a float with more than 21 digits after the point")
        # The cast cuts off. One digit more is enough to round what the float really is.
        wide = qe.Type.decimal128(min(38, kind.precision + 1), kind.scale + 1) if kind.scale < 38 else engine_type(kind)
        rounded = a.cast(wide).round(kind.scale).cast(engine_type(kind))
        # From 2^53 on a float is a whole number, and needs no digit more, for which there might be no room.
        return rounded if kind.precision < 38 else qe.if_else(a.abs() < 2.0**53, rounded, a.cast(engine_type(kind)))
    if have.name == "int" or have.scale <= kind.scale:
        return a.cast(engine_type(kind))
    return insist(a.round(kind.scale).cast(engine_type(kind)), a == a.round(kind.scale), engine_type(kind))


FAR = 2**40
INT64_TYPE = Type("int", optional=True)


def at_least(x: qe.Expr, low: int, kind: Type) -> qe.Expr:
    """The larger one of the two, and missing if x is. The engine's `greatest` passes over what is missing."""
    larger = qe.greatest(x, low)
    return qe.if_else(x.is_null(), qe.lit_null(INT64), larger) if kind.optional else larger


def text(name: str, e: Call, args: list[qe.Expr]) -> qe.Expr:
    a = args[0]
    if name == "like":
        return a.like(args[1])
    if name in ("left", "right"):
        count = at_least(args[1], 0, e.args[1].type)
        # `right` of nothing must be empty, and the engine takes 0 characters from the end as such.
        return a.left(count) if name == "left" else a.right(count)
    if name == "substring":
        # The end cannot overflow: a place beyond every text is as good as any other.
        first, size = (qe.if_else(x > FAR, FAR, qe.if_else(x < -FAR, -FAR, x)) for x in args[1:])
        start = at_least(first, 1, e.args[1].type)
        # A size that is missing makes the result missing, though the engine would choose the second branch for it.
        count = qe.if_else(size.is_null(), qe.lit_null(INT64), qe.if_else(size > 0, first + size - start, 0))
        return a.substr(start, at_least(count, 0, INT64_TYPE))
    if name == "length":
        return a.length()
    if name in ("lower", "upper"):
        return a.lower() if name == "lower" else a.upper()
    if name == "trim":
        return a.trim(SPACE)
    if name == "concat":
        for other in args[1:]:
            a = a.concat(other)
        return a
    plain = [part.value if isinstance(part, Literal) else None for part in e.args[1:]]
    if name == "replace":
        if None in plain:
            raise Unsupported("replace(…) with a text that is not constant")
        return a.replace(*plain)
    if name in ("starts_with", "ends_with") and plain[0] is not None:
        return a.starts_with(plain[0]) if name == "starts_with" else a.ends_with(plain[0])
    if name == "contains":
        return a.contains(plain[0]) if plain[0] is not None else a.strpos(args[1]) > 0
    size = args[1].length()
    return (a.left(size) if name == "starts_with" else a.right(size)) == args[1]


# Times

def by_steps(x: qe.Expr, steps: list[tuple[object, qe.Expr | int]]) -> qe.Expr:
    """The value of the last step that begins at or before x. The first step is for everything before."""
    def tree(low: int, high: int) -> qe.Expr | int:
        if high - low == 1:
            return steps[low][1]
        middle = (low + high) // 2
        return qe.if_else(x < steps[middle][0], tree(low, middle), tree(middle, high))
    result = tree(0, len(steps))
    return result if isinstance(result, qe.Expr) else qe.lit(result)


def local(x: qe.Expr, name: str, reach: tuple[int, int]) -> qe.Expr:
    low, high = min(max(reach[0], EVER[0]), EVER[1]), max(min(reach[1], EVER[1]), EVER[0])
    shift = by_steps(x, zone(name).changes(low, max(low, high)))
    # The check stands outside of the steps, or it would be computed for each of them.
    return (require(x, (x >= EVER[0]) & (x <= EVER[1])) if reach[0] < EVER[0] or reach[1] > EVER[1] else x) + shift


def days_of(x: qe.Expr) -> qe.Expr:
    return x.date_diff_days(datetime.date(1970, 1, 1))


def to_date(nanoseconds: qe.Expr) -> qe.Expr:
    return nanoseconds.cast(STAMP).cast(DATE32)


def begin_of_day(x: qe.Expr, name: str, reach: tuple[int, int]) -> qe.Expr:
    """The first instant of a date, or its end if the zone has no such date."""
    return day_plus(x, lambda day: zone(name).begin(day), reach)


def day_plus(x: qe.Expr, instant, reach: tuple[int, int]) -> qe.Expr:
    """An instant that lies in each date at the same distance from midnight, but for a few dates."""
    least, most = FIRST // 86_400, LAST // 86_400 - 1
    sure = insist(x, (x >= date_of(least)) & (x <= date_of(most)), DATE32) if reach[0] < least or reach[1] > most else x
    first, last = min(max(reach[0], least), most), max(min(reach[1], most), least)
    steps: list[tuple[object, int]] = []
    for day in range(first, max(first, last) + 1):
        shift = instant(day) - day * DAY
        if not steps or steps[-1][1] != shift:
            steps.append((date_of(day), shift))
    return days_of(sure) * DAY + by_steps(x, steps)


def time(name: str, e: Call, args: list[qe.Expr], reach) -> qe.Expr:
    a, detail = args[0], e.detail
    if name == "add_period":
        months, days = detail
        moved = a.date_add_interval("month", months) if months else a.date_add_days(days)
        low, high = reach(e.args[0])
        if low + min(0, months * 31 + days) >= FIRST_DAY and high + max(0, months * 31 + days) <= LAST_DAY:
            return moved
        return insist(moved, (moved >= datetime.date.min) & (moved <= datetime.date.max), DATE32)
    if name == "floor_instant":
        low, rest = reach(e.args[0])[0], floor_mod(a, detail, reach(e.args[0])[0])
        return a - rest if low >= -2**63 + detail else require(a - rest, a >= rest + -2**63)
    if name == "floor_date":
        unit = {(0, 1): "day", (0, 7): "week", (1, 0): "month", (3, 0): "quarter", (12, 0): "year"}[detail]
        return a if unit == "day" else a.date_trunc(unit)
    if name == "date_in":
        return to_date(local(a, e.type.zone, reach(e.args[0])))
    if name == "time_of_day":
        return floor_mod(local(a, detail, reach(e.args[0])), DAY, reach(e.args[0])[0] - DAY)
    if name == "floor_zoned":
        period, zone_name = detail
        low, high = reach(e.args[0])
        date = to_date(local(a, zone_name, (low, high)))
        if period != (0, 1):
            date = time("floor_date", Call("floor_date", e.args, Type("date"), period), [date], reach)
        return begin_of_day(date, zone_name, (low // DAY - 367, high // DAY + 1))
    if name == "midnight":
        return begin_of_day(a, detail, reach(e.args[0]))
    if name == "instant_at":
        if not isinstance(e.args[1], Literal):
            raise Unsupported("instant(…) with a time of day that is not constant")
        clock = e.args[1].value
        return day_plus(a, lambda day: zone(detail).instant(day, clock), reach(e.args[0]))
    part = {"year": a.year, "quarter": a.quarter, "month": a.month, "day": a.day, "weekday": a.iso_day_of_week}[name]
    return part().cast(INT64)


def reach_of(e: Expr, column, rows=lambda e: None) -> tuple[int, int] | None:
    """The least and largest value that a number, an instant, a date or a duration can have; None if it cannot be said. `column`
    gives them for a column, and `rows` says how many rows an aggregate can have."""
    from .core import AtRow, Column, Shift
    if isinstance(e, Literal):
        return (math.floor(e.value), math.ceil(e.value)) if isinstance(e.value, (int, Decimal)) else None
    if isinstance(e, Column):
        most = 10 ** (e.type.precision - e.type.scale) if e.type.name == "decimal" else 0
        return column(e) or ((-most, most) if most else None)
    if isinstance(e, (Shift, AtRow, Pick)):
        return reach_of(e.value, column, rows)
    if isinstance(e, Aggregate):
        if e.function in ("min", "max", "first", "last", "arg_min", "arg_max"):
            return reach_of(e.args[0], column, rows)
        count = rows(e) if e.function in ("sum", "count", "rank", "place") else None
        found = (0, 1) if e.function != "sum" else reach_of(e.args[0], column, rows) if count is not None else None
        return None if count is None or found is None else (min(found[0] * count, 0), max(found[1] * count, 0))
    if not isinstance(e, Call):
        return None
    inside = [reach_of(arg, column, rows) for arg in e.args]
    name = e.name
    if name in ("least", "greatest", "otherwise", "if", "present_value", "strip_zone"):
        inside = inside[1:] if name == "if" else inside
        return None if None in inside else (min(low for low, _ in inside), max(high for _, high in inside))
    if None in inside:
        return None
    if name in ("add", "subtract"):
        (a, b), (c, d) = inside
        return (a + c, b + d) if name == "add" else (a - d, b - c)
    if name == "multiply":
        corners = [x * y for x in inside[0] for y in inside[1]]
        return min(corners), max(corners)
    low, high = inside[0]
    if name in ("negate", "abs"):
        return (-high, -low) if name == "negate" else (0, max(-low, high))
    if name == "convert":
        return low, high
    if name == "floor_instant":
        return low - e.detail, high
    if name == "date_in":
        return low // DAY - 2, high // DAY + 2
    if name == "add_period":
        months, days = e.detail
        return low + min(0, months * 31 + days), high + max(0, months * 31 + days)
    if name == "floor_date":
        return low - 367, high
    if name in ("midnight", "instant_at"):
        return (low - 2) * DAY, (high + 2) * DAY
    if name == "floor_zoned":
        return low - 368 * DAY, high
    return None


__all__ = ["EPOCH", "EVER", "FIRST_DAY", "LAST_DAY", "Unsupported", "can_fail", "compare", "either", "insist", "engine_type", "literal", "reach_of", "scalar"]
