"""Functions of one row as Quixote expressions.

An instant, a duration and a time of day are Int64 nanoseconds inside a plan, and a date
is a Date32. The engine knows no time zones, so a zone becomes a list of offsets for the
range of times that the data have.

Nothing here fails. Where a function has no result, or its result does not fit, the value is
missing; `errors.py` says when that is an error. Numbers have a module of their own.
"""
from __future__ import annotations

import datetime
import math
from decimal import Decimal
from fractions import Fraction

import quixote as qe

from .core import Aggregate, Call, Expr, Literal, Pick, Type
from .numeric import FLOAT64, INT64, arithmetic, as_float, compare, conversion, modulo, rounded, without_sign
from .zones import DAY, FIRST, FIRST_DAY, LAST, LAST_DAY, SECOND, date_of, zone

UTF8, DATE32, BOOLEAN = qe.Type.utf8, qe.Type.date32, qe.Type.boolean
STAMP = qe.Type.timestamp("ns")
EVER = (FIRST * SECOND, LAST * SECOND - 1)  # The instants for which zones are defined.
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


def floor_mod(x: qe.Expr, size: int, low: int = -1) -> qe.Expr:
    """What is left over the whole multiples of a positive size. `low` is the least value that x can have."""
    rest = x % size
    return rest if low >= 0 else qe.if_else(rest < 0, rest + size, rest)


def insist(value: qe.Expr, good: qe.Expr, kind: qe.Type) -> qe.Expr:
    """The value, and an error for a row where the condition is false. Without an answer it counts as true."""
    one = qe.lit(1).int_divide(qe.if_else(qe.coalesce(good, True), 1, 0))
    return qe.if_else(one == 1, value, qe.lit_null(kind))


def surely(part: Call | Aggregate, reach) -> bool:
    """Whether a step has a result for every row, because the ranges of the data rule out all others; `reach` gives them."""
    name, kind = part.name if isinstance(part, Call) else "sum", part.type
    if name in ("date_in", "time_of_day", "floor_zoned"):
        before = reach(part.args[0])
        return before is not None and before[0] >= EVER[0] + 400 * DAY and before[1] <= EVER[1] - DAY
    if name in ("midnight", "instant_at"):
        before = reach(part.args[0])
        return before is not None and before[0] >= FIRST // 86_400 and before[1] < LAST // 86_400
    if name == "round_to":
        found = reach(part.args[0])  # Rounding adds less than one.
        return kind.name != "decimal" or part.detail >= kind.scale or found is not None and max(-found[0], found[1]) < 10 ** (kind.precision - kind.scale)
    if name in ("floor", "ceil", "round"):
        found = reach(part.args[0])
        return found is not None and max(-found[0], found[1]) < 2**62
    if name in ("to_decimal", "convert") and kind.name == "decimal":
        have, whole = part.args[0].type, kind.precision - kind.scale  # The digits before the point.
        if have.name == "int":
            found = reach(part.args[0])
            return whole >= 19 or found is not None and max(-found[0], found[1]) < 10**whole
        return have.name == "decimal" and have.scale <= kind.scale and have.precision - have.scale <= whole
    if name not in ("add", "subtract", "multiply", "negate", "abs", "add_period", "floor_instant", "sum"):
        return False
    found = reach(part)
    if found is None:
        return kind.name == "decimal" and name in ("negate", "abs")
    if kind.name == "decimal":
        return max(-found[0], found[1]) < 10 ** (kind.precision - kind.scale) or name in ("negate", "abs")
    least, most = (FIRST_DAY, LAST_DAY) if kind.name == "date" else (-2**63, 2**63 - 1)
    return least <= found[0] and found[1] <= most


def scalar(e: Call, args: list[qe.Expr], reach, fits=lambda: False) -> qe.Expr:
    """The expression of a call. `reach` gives the least and the largest value of an instant or a date, and `fits` says
    whether every result has room."""
    name, kinds = e.name, [arg.type for arg in e.args]
    a, b = args[0], args[1] if len(args) > 1 else None
    kind = e.type
    if name in ("and", "or"):
        for value in args[1:]:
            a = a & value if name == "and" else a | value
        return a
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
        return conversion("to_decimal", a, kinds[0], kind) if kind.name == "decimal" else a.cast(engine_type(kind))
    if name in ("least", "greatest"):
        return (qe.least if name == "least" else qe.greatest)(*args)
    if name in ("add", "subtract", "multiply"):
        if kinds[0].name == kinds[1].name == "date":
            return a.date_diff_days(b)
        return arithmetic(name, a, b, kinds, kind, kind.name != "float" and fits())
    if name == "divide":
        top, bottom = as_float(a, kinds[0]), as_float(b, kinds[1])
        sure = isinstance(e.args[1], Literal) and e.args[1].value
        return top / (bottom if sure else qe.null_if(bottom, 0.0))
    if name == "power":
        x, y = as_float(a, kinds[0]), as_float(b, kinds[1])
        none = (x == 0.0) & (y < 0.0) | (x < 0.0) & y.is_finite() & (y != y.floor())
        return if_present(~none, x.power(y), kind)
    if name in ("negate", "abs"):
        return without_sign(name, a, kind, kind.name != "float" and fits())
    if name == "sign":
        return a.sign().cast(INT64)
    if name == "mod":
        rest = modulo(a, b, kinds, kind)
        if rest is None:
            raise Unsupported("mod(…) of numbers that together have more than 38 digits")
        return rest
    if name in ("floor", "ceil", "round"):
        if kinds[0].name == "int":
            return a
        return {"floor": a.floor, "ceil": a.ceil, "round": a.round}[name]().try_cast(INT64)
    if name == "round_to":
        return rounded(a, e.detail, kinds[0], kind, fits())
    if name in ("sqrt", "ln", "log10", "exp"):
        x = as_float(a, kinds[0])
        if name == "exp":
            return x.exp()
        return if_present(x >= 0.0 if name == "sqrt" else x > 0.0, {"sqrt": x.sqrt, "ln": x.ln, "log10": x.log10}[name](), kind)
    if name == "to_text":
        if kinds[0].name in ("instant", "duration", "time_of_day"):
            raise Unsupported(f"text(…) of {kinds[0].base}")
        return a.cast(UTF8)
    if name.startswith("to_"):
        value = conversion(name, a, kinds[0], kind)
        if value is None:
            raise Unsupported("decimal(x, 38, n) of a float with n above 21")
        return value
    if kinds[0].name == "text":
        return text(name, e, args)
    return time(name, e, args, reach)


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
    return (qe.if_else((x >= EVER[0]) & (x <= EVER[1]), x, qe.lit_null(INT64)) if reach[0] < EVER[0] or reach[1] > EVER[1] else x) + shift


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
    sure = qe.if_else((x >= date_of(least)) & (x <= date_of(most)), x, qe.lit_null(DATE32)) if reach[0] < least or reach[1] > most else x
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
        return qe.if_else((moved >= datetime.date.min) & (moved <= datetime.date.max), moved, qe.lit_null(DATE32))
    if name == "floor_instant":
        low, rest = reach(e.args[0])[0], floor_mod(a, detail, reach(e.args[0])[0])
        return a - rest if low >= -2**63 + detail else qe.if_else(a >= rest + -2**63, a - rest, qe.lit_null(INT64))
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


def reach_of(e: Expr, column, rows=lambda e: None, size=lambda e: None) -> tuple[int, int] | None:
    """The least and largest value that a number, an instant, a date or a duration can have; None if it cannot be said. `column`
    gives them for a column, `rows` says how many rows an aggregate can have, and `size` asks the data how large a product gets."""
    found = reach_inside(e, column, rows, size)
    if e.type.name != "decimal":
        return found
    most = 10 ** (e.type.precision - e.type.scale)  # The type has no room for more.
    if found is not None and isinstance(e, Call) and e.name == "multiply" and max(-found[0], found[1]) >= most and (asked := size(e)) is not None:
        found = -asked, asked
    return (max(found[0], -most), min(found[1], most)) if found is not None else (-most, most)


def reach_inside(e: Expr, column, rows, size) -> tuple[int, int] | None:
    from .core import AtRow, Column, Shift
    if isinstance(e, Literal):
        return (math.floor(e.value), math.ceil(e.value)) if isinstance(e.value, (int, Decimal)) else None
    if isinstance(e, Column):
        return column(e)
    if isinstance(e, (Shift, AtRow, Pick)):
        return reach_of(e.value, column, rows, size)
    if isinstance(e, Aggregate):
        if e.function in ("min", "max", "first", "last", "arg_min", "arg_max"):
            return reach_of(e.args[0], column, rows, size)
        count = rows(e) if e.function in ("sum", "count", "rank", "place") else None
        found = (0, 1) if e.function != "sum" else reach_of(e.args[0], column, rows, size) if count is not None else None
        return None if count is None or found is None else (min(found[0] * count, 0), max(found[1] * count, 0))
    if not isinstance(e, Call):
        return None
    inside = [reach_of(arg, column, rows, size) for arg in e.args]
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
    if name in ("convert", "to_int", "to_float", "to_decimal", "floor", "ceil", "round", "round_to"):
        return low - 1, high + 1
    if name == "divide":
        by = Fraction(e.args[1].value or 0) if isinstance(e.args[1], Literal) else 0
        return (math.floor(low / by) - 1, math.ceil(high / by) + 1) if by > 0 else None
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


__all__ = ["EVER", "FIRST_DAY", "LAST_DAY", "Unsupported", "compare", "either", "insist", "engine_type", "literal", "reach_of", "scalar", "surely"]
