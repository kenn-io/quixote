"""When the evaluation of an expression is an error.

The values that the compiler computes never fail: where the evaluation is an error, they are missing. This module says of
an expression where that is so, as another expression of the language. It follows the evaluation step by step: a branch that
is not taken, a row that a line leaves out and a value that nobody asks for are no error. A table asks for this condition once,
for all its values together. So windows, joins and groups need no rules of their own for errors.
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

from .core import BOOL, INT, Aggregate, AtRow, Call, Expr, IsThere, Line, Literal, Own, Pick, Picked, Row, Rows, Shift, Type, walk
from .known import conjuncts

# The functions that have no result for some values, although all of them are present.
RISKY = {"add", "subtract", "multiply", "negate", "abs", "to_int", "to_decimal", "convert", "floor", "ceil", "round", "round_to", "add_period", "date_in", "time_of_day",
         "floor_instant", "floor_zoned", "midnight", "instant_at"}
YES, NO, NONE = Literal(True, BOOL), Literal(False, BOOL), Literal(0, INT)


def can_fail(e: Expr) -> bool:
    """Whether this one step of the evaluation can be an error by its form."""
    if isinstance(e, Call):
        never = e.name == "to_int" and e.args[0].type.name in ("text", "int") or e.name == "convert" and e.type.name != "decimal"
        return e.name in RISKY and e.type.name != "float" and not never
    if isinstance(e, (Pick, IsThere)):
        return e.picked.way == "single"
    return isinstance(e, Aggregate) and e.function == "sum" and e.type.name != "float"


def error(e: Expr, doubtful: Callable[[Expr], bool]) -> Expr | None:
    """The condition that the evaluation of an expression is an error, or None if it cannot be one. It is never missing.
    `doubtful` says of a step that can fail by its form whether it can with the data at hand."""
    if not any(can_fail(part) and doubtful(part) for part in walk(e)):
        return None
    inside = lambda part: error(part, doubtful)
    if isinstance(e, Call):
        return of_call(e, inside, can_fail(e) and doubtful(e))
    if isinstance(e, Shift):
        return sure(Shift(inside(e.value), e.count, BOOL.may_miss()), False)
    if isinstance(e, AtRow):
        return AtRow(e.row, inside(e.value), BOOL)
    if isinstance(e, (Pick, IsThere)):
        found, value = of_picked(e.picked, inside), inside(e.value) if isinstance(e, Pick) else None
        return either(found, sure(Pick(e.picked, value, BOOL.may_miss()), False) if value is not None else None)
    if not isinstance(e, Aggregate):
        return None
    # For each step first the condition, and the arguments only if it is true.
    steps = [*failing(e.condition, inside), both(e.condition, either(*map(inside, e.args)))]
    too_large = Aggregate("overflows", e.line, e.args, BOOL.may_miss(), e.condition, e.walks, e.distinct) if can_fail(e) and doubtful(e) else None
    return either(of_line(e.line, inside), *(some(e.line, step, e.walks) for step in steps if step is not None), sure(too_large, False) if too_large is not None else None)


def of_condition(condition: Expr, doubtful: Callable[[Expr], bool]) -> Expr | None:
    """The same for a condition of which only true counts."""
    return either(*(sure(wrong, False) for wrong in failing(condition, lambda part: error(part, doubtful))))


def failing(condition: Expr | None, inside) -> list[Expr]:
    """The ways in which a condition can be an error, where only true counts: the first operand of an `and` that is not true
    settles it. Each is again a condition of which only true counts."""
    found, before = [], None
    for part in conjuncts(condition) if condition is not None else []:
        if (wrong := inside(part)) is not None:
            found.append(both(before, wrong))
        before = both(before, part)
    return found


def of_call(e: Call, inside, itself: bool) -> Expr | None:
    if e.name in ("and", "or"):  # From left to right, until the result is settled.
        parts = []
        for i, arg in enumerate(e.args):
            found = inside(arg)
            if found is not None and i:
                before = Call(e.name, e.args[:i], Type("bool", optional=True)) if i > 1 else e.args[0]
                open_ = sure(before, True) if e.name == "and" else Call("not", [sure(before, False)], BOOL)
                found = both(open_, found)
            parts.append(found)
        return either(*parts)
    if e.name == "if":
        condition, one, other = map(inside, e.args)
        chosen = Call("if", [e.args[0], one or NO, other or NO], BOOL) if one is not None or other is not None else None
        return either(condition, chosen)
    if e.name == "otherwise":
        first, second = map(inside, e.args)
        return either(first, both(Call("is_missing", [e.args[0]], BOOL), second))
    return either(*map(inside, e.args), Call("fails", [e], BOOL) if itself else None)


def of_picked(picked: Picked, inside) -> Expr | None:
    line = all_there(picked.line)
    rows, rest = among(line, picked.condition)
    copies = Call(">", [counted(rows, rest), Literal(1, INT)], BOOL) if picked.way == "single" else None
    return either(of_line(picked.line, inside), *(some(*among(line, wrong)) for wrong in failing(picked.condition, inside)), copies)


def all_there(line: Line) -> Line:
    """The rows of a line, also if they are fewer than a window has. Only for a value is that not enough."""
    if isinstance(line, Own) and line.full:
        return replace(line, full=False)
    return replace(line, last=(line.last[0], False)) if isinstance(line, Rows) and line.last is not None else line


def of_line(line: Line, inside) -> Expr | None:
    """An error in what says which rows a line has."""
    if isinstance(line, Own):  # The names after `within` are asked of every row.
        wrong = either(*map(inside, line.within))
        return some(Own(Row("bound"), "within"), wrong, True) if wrong is not None else None
    if not isinstance(line, Rows):
        return None
    parts, before = [inside(value) for _, value in line.keys], None
    for _, limit in line.cut:  # A limit that is missing gives no rows, and then nobody asks for the next one.
        parts.append(both(before, inside(limit)))
        before = both(before, Call("not", [Call("is_missing", [limit], BOOL)], BOOL))
    every = replace(line, condition=None, last=None)
    return either(*parts, *(some(*among(every, wrong)) for wrong in failing(line.condition, inside)))


def among(line: Line, condition: Expr | None) -> tuple[Line, Expr | None]:
    """A line and a condition on its rows, as one line if that says the same."""
    if condition is None or not isinstance(line, Rows) or line.last is not None:
        return line, condition
    return replace(line, condition=both(line.condition, condition)), None


def some(line: Line, condition: Expr | None, walks: bool = False) -> Expr:
    """Whether a condition is true for a row of a line."""
    return Call(">", [counted(line, condition, walks), NONE], BOOL)


def counted(line: Line, condition: Expr | None, walks: bool = False) -> Expr:
    return Call("otherwise", [Aggregate("count", line, [], INT.may_miss(), condition, walks), NONE], INT)  # Missing if a window is not full.


def either(*parts: Expr | None) -> Expr | None:
    parts = [part for part in parts if part is not None]
    return None if not parts else parts[0] if len(parts) == 1 else Call("or", parts, BOOL)


def both(one: Expr | None, other: Expr | None) -> Expr | None:
    return None if other is None else other if one is None else Call("and", [one, other], Type("bool", optional=one.type.optional or other.type.optional))


def sure(e: Expr, answer: bool) -> Expr:
    """The condition, with this answer where it is missing."""
    return Call("otherwise", [e, YES if answer else NO], BOOL)


def describe(step: Expr) -> str:
    """What is wrong if this step is an error."""
    if isinstance(step, (Pick, IsThere)):
        return f"`single` found two rows of {step.picked.line.table.name}"
    if isinstance(step, Aggregate):
        return f"a sum does not fit {step.type.base}"
    if step.name == "to_int":
        return "int(…) of a number that is not whole, or that does not fit"
    if step.name in ("to_decimal", "convert"):
        return f"decimal(…) would lose digits, or {step.type.base} has no room for them"
    if step.name in ("date_in", "time_of_day", "floor_zoned", "midnight", "instant_at"):
        return "time zones are defined for the years 1970 to 2199"
    return "a date is not between the years 1 and 9999" if step.type.name == "date" else f"a result does not fit {step.type.base}"
