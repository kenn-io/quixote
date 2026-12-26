"""The types of operators, functions and aggregates (sections 2.4, 5.4, 6.2 and appendix B).

Each function here takes checked arguments and gives a checked expression, or refuses.
"""
from __future__ import annotations

from .core import (BOOL, DATE, DURATION, FLOAT, INSTANT, INT, TEXT, TIME, Call, Expr, Literal, Parameter, Type)
from .syntax import Node, SanchoError


def fail(message: str, node, hint: str | None = None):
    raise SanchoError(message, node, hint)


def some_missing(args) -> bool:
    return any(arg.type.optional for arg in args)


# Comparison and common types

def comparable(left: Type, right: Type) -> bool:
    if left.is_number and right.is_number:
        return True
    if left.name != right.name or left.name in ("period", "missing"):
        return False
    return left.name != "date" or not (left.zone and right.zone and left.zone != right.zone)


def need_comparable(left: Type, right: Type, node: Node) -> None:
    if comparable(left, right):
        return
    hint = None
    if {left.name, right.name} == {"instant", "date"}:
        hint = "write date(…, ZONE) for the day of an instant"
    elif {left.name, right.name} == {"instant", "time_of_day"}:
        hint = "write time_of_day(…, ZONE)"
    elif left.name == right.name == "date":
        hint = "they are days of two time zones; date(d) is d without its zone"
    elif {left.name, right.name} in ({"instant", "text"}, {"date", "text"}):
        hint = "times stand without quotes: `2026-01-31` is a date and `2026-01-31T09:30Z` an instant"
    fail(f"{left.base} and {right.base} cannot be compared", node, hint)


def digits_before(kind: Type) -> int:
    return 19 if kind.name == "int" else kind.precision - kind.scale


def common_type(types: list[Type], node: Node, name: str | None = None) -> Type:
    """The one type that all of these get (section 5.4)."""
    optional = any(t.optional for t in types)
    some = [t for t in types if t.name != "missing"]
    if not some:
        fail("nothing here says of which type this is", node, "write a value, or give the column a type")
    first = some[0]
    if all(t.base == first.base for t in some):
        return first.may_miss(optional)
    if all(t.is_number for t in some):
        if any(t.name == "float" for t in some):
            return FLOAT.may_miss(optional)
        scale = max(t.scale for t in some)
        precision = scale + max(digits_before(t) for t in some)
        if precision > 38:
            fail(f"together these need {precision} digits, and a decimal has at most 38", node, "convert one of them, for example with float(…)")
        return Type("decimal", precision, scale, optional=optional)
    if all(t.name == "date" for t in some):
        zones = {t.zone for t in some if t.zone}
        if len(zones) > 1:
            fail(f"these are days of two time zones, {' and '.join(sorted(zones))}", node, "date(d) is d without its zone")
        return DATE.may_miss(optional)
    names = " and ".join(dict.fromkeys(str(t.base) for t in some))
    fail(f"{name + ': ' if name else ''}{names} have no common type", node)


def convert(value: Expr, wanted: Type, node: Node) -> Expr:
    """The value in another type, without loss. It keeps its own `?`."""
    kind = value.type
    if kind.name == "missing":
        return Literal(None, wanted.may_miss())
    if kind.base == wanted.base:
        return value
    result = wanted.may_miss(kind.optional)
    if kind.name == "date" and wanted.name == "date" and not wanted.zone:
        return Call("strip_zone", [value], result)
    widens = wanted.name == "float" and kind.is_number or wanted.name == "decimal" and kind.name in ("int", "decimal")
    if not widens:
        fail(f"this is {kind.base}, not {wanted.base}", node, "convert it with a function such as int(…), float(…) or decimal(…, p, s)" if kind.is_number and wanted.is_number else None)
    if wanted.name == "decimal" and kind.scale > wanted.scale:
        fail(f"{kind.base} has more digits after the point than {wanted.base}", node, f"round it first: `decimal(round(x, {wanted.scale}), {wanted.precision}, {wanted.scale})`")
    return Call("convert", [value], result)


def to_common(values: list[Expr], node: Node) -> list[Expr]:
    wanted = common_type([value.type for value in values], node)
    return [convert(value, wanted, node) for value in values]


def holds(wanted: Type, kind: Type) -> bool:
    """Whether a column type holds all values of another type."""
    if wanted.name == "decimal" and kind.name in ("int", "decimal"):
        return kind.scale <= wanted.scale and digits_before(kind) <= digits_before(wanted) or kind.name == "int"
    return wanted.name == kind.name and (wanted.name != "date" or wanted.zone is None or kind.zone is None)


# Operators

def nonzero(expr: Expr) -> bool:
    return isinstance(expr, Literal) and expr.value not in (None, 0)


NAMES = {"+": "add", "-": "subtract", "*": "multiply", "/": "divide", "^": "power"}


def arithmetic(op: str, left: Expr, right: Expr, node: Node) -> Expr:
    a, b, optional = left.type, right.type, some_missing([left, right])
    if "missing" in (a.name, b.name):
        fail("missing has no type of its own here", node)
    kind = arithmetic_type(op, a, b, node)
    if a.name == "date" and b.name == "period" and op in "+-":
        if not isinstance(right, Literal):
            fail("a period is written out here", node, "for example `date + 5 days`")
        months, days = right.value if op == "+" else (-right.value[0], -right.value[1])
        return Call("add_period", [left], a, (months, days))
    if kind is None:
        hints = {frozenset(("instant", "period")): "a day is not always 24 h: write 24 h, or go through date(…, ZONE)",
                 frozenset(("date", "int")): "write a period, for example `date + 3 days`",
                 frozenset(("date", "duration")): "a date takes a period, for example `date + 1 day`",
                 frozenset(("text",)): "write concat(…) to join texts"}
        fail(f"{a.base} {op} {b.base} has no meaning", node, hints.get(frozenset((a.name, b.name))))
    if op in "/^" and not (op == "/" and nonzero(right)):
        optional = True
    return Call(NAMES[op], [left, right], kind.may_miss(optional))


def arithmetic_type(op: str, a: Type, b: Type, node: Node) -> Type | None:
    if a.is_number and b.is_number:
        if op in "/^" or "float" in (a.name, b.name):
            return FLOAT
        if a.name == b.name == "int":
            return INT
        scale = a.scale + b.scale if op == "*" else max(a.scale, b.scale)
        if scale > 38:
            fail(f"this product has {scale} digits after the point, and a decimal has at most 38", node, "round one side first")
        return Type("decimal", 38, scale)
    pair = (a.name, b.name)
    if op == "+" and pair in (("instant", "duration"), ("duration", "instant")) or op == "-" and pair == ("instant", "duration"):
        return INSTANT
    if op == "-" and pair == ("instant", "instant") or op in "+-" and pair == ("duration", "duration"):
        return DURATION
    if op == "*" and pair in (("duration", "int"), ("int", "duration"), ("duration", "float"), ("float", "duration")):
        return DURATION
    if op == "/" and pair == ("duration", "duration"):
        return FLOAT
    if op in "+-" and pair == ("date", "period"):
        return a.base
    if op == "-" and pair == ("date", "date"):
        if a.zone != b.zone:
            fail("these are days of two time zones", node, "date(d) is d without its zone")
        return INT
    return None


# Functions

FUNCTIONS = {}
AGGREGATES = {}


def function(*names: str):
    def add(make):
        for name in names:
            FUNCTIONS[name] = make
        return make
    return add


def take(name: str, node: Node, args: list[Expr], *wanted: str) -> None:
    """Checks the number and the types of arguments: `number`, a type name, or `any`."""
    if len(args) != len(wanted):
        fail(f"{name} takes {len(wanted)} value{'s' if len(wanted) != 1 else ''}, not {len(args)}", node)
    for arg, want in zip(args, wanted):
        kind = arg.type
        if want == "any" or kind.name == want or want == "number" and kind.is_number or want == "exact" and kind.name in ("int", "decimal"):
            continue
        fail(f"{name} takes {'a number' if want in ('number', 'exact') else want} here, not {kind.base}", node)


def constant(expr: Expr, what: str, node: Node) -> object:
    if not isinstance(expr, Literal) or expr.value is None:
        fail(f"{what} is a constant, written out or named with a `let` in the first column", node)
    return expr.value


@function("abs")
def _(maker, name, node, args):
    if args and args[0].type.name == "duration":
        take(name, node, args, "duration")
    else:
        take(name, node, args, "number")
    return Call("abs", args, args[0].type)


@function("sign")
def _(maker, name, node, args):
    take(name, node, args, "number")
    return Call("sign", args, INT.may_miss(some_missing(args)))


@function("mod")
def _(maker, name, node, args):
    take(name, node, args, "number", "number")
    if "float" in (args[0].type.name, args[1].type.name):
        kind = FLOAT
    elif args[0].type.name == args[1].type.name == "int":
        kind = INT
    else:
        kind = Type("decimal", 38, max(args[0].type.scale, args[1].type.scale))
    return Call("mod", args, kind.may_miss(some_missing(args) or not nonzero(args[1])))


@function("floor")
def _(maker, name, node, args):
    if not args:
        take(name, node, args, "number")
    kind = args[0].type
    if kind.is_number:
        take(name, node, args, "number")
        return Call("floor", args, INT.may_miss(kind.optional))
    if kind.name == "instant" and len(args) == 3:
        take(name, node, args, "instant", "period", "text")
        period, zone = one_unit(args[1], node), maker.checker.zone(node.arguments[2])
        return Call("floor_zoned", args[:1], kind, (period, zone))
    if kind.name == "instant":
        if len(args) == 2 and args[1].type.name == "period":
            fail("the beginning of a day depends on the time zone", node, "write floor(ts, 1 day, ZONE), or floor(ts, 24 h) for whole days since 1970")
        take(name, node, args, "instant", "duration")
        size = constant(args[1], "the length", node)
        if size <= 0:
            fail("the length must be above 0", node)
        return Call("floor_instant", args[:1], kind, size)
    if kind.name == "date":
        take(name, node, args, "date", "period")
        return Call("floor_date", args[:1], kind, one_unit(args[1], node))
    fail(f"floor takes a number, an instant or a date, not {kind.base}", node)


def one_unit(expr: Expr, node: Node) -> tuple[int, int]:
    value = constant(expr, "the period", node)
    if value not in ((0, 1), (0, 7), (1, 0), (3, 0), (12, 0)):
        fail("only a day, a week, a month, a quarter or a year has a beginning", node, "for example floor(date, 1 month)")
    return value


@function("ceil")
def _(maker, name, node, args):
    take(name, node, args, "number")
    return Call("ceil", args, INT.may_miss(some_missing(args)))


@function("round")
def _(maker, name, node, args):
    if len(args) == 2:
        take(name, node, args, "number", "int")
        digits = constant(args[1], "the number of digits", node)
        if digits < 0:
            fail("the number of digits is not negative", node)
        return Call("round_to", args[:1], args[0].type, digits)
    take(name, node, args, "number")
    return Call("round", args, INT.may_miss(some_missing(args)))


@function("sqrt", "ln", "log10", "exp")
def _(maker, name, node, args):
    take(name, node, args, "number")
    return Call(name, args, FLOAT.may_miss(name != "exp" or some_missing(args)))


@function("least", "greatest")
def _(maker, name, node, args):
    if len(args) < 2:
        fail(f"{name} takes at least two values", node, f"`{'min' if name == 'least' else 'max'}` is for many rows")
    args = to_common(args, node)
    for arg in args:
        need_comparable(arg.type, arg.type, node)
    return Call(name, args, args[0].type.may_miss(all(arg.type.optional for arg in args)))


@function("float", "int")
def _(maker, name, node, args):
    kind = args[0].type if args else None
    take(name, node, args, "text" if kind and kind.name == "text" else "number")
    wanted = FLOAT if name == "float" else INT
    return Call("to_" + name, args, wanted.may_miss(kind.optional or kind.name == "text"))


@function("decimal")
def _(maker, name, node, args):
    kind = args[0].type if args else None
    take(name, node, args, "text" if kind and kind.name == "text" else "number", "int", "int")
    precision, scale = (constant(arg, "the number of digits", node) for arg in args[1:])
    if not 1 <= precision <= 38 or not 0 <= scale <= precision:
        fail("a decimal has 1 to 38 digits, and at most as many after the point", node)
    return Call("to_decimal", args[:1], Type("decimal", precision, scale, optional=kind.optional or kind.name == "text"))


@function("text")
def _(maker, name, node, args):
    take(name, node, args, "any")
    return Call("to_text", args, TEXT.may_miss(some_missing(args)))


@function("length")
def _(maker, name, node, args):
    take(name, node, args, "text")
    return Call("length", args, INT.may_miss(some_missing(args)))


@function("lower", "upper", "trim")
def _(maker, name, node, args):
    take(name, node, args, "text")
    return Call(name, args, args[0].type)


@function("left", "right")
def _(maker, name, node, args):
    take(name, node, args, "text", "int")
    return Call(name, args, TEXT.may_miss(some_missing(args)))


@function("substring")
def _(maker, name, node, args):
    take(name, node, args, "text", "int", "int")
    return Call(name, args, TEXT.may_miss(some_missing(args)))


@function("replace")
def _(maker, name, node, args):
    take(name, node, args, "text", "text", "text")
    return Call(name, args, TEXT.may_miss(some_missing(args)))


@function("concat")
def _(maker, name, node, args):
    take(name, node, args, *["text"] * max(1, len(args)))
    return Call(name, args, TEXT.may_miss(some_missing(args)))


@function("starts_with", "ends_with", "contains")
def _(maker, name, node, args):
    take(name, node, args, "text", "text")
    return Call(name, args, BOOL.may_miss(some_missing(args)))


@function("year", "quarter", "month", "day", "weekday")
def _(maker, name, node, args):
    if args and args[0].type.name == "instant":
        fail(f"the {name} of an instant depends on the time zone", node, f"write {name}(date(…, ZONE))")
    take(name, node, args, "date")
    return Call(name, args, INT.may_miss(some_missing(args)))


@function("date")
def _(maker, name, node, args):
    if len(args) == 1:
        if args[0].type.name == "instant":
            fail("the date of an instant depends on the time zone", node, 'write for example date(ts, "America/New_York")')
        take(name, node, args, "date")
        return Call("strip_zone", args, DATE.may_miss(some_missing(args)))
    take(name, node, args, "instant", "text")
    return Call("date_in", args[:1], Type("date", zone=maker.checker.zone(node.arguments[1]), optional=args[0].type.optional))


@function("time_of_day")
def _(maker, name, node, args):
    if len(args) == 1:
        fail("the time of day depends on the time zone", node, 'write for example time_of_day(ts, "America/New_York")')
    take(name, node, args, "instant", "text")
    return Call("time_of_day", args[:1], TIME.may_miss(some_missing(args[:1])), maker.checker.zone(node.arguments[1]))


def same_zone(kind: Type, zone: str, node: Node) -> None:
    if kind.zone and kind.zone != zone:
        fail(f"this is a day in {kind.zone}, not in {zone}", node, "date(d) is d without its zone")


@function("midnight")
def _(maker, name, node, args):
    take(name, node, args, "date", "text")
    zone = maker.checker.zone(node.arguments[1])
    same_zone(args[0].type, zone, node)
    return Call("midnight", args[:1], INSTANT.may_miss(some_missing(args[:1])), zone)


@function("instant")
def _(maker, name, node, args):
    take(name, node, args, "date", "time_of_day", "text")
    zone = maker.checker.zone(node.arguments[2])
    same_zone(args[0].type, zone, node)
    return Call("instant_at", args[:2], INSTANT.may_miss(some_missing(args[:2])), zone)


# Aggregates: the type of the result, the options as values, and when it can be missing:
# True for never, None for only when no value takes part, False for always.

AGGREGATES = {name: None for name in (
    "count", "sum", "mean", "median", "quantile", "min", "max", "arg_min", "arg_max", "first", "last", "std", "corr",
    "any", "every", "rank", "place", "decayed_mean", "single", "exists")}


def aggregate(maker, name: str, node: Node, args: list[Expr], options: dict[str, Expr]):
    allowed = {"mean": ["weight"], "decayed_mean": ["span", "half_life"]}.get(name, [])
    for option in options:
        if option not in allowed:
            hint = f"it has {' and '.join(allowed)}" if allowed else None
            fail(f"{name} has no option {option!r}", node, hint)
    if node.down and name not in ("rank", "place"):
        fail(f"`down` is for rank and place, not for {name}", node)
    if name == "count":
        if len(args) > 1:
            fail("count takes one value or none", node)
        return INT, {}, True
    if name in ("sum", "mean", "std", "median"):
        if name == "sum" and args and args[0].type.name == "duration":
            take(name, node, args, "duration")
            return DURATION, {}, True
        take(name, node, args, "number")
        if name == "sum":
            kind = args[0].type
            return Type("decimal", 38, kind.scale) if kind.name == "decimal" else kind.base, {}, True
        if name == "mean" and "weight" in options:
            weight = options["weight"]
            if not weight.type.is_number and weight.type.name != "duration":
                fail(f"a weight is a number or a duration, not {weight.type.base}", node)
            args.append(weight)
            return FLOAT, {"weighted": True}, False
        return FLOAT, {}, False if name == "std" else None
    if name == "quantile":
        take(name, node, args, "number", "number")
        share = float(constant(args.pop(), "the share", node))
        if not 0 <= share <= 1:
            fail("the share is from 0 to 1", node, "for example quantile(price, 0.95)")
        return FLOAT, {"share": share}, None
    if name in ("min", "max", "first", "last"):
        take(name, node, args, "any")
        need_value(args[0], node)
        return args[0].type.base, {}, None
    if name in ("arg_min", "arg_max"):
        take(name, node, args, "any", "any")
        need_value(args[0], node)
        need_value(args[1], node)
        return args[0].type.base, {}, None
    if name == "corr":
        take(name, node, args, "number", "number")
        return FLOAT, {}, False
    if name in ("any", "every"):
        take(name, node, args, "bool")
        return BOOL, {}, True
    if name in ("rank", "place"):
        take(name, node, args, "any")
        need_value(args[0], node)
        return INT, {}, True
    if name == "decayed_mean":
        take(name, node, args, "number")
        if len(options) != 1:
            fail("decayed_mean needs `span` or `half_life`", node, "for example decayed_mean(history of price, half_life: 5 min)")
        option, value = next(iter(options.items()))
        size = constant(value, option, node)
        if value.type.name not in ("int", "decimal", "float") and not (option == "half_life" and value.type.name == "duration"):
            fail(f"{option} is a number{' or a duration' if option == 'half_life' else ''}, not {value.type.base}", node)
        if size <= 0 or option == "span" and size < 1:
            fail(f"{option} must be above 0", node)
        by_time = value.type.name == "duration"
        return FLOAT, {option: size if by_time else float(size), "by_time": by_time}, None
    fail(f"{name} takes rows, not values", node)


def need_value(expr: Expr, node: Node) -> None:
    if expr.type.name in ("missing", "period"):
        fail(f"this is {expr.type.name}, which has no order", node)


ALL = {*FUNCTIONS, *AGGREGATES, "prior", "next"}
__all__ = ["ALL", "AGGREGATES", "FUNCTIONS", "Parameter", "aggregate", "arithmetic", "common_type", "comparable", "convert", "holds",
           "need_comparable", "to_common"]
