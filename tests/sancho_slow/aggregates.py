"""The aggregates of section 6.2, each a function of the sequence of the steps that take part.

A step is a walked row for which `where` is true and all arguments are there. Sums are exact and rounded once."""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from fractions import Fraction

from .values import ProgramFails, Type, compare, fits, same, stably_sorted, to_float


@dataclass
class Step:
    args: list
    place: int  # The place of its row in the whole line, before any is skipped.
    end: int | None = None  # The end of its time, for a half-life that is a duration.


@dataclass
class Options:
    down: bool = False
    distinct: bool = False
    weighted: bool = False  # The last argument is the weight.
    quantile: Fraction | None = None
    span: Fraction | None = None
    half_life_rows: Fraction | None = None
    half_life_time: int | None = None
    current: Step | None = None  # The step of the current row, for `rank` and `place`. None if it does not take part.
    length: int = 0  # How many rows the line has.
    last_end: int | None = None  # The latest `end` of these steps.
    kinds: list[Type] = field(default_factory=list)


def exact(x) -> Fraction:
    return Fraction(x)


def special(values: list) -> float | None:
    """What a sum with NaN or an infinity in it is, by IEEE 754. None if all values are finite."""
    odd = [x for x in values if isinstance(x, float) and not math.isfinite(x)]
    if not odd:
        return None
    return odd[0] if all(x == odd[0] for x in odd) else math.nan


def total(values: list, kind: Type):
    if kind.name == "float":
        odd = special(values)
        return odd if odd is not None else to_float(sum(map(exact, values), Fraction(0)))
    return fits(sum(values, Fraction(0) if kind.name == "decimal" else 0), kind)


def mean(values: list, weights: list | None) -> float | None:
    weights = weights if weights is not None else [1] * len(values)
    floats = [to_float(x) for x in values], [to_float(w) for w in weights]
    if special(values) is not None or special(weights) is not None:
        products = [x * w for x, w in zip(*floats)]
        above, below = total(products, Type("float")), total(weights, Type("float"))
        return None if below == 0 else above / below + 0.0 if not (math.isinf(above) and math.isinf(below)) else math.nan
    below = sum(map(exact, weights), Fraction(0))
    return None if below == 0 else to_float(sum((exact(x) * exact(w) for x, w in zip(values, weights)), Fraction(0)) / below)


def quantile(values: list, q: Fraction, kind: Type) -> float:
    """With the values sorted as v0 … v(n-1) and h = q (n - 1): v at h, or between its two neighbors in proportion."""
    line = stably_sorted(values, [(lambda x: x, False)])
    h = q * (len(line) - 1)
    low = h.__floor__()
    a, b = line[low], line[min(low + 1, len(line) - 1)]
    if h == low:
        return to_float(a)
    if special([a, b]) is not None:
        # A part of an infinity is that infinity, and between -∞ and ∞ there is no number.
        return total([to_float(a), to_float(b)], Type("float"))
    return to_float(exact(a) + (exact(b) - exact(a)) * (h - low))


def root(x: Fraction) -> float:
    """The square root, exact but for one rounding: found among the floats around the first guess."""
    if x == 0:
        return 0.0
    scale = 0
    while x < Fraction(1, 2**1000):
        x, scale = x * 2**200, scale - 100
    while x > 2**1000:
        x, scale = x / 2**200, scale + 100
    guess = math.sqrt(x)
    around = sorted({math.nextafter(guess, 0), guess, math.nextafter(guess, math.inf)})
    for low, high in zip(around, around[1:]):
        middle = (Fraction(low) + Fraction(high)) / 2
        if x < middle * middle:
            return math.ldexp(low, scale)
    return math.ldexp(around[-1], scale)


def deviation(values: list) -> float | None:
    n = len(values)
    if n < 2:
        return None
    if special(values) is not None:
        return math.nan
    line = list(map(exact, values))
    middle = sum(line, Fraction(0)) / n
    return root(sum(((x - middle) ** 2 for x in line), Fraction(0)) / (n - 1))


def correlation(xs: list, ys: list) -> float | None:
    if len(xs) < 2:
        return None
    if special(xs) is not None or special(ys) is not None:
        return math.nan
    if all(same(x, xs[0]) for x in xs) or all(same(y, ys[0]) for y in ys):
        return None
    n, xs, ys = len(xs), list(map(exact, xs)), list(map(exact, ys))
    a, b = sum(xs) / n, sum(ys) / n
    both = sum((x - a) * (y - b) for x, y in zip(xs, ys))
    square = both * both / (sum((x - a) ** 2 for x in xs) * sum((y - b) ** 2 for y in ys))
    return root(square) * (1 if both > 0 else -1) if both else 0.0


def decayed_mean(steps: list[Step], options: Options) -> float | None:
    """The weight of a step is (1 - 2 / (n + 1)) ^ age or ½ ^ (age / h). The age counts all rows after it, or the time to the latest step."""
    if not steps:
        return None
    values = [step.args[0] for step in steps]
    if options.span is not None:
        base = 1 - Fraction(2) / (options.span + 1)
        weights = [base ** (options.length - 1 - step.place) for step in steps]
    elif options.half_life_rows is not None:
        weights = [half(Fraction(options.length - 1 - step.place) / options.half_life_rows) for step in steps]
    else:
        weights = [half(Fraction(options.last_end - step.end, options.half_life_time)) for step in steps]
    if special(values) is not None:
        return total([x * to_float(w) for x, w in zip(map(to_float, values), weights) if w], Type("float"))
    return to_float(sum(exact(x) * w for x, w in zip(values, weights)) / sum(weights))


def half(age: Fraction) -> Fraction:
    """½ to a power, far more exact than a float."""
    whole = age.__floor__()
    rest = age - whole
    if not rest:
        return Fraction(1, 2**whole)
    # 2^-rest from its series, with 40 terms: the error is far below 2^-100.
    x, term, result = -rest * LN2, Fraction(1), Fraction(1)
    for i in range(1, 41):
        term = Fraction(round(term * x / i * 2**200), 2**200)
        result += term
    return result / 2**whole


LN2 = sum((Fraction(1, k * 2**k) for k in range(1, 220)), Fraction(0))


def before(a, b, down: bool) -> bool:
    return compare(a, b) * (-1 if down else 1) < 0


def aggregate(name: str, steps: list[Step], options: Options, result: Type):
    if options.distinct:
        once: list[Step] = []
        for step in steps:
            if not any(same(step.args[0], other.args[0]) for other in once):
                once.append(step)
        steps = once
    line = [step.args[0] for step in steps] if steps and steps[0].args else []
    if name == "count":
        return len(steps)
    if name == "any":
        return any(line)
    if name == "every":
        return all(line)
    if name == "sum":
        return total(line, result)
    if name in ("rank", "place"):
        mine = options.current
        if mine is None:
            return None
        return 1 + sum(before(s.args[0], mine.args[0], options.down) or name == "place" and s.place < mine.place and same(s.args[0], mine.args[0]) for s in steps)
    if not steps:
        return None
    if name == "mean" and result.name == "duration":  # A whole number of nanoseconds. A half goes to the even one.
        return round(Fraction(sum(line), len(line)))
    if name == "mean":
        return mean(line, [step.args[-1] for step in steps] if options.weighted else None)
    if name in ("median", "quantile"):
        return quantile(line, Fraction(1, 2) if name == "median" else options.quantile, options.kinds[0] if options.kinds else Type("float"))
    if name in ("min", "max"):
        best = line[0]
        for x in line[1:]:
            best = x if compare(x, best) * (1 if name == "max" else -1) > 0 else best
        return best
    if name in ("arg_min", "arg_max"):
        best = steps[0]
        for step in steps[1:]:
            best = step if compare(step.args[1], best.args[1]) * (1 if name == "arg_max" else -1) > 0 else best
        return best.args[0]
    if name in ("first", "last"):
        return line[0 if name == "first" else -1]
    if name == "std":
        return deviation(line)
    if name == "corr":
        return correlation(line, [step.args[1] for step in steps])
    if name == "decayed_mean":
        return decayed_mean(steps, options)
    raise ProgramFails(f"there is no aggregate {name}")
