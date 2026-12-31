"""Medians, quantiles, deviations and correlations for the random programs, in a form that has only one right answer.

The engine rounds on its way, so the last digits of these can differ from those of the interpreter, which is exact. They are rounded away here. What has to be
exact is asked by itself: that a number which never changes has a deviation of 0, and a correlation of nothing. 0.1 a thousand times adds up to a hair beside 100, and
what has left a window could leave something behind."""
from __future__ import annotations

import math

from . import later_data


def statistic(random, kind, small, exact, value, condition):
    """What stands before the arguments, the arguments, what follows them, and the type. That is None where only a value that is missing, or no rows, make it so.
    `small` are columns with few digits, `exact` those of which a sum is exact, `value` any number, and `condition` is true for some of the rows."""
    pick = random.choice
    # Mostly the same in a few rows that follow each other, and never the same number twice.
    step = f"({pick(['0.1', '0.7', '1e-7', '3'])} if {condition} else {pick(['5.5', '-2', '1e9', *small])})"
    if kind == "bool":
        both = [step, pick([*exact, "0.3"])]
        random.shuffle(both)
        return pick([("(std(", step, ") == 0)", "bool?"), ("(corr(", ", ".join(both), ") is missing)", "bool")])
    forms = [("median(", value, ")", None), ("quantile(", f"{value}, {pick(['0', '0.5', '1'])}", ")", None)]
    # The interpreter gives no answer that has a 0, because of -0.0. So nothing here should be 0 often.
    if small:
        forms += [("(round(std(", pick(small), "), 6) + 1)", "float?"), ("round(quantile(", f"{pick(small)}, {pick(['0.25', '0.75', '0.9'])}", "), 6)", None)]
    if exact:
        forms += [("(round(corr(", f"{pick(exact)}, {pick(exact)}", "), 6) + 2)", "float?")] * 2
    return pick(forms)


# No two of them are so near that the square of their difference is no float, and some have squares that are none.
NUMBERS = [0.1, 0.1, 0.1, 0.1 + 0.2, 1 / 3, 0.7, -123456.789, 2.0**53, 1e300, 1e-300, math.inf, math.nan]
STAYS = [1, 1, 2, 5, 12, 40, 100]  # For so many rows a value stays the same.
LENGTHS = ["200 ms", "1 s", "3 s", "1 min"]


class Steady:
    """A table whose values mostly stay the same for a while, and what random_programs.py needs to change the later rows."""
    def __init__(self, random, name: str, numbers: dict[str, str], count: int):
        self.random, self.name, self.series, self.time = random, name, ["sym"], "ts"
        self.numbers = numbers
        self.create = f"TABLE {name} (sym VARCHAR, ts TIMESTAMPTZ, {', '.join(f'{column} {kind}' for column, kind in numbers.items())})"
        self.since, self.known_at = later_data.ticks(later_data.START.isoformat()), later_data.ticks
        rows = []
        for sym in "AB":
            times = sorted(self.new_value("ts") for _ in range(count))
            rows += zip([sym] * count, times, *([value for value, _ in zip(self.steady(column), times)] for column in numbers), strict=True)
        random.shuffle(rows)
        self.values = dict(zip(("sym", "ts", *numbers), map(list, zip(*rows, strict=True)), strict=True))

    def steady(self, column: str):
        while True:
            yield from [self.new_value(column)] * self.random.choice(STAYS)

    def new_value(self, column: str):
        if column == "sym":
            return self.random.choice("AB")
        if column == "ts":
            return later_data.written(self.since + self.random.randrange(12000) * 10**6)
        kind = self.numbers[column]
        value = self.random.choice([7, -2, 2**60] if kind == "BIGINT" else [0.1, 12.35, -999.99] if kind.startswith("DECIMAL") else NUMBERS)
        return None if self.random.random() < 0.1 else value

    def later_time(self, moment: int) -> str:
        return later_data.later_time(self.random, moment)


def steady_programs(random, count: int) -> tuple[list[Steady], list[str]]:
    """Where numbers do not change, a deviation is 0 and a correlation missing, whatever stood there before or stands beside. Else neither of the two."""
    readings = Steady(random, "readings", {"x": "DOUBLE", "y": "DOUBLE", "size": "BIGINT", "cost": "DECIMAL(9, 2)"}, random.choice([20, 150]))
    asks = Steady(random, "asks", {"n": "BIGINT"}, 12)
    pick = random.choice
    head = "input readings\n  series sym : text\n  time ts : instant\n  x : float?\n  y : float?\n  size : int?\n  cost : decimal(9, 2)?\n\ninput asks\n  series sym : text\n  time ts : instant\n  n : int?\n"
    columns = ["x", "y", "size", "cost"]

    def number(row: str = "") -> str:
        column = row + pick(columns)
        return pick([column] * 5 + [f"{column} * 3", f"-{column}", f"({column} if {row}{pick(columns)} is present else {column})"])

    def asked(row: str = "", window: str = "", behind: str = "") -> str:
        behind += pick(["", "", "", f" where {row}{pick(columns)} is present", f" where {row}size > 0"])
        return pick([f"std({window}{number(row)}{behind}) == 0", f"corr({window}{number(row)}, {number(row)}{behind}) is missing"])

    def a_program() -> str:
        windows = [f"last {pick([2, 3, 20])} rows of ", f"last up to {pick([2, 5, 50])} rows of ", f"last {pick(LENGTHS)} of ", "history of "]
        kind = pick(["rows", "rows", "groups", "around", "around", "all"])
        if kind == "rows":
            lines = [f"c{i} = {asked(window=pick(windows))}" if pick([True, True, False]) else f"c{i} = {asked(behind=' within ts')}" for i in range(3)]
            return "\n  ".join(["table result: each row of readings", *lines, f"hindsight later = {pick([asked(window='next 20 rows of '), asked(window='next 2 s of '), asked(behind=' within sym')])}"])
        if kind == "groups":
            return "\n  ".join([f"table result: {pick(['each group of readings by sym', 'one group of readings', f'each group of readings by sym, start = floor(ts, {pick(LENGTHS)})'])}", *(f"c{i} = {asked()}" for i in range(3))])
        cut = f" from ts - {pick(LENGTHS)} through ts" if kind == "around" else ""
        rows = pick([f"readings of sym{cut}", f"readings as r{cut} where r.sym {pick(['==', '!='])} sym", f"readings as r{cut}"])
        return "\n  ".join([f"{'' if cut else 'hindsight '}table result: each row of asks", f"let near = {rows}", *(f"c{i} = {asked('near.')}" for i in range(3))])

    return [readings, asks], [f"{head}\n{a_program()}" for _ in range(count)]
