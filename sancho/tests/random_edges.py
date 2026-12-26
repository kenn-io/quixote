"""Random programs and data at the edges: numbers that floats cannot hold, orders with missing values, dates from the first
year to the last, names that mean several things, grids, errors in branches that are not taken, and inputs that do not fit."""
from __future__ import annotations

import datetime as dt
import math
import random
from decimal import Decimal

import pyarrow as pa

from . import samples

INPUTS = """
let NY = "America/New_York"
let c = 2
let k = 3
let w = 1 min
let back = -1 min
let two = 1 + 1
function times(x) = x * c
function more(x) = x + k
function trail(x) = sum(last two rows of x)
input odd
  key id : int
  i : int
  j : int?
  f : float
  g : float?
  d : decimal(34, 4)?
  e : decimal(6, 2)
  day : date
  small : int
input steps
  order n : int?
  v : int
input calendar
  order at : date
  v : int
input trades
  series sym : text
  time ts : instant
  price : float
  size : int
  c : int
"""
TEMPLATES = """
table bars(T, wide, n = 2): each group of T by sym, start = floor(ts, wide)
  total = sum(size) * n
  c = first(price)
table shifted(T, value, by = c): each row of T
  let k = 100
  x1 = value + by
  x2 = times(value) + k
"""
WHOLE = [0, 1, -1, 2, 3, 2**53 - 1, 2**53, 2**53 + 1, -2**53 - 1, 10**17 + 1, 2**63 - 1, -2**63]
FLOATS = [0.0, 1.0, 2.5, -1.5, 1.005, 1.239, 2.675, float(2**53), float(2**63), -float(2**63), 1e17, 709.79, 1e300, math.inf, -math.inf, math.nan]
DECIMALS = ["0.0000", "1.2500", "-7.1234", "1234567890123456789012345678.5", "-123456789012345678901234567890.1234"]
DATES = [dt.date(1, 1, 1), dt.date(1950, 7, 1), dt.date(1999, 12, 31), dt.date(2024, 1, 31), dt.date(2026, 3, 8), dt.date(4800, 2, 29), dt.date(9999, 11, 30), dt.date(9999, 12, 31)]


def edge_data(pick: random.Random) -> dict[str, pa.Table]:
    def some(value, share=.2):
        return None if pick.random() < share else value

    count = pick.choice([1, 3, 8])
    near = [float(n) for n in WHOLE]  # Floats that are next to a whole number, or the same.
    odd = [dict(id=n, i=pick.choice(WHOLE), j=some(pick.choice(WHOLE)), f=pick.choice(pick.choice([FLOATS, near])), g=some(pick.choice(pick.choice([FLOATS, near]))), d=some(Decimal(pick.choice(DECIMALS))),
                e=Decimal(pick.randrange(-500, 500)) / 100, day=pick.choice(DATES), small=pick.randrange(-1, 4)) for n in range(count)]
    steps = [dict(n=some(pick.choice([*WHOLE, 1, 2]), .3), v=v) for v in range(pick.choice([0, 1, 4]))]
    calendar = [dict(at=pick.choice(DATES), v=v) for v in range(pick.choice([0, 1, 4]))]
    year = pick.choice([2026, 2026, 2026, 1950, 2230])
    start = samples.at(year, 3, 8, 1, 50, zone=samples.NEW_YORK)
    trades = [dict(sym=pick.choice("AB"), ts=start + pick.randrange(20) * 30 * samples.SECOND, price=pick.randrange(1, 9) / 2, size=pick.randrange(4), c=pick.randrange(9))
              for _ in range(pick.choice([1, 6, 15]))]
    return {
        "odd": samples.table(odd, id=pa.int64(), i=pa.int64(), j=pa.int64(), f=pa.float64(), g=pa.float64(), d=pa.decimal128(34, 4), e=pa.decimal128(6, 2), day=pa.date32(), small=pa.int64()),
        "steps": samples.table(steps, n=pa.int64(), v=pa.int64()), "calendar": samples.table(calendar, at=pa.date32(), v=pa.int64()),
        "trades": samples.table(trades, sym=pa.string(), ts=pa.timestamp("ns", "UTC"), price=pa.float64(), size=pa.int64(), c=pa.int64()),
    }


def spoiled(pick: random.Random, tables: dict[str, pa.Table]) -> dict[str, pa.Table]:
    """The same data with one column that does not fit the input: a missing value, a float for an int, or an instant without a zone."""
    name, column, kind = pick.choice([("odd", "i", None), ("odd", "small", pa.float64()), ("trades", "price", None), ("trades", "ts", pa.timestamp("ns")), ("trades", "size", pa.float64())])
    table = tables[name]
    at, values = table.column_names.index(column), table[column]
    if kind is None:
        values = pa.array([None, *values.to_pylist()[1:]], values.type)
    else:
        values = values.cast(kind)
    return {**tables, name: table.set_column(at, column, values)}


class EdgeWriter:
    """Writes one table, and sometimes one from it."""

    def __init__(self, pick: random.Random):
        self.pick = pick
        self.count = 0

    def one(self, *choices):
        return self.pick.choice(choices)

    def name(self) -> str:
        self.count += 1
        return f"x{self.count}"

    # Rows of `odd`

    def odd_value(self) -> str:
        op = self.one("==", "!=", "<", "<=", ">", ">=")
        return self.one(
            f"i {op} f", f"f {op} i", f"j {op} g", f"small {op} {self.one('1e0', '1.5e0')}", f"i {op} 9007199254740992e0", "i same as f", "j same as g",
            "i in (f, 3)", "f in (i, 1)", "j in (g, missing)", f"d {op} e", f"i {op} d",
            f"decimal(e, {self.one('5, 1', '8, 3', '6, 2')})", "decimal(d, 38, 2)", f"decimal(f, 30, {self.pick.randrange(4)}) if f from -1000 through 1000 else decimal(0, 30, 0)",
            "int(f)", "int(e)", "float(i)", "-d", "abs(d)", "abs(-d)", "mod(d, e)", "round(e, 1)", "exp(f)", "exp(g)", "sqrt(f)", "ln(f)",
            f"day + {self.one('1 month', '1 year', '2 days')}" if self.pick.random() < .5 else f"day - {self.one('1 month', '1 day')}", "floor(day, 1 month)", "year(day)",
            "times(small)", "more(small)", "times(c)", "more(times(small))", "small / 3", "i / 3" if self.pick.random() < .2 else "e / 3")

    def look(self) -> str:
        way = self.one("first", "last")
        line = self.one("steps as s", "steps as s where s.v > small", "steps as s from small", "steps as s through i", "steps as s before 2", "steps as s last up to 2 rows")
        dated = self.one("calendar as s", "calendar as s through day", "calendar as s from day", "calendar as s after day", "calendar as s where s.v > small")
        counted = self.one("steps as s where s.n == f", "odd as o where o.f == i", "odd as o where o.i == f and o.id >= id", "odd as o where o.j same as j", "calendar as s where s.at == day")
        return self.one("1 if single(steps as s where s.v >= small) is present else 0", "1 if small > 0 and single(steps as s where s.v >= 1) is present else 0", f"{way}({line}).v", f"{way}({dated}).v", f"{way}({line}).n", f"count({counted})", f"1 if exists({counted}) else 0",
                        f"single(steps as s where s.v == {self.one('small', '1')}).n", f"single(steps as s where s.v >= small).v if small > {self.one('1', '9')} else 0",
                        "int(f) if f from -9 through 9 and f == floor(f) else 0", "sum(steps.v)" if False else "small")

    def odd_table(self) -> str:
        lines = [f"table t: each row of odd{self.one('', '', ' where small > 0', ' where i <= f')}"]
        if self.pick.random() < .4:
            lines.append(f"  let {self.one('c', 'k')} = {self.one('7', 'small', 'small + 1')}")
        names = []
        for _ in range(self.pick.randrange(1, 5)):
            names.append(self.name())
            lines.append(f"  {names[-1]} = {self.one(self.odd_value, self.odd_value, self.look)()}")
        if self.pick.random() < .2:
            lines.insert(1 if len(lines) < 2 or "where" not in lines[1] else 2, f"  key {self.one('id', 'small', 'i')}")
        if self.pick.random() < .3:
            lines.append(f"  sort by {self.one('id down', 'small, id down', 'day down, id', names[0] + ' down, id')}")
        if self.pick.random() < .2:
            lines.append(f"  keep only {names[0]}")
        return "\n".join(lines)

    def pair_table(self) -> str:
        test = self.one("a.i == b.f", "a.small == b.small", "a.i < b.f and a.id < b.id", "a.day == b.day", "a.j same as b.j", "a.e == b.e and a.id != b.id", "a.g == b.i")
        only = self.one("", "", "\n  keep only x1")
        return f"table t: each pair of odd as a, odd as b where {test}\n  x1 = a.id\n  x2 = b.id\n  x3 = {self.one('a.i == b.f', 'a.small + b.small', 'times(a.small)', 'least(a.e, b.e)')}{only}"

    def made_table(self) -> str:
        """Tables with parameters, whose names mean other things where they are used."""
        size = self.one("w", "2 min", "1 min")
        made = self.one(f"bars(trades, {size})", f"bars(trades, {size}, n: {self.one('k', 'c', '3')})", "shifted(trades, size)", "shifted(trades, c)", "shifted(trades, c + k, k)", "shifted(odd, small, by: i)",
                        "shifted(trades, times(size), by: c)")
        columns = ["total", "c"] if made.startswith("bars") else ["x1", "x2"]
        lines = [f"table t: each row of {made}", f"  y1 = {self.one(*columns)}", f"  y2 = more({self.one(*columns)})"]
        if made.startswith("bars"):
            lines.append(f"  y3 = {self.one('prior(total)', 'rank(history of c)', 'sum(last two rows of total)', 'times(prior(c))')}")
        return TEMPLATES + "\n".join(lines) + self.one("", "\n  keep only y1, y2", "\n  sort by y1 down, y2")

    def union_table(self) -> str:
        lines = ["table s: each row of trades where size > 1", "  keep sym, ts, size", f"table t: each row of {self.one('s or s', 's or trades')}", f"  x1 = {self.one('size', 'times(size)', 'prior(size)', 'rank(history of size)')}"]
        return "\n".join(lines) + self.one("", "\n  keep only x1", "\n  sort by ts down")

    # Rows of `trades`

    def trade_value(self) -> str:
        way = self.one("history of", "last 3 rows of", "last up to 2 rows of", "last 2 min of", "last w of", "last two rows of", "last back of")
        down = self.one("", " down")
        return self.one(
            f"{self.one('rank', 'place')}({way} {self.one('price', 'size')}{down})", f"{self.one('rank', 'place')}(price{down} within {self.one('sym', 'ts', 'size')})",
            f"{self.one('sum', 'count', 'first', 'last', 'max')}({way} size)", f"prior({self.one('price', 'size')})", "next(size)" if False else "prior(price, 2)", "count(history of size)",
            f"decayed_mean(history of price, half_life: {self.one('2 min', 'w')})", "decayed_mean(history of price, span: 3)", "times(size)", "more(size)", "trail(size)", "trail(times(size))",
            "date(ts, NY)", "time_of_day(ts, NY)", "floor(ts, 1 day, NY)", f"last(trades of sym {self.one('before', 'through')} ts).size", "last(trades as o where o.c > size and o.ts < ts).size" if False else "size")

    def trades_table(self) -> str:
        lines, names = [f"table t: each row of trades{self.one('', '', ' where size > 0')}"], []
        if self.pick.random() < .3:
            lines.append(f"  let {self.one('k', 'two', 'w')} = {self.one('5', 'size')}")
        for _ in range(self.pick.randrange(1, 4)):
            names.append(self.name())
            lines.append(f"  {names[-1]} = {self.trade_value()}")
        if self.pick.random() < .5:
            lines.append(f"  sort by {self.one('ts down', 'sym down', 'sym down, ts down', 'ts down, sym', names[0] + ' down, ts down', 'size')}")
        if self.pick.random() < .2:
            lines.append(f"  first 2 rows for each {self.one('sym', 'sym, ts')}")
        if self.pick.random() < .4:
            lines.append(f"  keep only {self.one(names[0], ', '.join(names), 'ts, ' + names[0], 'sym, ' + names[0])}")
        return "\n".join(lines)

    def date_grid(self) -> str:
        """Points between dates up to the ends of the calendar. A length that is too large would make too many of them."""
        stop = self.one("before day + 3 days", "through day + 3 days", "through day", "before day", "through day + 1 month", "through 9999-12-31")
        return (f"table s: each row of odd where {'day > 9999-01-01' if '9999' in stop else self.one('small > 0', 'day > 9000-01-01', 'day < 1000-01-01')}\n  keep day, small\ntable t: each row of s, at from day {stop} every {self.one('1 day', '2 days', '1 week', '1 month', '1 year')}\n"
                f"  {self.name()} = {self.one('small', 'year(at)', 'at + 1 day' if self.pick.random() < .3 else 'at')}")

    def ordered_table(self) -> str:
        """A new order, made of values that stand above it. Most of the values that look at other rows are refused there."""
        value = self.one("size", "times(size)", "rank(size within sym)", "prior(size) otherwise 0", "sum(last two rows of size) otherwise 0", "sum(size within sym)", "count(history of size)")
        by = self.one("p", "p + 1", "-p", "times(p)", value)
        lines = ["hindsight table t: each row of trades", f"  {self.one('', 'let ')}p = {value}", f"  {self.one('order', 'order', 'key')} q = {by}"]
        lines += [f"  {self.name()} = {self.trade_value()}" for _ in range(self.pick.randrange(1, 3))]
        return "\n".join(lines)

    def grid_table(self) -> str:
        stop = self.one("before ts + 2 min", "through ts + 2 min", "through ts", "before ts - 1 min", "through ts + w")
        return (f"table t: each row of trades, at from ts {stop} every {self.one('30 s', 'w', '45 s', 'back')}\n  {self.name()} = {self.one('price', 'times(size)')}"
                f"{self.one('', chr(10) + '  sort by at down, sym')}")

    def group_table(self) -> str:
        lines = [f"table t: each group of trades by {self.one('sym', 'size', 'sym, start = floor(ts, 2 min)', 'start = floor(ts, 5 min)')}"]
        for _ in range(self.pick.randrange(1, 4)):
            value = self.one("decayed_mean(price, half_life: 1 min)", "decayed_mean(price, span: 3)", "last(price)", "first(size)", "arg_max(price, size)", "sum(times(size))", "std(price)", "count()")
            lines.append(f"  {self.name()} = {value}")
        if self.pick.random() < .3:
            lines.append(f"  sort by {self.one('x1 down', 'x1')}")
        if self.pick.random() < .2:
            lines.append("  keep only x1")
        return "\n".join(lines)

    def program(self) -> str:
        make = self.one(self.odd_table, self.odd_table, self.odd_table, self.trades_table, self.trades_table, self.grid_table, self.date_grid, self.ordered_table, self.group_table, self.pair_table, self.made_table, self.union_table)
        further = "" if make == self.made_table else self.one("", "", "\ntable u: each row of t\n  keep x1\n  p = 1", "\ntable u: one group of t\n  n = count()\n  a = count(x1)")
        return INPUTS + make() + further
