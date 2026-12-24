"""Random programs and data. Whatever the checker accepts must give the same rows from both backends."""
from __future__ import annotations

import random

import pyarrow as pa

from . import samples

MINUTE = 60 * samples.SECOND
INPUTS = """
let NY = "America/New_York"
input trades
  series sym : text
  time ts : instant
  price : float
  size : int
  venue : text?
  fee : decimal(6, 2)?
  define net = price * size
  measure volume = sum(size)
  measure vwap = sum(net) / volume
input quotes
  series sym : text?
  time ts : instant
  bid : float?
  lot : int
input ref
  key sym : text
  sector : text?
  weight : int?
input days
  series sym : text
  time day : date in NY
  close : float
"""


def data(pick: random.Random) -> dict[str, pa.Table]:
    """Few times and names, so that ties, gaps and missing values are common."""
    syms = ["A", "B", "C"]
    start = samples.at(2026, 10, 30, 23, 50, zone=samples.NEW_YORK)

    def some(value, share=.2):
        return None if pick.random() < share else value

    def time():
        return start + pick.randrange(40) * MINUTE // 2 + pick.choice([0, 0, 0, 86400 * samples.SECOND * 2])

    trades = [dict(sym=pick.choice(syms), ts=time(), price=pick.randrange(1, 9) / 2, size=pick.randrange(4), venue=some(pick.choice("xy")),
                   fee=some(pick.randrange(300))) for _ in range(pick.choice([0, 3, 25, 40]))]
    quotes = [dict(sym=some(pick.choice(syms), .1), ts=time(), bid=some(pick.randrange(1, 9) / 4), lot=pick.randrange(5)) for _ in range(pick.choice([0, 5, 40]))]
    ref = [dict(sym=sym, sector=some(pick.choice(["s", "t"])), weight=some(pick.randrange(3))) for sym in pick.sample([*syms, "D"], pick.randrange(5))]
    days = [dict(sym=pick.choice(syms), day=20754 + pick.randrange(8), close=pick.randrange(1, 9) / 2) for _ in range(pick.choice([0, 6, 15]))]
    stamp = pa.timestamp("ns", "UTC")
    made = samples.table(trades, sym=pa.string(), ts=stamp, price=pa.float64(), size=pa.int64(), venue=pa.string(), fee=pa.int64())
    fee = pa.array([None if v is None else v / 100 for v in made["fee"].to_pylist()], pa.float64()).cast(pa.decimal128(6, 2))
    return {
        "trades": made.set_column(5, "fee", fee), "quotes": samples.table(quotes, sym=pa.string(), ts=stamp, bid=pa.float64(), lot=pa.int64()),
        "ref": samples.table(ref, sym=pa.string(), sector=pa.string(), weight=pa.int64()),
        "days": samples.table(days, sym=pa.string(), day=pa.date32(), close=pa.float64()),
    }


class Writer:
    """Writes one table over trades, with the parts of the language in random places."""

    def __init__(self, pick: random.Random):
        self.pick = pick
        self.lines: list[str] = []
        self.numbers = ["price", "size", "net"]  # Names of numbers that can be used here.
        self.count = 0

    def name(self, prefix: str = "c") -> str:
        self.count += 1
        return f"{prefix}{self.count}"

    def one(self, *choices):
        return self.pick.choice(choices)

    def number(self, depth: int = 0) -> str:
        pick = self.pick
        if depth > 1 or pick.random() < .35:
            return self.one(*self.numbers, str(pick.randrange(4)), "0.5", "(fee otherwise 0)")
        a, b = self.number(depth + 1), self.number(depth + 1)
        return self.one(f"({a} + {b})", f"({a} - {b})", f"({a} * {b})", f"(({a}) / ({b}))", f"least({a}, {b})", f"greatest({a}, {b})", f"abs({a} - {b})",
                        f"({a} if {self.condition(depth + 1)} otherwise false else {b})", f"mod({a}, {b})", f"-({a})")

    def condition(self, depth: int = 0) -> str:
        pick = self.pick
        if depth > 1 or pick.random() < .7:
            return self.one("(price > 2)", "(size >= 1)", '(venue == "x")', "(venue is present)", "(fee < 1.5)", '(sym in ("A", "C"))', '(venue in ("x", missing))',
                            '(sym != "B")', "(price from 1 before 3)", "(weekday(date(ts, NY)) < 6)", "(time_of_day(ts, NY) >= 23:55)")
        return self.one(f"({self.condition(depth + 1)} and {self.condition(depth + 1)})", f"({self.condition(depth + 1)} or {self.condition(depth + 1)})",
                        f"(not {self.condition(depth + 1)})")

    def where(self) -> str:
        return f" where {self.condition()}" if self.pick.random() < .35 else ""

    def aggregate(self, value, condition: str, windowed: bool) -> str:
        """An aggregate; `value` writes an argument."""
        f = self.one("count", "sum", "mean", "min", "max", "std", "first", "last", "any", "every", "median", "arg_max", "arg_min", "corr", "mean2", "distinct", "quantile", "decay")
        if f in ("any", "every"):
            return f"{f}({value()} > 1{condition})"
        if f in ("arg_max", "arg_min", "corr"):
            return f"{f}({value()}, {value(False)}{condition})"
        if f == "mean2":
            return f"mean({value()}, weight: {value(False)}{condition})"
        if f == "distinct":
            return f"{self.one('count', 'sum', 'max')}(distinct {value()}{condition})"
        if f == "quantile":
            return f"quantile({value()}, 0.3{condition})"
        if f == "decay":
            return f"decayed_mean({value()}, span: 3{condition})"
        return f"{f}({value()}{condition})"

    def own(self) -> str:
        """A window over this table."""
        pick = self.pick
        way = self.one("last 3 rows of ", "last up to 4 rows of ", "last 2 min of ", "history of ", "last 1 rows of ")
        inner = lambda first=True: (way if first else "") + self.number(1)
        kind = pick.random()
        if kind < .15:
            return f"prior({self.number(1)}{self.one('', ', 2')})"
        if kind < .3:
            return f"{self.one('rank', 'place')}({self.number(1)}{self.one('', ' down')} within {self.one('ts', '(ts, venue)')})"
        if kind < .45:
            plain = lambda first=True: self.number(1)
            return self.aggregate(plain, f" within {self.one('ts', '(sym, ts)')}{self.where()}", False)
        return self.aggregate(inner, self.where(), True)

    def rows(self) -> tuple[str, list[str]]:
        """Many rows of another table, and the names of its numbers."""
        cut = self.one("through ts", "before ts", "from ts - 2 min through ts", "from ts - 3 min before ts", "after ts - 1 min through ts", "at ts", "from ts - 5 min before ts - 1 min")
        last = self.one("", "", "", " last 2 rows", " last up to 3 rows")
        kind = self.pick.random()
        if kind < .6:
            return f"quotes of sym {cut}{last}", ["bid", "lot"]
        if kind < .8:
            condition = self.one("q.lot > 1", "q.sym == sym", "q.sym same as venue", "q.lot == size", "q.lot < price and q.sym == sym", "q.bid is present or q.lot == size")
            return f"quotes as q {cut} where {condition}{last}", ["bid", "lot"]
        return f"trades of sym {cut}{last}", ["price", "size", "net"]

    def foreign(self) -> str:
        rows, names = self.rows()
        run = self.name("r")
        self.lines.append(f"  let {run} = {rows}")
        mixed = self.pick.random() < .25

        def value(first=True):
            text = f"{run}.{self.pick.choice(names)}"
            return f"({text} - {self.pick.choice(self.numbers)})" if mixed and self.pick.random() < .5 else text
        kind = self.pick.random()
        if kind < .3:
            return f"{self.one('first', 'last')}({run}).{self.pick.choice(names)}"
        if kind < .4:
            return f"1 if exists({run}) else 0"
        if kind < .5:
            return f"count({run})"
        if "net" in names and kind < .6:
            return f"{run}.vwap"
        condition = f" where {run}.{names[1]} > {self.one('1', 'size', '0')}" if self.pick.random() < .3 else ""
        return self.aggregate(value, condition, False)

    def lookup(self) -> str:
        return self.one("ref[sym].weight", "(ref[venue].weight otherwise 7)", "(1 if ref[sym] is present else 0)", "sum(ref as f where f.sector == venue)".replace("ref as f where f.sector == venue", "size within ts"),
                        "count(ref as f where f.weight >= size)", 'count(ref as f where f.sector same as ref[sym].sector)',
                        "last(days of sym before date(ts, NY)).close", "last(days of sym from date(ts, NY) - 3 days before date(ts, NY)).close",
                        "count(days of sym before date(ts, NY) last up to 2 rows)")

    def rows_table(self) -> str:
        """`each row of trades` with windows, lookups and neighbors."""
        pick = self.pick
        head = self.one("table t: each row of trades", "table t: each row of trades", "table t: each row of trades where size > 0")
        if pick.random() < .3:
            head += f"\n  where {self.condition()}"
        if pick.random() < .15:
            head += f"\n  where {self.one('', 'not ')}exists({self.one('quotes as q where q.sym == sym and q.lot > size', 'ref as f where f.sym == sym', 'ref as f where f.weight == size')})"
        columns = []
        for _ in range(pick.randrange(1, 5)):
            text = self.one(self.own, self.own, self.foreign, self.foreign, self.lookup, self.number)()
            name = self.name()
            self.lines.append(f"  {name} = {text}")
            columns.append(name)
            if pick.random() < .5:
                self.numbers = [*self.numbers, f"({name} otherwise 1)"] if False else self.numbers
        if pick.random() < .25:
            self.lines.append(f"  having {self.one('size > 1', columns[-1] + ' is present', 'price < 3')}")
        if pick.random() < .2:
            self.lines.append(f"  sort by {columns[0]}{self.one('', ' down')}, price")
        if pick.random() < .2:
            self.lines.append(f"  first {pick.randrange(1, 4)} rows for each {self.one('ts', 'ts, sym')}")
        return "\n".join([head, *self.lines])

    def group_table(self) -> str:
        pick = self.pick
        keys = self.one("sym, start = floor(ts, 2 min)", "sym", "venue", "start = floor(ts, 5 min)", "sym, day = date(ts, NY)", "sym, start = floor(ts, 1 day, NY)", "sym, venue, time ts",
                        "size, venue", "sym split when ts - prior(ts) > 2 min")
        head = f"table t: each group of trades by {keys}" if pick.random() < .9 else "table t: one group of trades"
        if "split" in keys and "each" in head:
            head = "hindsight " + head
        if pick.random() < .3:
            head += f"\n  where {self.condition()}"
        value = lambda first=True: self.number(1)
        columns = []
        for _ in range(pick.randrange(1, 4)):
            name = self.name()
            text = self.one("vwap", "volume", "volume(where price > 2)", "count()", "sum(size) / count()", f"count(where {self.condition()})", "sum(ref[sym].weight)") if pick.random() < .3 else self.aggregate(value, self.where(), False)
            if pick.random() < .1:
                text = f"sum(price - mean(price){self.where()})"
            self.lines.append(f"  {name} = {text}")
            columns.append(name)
        if "each" in head and "start" in keys and pick.random() < .5:
            self.lines.append(f"  {self.name()} = {self.one('prior(' + columns[0] + ')', 'sum(last 2 rows of ' + self.one('count()', 'sum(size)') + ')', 'count(history of start)')}")
        if pick.random() < .2:
            self.lines.append(f"  having {columns[0]} is present")
        return "\n".join([head, *self.lines])

    def further_table(self) -> str:
        """A table made from t."""
        return self.one("", "", "\ntable u: each row of t\n  keep all\n  p = 1", "\ntable u: one group of t\n  n = count()")

    def program(self) -> str:
        return INPUTS + self.one(self.rows_table, self.rows_table, self.group_table)() + self.further_table()
