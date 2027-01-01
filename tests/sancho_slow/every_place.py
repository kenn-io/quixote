"""Programs with everything that a value can read in every place where a value can stand, also with one place inside of another.

A place is written down once, with a hole for the value. What stands in the hole is another place, or at the end something that is read: a column of this row,
of a row of another table, of many rows, of the row that a condition is about. All pairs of places with all that can be read are few enough to try each:

    uv run --no-sync python tests/sancho_slow/every_place.py build/dev/sqltest build/every-place

That says at which programs the process ends or the engine reports a fault of its own. `random_programs.py` writes some of them, with up to four places inside
of one another, into its files `places_*.test`."""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import itertools
from pathlib import Path
import sys

if __name__ == "__main__":
    sys.path[:0] = [str(Path(__file__).resolve().parent), str(Path(__file__).resolve().parents[1])]
from sancho_slow import later_data  # noqa: E402

COLUMN = {"text": "sym", "instant": "ts", "int": "size", "bool": "flag"}
KINDS = list(COLUMN)
COLUMNS = "sym : text\n  ts : instant\n  size : int\n  flag : bool"
INPUTS = "\n\n".join([f"input trades\n  {COLUMNS}\n  key id : int\n  series sym\n  time ts", f"input quotes\n  {COLUMNS}\n  key id : int\n  series sym\n  time ts", f"input raw\n  {COLUMNS}",
                      "table keyed: each group of raw by sym\n  ts = max(ts)\n  size = max(size)\n  flag = max(flag)",
                      "table lined: each group of raw by sym, ts\n  size = max(size)\n  flag = max(flag)",
                      "table one: one group of raw\n  sym = max(sym)\n  ts = max(ts)\n  size = max(size)\n  flag = max(flag)"])


@dataclass(frozen=True)
class Context:
    """A table for the value. `sym` and `ts` are its own values of these columns, and `own` is how it says any other one."""
    header: str
    look: str  # A table with a series and an order that it can look into.
    sym: str = "sym"
    ts: str = "ts"
    own: str = "{}"


CONTEXTS = [Context("each row of trades", "quotes"), Context("each row of trades", "lined"), Context("each row of lined", "lined"), Context("each row of raw", "lined"),
            Context("each group of trades by sym, ts", "quotes", own="first({})"), Context("each group of trades by sym, start = floor(ts, 2 s)", "lined", ts="start", own="first({})"),
            Context("each group of lined by sym", "lined", ts="max(ts)", own="first({})"), Context("each group of trades by sym", "quotes", ts="max(ts)", own="first({})"),
            Context("one group of raw", "lined", "max(sym)", "max(ts)", "first({})")]


@dataclass(frozen=True)
class Place:
    """`hole` is the type of the value in it, or nothing if it is that of the result. `{h}` is the hole, `{c}` a column with the type of the result, `{own}` such a
    value of this table, `{Q}` the other table, `{s}` and `{t}` the symbol and the time of this row, and `{n}` a number for new names."""
    text: str
    hole: str | None = None
    result: str | None = None  # If it has only this type.
    above: str = ""  # A line that it needs.


ROW, MANY = "let r{n} = ", "let m{n} = "
PLACES = [
    # One row of another table: its series, its bounds, its key.
    Place("last({Q} of ({h}) through {t}).{c}", "text"), Place("last({Q} of {s} through {h}).{c}", "instant"), Place("last({Q} of {s} before {h}).{c}", "instant"),
    Place("last({Q} of {s} at {h}).{c}", "instant"), Place("last({Q} of {s} known by {h}).{c}", "instant"), Place("last({Q} of {s} from {h} through {t}).{c}", "instant"),
    Place("first({Q} of {s} after {h} before {t}).{c}", "instant"), Place("keyed[{h}].{c}", "text"),
    Place("r{n}.{c}", "text", above=ROW + "last({Q} of ({h}) through {t})"), Place("r{n}.{c}", "instant", above=ROW + "last({Q} of {s} through {h})"),
    Place("r{n}.{c}", "instant", above=ROW + "last({Q} of {s} through {t} known by {h})"), Place("r{n}.{c}", "text", above=ROW + "keyed[{h}]"), Place("r{n}.{c}", "int", above=ROW + "quotes[{h}] through {t}"),
    Place("r{n}.{c}", "instant", above=ROW + "quotes[1] through {h}"), Place("r{n}.{c}", "instant", above=ROW + "quotes[1] known by {h}"),
    Place("(r{n} is present)", "text", "bool", ROW + "keyed[{h}]"),
    # Many rows.
    Place("max(m{n}.{c})", "text", above=MANY + "{Q} of ({h}) through {t}"), Place("last(m{n}.{c})", "instant", above=MANY + "{Q} of {s} through {h}"),
    Place("max(m{n}.{c})", "instant", above=MANY + "{Q} as p{n} from {h} through {t}"), Place("first(m{n}.{c})", "instant", above=MANY + "{Q} of {s} valid from {h} through {t}"),
    Place("max(m{n}.{c})", "bool", above=MANY + "{Q} of {s} as p{n} valid from {t} - 2 s through {t} where {h}"), Place("count(m{n})", "instant", "int", MANY + "{Q} of {s} valid from {t} - 1 s through {h} for up to 2 s"),
    Place("round(time_mean(m{n}.size))", "instant", "int", MANY + "{Q} of {s} from {h} through {t}"), Place("round(time_mean(m{n}.size))", "instant", "int", MANY + "{Q} of {s} from {t} - 2 s through {h}"),
    Place("max(m{n}.{c})", "instant", above=MANY + "{Q} as p{n} known by {h}"),
    Place("max(m{n}.{c})", "bool", above=MANY + "{Q} as p{n} through {t} where {h}"), Place("first(m{n}.{c})", "text", above=MANY + "raw as p{n} where p{n}.sym == {h}"),
    Place("max(m{n}.{c})", "int", above=MANY + "{Q} as p{n} through {t} where p{n}.size < {h} or p{n}.flag"),
    Place("count({Q} of ({h}) through {t})", "text", "int"), Place("count({Q} of {s} before {h})", "instant", "int"), Place("count(raw as p{n} where {h})", "bool", "int"),
    Place("exists({Q} as p{n} through {t} where p{n}.sym == {h})", "text", "bool"), Place("exists({Q} as p{n} known by {h} where p{n}.flag)", "instant", "bool"),
    Place("max(m{n}.{c} where {h})", "bool", above=MANY + "{Q} of {s} through {t}"), Place("max(greatest(m{n}.{c}, {h}))", above=MANY + "{Q} as p{n} through {t}"),
    Place("arg_min(m{n}.{c}, {h})", "int", above=MANY + "{Q} of {s} through {t}"), Place("max(m{n}.{c} within ({h}))", "text", above=MANY + "{Q} of {s} through {t}"),
    Place("(median(m{n}.size where {h}) > 1)", "bool", "bool", MANY + "{Q} of {s} through {t}"), Place("(corr(m{n}.size, {h}) is missing)", "int", "bool", MANY + "{Q} as p{n} through {t}"),
    # The members of a group, or rows of this table.
    Place("max({h})"), Place("first({h})"), Place("count({h})", "int", "int"), Place("max({c} where {h})", "bool"), Place("arg_max({c}, {h})", "int"), Place("arg_max({h}, size)"),
    Place("(median({h}) > 1)", "int", "bool"), Place("(quantile(size, {h}) > 1)", "int", "bool"), Place("(std({h}) == 0)", "int", "bool"), Place("(corr({h}, size) is missing)", "int", "bool"),
    Place("any({h})", "bool", "bool"), Place("every({flag} where {h})", "bool", "bool"), Place("count(distinct {h})", "text", "int"), Place("count(distinct {c} where {h})", "bool", "int"),
    Place("every(last 2 rows of {h})", "bool", "bool"), Place("any(history of {h})", "bool", "bool"), Place("count(distinct last 2 s of {h})", "text", "int"), Place("count(distinct {c} within ({h}))", "text", "int"),
    Place("any(m{n}.size < {h})", "int", "bool", MANY + "{Q} as p{n} through {t}"), Place("every(m{n}.flag where {h})", "bool", "bool", MANY + "{Q} of {s} through {t}"),
    Place("count(distinct m{n}.{c} where {h})", "bool", "int", MANY + "{Q} of {s} through {t}"), Place("count(distinct greatest(m{n}.size, {h}))", "int", "int", MANY + "{Q} as p{n} through {t}"),
    Place("max(last 2 rows of {h})"), Place("last(last up to 3 rows of {h})"), Place("max(history of {h})"), Place("min(last 2 s of {h})"), Place("max(next 2 rows of {h})"), Place("max(next 2 s of {h})"),
    Place("max(last 2 rows of {c} where {h})", "bool"), Place("arg_max(history of {c}, {h})", "int"), Place("max({c} within ({h}))", "text"), Place("max({c} within (sym, {h}))", "instant"),
    Place("max({h} within ({s}, {t}))"), Place("max({c} within ({s}, {t}) where {h})", "bool"), Place("prior({h})"), Place("prior({h}, 2)"), Place("next({h})"),
    Place("prior({c}, {h})", "int"), Place("max(last {h} rows of {c})", "int"),
    Place("(quantile(last 2 rows of {h}, 0.25) > 1)", "int", "bool"), Place("(corr(history of size, {h}) is missing)", "int", "bool"),
    # Operations.
    Place("({own} if {h} else {own})", "bool"), Place("({h} if {flag} else {own})"), Place("({h} otherwise {own})"), Place("({h} is present)", "int", "bool"), Place("({h} == {s})", "text", "bool"),
    Place("({h} in (1, 3))", "int", "bool"), Place("({flag} and {h})", "bool", "bool"), Place("({flag} or {h})", "bool", "bool"), Place("greatest({h}, {own})"), Place("length({h})", "text", "int"),
    Place("({h} - 1 s)", "instant", "instant"), Place("floor({h}, 2 s)", "instant", "instant"), Place("(-{h})", "int", "int"), Place("v{n}", above="let v{n} = {h}"),
]


@dataclass(frozen=True)
class Read:
    """Something that is read, with the line that gives it a name."""
    text: str
    above: str = ""


READS = [Read("{c}"), Read("{own}"), Read("trades.{c}"), Read("one.{c}"), Read("prior({c})"), Read("v0", "let v0 = {own}"), Read("row.{c}", "let row = last({Q} of {s} through {t})"), Read("by_key.{c}", "let by_key = keyed[{s}]"),
         Read("many.{c}", "let many = {Q} of {s} through {t}"), Read("all.{c}", "let all = {Q} as o through {t} where o.flag"), Read("p1.{c}"), Read("p2.{c}"), Read("p1.{c}", "let all = {Q} as p1 through {t}"),
         Read("max(many.{c})", "let many = {Q} of {s} through {t}"), Read("many", "let many = {Q} of {s} through {t}"), Read("row", "let row = keyed[{s}]"), Read("one"), Read("trades"), Read("missing")]
READS = [Read(read.text.replace("all.", "every."), read.above.replace("let all", "let every")) for read in READS]  # `all` is a word of the language.


@dataclass(frozen=True)
class Line:
    """Where the value stands in the table."""
    text: str
    kind: str | None = None
    header: str = ""


LINES = [Line("  x = {v}"), Line("  hindsight x = {v}"), Line("  where {v}\n  n = 1", "bool"), Line("  n = 1\n  having {v}", "bool"), Line("  n = 1\n  sort by {v}"), Line("  n = 1\n  first {v} rows", "int"),
         Line("  n = 1", "bool", " where {v}"), Line("  n = count()", None, ", made = {v}"), Line("  let y = {v}\n  x = max(y)"), Line("  let y = {v}\n  where y\n  n = 1", "bool"), Line("  y = {v}\n  x = prior(y)")]


@dataclass
class Making:
    context: Context
    above: list[str] = field(default_factory=list)
    fresh: int = 0

    def filled(self, text: str, kind: str, hole: str = "", number: int = 0) -> str:
        context, column = self.context, COLUMN[kind]
        words = {"h": hole, "c": column, "own": {"sym": context.sym, "ts": context.ts}.get(column, context.own.format(column)), "flag": context.own.format("flag"), "Q": context.look, "s": context.sym, "t": context.ts, "n": number}
        return text.format(**words)

    def line(self, text: str) -> None:
        if text and f"  {text}" not in self.above:
            self.above.append(f"  {text}")

    def value(self, places, read: Read, kind: str) -> str:
        if not places:
            self.line(self.filled(read.above, kind))
            return self.filled(read.text, kind)
        place, *inner = places
        if place.result and place.result != kind:  # A value of another type is asked whether it is there, or made of one that is.
            text = self.value(places, read, place.result)
            return {"bool": f"({text} is present)", "int": f"(1 if {text} is present else 2)", "text": f"(sym if {text} is present else {self.context.sym})", "instant": f"(ts if {text} is present else {self.context.ts})"}[kind]
        self.fresh += 1
        number = self.fresh
        hole = self.value(inner, read, place.hole or kind)
        self.line(self.filled(place.above, kind, hole, number))
        return self.filled(place.text, kind, hole, number)


def program(context: Context, line: Line, places, read: Read, kind: str) -> str:
    making = Making(context)
    value = making.value(places, read, line.kind or kind)
    header = context.header + line.header.format(v=value)
    return "\n".join([INPUTS, "", f"table result: {header}", *making.above, *line.text.format(v=value).split("\n")]).replace("  n = 1", "  n = count()" if "group" in header else "  n = 1")


def a_program(random) -> str:
    places = [random.choice(PLACES) for _ in range(random.choice([1, 1, 2, 2, 3, 4]))]
    return program(random.choice(CONTEXTS), random.choice([*LINES[:2] * 4, *LINES]), places, random.choice(READS[:14] * 4 + READS), random.choice(KINDS))


class Input:
    """A table with some rows, and what random_programs.py needs to change the later ones."""
    def __init__(self, random, name: str, count: int):
        self.random, self.name, self.series, self.time = random, name, ["sym"], None if name == "raw" else "ts"
        self.create = f"TABLE {name} (sym VARCHAR, ts TIMESTAMPTZ, size BIGINT, flag BOOLEAN{', id BIGINT' if self.time else ''})"
        self.ids = itertools.count(1)
        self.values = {column: [self.new_value(column) for _ in range(count)] for column in ("sym", "ts", "size", "flag", *(["id"] if self.time else []))}
        self.since, self.known_at = later_data.ticks(later_data.START.isoformat()), later_data.ticks

    def new_value(self, column: str):
        return next(self.ids) if column == "id" else self.random.choice({"sym": "ABC", "ts": [f"2026-01-05 14:30:{second:02d}+00" for second in range(12)], "size": [1, 2, 3, -1], "flag": [True, False]}[column])

    def later_time(self, moment: int) -> str:
        return later_data.later_time(self.random, moment)


def inputs(random) -> list[Input]:
    return [Input(random, "trades", 20), Input(random, "quotes", 20), Input(random, "raw", 12)]


def place_programs(random, count: int) -> tuple[list[Input], list[str]]:
    known = f"  time ts\n  known ts + {random.choice(['1 s', '2 s', '3500 ms'])}" if random.random() < 0.5 else "  time ts"
    return inputs(random), [a_program(random).replace("  time ts", known, random.choice([1, 2])) for _ in range(count)]


def main():
    import random

    from random_programs import faults, insert
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("sqltest", type=Path, help="the test program")
    parser.add_argument("folder", type=Path, help="a folder for a file of its own")
    parser.add_argument("--part", default="0/1", help="only each n-th program, such as 3/8 (default: all)")
    parser.add_argument("--lines", type=int, default=len(LINES), help="only the first so many lines")
    arguments = parser.parse_args()
    part, parts = map(int, arguments.part.split("/"))
    head = [f"statement ok\n{statement}\n" for table in inputs(random.Random(1)) for statement in (f"CREATE {table.create}", insert(table.name, zip(*table.values.values(), strict=True)))]
    arguments.folder.mkdir(parents=True, exist_ok=True)
    every = itertools.product((None, *PLACES), PLACES, READS, KINDS, LINES[:arguments.lines], CONTEXTS)
    count, bad = 0, 0
    mine = (one for at, one in enumerate(every) if at % parts == part)
    while chosen := list(itertools.islice(mine, 500)):
        programs = [program(context, line, [place for place in (outer, inner) if place], read, kind) for outer, inner, read, kind, line, context in chosen]
        count += len(programs)
        for wrong, difference in faults(arguments.sqltest, arguments.folder / f"every_{part}.test", programs, head).items():
            bad += 1
            print(difference + "\n" + wrong[len(INPUTS) + 2:] + "\n", flush=True)
    print(f"{count} programs, {bad} end the process or show a fault of the engine")
    sys.exit(bad > 0)


if __name__ == "__main__":
    main()
