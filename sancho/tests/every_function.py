"""Every function and operator of the language with every combination of types that the checker accepts, over values at the edges
of each type, and every aggregate along every kind of line.

The tests take a sample. This runs all of them, about ten minutes of one CPU, and prints what differs. PART of PARTS splits it up:

    python -m sancho.tests.every_function [PART PARTS]
"""
from __future__ import annotations

import datetime as dt
import functools
import itertools
import math
import random
from decimal import Decimal

import pyarrow as pa

from sancho import functions
from sancho.check import check
from sancho.compile import Compiler, Unsupported
from sancho.data import RunError
from sancho.reference import Reference
from sancho.syntax import SanchoError

UTC = dt.timezone.utc
HOUR = 3600 * 10**9
# A column of each type, its type in a program and in Arrow, and its values. Every one can be missing.
COLUMNS = {
    "b": ("bool", pa.bool_(), [True, False]),
    "i": ("int", pa.int64(), [0, 1, -1, 3, 7, 40, 2**53 + 1, 2**63 - 1, -2**63]),
    "f": ("float", pa.float64(), [0.0, -0.0, 1.0, 2.5, -1.239, 1e-300, 2.0**53, 2.0**63, 2e37, 1e300, math.inf, -math.inf, math.nan]),
    "d": ("decimal(12, 3)", pa.decimal128(12, 3), [Decimal(x) for x in ("0.000", "1.000", "-2.500", "1.239", "123456789.125", "-999999999.999")]),
    "g": ("decimal(38, 0)", pa.decimal128(38, 0), [Decimal(x) for x in ("1", "-9007199254740993", "99999999999999999999999999999999999999")]),
    "h": ("decimal(38, 38)", pa.decimal128(38, 38), [Decimal("0.5"), Decimal("-0.12345678901234567890123456789012345678")]),
    "t": ("text", pa.string(), ["", "a", "Abc", " x\t", "naïve ☃", "50%", "a_b"]),
    "n": ("text", pa.string(), ["12", "-7", "1.25", "1_000", "1e3", "1e-20", "9223372036854775808", "0.1", "x1", "-", " 5"]),
    "day": ("date", pa.date32(), [dt.date(1, 1, 1), dt.date(1969, 12, 31), dt.date(2024, 2, 29), dt.date(2026, 3, 8), dt.date(2026, 10, 31), dt.date(9999, 12, 31)]),
    "at": ("instant", pa.timestamp("ns", "UTC"), [dt.datetime(1970, 1, 1, tzinfo=UTC), dt.datetime(1950, 6, 1, 13, tzinfo=UTC), dt.datetime(2026, 3, 8, 7, tzinfo=UTC),
                                                  dt.datetime(2026, 11, 1, 5, 59, 59, tzinfo=UTC), dt.datetime(2199, 12, 31, 23, tzinfo=UTC), dt.datetime(2230, 1, 1, tzinfo=UTC),
                                                  -2**63 + 5, 2**63 - 5]),
    "du": ("duration", pa.duration("ns"), [0, 1, -1, 90 * 10**9, -24 * HOUR, 2**63 - 1]),
    "clock": ("time_of_day", pa.time64("ns"), [0, 9 * HOUR + HOUR // 2, 24 * HOUR - 1]),
}
CONSTANTS = ["0", "1", "-1", "2", "4", "38", "0.5", "1.5e0", "true", '"a"', '"%b_"', '""', '"b"', "5 min", "24 h", "1 day", "1 week", "1 month", "1 year", "09:30", "02:30", "NY",
             "2026-03-08", "2026-03-08T07:00Z", "missing"]
OPERATORS = ["+", "-", "*", "/", "^", "==", "!=", "<", "<=", ">", ">=", "same as", "like", "otherwise", "and", "or"]
SHAPES = ["-{0}", "not {0}", "{0} is missing", "{0} is present", "{0} in ({1}, {2})", "{0} from {1} before {2}", "{0} after {1} through {2}", "{1} if ({0} otherwise false) else {2}"]
ARITY = {"concat": (2, 3), "least": (2, 3), "greatest": (2, 3), "decimal": (3,), "substring": (3,), "replace": (3,), "instant": (2, 3), "floor": (1, 2, 3)}


def program(expression: str) -> str:
    used = [name for name in COLUMNS if name in names_in(expression)]
    inputs = "".join(f"  {name} : {COLUMNS[name][0]}?\n" for name in used)
    return f'let NY = "America/New_York"\ninput e\n  key id : int\n{inputs}table a: each row of e\n  x = {expression}'


def names_in(expression: str) -> set[str]:
    import re
    return set(re.findall(r"[a-z]+", re.sub(r'"[^"]*"|\d[\d_.:]* ?(min|h|day|week|month|year)\b', " ", expression))) & set(COLUMNS)


@functools.cache
def accepted(expression: str) -> bool:
    try:
        check(program(expression))
    except SanchoError:
        return False
    return True


def candidates(name: str) -> list[str]:
    """Calls of a function, or uses of an operator, with all kinds of arguments. A column stands in each, or nothing would be computed."""
    values, few = [*COLUMNS, *CONSTANTS], [*COLUMNS, "1", "1.5e0", "0.5", '"a"', "missing"]
    if name in OPERATORS:
        return [f"{a} {name} {b}" for a in values for b in values if a in COLUMNS or b in COLUMNS]
    if name in SHAPES:
        return [name.format(*parts) for parts in itertools.product(COLUMNS, *[few] * (name.count("{") - 1))]
    return [f"{name}({', '.join(arguments)})" for count in ARITY.get(name, (1, 2)) for arguments in itertools.product(COLUMNS, *[values] * (count - 1))
            if len(set(arguments) & set(COLUMNS)) < 3 or arguments[1] in ("i", "t", arguments[0])]


EVERY = [*functions.FUNCTIONS, *OPERATORS, *SHAPES]


def some(choices: list, count: int, name: str, wanted) -> list:
    """The first `count` of them that are `wanted`, in an order that is the same on every run."""
    random.Random(name).shuffle(choices)
    return list(itertools.islice(filter(wanted, choices), count))


def rows_for(expression: str) -> pa.Table:
    """Every combination of the values of its columns, with missing ones."""
    used = [name for name in COLUMNS if name in names_in(expression)]
    values = [[None, *COLUMNS[name][2]] for name in used]
    if len(used) > 2:
        values = [column[:5] for column in values]
    rows = list(itertools.product(*values))
    return pa.table({"id": pa.array(range(len(rows)), pa.int64()), **{name: pa.array([row[k] for row in rows], COLUMNS[name][1]) for k, name in enumerate(used)}})


def results(table: pa.Table) -> list:
    """The column `x` as values of Python, and times as whole nanoseconds, which Python's own times cannot hold."""
    column = table["x"]
    if pa.types.is_timestamp(column.type) or pa.types.is_duration(column.type) or pa.types.is_time(column.type):
        column = column.cast(pa.int64())
    return column.to_pylist()


def same(a, b) -> bool:
    if isinstance(a, float) and isinstance(b, float):
        return a == b or a != a and b != b or math.isclose(a, b, rel_tol=1e-9)
    return type(a) is type(b) and a == b


# Aggregates

# A line, and how an argument is written along it. `r` stands for rows with a name.
LINES = {
    "a group": ("each group of e by k", "", "{0}"), "one group": ("one group of e", "", "{0}"),
    "history": ("each row of e", "", "history of {0}"), "last 2 rows": ("each row of e", "", "last 2 rows of {0}"), "last up to 2 rows": ("each row of e", "", "last up to 2 rows of {0}"),
    "last 3 s": ("each row of e", "", "last 3 s of {0}"), "next 2 rows": ("hindsight each row of e", "", "next 2 rows of {0}"), "next 3 s": ("hindsight each row of e", "", "next 3 s of {0}"),
    "within": ("hindsight each row of e", "", "{0} within k"), "within all": ("hindsight each row of e", "", "{0} within all"),
    "a window with a name": ("each row of e", "  let r = last 2 rows of this\n", "r.{0}"),
    "other rows through": ("each row of e", "  let r = e of k through s\n", "r.{0}"), "other rows in a range": ("each row of e", "  let r = e of k from s - 3 s before s\n", "r.{0}"),
    "the last 2 other rows": ("each row of e", "  let r = e of k before s last 2 rows\n", "r.{0}"), "all other rows": ("hindsight each row of e", "  let r = e as o where o.k == k\n", "r.{0}"),
    "other rows with a test": ("hindsight each row of e", "  let r = e as o where o.k == k and o.s != s\n", "r.{0}"),
}
SECOND = {"arg_min", "arg_max", "corr"}
OPTIONS = {"quantile": [", 0.3", ", 1"], "decayed_mean": [", span: 3", ", half_life: 2 s", ", half_life: 1.5"], "mean": ["", ", weight: {0}"]}


def aggregate_program(line: str, name: str, columns: tuple[str, ...], option: str, distinct: bool, condition: bool) -> str:
    header, before, written = LINES[line]
    mark = "hindsight " if header.startswith("hindsight ") else ""
    plain = "r.{0}" if written.startswith("r.") else "{0}"
    window, _, tail = written.partition("{0}")
    inside = window + ("distinct " if distinct else "") if window in ("", "r.") else window
    first = f"{'distinct ' if distinct else ''}{window}{columns[0]}" if columns else window.removesuffix(" of ") if window not in ("", "r.") else ""
    others = "".join(", " + plain.format(column) for column in columns[1:])
    option = option.replace("{0}", plain.format("du" if "weight" in option else "i"))
    where = f" where {plain.format('w')}" if condition else ""
    del inside
    used = dict.fromkeys(["w", *columns, *(["du"] if "du" in option else [])])
    inputs = "".join(f"  {column} : {COLUMNS[column][0]}?\n" for column in used if column != "w")
    return (f"input e\n  series k : int\n  time s : instant\n  w : bool?\n{inputs}{mark}table a: {header.removeprefix('hindsight ')}\n{before}"
            f"  x = {name}({first}{others}{option}{tail}{where})")


def aggregates(name: str) -> list[tuple[str, tuple[str, ...]]]:
    """Programs with an aggregate, and the columns that they read. The checker refuses some."""
    found = []
    for line in LINES:
        choices = itertools.product(COLUMNS, ["i", "f", "at", "t"]) if name in SECOND else [(), *((column,) for column in COLUMNS)] if name == "count" else ((column,) for column in COLUMNS)
        for columns in choices:
            for option in OPTIONS.get(name, [""]):
                for distinct in (False, True) if name in ("count", "sum", "mean", "min", "max", "median", "std", "any") else (False,):
                    for condition in (False, True):
                        found.append((aggregate_program(line, name, columns, option, distinct, condition), tuple(dict.fromkeys([*columns, *(["du"] if "du" in option else [])]))))
    return found


def accepts(program: tuple[str, tuple[str, ...]]) -> bool:
    try:
        check(program[0])
    except SanchoError:
        return False
    return True


def series_for(columns: tuple[str, ...], pick, moderate: bool = False) -> pa.Table:
    """Two series with a few rows each: equal times, values at the edges, and missing ones. `moderate` leaves out numbers whose
    squares or sums floats cannot hold, because the README names those as a limit of Quixote."""
    rows = [(k, s) for k in (1, 2) for s in sorted(pick.randrange(6) for _ in range(pick.randrange(1, 6)))]
    made = {"k": pa.array([k for k, _ in rows], pa.int64()), "s": pa.array([1_772_442_000 * 10**9 + s * 10**9 for _, s in rows], pa.timestamp("ns", "UTC")),
            "w": pa.array([pick.choice([True, True, False, None]) for _ in rows], pa.bool_())}
    for column in columns:
        values = COLUMNS[column][2]
        if moderate and COLUMNS[column][0].startswith(("int", "float", "decimal", "duration")):
            values = [value for value in values if value != value or value in (math.inf, -math.inf) or value == 0 or 1e-9 < abs(value) < 1e10]
        values = [value for value in values if not isinstance(value, Decimal) or abs(value) < 10**36]  # Sums of these fit 38 digits.
        some = values if pick.random() < .5 else pick.sample(values, min(3, len(values)))
        made[column] = pa.array([None if pick.random() < .2 else pick.choice(some) for _ in rows], COLUMNS[column][1])
    return pa.table(made)


# What Quixote is known to do in another way. The README lists it.

LIMITS = {"upper(t)": "only the letters A to Z", "f * du": "goes by way of floats", "du * f": "goes by way of floats"}


def answer(backend, checked, data: pa.Table | dict[str, pa.Table]):
    try:
        return results(backend(checked, data if isinstance(data, dict) else {"e": data}).run("a"))
    except RunError as error:
        return error


def differs(expression: str) -> str | None:
    """How the backends differ for an expression: in a value, or in the rows for which it is an error."""
    checked, data = check(program(expression)), rows_for(expression)
    rows, want = [], []
    whole = answer(Reference, checked, data)
    if isinstance(whole, RunError):
        for row in range(len(data)):
            one = answer(Reference, checked, data.slice(row, 1))
            if not isinstance(one, RunError):
                rows.append(row)
                want += one
    else:
        rows, want = list(range(len(data))), whole
    failing = sorted(set(range(len(data))) - set(rows))
    try:
        got = answer(Compiler, checked, data.take(rows)) if rows else []
        if isinstance(got, RunError):
            return f"only Quixote fails: {got}"
        for row, a, b in zip(rows, got, want):
            if not same(a, b):
                return f"Quixote gives {a!r} and the interpreter {b!r} in row {row}"
        for row in failing[::max(1, len(failing) // 4)]:
            if not isinstance(got := answer(Compiler, checked, data.slice(row, 1)), RunError):
                return f"only the interpreter fails in row {row}, and Quixote gives {got[0]!r}"
        if failing:  # Where nobody asks for it, it is no error.
            data = data.slice(failing[0], 1)
            unasked = check(program(f"id < 0 and ({expression}) is present"))
            if isinstance(got := answer(Compiler, unasked, data), RunError):
                return f"Quixote fails in a branch that is not taken: {got}"
            for test in (f"id < 0 and ({expression}) is present", f"id < 0\n  where ({expression}) is present"):
                before, after = program("id").split("table a: each row of e")
                used = program(expression).split("table a: ")[0]
                if (got := answer(Compiler, check(f"{used}table a: each row of e\n  where {test}{after}"), data)) != []:
                    return f"Quixote fails for a row that is left out: {got}"
    except Unsupported:
        pass
    return None


def aggregate_differs(name: str, text: str, columns: tuple[str, ...], seed: int) -> str | None:
    """How they differ for an aggregate over random rows, or whether rows that come later change a result before them."""
    checked = check(text)
    data = series_for(columns, random.Random(seed), name in ("corr", "std", "mean"))
    want, got = answer(Reference, checked, data), answer(Compiler, checked, data)
    if isinstance(want, RunError) or isinstance(got, RunError):
        return None if isinstance(want, RunError) and isinstance(got, RunError) else f"only one fails: {want if isinstance(want, RunError) else got}"
    if name == "corr":  # A correlation of nothing is a rounding error away from zero.
        got = [0.0 if value is not None and abs(value) < 1e-9 else value for value in got]
    if len(got) != len(want) or not all(map(same, got, want)):
        return f"Quixote gives {got} and the interpreter {want}"
    if "each row of e\n" in text and "hindsight" not in text:
        times = data["s"].cast(pa.int64()).to_pylist()
        early = [row for row, time in enumerate(times) if time <= sorted(times)[len(times) // 2]]
        before = answer(Compiler, checked, data.take(early))
        if name == "corr" and not isinstance(before, RunError):
            before = [0.0 if value is not None and abs(value) < 1e-9 else value for value in before]
        if not isinstance(before, RunError) and not all(map(same, before, [got[row] for row in early])):
            return f"without the later rows Quixote gives {before} instead of {[got[row] for row in early]}"
    return None


# Two windows in one table, next to each other and one inside the other

WINDOWS = ["prior({0})", "prior({0}, 2)", "next({0})", "sum(history of {0})", "sum(last 2 rows of {0})", "sum(last up to 2 rows of {0})", "sum(last 1 s of {0})", "last(last 1 s of {0})", "sum(next 2 rows of {0})",
           "first(history of {0})", "last(history of {0})", "median(history of {0})", "decayed_mean(history of {0}, span: 3)", "decayed_mean(history of {0}, half_life: 2 s)", "rank({0} within k)", "place({0} within k)",
           "rank({0} within s)", "place({0} within s)", "place({0} down within all)", "sum({0} within k)", "first({0} within k)", "last({0} within all)", "rank(history of {0})", "place(last 3 rows of {0})",
           "last(e of k before s).v + {0}", "sum((e of k through s).v) + {0}", "first(e as o where o.v > {0}).v"]


# Tables between the input and the windows. Each has `k`, `s` and `v`, and rows with equal times.
MADE = {
    "ranked": "hindsight table m: each row of e\n  keep v\n  r = rank(v within k)\n",
    "numbered": "hindsight table m: each row of e\n  keep v\n  r = place(v down within all)\n  sort by r\n",
    "united": "table m: each row of e or e\n  keep v\n",
    "spread": "table m: each row of e, at from s through s + 1 s every 1 s\n  keep k, v\n  series k\n  time s = at\n",
    "paired": "table m: each pair of e as a, e as b where a.k == b.k and b.s <= a.s\n  series k = a.k\n  time s = a.s\n  v = b.v\n",
    "grouped": "table m: each group of e by k, time s, part = mod(v otherwise 0, 3)\n  v = sum(v)\n",
    "renamed": "table n: each group of e by k, s\n  v = sum(v)\nhindsight table m: each row of n\n  key old = s\n  key kk = k\n  time s = floor(s, 2 s)\n  v = v\n",
    "looked up": "hindsight table m: each row of e\n  keep v\n  other = first(e as o where o.v > v and o.s <= s).v\n",
    "limited": "hindsight table m: each row of e\n  keep v\n  sort by v down\n  first 4 rows for each k\n",
}
GROUPED = ["first(v)", "last(v)", "sum(v)", "sum(distinct v)", "mean(distinct v)", "median(v)", "arg_max(v, s)", "arg_min(v, v)", "decayed_mean(v, half_life: 2 s)", "decayed_mean(v, span: 3)", "count(distinct v)",
           "last(v where v > 0)", "first(v / 2)", "max(v)", "std(v)"]
SPANS = ["1 s", "2 h", "300 days", "1 day", "3 days", "1 month", "1 year"]
SPANNED = ["sum(last {1} of {0})", "sum(next {1} of {0})", "last(last {1} of {0})", "median(last {1} of {0})", "first(next {1} of {0})", "rank(last {1} of {0})", "count(next {1} of {0})", "min(last {1} of {0})"]


def window_programs() -> list[str]:
    head = "input e\n  series k : int\n  time s : instant\n  v : int?\nhindsight table a: each row of e\n"
    beside = [f"{head}  y = {a.format('v')}\n  x = {b.format('v')}" for a in WINDOWS for b in WINDOWS]
    inside = [f"{head}  x = {b.format(a.format('v'))}" for a in WINDOWS for b in WINDOWS]
    spans = [f"{start}  y = rank(v within k)\n  x = {window.format('v', span)}" for start in (head, 'let NY = "America/New_York"\n' + head.replace(": instant", ": date in NY")) for window in SPANNED for span in SPANS]
    plain = head[:head.index("hindsight")]
    over = [f"{plain}{made}hindsight table a: each row of m\n  x = {window.format('v').replace('(e ', '(m ')}" for made in MADE.values() for window in WINDOWS]
    groups = [f"{plain}{before}table a: each group of {source} by k\n  y = {a}\n  x = {b}" for source, before in (("e", ""), ("m", MADE["ranked"])) for a in GROUPED for b in GROUPED]
    return beside + inside + spans + over + groups


def windows_differ(text: str, seed: int) -> str | None:
    """How the backends differ for a program with several windows, over rows of which many have the same time."""
    pick = random.Random(f"{seed} {text}")  # Other data for each program.
    rows = [(k, s) for k in (1, 2) for s in sorted(pick.randrange(3) for _ in range(pick.randrange(1, 6)))]
    pick.shuffle(rows)
    if ": date" in text:
        first = pick.choice([dt.date(2026, 2, 27), dt.date(1, 1, 1), dt.date(9999, 12, 29)])
        times = pa.array([first + dt.timedelta(days=s) for _, s in rows], pa.date32())
    else:
        first = pick.choice([1_772_442_000 * 10**9, 1_772_442_000 * 10**9, -2**63, 2**63 - 1 - 2 * 10**9])
        times = pa.array([first + s * 10**9 for _, s in rows], pa.timestamp("ns", "UTC"))
    data = pa.table({"k": pa.array([k for k, _ in rows], pa.int64()), "s": times,
                     "v": pa.array([None if pick.random() < .15 else pick.randrange(-9, 10) for _ in rows], pa.int64())})
    checked = check(text)
    want = answer(Reference, checked, data)
    try:
        got = answer(Compiler, checked, data)
    except Unsupported:
        return None
    if isinstance(want, RunError) or isinstance(got, RunError):
        return None if isinstance(want, RunError) and isinstance(got, RunError) else f"only one fails: {want if isinstance(want, RunError) else got}"
    got, want = ([0.0 if isinstance(value, float) and abs(value) < 1e-9 else value for value in values] for values in (got, want))  # A mean of 0 can be rounded.
    return None if len(got) == len(want) and all(map(same, got, want)) else f"Quixote gives {got} and the interpreter {want}"


# Lookups in another table

CUTS = ["", " through {0}", " before {0}", " from {0}", " from {0} - 1 h through {0}", " from {0} - 24 h before {0}", " after {0} before {0} + 2 h", " known by ts", " from {0} - 48 h known by ts", " known by ts last 2 rows", " through {0} last up to 2 rows"]
FOUND = ["count({0})", "sum({0}.v)", "first({0}.v)", "last({0}.v)", "max({0}.v)", "decayed_mean({0}.v, half_life: 3 h)", "decayed_mean({0}.v, span: 3)", "median({0}.v)", "last({0}).v", "first({0}).v", "max({0}.v + 1)", "last({0}.v * 2)", "count({0} where {0}.v + 1 > 3)"]
TESTS = ["", " where o.v != 3", " where o.v > w", " where o.j == k and o.v < 5", " where o.v + 1 > 3", " where o.v * w > 3", " where o.v < 9 and o.v + w > 3"]


def lookup_programs() -> list[str]:
    """Aggregates and picked rows of a table whose time is an instant or a day, known at once or later."""
    found = []
    for time, delays in (("instant", (None, "1 h", "36 h")), ("date in NY", (None, "2 h"))):
        for delay, rows, cut, test in itertools.product(delays, ("q of k as o", "q as o"), CUTS, TESTS):
            me = "ts" if time == "instant" else "date(ts, NY)"
            if time != "instant":
                cut = cut.replace("1 h", "1 day").replace("24 h", "2 days").replace("48 h", "2 days").replace("2 h", "1 day")
            head = (f'let NY = "America/New_York"\ninput e\n  series k : int\n  time ts : instant\n  w : int\ninput q\n  series j : int\n  time at : {time}\n'
                    f"{f'  known at + {delay}' + chr(10) if delay else ''}  v : int\nhindsight table a: each row of e\n  let r = {rows}{cut.format(me)}{test}\n  x = ")
            # The README names one limit: an argument that fails counts on Quixote also in a window that is not full.
            found += [head + function.format("r") for function in FOUND if not (cut.endswith("last 2 rows") and any(sign in function for sign in "+*"))]
            if rows == "q as o" and cut == "":
                pairs = head[:head.index("table a: ")] + "table a: each pair of e as a, q as o where "
                found += [pairs + conditions + "\n  x = o.v" for conditions in ("a.k == o.j and o.v + 1 > 3", "o.v + 1 > 3 and a.k == o.j", "o.v + a.w > 3", "o.v < 9 and a.w * o.v > 3", "o.v + 1 > 3\n  where a.k == o.j")]
    return found


def lookups_differ(text: str, seed: int) -> str | None:
    pick = random.Random(f"{seed} {text}")  # Other data for each program.
    hour = HOUR
    # Around both changes of the clock in New York, and at both ends of what an instant can be.
    start = pick.choice([1_772_780_400 * 10**9, 1_793_340_000 * 10**9, -2**63, 2**63 - 1 - 80 * hour]) if "date in NY" not in text else pick.choice([1_772_780_400 * 10**9, 1_793_340_000 * 10**9])

    def moments(count: int) -> list[int]:
        return [start + pick.choice([0, 1, hour, pick.randrange(80) * hour, pick.randrange(80 * hour)]) for _ in range(count)]

    ours, theirs = moments(pick.randrange(1, 6)), moments(pick.randrange(8))
    values = [*range(8), 2**63 - 1] if pick.random() < .3 else range(8)
    if "date in NY" in text:
        kind, theirs = pa.date32(), [dt.date(1970, 1, 1) + dt.timedelta(days=at // (24 * hour)) for at in theirs]
    else:
        kind = pa.timestamp("ns", "UTC")
    data = {"e": pa.table({"k": pa.array([pick.randrange(1, 3) for _ in ours], pa.int64()), "ts": pa.array(ours, pa.timestamp("ns", "UTC")), "w": pa.array([pick.randrange(8) for _ in ours], pa.int64())}),
            "q": pa.table({"j": pa.array([pick.randrange(1, 3) for _ in theirs], pa.int64()), "at": pa.array(theirs, kind), "v": pa.array([pick.choice(values) for _ in theirs], pa.int64())})}
    checked = check(text)
    try:
        want, got = answer(Reference, checked, data), answer(Compiler, checked, data)
    except Unsupported:
        return None
    if isinstance(want, RunError) or isinstance(got, RunError):
        return None if isinstance(want, RunError) and isinstance(got, RunError) else f"only one fails: {want if isinstance(want, RunError) else got}; the other gives {got if isinstance(want, RunError) else want}"
    return None if len(got) == len(want) and all(map(same, got, want)) else f"Quixote gives {got} and the interpreter {want} for {data['e'].to_pydict()} and {data['q'].to_pydict()}"


def main() -> None:
    import sys
    part, parts = map(int, sys.argv[1:3]) if len(sys.argv) > 2 else (0, 1)
    count = 0
    for name in EVERY:
        for expression in filter(accepted, candidates(name)[part::parts]):
            count += 1
            if expression not in LIMITS and (found := differs(expression)):
                print(f"{expression}: {found}")
    for name in sorted(set(functions.AGGREGATES) - {"single", "exists"}):
        for number, (text, columns) in enumerate(filter(accepts, aggregates(name)[part::parts])):
            for seed in range(3):
                count += 1
                if found := aggregate_differs(name, text, columns, number * 100 + seed):
                    print(f"{text}\n    {found}")
                    break
    for programs, compare in ((window_programs(), windows_differ), (lookup_programs(), lookups_differ)):
        for text in filter(lambda text: accepts((text, ())), programs[part::parts]):
            for seed in range(4):
                count += 1
                if found := compare(text, seed):
                    print(f"{text}\n    {found}")
                    break
    print(f"{count} checks")


if __name__ == "__main__":
    main()
