"""Every function and operator of the language with every combination of types that the checker accepts, over values at the edges
of each type, and every aggregate along every kind of line.

The tests take a sample. This runs all of them, about ten minutes of one CPU, and prints what differs. PART of PARTS splits it up:

    python -m sancho.tests.every_function [PART PARTS]
"""
from __future__ import annotations

import contextlib
import datetime as dt
import functools
import itertools
import math
import random
import re
import unittest.mock
from decimal import Decimal

import pyarrow as pa

import quixote as qe
from sancho import functions
from sancho.check import check
from sancho.compile import Compiler, Unsupported
from sancho.data import RunError
from sancho.reference import Reference
from sancho.syntax import SanchoError
from sancho.tests.conditions import drawn

UTC = dt.timezone.utc
HOUR = 3600 * 10**9
# A column of each type, its type in a program and in Arrow, and its values. Every one can be missing.
COLUMNS = {
    "b": ("bool", pa.bool_(), [True, False]),
    "i": ("int", pa.int64(), [0, 1, -1, 3, 7, 40, 2**53 + 1, 2**63 - 1, -2**63]),
    "f": ("float", pa.float64(), [0.0, -0.0, 1.0, 2.5, -1.239, 1e-300, 2.0**53, 2.0**63, 2e37, 1e300, math.inf, -math.inf, math.nan]),
    "d": ("decimal(12, 3)", pa.decimal128(12, 3), [Decimal(x) for x in ("0.000", "1.000", "-2.500", "1.239", "123456789.125", "-999999999.999")]),
    "g": ("decimal(38, 0)", pa.decimal128(38, 0), [Decimal(x) for x in ("1", "-9007199254740993", "99999999999999999999999999999999999999")]),
    "h": ("decimal(38, 38)", pa.decimal128(38, 38), [Decimal("0.5"), Decimal("-0.12345678901234567890123456789012345678"), Decimal(0), Decimal("1e-38")]),
    "t": ("text", pa.string(), ["", "a", "Abc", " x\t", "naïve ☃", "50%", "a_b"]),
    "n": ("text", pa.string(), ["12", "-7", "1.25", "1_000", "1e3", "1e-20", "1.5E+2", "9223372036854775808", "0.1", "1e400", "-1e400", "1e-400", "x1", "-", " 5"]),
    "day": ("date", pa.date32(), [dt.date(1, 1, 1), dt.date(1969, 12, 31), dt.date(2024, 2, 29), dt.date(2026, 3, 8), dt.date(2026, 10, 31), dt.date(9999, 12, 31)]),
    "at": ("instant", pa.timestamp("ns", "UTC"), [dt.datetime(1970, 1, 1, tzinfo=UTC), dt.datetime(1950, 6, 1, 13, tzinfo=UTC), dt.datetime(2026, 3, 8, 7, tzinfo=UTC),
                                                  dt.datetime(2026, 11, 1, 5, 59, 59, tzinfo=UTC), dt.datetime(2199, 12, 31, 23, tzinfo=UTC), dt.datetime(2230, 1, 1, tzinfo=UTC),
                                                  -2**63 + 5, 2**63 - 5]),
    "du": ("duration", pa.duration("ns"), [0, 1, -1, 90 * 10**9, -24 * HOUR, 2**63 - 1]),
    "clock": ("time_of_day", pa.time64("ns"), [0, 9 * HOUR + HOUR // 2, 24 * HOUR - 1]),
}
CONSTANTS = ["0", "1", "-1", "2", "4", "38", "9223372036854775807", "200000000000 s", "0.5", "1.5e0", "true", '"a"', '"%b_"', '""', '"b"', "5 min", "24 h", "1 day", "1 week", "1 month", "1 year", "09:30", "02:30", "NY",
             "2026-03-08", "2026-03-08T07:00Z", "missing"]
OPERATORS = ["+", "-", "*", "/", "^", "==", "!=", "<", "<=", ">", ">=", "same as", "like", "otherwise", "and", "or"]
SHAPES = ["-{0}", "not {0}", "{0} is missing", "{0} is present", "{0} in ({1}, {2})", "{0} from {1} before {2}", "{0} after {1} through {2}", "{1} if ({0} otherwise false) else {2}",
          "substring({0}, {1}, 4 - {1})", "substring({0}, 4 - {1}, {1})"]  # Large numbers that cancel each other
ARITY = {"concat": (2, 3), "least": (2, 3), "greatest": (2, 3), "decimal": (3,), "substring": (3,), "replace": (3,), "instant": (2, 3), "floor": (1, 2, 3)}


def program(expression: str) -> str:
    used = [name for name in COLUMNS if name in names_in(expression)]
    inputs = "".join(f"  {name} : {COLUMNS[name][0]}?\n" for name in used)
    return f'let NY = "America/New_York"\ninput e\n  key id : int\n{inputs}table a: each row of e\n  x = {expression}'


def names_in(expression: str) -> set[str]:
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
        return [name.format(*parts) for parts in itertools.product(COLUMNS, *[few] * (len(set(re.findall(r"\{\d", name))) - 1))]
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


def without_dust(values: list) -> list:
    """A mean or a correlation of nothing can be a rounding error away from zero."""
    return [0.0 if isinstance(value, float) and abs(value) < 1e-9 else value for value in values]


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
    used = dict.fromkeys(["w", *columns, *(["du"] if "du" in option or "weight" in option else [])])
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
                        found.append((aggregate_program(line, name, columns, option, distinct, condition), tuple(dict.fromkeys([*columns, *(["du"] if "du" in option or "weight" in option else [])]))))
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

REFUSED = re.compile(r"mod\(…\)|decimal\(x, 38, n\)|text\(…\)|replace\(…\)|instant\(…\)|a time of day in the input|a half-life|a window of months back|"
                     r"a row of this table picked with a condition|prior, next or a window over a value that reads a row of another table")
LIMITS = {"upper(t)": "only the letters A to Z", "f * du": "goes by way of floats", "du * f": "goes by way of floats"}


def answer(backend, checked, data: pa.Table | dict[str, pa.Table], **given):
    try:
        return results(backend(checked, data if isinstance(data, dict) else {"e": data}, **given).run("a"))
    except RunError as error:
        assert "no column" not in str(error) and "no data" not in str(error), error  # Then nothing would be compared.
        return error
    except Unsupported as reason:  # Only what the README names may be refused.
        assert REFUSED.match(reason.args[0]), reason
        raise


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
        if not len(got) == len(want) == len(rows):
            return f"Quixote gives {len(got)} rows and the interpreter {len(want)}, for {len(rows)}"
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


# The same program in another dress: it reads its inputs by way of tables between them

def dressed(text: str, data: dict[str, pa.Table], way: int) -> tuple[str, dict[str, pa.Table]]:
    """With 1 every input comes by way of a table that is sorted by its values. With 2 the program is a table with parameters, and
    each of them is a copy without a name of its own. Neither changes what a row is."""
    head, mark, main = re.match(r"(.*?)((?:hindsight )?)(table .*)", text, re.S).groups()
    if way not in (1, 2) or way == 2 and not main.startswith("table a: "):
        return text, data
    before, *inputs = re.split(r"^input ", head, flags=re.M)
    names = [body.split("\n", 1)[0] for body in inputs]
    head = before
    for name, body in zip(names, inputs):
        body = re.sub(rf"\b({'|'.join(names)})\[", r"\1_[", body.split("\n", 1)[1])
        head += f"input {name}_\n{body}"
    if way == 1:
        for name, body in zip(names, inputs):
            columns = sorted((line.split(" : ")[0].split() for line in body.splitlines() if " : " in line), key=len)  # Those without a role come first.
            head += f"table {name}: each row of {name}_\n  keep all\n  sort by {columns[0][-1]} down\n"
        text = head + mark + main
    else:
        text = (f"{head}table copy(T): each row of T\n  keep all\n{mark}table made({', '.join(names)}): {main.removeprefix('table a: ')}\n"
                f"table a = made({', '.join(f'copy({name}_)' for name in names)})")
    return text, {f"{name}_": rows for name, rows in data.items()}


def aggregate_differs(name: str, text: str, columns: tuple[str, ...], seed: int) -> str | None:
    """How they differ for an aggregate over random rows, or whether rows that come later change a result before them."""
    checked = check(text)
    data = series_for(columns, random.Random(seed), name in ("corr", "std", "mean", "median", "quantile"))
    if "weight:" in text:  # With negative weights large numbers can cancel each other, and floats lose their digits.
        weights = [None if value is None else abs(value) for value in data["du"].cast(pa.int64()).to_pylist()]
        data = data.set_column(data.column_names.index("du"), "du", pa.array(weights, pa.int64()).cast(pa.duration("ns")))
    other, tables = dressed(text, {"e": data}, seed % 3)
    if other != text and (found := compared(other, tables)):
        return f"{found} as\n{other}"
    want, got = answer(Reference, checked, data), answer(Compiler, checked, data)
    if isinstance(want, RunError) or isinstance(got, RunError):
        return None if isinstance(want, RunError) and isinstance(got, RunError) else f"only one fails: {want if isinstance(want, RunError) else got}"
    if name == "corr":  # A correlation of nothing is a rounding error away from zero.
        got = without_dust(got)
    if len(got) != len(want) or not all(map(same, got, want)):
        return f"Quixote gives {got} and the interpreter {want}"
    if "each row of e\n" in text and "hindsight" not in text:
        times = data["s"].cast(pa.int64()).to_pylist()
        early = [row for row, time in enumerate(times) if time <= sorted(times)[len(times) // 2]]
        before = answer(Compiler, checked, data.take(early))
        if name == "corr" and not isinstance(before, RunError):
            before = without_dust(before)
        if isinstance(before, RunError) or len(before) != len(early) or not all(map(same, before, [got[row] for row in early])):
            return f"without the later rows Quixote gives {before} instead of {[got[row] for row in early]}"
    return None


# Two windows in one table, next to each other and one inside the other

MOST = 2**63 - 1
WINDOWS = ["prior({0})", "prior({0}, 2)", "next({0})", "sum(history of {0})", "sum(last 2 rows of {0})", "sum(last up to 2 rows of {0})", "sum(last 1 s of {0})", "last(last 1 s of {0})", "sum(next 2 rows of {0})",
           "first(history of {0})", "last(history of {0})", "median(history of {0})", "decayed_mean(history of {0}, span: 3)", "decayed_mean(history of {0}, half_life: 2 s)", "rank({0} within k)", "place({0} within k)",
           "rank({0} within s)", "place({0} within s)", "place({0} down within all)", "sum({0} within k)", "first({0} within k)", "last({0} within all)", "rank(history of {0})", "place(last 3 rows of {0})",
           f"prior({{0}}, {MOST})", f"next({{0}}, {MOST})", f"sum(last up to {MOST} rows of {{0}})", f"sum(next {MOST} rows of {{0}})", f"median(last up to {MOST} rows of {{0}})", f"decayed_mean(history of {{0}}, span: {MOST})",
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
    "sorted": "table m: each row of e\n  keep v\n  sort by v down\n",
    "limited": "hindsight table m: each row of e\n  keep v\n  sort by v down\n  first 4 rows for each k\n",
}
GROUPED = ["first(v)", "last(v)", "sum(v)", "sum(distinct v)", "mean(distinct v)", "median(v)", "arg_max(v, s)", "arg_min(v, v)", "decayed_mean(v, half_life: 2 s)", "decayed_mean(v, span: 3)", "count(distinct v)",
           "last(v where v > 0)", "first(v / 2)", "max(v)", "std(v)"]
SPANS = ["1 s", "2562047 h", "100000 days", "100000 months", "2 h", "300 days", "1 day", "3 days", "1 month", "1 year"]
SPANNED = ["sum(last {1} of {0})", "sum(next {1} of {0})", "last(last {1} of {0})", "median(last {1} of {0})", "first(next {1} of {0})", "rank(last {1} of {0})", "count(next {1} of {0})", "min(last {1} of {0})"]
BY_AGE = ["decayed_mean(history of {0}, half_life: 1 h)", "decayed_mean(last 2 rows of {0}, half_life: 36 h)", "decayed_mean(history of {0} where {0} > 0, half_life: 24 h)", "decayed_mean({0} within k, half_life: 24 h)"]
SPLITS = ["m by k split when s - prior(s) > 1 s", "m by g = mod(v otherwise 0, 2) split when s - prior(s) > 0 s", "m by k split when v > prior(v)"]


# Rows of the table itself with a name, and lookups inside of what is made of them
NAMED = ["last 3 rows of this", "last up to 2 rows of this", "history of this", "next 2 rows of this", "this within k", "last 1 s of this", "next 2 s of this"]
OF_NAMED = ["sum(r.v)", "count(r where r.v > v)", "count(r)", "max(r.v - (v otherwise 0))", "sum(r.v * count(e as o where o.v > r.v))", "count(r where exists(e as o where o.v > r.v and o.k == k))",
            "sum(last(e of k before r.s).v)", "max(sum((e as o where o.v < r.v).v))", "count(r where r.v > prior(v))", "sum(first(e of k from r.s).v + r.v)", "count(r where not exists(e of k before r.s))", "median(r.v + count(e of k through r.s))",
            "1 if exists(r) else 0", "1 if exists(r where r.v > 1) else 0", "first(r).v", "last(r).v", "last(r.v)", "single(r).v"]
INSIDE = {
    "each group of e by k": ["sum(v * count(e as o where o.v > v))", "sum(v) + count(v where exists(e as o where o.v > v))", "max(last(e of k before s).v)", "sum(first(e as o where o.v == v).v)", "sum(distinct count(e as o where o.v < v))"],
    "one group of e": ["sum(v * count(e as o where o.v > v))", "max(sum((e as o where o.v < v).v))", "last(count(e of k through s))"],
    "each pair of e as a, e as b where a.k == b.k": ["count(e as o where o.v > a.v + b.v)", "last(e of (a.k) before b.s).v", "sum((e as o where o.v < a.v and o.v > b.v).v)", "a.v * count(e as o where exists(e as p where p.v > o.v + b.v))"],
    "each row of e, at from s through s + 1 s every 1 s": ["count(e as o where o.v > v and o.s <= at)", "sum((e of k through at).v)"],
    "each row of e": ["sum((e as o where o.k == k).v * count(e as p where p.v > v))", "sum(last(e as p where p.v > o.v).v)", "count(e as o where count(e as p where p.v > o.v) > 1)", "sum(count(e as o where o.v > v) within k)",
                      "max((e as o where last(e of (o.k) before o.s).v > 0).v)", "count(e as o where single(e as p where p.v == o.v and p.s == o.s) is present)", "prior(count(e as o where o.v > v))", "sum(last 2 rows of last(e of k before s).v)"],
}


# The same lookup in two tables of the same shape
TWINS = ["count({0} of k)", "last({0} of k before s).v", "first({0} of k from s).v", "first({0} as o where o.v > v).v", "sum(({0} as o where o.v > v).v)", "count({0} as o where o.v == v)", "median(({0} of k through s).v)",
         "1 if exists({0} as o where o.v > v) else 0", "max(({0} of k from s - 1 s through s).v)", "count({0} as o where o.k == k and o.v < v)", "count({0} as o where exists({0} as p where p.v > o.v + v))"]
# Groups that are the same in series and order
TIED_KEYS = ["k, w = mod(v otherwise 0, 3)", "w = mod(v otherwise 0, 3), k", "w = v", "k split when v > prior(v)"]
TIED_ROLES = ["", "  n = count()\n  order o = n\n", "  n = max(v)\n  let m = n otherwise 0\n  series q = mod(m, 2)\n  order o = n + m\n", "  order o = count()\n", "  series q = 0\n", "  series q = mod(k, 2)\n  order o = count() down\n", "  order o = min(v)\n", "  key one = max(v)\n  key two = count()\n  key three = min(v)\n"]
TIED = ["x = max(v)", "y = count()\n  x = prior(max(v))", "x = max(v)\n  first 2 rows", "x = count()\n  sort by x", "x = min(v)\n  sort by count() down\n  first 2 rows", "x = sum(last up to 2 rows of count())"]


def window_programs() -> list[str]:
    head = "input e\n  series k : int\n  time s : instant\n  v : int?\nhindsight table a: each row of e\n"
    beside = [f"{head}  y = {a.format('v')}\n  x = {b.format('v')}" for a in WINDOWS for b in WINDOWS]
    # The last digit of a mean that decays can differ, and so can what comes of comparing such means with each other.
    inside = [f"{head}  x = {b.format(a.format('v'))}" for a in WINDOWS for b in WINDOWS if not ("decayed" in a and b.startswith(("rank", "place", "first(e as o")))]
    spans = [f"{start}  y = rank(v within k)\n  x = {window.format('v', span)}" for start in (head, 'let NY = "America/New_York"\n' + head.replace(": instant", ": date in NY")) for window in SPANNED for span in SPANS]
    dates = 'let NY = "America/New_York"\n' + head.replace(": instant", ": date in NY")
    spans += [f"{dates}  x = {value.format('v')}" for value in BY_AGE]
    spans += [f"{dates.replace('each row of e', 'each group of e by k')}  x = {value}" for value in ("decayed_mean(v, half_life: 24 h)", "decayed_mean(v where v > 0, half_life: 24 h)")]
    plain = head[:head.index("hindsight")]
    over = [f"{plain}{made}hindsight table a: each row of m\n  x = {window.format('v').replace('(e ', '(m ')}" for made in MADE.values() for window in WINDOWS]
    groups = [f"{plain}{before}table a: each group of {source} by k\n  y = {a}\n  x = {b}" for source, before in (("e", ""), ("m", MADE["ranked"])) for a in GROUPED for b in GROUPED]
    groups += [f"{plain}{made}hindsight table a: each group of {split}\n  x = {value}" for made in MADE.values() for split in ("m by k", *SPLITS) for value in GROUPED]
    named = [f"{head}  let r = {line}\n  x = {value}" for line in NAMED for value in [*OF_NAMED, *(f"{one} + {other}" for one in OF_NAMED[:4] for other in OF_NAMED[4:12])]]
    look = [f"{plain}hindsight table a: {rows}\n  x = {value}" for rows, values in INSIDE.items() for value in values]
    tied = [f"{plain}hindsight table a: each group of e by {keys}\n{role}  {line}" for keys in TIED_KEYS for role in TIED_ROLES for line in TIED]
    two = plain + plain.replace("input e", "input f")
    twins = [f"{two}hindsight table a: each row of e\n  x = ({value.format('e')} otherwise -1) * 100 + ({value.format('f')} otherwise -1)" for value in TWINS]
    twins += [f"{two}table copy(T): each row of T\n  keep all\ntable per(T): each group of T by k\n  v = sum(v)\nhindsight table made(A, B, E): each row of E\n"
              f"  x = ({value.format('A')} otherwise -1) * 100 + ({value.format('B')} otherwise -1)\ntable a = made({use}(e), {use}(f), e)" for use in ("copy", "per") for value in (TWINS if use == "copy" else ["{0}[k].v", "count({0} as o where o.v > v)"])]
    return twins + beside + inside + spans + over + groups + named + look + tied


def windows_differ(text: str, seed: int) -> str | None:
    """How the backends differ for a program with several windows, over rows of which many have the same time."""
    pick = random.Random(f"{seed} {text}")  # Other data for each program.
    rows = [(k, s) for k in (1, 2) for s in sorted(pick.randrange(3) for _ in range(pick.randrange(1, 6)))]
    pick.shuffle(rows)
    early = [False] * len(rows)
    if ": date" in text:
        first = pick.choice([dt.date(2026, 2, 27), dt.date(1, 1, 1), dt.date(9999, 12, 29)])
        times = pa.array([first + dt.timedelta(days=s) for _, s in rows], pa.date32())
        if pick.random() < .3:  # Some rows lie outside of the years that time zones have, and hardly any of them takes part.
            early, outside = [pick.random() < .4 for _ in rows], pick.choice([dt.date(1950, 1, 1), dt.date(2230, 1, 1)])
            times = pa.array([(outside if sooner else dt.date(2026, 2, 27)) + dt.timedelta(days=s) for sooner, (_, s) in zip(early, rows)], pa.date32())
    else:
        first = pick.choice([1_772_442_000 * 10**9, 1_772_442_000 * 10**9, -2**63, 2**63 - 1 - 2 * 10**9])
        times = pa.array([first + s * 10**9 for _, s in rows], pa.timestamp("ns", "UTC"))
    data = pa.table({"k": pa.array([k for k, _ in rows], pa.int64()), "s": times,
                     "v": pa.array([None if pick.random() < (.95 if sooner else .15) else pick.randrange(-9, 10) for sooner in early], pa.int64())})
    tables = {"e": data, "f": data.set_column(2, "v", pa.array([pick.randrange(-9, 10) for _ in rows], pa.int64()))} if "\ninput f\n" in text else {"e": data}
    return compared(*dressed(text, tables, seed % 4), seed % 4 == 3)


# Lookups in another table

CUTS = ["", " through {0}", " before {0}", " from {0}", " from {0} - 1 h through {0}", " from {0} - 24 h before {0}", " after {0} before {0} + 2 h", " known by ts", " from {0} - 48 h known by ts", " through {0} - 1 h known by ts", " before {0} known by ts", " from {0} - 24 h before {0} known by ts", " known by ts last 2 rows", " through {0} last up to 2 rows", " last 3 rows", " last up to 2 rows", f" last up to {MOST} rows", " from {0} - 2562047 h"]
FOUND = ["count({0})", "sum({0}.v)", "first({0}.v)", "last({0}.v)", "max({0}.v)", "decayed_mean({0}.v, half_life: 3 h)", "decayed_mean({0}.v, span: 3)", "median({0}.v)", "last({0}).v", "first({0}).v", "max({0}.v + 1)", "last({0}.v * 2)", "count({0} where {0}.v + 1 > 3)",
         "1 if exists({0}) else 0", "single({0}).v", "1 if single({0}) is present else 0", "sum({0}.v + prior(w))", "sum(prior({0}.v + w))", "count({0} where prior({0}.v) > 2)", "sum({0}.v * count(last 2 rows of w))",
         "sum({0}.v) + sum({0}.z)", "sum({0}.v) + count({0} where {0}.z > 40)", "last({0}).z", "sum({0}.v) + count({0} where exists(u as p where p.id > {0}.v))"]
TESTS = ["", " where o.v != 3", " where o.v > w", " where o.j == k and o.v < 5", " where o.v + 1 > 3", " where o.v * w > 3", " where o.v < 9 and o.v + w > 3"]


def lookup_programs() -> list[str]:
    """Aggregates and picked rows of a table whose time is an instant or a day, known at once or later."""
    found = []
    for time, delays in (("instant", (None, "1 h", "36 h")), ("date in NY", (None, "2 h"))):
        for delay, rows, cut, test in itertools.product(delays, ("q of k as o", "q as o"), CUTS, TESTS):
            me = "ts" if time == "instant" else "date(ts, NY)"
            if time != "instant":
                cut = cut.replace("1 h", "1 day").replace("24 h", "2 days").replace("48 h", "2 days").replace("2 h", "1 day")
            head = (f'let NY = "America/New_York"\ninput e\n  series k : int\n  time ts : instant\n  w : int\ninput u\n  key id : int\n  n : int\ninput q\n  series j : int\n  time at : {time}\n'
                    f"{f'  known at + {delay}' + chr(10) if delay else ''}  v : int\n  define z = u[v].n\nhindsight table a: each row of e\n  let r = {rows}{cut.format(me)}{test}\n  x = ")
            # The README names one limit: an argument that fails counts on Quixote also in a window that is not full.
            found += [head + function.format("r") for function in FOUND if not (cut.endswith("last 2 rows") and any(sign in function for sign in "+*"))]
            wide = head[:head.index("  let r = ")].removesuffix("\n")
            found += [f"{wide} where {test_}({rows}{cut.format(me)}{test})\n  x = w" for test_ in ("exists", "not exists")]
            if rows == "q as o" and cut == "":
                pairs = head[:head.index("table a: ")] + "table a: each pair of e as a, q as o where "
                found += [pairs + conditions + "\n  x = o.v" for conditions in ("a.k == o.j and o.v + 1 > 3", "o.v + 1 > 3 and a.k == o.j", "o.v + a.w > 3", "o.v < 9 and a.w * o.v > 3", "o.v + 1 > 3\n  where a.k == o.j")]
    return found


def shown(table: pa.Table) -> dict:
    return {name: results(table.select([name]).rename_columns(["x"])) for name in table.column_names}


def lookups_differ(text: str, seed: int) -> str | None:
    pick = random.Random(f"{seed} {text}")  # Other data for each program.
    hour = HOUR
    # Around both changes of the clock in New York, and at both ends of what an instant can be.
    start = pick.choice([1_772_780_400 * 10**9, 1_793_340_000 * 10**9, -2**63, 2**63 - 1 - 80 * hour]) if "date in NY" not in text else pick.choice([1_772_780_400 * 10**9, 1_793_340_000 * 10**9, -HOUR * 40, 7_258_118_400 * 10**9 - 40 * HOUR])  # And at both ends of the time zones

    def moments(count: int) -> list[int]:
        return [start + pick.choice([0, 1, hour, pick.randrange(80) * hour, pick.randrange(80 * hour)]) for _ in range(count)]

    ours, theirs = moments(pick.randrange(1, 6)), moments(pick.randrange(8))
    values = [*range(8), 2**63 - 1] if pick.random() < .3 else range(8)
    if "date in NY" in text:
        kind, theirs = pa.date32(), [dt.date(1970, 1, 1) + dt.timedelta(days=at // (24 * hour)) for at in theirs]
    else:
        kind = pa.timestamp("ns", "UTC")
    data = {"e": pa.table({"k": pa.array([pick.randrange(1, 3) for _ in ours], pa.int64()), "ts": pa.array(ours, pa.timestamp("ns", "UTC")), "w": pa.array([pick.randrange(8) for _ in ours], pa.int64())}),
            "u": pa.table({"id": pa.array([1, 2, 4, 5, 7], pa.int64()), "n": pa.array([10, 20, 40, 50, 70], pa.int64())}),
            "q": pa.table({"j": pa.array([pick.randrange(1, 3) for _ in theirs], pa.int64()), "at": pa.array(theirs, kind), "v": pa.array([pick.choice(values) for _ in theirs], pa.int64())})}
    found = compared(*dressed(text, data, seed % 4), seed % 4 == 3)
    return f"{found} for {shown(data['e'])} and {shown(data['q'])}" if found else None


# Errors: every place of a program where a value can stand, with values that are an error for some rows

FAILING = ["int({0}f)", "TYPED", "{0}p * {1}q", "prior({0}i)", "{0}i + 1", "round({0}d, 1)", "decimal({0}f, 3, 1)", "floor({0}f)", "year({0}day + 1 month)", "{0}i * {0}i", "sum(history of i)", "int(decimal({0}f, 4, 1))"]
PLACES = {
    "row": ["x = {x}", "x = {x} if b else 0", "x = 1 if b else {x}", "x = j otherwise {x}", "x = {x} otherwise 1", "x = ({x}) is missing", "x = prior({x})", "x = next({x}) if b else 0", "x = sum(last 2 rows of {x})",
            "x = sum(last up to 2 rows of {x} where b)", "x = count(history of j where {x} > 1)", "x = count(history of j where b and {x} > 1)", "x = max({x} within k)", "x = count(j within {x})", "x = rank({x} within k)",
            "x = b and {x} > 1", "x = b or {x} > 1", "x = w and {x} > 1", "x = w or {x} > 1", "x = {x} > 1 and b", "x = not ({x} > 1)", "x = least({x}, 1)", "x = {x} in (1, j)", "x = {x} same as j", "let p = {x}\n  x = p if b else 0",
            "let p = {x}\n  x = 1", "y = {x}\n  x = 1", "y = {x}\n  x = y if b else 0", "x = 1\n  sort by {x}", "x = 1\n  having {x} > 1", "x = 1\n  having b\n  having {x} > 1", "x = 1\n  having b and {x} > 1",
            "x = 1\n  having w and {x} > 1", "x = {x}\n  having b", "x = 1\n  expect {x} > -100", "key kk = {x}\n  x = 1", "order o = {x}\n  x = 1", "x = first(e as o where o.i == {x}).i", "x = u[{x}].v", "x = u[{x}].v if b else 0",
            "x = count(u as o where o.id < {x})", "x = decayed_mean(history of {x}, span: 3)", "x = first(last 2 s of {x})", "x = median({x} within k)"],
    "where": ["where {x} > 1", "where b and {x} > 1", "where b\n  where {x} > 1", "where {x} > 1 and b", "where {x} > 1\n  where b", "where w and {x} > 1", "where b or {x} > 1", "where w or {x} > 1", "where exists(u as o where o.id == {x})",
              "where b and exists(u as o where o.id < {x})"],
    "other": ["x = count(e as o where o.k == k and {x} > 1)", "x = count(e as o where {x} > 1 and o.k == k)", "x = count(e as o where o.w and {x} > 1)", "x = first(e as o where o.b and {x} > 1).i",
              "let r = e of k as o through s\n  x = sum(r.j where {x} > 1)", "let r = e of k as o before s last 2 rows\n  x = max({x})", "let r = e as o where o.k == k\n  x = max({x})",
              "let r = e as o where o.k == k\n  x = max({x} where r.b)", "let r = e of k as o from s - 1 s through s\n  x = max({x})", "x = single(e as o where o.j == i).i", "x = single(e as o where o.j == i and o.b).i if b else 0",
              "x = 1 if exists(e as o where o.k != k and {x} > 1) else 0", "x = 1 if b and not exists(e as o where {x} > 1) else 0"],
    "group": ["each group of e by k\n  x = sum({x})", "each group of e by k\n  x = max({x} where b)", "each group of e by k\n  x = count(j where b and {x} > 1)", "each group of e by k\n  x = 1 if count() > 2 else max({x})",
              "each group of e by k\n  x = sum(distinct {x})", "each group of e by k, g = {x}\n  x = count()", "each group of e by k split when {x} > 1\n  x = count()", "each group of e by k split when b and {x} > 1\n  x = count()",
              "each group of e by k\n  where b and {x} > 1\n  x = count()", "each group of e by k\n  y = max({x})\n  x = count()\n  having x > 1", "each group of e by k\n  x = count()\n  having max({x}) > 1", "one group of e\n  x = last({x})",
              "one group of e\n  x = arg_max(j, {x})", "one group of e\n  x = mean({x}, weight: j)", "one group of e\n  x = corr({x}, f)"],
    "pair": ["each pair of e as a, e as b where a.k == b.k and {x} > 1\n  x = a.i", "each pair of e as a, e as b where {x} > 1 and a.k == b.k\n  x = a.i", "each pair of e as a, e as b where a.k == b.k and a.b and {x} > b.i\n  x = a.i",
             "each pair of e as a, e as b where a.w and a.s == b.s and {x} > 1\n  x = a.i", "each pair of e as a, e as b where a.k == b.k\n  x = {x}"],
    "points": ["each row of e, at from s through s + i * 1 s every 1 s\n  x = i"],
}


def error_programs() -> list[str]:
    head = 'let NY = "America/New_York"\ninput u\n  key id : int\n  v : int\ninput e\n  series k : int\n  time s : instant\n  i : int\n  j : int?\n  f : float\n  d : decimal(4, 2)\n  p : decimal(30, 2)\n  q : decimal(30, 2)\n  b : bool\n  w : bool?\n  day : date\n'
    found = []
    for name in FAILING:
        if name == "TYPED":  # A column with a type of its own
            found.append(f"{head}hindsight table a: each row of e\n  x : decimal(4, 1) = i")
            continue
        here, there = name.format("", ""), name.format("o.", "")
        found += [f"{head}hindsight table a: each row of e\n  {place.format(x=here)}" for place in PLACES["row"]]
        found += [f"{head}hindsight table a: each row of e\n  {place.format(x=here)}\n  x = {end}" for place in PLACES["where"] for end in ("i", "prior(j)")]
        found += [f"{head}hindsight table a: each row of e\n  {place.format(x=name.format('r.', '') if 'let r' in place else there)}" for place in PLACES["other"]]
        found += [f"{head}hindsight table a: {place.format(x=here)}" for place in PLACES["group"]]
        found += [f"{head}hindsight table a: {place.format(x=name.format('a.', 'b.'))}" for place in PLACES["pair"]]
        found.append(f"{head}hindsight table m: each row of e\n  keep k, b\n  y = {here}\nhindsight table a: each row of m\n  x = 1")
        found.append(f"{head}hindsight table m: each row of e\n  keep b\n  y = {here}\nhindsight table a: each row of m where b\n  x = y")
    return found + [f"{head}hindsight table a: {place}" for place in PLACES["points"]]


def errors_differ(text: str, seed: int) -> str | None:
    """Whether the backends fail for the same data, and give the same rows for all others."""
    pick = random.Random(f"{seed} {text}")
    rows = sorted((pick.randrange(1, 3), pick.randrange(4)) for _ in range(pick.randrange(1, 6)))
    rare = pick.choice([0, .15, .15, .4])  # How often a value is one that has no result.
    large, sides = Decimal("4611686018427387904000.00"), [pick.choice([0, 0, 1, 2]) for _ in rows]

    def one(good: list, bad: list):
        return pick.choice(bad if pick.random() < rare else good)
    data = {"e": pa.table({
        "k": pa.array([k for k, _ in rows], pa.int64()), "s": pa.array([1_772_442_000 * 10**9 + s * 10**9 for _, s in rows], pa.timestamp("ns", "UTC")),
        "i": pa.array([one([0, 1, 2, 3], [2**63 - 1, 2**62]) for _ in rows], pa.int64()), "j": pa.array([one([1, 2, 5], [None]) for _ in rows], pa.int64()),
        "f": pa.array([one([1.0, 2.0, 7.0], [1.5, math.nan, 1e30]) for _ in rows]), "d": pa.array([one([Decimal("1.25"), Decimal("-3.50")], [Decimal("99.99")]) for _ in rows], pa.decimal128(4, 2)),
        # Both are large only in different rows, so that p * q has no room if they are from two of them.
        "p": pa.array([large if side == 1 else Decimal("2.00") for side in sides], pa.decimal128(30, 2)), "q": pa.array([large if side == 2 else Decimal("-1.50") for side in sides], pa.decimal128(30, 2)),
        "b": pa.array([pick.random() < .6 for _ in rows]), "w": pa.array([pick.choice([True, True, False, None]) for _ in rows], pa.bool_()),
        "day": pa.array([one([dt.date(2026, 1, 31), dt.date(2026, 2, 1)], [dt.date(9999, 12, 5)]) for _ in rows], pa.date32())}),
        "u": pa.table({"id": pa.array([1, 2, 3, 7], pa.int64()), "v": pa.array([10, 20, 30, 70], pa.int64())})}
    return compared(*dressed(text, data, seed % 4), seed % 4 == 3)


def turned(left: qe.Query, right: qe.Query, left_on: list[str], right_on: list[str], how: str, near: qe.Expr | None) -> qe.Query:
    """A join that gives its rows in the opposite order, as one that goes to disk may do."""
    joined = left.join(right, left_on=left_on, right_on=right_on, how=how, filter=near)
    return joined.window(qe.row_number().alias("turned#")).sort("turned#", descending=True).select(*(f.name for f in joined.schema.fields))


class Moving(Compiler):
    """On a session that has written to disk before, so that it expects joins to move rows."""

    def written(self) -> int:
        return 1


def compared(text: str, data: dict[str, pa.Table], turn: bool = False) -> str | None:
    """How they differ, under conditions that depend on the program and the data. With `turn` every join by keys gives its rows in
    the opposite order."""
    checked = check(text)
    given, session, words = drawn(random.Random(f"{text} {data} {turn}"), checked, data)
    try:
        with unittest.mock.patch("sancho.compile.join_rows", turned) if turn else contextlib.nullcontext():
            got = answer(Moving if turn else Compiler, checked, given, session=session)
        want = answer(Reference, checked, data)
    except Unsupported:
        return None
    if isinstance(want, RunError) or isinstance(got, RunError):
        return None if isinstance(want, RunError) and isinstance(got, RunError) else (
            f"only {'the interpreter' if isinstance(want, RunError) else 'Quixote'} fails: {want if isinstance(want, RunError) else got} with {words}")
    got, want = map(without_dust, (got, want))
    return None if len(got) == len(want) and all(map(same, got, want)) else f"Quixote gives {got} and the interpreter {want} with {words}"


# Numbers of two types that have to find each other

KEYS = {
    "int": (pa.int64(), [0, 1, 2, 2**53, 2**53 + 1, -3, 2**63 - 1]), "decimal(6, 2)": (pa.decimal128(6, 2), [Decimal(x) for x in ("0.00", "1.00", "0.10", "2.50", "-3.00", "0.50")]),
    "decimal(8, 3)": (pa.decimal128(8, 3), [Decimal(x) for x in ("1.000", "0.100", "2.500", "2.505", "-3.000")]), "decimal(38, 38)": (pa.decimal128(38, 38), [Decimal(x) for x in ("0.1", "0.5", "0")]),
    "decimal(38, 20)": (pa.decimal128(38, 20), [Decimal(x) for x in ("9007199254740992", "9007199254740993", "9007199254740992.5", "1", "0.1")]),
    "decimal(38, 0)": (pa.decimal128(38, 0), [Decimal(x) for x in ("1", "9007199254740993", "9223372036854775807", "99999999999999999999999999999999999999", "0")]),
    "float": (pa.float64(), [0.0, 1.0, 0.1, 0.5, 2.5, 2.0**53, 2.0**63, 1e38, -3.0, math.nan, math.inf]),
}
MATCHES = ["each pair of e as a, q as b where a.x == b.y\n  r = a.id * 100 + b.id", "each pair of e as a, q as b where a.x same as b.y\n  r = a.id * 100 + b.id", "each pair of e as a, q as b where a.x < b.y\n  r = a.id * 100 + b.id",
           "each row of e\n  r = count(q as o where o.y == x)", "each row of e\n  r = count(q as o where o.y same as x)", "each row of e\n  r = count(q as o where o.y >= x)", "each row of e where exists(q as o where o.y == x)\n  r = id",
           "each row of e where not exists(q as o where o.y == x)\n  r = id", "each row of e\n  r = first(q as o where o.y == x).id", "each row of e\n  r = u[x].id2", "each row of e\n  r = count(p of x)", "each row of e\n  r = last(p of x).id"]


def key_programs() -> list[str]:
    found = []
    for (one, other), place, missing in itertools.product(itertools.product(KEYS, KEYS), MATCHES, ("", "?")):
        inputs = f"input e\n  key id : int\n  x : {one}{missing}\ninput q\n  key id : int\n  y : {other}{missing}\ninput u\n  key y : {other}\n  id2 : int\ninput p\n  series y : {other}\n  order id : int\n"
        found.append(f"{inputs}hindsight table a: {place}")
    return found


def keys_differ(text: str, seed: int) -> str | None:
    pick = random.Random(f"{seed} {text}")
    kinds = [line.split(" : ")[1].removesuffix("?") for line in text.splitlines() if line.startswith(("  x : ", "  y : "))]
    missing = " : " + kinds[0] + "?" in text

    def column(kind: str, count: int, sure: bool = False) -> pa.Array:
        return pa.array([None if missing and not sure and pick.random() < .2 else pick.choice(KEYS[kind][1]) for _ in range(count)], KEYS[kind][0])
    ids = lambda count: pa.array(range(count), pa.int64())
    own = list(dict.fromkeys(KEYS[kinds[1]][1]))
    data = {"e": pa.table({"id": ids(6), "x": column(kinds[0], 6)}), "q": pa.table({"id": ids(8), "y": column(kinds[1], 8)}),
            "u": pa.table({"y": pa.array(own, KEYS[kinds[1]][0]), "id2": ids(len(own))}), "p": pa.table({"y": column(kinds[1], 8, True), "id": ids(8)})}
    text, tables = dressed(text, data, seed % 4)
    checked = check(text)
    with unittest.mock.patch("sancho.compile.join_rows", turned) if seed % 4 == 3 else contextlib.nullcontext():
        want, got = (backend(checked, tables).run("a")["r"].to_pylist() for backend in (Reference, Moving))
    return None if want == got else f"Quixote gives {got} and the interpreter {want} for {data['e']['x'].to_pylist()} and {data['q']['y'].to_pylist()}"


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
    for programs, compare in ((window_programs(), windows_differ), (lookup_programs(), lookups_differ), (error_programs(), errors_differ), (key_programs(), keys_differ)):
        for text in filter(lambda text: accepts((text, ())), programs[part::parts]):
            for seed in range(4):
                count += 1
                if found := compare(text, seed):
                    print(f"{text}\n    {found}")
                    break
    print(f"{count} checks")


if __name__ == "__main__":
    main()
