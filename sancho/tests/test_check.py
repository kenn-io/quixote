"""Programs that settle questions: appendix C of the specification, and what the messages say."""
import pytest

from sancho.check import check
from sancho.syntax import SanchoError

INPUTS = """
let NY = "America/New_York"
let JOHNS = "America/St_Johns"
input E
  series s : text
  time t : instant
  x : int
  y : int?
input daily
  series sym : text
  time date : date in NY
  close : float
input newfoundland
  series sym : text
  time date : date in JOHNS
  close : float
input tokyo
  series sym : text
  time d : date in "Asia/Tokyo"
  close : float
input trades
  series sym : text
  time ts : instant
  price : float
  size : int
input customer
  key id : int
  v : int
  salary : int?
input dates
  day : date
"""
BARS = "table bars: each group of trades by sym, start = floor(ts, 5 min)\n  close = last(price)\n"
ENDED = "table bars: each group of trades by sym, start = floor(ts, 5 min)\n  time end = start + 5 min\n  close = last(price)\n"

ACCEPTED = {
    "the close of an earlier day": "table a: each row of trades\n  x = last(daily of sym before date(ts, NY)).close",
    "a date that can come back, known later":
        "table a: each row of trades\n  known ts + 2 h\n  x = last(newfoundland of sym before date(ts, JOHNS)).close",
    "bars that are known": BARS + "table a: each row of trades\n  x = last(bars of sym known by ts).close",
    "bars with the time of their end": ENDED + "table a: each row of trades\n  x = last(bars of sym through ts).close",
    "a change since the row before": "table a: each row of daily\n  ret = close / prior(close) - 1",
    "a later row, marked": "table a: each row of daily\n  hindsight ret = next(close) / close - 1",
    "a pair at its later time":
        "table a: each pair of daily as a, daily as b\n  where a.date < b.date\n  time date = b.date\n  series sym = a.sym",
    "a mean with weights along a window": "table a: each row of trades\n  x = mean(last 20 rows of price, weight: size)",
    "a lookup by the time in the key":
        "table U: each group of E by s, t\n  v = sum(x)\ntable a: each row of E\n  z = U[s, t].v",
    "1 / n with its common type": "table a: each group of E by s\n  let n = count()\n  z = 1 / n if n > 0 else 0",
    "a condition that is asked first": "table a: each row of customer\n  z = \"low\" if salary is present and salary < 40 else \"mid\"",
    "a sum of no rows": "table a: one group of customer\n  where v > 100\n  z = sum(v)",
    "a value that was asked for": "table a: each row of E where y is present\n  z = prior(y) otherwise y\n  w : int = y",
}
REFUSED = {
    "an argument of a table that is given twice": ("table f(T, n): each row of T\n  x = v * n\ntable a = f(customer, n: 1, n: 5)", "'n' is given twice"),
    "two parameters of a function with one name": ("function f(x, x) = x + x\ntable a: each row of customer\n  y = f(v, 1)", "two parameters have the same name"),
    "a sum of two durations": ("table a: one group of E\n  z = sum(t - t, t - t)", "sum takes 1 value, not 2"),
    "the key among the columns that are left out": ("table a: each row of customer\n  keep all except id", "always in it"),
    "the last of distinct values": ("table a: one group of E\n  z = last(distinct x)", "does not go with last"),
    "a period where a value stands": ("table a: each row of customer\n  x = 1 day is present", "a period is no value"),
    "a period behind a condition": ("table a: each row of customer\n  x = 2026-01-31 + (1 day if v > 0 else 2 days)", "a period is no value"),
    "a sort by a period": ("table a: each row of customer\n  sort by 1 day", "a period is no value"),
    "a default that reads a table": ("parameter n : int? = customer[1].v\ntable a: each row of customer\n  x = n", "a constant reads no table"),
    "a constant that reads a table": ("let n = customer[1].v\ntable a: each row of customer\n  x = n", "a constant reads no table"),
    "a constant that counts a table": ("let n = count(customer as c)\ntable a: each row of customer\n  x = n", "count needs rows"),
    "the close of the same day": ("table a: each row of trades\n  x = last(daily of sym through date(ts, NY)).close", "known up to 25 h after"),
    "a date that can come back": ("table a: each row of trades\n  x = last(newfoundland of sym before date(ts, JOHNS)).close", "not known yet"),
    "bars that are not over": (BARS + "table a: each row of trades\n  x = last(bars of sym through ts).close", "known up to 5 min after"),
    "a delay that is too short": (BARS + "  known start\n", "known 5 min after its time"),
    "a later row": ("table a: each row of daily\n  ret = next(close) / close - 1", "`next` looks at a later row"),
    "sorting by a later row": ("table a: each row of daily\n  sort by next(close)", "`next` looks at a later row"),
    "the first rows by a marked name":
        ("table a: each row of E\n  hindsight tag = next(x)\n  sort by x\n  first 1 rows for each t, tag", "marked `hindsight`"),
    "the first row of all times": ("table a: each row of E\n  sort by x down\n  first 1 rows", "settled only at the end"),
    "a share of all times": ("table a: each row of E\n  share = x / sum(x within all)", "all times"),
    "a total of all times":
        ("table total: one group of daily\n  m = mean(close)\ntable a: each row of daily\n  r = close / total.m", "total is complete only at the end"),
    "a time out of a total":
        ("table total: each group of trades by sym\n  at = max(ts)\ntable a: each row of total\n  time t = at", "total is complete only at the end"),
    "a time that is an earlier one": ("table a: each row of daily where prior(date) is present\n  time d = prior(date)", "looks at other rows"),
    "an order made of a name for an earlier value": ("table a: each row of E\n  let p = prior(x)\n  order k = p otherwise 0", "looks at other rows"),
    "an order made of a column with an earlier value": ("table a: each row of E\n  p = prior(x) otherwise 0\n  order k = p + 1", "looks at other rows"),
    "an order made of a window with a name": ("table a: each row of E\n  let r = last 2 rows of this\n  order k = sum(r.x) otherwise 0", "looks at other rows"),
    "a year is at least one day": ("table a: each row of daily\n  x = last(daily of sym through date - 1 year + 372 days).close", "not known yet"),
    "a pair at its earlier time":
        ("table a: each pair of daily as a, daily as b\n  where a.date < b.date\n  time date = a.date\n  series sym = a.sym", "not later than the time"),
    "sessions without a mark":
        ("table a: each group of trades by sym split when ts - prior(ts) > 30 min\n  time start = first(ts)", "nothing says when a row"),
    "prior above where": ("table a: each row of daily\n  p = prior(close)\n  where close != 20", "not settled yet which rows"),
    "a name with two meanings": ("table a: each group of trades by sym\n  size = sum(size)\n  m = max(size)", "also a name above"),
    "a condition that can be missing": ("table a: each row of customer\n  z = \"low\" if salary < 40 else \"mid\"", "can be missing"),
    "a float as an int key": ("table a: each row of customer\n  z = customer[2e0].v", "found by int"),
    "p of another row":
        ("table a: each row of E\n  let p = prior(t)\n"
         "  z = prior(last(E of s through least(p, t + 5 s)).x) if p is present else 0", "not known yet"),
    "two runs in one aggregate":
        ("table a: each row of trades\n  let a = trades of sym through ts\n  let b = trades of sym before ts\n  z = corr(a.price, b.price)",
         "different rows"),
    "points from before the row is known":
        ("table a: each row of trades, tick from midnight(date(ts, NY), NY) through ts every 1 min\n  p = 1", "nothing says when a row"),
    "a condition is no cut": ("table a: each row of customer\n  time at = 2026-01-01T00:00Z\n  where exists(trades as r where r.price > 100)", "with time"),
    "rows of all times":
        ("table a: each row of trades\n  let p = this within sym\n  z = last(p).price", "all times"),
    "without of or as": ("table a: each row of trades\n  z = count(trades through ts)", "count needs many rows"),
    "a plain date has no end":
        ("table a: each row of trades\n  z = last(daily of sym through least(date(ts, NY) - 1 day, 2099-01-01)).close", "are cut by date"),
    "places are for rows": ("table a: each row of trades\n  z = place(distinct price within ts)", "distinct"),
    "days of two zones":
        ("table a: each pair of tokyo as a, daily as b\n  where a.d == b.date\n  time d = b.date\n  series sym = a.sym", "cannot be compared"),
    "a sort by a marked column": ("table a: each row of daily\n  hindsight nxt = next(close)\n  sort by nxt down", "shows the future"),
    "a mark that is not needed": ("table a: each row of daily\n  hindsight c = close", "needs no `hindsight`"),
    "a duration that does not fit a date": ("table a: each row of daily\n  z = mean(last 5 min of close)", "does not fit date"),
}


@pytest.mark.parametrize("name", ACCEPTED)
def test_accepted(name):
    check(INPUTS + ACCEPTED[name])


@pytest.mark.parametrize("name", REFUSED)
def test_refused(name):
    program, reason = REFUSED[name]
    with pytest.raises(SanchoError) as error:
        check(INPUTS + program)
    assert reason in error.value.message
    assert error.value.line > INPUTS.count("\n")


def column(program, name, table="a"):
    return str(check(INPUTS + program).tables[table].columns[name].type)


@pytest.mark.parametrize("expression, kind", [
    ("x / 2", "float"), ("x / x", "float?"), ("x * 0.05", "decimal(38, 2)"), ("x + 1", "int"), ("t - t", "duration"),
    ("prior(x)", "int?"), ("y otherwise 0", "int"), ("sum(history of x)", "int"), ("sum(last 5 rows of x)", "int?"),
    ("sum(last up to 5 rows of x)", "int"), ("mean(history of x)", "float?"), ("date(t, NY)", 'date in "America/New_York"'),
    ("least(y, 3)", "int"), ("x if y is present else 0.5", "decimal(20, 1)"), ("ln(x)", "float?"), ("rank(x within t)", "int"),
])
def test_types(expression, kind):
    assert column("table a: each row of E\n  z = " + expression, "z") == kind


def test_a_function_works_on_every_value():
    program = "function change(v) = v - prior(v)\ntable a: each row of E\n  z = change(x * 2)\n  w = change(change(x))"
    assert column(program, "z") == "int?"


def test_the_name_of_the_source_stays_usable_below_a_column_of_that_name():
    program = "table fills: each row of trades\n  keep price, size\ntable a: each group of fills by sym\n  fills = count()\n  price = mean(fills.price, weight: size)"
    assert column(program, "price") == "float?"


def test_messages_say_what_to_write():
    with pytest.raises(SanchoError, match="did you mean 'price'"):
        check(INPUTS + "table a: each row of trades\n  z = prices * 2")
    with pytest.raises(SanchoError, match=r"write `mean\(x\)`"):
        check(INPUTS + "table a: each row of trades\n  z = avg(price)")
