"""Definitions, measures, tables with parameters, sizes with a name, and files."""
import re
from pathlib import Path

import pytest

from sancho.check import check
from sancho.core import fingerprint
from sancho.syntax import SanchoError

EXAMPLES = Path(__file__).parent.parent / "examples"

MARKET = """
input trades
  series sym : text
  time ts : instant
  price : float
  size : int
  define notional = price * size
  measure volume = sum(size)
  measure vwap = sum(notional) / volume
  measure big = sum(size where size > 100)

input quotes
  series sym : text
  time ts : instant
  bid : float
  ask : float
  define mid = (bid + ask) / 2

input nation
  key id : int
  name : text
input customer
  key id : int
  nation_id : int
  define nation = nation[nation_id]
input orders
  key id : int
  customer_id : int
  day : date
  define buyer = customer[customer_id]
  define active = true
input items
  key id : int
  order_id : int
  price : decimal(12, 2)
  discount : decimal(4, 2)
  define order = orders[order_id]
  define net = price * (1 - discount)
  measure revenue = sum(net)
  measure average = revenue / count(distinct order_id)
"""
BARS = """
table bars(T, width, value = price): each group of T by sym, start = floor(ts, width)
  open  = first(value)
  close = last(value)
"""


def table(program, name="a"):
    return check(MARKET + program).names[name]


def same(program, written_out, *columns, name="a"):
    """Whether columns of two tables have the same meaning."""
    def meaning(text):
        checked = check(MARKET + text)
        names = {str(table.number): table.name for table in checked.tables.values()}  # Each program numbers its tables anew.
        return {column: re.sub(r"(?<=rows\()\d+", lambda found: names[found[0]], fingerprint(value)) for column, value in checked.names[name].equations}
    left, right = meaning(program), meaning(written_out)
    for column in columns:
        assert left[column] == right[column]


def refused(program, reason):
    with pytest.raises(SanchoError) as error:
        check(MARKET + program)
    assert reason in str(error.value)
    return error.value


@pytest.mark.parametrize("path", sorted(EXAMPLES.glob("*/*.sancho")), ids=lambda path: f"{path.parent.name}/{path.stem}")
def test_examples_are_accepted(path):
    check(path.read_text(), str(path))


def test_a_measure_works_at_every_grain():
    same("table a: each group of trades by sym\n  keep volume, vwap",
         "table a: each group of trades by sym\n  volume = sum(size)\n  vwap = sum(price * size) / sum(size)", "volume", "vwap")
    run = "table a: each row of quotes\n  let r = trades of sym from ts - 5 min before ts\n  v = "
    same(run + "r.vwap", run + "sum(r.price * r.size) / sum(r.size)", "v")
    window = "table a: each row of trades\n  let w = last 20 rows of this\n  v = "
    same(window + "w.volume", window + "sum(last 20 rows of size)", "v")
    assert table(window + "w.volume").columns["v"].type.optional  # The first rows have no full window.


def test_a_condition_reaches_every_aggregate_of_a_measure():
    group = "table a: each group of items by order_id\n  v = "
    same(group + "average(where price > 5)",
         group + "sum(price * (1 - discount) where price > 5) / count(distinct order_id where price > 5)", "v")
    same("table a: each group of trades by sym\n  v = big(where price > 5)",
         "table a: each group of trades by sym\n  v = sum(size where price > 5 and size > 100)", "v")
    run = "table a: each row of quotes\n  let r = trades of sym before ts\n  v = "
    same(run + "r.vwap(where r.size > 100)",
         run + "sum(r.price * r.size where r.size > 100) / sum(r.size where r.size > 100)", "v")


def test_paths_go_through_definitions():
    program = "table a: each group of items by name = order.buyer.nation.name\n  keep revenue"
    written = "table a: each group of items by name = nation[customer[orders[order_id].customer_id].nation_id].name\n  revenue = sum(price * (1 - discount))"
    same(program, written, "revenue")
    assert str(table(program).columns["name"].type) == "text?"
    assert str(table("table a: each row of items\n  x = orders[order_id].active").columns["x"].type) == "bool?"  # No order, no answer.
    assert str(table("table a: each row of items where order is present\n  x = order.day").columns["x"].type) == "date?"


def test_measures_do_not_nest():
    error = refused("table a: each group of trades by sym\n  x = sum(volume)", "volume already aggregates many rows of trades")
    assert "each group of trades by" in error.hint
    refused("table b: each row of trades\n  keep all\n  measure one = sum(size)\n  measure two = sum(one)", "already aggregates")
    refused("table a: each row of quotes\n  let r = trades of sym before ts\n  x = sum(r.volume)", "already aggregates these rows")
    refused("table a: each row of trades\n  x = volume", "already aggregates many rows")


def test_a_definition_does_not_look_at_neighbors():
    refused("table a: each row of trades\n  keep all\n  define change = price - prior(price)", "next to its own")
    refused("table a: each row of trades\n  keep all\n  measure m = mean(last 5 rows of price)", "next to its own")
    refused("table a: each row of trades\n  keep all\n  define total = sum(price)", "a `define` is for one")
    refused("table a: each row of trades\n  keep all\n  measure m = price", "a measure is for many rows")


def test_keep_all_passes_on_what_is_unchanged():
    kept = table("table a: each row of trades\n  keep all")
    assert set(kept.definitions) == {"notional", "volume", "vwap", "big"}
    changed = table("table a: each row of trades\n  keep all except price\n  price = 0")
    assert set(changed.definitions) == {"volume", "big"}
    refused("table a: each row of trades\n  keep all\n  define volume = 1", "already has 'volume'")


def test_look_ahead_is_seen_through_definitions():
    program = ("table f: each row of trades\n  hindsight label = next(price)\n  define target = label otherwise 0\n"
               "table a: each row of f\n  y = last(f of sym through ts).target")
    refused(program, "marked `hindsight`")
    refused("table a: each row of quotes\n  x = (trades of sym from ts through ts + 1 min).vwap", "not known yet")


def test_a_table_with_parameters_is_the_table_written_out():
    written = "table a: each group of trades by sym, start = floor(ts, 1 min)\n  open = first(price)\n  close = last(price)"
    same(BARS + "table a = bars(trades, 1 min)", written, "open", "close")
    assert table(BARS + "table a = bars(trades, 1 min)").delay == 60 * 10**9
    spread = table(BARS + "table a = bars(quotes, 1 h, value: ask - bid)")
    assert list(spread.columns) == ["sym", "start", "open", "close"]
    momentum = table(BARS + "table a: each row of bars(trades, 1 min)\n  gain = close / prior(close, 20) - 1")
    assert momentum.sources[0].name == "bars(trades, 1 min)"


def test_an_argument_means_what_it_means_to_the_caller():
    body = "table f(T, v): each row of T\n  let price = 0\n  x = v\ntable a = f(trades, price)"
    assert str(table(body).columns["x"].type) == "float"  # The column of trades and not the helper.


def test_a_mistake_names_both_places():
    error = refused(BARS + "table a = bars(quotes, 1 min)", "there is no 'price' here")
    assert error.uses[0][0] == "bars" and "used in line" in str(error)
    refused(BARS + "table a = bars(trades)", "bars needs 'width'")
    refused(BARS + "table a = bars(trades, 1 min, wide: 3)", "no parameter 'wide'")
    refused(BARS + "table a: each row of bars\n  x = 1", "bars needs its parameters")


def test_sizes_can_have_a_name():
    program = "let days = 20\nfunction zscore(x, n) = (x - mean(last n rows of x)) / std(last n rows of x)\ntable a: each row of trades\n"
    same(program + "  z = zscore(price, days)", program + "  z = (price - mean(last 20 rows of price)) / std(last 20 rows of price)", "z")
    refused("table a: each row of trades\n  z = mean(last size rows of price)", "there is no constant 'size'")


def files(**texts):
    def load(path):
        if path not in texts:
            raise FileNotFoundError(2, "No such file or directory")
        return texts[path]
    return load


def test_files():
    load = files(market=MARKET, library='let _half = 0.5\nfunction middle(a, b) = (a + b) * _half\n' + BARS, loop='use "loop"')
    program = 'use "market"\nuse bars, middle from "library"\ntable a = bars(quotes, 1 min, middle(bid, ask))'
    assert list(check(program, None, load).names["a"].columns) == ["sym", "start", "open", "close"]
    for text, reason in [('use "nothing"', "cannot read nothing"), ('use _half from "library"', "has no '_half'"), ('use "loop"', "circle"),
                         ('use "market"\ntable trades: one group of quotes\n  n = count()', "comes from another file")]:
        with pytest.raises(SanchoError, match=reason):
            check(text, None, load)
