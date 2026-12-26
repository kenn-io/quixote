# Sancho

**Experimental.** The language and its Python functions can still change in every part. Sancho is not in the Quixote packages:
it runs from this folder.

A query language for time series and tables, on Quixote. A program says what one row of each table is, and what each
column is. Before it runs, it is checked: names, types, missing values, and that no row uses what was not known yet.

```
use "market.sancho"

table fills: each row of trades where regular
  let quote = last(quotes of sym from ts - 1 min through ts)
  keep size
  paid = 2 * abs(price - quote.mid) / quote.mid * 10_000

table costs: each group of fills by sym
  fills = count(paid)
  paid  = mean(fills.paid, weight: size)
  sort by fills down, sym
```

This asks what traders paid against the middle of the quote of the moment, for each symbol. It is
[`bench/programs/02_spread_paid.sancho`](bench/programs/02_spread_paid.sancho), and
[`market.sancho`](bench/programs/market.sancho) has the inputs and what the programs share.

## Try it

Make a small day of trades and quotes, and ask something of it:

```
uv run --no-project --with numpy --with pyarrow python -m sancho.bench.ticks ticks --symbols 500 --quotes 10_000_000
python -m sancho check   sancho/bench/programs/02_spread_paid.sancho
python -m sancho run     sancho/bench/programs/02_spread_paid.sancho --data ticks
python -m sancho explain sancho/bench/programs/02_spread_paid.sancho --data ticks
```

`check` shows for each table what a row is, when it is known, and which columns can be missing. For your own data write
an `input` for each table, and put `NAME.parquet`, or a folder `NAME` with Parquet files, for each into one folder.
From Python: `sancho.run("fills.sancho", {"trades": table, "quotes": "quotes/*.parquet"})`.

## Three ways to look into another table

| | Gives |
|---|---|
| `customer[custkey]` | one row or none, by its key |
| `quotes of sym from ts - 5 s through ts` | many rows: one series, cut by time |
| `orders as o where o.custkey == custkey` | many rows, by any condition |

Many rows go into an aggregate, or into `first`, `last`, `single`, `exists`. Along the table itself look `prior(x)`,
`next(x)`, `mean(last 20 rows of x)`, `sum(last 5 min of x)`, `history of x`, and `rank(x within day)`.

## Nothing from the future

A row of a table with a time may use only what is known at that time. This is refused:

```
table a: each row of trades
  busy = last(fives of sym through ts).volume

busy is not known yet when its row is (at ts): it uses rows of fives that can become known up to 5 min after this row
    cut the rows at the time of this row, or write `hindsight busy = …` if that is meant
```

A bar of five minutes that began before `ts` may still be open. `last(fives of sym known by ts)` takes the last one
that is complete. `hindsight` marks what is meant to look ahead, such as the label of a study, and the mark goes with it.

## Write it once

```
input lineitem
  …
  define order    = orders[orderkey]
  define net      = price * (1 - discount)
  measure revenue = sum(net)

table by_region: each group of lineitem by region = order.buyer.nation.region.name
  keep revenue
  europe = revenue(where order.buyer.nation.name == "FRANCE")
```

- `define` names a value or a row that belongs to each row of a table, `measure` a value of many of its rows. A measure
  works for a group, a window and any other rows: `runup.vwap`.
- A table can have parameters: `table bars(T, width): each group of T by sym, start = floor(ts, width)`, and then
  `table minutes = bars(trades, 1 min)`.
- `function zscore(x, n) = (x - mean(last n rows of x)) / std(last n rows of x)` works on every value.
- `use "market.sancho"` takes the names of another file, `use bars, zscore from "library.sancho"` only some.

## What is here

| | |
|---|---|
| [`SPECIFICATION.md`](SPECIFICATION.md) | what every program means, which programs look ahead, and the grammar |
| `syntax.py`, `check.py`, `functions.py`, `known.py`, `zones.py` | reading and checking |
| `core.py` | the small core that every program is written out into |
| `reference.py` | an interpreter that follows the definition step by step, slow and simple |
| `compile.py`, `scalar.py`, `numeric.py` | from the core to Quixote plans |
| `errors.py` | when a program is an error, for those plans |
| `examples/` | 66 programs with the same question in SQL: time series, TPC-H, and the patterns of SELECT |
| `bench/` | made-up ticks, ten questions about them, and the comparison with DuckDB |

The tests run every example on the interpreter and on Quixote, and compare both with DuckDB. Random programs compare the
two with each other. So does a sample of every function and aggregate with every combination of types, of all pairs of
windows, of all kinds of lookups, of numbers of all types that have to find each other, and of errors in every place where
a value can stand; `python -m sancho.tests.every_function` runs all of them. Another test changes all data after a random
moment and looks whether something changed that was known before.

## Not yet

- Quixote divides, computes `mean`, `median`, `std`, `corr` and the like, and multiplies a duration by a float, after it has turned
  whole numbers and decimals into floats. Whole numbers beyond 2^53 and decimals with more than 15 digits lose their last
  digits there. `std` and `corr` need the squares of numbers, which floats hold only for sizes between about 10^-150 and
  10^150. The interpreter does all of this exactly.
- The last digits of a sum of floats can differ from run to run on Quixote, because it adds in parallel. The interpreter
  adds exactly. A sum or a mean is infinite there if a part of the sum goes beyond 10^308, also if the whole does not. The last digit of a `decayed_mean` can differ between the two, and so can a sort or `rank` by it.
- `upper` and `lower` change only the letters A to Z on Quixote.
- Quixote refuses these forms so far, with an `Unsupported` that says why. `sancho.run(…, reference=True)` runs them all on
  the interpreter:
  - `prior`, `next` or a window over a value that also reads a row of another table, such as `sum(prior(q.x + y))`
  - a row of the table itself that is picked with a condition or with `single`, such as `first(r where r.x > 1).y` for
    `let r = last 5 rows of this`. `exists` and all aggregates work.
  - the first or last row of a window of months back. Aggregates of such a window work.
  - `mod` of decimals that together need more than 38 digits, and `decimal(x, 38, n)` of a float with n above 21
  - `text(…)` of an instant, a duration or a time of day
  - `replace` with a text that is not constant, and `instant(…)` with a time of day that is not constant
  - a half-life that is not a whole number of microseconds
  - a column with a time of day in a Parquet file or a Quixote query. In an Arrow table it works.
  - an input with several files of which only some have a column, also if the program does not use it
- An input that comes sorted is sorted again for windows.
