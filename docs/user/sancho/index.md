---
type: Guide
title: "Sancho"
description: "Ask questions about time series and tables, with a check that no row uses what was not known yet."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-29T08:00:00Z" }
---

# Sancho

**Experimental.** The language and its calls can still change in every release.

!!! note "Not in the latest release yet"

    Release 0.6.0 has no `session.sancho`. To use Sancho today,
    [build Quixote from source](../installation.md#python-from-source).

Sancho is a query language for time series and tables. A program is a list of
tables. For each table you say what one row of it is, and then you give each column
a value.

Before a program runs, Sancho checks its names, types and missing values. It also
checks that no row uses what was not known yet at its time. In a study of prices or
sensors this mistake is easy to make and hard to see, because the result only looks
too good. SQL cannot warn you about it.

Use Sancho for questions that depend on time. For everything else, use
[SQL](../sql.md). Both read the same tables.

## From a question to an answer

Here are some trades, and the prices at which others offered to buy (`bid`) and to
sell (`ask`):

| Trade | At | Price | Size |
| --- | --- | ---: | ---: |
| AAPL | 14:30:10 | 180.25 | 100 |
| AAPL | 14:31:40 | 180.25 | 300 |
| AAPL | 14:35:20 | 181.25 | 200 |
| AAPL | 14:36:10 | 180.75 | 150 |
| MSFT | 14:30:15 | 420.25 | 50 |
| MSFT | 14:35:30 | 420.75 | 250 |

| Quote | At | Bid | Ask |
| --- | --- | ---: | ---: |
| AAPL | 14:30:05 | 180.00 | 180.25 |
| AAPL | 14:31:35 | 180.25 | 180.50 |
| AAPL | 14:35:15 | 180.75 | 181.00 |
| AAPL | 14:36:25 | 181.00 | 181.25 |
| MSFT | 14:30:20 | 420.00 | 420.50 |
| MSFT | 14:35:25 | 420.50 | 420.75 |

**How much more than the middle of the last quote did each trade pay?**

```sancho
--8<-- "examples/sancho/last_quote.sancho"
```

```text
--8<-- "examples/sancho/last_quote.txt"
```

Read the program from top to bottom:

- **`input`** names a table that you have, and the columns that you need from it.
  `series sym` says that the rows of one symbol belong together. `time ts` puts them
  in order, and says when each row was known.
- **`table fills: each row of trades`** makes one row for each trade. That number
  never changes: looking something up cannot multiply or drop rows, as a join can.
- **`last(quotes of sym through ts)`** is the last quote of the same symbol, up to and
  including the time of the trade. `let` gives it a name. It is no column of the result.
- **`keep`** takes columns over. `sym` and `ts` stay by themselves, because they are
  the series and the time.
- **`over`** is a new column. The first trade of MSFT came before the first quote, so
  there `over` is missing.

The second line of the output has the type of each column. The `?` in `float?` says
that values can be missing. Sancho finds that out before it reads any data.

### Build a table on a table

A table can use every table above it. The last one is the result. The marked
lines ask what this cost for each symbol:

```sancho hl_lines="18-22"
--8<-- "examples/sancho/costs.sancho"
```

```text
--8<-- "examples/sancho/costs.txt"
```

`count()` counts the rows of a group, and `count(over)` those in which `over` is not
missing. `sum` and `mean` leave out what is missing. `paid` multiplies by the size, so a
trade of 300 shares counts three times as much as one of 100.

### Make bars

A group can also go by a calculated value. `floor(ts, 5 min)` is the beginning of the five
minutes in which a trade happened:

```sancho
--8<-- "examples/sancho/bars.sancho"
```

```text
--8<-- "examples/sancho/bars.txt"
```

`first` and `last` go by the time of the trades. A name from a line above can be used
further down, as `volume` is for `vwap`. Five minutes without a trade have no bar.

### Look along the rows

Each trade can look back at those before it in its own series:

```sancho
--8<-- "examples/sancho/windows.sancho"
```

```text
--8<-- "examples/sancho/windows.txt"
```

- **`prior(price)`** is the price of the trade before, and missing for the first one.
- **`last 2 rows of price`** are this trade and the one before it. If there are not yet two,
  the mean is missing, so that nobody takes a mean of one value for a mean of two. Write
  `last up to 2 rows of price` to take what is there.
- **`history of price`** goes from the first trade to this one.
- **`last 5 min of size`** goes by time. The trade at 14:35:20 leaves out the one at 14:30:10.

### Choose rows, and ask for values that can be missing

```sancho
--8<-- "examples/sancho/conditions.sancho"
```

```text
--8<-- "examples/sancho/conditions.txt"
```

- **`where`** keeps the rows for which a condition is true, in the header or on a line of
  its own.
- **`where quote is present`** drops the trades without a quote. Below that line Sancho knows
  that there is one, so `side` cannot be missing. Without the question it refuses the `if`: with
  a missing price, neither "buyer" nor "seller" would be right.
- **`parameter`** is a value that the caller can replace, by name:
  `session.sancho(program, params={"least": 200})`.

## Nothing from the future

A bar has the time at which it begins, but its highest price is known only when it is over.
This program forgets that:

```sancho
--8<-- "examples/sancho/early_bar.sancho"
```

A trade at 14:31:40 would find the bar of 14:30, which also has the trades of the next three
minutes. In SQL the same join runs, and the result looks too good. Sancho refuses the program
before it reads a row, and says what to write:

```text
--8<-- "examples/sancho/early_bar.txt"
```

With `known by ts`, each trade gets the last bar that was over. If you want to know what came
later, for example to see how good a signal was, mark the column with the word `hindsight`.
[Time and look-ahead](time.md) explains both.

## Run a program

`session.sancho(program)` gives the same lazy query as `session.sql`. The inputs are
the tables and views of the session, so register a table under the name that stands
behind `input`. In ADBC, an option of the statement says that its text is Sancho.

```python
--8<-- "examples/sancho/connect.py"
```

In C++, call `session.Sancho(program)`. To pass tables for one call only, use
`tables={"trades": trades}` in Python, or the second argument in C++. A program only
reads: it never changes a table, and never opens a file.

### Find mistakes before there are data

`session.check_sancho(program)` returns the mistake as data, with its place and the repair, or an
empty list. The tables need no rows, so an editor or an agent can test a program first:

```python
--8<-- "examples/sancho/check.py"
```

```text
--8<-- "examples/sancho/check.txt"
```

## What it can do

- A row for each row of a table, for each group, or one for the whole table
- [Look into another table](reference.md#look-into-another-table): the last row up to a time, a
  row by its key, or a total over many rows
- [Look along the rows](reference.md#look-along-the-rows): the row before, the last 20 rows, the last
  5 minutes
- [Days, weeks and months](time.md#days-and-time-zones) of a time zone
- Conditions, and exact answers about values that can be missing
- [Functions](functions.md) for numbers, texts and times
- Sorting, and the first rows of a result

Functions of your own, sessions, unions and pairs of rows come later.

The [reference](reference.md) and the [functions](functions.md) have every rule, also for an agent
that writes programs.
