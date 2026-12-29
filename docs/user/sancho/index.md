---
type: Guide
title: "Sancho"
description: "Ask questions about time series and tables, with a check that no row uses what was not known yet."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-29T08:00:00Z" }
---

# Sancho

**Experimental.** The language and its calls can still change in every release,
and today only a [first part of it](#what-works-today) runs.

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
lines ask which symbol paid the most:

```sancho hl_lines="17-21"
--8<-- "examples/sancho/costs.sancho"
```

```text
--8<-- "examples/sancho/costs.txt"
```

`count()` counts the rows of a group, and `count(over)` those in which `over` is not
missing.

## Nothing from the future

Leave out `through ts`, and the program asks for the last quote of the whole day. For
a trade in the morning that is a quote from the evening, which nobody knew yet:

```sancho
--8<-- "examples/sancho/future.sancho"
```

Sancho refuses this program before it reads a row, and says what to write:

```text
--8<-- "examples/sancho/future.txt"
```

Every message has a line and a column. Most have a second line with the repair.

`through ts` counts a quote that has the very same time as the trade. Write
`before ts` if you do not want that.

Sancho takes your word for the `time` of an input, and it cannot look into a view in SQL.
[What to watch there](reference.md#not-supported-yet) is in the reference.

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

## What works today

- Inputs with columns of the types `bool`, `int`, `float`, `text` and `instant`
- A row for each row of a table, for each group, or one for the whole table
- The last row of an input up to the time of the current row
- `+`, `-` and `*` where one side is a `float`
- `count`, `min` and `max`

Sums and means, filters, bars of five minutes, windows such as the last 20 rows, lookups
by key, totals over the rows of another table, and sorting come next. Functions of your
own, sessions, unions and pairs of rows come later. Until then the message for them ends
with `is not supported yet`.

The [reference](reference.md) has every rule on one page, also for an agent that
writes programs.
