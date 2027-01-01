---
type: Reference
title: "Errors and diagnostics"
description: "Sancho error messages, check_sancho diagnostic fields, and how to fix each mistake."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-31T08:45:00Z" }
---

# Errors and diagnostics

**Experimental.** Sancho checks names, types, missing values, and look-ahead rules before reading a row. Each message names the line and column (counted from 1) and often adds a second line with the repair. Value errors—such as integer overflow, a duplicate lookup key, or a missing value in a non-nullable input column—are reported when the query runs, with the line of the program.

In Python, a mistake in the program raises `ValueError`, an incompatible input column type raises `TypeError`, and an unimplemented feature raises `NotImplementedError`.

## Check a program as data

Call `session.check_sancho(program, params=None, tables=None, files=None)` in Python, or `session.CheckSancho(...)` in C++, to check a program without running it. It returns an empty list if `sancho` would accept the program, or a list with the first mistake as a structured record. Empty tables with schemas are enough ([example](index.md#find-mistakes-before-there-are-data)).

| Field | Meaning |
| --- | --- |
| `kind` | `invalid`; `type`, if the data have another type; or `not_supported` |
| `file` | The name of the [file](reuse.md#files) that has the mistake, or `None` for the program itself. |
| `line`, `column`, `end_line`, `end_column` | The span, counted from 1 in characters. The end stands past the last character. |
| `message`, `hint` | What is wrong, and what to write. `hint` can be empty. |
| `uses` | When the error lies inside a [user-defined function](reuse.md#user-defined-functions), [definition](reuse.md#definitions-and-measures), or [table with parameters](reuse.md#tables-with-parameters), a list of call sites from innermost to the table. Each has `function`, `file` and the four position numbers. Otherwise empty. |

## Look-ahead and hindsight

| Message | How to fix |
| --- | --- |
| `'x' is not known yet when its row is (at ts): …` | The column would use later data; the rest of the message says which. Add a cut such as `through ts` or `known by ts`, or mark the column with `hindsight` if intended. See [Time series and windows](time.md). |
| `` `where` looks ahead `` | The row filter uses later data. Mark the whole table with `hindsight table`. |
| `which rows are the first is settled only at the end of the data` | Write `first 10 rows for each ts`, or mark the table with `hindsight table`. |
| `'result' has a time, but 'best' is complete only at the end of the data` | A table made from one marked `hindsight table` needs the mark as well, unless it has no time. |
| `'x' is known with its row and needs no `hindsight`` | Remove `hindsight`. |

## Missing values and conditions

A condition in `if` cannot be missing; ask `is present` / `is missing` first or supply a fallback with `otherwise`.

| Message | How to fix |
| --- | --- |
| `this condition can be missing, and then neither side is right` | An `if` condition cannot be missing. Ask `x is present` first, or write `(condition) otherwise false`. |
| `` `otherwise` can be read in two ways here `` | Add parentheses around the part you mean; the second line shows both readings. |
| `this is never missing, so `otherwise` has nothing to do` | Remove `otherwise`. |
| `both sides are the same value` | `size > size` says nothing, also if one side has another name by `let`. In a window both are of the row in the window. To compare that row with the current one, give the rows a name: `let near = trades of sym after ts - 30 s through ts`, and `count(near where near.size > size)`. For whether a value is there write `price is present`. |
| `comparisons cannot be chained` | Write `x from a before b` instead of `a <= x < b`. |
| `'=' defines a name` | Compare with `==`. |
| `nothing equals missing` | Ask `x is missing` or use `same as`. |
| `after `is` stands `missing` or `present`` | Write `is missing` or `is present` (there is no `is null` or `is not`). |
| `a value of numbers.y is missing, and its type allows none` | Add `?` after the type in the `input` declaration (`float?`). |
| `numbers.y has no value in the data, and its type allows none to be missing` | The same. With `float?` the column can also be empty as a whole, whatever type the file or the table gives it then. |

## Types, numbers, and times

| Message | How to fix |
| --- | --- |
| `int and text cannot be compared` | Compare values of one kind, or convert with [`int`](functions.md#int) / [`text`](functions.md#text). |
| `an int is compared with a float, and not every int is one` | Wrap the `int` column in `float(size)`. |
| `a decimal and a float have no exact result together` | Wrap the `decimal` column in `float(x)`. |
| `integer overflow: a result of * does not fit into an int` | Compute with `float(x)` or `decimal(x, 38, 0)`. |
| `trips.took is a duration(us) in the data, which is no int` | Declare it as `took : duration`. `took / 1 s` is the number of seconds. |
| `where a day begins depends on the time zone` | Add the zone: `floor(ts, 1 day, "America/New_York")`. |
| `instant + period has no meaning` | Add a duration (`ts + 24 h`), or add days to `date(ts, zone)`. |
| `data.word is a utf8 in the data, which is no int` | Declare the actual column type, or convert it in a SQL view. |
| `wide.e is a uint64 in the data, which is no float` | Declare it as `int`, and write `float(e)` where you compute. |
| `data.local is a timestamp(us), which names no moment without its time zone` | Wrap in a SQL view with `local AT TIME ZONE 'UTC'` (or the local zone). |

## Groups, windows, and ordering

| Message | How to fix |
| --- | --- |
| `'price' has many values in a group` | Aggregate it (`max(price)`, `last(price)`), or add `price` behind `by`. |
| `` `mean` needs many rows `` | Give a window (`mean(last 20 rows of price)`, `mean(history of price)`), or compute in a group table. |
| `the rows of 'result' have no order` | `prior`, `next`, and rolling windows need a `time` column in the input. |
| `` `where` chooses the rows of the groups, so it stands above the lines that calculate `` | Move `where` above the column lines. To filter finished groups, use `having` or a second table. |
| `` `where` chooses the rows, so it cannot look at other rows yet `` | Compute the window column first, then filter with `having` or a `where` in a table below. |
| `an aggregate inside of another one` | Put the inner aggregate in one table and the outer one in a second table below it. |
| `this line comes too late` | Put column lines first, then `having`, `sort by`, `first`, `keep only` in that order. |
| `` `keep` is for a table of rows, or for measures `` | In a group table, compute a column with an aggregate: `price = max(price)`. |
| `the keys 'a' and 'b' are both times` | Write `time` before the group key that should order the groups. |

## Lookups and keys

| Message | How to fix |
| --- | --- |
| `'quotes' is a table with many rows` | Pick one row with `last(quotes of sym through ts).bid`, or aggregate over many rows. |
| `this is a row, and one value is needed` | Read a column of the row: `last(…).bid`. |
| `'quote' is a row` | Read a column of it: `quote.bid`. |
| `these are many rows, and one value is needed` | Aggregate them: `max(past.size)`. |
| `'q' was found for a whole group, and this is about each of its rows` | Put the lookup inside the aggregate, or multiply outside: `sum(size) * q.bid`. |
| `'t' is a row of another table, and `prior`, `next` and windows go along the rows of this one` | Compute the window column on that other table first, then look up that column. |
| `'customers' has no key` | Mark the column with `key` in the `input` declaration. |
| `'customers' has several rows with this key` | Remove duplicate keys in the data, or use `last(…)` if there is a `time`. |
| `'quotes.sym' is text, and this is float` | Behind `of`, pass a value matching the series column type. |
| `the series of 'quotes' are sym, and here are 2 values` | Pass one value per series column, in order. For a column that is no series write `quotes of sym as q through ts where q.venue == venue`. |

## Functions, definitions, and parameters

| Message | How to fix |
| --- | --- |
| `there is no 'price' in the function `f`` | Pass it as a parameter: `function f(x, price) = …`. |
| `'vwap' is a measure, and needs many rows` | Use it in a group table, or on named rows: `let near = trades of …`, then `near.vwap`. |
| `only a measure takes a condition` | Put `where` inside an aggregate function: `max(near.price where near.size > 1)`. |
| `'trades' defines it, and 'fills' hands on only what it has all columns for` | Use `keep all` in `fills`, or define the formula again there. |
| `'limit' is a value above and also a column of 'quotes'` | Inside a table with parameters, write `T.limit` for the column or rename the outer value. |
| `there is no 'price' in 'quotes' above` | The template parameter's default column does not exist in this table; pass an argument such as `value: bid`. |
| `there is no file 'library/bars.sancho'` | Give its text in `files`, under exactly this name. The second line lists the names that are there. |
| `there is no 'wide' in library/bars.sancho` | The second line lists what the file declares. |
| `'vwap' comes from library/prices.sancho already` | In one file a name means one thing. Rename your own, or take only one of both. |
| `a file that others use has no `parameter`` | Make it a parameter of the function or the table that needs it. |
| `the program needs values for its parameters: 'least', 'most'` | Pass them in `params`, or add defaults in the program. |

## Names, inputs, and syntax

| Message | How to fix |
| --- | --- |
| `'price' can be the column of trades or the 'price' above` | Write `trades.price`, or give the line above another name. |
| `'size' is that of the current row here, and 'quotes' has 'size' as well` | A condition or an argument about rows of `quotes` says nothing about them. Write `q.size` for theirs, or `trades.size` for the current row ([more](reference.md#where-in-four-places)). |
| `there is no 'prise' here` | The second line lists available names. An `input` exposes only declared columns, and a table exposes only what it keeps or defines. |
| `there is no table 'trade' above` | A table can only read inputs and tables declared above it. |
| `there is no table 'typo'` | Register the table in the session, or pass it in `tables`. |
| `the table 'data' has no column 'Small'` | The second line lists actual column names; case matters. |
| `'x' is already defined in this table` | Pick a different column name. |
| `'sym' is already a column of this table` | Keys, series, and time columns stay automatically; remove the extra line. |
| `'sym' has a role in 'trades', so it is always kept` | Remove it from `keep all except …`. |
| `Sancho error at line 2, column 1: a tab` (hint: `indent with spaces`) | Indent with two or three spaces instead of tabs. |
