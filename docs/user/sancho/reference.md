---
type: Reference
title: "Sancho reference"
description: "Every rule of the query language Sancho as it runs today: grammar, types, functions, calls and errors."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-29T08:00:00Z" }
---

# Sancho reference

**Experimental.** This page has the whole of what runs today. What it does not
mention is refused, most often with a message that ends with `is not supported yet`
([list](#not-supported-yet)). For an introduction, read [Sancho](index.md).

!!! note "Not in the latest release yet"

    Release 0.6.0 has no `session.sancho`. To use Sancho today,
    [build Quixote from source](../installation.md#python-from-source).

A complete program, and its result on the tables of the introduction:

```sancho
--8<-- "examples/sancho/costs.sancho"
```

```text
--8<-- "examples/sancho/costs.txt"
```

## Lines and names

- A program is a list of declarations: first every `input`, then every `table`, or
  mixed. Each can use only what stands above it. The last `table` is the result. A
  program needs at least one.
- A declaration begins in the first column. Its lines are indented by two or three
  spaces. A line that is indented by four or more continues the line above. Tabs are
  refused.
- `--` begins a comment, which goes to the end of the line. Empty lines mean nothing.
- A name has letters `a` to `z` and `A` to `Z`, digits and `_`, and does not begin with
  a digit. Upper and lower case are different, also for the columns of your data. There
  are no quoted names, so a column with a space in its name needs a view.
- These words cannot be names: `and or not if else otherwise is in like from after before
  through where within all of as true false missing present this`. Any other word can be
  the name of a column: `last = max(ts)` is fine.

## Inputs

The name behind `input` is that of a table or view of the session. Roles are not needed for
a program that only counts or calculates. List the columns that the program
needs, in any order. The table can have more, and those are not read.

### Types

A column fits a type if every value of its data type has the same value there. Nothing
is rounded or converted from text.

| Type | Columns that fit | In the result |
| --- | --- | --- |
| `bool` | BOOLEAN | `bool` |
| `int` | whole numbers of 8 to 64 bits, signed or not | `int64` |
| `float` | DOUBLE, FLOAT, whole numbers of up to 32 bits | `double` |
| `text` | VARCHAR | `string` |
| `instant` | TIMESTAMP with a time zone, of any unit and in any zone | `timestamp[ns, tz=UTC]` |

- **A BIGINT is an `int`.** Beside a `float` it can be used as it is, as in `price * size`. Between
  two ints, write `float(size)`.
- **A DECIMAL, a DATE or a TIMESTAMP without a zone fits no type yet.** Make a view first:
  `CAST(price AS DOUBLE)` for a price, `ts AT TIME ZONE 'UTC'` for a time that is UTC, and
  `ts AT TIME ZONE 'America/New_York'` for one that is local. Do not cast a time to
  `TIMESTAMP WITH TIME ZONE`: that cuts nanoseconds off, and a trade could then find a quote
  that came just after it.
- **`?` behind a type says that values can be missing**, as in `int?`. Without it, a missing
  value is an error when the program runs, but only if the result needs that column.
- An `int` above 9223372036854775807 and an instant outside of the years 1677 to 2262 are
  errors too.

### Roles

| Role | Meaning | Rules |
| --- | --- | --- |
| `series` | The rows with the same value belong together, such as the trades of one symbol. | One or more columns. Values can be missing. |
| `time` | Orders the rows of a series, and says when each one was known. | One column of the type `instant`, without `?`. |
| `key` | No two rows have the same values here. | One or more columns, without `?`. |

A role stands in front of a column, or on a line of its own below it. Such a line can name
several columns, and a column can have several roles:

```sancho
--8<-- "examples/sancho/roles.sancho"
```

## Tables

| Header | One row for |
| --- | --- |
| `table t: each row of s` | each row of `s` |
| `table t: each group of s by a, b` | each combination of `a` and `b` in `s`. Rows in which a key is missing are one group. |
| `table t: one group of s` | the whole of `s`, also if it has no rows |

`s` is an input or a table above. The keys behind `by` are columns of `s`.

**Columns that are there by themselves.** A table with `each row of s` has the key, the
series and the time of `s`, and they keep their roles. A table with `each group of s by a, b`
has `a` and `b`, which are its key. If one of them is the time of `s`, it is the time here
too, and the others are the series. These columns stand first. Do not define a column with
one of their names. **Every other column of the source is left out**, unless you `keep` it or
define a column from it.

**The order of the rows** is by series, then by time. A table without both is ordered by the
keys behind `by`, or stays in the order of its source. Rows that are equal in this stay in the
order of the source. Missing values come last.

### Lines of a table

| Line | Meaning | Where |
| --- | --- | --- |
| `name = value` | A column of the result. | every table |
| `let name = value` | A helper. It is no column. | every table |
| `let name = last(…)` | A name for a row of another table. `name.column` is a value. | `each row of` |
| `keep a, b` | Takes columns over from the source. | `each row of` |
| `keep all` | All columns of the source that this table does not define itself. | `each row of` |
| `keep all except a, b` | The same without some. | `each row of` |

**What a name means.** First a line above in the same table, then a column of the source. So
in its own line a name means the column of the source, and below it the new one:

```sancho
--8<-- "examples/sancho/names.sancho"
```

```text
--8<-- "examples/sancho/names.txt"
```

`trades.price` is the column of the source in any case. No name can be defined twice in
one table. `keep price` together with `price = …` is refused, `keep all` with `price = …` is not.
The columns of the result stand in the order of the lines. A column with a line of its own stands
there, and not at the place of `keep all`.

## Look into another table

`last(T of k through ts)` is the last row of the input `T` whose series is `k`, up to the time
`ts`. It is one row or none, so a lookup never changes the number of rows.

A table can look into its own source:

```sancho
--8<-- "examples/sancho/before.sancho"
```

```text
--8<-- "examples/sancho/before.txt"
```

- **`through ts`** counts a row with exactly this time, **`before ts`** does not. One of them
  is needed. If several rows have the last time, the one that comes last in the source is taken.
- **The time** has to be the time of the current table itself, by its name. Another one, such as
  one minute earlier, is not supported yet.
- **`T`** is an input with a `series` and a `time`. The current table needs a time as well.
- **`k`** is a value with the type of the series, often the column of the same name. If `T` has
  several series, write all of them in their order: `last(quotes of (sym, venue) through ts)`. A
  fixed value is fine too: `last(quotes of (sym, "NYSE") through ts)`.
- **A column of the row** always has a type with `?`, because there may be no such row.
- If `k` is missing, nothing is found. `k` and the series of `T` cannot both have a `?` yet.

## Values

| | Examples |
| --- | --- |
| `int` | `100`, `10_000`, `-3` |
| `float` | `1.5e0`, `2e-3`. A number such as `0.5` or `100` beside a float is a float too. Without a float beside it, `0.5` is refused: write `0.5e0`. |
| `text` | `"AAPL"`. Inside, write `\"`, `\\` and `\n`. |
| `bool` | `true`, `false` |

**Operators**, from strong to weak: `.` for a column, a minus sign, `*`, then `+` and `-`. Use
brackets for another order.

- `+`, `-` and `*` need a `float` on one side, and give a `float`. An `int` on the other side
  becomes the nearest float. For two ints write `float(a) * b`. No calculation gives an `int`
  yet. A minus sign is for floats, and for numbers that are written out.
- Two numbers that are written out need this too: `price * (1 - 0.25)` is refused, because
  nothing in the brackets is a float yet. Write `price * 0.75`, or `price * (1 - 0.25e0)`.
- If a side is missing, the result is missing. So the result has a `?` if a side has one.
- There is no error for a result that is too large. It is infinite, as in IEEE 754.

## Functions

| Function | Type of the result | Missing values |
| --- | --- | --- |
| `count()` | `int` | counts every row |
| `count(x)` | `int` | counts the rows in which `x` is not missing |
| `min(x)`, `max(x)` | the type of `x` | skipped. Missing if no value is left. |
| `float(x)` | `float`, the nearest one to an `int` or `float` | stays missing |

- There are no sums and means yet. Take them from a [view in SQL](#not-supported-yet).
- `count`, `min` and `max` go over the rows of a group, so they stand only in tables with
  `each group of` or `one group of`. `x` can be calculated: `max(price * 2)`. It cannot use a
  line above in the same table.
- `min` and `max` work for every type. `false` is less than `true`, texts are compared by their
  characters, and `NaN` is the largest number.
- The type of `min(x)` and `max(x)` has a `?` if `x` has one. In `one group of` it always has
  one, because the source can be empty.
- In a table of groups, a column of the source needs one of these functions, unless it stands
  behind `by`. Results can be combined: `range = max(price) - min(price)`.
- To count the rows in which `x` is missing, write `float(count()) - float(count(x))`.
- To count different values, make a table with a row for each, and count its rows. A table of
  groups needs no lines, because it has its keys:

  ```sancho
  --8<-- "examples/sancho/different.sancho"
  ```

  ```text
  --8<-- "examples/sancho/different.txt"
  ```

## Run a program

| From | Call | Gives |
| --- | --- | --- |
| Python | `session.sancho(program, tables=None)` | a lazy `Query`, as `session.sql` does |
| C++ | `session.Sancho(program, tables)` | a `quixote::Query` |
| ADBC | statement option `quixote.statement.language` = `sancho`, then the program as the query | the Arrow stream of the result |

`tables` maps names to sources for this call only, and its names come before those of the
session. A program has no parameters yet. A column of the result whose type has no `?` is
marked as not nullable in the Arrow schema.

In Python a mistake in the program is a `ValueError`, data of another type a `TypeError`, and a
part of the language that does not run yet a `NotImplementedError`. Names and types are checked
before any data is read. Only a value that the type does not allow is found while the query
runs.

## Errors and what to do

A message names the line and the column, both counted from 1, and often has a second line with
the repair.

| Message | Repair |
| --- | --- |
| `this takes rows of 'quotes' that come later than the row itself` | Add `through ts` or `before ts` to the lookup. |
| `'quotes' is a table with many rows` | Pick one: `last(quotes of sym through ts).mid`. |
| `this is a row, and one value is needed` | Write a column behind it: `last(…).mid`. |
| `'quote' is a row` | Write a column of it: `quote.mid`. |
| `'price' has many values in a group` | Use `max(price)` or `min(price)`, or put `price` behind `by`. |
| `` `keep` is for a table of rows `` | In a group, write a function: `price = max(price)`. |
| `an aggregate inside of another one` | Make a table for the inner one, and a second table on top of it. |
| `'price' can be the column of trades or the 'price' above` | Write `trades.price`, or give the line above another name. |
| `there is no 'prise' here` | The second line lists the names that are there. An `input` has only the columns that it lists, and a table those that it keeps or defines. |
| `there is no table 'trade' above` | A table can use only what stands above it. |
| `there is no table 'typo'` | The session has no such table. Register it, or pass it in `tables`. |
| `the table 'data' has no column 'Small'` | The second line lists the names in the data. Upper and lower case count. |
| `'x' is already defined in this table` | Choose another name. |
| `'sym' is already a column of this table` | The key, the series and the time are there by themselves. Leave the line out. |
| `'sym' has a role in 'trades', so it is always kept` | Leave it out behind `except`. |
| `'quotes.sym' is text, and this is float` | Behind `of` stands the value of the series, such as `sym`. |
| `the series of 'quotes' are sym, and here are 2 values` | Give one value for each series, in their order. |
| `data.word is a utf8 in the data, which is no int` | Declare the type that the data has, or convert it in a view. |
| `wide.e is a uint64 in the data, which is no float` | Declare it as `int`, and write `float(e)` where you calculate. |
| `data.local is a timestamp(us), which names no moment without its time zone` | Use a view with `local AT TIME ZONE 'UTC'` if the time is UTC, or `local AT TIME ZONE 'America/New_York'` if it is local there. |
| `a value of numbers.y is missing, and its type allows none` | Write a `?` behind the type in the `input`. |
| `arithmetic without a float is not supported yet` | Write `float(size) * 2`. Between two numbers, write one with an exponent: `1 - 0.25e0`. |
| `a tab` | Indent with spaces. |

## Not supported yet

These belong to the language, and the message for them ends with `is not supported yet`:

- **Types:** `decimal`, `date`, `time_of_day`, lengths of time such as `5 min`, and dates and
  times that are written out
- **Operators:** `/`, `^`, comparisons, `and`, `or`, `not`, `if … else`, `is missing`,
  `otherwise`, `in`, `like`
- **Lines:** `where`, `having`, `sort by`, `first n rows`, `keep only`, `hindsight`, `known`,
  `expect`, `define`, `measure`
- **Declarations:** `let`, `parameter`, `function` and `use` outside of a table
- **Functions:** `sum`, `mean` and all others that the table above does not have. `last(price)`
  of a group is one of them.
- **Tables:** calculated group keys such as `floor(ts, 5 min)`, sessions, pairs, several sources
- **Lookups:** into a table that is no input, by key, several rows at once, and with another time
  than that of the current table
- **Windows:** `prior`, `next`, `last 20 rows of`, `within`

**Until then, do that part in [SQL](../sql.md).** A view can filter, divide, average, or round a
time down before the program reads it:

```python
session.execute("CREATE VIEW large AS SELECT * FROM trades WHERE size >= 200")
session.execute("CREATE VIEW hourly AS SELECT sym, ts, date_trunc('hour', ts) AS hour, price FROM trades")
session.execute("CREATE VIEW means AS SELECT sym, avg(price) AS mean_price FROM trades GROUP BY sym")
```

The program then has `input large`, and so on. Two other questions need a view today: the last
row of each series, and a value of the whole group beside each row, such as the largest price of
the symbol. For the other direction, such as sorting,
`session.register("result", session.sancho(program))` lets SQL read the result.

**Sancho cannot look into a view.** There, "nothing from the future" is up to you:

- A rounded time is for `by`, as in `each group of hourly by sym, hour`. The `time` of the input
  stays `ts`. With `time hour`, a trade at 14:30 could find one of 14:36.
- The total of an hour is known at the end of the hour. If a lookup is to find it, its time is
  `date_trunc('hour', ts) + INTERVAL 1 HOUR`.
- A value of a whole group, such as the largest price of the symbol, has the later trades in it
  too. Beside a single trade it tells the future.

## Grammar

`nl` is the end of a line together with the lines that continue it.

```text
program  = declaration { declaration } ;                  at least one table
declaration = input | table ;

input    = "input" name nl { inputline nl } ;
inputline = [ role ] name ":" type | role name { "," name } ;
role     = "key" | "series" | "time" ;
type     = ( "bool" | "int" | "float" | "text" | "instant" ) [ "?" ] ;

table    = "table" name ":" header nl { line nl } ;
header   = "each" "row" "of" name
         | "each" "group" "of" name "by" name { "," name }
         | "one" "group" "of" name ;
line     = "let" name "=" ( value | row )
         | name "=" value
         | "keep" name { "," name }
         | "keep" "all" [ "except" name { "," name } ] ;

value    = product { ( "+" | "-" ) product } ;
product  = unary { "*" unary } ;
unary    = "-" unary | primary ;
primary  = number | text | "true" | "false" | name | name "." name | row "." name
         | function "(" [ value ] ")" | "(" value ")" ;
function = "count" | "min" | "max" | "float" ;
row      = "last" "(" name "of" ( value | "(" value { "," value } ")" ) ( "through" | "before" ) name ")" ;

name     = letter { letter | digit | "_" } ;
number   = digit { digit | "_" } [ "." digit { digit } ] [ ( "e" | "E" ) [ "+" | "-" ] digit { digit } ] ;
text     = '"' { character | '\"' | '\\' | '\n' } '"' ;
```
