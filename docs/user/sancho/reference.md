---
type: Reference
title: "Sancho reference"
description: "Every rule of the query language Sancho as it runs today: grammar, types, tables, lookups, windows, calls and errors."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-29T08:00:00Z" }
---

# Sancho reference

**Experimental.** This page and the one with the [functions](functions.md) have the whole of what runs today.
What they do not mention is refused, most often with a message that ends with `is not supported yet`
([list](#not-supported-yet)). For an introduction, read [Sancho](index.md). For the rule against later data and
for days, read [Time and look-ahead](time.md).

A complete program, and its result on the tables of
[trades and quotes](time.md#trades-quotes-and-bars):

```sancho
--8<-- "examples/sancho/costs.sancho"
```

```text
--8<-- "examples/sancho/costs.txt"
```

## Lines and names

- A program is a list of declarations: `input` and `table`, and
  [`let` and `parameter`](#values-for-the-whole-program) for values that all tables can use, and
  [`function`](#functions-of-your-own) for calculations. Each can use only what stands above it. The last `table` is the result. A program needs
  at least one. [`define` and `measure`](#definitions-and-measures) name values of one input or table. `hindsight table` marks a table that [uses later data](time.md#look-at-what-came-later).
- A declaration begins in the first column. Its lines are indented by two or three
  spaces. A line that is indented by four or more continues the line above. Tabs are
  refused.
- `--` begins a comment, which goes to the end of the line. Empty lines mean nothing.
- A name has letters `a` to `z` and `A` to `Z`, digits and `_`, and does not begin with
  a digit. Upper and lower case are different, also for the columns of your data. There
  are no quoted names, so a column with a space in its name needs a view.
- These words cannot be names: `and or not if else otherwise is in like from after before
  through where within all of as true false missing present this`. Any other word can be
  the name of a column, also `known`, `rows` or the name of a function or a table: `last = max(ts)` is fine.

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
| `decimal(p, s)` | DECIMAL with at most `s` digits after the point and `p - s` before it. Whole numbers whose type has no more digits. | `decimal128(p, s)` |
| `float` | DOUBLE, FLOAT, whole numbers of up to 32 bits | `double` |
| `text` | VARCHAR | `string` |
| `instant` | TIMESTAMP with a time zone, of any unit and in any zone | `timestamp[ns, tz=UTC]` |
| `date` | DATE | `date32` |
| `date in "America/New_York"` | DATE. These are days of that place. | `date32` |
| `time_of_day` | TIME | `time64[ns]` |
| `duration` | none: declare the number, and write `size * 1 s` | none: divide by a unit, as in `gap / 1 s` |

- **A BIGINT is an `int`,** and no `float`, because not every one has the same value there.
  Beside a `float` it can be used as it is, as in `price * size`.
- **A TIMESTAMP without a zone fits no type,** because it names no moment. Make a view first:
  `ts AT TIME ZONE 'UTC'` for a time that is UTC, and `ts AT TIME ZONE 'America/New_York'` for one
  that is local. Do not cast a time to `TIMESTAMP WITH TIME ZONE`: that cuts nanoseconds off, and
  a trade could then find a quote that came just after it.
- **`?` behind a type says that values can be missing**, as in `int?`. It does no harm if none is. Without it, a missing
  value is an error when the program runs, but only if the result needs that column.
- An `int` above 9223372036854775807 and an instant outside of the years 1677 to 2262 are
  errors too.

### Roles

| Role | Meaning | Rules |
| --- | --- | --- |
| `series` | The rows with the same value belong together, such as the trades of one symbol. | One or more columns. Values can be missing. |
| `time` | Orders the rows of a series, and says when each one was known. | One column without `?`, of the type `instant`, or `date in "America/New_York"` for data by day. A date without a place has no end, so it cannot be the time. |
| `key` | No two rows have the same values here, so `t[k]` finds one row. | One or more columns, without `?`. Two rows with one key are an error only if a lookup asks for it. |

A role stands in front of a column, or on a line of its own below it. Such a line can name
several columns, and a column can have several roles:

```sancho
--8<-- "examples/sancho/roles.sancho"
```

**`known ts + 10 s`** on a line of an input says that its rows reach you later than their time
([example](time.md#data-that-arrive-late)).

## Tables

| Header | One row for |
| --- | --- |
| `table t: each row of s` | each row of `s` |
| `table t: each group of s by a, b` | each combination of `a` and `b` in `s`. Rows in which a key is missing are one group. A group of which a `where` drops all rows does not appear. |
| `table t: one group of s` | the whole of `s`, also if it has no rows |
| `table t = bars(s, 5 min)` | what [the table `bars` with parameters](#tables-with-parameters) says |

`s` is an input or a table above. A key behind `by` is a column of `s`, or a calculation with a name:
`by sym, start = floor(ts, 5 min), large = size >= 200`. The name of a [definition](#definitions-and-measures) of `s` is enough.

**Columns that are there by themselves.** A table with `each row of s` has the key, the
series and the time of `s`, and they keep their roles. A table with `each group of s by a, b`
has `a` and `b`, which are its key. If one of them is the time of `s`, a `floor` of it, its `date` in some place, or the week or month of that, it is the time here
too, and the others are the series. If two are, write `time` before one of them. These columns stand first, and a table without lines has only them. Do not
define a column with one of their names. **Every other column of the source is left out**, unless you `keep` it or
define a column from it.

**The order of the rows** is by series, then by time. A table without both is ordered by the
keys behind `by`, or stays in the order of its source. Rows that are equal in this stay in the
order of the source. Missing values come last.

**A table made row by row from a sorted one keeps that order,** also through several tables. So `sort by` in one table and
`first 10 rows` in the next give the first ten of the sorted rows. If the table has a time, `prior`, windows, lookups and the
functions [`first` and `last`](functions.md#first-and-last) go by the time all the same.

### Lines of a table

| Line | Meaning | Where |
| --- | --- | --- |
| `name = value` | A column of the result. | every table |
| `let name = value` | A helper. It is no column. | every table |
| `let name = last(…)` | A name for a row of another table, or for many. `name.column` is a value. | every table |
| `keep a, b` | Takes columns over from the source. The value of a [definition](#definitions-and-measures) becomes a column. | `each row of` |
| `keep vwap` | The same for a [measure](#definitions-and-measures) of the source. | groups |
| `keep all` | All columns of the source that this table does not define itself. | `each row of` |
| `keep all except a, b` | The same without some. | `each row of` |
| `where condition` | Only the rows for which the condition is true. In a table of groups, it chooses the rows that go into the groups, so it stands above the calculations. | every table |
| `hindsight name = value` | A column that [uses later data](time.md#look-at-what-came-later). | every table |

These come after the columns, in this order:

| Line | Meaning |
| --- | --- |
| `having condition` | Keeps the finished rows for which the condition is true, and drops those for which it is missing. It changes no value in the rows that stay. The condition can use the columns of this table. |
| `sort by a down, b` | The order of the result. `down` begins with the largest. What is missing comes last in both directions. |
| `first 10 rows` | Only these rows. |
| `first 2 rows for each sector` | The first two for each value of one or more columns. |
| `keep only a, b` | Only these columns, in this order. |
| `define name = value`, `measure name = value` | [Names for the tables below](#definitions-and-measures), and no columns. Also at the end of an input. |

```sancho
--8<-- "examples/sancho/largest.sancho"
```

```text
--8<-- "examples/sancho/largest.txt"
```

In a table with a time, `first 10 rows` needs `hindsight table`, because only the end of the data settles which rows they are.
`first 10 rows for each ts` needs no mark.

A condition can also stand in the header: `table large: each row of trades where size >= 200`.
[Conditions](#conditions) has what can stand there. A row that a `where` drops computes nothing,
also in the lines above it, so it cannot cause an error. A `where` chooses the rows before anything looks along
them. So `where price > prior(price)` is refused: calculate that in a column, and use `having`, or `where` in a second table.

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

A lookup never changes the number of rows. The other table is an input or a table above, also the source itself.

### The last row up to a time

`last(T of k through ts)` is the last row of `T` whose series is `k`, up to the time `ts`. It is one row or none.

```sancho
--8<-- "examples/sancho/before.sancho"
```

```text
--8<-- "examples/sancho/before.txt"
```

- **`T`** needs a `series` and a `time`.
- **`k`** is a value with the type of the series, often the column of the same name. If `T` has
  several series, write all of them in their order: `last(quotes of (sym, venue) through ts)`. A
  fixed value is fine too: `last(quotes of (sym, "NYSE") through ts)`.
- **The cut** says until when, and also from when. [All cuts](time.md#look-back) are `from`, `after`, `before`,
  `through`, `at` and `known by`. In a table with a time, a lookup into another one with a time needs an end.
- If several rows have the last time, the one that comes last in the data is taken.
- **A column of the row** always has a type with `?`, because there may be no such row. Ask with `row is present`.
- **In a table of groups, a row from `let` belongs to the whole group.** With `let q = last(…)`, `sum(size) * q.bid` works and
  `sum(size * q.bid)` is refused. For a row of its own for each member, write the lookup inside:
  `sum(size * last(quotes of sym through ts).bid)`.

### A row by its key

`stocks[sym]` is the row of `stocks` with this key, or none:

```sancho
--8<-- "examples/sancho/keys.sancho"
```

```text
--8<-- "examples/sancho/keys.txt"
```

- An input has a key if it says so with `key`. The key of a table of groups are its groups: `sectors["drinks"]`, or
  `bars[sym, floor(ts, 5 min) - 5 min]`.
- A cut can stand behind it: `orders[id - 1] through ts`.
- **A table with `one group of` has one row and needs no key:** `size / whole.total`.
- Missing finds missing, for a key as for a series: a row without a sector finds the group of the rows without one.

### Many rows

Without `last`, it is all rows. An aggregate makes one value of them, and `let` gives them a name:

```sancho
--8<-- "examples/sancho/totals.sancho"
```

```text
--8<-- "examples/sancho/totals.txt"
```

- **`trades of sym from ts - 5 min before ts`** are the rows of a series in a cut.
- **`trades as t where t.sym == sym`** are the rows for which a condition is true. `t.sym` is a column of `trades`, and
  `sym` one of the current row. A cut stands before the `where`: `trades as t before ts where t.price > price`. A time that
  is compared in the condition does not count as a cut.
- **In a condition about these rows, a name by itself is that of the current row.** Write `t.size` for theirs. If both tables have a
  `size` and a comparison says nothing about the rows, as in `count(near where size > 100)`, the program is refused, because it would
  count all of them or none. Write `near.size`, or `trades.size` if you mean the current row. An argument by itself is refused in the
  same way, as in `arg_max(near.bid, size)`.
- **`prior` and windows go along the rows of their own table only,** and not along `t`. For the price before a row of `trades`, make a
  table with `former = prior(price)` first, and read `t.former` here.
- **A condition without `==`** compares each row with all rows of the other table. For two large tables that takes long.
- **Slow in this release:** over a range of time, a function that also uses the current row inside goes through the whole series for each
  row, as in `sum(near.price - price)` or `count(near where near.price > price)`.
  With 20,000 rows in one series that takes seconds. The same as a [join with a range in SQL](../sql.md#joins-and-common-table-expressions)
  takes milliseconds. Functions of the other table alone take milliseconds, also `arg_max(near.price, near.size)`.
- `count(own)` counts the rows, `exists(own)` asks whether there is one, and `count(own where own.size > 100)` counts some of
  them. All others take a column: `sum(own.size)`, `max(own.price * own.size)`.
- For a table without a series there is no `last(T through ts)`. Write `last((market as m through ts).price)`.

## Look along the rows

These functions go over rows of the same series, in the order of their time:

| | Rows |
| --- | --- |
| `prior(price)`, `prior(price, 2)` | the row before, or two before. Missing if there is none. |
| `mean(last 20 rows of price)` | this row and the 19 before it. Missing until there are 20. |
| `mean(last up to 20 rows of price)` | the same, but it takes what is there |
| `sum(last 5 min of size)` | those less than 5 minutes old, with this one. A row that is exactly 5 minutes old is out. |
| `max(history of price)` | all up to this one |
| `count(this within ts)` | all rows of the table with the same `ts`, also of other series |
| `sum(size within sym)`, `count(this within all)` | all rows with the same `sym`, or of the whole table. Also without a time. |
| `next(price)`, `max(next 5 rows of price)`, `max(next 5 min of price)` | those after this one. The windows take what is there. |

```sancho
--8<-- "examples/sancho/windows.sancho"
```

```text
--8<-- "examples/sancho/windows.txt"
```

- **`next` and most of `within` look ahead.** In a table with a time they need the mark `hindsight`. `within ts` does not,
  because all these rows have the same time.
- **Rows of one time have an order,** that of the data. A row never sees those behind it with `last … of` and `history of`.
- `this` stands for the row itself: `count(history of this)` numbers the rows of each series.
- **20 rows are 20 rows,** also if the price is missing in some of them. The mean then leaves those out.
- `last 20 rows of` is missing if there are fewer. `next 5 rows of` is not: whoever needs all five asks for
  `count(next 5 rows of this) == 5`.
- **What is looked along can be calculated,** and then each row computes it for itself: `mean(last 20 rows of price - prior(price))`
  is the mean of 20 changes.
- **`where` inside of a function** chooses among the rows: `last(history of price where side == "sell")` is the price of the last sale.
- The size can be a value of the program: with `let n = 20`, write `last n rows of price`, and with `let back = 5 min`,
  `last back of price`.
- In a table of groups they go along the groups: `change = close - prior(close)` works below `close = last(price)`.
- **Along days, count rows,** as in `last 5 rows of close`. `last 48 h of` is refused there, because days differ in length.
- The rows of `one group of` are a single one, so nothing can look along them.

Without a time, `within` still works:

```sancho
--8<-- "examples/sancho/shares.sancho"
```

```text
--8<-- "examples/sancho/shares.txt"
```

## Numbers, texts and times

| | Examples |
| --- | --- |
| `int` | `100`, `10_000`, `-3` |
| `decimal` | `0.5` is a `decimal(1, 1)`, `12.50` a `decimal(4, 2)`. Directly beside a float it is a float: `price * 0.5`. A calculation in brackets stays a decimal: see below. |
| `float` | `1.5e0`, `2e-3` |
| `text` | `"AAPL"`. Inside, write `\"`, `\\` and `\n`. |
| `bool` | `true`, `false` |
| `duration` | `5 min`, `1.5 h`. The units are `ns us ms s min h`. |
| `date` | `2026-03-02` |
| `time_of_day` | `09:30`, `09:30:15.250` |
| `instant` | `2026-03-02T14:30Z`, `2026-03-02T09:30:15-05:00` |
| days and months | `1 day`, `2 weeks`, `1 month`, `1 quarter`, `1 year`. [They are no lengths of time.](time.md#days-and-time-zones) |

**Operators**, from strong to weak: `.` for a column, `^` for a power, a minus sign, `*` and `/`, `+` and `-`,
comparisons, `otherwise`, `not`, `and`, `or`, `if … else`. Those of one strength go from left to
right, so `a / b * c` is `(a / b) * c`. Only `^` goes from right to left, and `-x ^ 2` is `-(x ^ 2)`. Use brackets for
another order.

| Sides | `+`, `-`, `*` | `/` |
| --- | --- | --- |
| two ints | an `int` | `float` |
| decimals, or a decimal and an int | an exact `decimal(38, s)` with all digits after the point | `float` |
| a float and an int, or a number that is written out | `float` | `float` |
| a float and a `decimal` column | refused: write `float(x)` for the decimal | refused as well |

- **A whole number or a decimal that does not fit is an error,** and never a wrong number. A float
  that is too large is infinite, as in IEEE 754.
- **`/` divides exactly:** `7 / 2` is 3.5. Dividing by 0 is missing. So the result has a `?`, unless
  the divisor is a number that is written out, as in `price / 2`.
- **A calculation of decimals beside a float needs `float(…)`:** `price * 0.75` is fine, but
  `price * (1 - 0.25)` is refused, because the brackets give a decimal. Write
  `price * float(1 - 0.25)`.
- If a side is missing, the result is missing.
- `x ^ y` is a `float`, and missing where there is none, as for `0 ^ -1`. So the result has a `?`, unless
  `y` is a whole number from 0 on that is written out, as in `size ^ 2`.
- Texts have no operators but comparisons and `like`. [`concat`](functions.md#texts) joins them.

**With times:**

| | Result |
| --- | --- |
| `ts + 5 min`, `ts - 1 h` | an `instant` |
| `ts - prior(ts)` | a length of time. `(ts - prior(ts)) / 1 s` is a `float`. |
| `size * 1 s`, `gap / gap` | a length for a whole number of units, and a `float` |
| `day + 1 day`, `day - 1 month` | a `date`. The last day of a month becomes the last one of a shorter month. |
| `day - other_day` | an `int`, the number of days |

## Conditions

| | Meaning |
| --- | --- |
| `==`, `!=`, `<`, `<=`, `>`, `>=` | Numbers are compared by their exact value, also a decimal with an int. Beside a `float` column, an `int` or `decimal` column needs `float(x)`; a number that is written out does not. `NaN` equals `NaN` and is the largest number. |
| `x from a before b`, `x after a through b` | Between two bounds. `from` and `through` count the bound itself, `after` and `before` do not. One bound alone is fine: `size after 100`. |
| `x in (1, 2)`, `x not in (1, 2)` | Equal to one of the values. |
| `x like "A%"`, `x not like "A%"` | `%` stands for any text, `_` for one character. |
| `x same as y` | As `==`, but missing is the same as missing. |
| `x is missing`, `x is present` | Also for a row: `quote is present`. |
| `not`, `and`, `or` | |

- **A comparison with a missing value is missing,** and so are `in` and `like`. `where` keeps only what is
  true, so such a row is dropped. `same as`, `is missing` and `is present` are never missing.
- `and` and `or` need only one side if that settles it: `false and x` is false, `true or x` is true.
- Comparisons cannot be chained: write `x from 0 before 5`, and not `0 <= x < 5`.
- `==` compares, and `=` defines a name.

`a if condition else b` takes one of two values. They need a common type. `else missing` is fine.

## Missing values

A type with `?` can have missing values, and one without never has. Sancho works that out for every
column before it reads any data.

- **`x otherwise y`** is `y` where `x` is missing. If `y` cannot be missing, neither can the result.
- **Beside a sum, a product, a minus sign or a `not`, `otherwise` needs brackets,** because it could be
  read in two ways: `(price - fee) otherwise 0`, or `price - (fee otherwise 0)`. Beside a comparison it
  needs none: `price > 10 otherwise false`.
- **An `if` needs a condition that cannot be missing.** Ask first, or say what counts then:
  `"low" if salary < 30 otherwise false else "high"`.
- **Whoever has asked knows.** `x` has no `?` any more to the right of `x is present and …`, in the
  `a` of `a if x is present else b`, in the `b` of `a if x is missing else b`, and in all lines of a
  table with `where x is present`. There an `otherwise` for `x` is refused, because it has nothing to
  do. So this needs none:
  `"unknown" if celsius is missing else "cold" if celsius < 10 else "warm"`.

```sancho
--8<-- "examples/sancho/missing.sancho"
```

```text
--8<-- "examples/sancho/missing.txt"
```

## Functions

The [functions](functions.md) have a page of their own. You can [add your own](#functions-of-your-own).

## Values for the whole program

`let name = value` in the first column names a value for all tables below it. `parameter name : type = value`
is one that the caller can replace. Both can use only values above them, and no columns.

```sancho
--8<-- "examples/sancho/conditions.sancho"
```

```text
--8<-- "examples/sancho/conditions.txt"
```

Give the values by name: `session.sancho(program, params={"least": 200})`. A parameter without a value in
the program has to be given. A value fits by the rule for the types of columns: `3` is a `float` too, and
`0.1` is no `int`. In Python, an `instant` is a `datetime` with a time zone, and a `date` and a `time_of_day` are those of
the module `datetime`. A value is never read as text of the program, so nobody can smuggle anything in.

- **For a length of time, take a number,** as in `parameter minutes : int` ([example](time.md#let-the-caller-set-how-far-to-look-back)).
  Python has no value for a `duration`.
- **The program is checked with the values.** So a cut such as `through ts + minutes * 1 min` can be accepted for -5 and refused
  for 5.
- ADBC cannot give values yet.

## Functions of your own

`function name(a, b) = value` in the first column gives a calculation a name. A use stands for the value with its arguments in the
places of `a` and `b`, as if in brackets:

```sancho
--8<-- "examples/sancho/own_functions.sancho"
```

```text
--8<-- "examples/sancho/own_functions.txt"
```

- **It works wherever its value would.** `vwap` above goes over rows of another table in `fills`, and over the rows of a group in `result`.
- **The body names only its parameters,** values for the whole program above it, and functions above it. A column or a table has to
  come from where the function is used. So `price` in a body is never the column of a table by accident.
- **An argument is one value, or rows that have a name.** With `function vwap(r) = sum(r.price * r.size) / sum(r.size)` and
  `let near = quotes of sym through ts`, write `vwap(near)`. A window belongs into the body, or around one value: `vwap(last 20 rows of price, size)`
  is refused.
- **A parameter can be a size,** as in `function smooth(x, n) = mean(last n rows of x)`. Its argument is then the same for all rows.
- **Types are checked where it is used.** `function change(x) = x - prior(x)` works for prices and for times. A function that looks ahead
  needs `hindsight` in each table that uses it.
- A function cannot use itself.

A mistake in a body has two places, and the message names both: first the body, and then the use.

```sancho
--8<-- "examples/sancho/two_places.sancho"
```

```text
--8<-- "examples/sancho/two_places.txt"
```

## Definitions and measures

A name for a calculation can also belong to a table. `define` names a value of each row, and `measure` a value of many rows. They
stand at the end of an input or a table, and every table below can use them:

```sancho
--8<-- "examples/sancho/definitions.sancho"
```

```text
--8<-- "examples/sancho/definitions.txt"
```

| Where | A definition | A measure |
| --- | --- | --- |
| in `each row of trades` | `paid`, like a column | |
| in a table of groups of `trades` | `max(paid)`, or a definition behind `by` | `vwap` |
| for many rows of `trades`, `let near = trades of …` | `max(near.paid)` | `near.vwap` |
| for one row of `trades`, `let t = last(trades of …)` | `t.paid`, missing if there is no such row | |

- **They are no columns.** Nothing is calculated for one that nobody uses. `keep over` makes a column of it.
- **A definition can be a row,** as `quote` above. Then `quote.bid` is a value.
- **The body names only columns of its own table,** definitions above it there, and values, functions and tables above. A name
  means the same at every use, whatever has that name there.
- **It has to be right for every row of its table.** It is checked where it stands, so a `where fee is present` in a table that uses it does not
  help. Write `fee otherwise 0` in the body.
- **A measure stays right for every group,** because it goes over the rows of that group. Do not take the mean of a column `vwap`: that gives
  a small group the weight of a large one.
- **For some of the rows,** write a condition: `vwap(where size >= 200)`, or `near.vwap(where near.size >= 200)`. It holds for each function in the measure.
- **`keep all` hands them on** to the new table, each one if all columns that it needs are still there and mean the same. `keep only` drops those
  that lose a column. Other tables have only their own.
- **A definition that looks ahead** needs `hindsight` in each table that uses it.
- In a definition, nothing goes along the rows: `prior(price)` or `mean(last 20 rows of price)` is a column of a table.
- `max(near.over)` is not supported yet, because `over` looks into a third table for each of these rows. Keep it as a column first.

**Which one to take:** a definition or measure if the value belongs to one table, such as what `vwap` means for `trades`. A
[function](#functions-of-your-own) if other tables with other columns need it too. A measure can call a function.

## Tables with parameters

`table bars(T, width, value = price): …` describes how a table is made. `table hours = bars(trades, 1 h)` makes one:

```sancho
--8<-- "examples/sancho/tables_with_parameters.sancho"
```

```text
--8<-- "examples/sancho/tables_with_parameters.txt"
```

- **A parameter stands for a table or for a value.** What it is, its use in the text decides: `T` above is a table and `value` a value. A number of
  rows works too, as in `mean(last n rows of price)`. For a column of `T`, write its name, or `T.price`.
- **What is given for a value means the columns of the table that is given,** here `ask` and `bid` of `quotes`. A line of `bars` that has the same name
  changes nothing. It can also look along the rows, as in `price - prior(price)`, or be an aggregate for a table of groups.
- **Give values in their order, or by name:** `bars(quotes, 1 h, value: ask - bid)`. Those with a default stand last and can be left out. A default can be a
  column of the table that is given.
- **The text knows only what stands above it.** If a name in it is a value or a table above and also a column of the given table, the program is refused.
  Nobody who reads the text could see which one is meant. Write `T.limit` for the column: that is always the one of `T`.
- **It is checked for each table that is made with it.** So `price` in it needs a table with such a column. A message names the line in the text and the line that
  makes the table. Without any table, only its grammar and its parameters are checked.
- **An `otherwise` or a `hindsight` can be there for one table only.** It is a mistake only if no table needs it.
- **Every table that is made needs a name of its own.** `each row of bars(trades, 1 h)` is not supported yet. The table has its lines in `bars`. For more of
  them, write `table more: each row of hours` and `keep all`.
- Its [definitions and measures](#definitions-and-measures) belong to each table that is made. They cannot use a parameter that is given columns.

**Which one to take:** a function for a value, and a table with parameters if several tables have the same rows and lines.

## Run a program

| From | Call | Gives |
| --- | --- | --- |
| Python | `session.sancho(program, params=None, tables=None)` | a lazy `Query`, as `session.sql` does |
| C++ | `session.Sancho(program, params, tables)` | a `quixote::Query` |
| ADBC | statement option `quixote.statement.language` = `sancho`, then the program as the query | the Arrow stream of the result |

**To look for mistakes only,** call `session.check_sancho(program, params=None, tables=None)`, in C++ `CheckSancho`. It gives a list
that is empty if `sancho` would accept the program. Each mistake has these fields:

| Field | |
| --- | --- |
| `kind` | `invalid`; `type`, if the data have another type; or `not_supported` |
| `line`, `column`, `end_line`, `end_column` | the place, counted from 1 in characters. The end is behind the last character. |
| `message`, `hint` | what is wrong, and what to write. The hint can be empty. |
| `uses` | If the place is in a [function](#functions-of-your-own) or a [definition](#definitions-and-measures) of the program, or in a [table with parameters](#tables-with-parameters), a list of where that is used: first itself, then the one that uses it, and so on up to a table. Each has `function` and the four numbers of a place. Else it is empty. |

It gives only the first mistake. It reads no rows, but it needs the tables with their columns. Empty ones are enough
([example](index.md#find-mistakes-before-there-are-data)).

`tables` maps names to sources for this call only, and its names come before those of the
session. `params` maps the names of [parameters](#values-for-the-whole-program) to their values. A column of the result whose type has no `?` is
marked as not nullable in the Arrow schema.

In Python a mistake in the program is a `ValueError`, data of another type a `TypeError`, and a
part of the language that does not run yet a `NotImplementedError`. Names and types are checked
before any data is read. Only a value that the type does not allow is found while the query
runs.

## Errors and what to do

A message names the line and the column, both counted from 1, and often has a second line with
the repair. A value that does not fit is found while the query runs, and the message then also shows the
line of the program.

| Message | Repair |
| --- | --- |
| `'x' is not known yet when its row is (at ts): …` | The column would use later data. The rest of the message says which. Add a cut such as `through ts` or `known by ts`, or mark the column with `hindsight` if you mean it. [More](time.md) |
| `` `where` looks ahead`` | The same for the choice of rows. Then the whole table needs the mark: `hindsight table`. |
| `which rows are the first is settled only at the end of the data` | Write `first 10 rows for each ts`, or `hindsight table`. |
| `'result' has a time, but 'best' is complete only at the end of the data` | A table made from a marked one needs the mark too, or no time. |
| `'x' is known with its row and needs no `hindsight`` | Leave out the mark. |
| `'quotes' is a table with many rows` | Pick one: `last(quotes of sym through ts).mid`. |
| `this is a row, and one value is needed` | Write a column behind it: `last(…).mid`. |
| `'quote' is a row` | Write a column of it: `quote.mid`. |
| `'price' has many values in a group` | Use `max(price)` or `min(price)`, or put `price` behind `by`. |
| `there is no 'price' in the function `f`` | Make it a parameter: `function f(x, price) = …`. |
| `'vwap' is a measure, and needs many rows` | Use it in a table of groups, or name some rows: `let near = trades of …`, and then `near.vwap`. |
| `'limit' is a value above and also a column of 'quotes'` | In a table with parameters nobody can see which one is meant. Write `T.limit`, or give the value another name. |
| `there is no 'price' in 'quotes' above` | The default of a parameter is no column of this table. Give another value, as in `value: bid`. |
| `only a measure takes a condition` | Put the condition into a function: `max(near.price where near.size > 1)`. |
| `'trades' defines it, and 'fills' hands on only what it has all columns for` | Write `keep all` in `fills`, or define it there again. |
| `` `keep` is for a table of rows, or for measures `` | In a group, write a function: `price = max(price)`. |
| `this condition can be missing, and then neither side is right` | Ask `x is present` first, or write `(condition) otherwise false`. |
| `` `otherwise` can be read in two ways here `` | Put brackets around the one that you mean. The second line shows both. |
| `this is never missing, so `otherwise` has nothing to do` | Leave `otherwise` out. |
| `comparisons cannot be chained` | Write `x from a before b`. |
| `'=' defines a name` | Compare with `==`. |
| `nothing equals missing` | Ask `x is missing`. |
| `after `is` stands `missing` or `present`` | There is no `is null` and no `is not`. |
| `int and text cannot be compared` | Compare values of one kind. |
| `an int is compared with a float, and not every int is one` | Write `float(size)`. |
| `a decimal and a float have no exact result together` | Write `float(x)` for the decimal. |
| `` `where` chooses the rows of the groups, so it stands above the lines that calculate `` | Move it up. To choose among the groups, make a second table with `where`. |
| `the program needs values for its parameters: 'least', 'most'` | Give them in `params`, or write one into the program. |
| `` `where` chooses the rows, so it cannot look at other rows yet`` | Calculate it in a column, and choose with `having` or in a table below. |
| `` `mean` needs many rows`` | Say which: `mean(last 20 rows of price)`, `mean(history of price)`, or make a table of groups. |
| `the rows of 'result' have no order` | `prior` and windows need a `time` in the input. |
| `these are many rows, and one value is needed` | Write a function: `max(past.size)`. |
| `'q' was found for a whole group, and this is about each of its rows` | Write the lookup inside of the function, or take the total first: `sum(size) * q.bid`. |
| `'t' is a row of another table, and `prior`, `next` and windows go along the rows of this one` | Calculate it as a column of that table first. |
| `this line comes too late` | First the columns, then `having`, `sort by`, `first`, `keep only`. |
| `'customers' has no key` | Write `key` in front of the column in the input. |
| `'customers' has several rows with this key` | The data have the key twice. Remove one, or choose with `last(…)`. |
| `the keys 'a' and 'b' are both times` | Write `time` in front of the one that orders the groups. |
| `'span' is a length of time, and a result has none` | Divide it: `span / 1 s`. |
| `where a day begins depends on the time zone` | Add the zone: `floor(ts, 1 day, "America/New_York")`. |
| `instant + period has no meaning` | Write `ts + 24 h`, or count from `date(ts, zone)`. |
| `integer overflow: a result of * does not fit into an int` | Calculate with `float(x)`, or with `decimal(x, 38, 0)`. |
| `an aggregate inside of another one` | Make a table for the inner one, and a second table on top of it. |
| `'price' can be the column of trades or the 'price' above` | Write `trades.price`, or give the line above another name. |
| `'size' is that of the current row here, and 'quotes' has 'size' as well` | A condition about rows of `quotes` says nothing about them. Write `near.size` for theirs, or `trades.size` for the current row. |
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
| `a tab` | Indent with spaces. |

## Not supported yet

These belong to the language, and the message for them ends with `is not supported yet`:

- **Declarations:** `use`, and a [table with parameters](#tables-with-parameters) that is made without a name of its own
- **Tables:** sessions (`split when`), pairs of rows, a table made from several tables, a row for each point in time
- **Lines:** `expect`
- **Functions:** `median`, `quantile`, `std`, `corr`, `any`, `every`, `rank`, and `distinct`, `weight:` or `down` inside of a function.
  For a weighted mean, write `sum(price * size) / sum(size)`. For different values, make
  [a table of groups](functions.md#over-many-rows).
- **Lookups:** by a `float`, `last(T through ts)` for a table without a series
  ([write this](#many-rows)), and a `where` for a single row

## Together with SQL

Both read the same tables. A view can prepare what Sancho does not take, such as a time without a zone or a column with a space in its
name, and calculate what it cannot do yet, such as a median:

```sql
--8<-- "examples/sancho/views.sql"
```

For the other direction, `session.register("result", session.sancho(program))` lets SQL read the result.

**Sancho cannot look into a view.** There, "nothing from the future" [is up to you](time.md#what-sancho-cannot-know). `middle` above has
the later trades in it too, so beside a single trade it tells the future.

## Grammar

`nl` is the end of a line together with the lines that continue it.

```text
program  = declaration { declaration } ;                  at least one table
declaration = input | table | pattern | made
         | "let" name "=" value nl
         | "parameter" name ":" type [ "=" value ] nl
         | "function" name "(" name { "," name } ")" "=" value nl ;

input    = "input" name nl { inputline nl } { definition nl } ;
inputline = [ role ] name ":" type | role name { "," name } | "known" value ;
role     = "key" | "series" | "time" ;
type     = ( "bool" | "int" | "float" | "text" | "instant" | "time_of_day" | "duration"
         | "decimal" "(" int "," int ")" | "date" [ "in" text ] ) [ "?" ] ;

definition = "define" name "=" ( value | row ) | "measure" name "=" value ;

pattern  = [ "hindsight" ] "table" name "(" parameter { "," parameter } ")" ":" header
           [ "where" value ] nl { line nl } { end nl } { definition nl } ;
parameter = name [ "=" value ] ;
made     = "table" name "=" name "(" given { "," given } ")" nl ;
given    = [ name ":" ] value ;                            for a table its name

table    = [ "hindsight" ] "table" name ":" header [ "where" value ] nl { line nl } { end nl } { definition nl } ;
header   = "each" "row" "of" name
         | "each" "group" "of" name "by" groupkey { "," groupkey }
         | "one" "group" "of" name ;
groupkey = [ "time" ] name [ "=" value ] ;
line     = "let" name "=" ( value | row | rows )
         | [ "hindsight" ] name "=" value
         | [ "hindsight" ] "keep" name { "," name }
         | [ "hindsight" ] "keep" "all" [ "except" name { "," name } ]
         | "where" value ;
end      = "having" value
         | "sort" "by" value [ "down" ] { "," value [ "down" ] }
         | "first" size ( "rows" | "row" ) [ "for" "each" name { "," name } ]
         | "keep" "only" name { "," name } ;               in this order

value    = or [ "if" or "else" value ] ;
or       = and { "or" and } ;
and      = not { "and" not } ;
not      = "not" not | filled ;
filled   = compare { "otherwise" compare } ;       beside + - * / not and a minus sign only with brackets
compare  = sum [ ( "==" | "!=" | "<" | "<=" | ">" | ">=" | "same" "as" | [ "not" ] "like" ) sum
         | [ "not" ] "in" "(" value { "," value } ")"
         | "is" ( "missing" | "present" )
         | ( "from" | "after" ) sum [ ( "before" | "through" ) sum ]
         | ( "before" | "through" ) sum ] ;
sum      = product { ( "+" | "-" ) product } ;
product  = unary { ( "*" | "/" ) unary } ;
unary    = "-" unary | primary [ "^" unary ] ;
primary  = number | text | length | moment | "true" | "false" | "missing"
         | name | name "." name | row "." name | "(" rows ")" "." name | call | measure | "(" value ")" ;

call     = function "(" [ over ] [ "where" value ] ")" ;
measure  = [ name "." ] name "(" "where" value ")" ;
over     = value { "," value } | rows
         | window ( "this" | value { "," value } )
         | ( "this" | value { "," value } ) "within" ( "all" | value | "(" value { "," value } ")" ) ;
window   = "history" "of"
         | "last" [ "up" "to" ] size ( "rows" | "row" ) "of"
         | "next" size ( "rows" | "row" ) "of"
         | ( "last" | "next" ) size "of" ;                  a length of time
size     = int | length | name ;

row      = "last" "(" rows ")"
         | name "[" value { "," value } "]" [ cut ] ;
rows     = name "of" ( value | "(" value { "," value } ")" ) [ cut ]
         | name "as" name [ cut ] [ "where" value ] ;
cut      = [ ( "from" | "after" ) sum ] [ ( "before" | "through" ) sum ] [ "known" "by" sum ]
         | "at" sum [ "known" "by" sum ] ;

name     = letter { letter | digit | "_" } ;
number   = digit { digit | "_" } [ "." digit { digit } ] [ ( "e" | "E" ) [ "+" | "-" ] digit { digit } ] ;
length   = number ( "ns" | "us" | "ms" | "s" | "min" | "h" )
         | int ( "day" | "week" | "month" | "quarter" | "year" ) [ "s" ] ;
moment   = yyyy-mm-dd | hh:mm[:ss[.digits]] | yyyy-mm-ddThh:mm[:ss[.digits]](Z|+hh:mm|-hh:mm) ;
text     = '"' { character | '\"' | '\\' | '\n' } '"' ;
```
