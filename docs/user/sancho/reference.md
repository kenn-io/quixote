---
type: Reference
title: "Sancho reference"
description: "Complete language rules for Sancho: grammar, types, roles, tables, lookups, windows, operators, missing values, and calling from Python, C++, and ADBC."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-29T08:00:00Z" }
---

# Sancho reference

**Experimental.** This page covers the grammar and core rules of Sancho. See [Built-in functions](functions.md) for every function, [User-defined functions, measures, and templates](reuse.md) for reuse and parameters, [Time series and windows](time.md) for look-ahead rules and time zones, and [Errors and diagnostics](errors.md) for error messages and `check_sancho`. Anything not covered here is refused, most often with `is not supported yet` ([list](#not-supported-yet)).

A complete program, and its result on the tables of
[trades and quotes](time.md#trades-quotes-and-bars):

```sancho
--8<-- "examples/sancho/costs.sancho"
```

```text
--8<-- "examples/sancho/costs.txt"
```

## Lines and names

- A program is a list of declarations: `input` and `table`, plus
  [`let` and `parameter`](reuse.md#program-values-and-parameters) for whole-program values and
  [`function`](reuse.md#user-defined-functions) for calculations. Each can use only what stands above it. The last `table` is the result. A program needs
  at least one. [`define` and `measure`](reuse.md#definitions-and-measures) name values of one input or table. `hindsight table` marks a table that [uses later data](time.md#look-at-what-came-later).
- A declaration begins in the first column. Its lines are indented by two or three
  spaces. A line that is indented by four or more continues the line above. Tabs are
  refused.
- `--` begins a comment, which goes to the end of the line. Empty lines mean nothing.
- A name has letters `a` to `z` and `A` to `Z`, digits and `_`, and does not begin with
  a digit. Upper and lower case are different, also for the columns of your data. There
  are no quoted names, so a column with a space in its name needs a view.
- These words cannot be names: `and or not if else otherwise is in like from after before
  through where within all of as true false missing present this`. Any other word can be
  the name of a column—including `at`, `known`, `rows`, a table name such as `orders`, or a function name such as `weekday` or `last` (`last = max(ts)` is fine).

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
| `duration` | INTERVAL, which is `duration` in Arrow, of any unit. For a number write `size * 1 s`. | `duration[ns]` |

- **A BIGINT is an `int`,** and no `float`, because not every one has the same value there.
  Beside a `float` it can be used as it is, as in `price * size`.
- **A TIMESTAMP without a zone fits no type,** because it names no moment. Make a view first:
  `ts AT TIME ZONE 'UTC'` for a time that is UTC, and `ts AT TIME ZONE 'America/New_York'` for one
  that is local. Do not cast a time to `TIMESTAMP WITH TIME ZONE`: that cuts nanoseconds off, and
  a trade could then find a quote that came just after it.
- **`?` behind a type says that values can be missing**, as in `int?`. It does no harm if none is. Without it, a missing
  value is an error when the program runs, but only if the result needs that column.
- **A column that has no value at all fits every type with `?`,** whatever its own type is. PyArrow and Polars give such
  a column the type `null`, and pandas reads it from a CSV file as numbers. So a program does not stop because a
  column is empty for a day. A wrong type in the program can therefore go unnoticed until the first value comes. `NaN` is a value.
- An `int` above 9223372036854775807 and an instant outside of the years 1677 to 2262 are
  errors too.

### Roles

| Role | Meaning | Rules |
| --- | --- | --- |
| `series` | The rows with the same value belong together, such as the trades of one symbol. | One or more columns. Values can be missing. |
| `time` | Orders the rows of a series, and says when each one was known. | One column without `?`, of the type `instant`, or `date in "America/New_York"` for data by day. A date without a place has no end, so it cannot be the time. An input with a `time` can leave out `series`; without one, all rows form one sequence in time order. |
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
| `table t = bars(s, 5 min)` | what [the table `bars` with parameters](reuse.md#tables-with-parameters) says |

`s` is an input or a table above. A key behind `by` is a column of `s`, or a calculation with a name:
`by sym, start = floor(ts, 5 min), large = size >= 200`. The name of a [definition](reuse.md#definitions-and-measures) of `s` is enough.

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
functions [`first`](functions.md#first) and [`last`](functions.md#last) go by the time all the same.

### Lines of a table

| Line | Meaning | Where |
| --- | --- | --- |
| `name = value` | A column of the result. | every table |
| `let name = value` | A helper. It is no column. | every table |
| `let name = last(…)` | A name for a row of another table, or for many. `name.column` is a value. | every table |
| `keep a, b` | Takes columns over from the source. The value of a [definition](reuse.md#definitions-and-measures) becomes a column. | `each row of` |
| `keep vwap` | The same for a [measure](reuse.md#definitions-and-measures) of the source. | groups |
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
| `define name = value`, `measure name = value` | [Names for the tables below](reuse.md#definitions-and-measures), and no columns. Also at the end of an input. |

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
- **The cut** says which times count (in a table with a time, a lookup into another timed table needs an upper bound; see [Look back](time.md#look-back)):

  | Cut | Included |
  | --- | --- |
  | `through ts` | up to and including `ts` |
  | `before ts` | strictly before `ts` (without `ts`) |
  | `known by ts` | known at or before `ts` (includes rows known at exactly `ts`) |
  | `at ts` | equal to `ts` |
  | `from a` / `after a` | lower bound, with (`from`) or without (`after`) `a` |
  | `valid from a` | for [many rows](#many-rows): also the last row up to `a`, which was [still valid](time.md#what-was-still-valid) then |
- If several rows have the last time, the one that comes last in the data is taken.
- **A column of the row** has a type with `?` until a condition has said that the row is there (`where q is present` removes `?`).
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
- **A table with `one group of` has one row and needs no key:** `size / whole.total`. By itself it is that row, so `let w = whole` gives it a shorter name.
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
- **`quotes of sym valid from ts - 5 min through ts`** are those, and the one that was [still valid](time.md#what-was-still-valid) when the five minutes
  begin.
- **`trades as t where t.sym == sym`** are the rows for which a condition is true. `t.sym` is a column of `trades`, and
  `sym` one of the current row. A cut stands before the `where`: `trades as t before ts where t.price > price`. A time that
  is compared in the condition does not count as a cut.
- **`prior` and windows go along the rows of their own table only,** and not along `t`. For the price before a row of `trades`, make a
  table with `former = prior(price)` first, and read `t.former` here.
- `count(own)` counts the rows, `exists(own)` asks whether there is one, and `count(own where own.size > 100)` or `exists(own where own.size > 100)` filters them. All others take a column: `sum(own.size)`, `max(own.price * own.size)`.
- For a table without a series there is no `last(T through ts)`. Write `last((market as m through ts).price)`.
- For lookups over large tables that run slowly in this release, see [What is slow](#what-is-slow).

## Where in four places

`where` chooses rows at a different stage depending on where it stands:

| Place | Example | When it runs |
| --- | --- | --- |
| Table header | `each row of trades where size >= 100` | Filters source rows first, before groups, windows, or columns. If the source has no time, `by time x where x is present` in the header lets `x` put the groups in order; in a line below, `where` comes too late for that. |
| Table line | `where sym == "AAPL"` | Filters source rows before windows or aggregates; dropped rows compute nothing. In `each group of`, it chooses rows entering the groups and must stand above column lines. (Use `having` to filter finished rows.) |
| Behind rows of another table | `quotes as q through ts where q.sym == sym and q.bid >= 180.25` | Filters the other table's rows *before* `last((…).bid)`, `count(…)`, or another function sees them. A lookup of a single row, `last(…).bid`, takes no `where` yet. |
| Inside a function | `mean(history of price where size >= 200)` | Filters only the rows entering that one aggregate, *after* the group, window, or lookup set is formed; the row itself stays. |

```sancho
--8<-- "examples/sancho/where_places.sancho"
```

```text
--8<-- "examples/sancho/where_places.txt"
```

**Whose column is a bare name?** In a table line, a window, or a group, `size` in a condition is the column of the rows that are chosen. In a condition about
rows of *another* table it is that of the current row, so write `q.size` for theirs. If both tables have a `size` and a comparison says nothing about the
rows, as in `count(q where size > 100)`, the program is refused, because it would count all of them or none. Write `q.size`, or `trades.size` if you mean
the current row. The same holds for an argument by itself, as in `arg_max(q.bid, size)`, and for each comparison inside of an `and`, an `if` or an
`otherwise`. A name alone can stand for a missing value of the rows: `q.open otherwise open`.

## What is slow

A lookup finds the rows with the same series, those within its cut, and those that a `==` or a range of numbers and times in its `where` allows. It goes through these for
each row of the table, and through no others. So with many rows two things take long:

- **A condition of another kind compares every row with every row:** `o.a == a or o.b == b`, or a range of texts such as `o.name > name`. With 20,000 rows on both
  sides that takes seconds. A distance is a range and takes milliseconds: `abs(o.price - price) < 5` or `ts - o.ts < 5 min`. Only if both numbers are decimals, write
  `o.price > price - 5 and o.price < price + 5`.
- **A long range together with the current row:** `count(near where near.price > price)` and `sum(near.price - price)` go through the whole range again for each row. A few
  minutes are quick, also for a million rows. A range that has half of a long series is not. Aggregates that read only the other table, such as `mean(near.price)`,
  `median(near.price)` or `arg_max(near.price, near.size)`, mostly need no second look at a row.

<a id="look-along-the-rows"></a>
## Windows and rolling rows

These forms run over rows of the same series in the order of their `time`—for moving averages, rolling totals, running totals (`cumsum`), lag and lead (`prior` and `next`), row numbers (`row_number`), and partition totals (`within`). See [Moving averages and rolling windows](time.md#moving-averages-and-rolling-windows) for a worked example.

| Form | Rows |
| --- | --- |
| `prior(price)`, `prior(price, 2)` | The row before, or two before (SQL `lag`). Missing if there is none. |
| `mean(last 20 rows of price)` | Rolling window of this row and the 19 before it (moving average). Missing until 20 rows exist. |
| `mean(last up to 20 rows of price)` | Same, taking what is there on the first rows. |
| `sum(last 5 min of size)` | Rows less than 5 minutes old, including this one. A row exactly 5 minutes old is out. |
| `max(history of price)` | Running aggregate over all rows up to this one (`count(history of this)` is `row_number`, `sum(history of x)` is a running total). |
| `count(this within ts)` | All rows of the table with the same `ts`, across series. |
| `sum(size within sym)`, `sum(size within (sym, day))`, `count(this within all)` | All rows with the same partition key(s), or the whole table. Also works without a time. |
| `next(price)`, `max(next 5 rows of price)`, `max(next 5 min of price)` | Rows after this one (SQL `lead` and forward windows). Forward windows take what is there. |

- **`next` and most of `within` look ahead.** In a table with a time they need `hindsight`. `within ts` does not, because all those rows have the same time.
- **Rows of one time have an order,** that of the data. A row never sees later rows of the same time with `last … of` and `history of`.
- **`this` stands for the row itself:** write `count(history of this)` or `count(history of this where side == "buy")`.
- **20 rows are 20 rows,** even if `price` is missing in some of them. The aggregate skips the missing values.
- **`last 20 rows of` is missing until 20 rows exist,** even for `count` and `sum`. `next 5 rows of` is not: ask `count(next 5 rows of this) == 5` if you need all five.
- **Two-argument aggregates** put the window before both arguments or `within` after both: `arg_max(last 5 rows of price, size)`, `arg_max(price, size within ts)`.
- **What is looked along can be calculated,** and each row computes it for itself: `mean(last 20 rows of price - prior(price))` is the moving average of 20 changes.
- **`where` inside an aggregate** filters the rows in the window: `last(history of price where side == "sell")` is the price of the last sale.
- **The window size can be a whole-program value:** with `let n = 20`, write `last n rows of price`; with `let back = 5 min`, write `last back of price`.
- **In a table of groups,** windows go along the groups: `change = close - prior(close)` works below `close = last(price)`.
- **Along days, count rows,** as in `last 5 rows of close`. `last 48 h of` is refused there, because days differ in length.
- `one group of` has a single row, so windows are refused there.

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
- **One odd row of other data does not stop a program.** In `sum(near.size * near.size)`, the size of another
  symbol, or outside of the times of `near`, can be as large as it likes: a sum, difference or product of ints that does not fit is an
  error only in a row that is picked. But `trades of sym as t where t.size * t.size > 100` has to compute the product for every trade to
  know which ones it picks. So what decides that, and every other calculation with such a row, can be computed for all rows of the
  table, and an error there ends the program.
- **`/` divides exactly:** `7 / 2` is 3.5. Dividing by 0 is missing. So the result has a `?`, unless
  the divisor is a number that is written out, as in `price / 2`.
- **A calculation of decimals beside a float needs `float(…)`:** `price * 0.75` is fine, but
  `price * (1 - 0.25)` is refused, because the brackets give a decimal. Write
  `price * float(1 - 0.25)`.
- If a side is missing, the result is missing.
- `x ^ y` is a `float`, and missing where there is none, such as `0 ^ -1` or `(-1) ^ 0.5`. So the result has a `?`, unless
  `y` is a whole number from 0 on that is written out, as in `size ^ 2`.
- Texts have no operators except comparisons and `like`. [`concat`](functions.md#concat) joins them.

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

- **A `bool` column is a condition by itself:** write `where ok` or `count(where ok)`.
- **`==`, `like`, `starts_with`, `ends_with`, and `contains` are case-sensitive.** Compare `lower(x)` for case-insensitive matching.
- **A comparison with a missing value is missing,** and so are `in` and `like`. `where` keeps only what is
  true, so such a row is dropped. `same as`, `is missing` and `is present` are never missing.
- `and` and `or` need only one side if that settles it: `false and x` is false, `true or x` is true.
- Comparisons cannot be chained: write `x from 0 before 5`, and not `0 <= x < 5`.
- `==` compares, and `=` defines a name.

`a if condition else b` takes one of two values. They need a common type. `else missing` is fine.

## Missing values

A type with `?` can have missing values, and one without never has. Sancho works that out for every
column before it reads any data. An empty text `""` is a value, not `missing`: `count(note)` counts it and `note is present` is `true`.

- **`x otherwise y`** (SQL `COALESCE` / `IFNULL`) is `y` where `x` is missing. If `y` cannot be missing, neither can the result.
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

## Values for the whole program

`let`, `parameter`, user-defined functions, definitions, measures, and tables with parameters now have their own page: see [User-defined functions, measures, and templates](reuse.md#program-values-and-parameters).

## Run a program

| From | Call | Gives |
| --- | --- | --- |
| Python | `session.sancho(program, params=None, tables=None, files=None)` | a lazy `Query`, as `session.sql` does |
| C++ | `session.Sancho(program, params, tables, files)` | a `quixote::Query` |
| ADBC | statement option `quixote.statement.language` = `sancho`, then the program as the query | the Arrow stream of the result |

`tables` maps names to sources for this call only, and its names come before those of the
session. `params` maps the names of [parameters](reuse.md#program-values-and-parameters) to their values, and `files` the names of the [files](reuse.md#files) that
the program uses to their texts. A column of the result whose type has no `?` is
marked as not nullable in the Arrow schema.

To check a program without reading data, see [`session.check_sancho` and diagnostics](errors.md#check-a-program-as-data).

## Errors and what to do

All error messages, Python exception types, and `check_sancho` fields now have their own page: see [Errors and diagnostics](errors.md).

## Not supported yet

These belong to the language, and the message for them ends with `is not supported yet`:

- **Declarations:** a [table with parameters](reuse.md#tables-with-parameters) that is made without a name of its own
- **Tables:** sessions (`split when`), pairs of rows, a table made from several tables, a row for each point in time
- **Lines:** `expect`
- **Functions:** `single`, `rank`, `place`, `decayed_mean`, [`time_mean`](functions.md#time_mean) over a group, a window or days, `distinct` in another function than `count`, and `weight:` or `down` inside of a function.
  For a weighted mean, write `sum(price * size) / sum(size)`. For the sum of different values, make
  [a table of groups](functions.md#count).
- **Lookups:** by a `float`, `last(T through ts)` for a table without a series
  ([write this](#many-rows)), and a `where` for a single row

## Together with SQL

Both read the same tables. A view can prepare what Sancho does not take, such as a time without a zone or a column with a space in its
name, and calculate what it cannot do yet, such as a rank:

```sql
--8<-- "examples/sancho/views.sql"
```

For the other direction, `session.register("result", session.sancho(program))` lets SQL read the result.

**Sancho cannot look into a view.** There, "nothing from the future" [is up to you](time.md#what-sancho-cannot-know). `place` above
depends on the later trades too, so beside a single trade it tells the future.

## Grammar

`nl` is the end of a line together with the lines that continue it.

```text
program  = declaration { declaration } ;                  at least one table
declaration = input | table | pattern | made
         | "use" name { "," name } "from" text nl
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
rows     = name "of" ( value | "(" value { "," value } ")" ) [ "as" name ] [ [ "valid" ] cut ] [ "where" value ]
         | name "as" name [ [ "valid" ] cut ] [ "where" value ] ;            "where" only with a name for the row
cut      = [ ( "from" | "after" ) sum ] [ ( "before" | "through" ) sum ] [ "for" "up" "to" size ] [ "known" "by" sum ]
         | "at" sum [ "known" "by" sum ] ;

name     = letter { letter | digit | "_" } ;
number   = digit { digit | "_" } [ "." digit { digit } ] [ ( "e" | "E" ) [ "+" | "-" ] digit { digit } ] ;
length   = number ( "ns" | "us" | "ms" | "s" | "min" | "h" )
         | int ( "day" | "week" | "month" | "quarter" | "year" ) [ "s" ] ;
moment   = yyyy-mm-dd | hh:mm[:ss[.digits]] | yyyy-mm-ddThh:mm[:ss[.digits]](Z|+hh:mm|-hh:mm) ;
text     = '"' { character | '\"' | '\\' | '\n' } '"' ;
```
