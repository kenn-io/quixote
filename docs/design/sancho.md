---
type: Explanation
title: "Sancho: what a program means"
description: "Define the values, tables and times of the query language Sancho, and prove that an accepted program does not look ahead."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-29T10:30:00Z" }
---

# Sancho: what a program means

**Experimental, and ahead of the program.** The language can still change in ways that break
programs. This page has all of it that is decided. What runs today is in the
[reference](../user/sancho/reference.md), and the checker refuses the rest with "is not supported
yet".

The reference is for people who write programs. It has every word, the grammar and the messages.
This page is for those who change the language or the engine under it. It says what a program
means where one could read it in two ways, which programs are refused because they look ahead, and
why the others cannot. The [last section](#decisions) has the choices that one could have made
otherwise.

| | |
| --- | --- |
| Names, types, and the writing out into a small core | `src/sancho/check.cc`, `core.h` |
| The [rule against looking ahead](#the-rule) | `src/sancho/known.cc`, from the step on in which a lookup can have other bounds than the time of its row |
| From the core to a query of the engine | `src/sancho/plan.cc` |
| The core as JSON, and a second implementation that computes from it | `tests/sancho_slow/` |
| Programs that settle a question, with their answers or messages | `tests/sancho/` |

## Values

**Every type has a total order**, and `NaN` is a value like others: it equals itself and is the
largest number. `-0.0` and `0.0` are one value, and it is open which of the two a result shows.
Texts compare by code points, and `false` is less than `true`. Numbers are compared by their exact
value, so an int beside a decimal is not rounded.

**A type with `?` has one more value, *missing*.** A type without `?` never holds it, and the
checker proves that before it reads data ([below](#where-missing-values-come-from)). An operation
is missing if one of its operands is, but for these:

- `and`, `or` and `not` have three values, as in SQL. `false and missing` is false.
- `x in (a, b)` is true if `x` equals a member. Else it is missing if `x` or a member is.
- `least` and `greatest` skip what is missing.
- `is missing`, `is present` and `same as` are always true or false.
- A comparison of two names for the same value of the same row is refused, such as `size > size`, also if a line above only gives one of them another
  name. It says at most whether the value is there, and whoever wrote it meant two rows. Calculated values are not looked into. In the text of a
  function or of a table with parameters nothing is refused for this, since whoever writes it does not know what the names stand for.

**There are two kinds of equality.** `==` asks about values, and is missing if a side is. *Same
as* asks who somebody is: missing is the same as missing, and different from every value. The
language uses *same as* wherever it matches rows by who they are: for groups, keys, series,
`within`, and `for each`. So a group of the rows without a department is found again by a row
without a department.

**Every sort puts missing last,** upward and downward, and is stable: rows that are equal in what
is sorted by keep the order that they had.

### Arithmetic

- `+ - *` on ints and decimals are exact. The result is an int, or a decimal with 38 digits of
  which `s` stand after the point: the larger number of the two sides, or their sum for a product.
  A product with more than 38 digits after the point is refused.
- A result that does not fit its type is an **error of its row**, and never a wrong number.
- If one side is a float, an int beside it is rounded to a float, and IEEE 754 holds. A decimal
  *column* beside a float column is refused: `float(x)` says which of the two is meant. What is
  written out in the program takes the type of the other side.
- `/` gives a float. Two ints or decimals are taken as whole numbers of one unit, such as 0.01 for
  two digits after the point, rounded to floats, and divided. So `0.3 / 0.1` is 3. That is the
  float nearest to the exact quotient, unless a side has 2^51 units or more. Where the divisor is
  0 the result is missing.
- A moment minus a moment is a length of time. A length can be added to a moment or a length,
  multiplied by an int, and divided by a length. A length can be used inside of a table and not be
  a column of the result, because the engine has no such type: `gap / 1 s` is a number.

### Functions

Most functions mean what they do everywhere. These are the ones where one could expect something
else.

| Function | Result |
| --- | --- |
| `sqrt`, `ln`, `log10`, `x ^ y` | missing where there is no value, such as `ln(0)`, as for `/`. A whole `y` from 0 on that is written out always has one |
| `mod(a, b)` | has the sign of `b`, so `mod(-7, 3)` is 2, and the remainders do not jump at 0. Missing for `b == 0`. Two decimals are first written with the same number of digits after the point, as for a sum, and one that has no room for them is an error |
| `floor(x)`, `ceil(x)`, `round(x)` | an int, and an error if it does not fit |
| `round(x, n)` | the type of `x`, and `n` is the same for all rows: a number, a `let` or a parameter. Halves go away from 0: `round(2.5)` is 3, and `round(-2.5)` is -3 |
| `int(x)`, `decimal(x, p, s)` | an error if a part of the number would be lost. `int(round(x))` says that it may. A float is rounded to `s` digits, because it seldom has so few |
| `int(t)`, `decimal(t, p, s)`, `float(t)` of a text | missing if the whole text is no number as a program writes it, or one that the type does not have, such as `1e999`. An int has only digits, a decimal can have a point, and only a float an exponent |
| `text(x)` | the value as a program writes it. A float has the fewest digits that read back as the same number: `1.5`, `100.0`, `1e+300` |
| `median(x)`, `quantile(x, q)` | between the two nearest values, in proportion. `q` is the same for all rows, and 0.5 for a median |
| `std(x)` | that of a sample, divided by `n - 1`. Missing for one value, and exactly 0 if all are the same |
| `corr(x, y)` | over the rows that have both. Missing for one row, and if one side does not vary |
| `left`, `right`, `substring` | count characters from 1. What lies outside of the text is left out |
| `replace(x, a, b)` | leaves the text as it is if `a` is empty |
| `length`, `lower`, `upper` | go by code points, one for one: `ß` stays `ß` |
| `floor(at, D)` | the last whole multiple of `D` since 1970 in UTC. For bars that begin at midnight elsewhere see [days](#days-and-time-zones) |

### Where missing values come from

An expression has no `?` only if a rule shows that it is never missing. It has one

- if an operand has one, but for the operations above;
- as a column of a row that need not be there: of every lookup, and of a table with one row that a
  condition can drop;
- as `prior(…)` and `next(…)`, and as every aggregate along a window that can be too short;
- if the operation can be missing for operands that are there, such as `/`, unless the divisor is
  a number other than 0 that is written out;
- as an aggregate that is missing for no values. Over all members of a group of `each group of`
  there is at least one, so with an argument without `?` and without `where` the result has none.
  The same holds for a window that always has the current row in it. `count`, `sum`, `any` and `every`
  are never missing for no values.

**Whoever has asked knows.** Where `x is present` is known to be true, `x` has no `?`: in the
branch of an `if`, to the right of an `and` or `or`, and below a `where`. Such a fact is about one
row. Where `prior`, a window or an aggregate goes on to another row, `x` has its `?` back, unless
a `where` has asked it of every row that is left.

### Common types

Both results of an `if`, the two sides of `otherwise`, and all arguments of `least` and `greatest`
get one common type. It is found from all of them at once, so their order plays no part. Numbers
become a float if one is a float, else a decimal if one is a decimal, else an int. The decimal has
the most digits after the point and the most digits before it that one of them has, at most 38
together. An int column counts with 19 digits, and one that is written out with its own.

### Days and time zones

**A date is a day, not a moment.** It has a beginning and an end only in some time zone, so a date
that says when something happened carries one: `date in "America/New_York"`. Dates of two zones
cannot be compared, because they are days in different places. `date(d)` drops the zone.

For a date `d` and a zone:

- The **beginning** is the first moment that has the local date `d`.
- The **end** is the first moment from which on every local date is later than `d`.

Mostly the end of a day is the beginning of the next one, 24 hours later. But there are days of 23
and 25 hours. There are zones in which a clock went back over midnight, so that a date came again
after it had seemed over. And there are dates that a place never had: Samoa went from 29 to 31
December 2011. Such a date begins and ends where the day before it ends.

- `midnight(d, Z)` is the beginning. `instant(d, 09:30, Z)` is the first moment of the date with a
  local time of 09:30 or later. So of a time that comes twice it is the first, and a time that the
  clock skips becomes the next one there is.
- `date(at, Z)` is the local date, and `floor(at, 1 day, Z)` its beginning. `floor(d, 1 week)` is
  a Monday.
- **Days, weeks, months, quarters and years are no lengths of time.** They are added to dates:
  `d + 1 month` keeps the day, or takes the last one of a shorter month. `ts + 1 day` is refused,
  because it does not say of which place. `ts + 24 h` is a length.
- A date minus a date of the same zone is an int, the number of days.

The rules of the zones are part of the engine, so they do not depend on the machine. They are used
for the years 1970 to 2199, and a moment or a date outside of these is an error.

## Tables

A table is a finite *sequence* of rows. Besides its columns it has

- a **key**: columns that say who a row is;
- **series**: columns that say which rows stand in one line, such as the trades of one symbol;
- a **time**, which puts the rows of a line in order. It is a **clock** if it also says when a row
  happened, as every `time` of an input does.

**Nobody checks a key of an input.** Two rows with the same key are an error only for a lookup
that asks for this key, because there it matters which of the two is meant.
[A lookup is made](#errors) for every row, also if the value is not needed in the end.

The rows of an input stand by its series and then by its time, a missing value last. Rows of one
series and one time stay in the order of the source. For an input that is the order of the data:
of the files as they are given, and in each file as its rows stand, however many threads read
them.

### How a table is made

Each step takes the finished result of the one before.

1. **Rows of the source.** A `where` keeps those for which its condition is true. False and
   missing both drop a row. A dropped row computes nothing, also in lines above the `where`.
2. **Groups.** `each group of T by a, b` makes a group of all rows with the same `a` and `b`. The
   members stand [by time](#aggregates). Every such group has a member. `one group of T` makes one
   group, also of no rows. From here on a group is one row.
3. **Roles and order.** `each row of T` has the key, the series, the time and the order of `T`. A
   table of groups has the group keys as its key. If one of them is made from the time of `T`, it
   is the time here, and the others are the series; if several are, the program says which one
   with the word `time`. If `T` has no clock, a key that is a moment and never missing takes this
   place, or a date for which the program says `time`. It only puts the groups in order, and is no
   clock. The header settles that: a `where` in it can say that a key is there, and one in a line
   below comes too late. The groups stand by series and time, or by the keys if there is no time.
4. **Columns.** Each line gives every row one value. A line can use only lines above it, so there
   is always an order in which they can be computed.
5. **`having`** keeps the rows for which a condition on the finished columns is true. It never
   changes a value in a row that stays, so a window in step 4 still sees the rows that go.
6. **`sort by`, then `first n rows`,** or the first n rows for each value of some columns.
7. **`keep only`** leaves the named columns, in this order. The rows and their order stay, also if
   the columns that they were sorted by go. Without a column of the key the table has no key any
   more. Without one of the series or the time it has neither series nor time, so a timed table is
   then [open](#known-at).

**`sort by` changes the sequence in which the rows are given out,** in this table and in all that
have its rows one by one, with `each row of` or `keep only`. The result, `first n rows`, and rows
that are the same in another `sort by` go by it. It does not change series and time: a window goes
by those, and takes rows of one series and one time as the source gives them. Aggregates go by the
time, too, [if there is one](#aggregates).

**The text can be read from top to bottom.** A `where` must stand above every line that looks at
other rows of the table, because the filter is carried out first.

### What a name means

In a table of rows: a line above, then a column of the source, then a value of the program. In its
own line, a name means the column of the source. `trades.price` is that column anywhere.

An aggregate in a table of groups goes over the members, so in it a name is a column of the
member. The same holds for `where`, which chooses the members. A row of another table that a `let`
has found belongs to the whole group, so it has no name there. **If the same name also stands for
another value above, the program is refused.** After `volume = sum(volume)` nobody could be sure
what `sum(volume)` adds up.

In front of a dot stands a row, so there values and columns play no part. The name is a row of a
condition around it, then a row or rows that a line above has found, then the source itself, then
a row that the source defines, then a table of the program with one row. A row that a table
defines under the name of the table itself is refused where somebody reads it.

### Files

`use a, b from "F"` gives the text the names `a` and `b` of the file `F`. The files are one program,
in which `F` stands above every file that uses it, and the program itself last. So "above" means the
same as in one text, and nothing here needs a rule but for names.

- What `F` declares is another thing than what any other file declares, also under the same name. A text sees
  what it declares above and what it has taken. Everything else in `F` keeps the meaning that it has in
  `F`: the body of a function, a definition, or a table with parameters never meets a name of the
  text that uses it.
- A name can be taken from the file that declares it, unless it begins with `_`. What `F` has taken
  itself is not among its names.
- A table with parameters of `F` can be about a table that the text which uses it has not taken. A name in an argument is a column of that table,
  as always. If a value or a table above the use has it, too, the program is refused, because whoever reads it cannot see the column.
- `F` cannot use itself, also not through others, and it has no `parameter`. Several files can use the same
  one, which is then there once.
- The names of files are only names. Who runs the program gives their texts.

### Functions of a program

`function f(a, b) = E` gives the expression `E` a name. A use `f(x, y)` means the tree of `E` with the
trees of `x` and `y` in the places of `a` and `b`, as if in brackets. It is written out before
anything else on this page is looked at. So types, missing values and what a row may know are those
of the tree at the use, and nothing here needs a rule for functions.

- **A name in `E` has one meaning, settled where the function stands:** a parameter, a value for the
  whole program above it, or a function above it. Nothing at the place of a use can change it.
  Everything in `x` and `y` means what it means at the use.
- `E` names no table and no column, so a function gets rows only through its parameters.
- A function cannot use itself, and what is written out has at most 100,000 parts for each use.

### Definitions and measures

`define d = E` and `measure m = E` stand at the end of an input or a table `T`. They give a name to a value of each row of `T`, or
of many of its rows. A use means the tree of `E` in brackets, and is written out like that of a function. So these need no rule
for types, missing values or later data either.

- **Each name in `E` is settled in `T`:** a row of a condition inside of `E`, a column of `T`, a definition of `T` above it, or a value or a table
  of the program above it. At the use, the columns are those of the row or the rows for which `E` is asked. A row with a name in
  `E` is another one than a row with the same name at the use.
- `E` is checked where it stands, also if nobody uses it: for `define` as a line of `each row of T`, for `measure` as one of `one group of T`.
  What was accepted there works at each use. So an `otherwise` in it can be of no use where a value is known to be there.
- **Of a row that is not there, `r.d` is missing,** as a column of it is. It means `E if r is present else missing`.
- `define` is a value of one row and looks at no neighbors. It can be a row of another table. `measure` is not the same as a column:
  it is computed from the members each time, so `m` for a group of groups is right where a mean of means is not.
- `m(where C)` adds `C` to the condition of each aggregate in `E` that goes over the rows of `T`.
- **`T` hands a definition on** to a table with `keep all`, or through `keep only`, if every column that `E` names is there and is the one of `T`.

### Tables with parameters

`table f(A, b, c = E): H L` is a pattern: a header `H` and lines `L` in which the parameters stand for tables or for values. `table t = f(X, y)`
means the table `t: H L` with `X` in the places of `A`, and the trees of `y` and `E` in those of `b` and `c`, as if in brackets. It is written out before
anything else is looked at, like a function. So it needs no rule for types, missing values or later data.

- **What is given for a value is settled first,** as a value of a row of the table that `H` goes along. Nothing in `L` can change that.
- **A name in `H` and `L` is** a parameter, a line above in `L`, a column of the source, or a value, a function or a table of the program above the pattern. What
  stands below the pattern has no meaning in it, also if it stands above `t`.
- **If the source is a parameter, a name that is both something of it and something above is refused.** Of it are its columns and definitions, and above are values
  and tables. The text of the pattern does not show the columns. So a new column in the input stops the program and does not change its result.
- **What `X` and `t` are called plays no part in `L`.** `A.x` is the `x` of the table that is given, whatever else is called `x`, and only a parameter in front of a dot,
  `of`, `as` or `[` stands for a table.
- The definitions of the pattern are those of `t`, so in them `f` is another name for `t`. A value that reads columns of the source means nothing there.
- The pattern itself is not checked further than that each parameter is used, and only for tables or only for values.
- An `otherwise` or a mark for later data can be right for one table and of no use for another one. It is refused if no table needs it.

## Looking at other rows

### Rows of another table

**They stand by time, and rows of one time as the table gives them.** Without a time, all of them
stand as the table gives them. So rows of several series that have one time stand by series,
unless a `sort by` says something else.

- `last(T of k from a through b)` is one row or none: the last one, in this order, whose series
  are the *same as* `k` and whose time lies in the cut. `from` and `through` count the bound
  itself, `after` and `before` do not, and `at b` is both. A bound that is missing lets nothing
  through.
- `known by c` keeps the rows that are [known](#known-at) by `c`.
- `T[k]` is the row with this key, or none. A cut can stand behind it. If two rows have the key,
  that is an error, whatever the cut lets through: it is no key then.
- `total.x` is a column of the only row of a table that has one row, such as one made with
  `one group of`.
- A cut goes by time and takes **all rows of that time**. If several quotes have the time of the
  trade, `through ts` finds the last of them in the order of the data.
- A lookup never changes the number of rows.

**Many rows** of another table have no value by themselves. An aggregate goes over them, and a
`let` can give them a name:

- `trades of sym from ts - 5 min before ts` are all rows of a series in the cut. They are the rows
  from which `last(…)` takes one.
- `quotes of sym valid from a through b` are the rows in the cut, and the last one up to `a`. So it adds at most
  one row, and none if one stands exactly at `a`, or if `b` is before `a`. **All other bounds hold for that row, too:** `before b` leaves
  out one at `b` also if `a` is the same time, and with `known by` it is the last one of those that are known by then. So no program knows more than
  without the word, and the [rule](#the-rule) stays as it is. `for up to D` keeps the row only if it is at most `D` older than `a`. A condition on the
  rows chooses before that. So it reads the other table alone, or asks whether one of its columns equals a value of the current row.
- `orders as o where o.cust == id` are all rows for which the condition is true. Only `o.…` names
  the row that is asked about. Everything else is the current row. A comparison that names no
  column of the rows is refused if it has a name that both tables have: it would be true for all
  rows or for none, and whoever wrote it meant the rows. So is an argument, as in
  `arg_max(o.price, size)`. Each comparison counts by itself, also inside of an `if`, an
  `otherwise` or a value. Only a name can stand for what is missing about the rows, as in
  `o.open otherwise open`. The condition can be of any
  kind. Without an equality each row is compared with all rows of the other table, which takes
  long for two large ones.
- In `sum(many.size)` the current row stays as it is, and only `many.…` changes. An aggregate goes
  over one such name. `count(many)` counts the rows, and `exists(…)` is true if there is one.

### Rows of this table

- `prior(e, n)` is `e` in the row `n` places before, in the same series. `next(e, n)` goes the
  other way. Both are missing if there is no such row.
- `history of`, `last n rows of` and `last D of` go over the current row and those before it in
  its series. `last D of` takes those with a time after `t - D`.
- `within k` goes over all rows of the table with the same `k`.
- `next n rows of` and `next D of` go over the rows after the current one.

**`history of` and `last … of` never go past the current row,** also not to a row of the same time
that comes later in the table. Rows of one table have a place, and the row does not know those
behind it. That differs from a cut into another table, where no place says which of two rows was
first.

**`last n rows of` is full or missing.** `mean(last 20 rows of price)` is missing in the first 19
rows, and so is every other aggregate over it, `count` too. A missing `price` in one of the 20
rows is skipped. `last up to 20 rows of` takes what is there, and so does `next 20 rows of` at the
end of a series.

A table with `one group of` has a single row, so a window over it would be that row. It is
refused, because whoever writes `last 20 rows of price` there means the rows of the source.

In an aggregate along a window the row that is walked is the current one. So in
`mean(last 20 rows of price - prior(price))` each of the 20 steps has its own `prior`.

**A window makes another row of this table the current one, and a row of another table does not
come along.** So `prior(o.price)` in the condition behind `orders as o where`, and `prior` of a
column of many rows, mean nothing and are refused.

### Aggregates

An aggregate goes over one sequence of rows. A row takes part if the `where` of the aggregate is
true for it and all arguments are there.

**The rows stand by time, and those of one time as their table gives them.** Without a time all of
them stand as the table gives them. This is so for the members of a group, for `within`, and for
rows of another table. So in bars over all symbols `last(price)` is the last price of all, and not
that of the last symbol. In a table without a time it is the last one after a `sort by`.

- The `count` and the `sum` of nothing are 0, `any` of nothing is false and `every` of nothing true. All others are missing.
- `any(c)` is true if `c` is true for a row, and `every(c)` if it is false for none. A row for which
  `c` is missing settles neither of them, so `every(c)` is always `not any(not c)`.
- `count(distinct x)` counts the values of which no two are *the same as* each other.
- `first` and `last` are the first and the last value that is there, in the order of the rows.

- `arg_max(price, size)` is the price of the row with the largest size, and of several such rows
  the first one.
- `time_mean(q.bid)` goes over rows of another table that are cut at an end `B`, and over the row
  that is valid at the start `A` in any case. The value of a row with the time `t` counts from
  `max(t, A)` until the time of the next of these rows, or until `B`, and no longer than until
  `t + D` with `for up to D`. The result is the sum of value times length by the sum of the lengths,
  both over the values that are there. If that is 0, it is the value of the last row, if it is
  there and not older than `D` at `B`. This is what a cut that ends a moment later tends to. Rows that
  are not known yet are no next rows, so before one of them the value holds until `B`.
- A sum of ints or decimals is exact, and an error only if the final sum does not fit.
- **A sum of floats depends on the order in which it is added up,** and threads add up in another
  order each time. Mostly only the last digits differ from run to run. Where large numbers cancel
  each other, more does: `1e16`, `1.0` and `-1e16` add up to 0 or to 1. The same holds for a mean,
  a `std` and a `corr`. This is the one place where the same data do not always give the same result.
- `median`, `quantile`, `std` and `corr` round ints and decimals to floats first. So two ints above
  2^53 can be one value for them. A NaN or an infinity among the values makes `std` and `corr` NaN,
  also where the other side does not vary. The squares behind them have to fit a float too: numbers
  that differ by less than about 1e-162 count as the same.

### Errors

A number that does not fit, a second row for a key, a value that the type of an input does not
allow: such an error ends the program, **if the result needs the value**. So these cause no error:

- a row that a `where` has dropped;
- in what an aggregate reads of another table, such as `o.size * o.size`: **an int that does not fit**
  in a sum, a difference, a product or a minus, in a row of that table that no row of this one asks
  for. SQL has the same rule for a row that a query does not need;
- a line that nothing uses, and a column that neither the result nor a table on the way to it
  reads;
- the branch of an `if` that is not taken, the right side of an `and` that is settled, and the
  second value of an `otherwise` that is not needed.

Some values are computed for every row, whether this row needs them or not, because they are about
other rows, too:

- the condition of a `having`, and the values of `sort by`;
- **all that a window goes along**, also if the window is still too short. So `prior(x * y, 7)` is
  an error if `x * y` does not fit in one row of the table, even in one of the last 7;
- **an aggregate**, for every group or row, also in the branch of an `if` that is not taken. So
  `sum(x) if count() > 1 else 0` is an error if the sum of any group does not fit. In a `where`
  that is every row that reaches the aggregate: the parts of an `and` are gone through one after
  the other, and a row that one part drops does not reach the next;
- **a lookup by key**, in the same way. So `0 if x else T[k].y` is an error if two rows of `T`
  have the key `k`, also where `x` is true.

But if nobody reads the column at all, none of this counts.

**In two cases it is open whether the program ends.** An implementation can compute a value that
is not needed, and then the error counts. Or it can leave it out, as the engine often does. So a
program must not rely on either.

- *A row has an error and only a later step leaves it out.* That step can be a second `where`,
  `having`, `first n rows`, a condition of a table further down, or a lookup that asks for other
  rows. A `where` above the calculation is the way to keep such a row out.
  An aggregate over rows of another table is such a lookup. What depends on one of these rows alone
  can be computed for all rows of that table, before anybody chooses some. That is `abs(o.size)` in
  `sum(abs(o.size))`, a part of the condition behind `as o where`, or the `where` of the aggregate.
  What also reads the current row, or stands behind a `where` or an `if` that is not true for the row,
  is computed only for the rows that are asked for. An int that does not fit counts only for them, too,
  but not in a condition behind `as o where`. With `valid from` and in a `time_mean` it can count for
  an earlier row of the same series as well, because somebody has to look for the one that is valid.
  But not if the start is missing or lies after the end, as no row counts then.
- *A `where` reads a line of the table, but only in the branch of an `if` that is not taken.* The
  line can have been computed before the condition is.

If there are several errors, it is open which one is reported.

## What a row may know

A table with a clock promises that a row uses only what was known at that time. Breaking this
promise is the easiest way to fool oneself in a test on old data, and nothing in the result shows
it. So the checker proves it before it reads any data, and refuses a program for which it finds no
proof.

### Known at

Each table has one of three states.

- **Constant:** an input without a time, and every table without a clock that is made only from
  constant ones. It counts as known from the beginning. That is an *assumption*: a list of today's
  companies was not known ten years ago.
- **Timed,** with a delay `d`: a row is known at its time plus `d`, and at the
  [end](#days-and-time-zones) of its time if that is a date. If its time is the beginning of a
  [period](#periods), a row is known at the end of that, plus `d`. An input has the delay that its
  line `known ts + 2 h` states, or 0. That is an assumption too: no row comes later than that.
- **Open:** everything else, such as a total of all trades. It is complete only when the data end.

**Nothing leads back from an open table.** If a table has a clock, it can use an open one only
with the mark that comes next. A report without a time can use everything, because it has no
moment at which it could know too much.

**`hindsight`** marks a column that may use later data. Whoever uses it needs the mark too, so it
cannot get lost. A mark that is not needed is refused. `hindsight table` marks a whole table,
which is then open.

### The theorem

Take two sets of data that are the same up to a moment `m`: the constant inputs are equal, and so
are, for each timed input, the rows that are known by `m`. After that they can differ in any way.

> If the checker accepts a program and it runs on both without an error, then every timed table
> has the same rows that are known by `m`, in the same order, with the same values in all columns
> without the mark `hindsight`.

So nothing that happens after `m` can change a row that was known by then.

**The proof takes each aggregate as a function of its rows, and a sum of floats is none yet**
([see above](#aggregates)). So today the theorem holds for programs in which only the result shows
sums and means of floats, and for these columns up to the order of adding up. If a `where`, a
`having`, a `sort by`, a lookup or a function such as `round` reads such a sum, the order can
change which rows there are. That is no look into the future: two runs on the same data can differ
in the same way. With sums that always have the same bits, this restriction would go away.

What it does not say: that the stated delays are true, that constant inputs were known, or that
the engine does what this page says. The last point is what tests are for. One of them changes all
data after a random moment, and compares (`tests/sancho_slow/`).

### The rule

For each expression `e` the checker finds two numbers, both measured from the time of the row:

- **until(e)**: how long after that time the value can still depend on new data. *Never* if it
  cannot, *always* if no bound is known.
- **high(e)**, if `e` is a moment: the most that it lies after that time.

**What no line below covers has the bound *always* and no high.** So a rule that somebody forgets
refuses a program, and never lets one look ahead.

| `e` | until(e) |
| --- | --- |
| a literal, a value of the program, a column of a constant table | never |
| a column of a row of the source, or of a member of the group | the delay of this table. For the `where` and the keys of a table of groups that of the source |
| a column with the mark, a column of an open table | always |
| a name above | that of its line |
| any operation or function, and an aggregate over the members of a group | the largest one of its operands, and of the condition behind `where` |
| `prior(e)`, and an aggregate along `last … of` or `history of` | the largest one of its arguments, the condition behind its `where`, and the delay of this table |
| an aggregate along `within k` | the same with all `k`, if the time of the table is among them. Else always |
| `next(e)` | always |
| a row of a constant table, and every column of it | the largest one of its keys and bounds |
| a row of a timed table `U`, and every column of it | the same, and at least the **end of its cut** |
| an aggregate over many rows of `U` | the same, its arguments, the condition that chooses the rows, and that behind its own `where` |

The end of a cut into `U`, whose delay is `d`, is the smallest number that applies:

| Cut | End |
| --- | --- |
| `through b`, `at b`, `before b` | high(b) + `d` |
| `T[k]` with the time of `T` among the values of the key | as for `at` that value |
| `known by c` | high(c) |
| `before b`, if all times of `U` and `b` lie on one grid of the width `w` | high(b) - `w` + `d` |
| none of these | always |

The last but one is there for bars. A bar of five minutes from 14:30 is known at 14:35. The bar
*before* `floor(ts, 5 min)` ends at that moment or earlier, so it is known, and
`last(bars of sym before floor(ts, 5 min))` is accepted. A time lies on a grid if it is
`floor(…, w)`, a group key made so, or one of these plus a multiple of `w`.

A program is checked with the values that are given for its parameters. What is calculated from
them and from literals is one value, as if it stood there. So whether `through ts + wait * 1 s`
looks ahead depends on the value of `wait`, and the program can be accepted with one value and
refused with another.

| `e` | high(e) |
| --- | --- |
| the time of the row | 0 |
| the time of a member of the group | the delay of this table minus that of the source |
| `e + D`, `e - D`, for a length `D` that is known before the data are read | high(e) + `D`, high(e) - `D` |
| `floor(e, D)` | high(e) |
| `prior` of the time | 0 |
| the time of a row found with `through b`, `at b` or `before b` | high(b) |
| `greatest(…)`, `… if … else …`, `… otherwise …` | the largest |
| `least(…)` | the smallest one of the operands without a `?`. If there is none, the largest one of all |

A member of a bar has its own time, which lies up to the width of the bar after the beginning. So
`mean(price - last(quotes of sym through ts).mid)` in a bar needs no mark: every quote that it
finds is known when the bar is.

The last line needs care. `least(q.ts, ts + 1 s)` is at most `q.ts`, but only if there is a `q`.
If not, it is `ts + 1 s`, and a lookup with this bound sees one second into the future.

### Days in the rule

A date counts from its end. So the closing price of 3 March is known at the end of 3 March, and a
trade of that day cannot use it. **A time that is a date always has its zone.** Without one it has
no end, so nobody could say when its row is known. `date(d)` takes the zone away: a group key that
is made with it is no time, and a bound that is one is refused. How much later or earlier a day
ends than the moments in it depends on the zone, so the checker takes three lengths from its
rules:

- **longest**: from the beginning to the end of its longest day. That is 25 h in most zones with
  summer time, and more where a place has changed its zone.
- **step**: the most that lies between the ends of two days that follow each other, mostly the
  same number.
- **return**: the longest time for which a date can come back that seemed over. It is 0 in all but
  a few zones. In St. John's, Goose Bay and Moncton it is not: for years their clocks went back at
  00:01, to 23:01 of the day before.

For a date in a zone, high is about its end.

| `e` | high(e) |
| --- | --- |
| `date(at, Z)` | high(at) + longest |
| `date(at, Z)` minus one or more days or months | high(at) + return |
| any other date `d` minus one or more days or months | high(d) |
| a date plus `n` days. `n` is at least 0, because there is no other way to write it | its high + `n` times step |
| `floor(d, 1 month)` and others of a date | high(d) |
| `midnight(d, Z)` | high(d - 1 day) |
| `instant(d, c, Z)` | high(d) |
| `floor(at, 1 day, Z)` and others of a moment | high(at) |

The end of the cut `before b` into a table whose time is a date is high(b - 1 day) plus its delay,
and if `b` is `floor(d, …)`, that of `before d`. So `last(daily of sym before date(ts, Z))` is
accepted for New York, and `through date(ts, Z)` is not.

### Periods

`floor(…, 1 month)` is the beginning of a period of the calendar, as a date or as a moment in a
zone. The others are a day, a week, a quarter and a year. **A table that is grouped by the
beginning of a period of its source's time has this period,** and so has every table of its rows.
A row is known when the last day of its period has ended for good, plus the delay. All numbers
above are measured from there for such a table. No other time is the beginning of a period for the
rule: an input does not say it, no table has the rows of two others, and none calculates a new
time for its rows.

A period `P` **divides** a period `Q` if both are in one zone and each `P` lies within one `Q`: a
day in all others, a month in a quarter and a year, a quarter in a year. A week divides no other
one.

- **rest** of a period is how much later it ends than its first day, at most: the most days that
  it can have, less one, times step. If its beginning is a moment, it is that plus longest.
- **least rest** is the same, at least: 24 h for each of the least days that it can have, less
  one, minus the difference between the smallest and the largest distance of the clocks in the
  zone from UTC. If its beginning is a moment, 24 h more.

| `e` | high(e) |
| --- | --- |
| the time of the row, or of a member, if its table has a period | what the lines above say, minus the least rest |
| the first day of the period of the row, plus `n` days, if the shortest period has more than `n` days | 0 if that is less |
| `prior` of the time | as the time |

A bound **begins a `P`** if it is the `floor` to a period that `P` divides, the time of this table
or of its source and that has such a period, the day of one of these in the same zone, or a date
that is one of these plus or minus a whole number of `P`. If `U` has the period `P` and the delay
`d`, the end of a cut into it is:

| Cut | End |
| --- | --- |
| `before b`, and `b` begins a `P` | high(`b` - 1 day) + `d`. For a moment high(b) + return + `d` |
| `before b` else | high(`b` - 1 day) + rest + `d`. For a moment high(b) + rest + `d` |
| `through b`, `at b`, or the time of `U` among the values of a key, if `b` is the time of this table or of its source and begins a `P` | 0 + `d`, or for a member the delay of this table minus that of the source, plus `d` |
| the same, if `b` is a date that begins a `P`, minus one or more days or months | as `before` that date |
| the same else | high(b) + rest + `d` |
| `known by c` | high(c) |

And high(`b` - 1 day) is 0 if `b` is the first day of the period of the row plus this period: that
day is the last one of it. So `last(daily of sym before month + 1 month)` is the last day of the
month.

These lines need two facts about the zones. **A date that is skipped does not come later,** and
**no date comes back after a whole other day.** They are true for all zones in the years 1970 to
2199, and a test has to keep them true when the rules of the zones are updated.

### The delay of a table

- `each row of T` has the delay of `T`.
- `each group of T` by the time of `T` itself has it, too, and its period.
- `each group of T by start = floor(ts, w)` has the delay of `T` plus `w`: the last member can
  come `w` after the start.
- `each group of T` by `day = date(ts, Z)` has the delay of `T`, because a date counts from its
  end.
- `each group of T` by the beginning of a period has this [period](#periods) and the delay of `T`.
- If `T` has a period itself, its rows are known so much after their time as the rest of that. So
  the last three add this rest, but for a period that the one of `T` divides. Quarters that are
  made from months are known when they have ended. Months that are made from weeks are known up to
  six days later, because a week can begin in one and end in the next.
- Without such a key a table of groups has no clock, and is constant or open.

**A table with a clock is accepted** if its source is not open, and until(e) is at most

- the delay of the source, for each `where` and each group key of a table of groups. It is
  measured from the time of the source row, because there is no group yet;
- the delay of this table, for each `where` of a table of rows, each `having`, each value of
  `sort by` and `for each`, and each column without the mark.

And `first n rows` needs the time of the table behind `for each`: which rows are the first ones of
all is settled only at the end.

### Why it holds

By induction over the tables of a program. Inputs fulfil the theorem by assumption, and constant
tables are equal in both runs. Fix a timed table `T` with the delay `d`. Its time is a moment or a
date with its zone, so it has an end. Call a row *due* if this end plus `d` is at most `m`. Rows
of the two runs *match* if they stand in the same place among the due rows of their table.

**A value is the same for matching rows,** if the time of the row plus until(e) is at most `m`. By
induction over `e`:

- *Columns, literals, operations.* Columns are equal because the rows match, and until of an
  operand is at most that of the operation.
- *A row of a constant table.* The table, the keys and the bounds are the same.
- *A row of a timed table `U`.* The keys and bounds are the same. A row `u` that passes the cut is
  known by `m`. For `through b`: its time is at most `b`, so it is known at most at `b` plus the
  delay of `U`, and that is at most the time of our row plus the end of the cut. For `before b` on
  a grid the time is at most `b - w`. For `known by c` it is known by `c`, by definition. So all
  rows that could be found are due in their run. The due rows of `U` match, by induction over the
  tables, and stand in the same order. So the same row is found, or the same rows: the condition
  behind `where` reads only the current row and theirs. An aggregate is a function of the rows
  that it gets, in their order.
- *Rows before the current one.* They have no later time, so they are due as well. Their matching
  rows are those before the other current row, because one more would be due and would match.
  Along `within k` with the time among the `k`, all rows have the time of the current one. Which
  of these rows take part is settled, too: the condition behind `where` and the values of `k` are
  values of rows that are due, and until counts them.
- *Bounds that are days.* From the end of a day on every date is later, also than each earlier
  day. So an earlier day never ends later. A moment lies between the beginning and the end of its
  local date, so that end comes at most *longest* after it. The day before ends at most *return*
  after any moment of the day, by the meaning of these words. The first day of a period is no
  later than any day in it. A day that is not skipped has begun when the day before ends for good,
  so `midnight(d, Z)` is no later than that, and `instant(d, c, Z)` no later than the end of `d`.
  The beginning of a period is the beginning of the date of `at` or of an earlier one, which has
  begun by `at` because of the two facts.
- *Periods.* Of two periods of one kind the one that begins later ends later. So the time of a row
  before this one begins no period that ends after that of this row. If `b` begins a `P`, every
  day before `b` lies in a `P` that ends before `b`, so `before b` lets through only periods whose
  last day is at most `b - 1 day`. Otherwise the last one that gets through has begun by `b`, and
  ends at most its rest after that. If `P` divides the period of this row, the `P` that begins
  with it ends with it at the latest. *The least rest:* let `o` and `p` be the distances of the
  clocks from UTC just before the first day ends and when the last one has ended. Then the first
  ends at most at its midnight minus `o`, and the last one at least at its own minus `p`. Between
  the two midnights are 24 h for each day.

**The same rows are there.** The due rows of the source match. In a table of rows a due row has a
due source row with the same time and the same delay, and `where` has the same value. In a table
of groups, `where` and the keys have the same value for each due row of the source. A member comes
after the time of its group by at most the delay of this table minus that of the source, because
that is how the delay was made. With periods this holds for the ends of them: that of the member
is at most that of the group, or its rest later. So if the group is due, all its members are. The
group in the other run has the same members: one more would have the same key, so it would be due
and would match.

**In the same order.** The rows stand by series, time and the order before, or below a `sort by`
as the source gives them. All of these are the same for due rows. `having` and `sort by` read only
values that are the same. `first n rows` for each time counts only among rows of one time, and
those are all due or none is.

## What is guaranteed

For every program that is accepted, on all data on which it runs without an error:

1. **It ends.** There is no recursion.
2. **The same data in the same order give the same result,** with any number of threads, in memory
   and on disk, but for sums and means of floats, the sign of a zero, and what depends on them.
3. **Types hold.** No value is missing in a column without `?`.
4. **No table has more rows than its source,** but for the single row of `one group of`. A lookup
   never adds a row, and never picks one of two rows with the same key.
5. **No row knows the future,** in the sense of the theorem.

## Decisions

| Decision | One could have | Why not |
| --- | --- | --- |
| `if` refuses a condition that can be missing | taken the second branch, as `CASE` in SQL does | `"low" if salary < 40 else "mid"` would call somebody without a salary "mid", and nobody would notice |
| A lookup finds a missing key by a missing key | never matched it, as a join in SQL does | Groups put missing keys together. A lookup in the table of groups would not find this group |
| `NaN` equals itself | followed IEEE 754 | Sorting and grouping need an order |
| `x / 0` is missing | given infinity, or an error | One row with an infinity makes a mean over all rows infinite, and one row without volume should not end a program |
| `corr` is missing where a side does not vary | been `NaN`, as in SQL | It is a division by 0, and `NaN` would be the largest of all correlations |
| A sum of nothing is 0 | been missing, as in SQL | The size of no trades is 0. Then a sum needs no `otherwise` |
| A result that does not fit is an error | wrapped around, or given a float | A wrong number is worse than none |
| An error counts only if the result needs the value | counted in every column | The engine would have to compute what nobody asked for |
| Definitions and measures are no columns | been columns that are computed only if needed | `keep all` would bring all of them into the result, and a measure has no value for one row |
| In a table with parameters, a name that is a value above and a column of the given table is refused | let the column win, as in other tables | Whoever reads the text does not see the columns, and a new one would change the result |
| A decimal column and a float column do not mix | converted one of them | The program says which digits it is ready to lose |
| `otherwise` beside a sum needs brackets | had a strength of its own | `price - fee otherwise 0` has two readings. Both fit by their types, and they differ where a fee is missing |
| `20 rows` means 20 rows, or missing | taken what is there | A mean of three values looks like one of 20 |
| A date is known at its end | known at its beginning | A trade in the morning could use the closing price of the same day |
| A window does not see later rows of the same time, a cut into another table does | been the same for both | Rows of one table have places, and rows of two tables have only their times |
| A name with two meanings in an aggregate is refused | let the source win | The reader cannot see which one is meant |
| A table with a clock but without a proof needs the word `hindsight` | run, with a warning | A result that looks good is no reason to go back and read a warning |
| A mark that is not needed is refused | been ignored | Whoever marks everything to be safe learns nothing from the marks |

**Open.** Exact sums of floats would make every result the same in each run, and the theorem hold
for every program. They cost more time. Comparing an int column with a float column is refused
today. It could be allowed later, by the exact value, and would break no program.

**Later.** These parts have a design and are not on this page: files that share functions and tables;
sessions; a table made from several tables or from pairs of rows; and a row
for each point in time.
