---
type: Reference
title: "Sancho: specification"
description: "Define what a program in the query language Sancho means."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-26T12:03:44Z" }
---

# Sancho: specification

**Experimental.** The language can still change in every part, also in ways that break programs. This document defines what a program means. The
[README](README.md) teaches the language, and lists under "Not yet" where the implementation on Quixote does less than this text or something else.
Rules that one could decide otherwise are marked **[D1]**, **[D2]**, … and collected in section 11.

Sections 2 to 6 say what a program means. Section 7 says which programs look ahead and are refused, and proves that the others do not. Section 8
relates the language to relational algebra, section 9 lists the guarantees, section 10 is the grammar, and section 12 defines what makes parts of a program usable again. Appendix A is the small core that everything is
written out into, appendix B the functions, appendix C the programs that every implementation must accept or refuse.

## 1. The idea

A program is a list of tables, each made from tables above it. The header of a table says what one row is. Each line below it is one equation that gives
the row one value.

    input trades                                    input customer
      series sym : text                               key custkey : int
      time   ts : instant                             name : text
      price : decimal(12, 4)                          segment : text
      size : int

    table fills: each row of trades
      let quote = last(quotes of sym from ts - 5 s through ts)
      keep price, size
      distance = price - (quote.bid + quote.ask) / 2

    table segments: each group of customer by segment
      customers = count()
      idle      = count(where not exists(orders as o where o.custkey == custkey))
      having customers > 100

There are three ways to look into another table, and each shows how many rows it can give:

- `customer[custkey]`: **brackets give one row or none**, found by the key.
- `quotes of sym from A through B`: **`of` gives many rows**, one series, cut by time.
- `orders as o where o.custkey == custkey`: **`as … where` gives many rows**, by any condition.

A table can have a time. Then it also says when each of its rows is known. A program that lets a row use what is not known yet is refused, unless it says `hindsight`.

## 2. Values

### 2.1 Types

| Type | Values |
|---|---|
| `bool` | true, false |
| `int` | whole numbers from -2^63 to 2^63 - 1 |
| `decimal(p, s)` | multiples of 10^-s with at most p digits, 1 ≤ p ≤ 38, 0 ≤ s ≤ p. p and s are always written |
| `float` | IEEE 754 binary64, with ±∞ and one NaN. -0 and 0 are one value |
| `text` | sequences of Unicode scalar values |
| `date` | days of the proleptic Gregorian calendar, years 1 to 9999. A date can carry a time zone: `date in Z` |
| `instant` | whole nanoseconds since 1970-01-01T00:00Z, in 64 bits |
| `time_of_day` | whole nanoseconds from 0 to below 24 h |
| `duration` | whole nanoseconds, in 64 bits |
| `period` | a whole number of months, or a whole number of days, not negative. A quarter is 3 months, a year 12, a week 7 days |

There is one more value, **missing**, written ⊥ here. A type `t?` has the values of `t` and ⊥. A type without `?` never holds ⊥, and the checker proves that (5.4).

### 2.2 Order and equality

Every type but `period` has a total order. Numbers of different types are compared by their exact mathematical value, without rounding: 2^53 + 1 and `9007199254740992e0` are different. NaN equals NaN and is larger than all other
numbers. **[D1]** Texts compare by code points. false < true. Dates of two different zones cannot be compared, they are days of different length and place. `date(d)` is d without its zone.

There are two kinds of equality, and one rule says where each is used. **[D2]**

- **`==` asks about values.** It gives ⊥ if a side is ⊥. So do `!=`, `<`, `in`, `like`, ….
- ***Same as* asks about identity.** ⊥ is the same as ⊥ and different from every value. The answer is always true or false. The language uses it wherever rows are matched by who they are: groups, keys and
  lookups by key, series, `within`, `distinct`. A program can write `x same as y`.

So `salary / totals[dept].salary` and `salary / sum(salary within dept)` agree for every row, also for those without a dept.

Sorting puts ⊥ last, up and down. **[D3]** *Every sort is stable*: rows that are the same in what is sorted by keep the order that they had.

### 2.3 Operations on ⊥

An operation is ⊥ if an operand is ⊥. The exceptions are `same as`, and:

- `and`, `or`, `not` follow Kleene: `false and ⊥` is false, `true or ⊥` is true, else ⊥ stays ⊥.
- `a if c else b` needs a condition that cannot be ⊥. **[D4]** `"low" if salary < 40 else "mid"` with `salary : int?` is refused: a missing salary would silently be "mid". Write `(salary < 40) otherwise false`, or
  ask `salary is missing` first (5.4).
- `x otherwise y` is x, or y if x is ⊥. `x is missing` and `x is present` are true or false.
- `x in (a, b)` is true if x equals a member, else ⊥ if x or a member is ⊥, else false.
- `least` and `greatest` skip ⊥. They are ⊥ only if all operands are.

`where`, `having`, `split when`, `expect` and `f(… where c)` take exactly what is true. So there the first operand of an `and` that is not true settles it, also if it is ⊥.

### 2.4 Arithmetic

- `+ - *` on ints and decimals are exact, and give an int or a `decimal(38, s)` with s = max(s₁, s₂), or s₁ + s₂ for a product, which is refused if it is above 38. An int counts as `decimal(19, 0)`. A minus in front is for numbers and durations, not for periods. A result that does not fit is an **error**, not a wrong number. If one operand is a float, the other is rounded to a float, and IEEE 754 holds.
- `/` always gives a `float`: the exact quotient of ints and decimals, rounded once. **Where a function has no value, the result is ⊥**: x / 0, ln of a number ≤ 0, sqrt of a negative number, a negative number to a fractional power, 0 to a negative
  power. **[D5]** So the result has a `?`, unless the divisor is a nonzero literal. NaN and ±∞ appear only if an input holds them or float arithmetic overflows. They are values, and nothing skips them.
- instant ± duration; instant − instant is a duration; duration ± duration; duration × int. duration × float is rounded to the nearest nanosecond, halves away from zero. duration / duration is a float.
- date ± period, in the same zone; date − date, also in the same zone, is an int, the number of days. Adding months keeps the day of the month, or takes the last day of a shorter month. An instant plus a period is refused.
- Every other combination is a type error.

`and` and `or` are evaluated from left to right and stop when the result is settled. `if` evaluates the condition and one branch, `otherwise` its second operand only if the first is ⊥.

### 2.5 Days and time zones

A date is a day in some time zone. The time zone data are fixed for a run, and `check` names their version. For a zone Z and a date d:

- **end(d in Z)** is the first instant from which on every local date in Z is later than d. Its **beginning** is the first instant with the local date d, or end(d − 1) if that date does not exist in Z.
- L(Z) is the largest end(d) − beginning(d), D(Z) the largest end(d + 1) − end(d). In most zones both are 25 h or 24 h.
- X(Z) is the largest end(d − 1) − beginning(d), and at least 0: the longest time for which a date that seemed over can come back. It is 0 in all but a few zones. In St. John's, the clocks went back from 00:01 to 23:01 of the evening before, so there X(Z) is more than 0.

These numbers are computed from the data for the years 1970 to 2199. A function with a zone is an error for an instant or date outside of these years.

## 3. Tables

### 3.1 What a table is

A **table** is a finite *sequence* of rows with the same columns, at least one. Its positions keep two rows apart that look the same, so projection never merges rows. Besides its columns the type of a table has:

- the **key** K: a list of columns such that no two rows are the same in all of them; or *hidden*; or *empty*, for a table of at most one row. It is also known whether a table has *exactly* one (5.4);
- the **series** S: a list of columns;
- the **order** O: a list of columns, each up or down;
- the **clock**: none, `instant`, or `date in Z`. In a table with a clock the first column of O is its **time**, upward. Further order columns decide between rows of the same time;
- the **status**: *constant*, *timed* with a **delay** δ ≥ 0, or *open* (section 7).

The key says who a row is. The series say which rows stand in one line, and the order says how. `sort by` changes the sequence in which a table is delivered, and not its series and order: whatever looks along a line (6.1, 6.3, 6.4) uses S and O.

### 3.2 Inputs and parameters

    parameter NAME : TYPE [= EXPR]
    input NAME
      [key | series | time | order] COLUMN : TYPE[?] [down]
      known TIME + DURATION

A parameter is a constant that the caller sets. Its value has the stated type, and is missing only if that has a `?`. If the caller gives none, an error in the default counts, also if nobody asks for the value. Constants, defaults and time zones can only name constants and parameters above them. An operation or function whose operands are all literals or constants, such as `2 * 5 min`, is computed when the program is checked and counts as a literal itself, unless it is ⊥ or an error. In an input, `key`, `series` and `order` can stand on several lines, `time` on one. Key and time columns have no `?`. A `time` is an `instant` or a `date in Z`. The sequence of an input is the order of the source. For a set of files that is the files in the order given, and in each file its rows in order, however many threads read them. If the input has series or order it is sorted by S, then O. Two rows with the same key are an error.

`known at + 2 h` declares δ = 2 h, a constant ≥ 0: a row arrives at most two hours after its time. Without the line δ = 0. If arrival is a column of its own, make that column the time.

**A date is a day, not a moment.** It counts as over at its end. So the closing price of 3 March is known at the end of 3 March, not at its beginning. **[D6]** That is why a time that is a date needs a zone.

### 3.3 The lines of a table

    [hindsight] table NAME: HEADER
      where CONDITION                                also at the end of the header
      let NAME = EXPR                                a helper: a value, a row or many rows. Not in the result
      [hindsight] NAME [: TYPE] = EXPR               a column
      [hindsight] keep NAME, …                       the same as NAME = SOURCE.NAME
      [hindsight] keep all [except NAME, …]          keep, for every column of the source that is not in the result yet
      key | series | time | order NAME [= EXPR] [down]     a column with a role. Without = EXPR it is the source's
      known TIME + DURATION                          a larger delay than the derived one
      expect CONDITION                               the program fails if it is not true for a row
    and at the end, in this order:
      having CONDITION
      sort by EXPR [down], …
      first N rows [for each NAME, …]
      keep only NAME, …

A table can only refer to tables above it. No name is defined twice in one table, so `keep all except price` goes with `price = …`. `keep` is for tables with one source that are not group tables. `hindsight keep all` marks the columns that need it.

**The text can be read from top to bottom.** An expression is *local* if it does not look at other rows of the table being made: no `prior`, `next`, `within`, `this`, `last … of`, `next … of`, `history of`. `where`, every line above a `where`, and every line with a role must be local. In a
group table every `where` stands above all equations. Everything else is refused. **[D7]** Local lines give the same values before and after a filter, so it does not matter that `where` is carried out first.

## 4. The meaning of a table

A table is made in eight steps. Each takes the finished result of the one before.

**1. Bindings.** The header gives a sequence of bindings, each of which binds the source names to rows.

| Header | Bindings, in this order |
|---|---|
| `each row of T` | one for each row of T |
| `each row of T, t from A before B every D` (or `through B`) | for each row of T, and k = 0, 1, … while the point t = A + k·D is < B (≤ B): that row with t. D is written out, a duration > 0 or a period of at least one day. A and B have no `?`. With a duration they are instants, with a period dates in one zone |
| `each pair of A as a, B as b` | each combination, by the position in A, then in B |
| `… of T₁ or T₂` | the rows of T₁, then those of T₂. A column can be named if all have it, with a common type (5.4). If all have the same series, order and clock, the result is sorted by these. A column marked `hindsight` in one of them is marked |
| `each group of T by …`, `one group of T` | as `each row of T`. Groups are made in step 3 |

**2. Where.** Bindings stay for which every `where` is true.

**3. Groups.** For `each group of T by k₁ = e₁, …` the bindings with the *same* keys form a group. So the rows without a key value are one group. The members keep their order. With `split when c` the members of each group are walked in the series and order of T: a new group begins
at the first, and at each one where c is true. In c, `prior(x)` is x in the member before. `one group of T` makes one group, also from no rows. Every other group has a member. From here on a group is one row.

**4. Roles.** This settles K, S, O and the clock. Each of them is inherited by itself, and lines with a role replace what is inherited:

| Header | inherits |
|---|---|
| `each row of T` | everything from T |
| a grid | the time t. As series those of T, or else its key. If T has neither, state one. A hidden key |
| `each group of T by …` | the group keys as key. A group key made from the time of T (the time itself, `floor(time, …)`, `date(time, Z)`, or `floor` of that date) is the time, and the others are the series. If there are several, one must have the word `time` in front. If T has no clock, the same holds for its first order column, or else for a group key of type date or instant, and gives an order |
| `… split when` | the group keys as series, a hidden key |
| `one group of T` | the empty key |
| a pair | a hidden key |
| `T₁ or T₂` | a hidden key, and series, order and clock if all have the same |

Role lines are computed in the order of the text, and can use local names above them. A stated `series`, `time` or `order` in a table that had neither series nor order puts all rows in one line, but for the stated series. A stated `order` alone, in a table with a time, comes after the time. To leave the time out, use `keep only`.
A stated key is checked here, and two rows with the same key are an error. A stated time has no `?`.

Then the rows are sorted by S and O. In a group table its keys, or the group keys if its key is hidden, decide between rows that are the same in them, or sort it alone if there are none. Rows that are still the same stay in the order that they had. **[D8]** Key, series and order columns are always in the result, unless `keep only` leaves them out.

**5. Columns.** The equations are computed in the order of the text, each for all rows before the next. `expect` is checked here.

**6. Having.** Rows stay for which every `having` is true. It uses the values of step 5, so it never changes a value in a row that stays.

**7. Sort and first.** `sort by` sorts. `first n rows for each a, b` keeps the first n rows with the *same* a and b.

**8. Projection.** `keep only` leaves the named columns, in this order. If it leaves out a key column, the key is hidden. If it leaves out a series or order column, the table has no series, order and clock any more, and a timed table is then open. Without this line the columns are: key, series, order, then the others as in the
text.

A program's result is its last table, or the tables that the caller names.

## 5. Names, lines and types

### 5.1 Values, a row, many rows

Every expression is a **value**, a **row** of a table or none, or **many rows**. Columns, conditions, keys and bounds are values. Only `let` can name the others. The checker knows which it is without data, and a value never comes from many rows but through an aggregate or `first`, `last`, `single`.

### 5.2 Names

`NAME of`, `NAME as`, `NAME[` stand for a table above. `this` stands for the table being made. Every other bare name is looked for in this order:

| Where | 1 | 2 | 3 |
|---|---|---|---|
| `where`, group keys, `split when`, and lines above a `where` | local names above | columns of the source row | constants |
| other lines of a table with rows, a grid or a pair | names above and roles | columns of the source row | constants |
| lines of a group table, outside of aggregates | names above and keys | | constants |
| in an aggregate that walks the members of a group (5.3) | columns of the member | names above and keys | constants |

In its own equation, x is always the source's x. `T.x` always names the source's column, and `a.x` that of a pair. With two sources only `a.x` and names above can be used.

**In the last case, if x is a column of the member and a different x stands above, the program is refused** as ambiguous. **[D9]** After `volume = sum(volume)`, a later `sum(volume)` must say `trades.volume`. A group key that is just the source's column is not different.

In `T as o where C`, only `o.x` names the row that is picked. All other names mean what they mean outside, so these runs can stand inside each other. A name of a `rows` or `row` value has columns, `quote.bid`.

### 5.3 An aggregate walks a line of rows

An aggregate evaluates its arguments once for each row of *one* line, and then combines the results. What it walks is written once and holds for all its arguments and its `where`:

    f( [distinct] [WINDOW of] e₁, e₂, … [within k] [where c] )

1. With a window or `within`: rows of this table (6.4). The walked row becomes the current row. So names, `prior` and further aggregates in the arguments mean what they mean there.
2. Else, if the arguments name columns of a `rows` value r: the rows of r. `r.x` is x of the walked row, and everything else belongs to the current row, which stays. That is so for rows of other tables and of this one. So with `let w = last 20 rows of this`, `count(w.close where w.close > close)` counts the days above today's close. All arguments must name the same r. A name in an inner aggregate belongs to that one.
3. Else, in a group table: the members of the group. Names are resolved as in the table above. An aggregate in the arguments walks the members again. An argument or option that reads something, but nothing of the member, is refused, and so is `count(where c)` with such a c: `sum(n)` for a column `n = count()` of the same table would be n · n. For all groups together there is `sum(n within all)`. **[D16]**
4. Else the program is refused: *mean needs many rows*.

`count(r)`, `first(r)`, `last(r)`, `single(r)` and `exists(r)` take the rows themselves. `count()` counts members, and `count(where c)` those with c.

So price and size in `mean(last 20 rows of price, weight: size)` cannot come from different windows. A lookup in an argument, as in `sum(depts[dept].budget)`, is made for each walked row.

### 5.4 Types and missing values

Each operation has the types of section 2 and appendix B, or is refused.

**Common types.** The two results of an `if`, the operands of `otherwise`, and all arguments of `least` and `greatest` get one common type, and the chosen value is converted to it. It is found from all of them at once, so their order plays no part:

- all of the same type: that type. `missing` has no type of its own, and only adds a `?`;
- all numbers: float if one is a float. Else, if one is a decimal, an int counts as `decimal(19, 0)`, s is the largest scale, and p is s plus the largest number of digits before the point, refused if it is above 38. Else int;
- all dates: `date in Z` if all have the zone Z. A plain date if one of them has no zone. Two different zones are refused. **A plain date has no end, so a bound in time does not survive the loss of a zone** (7.2);
- everything else is refused.

The result of an `if` has a `?` if one of the two has one. That of `otherwise`, `least` and `greatest` has one only if all operands have one. So `1 / n if n > 0 else 0` has the type `float?`: that n is not 0 is not looked at.

`x in (a, b)` and `not in` are comparisons and give a `bool`: each member must be comparable with x (2.2), and nothing is converted or rounded. It has a `?` if x or a member has one: `2 in (1, missing)` is ⊥, `1 in (1, missing)` is true. `T₁ or T₂` needs common types too, but never an int or decimal with a float. A column has a `?` there if it has one in any of them.

The expression for a key or series column, in `T[…]` and `T of …`, has the type of that column, or one that it holds without loss: an int for a decimal, never a float for an int. It may have a `?` where the column has none, and ⊥ then finds nothing. Neither does a number that the column has no room for.

**Where a `?` comes from.** An expression has no `?` only if a rule here shows that it is never ⊥. In particular it has one:

- if an operand of a strict operation has one;
- as a column of a row that may be none: of `T[…]`, `first`, `last`, `single`, and of a table with an empty key, unless that table has *exactly one* row. `one group of T` has exactly one, and so has `each row of` such a table. A `where`, `having` or `first` loses that, also in a table further down;
- as `prior` or `next`;
- if the operation can be ⊥ for present operands: `/`, `mod`, `ln`, `sqrt`, `^`, a conversion of a text, and every other function that appendix B or 2.4 says so of, unless the divisor is a nonzero literal;
- as **every** aggregate along a full window (6.4), `count` and `sum` too;
- as an aggregate that is ⊥ on no values (6.2). Over all members of `each group`, without `where` and from arguments without `?`, there is a value, and the `?` falls away for `min`, `max`, `first`, `last`, `arg_min`, `arg_max`, `median`, `quantile`, `decayed_mean` and `mean` without weights. It stays for `std`, `corr` and a weighted `mean`, which can be ⊥ on values too. `rank` and `place` stand only along lines that hold the current row (6.2). They have none if
  the argument has none, there is no `where`, and the window is not a full one.

A stated type cannot take a `?` away.

**What takes it away.** `x otherwise y`, if y has none. And asking: where `x is present` is known to be true, or `x is missing` known to be false, x has no `?`, and a named row is there. That is known in the branch of an `if`, to the right of an `and` or `or`, and in all lines after a `where`, as far as the rules of `and`, `or` and `not` imply it. Here x is a name or a column of a named row.

**Such a fact is about the row for which it was asked.** Where `prior`, `next`, an aggregate or a run goes on to another row, facts about the former row are no facts about that one. So in `prior(f(p)) if p is present else 0` the p inside has its `?` back. After `where p is present` it has none anywhere, because that was asked for every row that is left.

## 6. The meaning of expressions

An expression is evaluated for a current row j of the table being made: a binding, or from step 4 on a row with its roles.

### 6.1 Rows of other tables

    T[e₁, …, eₙ] [CUT]                               one row or none
    T of e₁ [as x]   T of (e₁, e₂, …) [as x]   T as x          many rows
      then [CUT] [where C] [last [up to] n rows]
    CUT:  [from A | after A] [before B | through B] [known by C]     or  at A [known by C]

- `T[…]` needs a visible key with n columns, and gives the row whose key is the *same as* e₁ … eₙ, if it passes the cut. `total.x` is column x of the only row of a table with an empty key.
- `T of …` needs n series columns, and gives the rows whose series are the *same as* e₁ … eₙ.
- `T as x where C` gives the rows for which C is true. `where` needs `as`.
- `from`, `after`, `before`, `through`, `at` compare the first order column of T, included for *from*, *through* and *at*. `known by C` keeps the rows with κ ≤ C (7.1). C is an instant, and T has a clock and a delay. A cut with ⊥ gives no rows. The rows then come in the order O alone, and those that are the same in O in the sequence of T. `last n rows` takes the last n of
  what is left.
- `r is present` and `exists(r)`: there is a row, whatever its columns hold. A column of no row is ⊥.

### 6.2 Aggregates

All skip ⊥: a step takes part if `where` is true there and all arguments are present.

| | if no step takes part | result |
|---|---|---|
| `count(x)`, `count()`, `count(r)` | 0 | the number of steps that take part, of members, of rows |
| `sum(x)` | 0 | int, `decimal(38, s)`, float or duration |
| `mean(x)`, `mean(x, weight: w)` | ⊥ | float: Σx / n, or Σwx / Σw, and ⊥ if Σw = 0 |
| `median(x)`, `quantile(x, q)` | ⊥ | float. With the values sorted as v₀ … vₙ₋₁ and h = q·(n − 1): v at h, or between its two neighbors in proportion. `median` is q = 0.5 |
| `min(x)`, `max(x)` | ⊥ | the type of x |
| `arg_min(y, x)`, `arg_max(y, x)` | ⊥ | y in the first step where x is smallest or largest |
| `first(x)`, `last(x)` | ⊥ | x in the first or last step that takes part. `last(r).x` is x in the last row, present or not |
| `std(x)` | ⊥, also for one | √(Σ(x − mean)² / (n − 1)) |
| `corr(x, y)` | ⊥, also if x or y does not vary | the correlation of Pearson, a float |
| `any(c)`, `every(c)` | false, true | whether c is true in a step, whether c is false in none |
| `rank(x)`, `rank(x down)` | ⊥ also if the current row does not take part | 1 + the number of steps with x before that of the current row. The current row has the x of its own step. Only along rows of this table that hold the current row, also named with a `let` |
| `place(x)`, `place(x down)` | the same | the same, and equal values in rows before the current one count too. So no two rows share a place |
| `decayed_mean(x, span: n)`, `(x, half_life: h)` | ⊥ | Σwᵢxᵢ / Σwᵢ with wᵢ = (1 − 2/(n + 1))^a, or ½^(a/h). The age a of a step counts all rows of the line after it, or for a duration h is the time from it to the latest step. A date counts from its end (2.5). A duration h needs rows with a time |

`f(distinct x)` uses each value once. It is for one argument, and for results that do not depend on an order: `count`, `sum`, `mean`, `min`, `max`, `median`, `quantile`, `std`, `any` and `every`. `down` is for these two only. `first(r)`, `last(r)`, `single(r)` give a row, and with `exists(r)` they take the rows that are there. `count(r)` is an aggregate like the others: along a full window that is too short it is ⊥ (6.4). `single` is an error if there are two. n and h of `decayed_mean` are constants > 0, and q of `quantile` is a constant from 0 to 1.

**Sums.** A sum of ints, decimals and durations is exact, and an error only if the final result does not fit. For floats, `sum`, `mean`, `std`, `corr` and `decayed_mean` are rounded, and so are the functions that appendix B gives within one unit.

**Every result is a function of its arguments. [D10]** For one implementation, with its documented choices and one version of the time zone data, the result of an operation depends on its operands and nothing else. The result of an aggregate depends on its options, the sequence of the arguments that take part, and where this section uses them also on the ages of the steps, counted before
any is skipped, the current row, and whether a full window is full. It does not depend on threads, on batches, on other rows, or on rows that come later. The reference interpreter rounds the exact result once. An accumulator that adds exactly does the same in parallel.

### 6.3 The row before and after

`prior(e, n)` is e evaluated with the row n places before j in the same series as the current row, ⊥ if there is none. n is a whole number ≥ 1 written out, or 1 if left out. So `prior(x - prior(x))` is the change one row earlier. `next(e, n)` goes the other way. Both need an order. A column cannot use itself, not even through
`prior`.

### 6.4 Windows: other rows of this table

They pick rows of the table being made as they are in step 5: those that passed `where`. A window stands at the beginning of an aggregate, or in a `let`: `let recent = last 20 rows of this`, `let market = this within date`. The rows of such a `let` have the columns of the source and the names above the `let`.

| Window | Rows |
|---|---|
| `last n rows of` | the current row and the n − 1 before it in its series |
| `last D of` | the current row and those before it in its series with a time after t − D; all of them, if t − D lies before the first possible time |
| `history of` | the current row and all before it in its series |
| `next n rows of`, `next D of` | rows after j in its series: n of them, or those with a time up to t + D |
| `… within k`, `… within (k₁, …)`, `… within all` | all rows with the *same* k₁, …, or all rows |

**`last` and `history` never go past the current row**, also not to rows of the same time that come later in the table. So `last 10 min` is always a part of `history`. **[D11]** Cuts into other tables go by time and take all rows of that time.

**Full windows.** An aggregate along `last n rows` is ⊥ unless the window has n rows, and in every row that `where` selects all arguments are present. **[D12]** For x = 1, 2 the value of `sum(last 2 rows of x where x > 1)` is 2 in the second row. `last up to n rows` takes what is there. The same holds for `last n rows` at the end of 6.1.

### 6.5 Functions of the program

`function f(a, b) = EXPR`: a use f(x, y) means the tree of EXPR with the trees x and y in the places of a and b, as if in brackets. The body can only name its parameters, constants, and functions above it. A constant in it keeps its value, whatever its name means where f is used. So `function change(x) = x - prior(x)` works on every x.

### 6.6 Errors when a program runs

A result outside its type, a violated key, a second row for `single`, a zone function outside of its years, a lossy conversion, and a violated `expect` make the program fail. An error counts if and only if the evaluation described here meets it: rows dropped by `where` compute no columns, and a `let` that nothing uses is not computed. A column of a table counts, also if no other table reads it.
If there are several errors, it is open which one is reported.

## 7. What a row may know

### 7.1 Known at

The end of an instant is the instant itself, the end of a date is defined in 2.5. Every table has one of three statuses:

- **constant**: an input without a time, or a table without a clock all of whose sources and lookups are constant. If such a table has a clock, it is timed with δ = 0. It counts as known from the beginning. For inputs that is an *assumption*, and `check` lists it: a list of today's companies was not known ten years ago.
- **timed** with a delay δ: a row r is **known at** κ(r) = end(time of r) + δ. For inputs δ is declared, and that is an assumption too.
- **open**: everything else. No promise. That is a table without a clock that anything timed or open went into, such as a total of all trades or a list of all symbols that traded; and every `hindsight table`.

**Nothing leads back from open.** A program needs the word `hindsight` where it has a time and uses more than is known then, for a column or for a whole table. A report without a time needs no mark, because it has no moment at which it could know too much. **[D13]**

Two families of inputs I and J **agree through τ** if their constant inputs and parameters are equal, and for each timed input the sequences of rows with κ(r) ≤ τ are equal. The *visible* columns of a table are those not marked `hindsight`.

**Theorem (no look-ahead).** *Let P be accepted and T a timed table of P. If I and J agree through τ, and P runs without an error on both, then the sequences of the rows of T with κ(r) ≤ τ, cut down to their visible columns, are equal.*

### 7.2 Bounds

Every expression is measured from a time: from step 5 on from the **time** t of the row; before that from the **native time** b that the header gives; and the start and end of a grid, and `where`, keys and `split when` of a group table, from the time of the source row. b and t are the same unless a line `time t = e` replaces b. A pair has no native time, and there everything is measured from t.

For each expression e the checker derives λ(e): how long after the end of that time the value may still depend on new data. It is a duration, −∞ (never) or ∞ (no bound known). The largest of no bounds is −∞. For instants, and for dates in a zone, it also derives ↑e and ↓e, bounds of end(e) − end(that time). A plain date has no end and no bounds. They are computed in unbounded whole numbers. **What no line below covers has λ = ∞,
↑ = ∞, ↓ = −∞.** So a rule that is forgotten refuses a program, it never lets one through.

| e | λ(e) |
|---|---|
| a literal, constant or parameter, a column of a source row from a constant table | −∞ |
| measured from the source row or in a pair: a column of a source row from T | δ(T) |
| measured from b: a column of the source row or of a member, a group key, a role above | d (7.3) |
| from step 5 on: a column of the source row or of a member, a role | δ of this table |
| a name above that is not marked | that of its equation, measured from the same time as here |
| any operation or function | the largest λ of its operands |
| `prior(e)`, and aggregates and `first`, `last`, `single`, `exists` over `last … of`, `history of` | the largest of δ and the λ of all arguments and of `where` |
| aggregates and `first`, `last`, `single`, `exists` over `within (k₁, …)` | the same, with the λ(kᵢ), if one kᵢ is the time of this table. Else ∞ |
| `next(…)`, `next … of` | ∞ |
| rows of a constant table, and aggregates and columns of them | the largest λ of keys, cuts, conditions and arguments |
| rows of a timed table U, and aggregates and columns of them | the same, and **h** |
| a marked column of any table, anything of an open table | ∞ |

A bound that is compared with the time column needs the exact type of the clock: an instant for an instant, a date in Z for a date in Z, but for a `?`. `known by C` compares C with κ, so C is an instant, also if the clock is a date in a zone. The same holds for a time in the key of `U[…]`, and for a condition by which a pair shows a time (7.3).

**h** is the smallest value that a cut allows: `through B` and `at B`: ↑B + δ(U). `before B`: the same, but for dates ↑(B − 1 day) + δ(U). `known by B`: ↑B. In `U[…]`, the key column that is the time of U counts as `at`. Conditions in `where` do not count. Without a cut from above h = ∞. *Grids:* if the checker can show that all times of U are whole multiples of a duration w since 1970, and that B is one too, then `before B` gives ↑B − w + δ(U). It can show that for `floor(…, w)`, for a time grouped by it, and for multiples of w added to these.

| e | ↑e | ↓e |
|---|---|---|
| the time that is measured from | 0 | 0 |
| in a pair: the time of a source that is shown (7.3) | 0 | −∞ |
| if `time t = e` replaced b, from step 5 on: b | −↓e | −↑e |
| `prior(the time)` | 0 | −∞ |
| the time of a row of U cut with `through B` or `at B`. With `before B`, for dates | ↑B. ↑(B − 1 day) | −∞ |
| e ± d for a duration written out | ↑e ± d | ↓e ± d |
| `floor(e, d)` of an instant | ↑e | ↓e − d |
| `date(e, Z)` | ↑e + L(Z) | ↓e |
| `date(e, Z)` − one or more days or months | ↑e + X(Z) | −∞ |
| the time itself, a date in Z, − one or more days or months | 0 | −∞ |
| a date in Z with a known ↑, + n days, n ≥ 0 written out | that ↑ + n·D(Z) | the ↓ |
| a name above that is not marked | that of its equation, measured from the same time as here | the same |
| `floor(e, period)` of a date | ↑e | −∞ |
| `midnight(e, Z)`, e a date in the same Z | ↑(e − 1 day) | −∞ |
| `instant(e, c, Z)`, e a date in the same Z | ↑e | −∞ |
| `least(a, b, …)` | the smallest ↑ of the operands that have no `?` at this place (5.4). If there is none, the largest of all | the smallest |
| `greatest`, `if`, `otherwise` | the largest | the smallest |
| any of the last two lines, if the result is a plain date | ∞ | −∞ |

### 7.3 Delays

First the native time b and its delay d:

| Header | b | d |
|---|---|---|
| `each row of T` | the time of T | δ(T) |
| a grid on T | t | the larger of 0 and δ(T) − ↓A, where A is the start, measured from the row of T. No bound if ↓A = −∞. If T is constant: 0 |
| `T₁ or T₂` with one clock | that time | the larger δ |
| groups by the time of T itself, or by `date(time, Z)` | that key | δ(T) |
| groups by `floor(time, w)` with a duration | that key | δ(T) + w |
| groups by `floor(time, P, Z)` with a period of at most n days | that key | δ(T) + L(Z) + (n − 1)·D(Z) |
| groups by `floor` of a date in Z, or of `date(time, Z)`, with a period of at most n days | that key | δ(T) + (n − 1)·D(Z) |
| all others | none | |

A week has 7 days, a month at most 31, a quarter 92, a year 366. Everything measured from the row of a constant source has no time to count from, and needs λ = −∞. Then δ of the table:

- Without `time t = e`: δ = d.
- With `time t = e` and a native time: δ = the larger of 0 and d − ↓e. If ↓e = −∞ there is no bound. So a bar of five minutes that is labelled by its end, `time end = start + 5 min`, has the delay 0.
- With `time t = e` where all sources are constant: δ = 0, if everything up to step 4 has λ = −∞: bindings, `where`, keys, `split when` and roles. So which rows there are, and when, is settled by constant tables alone. To pick rows by something timed, use `having`.
- With `time t = e` in a pair: the largest δ of the timed sources, if each of them is *shown*. The sources that are shown are the smallest set with these two rules: a source a is shown if e is the time of a; and if a condition of `where` (joined by `and`) says `x == y`, `x <= y` or `x < y`, or the same turned around, where x is the time of a, and y is the time of a source that is shown.
- `known t + d′` needs d′ ≥ δ, and then δ = d′. A delay is never made smaller than what is derived.
- In all other cases there is no bound.

**A table with a clock is accepted** if it is a `hindsight table`, or if all of these hold:

1. It has a bound δ, and all its sources are constant or timed. **[D14]**
2. λ ≤ δ(T) for what is measured from the source row: `where`, keys and `split when` of a group table, start and end of a grid. λ ≤ d for every other `where` and every role, measured from b. In a pair λ ≤ δ for both, measured from t. If all sources are constant, all of these need λ = −∞.
3. From step 5 on, measured from t: λ ≤ δ for `having`, for **every** `sort by`, and for every name in `for each`.
4. `first n rows` has the time of the table among its `for each`.
5. λ ≤ δ for every column that is not marked. A mark that is not needed is refused. A `let` needs no mark, but what uses it does.

### 7.4 Proof

By induction over the declarations of the program, on the core of appendix A. The statement for a timed table is the theorem. For a constant table it is equality. Inputs satisfy both by assumption. Open tables have no statement, and no expression with λ < ∞ reads one or a marked column.

Fix a timed table T and call a row *due* if its known-at is at most τ. Two rows of the two runs *match* if they stand at the same place among the due rows of their table. By induction matching rows of earlier tables have the same visible columns.

**Lemma.** Let j and j′ be matching rows of T, or matching bindings, at some step, and let end + λ(e) ≤ τ for the time that is measured from. Let all rows that the free names of e stand for, and all lists of members, match one by one in their visible columns. Then e has the same value for both. Rows and runs count as the same if they match in their visible columns.
*By induction on e.* Literals: clear. Columns of a source row or member: by assumption. Operations: the operands have a λ at most as large. *Rows of a constant table:* the table, the keys, cuts and conditions are the same. *Rows of a timed U:* keys and cuts have the same values by induction. Every row u that passes has κ(u) ≤ τ: for
`through B`, end(u) ≤ end(B) ≤ end(j) + ↑B, so κ(u) ≤ end(j) + h ≤ τ. For `before B` on dates u is at most the day before B, on a grid of w at most B − w. For `known by B`, κ(u) ≤ B by definition, and B ≤ end(j) + ↑B ≤ τ. So all candidates are due in their run. By induction the due rows of U match, in the same order, so the same ones pass the keys, the cut and the conditions, which
read only visible columns. *An aggregate* is a function of the sequence that it gets (6.2). The windows are treated in stage D. ∎

**The bounds ↑ and ↓** follow line by line from 2.5. e lies in the day date(e, Z), so between its beginning and its end: end(date(e, Z)) is after e and at most e + L(Z). The day before has its end at most X(Z) after any instant of the day, by the definition of X, and earlier days end no later. An earlier row of a series has no later time. `floor(e, d)` lies in (e − d, e]. `least` is at most each operand that is
present, and an operand without a `?` is present here, by 5.4. ∎

**Stage A, bindings.** Call a binding due if end(b) + d ≤ τ. *The due bindings of both runs match, and their source rows have the same visible columns.* *Rows, or:* κ(s) = end(b) + δ(T) ≤ τ, so the due source rows match by induction, and their order is the same. *Grid:* end(b) ≥ end(s) + ↓A, so κ(s) ≤ end(b) + d ≤ τ and s is due. A and B have λ ≤ δ(T), so by the lemma they are the same, and with them the points. *Pair:* measured from t, below.
A binding that only one run has is not due, because its source row would be due and match. *Constant sources:* everything up to step 4 has λ = −∞, so it reads constant tables only, and both runs have the same rows after step 4.

**Stage B, where and groups.** In tables without groups `where` has λ ≤ d from b, so the lemma gives the same value on matching due bindings. In group tables `where`, keys and split conditions have λ ≤ δ(T) from the source row, and end(s) + δ(T) = κ(s), so the same holds for every source row that is due. *Groups* with the native time g: each member m has end(m) ≤ end(g) + (d − δ(T)), by 2.5 for dates and periods, and because `floor` goes back by less than w. So κ(m) ≤ end(g) + d ≤ τ, and all members of a due group are due. The matching group has the same members, because a further one would have the same key,
so it would be due and would match.

**Stage C, roles.** They have λ ≤ d from b, so they are the same on due bindings. If t replaces b, end(t) + δ ≥ end(b) + ↓e + (d − ↓e) = end(b) + d. So a row that is due by t is due by b. *Pair:* the conditions show end(s) ≤ end(t) for each timed source s, so κ(s) ≤ end(t) + δ ≤ τ, and stages A and B hold measured from t. Sorting by S and O, and by the former order where these are the same, puts matching rows in the same order.
So the due rows after step 4 match, and have the same keys, series, order and visible source columns.

**Stage D, equations,** by induction over the equations in the order of the text, and over e in each. For `prior`, `last`, `history`: a row i before j in its series has end(i) ≤ end(j), so it is due too. So the rows before j match those before j′, one by one: a further one in one run would be due and would match. By induction over e and the equations above, the arguments have the same values there, since end(i) + λ ≤ end(j) + λ ≤ τ. For `within` with the
time: only rows of the time of j. The same argument. So the walked rows match one by one: `walk` makes them the current row, `agg` binds them beside j, and at(r ; e) makes such a bound row the current one. All three evaluate e at matching rows that are due. Everything else is the lemma. So every column with λ ≤ δ has the same values in matching rows.

**Stage E.** `having` has λ ≤ δ, so it keeps the same due rows. `sort by` has λ ≤ δ, so it sorts the due rows in the same way among each other, whatever stands between them. `first n for each` with the time among its names counts only rows of one time. They are all due or none is, and the names have λ ≤ δ, so it keeps the same ones. Projection keeps the time. This is the statement for T. A constant table depends on constant tables and parameters only. ∎

What the theorem does not say: that declared delays are true, that constant inputs were known, that a result is right, or that an implementation follows this document.

### 7.5 Tests

The reference interpreter runs each program twice, on data that agree through a random τ, and compares. Every program that was ever found to leak is in appendix C.

## 8. Relational algebra

**The algebra.** Relations are finite bags of rows with at least one column, whose columns have types with an order, and can be missing. Its operators are: selection by a condition, projection with computed columns, product, union with multiplicities (⊎), difference (∖) and intersection (∩) with multiplicities, removal of duplicates, and grouping. Scalar functions, ⊥ and errors are those of this
document. Aggregates are those of 6.2 whose result does not change if the members come in another order: not `first`, `last`, `decayed_mean`, `place`, not `arg_min` and `arg_max` with ties, and sums of floats only if the implementation adds them exactly. A limit needs a list of columns in which no two rows are the same. Fewer than 2^63 rows are the same in all columns.

**Proposition.** For every expression of this algebra there is a program whose last table has the same columns, in the same order, and the same bag of rows.

*Proof.* By induction, with new names for the helpers. Every operator becomes one or a few tables.

| Algebra | Program |
|---|---|
| R | `each row of R`, `keep all`, `keep only` its columns |
| σ_c R | the same, with `where c` |
| π_{b = e} R | `each row of R`, `b = e`, `keep only b` |
| R × Q | `each pair of R as r, Q as q`, a column for each column, `keep only` these |
| R ⊎ Q | `each row of R or Q`, `keep all`, `keep only` its columns |
| distinct R | `each group of R by` all its columns |
| γ_{k; f} R, γ_{∅; f} R | `each group of R by k`, `one group of R`, with the aggregates |
| numbered R | `each row of R`, `series a`, … for all its columns, `order n = 0`, `copy = count(history of n)` |
| R ∖ Q, R ∩ Q | from the numbered R′ and Q′: `each row of R′ where not exists(Q′ as q where q.a same as a and … and q.copy == copy)`, or `exists`, then `keep only` the columns of R, so without n and copy |
| the first n by s | `each row of R`, `keep all`, `sort by s`, `first n rows`, `keep only` its columns |

Positions keep equal rows apart, so projection and ⊎ keep multiplicities. Rows that are the same in all columns are numbered 1, 2, …, so ∖ keeps max(0, m − k) of them and ∩ min(m, k). The others are the definitions of section 4. ∎

Joins on a key, semijoins, antijoins and outer joins follow from these, and have shorter forms: `Q[e].x`; `where exists(…)`; `where not exists(…)`; and the pairs `or` a table of the rows without a partner.

**What an engine needs** (not a theorem). Lookups by key become left joins that cannot multiply rows. Many rows in an aggregate become a left join with a group for each row of the left side, with a marker for real matches, or an as-of or window join if there is a cut by time. `within` becomes a window without an order, `prior`, `last`, `history` become window functions. A grid needs a generator of
rows. Laws of the algebra, such as pushing a filter down, hold only where nothing looks at other rows in between: `having` after `prior(x)` is not a `where`.

Two differences to SQL are on purpose: a `sum` of no rows is 0, and a lookup never multiplies rows.

## 9. What is guaranteed

For every accepted program, on all data on which it runs without an error:

1. **It ends.** There are no loops and no recursion, and a grid has finitely many points.
2. **One result.** The same inputs in the same order give the same table, on every run of one implementation with one version of the time zone data. Two implementations can differ where 6.2 and appendix B leave the last digit of a float open, and in what depends on it.
3. **Types hold.** No column holds two values or a value of another type, and none is missing without `?`.
4. **The number of rows.** `each row of T` and `each group of T` have at most |T| rows, `one group of T` at most one, `T₁ or T₂` at most |T₁| + |T₂|, a pair at most |A|·|B|, a grid as many as it has points. Lookups never change the number.
5. **Keys.** Derived keys are unique by construction. Stated keys are checked.
6. **No look-ahead** (7.1).
7. **Where the order of the source can matter:** the delivered sequence of tables without order; rows that are the same in series and order; ties in `sort by`; `first`, `last`, `arg_min`, `arg_max` and `place` over such rows; float sums. `check` lists the places.

## 10. Grammar

### 10.1 Lines and tokens

A program is read line by line. A line in the first column opens a declaration. A line indented by two or three spaces belongs to it. A line indented by four or more continues the line before. Tabs are refused. `--` starts a comment, except inside a text. Of several possible tokens the longest is taken.

    name    = letter { letter | digit | "_" } ;                  letters are a to z, A to Z and _
    int     = digit { digit | "_" } ;
    decimal = int "." digit { digit } ;                          0.05 is a decimal(2, 2), 12.50 a decimal(4, 2)
    float   = ( int | decimal ) ( "e" | "E" ) [ "+" | "-" ] digit { digit } ;
    text    = '"' { any character but " and \ | '\"' | '\\' | '\n' } '"' ;
    date    = 4 digits "-" 2 digits "-" 2 digits ;
    clock   = 2 digits ":" 2 digits [ ":" 2 digits [ "." digit { digit } ] ] ;         a time of day
    instant = date "T" clock ( "Z" | ( "+" | "-" ) 2 digits ":" 2 digits ) ;
    unit    = "ns" | "us" | "ms" | "s" | "min" | "h"                                   a duration
            | "day" | "days" | "week" | "weeks" | "month" | "months" | "quarter" | "quarters" | "year" | "years" ;     a period

These words cannot be names: `and or not if else otherwise is in like from after before through where within all of as true false missing present this`. All other words of the language are words only in their place. At the beginning of a line such a word is a name if `=` or `:` follows. `last` and `next` begin a window if a number or `up` follows, `history` if `of` follows, `distinct` if a
name, a number or a bracket follows. `at` and `known by` are cuts directly after rows. `same` is an operator if `as` follows. A unit is one only directly after a number.

### 10.2 Program

`nl` is the end of a line together with the lines that continue it.

    program    = { use } { constant | parameter | function | input | table } ;
    use        = "use" [ name { "," name } "from" ] text nl ;
    constant   = "let" name "=" expr nl ;
    parameter  = "parameter" name ":" type [ "=" expr ] nl ;
    function   = "function" name "(" name { "," name } ")" "=" expr nl ;
    input      = "input" name nl { ( [ role ] name ":" type [ "down" ] | "known" expr ) nl } { definition nl } ;
    definition = ( "define" | "measure" ) name "=" expr ;
    role       = "key" | "series" | "order" | "time" ;
    type       = name [ "(" int "," int ")" ] [ "in" ( text | name ) ] [ "?" ] ;

    table      = [ "hindsight" ] "table" name [ "(" name [ "=" expr ] { "," name [ "=" expr ] } ")" ] ":"
                     header [ "where" expr ] nl { line nl } end { definition nl }
               | "table" name "=" name arguments nl ;
    header     = "each" "row" "of" source [ "," name "from" sum upper "every" size ]
               | "each" "group" "of" source "by" groupkey { "," groupkey } [ "split" "when" expr ]
               | "one" "group" "of" source
               | "each" "pair" "of" tablename "as" name "," tablename "as" name ;
    source     = tablename { "or" tablename } ;
    tablename  = name [ arguments ] ;
    arguments  = "(" [ name ":" ] expr { "," [ name ":" ] expr } ")" ;       those with a name come last
    groupkey   = [ "time" ] name [ "=" expr ] ;
    line       = "where" expr
               | "let" name "=" ( ownrows | expr )
               | [ "hindsight" ] name [ ":" type ] "=" expr
               | [ "hindsight" ] "keep" ( name { "," name } | "all" [ "except" name { "," name } ] )
               | role name [ ":" type ] [ "=" expr ] [ "down" ]
               | "known" expr | "expect" expr ;
    end        = { "having" expr nl }
                 [ "sort" "by" expr [ "down" ] { "," expr [ "down" ] } nl ]
                 [ "first" size "rows" [ "for" "each" name { "," name } ] nl ]
                 [ "keep" "only" name { "," name } nl ] ;
    ownrows    = window "of" "this" | "this" "within" peers ;

### 10.3 Expressions

    expr       = or [ "if" or "else" expr ] ;
    or         = and { "or" and } ;
    and        = not { "and" not } ;
    not        = "not" not | compare ;
    compare    = sum [ ( "==" | "!=" | "<" | "<=" | ">" | ">=" | "same" "as" | [ "not" ] "like" ) sum
                     | [ "not" ] "in" "(" expr { "," expr } ")"
                     | "is" ( "missing" | "present" )
                     | lower [ upper ] | upper ] ;
    lower      = ( "from" | "after" ) sum ;
    upper      = ( "before" | "through" ) sum ;
    sum        = product { ( "+" | "-" ) product } ;
    product    = unary { ( "*" | "/" ) unary } ;
    unary      = "-" unary | power ;
    power      = filled [ "^" unary ] ;
    filled     = postfix { "otherwise" [ "-" ] postfix } ;
    postfix    = primary { "." name } ;
    primary    = literal | quantity | "missing" | name | "(" expr ")" | call | rows ;
    literal    = int | decimal | float | text | date | clock | instant | "true" | "false" ;
    quantity   = int unit | decimal unit ;                       a decimal only for a duration

    call       = name "(" [ "where" expr | [ "distinct" ] [ window "of" ] argument { "," argument } [ "within" peers ] [ "where" expr ] ] ")" ;
    argument   = [ name ":" ] expr [ "down" ] ;
    window     = "last" [ "up" "to" ] size [ "rows" ] | "next" size [ "rows" ] | "history" ;       "rows" after a number, not after a length
    size       = int | quantity | name ;                         a name: of a constant or a parameter
    peers      = "all" | postfix | "(" expr "," expr { "," expr } ")" ;

    rows       = name "[" expr { "," expr } "]" [ cut ]
               | name "of" keys ( "as" name [ cut ] [ "where" or ] | [ cut ] ) [ lastrows ]
               | name "as" name [ cut ] [ "where" or ] [ lastrows ] ;
    keys       = postfix | "(" expr "," expr { "," expr } ")" ;
    lastrows   = "last" [ "up" "to" ] size "rows" ;
    cut        = ( lower [ upper ] | upper | "at" sum ) [ known ] | known ;
    known      = "known" "by" sum ;

- `rows` begin with a table: its name is followed by `[`, `of` or `as`, and by nothing else. As far as they can go, the parts after it belong to them. So in `exists(orders as o where o.x == x)` the `where` belongs to the rows, and in `sum(r.x where r.y > 0)` to the call.
- `otherwise` binds tightly, like a function: `10 + x otherwise 0` is `10 + (x otherwise 0)`, and `-x otherwise 0` is `-(x otherwise 0)`. A sum or a comparison on its left needs brackets: `(a / b) otherwise 0`, `(x < 40) otherwise false`.
- Comparisons are not chained: `a < b < c` is refused. `-x ^ 2` is −(x²). `x - 1 if c else 2` is `(x - 1) if c else 2`.
- A window and `within` stand once in a call and hold for all its arguments. A call has a window or `within`, not both.

## 11. Decisions

| | Decision | Instead one could |
|---|---|---|
| D1 | NaN equals itself and is the largest number, as in PostgreSQL and DuckDB. Numbers of different types compare exactly | follow IEEE 754, which breaks sorting and grouping |
| D2 | Lookups by key and series match by identity, so a missing key finds the group of missing keys. Conditions compare by value, as in SQL | never match a missing key, as a SQL join |
| D3 | Missing values come last in every sort | only upward |
| D4 | `if` refuses a condition that can be missing | take the second branch, as SQL's CASE |
| D5 | A function without a value gives missing, such as x / 0 | infinity or NaN as in pandas and Polars, or an error |
| D6 | A date is over at the end of its day, and a time that is a date names its zone | known at its beginning, which lets a trade read the closing price of the same day |
| D7 | Above a `where` only lines that look at one row | carry out `where` first and let the reader find out |
| D8 | A group table is sorted by its keys, after its series and order. Other tables keep the order of their source | no promise, as in SQL |
| D9 | A name with two meanings in an aggregate is refused | the source wins |
| D10 | A float result depends only on the values that take part, not on threads or batches. This costs the engine some speed | promise nothing, which lets a total flip a filter from run to run |
| D11 | A window over this table never goes past the current row, also not at the same time | take all rows of the same time, as RANGE in SQL |
| D12 | `last 20 rows` gives missing until there are 20 values | take what is there |
| D13 | A report without a time needs no mark | mark every table that sums up all the data |
| D14 | A table with a time, but without a provable delay, must be marked. Sessions too | accept it without a promise |
| D15 | Brackets give one row, `of` gives many, and `as x where` names the picked row | `T[x]` for both, and `its` for the picked row |
| D16 | An aggregate over the members of a group reads the members. A value of the new row is the same for all of them, and `n / sum(n)` looks like a share | add n up once for each member, which gives 1 / n in every row |

Not in this version: a value that builds on its own earlier value (`scan`, for positions and stop losses); lists and structs; an outer join on any condition in one step; arrival times that differ from row to row while another column is the time; a pivot whose columns depend on the data; streams with late data; functions written in
another language.

## 12. Reuse

A program is written once and used in many places without text that makes text. Every form of this section is written out into the core of appendix A before the program is checked. So types, missing values and look-ahead are checked at each use, and the proof in 7.4 needs nothing new.

### 12.1 Definitions and measures

At the end of an input or a table stand names that travel with it. They are no columns of the result.

    input lineitem
      …
      define order    = orders[orderkey]
      define net      = price * (1 - discount)
      measure revenue = sum(net)
      measure average = revenue / count(distinct orderkey)

- **`define NAME = EXPR`** names a value of one finished row, or an optional row of another table. It has no aggregate over rows of its own table.
- **`measure NAME = EXPR`** names a value of many finished rows, so it has such an aggregate. It can use measures above it, but not inside of an aggregate: `sum(revenue)` is refused.

Neither can look at the rows next to its own: no `prior`, `next`, `within` or window. Neither can have the name of a column.

| Use | Meaning |
|---|---|
| `net`, `order.buyer.nation.name`, `quote.mid` | the value for this row, for the row behind a lookup, or for a row with a name. Missing if a row on the way is not there |
| `keep revenue`, `revenue / count()` | in `each group of` the table: over the members of the group |
| `runup.vwap` | over many rows with a name: `let runup = trades of sym from ts - 5 min before ts`, or a window `let w = last 20 rows of this` |
| `revenue(where C)`, `runup.vwap(where C)` | the same, but each aggregate of the measure takes only rows for which C is true. A condition of the aggregate itself still holds |

A measure that is a ratio of sums stays one at every grain. It is never a mean of ratios.

`each row of T` with `keep all` passes on a definition of T if every column that it names is kept and unchanged. Other tables start without definitions.

### 12.2 Tables with parameters

    table bars(T, width, value = price): each group of T by sym, start = floor(ts, width)
      open  = first(value)
      close = last(value)

    table minutes = bars(trades, 1 min)
    table spreads = bars(quotes, 1 h, value: ask - bid)
    table momentum: each row of bars(trades, 1 h)
      gain = close / prior(close, 20) - 1

A parameter stands for a table, a constant or an expression, and can have a default. A use means the table with the arguments in the places of the parameters, as if in brackets. **An argument means what it means to the caller:** a name in it is a column of the source and never a helper of the body. The body is checked for each use. A mistake names the line in the body and the line of the use. `hindsight` stands where the table is defined.

### 12.3 Sizes with a name

Where a number of rows or a length stands, a constant or a parameter of a function or a table can stand too: `last n rows of x`, `last w of x`, `every w`, `first n rows`. The constant can be computed from others, such as `let n = 2 * 20`. Its value is known when the program is checked, so a `parameter` of the program is refused here: that gets its value only when it runs. A length less than nothing is refused as well.

### 12.4 Files

`use "market.sancho"` takes the names of another file, `use bars, zscore from "library/bars.sancho"` only those listed. It stands above everything else, and a path starts from the file that it stands in. A name that begins with `_` stays in its file. Names that a file has taken from others are not passed on. A name that comes from two files is refused, and so are files that use each other in a circle. All files of a program share its `parameter`s, because a value is given by name: the same name in two files is refused. A private one belongs to its file, and only that of the main file can be given a value.

## Appendix A. The core

Everything above is written out into this. It has no `let`, no rows as values and no names with two meanings. The proof in 7.4, and a later one in a proof assistant, treat only these forms.

    tables       t ::= make(src ; c ; g ; roles ; x̄ = ē ; c′ ; s̄ ; n for k̄ ; ȳ)
    sources    src ::= each T | grid(T, A, </≤ B, D) | T × T′ | T ⊎ T′
    grouping     g ::= none | by(ē) | by(ē) split c | all
    expressions  e ::= v | x | r.a | f(e, …) | e and e | e or e | if e then e else e | e otherwise e
                     | prior(e, n) | next(e, n)
                     | agg_f( r ∈ L ; c ; e, … )            f over the rows r of L for which c is true
                     | walk_f( own(w) ; c ; e, … )           the same over rows of this table, each as the current row
                     | pick_p( r ∈ L ; c ; e )              e for the first, last or single such row r, else ⊥
                     | at( r ; e )                          e with r, a walked row of this table, as the current row
    lines        L ::= members | own(w) | T cut u | lastₙ(L ; c)
    windows      w ::= last n | last D | history | next n | next D | within(ē)
    cuts         u ::= all | time ≤ e | time < e | time = e | time ≥ e | time > e | known ≤ e | u and u

**Meaning.** ⟦T⟧ is the finished sequence of a table above. A row j has its source rows ρ(j) or its members m(j), and the values of the columns above. ⟦e⟧(j, r̄) is the value of e for the current row j and the walked rows r̄ of the aggregates around it.

    B    = the bindings of src, in the order of step 1
    B′   = [ b ∈ B | ⟦c⟧(b) = true ]
    G    = one row for each b ∈ B′                                          g is none
           one row for each class of B′ in which ē is the same                g is by(ē)
           one row for each stretch of each class, begun where c is true      g is by(ē) split c
           one row with m = B′                                              g is all
    R    = G with its roles, sorted by S, O; by the keys if g is by(ē) and there are neither S nor O; else as it is
    x_i(j) = ⟦e_i⟧(j)              for i = 1, 2, …, for all j ∈ R
    H    = [ j ∈ R | ⟦c′⟧(j) = true ]  sorted by s̄, the first n for each k̄, columns ȳ

    ⟦v⟧(j, r̄) = v        ⟦x⟧(j, r̄) = x(j)        ⟦r.a⟧(j, r̄) = column a of the walked or source row r
    ⟦prior(e, n)⟧(j, r̄) = ⟦e⟧(i, r̄), where i is n places before j among the rows of R with the same S; ⊥ if there is none
    ⟦next(e, n)⟧(j, r̄)  = the same with n places after j
    ⟦members⟧(j)         = m(j)
    ⟦own(last n)⟧(j)     = the rows of R with the same S from n − 1 places before j to j
    ⟦own(last D)⟧(j)     = the rows of R with the same S up to j with time > time(j) − D
    ⟦own(history)⟧(j)    = the rows of R with the same S up to j
    ⟦own(next n)⟧(j)     = the n rows of R with the same S after j, or all if there are fewer
    ⟦own(next D)⟧(j)     = the rows of R with the same S after j with time ≤ time(j) + D
    ⟦own(within ē)⟧(j)   = [ i ∈ R | ⟦ē⟧(i) same as ⟦ē⟧(j) ]
    ⟦T cut u⟧(j, r̄)      = [ r ∈ ⟦T⟧, sorted by O | u holds ],  where known ≤ e means κ(r) ≤ ⟦e⟧(j, r̄)
    ⟦lastₙ(L ; c)⟧(j, r̄) = the last n rows r of ⟦L⟧ for which ⟦c⟧(j, r̄ r) = true
    ⟦agg_f(r ∈ L ; c ; e₁, …)⟧(j, r̄) = f of the sequence of (⟦e₁⟧, …) at (j, r̄ r) for r in ⟦L⟧ with ⟦c⟧(j, r̄ r) = true
    ⟦pick_p(r ∈ L ; c ; e)⟧(j, r̄)    = ⟦e⟧(j, r̄ r) for the first, last or only such r, else ⊥
    ⟦at(r ; e)⟧(j, r̄)    = ⟦e⟧(r, r̄)

`walk_f(own(w) ; c ; ē)` is f of the sequence of ⟦ē⟧(i, r̄) for i in ⟦own(w)⟧(j) with ⟦c⟧(i, r̄) = true: the walked row is the current one. That is `mean(last 2 rows of close - prior(close))`. With `let w = last 2 rows of this` the current row stays: `mean(w.close - prior(close))` is agg_mean(r ∈ own(last 2) ; true ; r.close − prior(close)). `rank` and `place` also get the place of j in the line, `decayed_mean` the places and times of all its rows. A full window is an f that is ⊥ unless L has n rows and all arguments are present wherever c is true. Options such as `distinct`, `down`, `weight` and `span` belong to f. `known` and `expect` are not in the core: the first is a number for section 7, the second a check of R that gives no value.

**Writing out.**

| Surface | Core |
|---|---|
| `T[e] through B`, then `.a` | pick_first(r ∈ T cut time ≤ B ; r.K same as e ; r.a). There is at most one such row. If a column of the key is the time of T, `time = eᵢ` with its eᵢ joins the cut, also in `T[e] is present` and in an aggregate. That changes no result, because a time is never ⊥, and h is computed from the core with this cut |
| `T of e as q through B where C last n rows`, named x, then f over `x.a` | agg_f(r ∈ lastₙ(T cut time ≤ B ; r.S same as e and C[r/q]) ; true ; r.a) |
| `exists(T as x where C)`, `T[e] is present` | agg_count(x ∈ T cut all ; C) > 0, agg_count(r ∈ T cut all ; r.K same as e) > 0 |
| `last(T of e through B)`, then `.a`. `first`, `single` alike | pick_last(r ∈ T cut time ≤ B ; r.S same as e ; r.a), which can be ⊥. `last(r.a)` is agg_last, the last present one |
| `sum(x where c)` in a group | agg_sum(r ∈ members ; c ; r.x) |
| `mean(last 20 rows of x * y)` | walk_mean(own(last 20) ; true ; x · y), full |
| `rank(x within k)` | walk_rank(own(within k) ; true ; x) |
| `sum(T[k].a)` in a group | agg_sum(r ∈ members ; true ; pick_first(q ∈ T cut all ; q.K same as r.k ; q.a)) |
| `total.a` | pick_first(r ∈ total cut all ; true ; r.a) |
| `x from A before B` | x ≥ A and x < B |
| `keep a`; `let`; functions; constants; parameters | a = r.a; their trees in their place; values |

**A helper seen through a named window.** With `let p = e`, and `let w = … of this` or `this within …` below it, `w.p` in the arguments or the `where` of an aggregate is at(r ; e): the value of e with the walked row r as the current row, for every name, `prior` and inner aggregate in e. Everything else in the arguments keeps its current row. Its λ and its `?` are those of e at r, and not those of a column of another table. It is computed
only if it is needed, like every `let`. The same holds for `last(w).p`: it is e for the row that is picked, with the λ of e. So for x = 2, 3, with `let p = prior(x)` and `let h = history of this`, `sum(h.p * x)` is 6 in the second row: h.p is ⊥ and 2, and x stays 3.

In the core, h of 7.2 comes from the cut u, and λ of a pick or aggregate is the largest of h, the λ of all conditions, also those in lastₙ, and all λ(eᵢ). The visible columns of r count as h, the marked ones as ∞.

## Appendix B. Functions

All are strict (2.3) but `least`, `greatest`. "Round" means to the nearest, halves away from zero.

| Function | Result |
|---|---|
| `abs(x)`, `sign(x)`, `mod(a, b)` | the type of x; an int −1, 0, 1; a − b·⌊a / b⌋ with the exact quotient, so with the sign of b, ⊥ for b = 0 |
| `floor(x)`, `ceil(x)`, `round(x)`, `round(x, n)` | int, an error if it does not fit; with n digits after the point, n a constant ≥ 0, the type of x |
| `sqrt`, `exp`, `ln`, `log10`, `x ^ y` | float, within one unit in the last place |
| `least(a, …)`, `greatest(a, …)` | their common type (5.4) |
| `float(x)`, `int(x)`, `decimal(x, p, s)`, `text(x)` | a conversion of a number. `int` of a number that is not whole is an error, and so is `decimal` if it would lose digits of an int or decimal. A float is rounded to s digits. `text` writes a value of any type but `period` as its literal: a float with the fewest digits that give it back, a duration in the largest unit that gives a whole number, an instant in UTC, and a time without the seconds or the end of a fraction that are 0. NaN and ±∞, which have no literal, are `nan`, `inf` and `-inf`. From a text: the number if the whole text is a literal of one, with an optional minus, else ⊥ |
| `length(x)`, `lower`, `upper`, `trim` | the number of code points; Unicode default case mapping; without white space at both ends |
| `left(x, n)`, `right(x, n)`, `substring(x, from, n)`, `replace(x, a, b)`, `concat(a, …)` | text. Places count code points from 1. Places outside of x are left out, and with n ≤ 0 the result is empty |
| `starts_with(x, a)`, `ends_with`, `contains`, `x like p` | bool. In p, `%` stands for any text, also with new lines, and `_` for one code point, and the whole of x must match. There is no escape: use `contains` |
| `year(d)`, `quarter`, `month`, `day`, `weekday` | int, Monday is 1 |
| `floor(at, D)` | the largest instant 1970-01-01T00:00Z + k·D that is not after `at`, for a duration D > 0 |
| `floor(d, P)` | the first date of the day, week, month, quarter or year of d, in the same zone. A week begins on Monday. P is one of these |
| `floor(at, P, Z)` | the beginning (2.5) of `floor(date(at, Z), P)` in Z |
| `date(at, Z)`, `time_of_day(at, Z)` | the local date, a `date in Z`; the local time |
| `midnight(d, Z)` | the beginning of d in Z (2.5) |
| `instant(d, 09:30, Z)` | the first instant in Z with the local date d and a local time of 09:30 or later. If there is none, the end of d. So a time that the clock skips becomes the next one, and of a time that comes twice it is the first |
| `date(d)` | d without its zone |

## Appendix C. Programs that settle questions

E has `series s`, `time t : instant`, `x : int`; daily has `series sym`, `time date : date in NY`, `close`; trades has `series sym`, `time ts : instant`, `price`, `size`.

| Program | Verdict | Why |
|---|---|---|
| `last(daily of sym through date(ts, NY)).close` in a row of trades | refused | the day is not over: h = L(NY) |
| `last(daily of sym before date(ts, NY)).close` | accepted | ↑ts + X(NY) = 0 |
| the same with "America/St_Johns" for all zones | refused, accepted with `known ts + 2 h` | a date can come back: X > 0 |
| bars by `start = floor(ts, 5 min)`, then `last(bars of sym through ts)` | refused | known 5 min after its start |
| `last(bars of sym known by ts)` | accepted | |
| bars with `time end = start + 5 min`, then `last(bars of sym through ts)` | accepted | δ = 0 |
| groups by `bucket = floor(t, 10 s)` with `time stamp = bucket - 10 s` | accepted with δ = 20 s | d − ↓e |
| `known start` in these bars | refused | smaller than the derived delay |
| `ret = close / prior(close) - 1` | accepted | |
| `ret = next(close) / close - 1` | refused without a mark | |
| `sort by next(x)`, or `first 1 rows for each t, tag` with a marked `tag` | refused | order and choice of rows would show the future |
| `sort by x down`, `first 1 rows` in a timed table | refused | which row is first is settled at the end |
| `share = x / sum(x within all)` in a timed table | refused | |
| `total: one group of daily`, then `close / total.mean` in a row of daily | refused | total is open |
| `replay: each row of report`, `time t = stamp`, where report is a total | refused | nothing leads back from open |
| `each row of daily`, `order d = date`, `keep only close, d`; then a mean by sym; then used in a row of daily | refused | open |
| `each row of daily`, `time d = prior(date)` | refused | ⊥ is no time, and ↓ = −∞ |
| `last(daily of sym through date - 1 year + 372 days)` | refused | a year counts as one day at least |
| `each pair of daily as a, daily as b where a.date < b.date`, `time date = a.date` | refused | b is later than the time |
| the same with `time date = b.date` | accepted | |
| `each group of clicks by user split when at - prior(at) > 30 min`, `time start = first(at)` | refused without `hindsight table` | nothing says when it is over |
| `prev = prior(close)` above `where close != 20` | refused | D7 |
| `volume = sum(volume)`, then `max(volume)` in a group table | refused | D9 |
| `n = count()`, then `n / sum(n)` in a group table | refused | D16 |
| the same with `n / sum(n within all)` | the share of the group in all rows | 6.4 |
| the same with `sum(n + size)`, `sum(size where n > 1)`, `sum(1)` | accepted | they read the member, or nothing |
| `"low" if salary < 40 else "mid"` with `salary : int?` | refused | D4 |
| `big[2e0].v` with `key id : int` | refused | a float is no int |
| `mean(last 20 rows of price, weight: size)` | accepted, ⊥ in the first 19 rows | |
| `empty: each row of base where false` for a `base: one group of R`, then `least(instant(date(t, NY) - 1 day, empty.c, NY), t + 5 s)` as a cut | refused | empty.c can be missing, and then the cut is t + 5 s |
| the same with `std(x)` of a group in place of `empty.c` | refused | `std` of one value is ⊥ |
| `prior(last(E of s through least(p, t + 5 s)).x) if p is present else 0` with `let p = prior(t)` | refused | p was asked for this row, not for the one before |
| `U[s, t].v`, where U is grouped by s and t | accepted | the time in the key is a cut `at t` |
| `n = count(h)` with `let h = last 2 rows of this`, in the first row | ⊥ | full window |
| `count(w.x where w.x > x)` with `let w = last 3 rows of this` on x = 5, 9, 7, in the third row | 1 | only `w.x` walks |
| `corr(a.x, b.x)` for two different runs a and b | refused | one line for each call |
| `each row of trades, tick from midnight(date(ts, NY), NY) through ts every 1 min` | refused | the start may lie before the row is known: ↓ = −∞ |
| `each row of events` with a constant `events`, `time at = ts`, `where exists(trades as r where r.price > 100)` | refused | no cut on trades: λ = ∞ |
| `last(p).price` with `let p = this within sym` in a timed table | refused | rows of all times |
| `mean(last 2 rows of x - prior(x))` on x = 10, 20, 40, in the third row | 15 | the walked row is the current one |
| `mean(w.x - prior(x))` with `let w = last 2 rows of this`, in the third row | 10 | only `w.x` walks |
| `count(clicks through ts)` | refused | `of` or `as` is missing |
| `1 / n if n > 0 else 0` | `float?` | common type |
| `least(date(t, "Asia/Tokyo") - 1 day, 2099-01-01)` as a cut on a table with a `date in "America/Los_Angeles"` | refused | the plain date has no end |
| `place(distinct x within t)` | refused | places are for rows |
| `x in (9007199254740992e0)` for x = 9007199254740993 | false | compared exactly |
| `greatest(x, y, z)` for a `decimal(38, 38)`, an int and a float, in any order | float | found from all at once |
| `sum(h.p * x)` with `let p = prior(x)`, `let h = history of this`, on x = 2, 3, in the second row | 6 | p is that of the walked row |
| the same with `let p = next(x)` | refused without a mark | the λ of the helper counts |
| `mod(9007199254740995, 2)` | 1 | exact quotient |
| `midnight(date(ts, "Asia/Tokyo"), "America/Los_Angeles")` in a cut | refused | two zones, no bound |
| `last(trades of sym through midnight(date(ts, NY) - 29 days, NY) + 725 h)` | refused | days taken away count as one at least |
| a pair of a daily table in Tokyo and one in New York `where a.d == b.d` | refused | dates of two zones |
| `sort by nxt down` with a marked `nxt`, without `first` | refused | the sequence shows it, and later ties |
| `true or single(R as r where true) is present` on two rows | true | `or` stops |
| `sum(last 2 rows of x where x > 1)` on x = 1, 2, 3 | ⊥, 2, 5 | full window |
| `sum(last 2 rows of x)` on x = 1, ⊥, 3 | ⊥, ⊥, ⊥ | full window |
| `decayed_mean(history of x, span: 3)` on x = 10, ⊥, 20 | 10, 10, 18 | the age counts all rows |
| `round(2.5)`, `mod(-7, 3)`, `quantile(x, 0.25)` on 1, 2, 3, 4, `substring("hello", 1, 2)` | 3, 2, 1.75, "he" | appendix B |
| `each group of staff by dept`, then `totals[dept]` for a missing dept | the group of missing keys | D2 |
