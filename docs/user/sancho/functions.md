---
type: Reference
title: "Built-in functions"
description: "Every built-in function of Sancho with types, missing-value rules, tested examples, and SQL equivalents."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-31T08:55:00Z" }
---

# Built-in functions

**Experimental.** Every built-in function that runs today is listed below, with its types, missing-value behavior, a runnable example, and the matching Quixote SQL. To define a function of your own, see [User-defined functions](reuse.md#user-defined-functions).

## Index

- **Over many rows:** [`count`](#count), [`sum`](#sum), [`mean`](#mean) (average), [`min`](#min), [`max`](#max), [`median`](#median), [`quantile`](#quantile) (percentile), [`std`](#std) (standard deviation), [`corr`](#corr) (correlation), [`any`](#any), [`every`](#every) (SQL `bool_or`, `bool_and`), [`first`](#first), [`last`](#last), [`time_mean`](#time_mean) (time-weighted average), [`arg_min`](#arg_min), [`arg_max`](#arg_max)
- **Row neighbors:** [`prior`](#prior) (SQL `lag`), [`next`](#next) (SQL `lead`)
- **Table checks:** [`exists`](#exists)
- **Numbers:** [`abs`](#abs), [`sign`](#sign), [`floor`](#floor) (also `date_trunc` / `time_bucket`), [`ceil`](#ceil), [`round`](#round), [`mod`](#mod), [`sqrt`](#sqrt), [`exp`](#exp), [`ln`](#ln), [`log10`](#log10), [`least`](#least), [`greatest`](#greatest)
- **Texts:** [`length`](#length), [`trim`](#trim), [`lower`](#lower), [`upper`](#upper), [`left`](#left), [`right`](#right), [`substring`](#substring), [`replace`](#replace), [`concat`](#concat), [`starts_with`](#starts_with), [`ends_with`](#ends_with), [`contains`](#contains)
- **Dates and times:** [`floor`](#floor-time) (time buckets and `date_trunc`), [`date`](#date), [`time_of_day`](#time_of_day), [`midnight`](#midnight), [`instant`](#instant), [`year`](#year), [`quarter`](#quarter), [`month`](#month), [`day`](#day), [`weekday`](#weekday)
- **Conversions:** [`int`](#int), [`float`](#float), [`decimal`](#decimal), [`text`](#text)

**Looking for something that is not a function in Sancho?**

- **Moving average or rolling window:** `mean(last 20 rows of price)` or `sum(last 5 min of size)` — see [Moving averages and rolling windows](time.md#moving-averages-and-rolling-windows) and [Windows and rolling rows](reference.md#windows-and-rolling-rows).
- **Time-weighted average (TWAP):** `time_mean(near.bid)` — see [`time_mean`](#time_mean) and [The mean over time](time.md#the-mean-over-time).
- **Running total (`cumsum`):** `sum(history of size)` — see [Windows and rolling rows](reference.md#windows-and-rolling-rows).
- **Row number (`row_number`):** `count(history of this)` along a `time`, or `first n rows for each k` for top-n per group — see [Coming from SQL](from-sql.md#top-n-for-each-group).
- **Last row before a time (point-in-time / as-of lookup):** `last(quotes of sym through ts)` — see [`last`](#last) and [Match each trade to its last quote](time.md#match-each-trade-to-its-last-quote).
- **Share of a total:** `size / sum(size within all)` or `within k` — see [Share of a total and within a group](from-sql.md#share-of-a-total-and-within-a-group).
- **`coalesce` / `ifnull`:** `x otherwise y` — see [Missing values](reference.md#missing-values).
- **Define a function, measure, or reusable table:** see [User-defined functions, measures, and templates](reuse.md).

## Over many rows

Every aggregate function works over five kinds of row sets (full rules in [Tables](reference.md#tables), [Windows and rolling rows](reference.md#windows-and-rolling-rows), and [Many rows](reference.md#many-rows)):

| Rows it goes over | How to write it | Example |
| --- | --- | --- |
| A group | `each group of T by k` or `one group of T` | `mean(price)` |
| A rolling window of rows or time | `last n rows of`, `last up to n rows of`, `last D of`, `next … of` | `mean(last 20 rows of price)` |
| Everything up to this row | `history of` | `max(history of price)` |
| A partition of the table | `within k`, `within (a, b)`, `within all` | `sum(size within sym)` |
| Rows of another table | `let near = T of k <cut>` or `T as t where …`; with `valid from …` also the row that was [still valid](time.md#what-was-still-valid) at the start | `sum(near.size)` |

Shared rules for every function in this section (each entry notes only what differs):

- **Filter inside with `where`:** `sum(size where size >= 200)` or `count(where size >= 200)`. See [Where in four places](reference.md#where-in-four-places) for how this differs from table and lookup `where`.
- **In a group table,** every source column not behind `by` needs an aggregate; expressions like `max(price * size)` are fine, and an aggregate cannot read another aggregate line defined above it.
- **Missing values:** rows where any argument is `missing` are skipped (for two-argument functions such as `arg_max(x, y)` and `corr(x, y)`, a row takes part only when **both** arguments are present).
- **When the result type has `?`:** `count` and `sum` return `0` for no values (`sum(last up to 2 rows of size)` is `int`, and `sum(history of size where …)` is `int` and `0` when no row matches), `any` returns `false` and `every` returns `true`. `std` and `corr` always have `?`. Every other aggregate returns `missing` for no values and gets `?` if any argument has `?`, if there is a `where` inside, in `one group of`, in `last n rows of` or `next … of`, or over rows of another table.
- **Full windows (`last n rows of`):** every aggregate—including `count`, `sum`, `any` and `every`—returns `missing` while fewer than `n` rows exist in the series, so `sum(last 2 rows of size)` has type `int?`. That is the full-window rule, not the rule for no values; write `last up to n rows of` to include partial windows.
- **Last row vs last present value:** `last(quotes of sym through ts).bid` reads `bid` from the last matching row even if that `bid` is missing; `last((quotes of sym through ts).bid)` is the aggregate over those rows and returns the last present `bid`.
- **Row order:** in a table with a `time`, `first`, `last`, and ties in `arg_min`/`arg_max` follow `time` (breaking equal times by source order), even across series and after `sort by`. Without a `time`, they follow table order.

### `count`

`count() -> int`, `count(x : T) -> int`, `count(distinct x : T) -> int`, `count(this) -> int`, `count(rows) -> int`

Counts rows (`count()` in a group, `count(this)` in a window or `within`, `count(rows)` over another table), non-missing values (`count(x)`) or different values (`count(distinct x)`).

- **Missing values and no rows:** returns `0` for no rows (`missing` in `last n rows of` until `n` rows exist). In windows, `this` is required when filtering: `count(history of this where size >= 200)`.
- **Different values:** `count(distinct x)` tells values apart as a group key does: `0.0` and `-0.0` are one value, and so are all `NaN`. `distinct` stands in front of a window: `count(distinct last 20 rows of venue)`. For different pairs, and for other functions over different values, make a table of groups first (see [DISTINCT and COUNT(DISTINCT)](from-sql.md#distinct-and-countdistinct)).

```sancho
--8<-- "examples/sancho/functions/count.sancho"
```

```text
--8<-- "examples/sancho/functions/count.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/count.sql"
```

### `sum`

`sum(x : int | decimal(p, s) | float | duration) -> int | decimal(38, s) | float | duration`

Adds all present values of `x`.

- **Missing values and no rows:** returns `0` for no rows (`missing` in `last n rows of` until `n` rows exist). Sums of `int` and `decimal` are exact and fail on overflow; the last digits of a `float` sum can vary across runs, as in SQL.

```sancho
--8<-- "examples/sancho/functions/sum.sancho"
```

```text
--8<-- "examples/sancho/functions/sum.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/sum.sql"
```

### `mean`

`mean(x : int | decimal(p, s) | float | duration) -> float | duration` (or `float?`, `duration?`)

Returns the arithmetic average of all present values of `x`.

- **Durations:** the mean of a `duration` is a `duration`, exact and rounded once to a whole nanosecond. `mean(gap / 1 s)` is a number of seconds.
- **Weighted average:** write `sum(price * size) / sum(size)`, or make it a [measure](reuse.md#definitions-and-measures).

```sancho
--8<-- "examples/sancho/functions/mean.sancho"
```

```text
--8<-- "examples/sancho/functions/mean.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/mean.sql"
```

<a id="min"></a>
<a id="max"></a>
### `min`, `max`

`min(x : T) -> T`, `max(x : T) -> T` (or `T?`)

Returns the smallest or largest present value of `x`. Works for every type (`false < true`, texts compare by Unicode code point, and `NaN` is the largest float). For values of one row, use [`least` / `greatest`](#least).

```sancho
--8<-- "examples/sancho/functions/min_max.sancho"
```

```text
--8<-- "examples/sancho/functions/min_max.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/min_max.sql"
```

<a id="median"></a>
<a id="quantile"></a>
### `median`, `quantile`

`median(x : number) -> float`, `quantile(x : number, q : number) -> float` (or `float?`)

Returns the median (`q = 0.5`) or continuous percentile `q` of `x`, interpolated linearly between the two nearest values (`quantile(x, 0.9)` of `1` and `4` is `3.7`). `q` must be from `0` to `1` and constant across rows (`literal`, `let`, `parameter`, or template parameter). Computes in `float`; for a `duration`, divide by a unit first (`median(gap / 1 s)`).

```sancho
--8<-- "examples/sancho/functions/median_quantile.sancho"
```

```text
--8<-- "examples/sancho/functions/median_quantile.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/median_quantile.sql"
```

### `std`

`std(x : number) -> float?`

Returns the sample standard deviation of `x` (dividing by `n - 1`), computed in `float`. For a `duration`, divide by a unit first (`std(gap / 1 s)`).

- **Missing values and edge cases:** always has `?`; returns `missing` for zero or one value, and exactly `0.0` when all values are equal. A `NaN` or infinity in `x` gives `NaN`. The last digits can vary across runs, as in SQL.

```sancho
--8<-- "examples/sancho/functions/std.sancho"
```

```text
--8<-- "examples/sancho/functions/std.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/std.sql"
```

### `corr`

`corr(x : number, y : number) -> float?`

Returns the Pearson correlation of rows where **both** `x` and `y` are present, computed in `float`.

- **Windows:** write the window before both arguments or `within` after both (`corr(last 20 rows of price, size)`).
- **Missing values and constant series:** always has `?`; returns `missing` for zero or one row, and `missing` when `x` or `y` never changes. A `NaN` or infinity in either column gives `NaN`. The last digits can vary across runs, as in SQL.

```sancho
--8<-- "examples/sancho/functions/corr.sancho"
```

```text
--8<-- "examples/sancho/functions/corr.txt"
```

**In SQL:** when `x` or `y` does not vary, SQL `corr` returns `NaN` while Sancho returns `missing`.

```sql
--8<-- "examples/sancho/functions/corr.sql"
```

<a id="any"></a>
<a id="every"></a>
### `any`, `every`

`any(c : bool) -> bool`, `every(c : bool) -> bool`

`any(c)` is `true` if `c` is `true` for at least one row. `every(c)` is `true` if `c` is `false` for none, so it always equals `not any(not c)`.

- **No rows:** `any` is `false` and `every` is `true` (both `missing` in `last n rows of` until `n` rows exist).
- **A missing value decides nothing,** so `every` can be `true` although nobody knows it. Below, the first trade of a stock has no trade before it, and its `change` is missing: `rises` is `true` for MSFT. If a missing value should count as `false`, write `every(change > 0 otherwise false)`.

```sancho
--8<-- "examples/sancho/functions/any_every.sancho"
```

```text
--8<-- "examples/sancho/functions/any_every.txt"
```

**In SQL:** `bool_or` and `bool_and` are `NULL` where there is no value.

```sql
--8<-- "examples/sancho/functions/any_every.sql"
```

<a id="first-and-last"></a>
### `first`

`first(x : T) -> T` (or `T?`)

Returns the first present value of `x` by `time` (or table order if there is no time). Works for every type.

```sancho
--8<-- "examples/sancho/functions/first.sancho"
```

```text
--8<-- "examples/sancho/functions/first.txt"
```

**In SQL:** SQL `first(price ORDER BY ts)` returns `NULL` if the first row is `NULL`; add `FILTER (WHERE price IS NOT NULL)` to skip nulls as Sancho does.

```sql
--8<-- "examples/sancho/functions/first.sql"
```

### `last`

`last` has two forms: an **aggregate** over values, and a **row lookup** into another table. (The word `last` also starts rolling windows like `last 5 min of price`; see [Time series and windows](time.md#moving-averages-and-rolling-windows).)

**1. Aggregate:** `last(x : T) -> T` (or `T?`)

Returns the last present value of `x` by `time` (or table order if there is no time), even across multiple series or after `sort by`. Works for every type.

```sancho
--8<-- "examples/sancho/functions/last.sancho"
```

```text
--8<-- "examples/sancho/functions/last.txt"
```

**In SQL:** plain SQL `last(price ORDER BY ts)` returns `NULL` if the last row is `NULL`; add `FILTER (WHERE price IS NOT NULL)` to match Sancho.

```sql
--8<-- "examples/sancho/functions/last.sql"
```

**2. Row lookup:** `last(T of k <cut>) -> row`

Returns the last matching **row** of table `T` in series `k` within the time cut, or no row. Unlike the aggregate, it does **not** skip a row whose column is missing: if the last matching row has a missing `bid`, `last(quotes of sym through ts).bid` is `missing`, whereas `last((quotes of sym through ts).bid)` looks further back for the last present `bid`. Every column read from the row has `?` until a condition has said that the row is there (`where q is present` removes `?`). See [The last row up to a time](reference.md#the-last-row-up-to-a-time).

```sancho
--8<-- "examples/sancho/functions/last_lookup.sancho"
```

```text
--8<-- "examples/sancho/functions/last_lookup.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/last_lookup.sql"
```

### `time_mean`

`time_mean(x : int | decimal(p, s) | float) -> float?`

Returns the mean of `x` over time: each value counts for as long as it holds, which is until the next row of its series. It goes only over rows of another table, `of` a series and with an end (`before` or `through`).

- **It begins with the row that was valid at the start,** also without [`valid`](time.md#what-was-still-valid). If there is no earlier row, it begins with the first one.
- **Missing values:** the time of a missing `x`, or of a row that a `where` inside leaves out, does not count. If no time counts at all, the result is the value that holds at the end, or `missing`.
- **A limit** as in `valid … for up to 5 min` holds for every value: 5 minutes after its row it no longer counts.
- **For the share of time** in which something is true, write `time_mean(1 if near.bid > 100 else 0)`.
- **For bars,** look at the rows from the bar: `time_mean((quotes of sym from start before start + 1 min).bid)`. The rows of the group itself lack the one that was valid when it began, so they are refused.

```sancho
--8<-- "examples/sancho/functions/time_mean.sancho"
```

```text
--8<-- "examples/sancho/functions/time_mean.txt"
```

**In SQL:** add the time of the next row with `lead`, cut both to the range, and weight by the difference.

```sql
--8<-- "examples/sancho/functions/time_mean.sql"
```

<a id="arg_min"></a>
<a id="arg_max"></a>
### `arg_min`, `arg_max`

`arg_min(x : T, y : U) -> T`, `arg_max(x : T, y : U) -> T` (or `T?`)

Returns `x` from the row with the smallest or largest `y`. Ties pick the first row by `time` (or table order). Works for any types `T` and `U`; `NaN` is the largest float.

- **Windows:** write the window before both arguments or `within` after both: `arg_max(last 5 rows of price, size)`, `arg_max(price, size within ts)`.
- **Missing values:** both `x` and `y` must be present; a row missing either one does not count, as in SQL.

```sancho
--8<-- "examples/sancho/functions/arg_min_max.sancho"
```

```text
--8<-- "examples/sancho/functions/arg_min_max.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/arg_min_max.sql"
```

## Row neighbors and table checks

<a id="prior"></a>
<a id="next"></a>
### `prior`, `next`

`prior(x : T [, n : int]) -> T?`, `next(x : T [, n : int]) -> T?`

Returns `x` from the row `n` places earlier (`prior`, SQL `lag`) or later (`next`, SQL `lead`) in the same series, ordered by `time`. `n` defaults to `1` and must be a whole-program integer of at least `1`.

- **Where they work:** any `each row of` or `each group of` table with a `time` column (not `one group of`, not inside `where`). `next` looks ahead and requires `hindsight`.
- **Missing values and edges:** returns `missing` when there is no row `n` steps away, or if `x` is missing there.

```sancho
--8<-- "examples/sancho/functions/prior_next.sancho"
```

```text
--8<-- "examples/sancho/functions/prior_next.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/prior_next.sql"
```

### `exists`

`exists(rows) -> bool`

Returns `true` if the named rows of another table contain at least one row, and `false` otherwise.

- **Where it works:** any table, on rows of another table (`quotes of sym through ts`, `orders as o where o.customer == id`, or a `let` name for many rows). To filter a series lookup, give the rows a name: `exists(quotes of sym as q through ts where q.bid > 180)`, or bind `let q = quotes of sym through ts` and write `exists(q where q.bid > 180)`.
- **Missing values and no rows:** never returns `missing`; returns `false` for zero rows.

```sancho
--8<-- "examples/sancho/functions/exists.sancho"
```

```text
--8<-- "examples/sancho/functions/exists.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/exists.sql"
```

## Numbers

All functions below operate on values of one row. If any argument is `missing`, the result is `missing` (except [`least` and `greatest`](#least)). A result that overflows its integer or decimal type ends the query with an error.

<a id="abs"></a>
<a id="sign"></a>
### `abs`, `sign`

`abs(x : number) -> same type`, `sign(x : number) -> int`

`abs` returns the magnitude of `x` in the same type; `sign` returns `-1`, `0`, or `1` as an `int`. Because `NaN` orders above all floats in Sancho, `sign(NaN)` is `1`.

```sancho
--8<-- "examples/sancho/functions/abs_sign.sancho"
```

```text
--8<-- "examples/sancho/functions/abs_sign.txt"
```

**In SQL:** `sign(NaN)` is `1` in Sancho and `0` in SQL.

```sql
--8<-- "examples/sancho/functions/abs_sign.sql"
```

<a id="floor"></a>
<a id="ceil"></a>
### `floor`, `ceil`

`floor(x : number) -> int`, `ceil(x : number) -> int`

Rounds `x` down (`floor`) or up (`ceil`) to an `int`. Fails if the result does not fit in a 64-bit integer or for `NaN`. For time buckets and calendar truncation (`date_trunc` / `time_bucket`), see [`floor` for times](#floor-time).

```sancho
--8<-- "examples/sancho/functions/floor_ceil.sancho"
```

```text
--8<-- "examples/sancho/functions/floor_ceil.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/floor_ceil.sql"
```

### `round`

`round(x : number) -> int`, `round(x : number, digits : int) -> same type`

Rounds `x` to the nearest integer (1 argument; fails on overflow or `NaN`) or to `digits` decimal places in the same type (2 arguments). Halves round away from zero: `round(2.5)` is `3` and `round(-2.5)` is `-3`.

- **Second argument:** `digits` is a non-negative whole number, the same for all rows (a literal, a `let`, or a `parameter`). `round(x, 0)` keeps `float` or `decimal(p, s)` rather than returning `int`. For the nearest quarter, write `round(price * 4) / 4`.

```sancho
--8<-- "examples/sancho/functions/round.sancho"
```

```text
--8<-- "examples/sancho/functions/round.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/round.sql"
```

### `mod`

`mod(a : number, b : number) -> common numeric type` (or `?`)

Returns the remainder `a - b * floor(a / b)`, which always has the sign of `b`: `mod(-7, 3)` is `2`.

- **Missing values:** returns `missing` when `b == 0`. `mod(x, 3)` has type `int`, whereas `mod(x, y)` has type `int?` because `y` can be `0`.

```sancho
--8<-- "examples/sancho/functions/mod.sancho"
```

```text
--8<-- "examples/sancho/functions/mod.txt"
```

**In SQL:** SQL `%` keeps the sign of `a`, so the non-negative remainder needs a second modulo.

```sql
--8<-- "examples/sancho/functions/mod.sql"
```

<a id="sqrt"></a>
<a id="exp"></a>
### `sqrt`, `exp`

`sqrt(x : number) -> float?`, `exp(x : number) -> float`

Returns the square root (`sqrt`) or `e^x` (`exp`) as a `float`. `sqrt(x)` returns `missing` when `x < 0`.

```sancho
--8<-- "examples/sancho/functions/sqrt_exp.sancho"
```

```text
--8<-- "examples/sancho/functions/sqrt_exp.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/sqrt_exp.sql"
```

<a id="ln"></a>
<a id="log10"></a>
### `ln`, `log10`

`ln(x : number) -> float?`, `log10(x : number) -> float?`

Returns the natural logarithm (`ln`) or base-10 logarithm (`log10`) as `float?`. Both return `missing` when `x <= 0`.

```sancho
--8<-- "examples/sancho/functions/ln_log10.sancho"
```

```text
--8<-- "examples/sancho/functions/ln_log10.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/ln_log10.sql"
```

<a id="least"></a>
<a id="greatest"></a>
### `least`, `greatest`

`least(a : T, b : T, …) -> T`, `greatest(a : T, b : T, …) -> T`

Returns the smallest or largest of two or more values in one row, converted to their common type.

- **Missing values:** skips missing arguments and returns `missing` only if **all** arguments are missing. The result type has `?` only if every argument has `?`.

```sancho
--8<-- "examples/sancho/functions/least_greatest.sancho"
```

```text
--8<-- "examples/sancho/functions/least_greatest.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/least_greatest.sql"
```

## Texts

All text functions work on values of one row, count Unicode characters from 1, and return `missing` if any argument is `missing`. An empty text `""` is a present value, not `missing`. Matching (`starts_with`, `ends_with`, `contains`, `==`, and `like`) is case-sensitive; apply [`lower`](#lower) to both sides for case-insensitive matching. None uses wildcards or regular expressions; for pattern matching use [`like`](reference.md#conditions).

<a id="length"></a>
<a id="trim"></a>
### `length`, `trim`

`length(x : text) -> int`, `trim(x : text) -> text`

`length` returns the number of Unicode characters in `x`; `trim` removes leading and trailing Unicode whitespace.

```sancho
--8<-- "examples/sancho/functions/length_trim.sancho"
```

```text
--8<-- "examples/sancho/functions/length_trim.txt"
```

**In SQL:** SQL `trim` removes only spaces; Sancho `trim` also removes tabs, line ends, and other Unicode whitespace.

```sql
--8<-- "examples/sancho/functions/length_trim.sql"
```

<a id="lower"></a>
<a id="upper"></a>
### `lower`, `upper`

`lower(x : text) -> text`, `upper(x : text) -> text`

Maps each character one-for-one to lowercase or uppercase (so `ß` stays `ß`).

```sancho
--8<-- "examples/sancho/functions/lower_upper.sancho"
```

```text
--8<-- "examples/sancho/functions/lower_upper.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/lower_upper.sql"
```

<a id="left"></a>
<a id="right"></a>
### `left`, `right`

`left(x : text, n : int) -> text`, `right(x : text, n : int) -> text`

Returns the first or last `n` characters of `x`. Characters beyond the ends are omitted (`left("abc", 5)` is `"abc"`), and `n <= 0` returns `""`.

```sancho
--8<-- "examples/sancho/functions/left_right.sancho"
```

```text
--8<-- "examples/sancho/functions/left_right.txt"
```

**In SQL:** for negative `n`, Sancho returns `""` while SQL drops characters from the other end (`left('abc', -1)` is `'ab'` and `right('abc', -1)` is `'bc'`).

```sql
--8<-- "examples/sancho/functions/left_right.sql"
```

### `substring`

`substring(x : text, start : int, count : int) -> text`

Returns up to `count` characters of `x` starting at 1-based position `start`. Positions before `1` or past the end are clipped (`substring("abc", 0, 2)` is `"a"`, and `count <= 0` returns `""`).

```sancho
--8<-- "examples/sancho/functions/substring.sancho"
```

```text
--8<-- "examples/sancho/functions/substring.txt"
```

**In SQL:** for a negative start, Sancho clips from position `1` while SQL counts from the end (`substring("abc", -1, 3)` is `"a"`, SQL `substr('abc', -1, 3)` is `'c'`).

```sql
--8<-- "examples/sancho/functions/substring.sql"
```

### `replace`

`replace(x : text, old : text, new : text) -> text`

Replaces every occurrence of `old` in `x` with `new`. If `old` is `""`, returns `x` unchanged.

```sancho
--8<-- "examples/sancho/functions/replace.sancho"
```

```text
--8<-- "examples/sancho/functions/replace.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/replace.sql"
```

### `concat`

`concat(a : text, …) -> text`

Joins one or more texts together. Returns `missing` if any argument is `missing`.

```sancho
--8<-- "examples/sancho/functions/concat.sancho"
```

```text
--8<-- "examples/sancho/functions/concat.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/concat.sql"
```

<a id="starts_with"></a>
<a id="ends_with"></a>
<a id="contains"></a>
### `starts_with`, `ends_with`, `contains`

`starts_with(x : text, part : text) -> bool`, `ends_with(x : text, part : text) -> bool`, `contains(x : text, part : text) -> bool`

Tests whether `x` begins with, ends with, or contains `part`. `part` can be a literal or another column.

```sancho
--8<-- "examples/sancho/functions/text_match.sancho"
```

```text
--8<-- "examples/sancho/functions/text_match.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/text_match.sql"
```

## Times

Every time zone argument is an IANA zone name written as a literal or `let` (and not a `parameter`), such as `"America/New_York"`, covering the years 1970 to 2199. All functions below return `missing` if any argument is `missing`. See [Days and time zones](time.md#days-and-time-zones) for daylight-saving rules.

<a id="floor-time"></a>
### `floor` for timestamps and dates

- `floor(ts : instant, width : duration) -> instant` — start of the fixed-width bucket since 1970 UTC (SQL `time_bucket`). `width` must be positive and constant across rows (`literal`, `let`, or `parameter`).
- `floor(ts : instant, period, zone : text) -> instant` — start of the `1 day`, `1 week` (Monday), `1 month`, `1 quarter`, or `1 year` in `zone` (SQL `date_trunc` in a time zone).
- `floor(d : date, period) -> date` — first day of that calendar period, preserving `d`'s time zone if it has one.

```sancho
--8<-- "examples/sancho/functions/floor_time.sancho"
```

```text
--8<-- "examples/sancho/functions/floor_time.txt"
```

**In SQL:** `floor(ts, width)` and `time_bucket` agree only for widths that divide a day; for 7 minutes, `floor` counts from 1970 and `time_bucket` from another origin.

```sql
--8<-- "examples/sancho/functions/floor_time.sql"
```

### `date`

`date(ts : instant, zone : text) -> date in zone`, `date(d : date in zone) -> date`

With an `instant` and a `zone`, returns the local calendar day tagged with that zone. With a single `date`, strips its time zone so dates from two places can be compared.

```sancho
--8<-- "examples/sancho/functions/date.sancho"
```

```text
--8<-- "examples/sancho/functions/date.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/date.sql"
```

<a id="time_of_day"></a>
<a id="midnight"></a>
<a id="instant"></a>
### `time_of_day`, `midnight`, `instant`

- `time_of_day(ts : instant, zone : text) -> time_of_day` — wall-clock time of `ts` in `zone`.
- `midnight(d : date, zone : text) -> instant` — first moment of day `d` in `zone`.
- `instant(d : date, clock : time_of_day, zone : text) -> instant` — first moment of day `d` in `zone` at or after `clock` (picks the first occurrence when clocks fall back, and the next existing moment when clocks spring forward).

If `d` already carries a zone, it must match `zone` (strip it first with `date(d)` if converting zones).

```sancho
--8<-- "examples/sancho/functions/clock_instant.sancho"
```

```text
--8<-- "examples/sancho/functions/clock_instant.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/clock_instant.sql"
```

<a id="year"></a>
<a id="quarter"></a>
<a id="month"></a>
<a id="day"></a>
<a id="weekday"></a>
### `year`, `quarter`, `month`, `day`, `weekday`

`year(d : date) -> int`, `quarter(d : date) -> int`, `month(d : date) -> int`, `day(d : date) -> int`, `weekday(d : date) -> int`

Extracts a calendar part from a `date` (with or without a zone). `weekday` follows ISO 8601: Monday is `1` and Sunday is `7`. For an `instant`, convert to a date first: `year(date(ts, "America/New_York"))`.

```sancho
--8<-- "examples/sancho/functions/date_parts.sancho"
```

```text
--8<-- "examples/sancho/functions/date_parts.txt"
```

**In SQL:**

```sql
--8<-- "examples/sancho/functions/date_parts.sql"
```

## Conversions

All conversion functions work on one row and return `missing` if their argument is `missing`.

<a id="int"></a>
<a id="float"></a>
<a id="decimal"></a>
### `int`, `float`, `decimal`

- `int(x : number) -> int`, `int(x : text) -> int?` — converts a whole number to `int` (fails at run time if a float or decimal has a fractional part: write `round(x)` first). Parses integer text (`"42"`, `"-7"`, `"1_000"`); anything else—including spaces, `"+"`, or `"1.0"`—gives `missing`.
- `float(x : number) -> float`, `float(x : text) -> float?` — converts a number to the nearest `float`, or parses text (digits, optional decimal point, optional `e` exponent).
- `decimal(x : number, p : int, s : int) -> decimal(p, s)`, `decimal(x : text, p : int, s : int) -> decimal(p, s)?` — `p` (1–38) and `s` (0–`p`) are written-out whole numbers (or `let` constants), because the column type depends on them. Fails if an `int` or `decimal` would lose digits; rounds a `float` to `s` digits. For text, returns `missing` if the string has spaces, an exponent, or non-zero digits past scale `s` (use `trim(x)` first if padded).

```sancho
--8<-- "examples/sancho/functions/numeric_casts.sancho"
```

```text
--8<-- "examples/sancho/functions/numeric_casts.txt"
```

**In SQL:** `TRY_CAST` also accepts `' 42'`, `'+4'`, and `'1.6'` (giving `2`), whereas Sancho returns `missing` for all three; Sancho parses `"1_000"`, which `TRY_CAST` rejects.

```sql
--8<-- "examples/sancho/functions/numeric_casts.sql"
```

### `text`

`text(x : any) -> text`

Formats any value—`bool`, `int`, `decimal`, `float`, `instant`, `date`, `time_of_day`, or `duration`—as it is written in a Sancho program (`true`, `420.25`, `2026-03-02T14:30:15Z`, `5 min`).

```sancho
--8<-- "examples/sancho/functions/text_cast.sancho"
```

```text
--8<-- "examples/sancho/functions/text_cast.txt"
```

**In SQL:** `strftime` with `%H:%M:%SZ` drops sub-second digits, whereas `text(ts)` keeps them.

```sql
--8<-- "examples/sancho/functions/text_cast.sql"
```
