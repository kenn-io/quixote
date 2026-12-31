---
type: Reference
title: "Functions of Sancho"
description: "Every function of the query language Sancho: totals over rows, numbers, texts, times and conversions, with their types and what they give for missing values."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-29T13:30:00Z" }
---

# Functions of Sancho

**Experimental.** These are all functions that run today. The [reference](reference.md) has the rest of the language, and says how to
[write your own](reference.md#functions-of-your-own).

**Missing values.** If an argument is missing, so is the result. The exceptions are the functions over many rows, which skip what is missing, and
`least` and `greatest`. A `?` in the tables below says that a result can be missing although all arguments are there.

## Over many rows

They go over the rows of a group, [along the rows](reference.md#look-along-the-rows) of a table, or over
[many rows of another table](reference.md#many-rows).

| Function | Type of the result | Of no values |
| --- | --- | --- |
| `count()` | `int`, the rows of a group | 0 |
| `count(x)` | `int`, the values that are not missing | 0 |
| `sum(x)` | `int`, `decimal(38, s)` or `float`, as `x`. Of a `duration` it is one. | 0 |
| `mean(x)` | `float` | missing |
| `min(x)`, `max(x)` | the type of `x` | missing |
| `median(x)`, `quantile(x, q)` | `float`. It lies between the two nearest values in proportion: `quantile(x, 0.9)` of 1 and 4 is 3.7. The `q` is a number from 0 to 1, and is the same for all rows. | missing |
| `std(x)` | `float`, the standard deviation of a sample, which divides by `n - 1` | missing, also of one value |
| `corr(x, y)` | `float`, the correlation (Pearson) of the rows that have both values | missing, also of one row, and where `x` or `y` never changes |
| `first(x)`, `last(x)` | the type of `x`. The first and the last value [by the time of the rows](#first-and-last). | missing |
| `arg_min(x, y)`, `arg_max(x, y)` | the type of `x`. It is the `x` of the row with the least or the largest `y`, and the [first one](#first-and-last) if several have it. | missing |
| `exists(rows)` | `bool`. Only for rows of another table. | `false` |

- **`where` inside** chooses among the rows: `sum(size where side == "buy")`, `count(where side == "buy")`.
- `x` can be calculated: `max(price * size)`. In a table of groups it cannot use a line above in the same table.
- Results can be combined: `range = max(price) - min(price)`, and `vwap = sum(price * size) / sum(size)` is a weighted mean. To use it in several places, make it
  [a measure or a function](reference.md#definitions-and-measures).
- `min`, `max`, `first` and `last` work for every type. `false` is less than `true`, texts are compared by their characters, and
  `NaN` is the largest number.
- For a group, `min(x)`, `max(x)`, `mean(x)`, `median(x)`, `first(x)` and `last(x)` have a `?` only if `x` has one, or if there is a `where`. In
  `one group of` they always have one, because the table can be empty. `std` and `corr` have one everywhere.
- **In a table of groups, a column of the source needs one of these functions,** unless it stands behind `by`.
- `median`, `quantile`, `std` and `corr` take numbers, and count with floats. For a length of time write `median(gap / 1 s)`.

  ```sancho
  --8<-- "examples/sancho/spread.sancho"
  ```

  ```text
  --8<-- "examples/sancho/spread.txt"
  ```

- **Where a value never changes, `corr` is missing,** like every division by zero in Sancho. In SQL and Python it is `NaN` there.
- The last digits of a sum of floats can differ from run to run, as in SQL. So can those of `mean`, `std` and `corr`.
- **To count different values,** make a table with a row for each, and count its rows. A table of groups needs no lines, because
  it has its keys:

  ```sancho
  --8<-- "examples/sancho/different.sancho"
  ```

  ```text
  --8<-- "examples/sancho/different.txt"
  ```

### First and last

**In a table with a time, `first` and `last` go by the time,** also over several series and after a `sort by`. Here each bar has the trades
of all symbols, and `last(sym)` is the symbol of the latest one:

```sancho
--8<-- "examples/sancho/market.sancho"
```

```text
--8<-- "examples/sancho/market.txt"
```

Rows of the same time go as the table gives them. In a table without a time, all rows do: in the order of the data, or as `sort by` has
left them. `arg_min` and `arg_max` choose in the same way if several rows have the same `y`.

`prior(x)`, `prior(x, n)`, `next(x)` and `next(x, n)` give the value of [another row](reference.md#look-along-the-rows).

## Numbers

```sancho
--8<-- "examples/sancho/numbers.sancho"
```

```text
--8<-- "examples/sancho/numbers.txt"
```

| Function | Result |
| --- | --- |
| `abs(x)` | the type of `x` |
| `sign(x)` | -1, 0 or 1 as an `int` |
| `floor(x)`, `ceil(x)`, `round(x)` | an `int`. Halves go away from 0: `round(2.5)` is 3 and `round(-2.5)` is -3. |
| `round(x, 2)` | the type of `x`, with so many digits after the point |
| `mod(a, b)` | the remainder, with the sign of `b`: `mod(-7, 3)` is 2. `?` for `b == 0`. |
| `sqrt(x)` | `float?`, missing below 0 |
| `ln(x)`, `log10(x)` | `float?`, missing for 0 and below |
| `exp(x)` | `float` |
| `least(a, b, …)`, `greatest(a, b, …)` | the type that all have in common. They skip what is missing. |

- **For the nearest multiple** write `round(price * 4) / 4`. `floor(size / 100)` counts whole hundreds.
- `floor(ts, 5 min)` is [for times](#times).
- A result that does not fit its type is an error, such as `round(1e30)`.

## Texts

```sancho
--8<-- "examples/sancho/texts.sancho"
```

```text
--8<-- "examples/sancho/texts.txt"
```

| Function | Result |
| --- | --- |
| `length(x)` | the number of characters, as an `int` |
| `lower(x)`, `upper(x)` | each letter becomes one other, so `ß` stays `ß` |
| `trim(x)` | without white space at both ends |
| `left(x, n)`, `right(x, n)` | the first and the last `n` characters |
| `substring(x, 2, 3)` | three characters from the second one on. Places count from 1. |
| `replace(x, "a", "b")` | every `a` becomes `b` |
| `concat(a, b, …)` | all texts together. Missing if one is. |
| `starts_with(x, "a")`, `ends_with(x, "a")`, `contains(x, "a")` | `bool` |

What lies outside of the text is left out: `left("abc", 5)` is `"abc"`. The text to look for can also be a column. None of these knows patterns;
for those there is [`like`](reference.md#conditions).

## Times

| Function | Result |
| --- | --- |
| `floor(ts, 5 min)` | the beginning of the five minutes, as an `instant`. Any length works. It counts from 1970 in UTC. |
| `floor(ts, 1 month, zone)` | the moment at which the day, week, month, quarter or year begins in a time zone |
| `floor(day, 1 week)` | the first day of the week, month, quarter or year. A week begins on Monday. |
| `date(ts, zone)`, `time_of_day(ts, zone)` | the day and the time on the clock in a zone |
| `midnight(day, zone)` | the moment at which a day begins there |
| `instant(day, 09:30, zone)` | the moment with this time on the clock there |
| `year(day)`, `quarter(day)`, `month(day)`, `day(day)`, `weekday(day)` | an `int`. Monday is 1 and Sunday 7. |
| `date(day)` | the day without its zone, to compare days of two places |

A zone is written out, as in `"Europe/Berlin"`, or stands in a `let` of the program. [Days and time zones](time.md#days-and-time-zones) has an
example.

## Conversions

| Function | Of a number | Of a text |
| --- | --- | --- |
| `int(x)` | an error if digits would be lost: write `int(round(x))`, or just `round(x)` | `int?` |
| `float(x)` | the nearest one | `float?` |
| `decimal(x, 9, 2)` | up to 9 digits, 2 of them after the point. An error if an `int` or `decimal` would lose digits. A `float` is rounded. | `decimal(9, 2)?` |

- **A text that is no number is missing,** such as `int("12a")`, and so is one with spaces around it: use `trim(x)`. Numbers are written as in a program,
  with a minus sign or without.
- **`text(x)`** writes any value as in a program: `100.0`, `true`, `2026-03-02T14:30Z`.
