---
type: Guide
title: "Time series and windows"
description: "Point-in-time lookups, bars, moving averages, rolling windows, look-ahead checks, late data, and time zones in Sancho."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-29T13:00:00Z" }
---

# Time series and windows

Whoever tests an idea on old data can fool themselves with a value that nobody had at that time.
Sancho refuses such a program before it reads a row. This page introduces time series with trades,
quotes, bars, and moving averages, explains how Sancho decides when a row is known, and shows what
to write in the usual cases.

## Trades, quotes, and bars

The examples on this page read two small tables of trades and quotes (`bid` and `ask` prices):

<div class="qx-sample-tables" markdown>

<div markdown>

**`trades`**

| Trade | At | Price | Size |
| --- | --- | ---: | ---: |
| AAPL | 14:30:10 | 180.25 | 100 |
| AAPL | 14:31:40 | 180.25 | 300 |
| AAPL | 14:35:20 | 181.25 | 200 |
| AAPL | 14:36:10 | 180.75 | 150 |
| MSFT | 14:30:15 | 420.25 | 50 |
| MSFT | 14:35:30 | 420.75 | 250 |

</div>

<div markdown>

**`quotes`**

| Quote | At | Bid | Ask |
| --- | --- | ---: | ---: |
| AAPL | 14:30:05 | 180.00 | 180.25 |
| AAPL | 14:31:35 | 180.25 | 180.50 |
| AAPL | 14:35:15 | 180.75 | 181.00 |
| AAPL | 14:36:25 | 181.00 | 181.25 |
| MSFT | 14:30:20 | 420.00 | 420.50 |
| MSFT | 14:35:25 | 420.50 | 420.75 |

</div>

</div>

### Match each trade to its last quote

How much more than the middle of the last quote did each trade pay?

```sancho
--8<-- "examples/sancho/last_quote.sancho"
```

```text
--8<-- "examples/sancho/last_quote.txt"
```

- `series sym` says that rows of one symbol belong together, and `time ts` puts them in order and
  says when each row was known. Both stay in the result automatically.
- `last(quotes of sym through ts)` finds the last quote of the same symbol up to and including the
  trade's time. The first MSFT trade came before the first quote, so `over` is `missing`.

### Make bars

A group can go by a calculated time bucket. `floor(ts, 5 min)` is the start of the five-minute bar
in which a trade happened:

```sancho
--8<-- "examples/sancho/bars.sancho"
```

```text
--8<-- "examples/sancho/bars.txt"
```

`first` and `last` follow the time of the trades. A name from a line above can be used further
down, as `volume` is for `vwap`. Five minutes without a trade have no bar.

## Moving averages and rolling windows

In a table with a `time`, rolling windows run along each series in time order. Use `prior` for the
previous row (SQL `lag`), `mean(last n rows of x)` for a moving average, `history of` for a
running total or running high, and `last 5 min of` for a time-based rolling window:

```sancho
--8<-- "examples/sancho/windows.sancho"
```

```text
--8<-- "examples/sancho/windows.txt"
```

- `last 2 rows of price` returns `missing` on the first row so a short window never looks like a full
  one; write `last up to 2 rows of price` to include partial windows.
- `last 3 rows of price` counts three rows even if `price` is missing in some of them; `mean` then
  averages only the present values.
- `next(price)` (SQL `lead`), `next 5 rows of`, and `next 5 min of` look forward and need `hindsight`.
- Full window rules and `within` partitions are in [Windows and rolling rows](reference.md#windows-and-rolling-rows); see [Where in four places](reference.md#where-in-four-places) for how `where` interacts with windows and lookups.

## When a row is known

| Row | Known |
| --- | --- |
| of an input with a `time` | at that time, or later if the input [says so](#data-that-arrive-late) |
| of `each row of t` | when the row of `t` is |
| of a bar of any width, such as `start = floor(ts, 5 min)` or `floor(ts, 1 min)` | when the bar is over (5 minutes or 1 minute after `start`) |
| of a day—an input with `time day : date in "Europe/Berlin"`, or a group by `day = date(ts, "America/New_York")` | when that day has ended there |
| of a week, a month, a quarter or a year, such as `month = floor(day, 1 month)` | when its last day has ended there |
| of an input without a `time` | always. Sancho takes a list of stocks as known from the beginning. |
| of a group without a time, such as a total for each symbol | when the data end |

**The rule:** in a table with a time, each row can use only what was known at its own time. A table without
a time is a report, and can use everything.

## Look back

The cut stands at the end of a lookup and says which rows count:

| Cut | Rows of the other table |
| --- | --- |
| `through ts` | up to and including `ts` |
| `before ts` | strictly before `ts` (without `ts`) |
| `known by ts` | known at or before `ts` (includes rows known at exactly `ts`) |
| `at ts` | with exactly this time |
| `from ts - 5 min before ts` | in the five minutes before. `after` in place of `from` leaves the beginning out. |
| `from ts - 1 h known by ts` | both conditions together |
| `valid from ts - 5 min through ts` | those of the five minutes, and the one that was [still valid](#what-was-still-valid) when these began. Only for many rows. |

A bound can be calculated: `through ts - 1 min` asks what was known a minute ago. For a table whose rows
are known at their time, `known by ts` and `through ts` are the same.

### What was still valid

A quote holds until the next one comes. In the 30 seconds before a trade there may come one quote, or none, but there was a price all the
time. `valid` in front of `from` adds the row that was valid when the time begins:

```sancho
--8<-- "examples/sancho/valid.sancho"
```

```text
--8<-- "examples/sancho/valid.txt"
```

In the 30 seconds before 14:36:10 no quote came, so `low_came` is missing. For the trade at 14:35:20 the time begins at 14:34:50. One quote came after that, at
14:35:15, and the one of 14:31:35 was still valid at the beginning:

| | `from ts - 30 s` | `valid from ts - 30 s` |
| --- | --- | --- |
| `count(near)` | 1 | 2 |
| `first(near.bid)`, `last(near.bid)` | 180.75, 180.75 | 180.25, 180.75 |
| `min(near.bid)`, `max(near.bid)` | 180.75, 180.75 | 180.25, 180.75 |
| `mean(near.bid)` | 180.75 | 180.5 |

- **Take it for a state, and not for events.** A quote, a level or a temperature holds until the next one. A trade does not, and with `valid`
  a `sum(near.size)` counts one that took place before.
- It adds at most one row for each lookup: the last one before the beginning. If a row stands exactly at the beginning, that is the valid one, and none is
  added. If there is no row before, nothing is.
- **`for up to 1 h` says how old it may be:** `quotes of sym valid from ts - 2 min through ts for up to 1 h`. In the morning the last quote is
  from yesterday.
- `mean` counts each value once, however long it was valid. [`time_mean`](#the-mean-over-time) counts how long.

**What stands behind the rows says which rows there are,** and the valid one is the last of those. These quotes come from two venues:

```sancho
--8<-- "examples/sancho/venues.sancho"
```

```text
--8<-- "examples/sancho/venues.txt"
```

A `where` inside of a function chooses afterwards, among the rows that are there. The two minutes begin at 14:33:20, and the last quote before that is from Q. So
`too_late` does not find the one of N that was valid, and `low_of_n` does.

The condition can read the other table, or compare one of its columns with a value of this row by `==`, as in `where o.venue == venue`.

### The mean over time

A quote that held for a minute says more about the price than one that held for a second. `time_mean` counts each value for as long as it holds:

```sancho
--8<-- "examples/sancho/mean_over_time.sancho"
```

```text
--8<-- "examples/sancho/mean_over_time.txt"
```

- **It always begins with the row that was valid at the beginning,** also without `valid`. The two minutes before 14:36:10 have 180.25 for 65 seconds and 180.75
  for 55, so the mean is 180.4792.
- **A value that runs out:** with `for up to 4 min`, `mean` takes the row that is valid at the beginning if it is at most four minutes old *there*. `time_mean`
  counts it *until* it is four minutes old. For MSFT the bid of 420.0 is from 14:30:20. It counts for 50 seconds, then for a minute nobody knows the price, and
  420.5 counts for 5.
- [More about `time_mean`](functions.md#time_mean): missing values, the share of time, and bars.

### Let the caller set how far to look back

In a study you want to try several lengths. Take a number as a parameter and make the length from it:

```sancho
--8<-- "examples/sancho/parameter.sancho"
```

```text
--8<-- "examples/sancho/parameter.txt"
```

`session.sancho(program, params={"minutes": 1})` runs it for one minute. The program is checked with that value, so a caller cannot
make it look ahead either: Sancho refuses -1.

## A bar is known when it is over

A bar carries the time at which it begins, but its highest price is known only when it ends.
Looking up bars with `through ts` would let a trade at 14:31:40 read the 14:30 bar, which includes
the trades of the next three minutes. Sancho refuses that before reading a row and gives the repair:

```sancho
--8<-- "examples/sancho/early_bar.sancho"
```

```text
--8<-- "examples/sancho/early_bar.txt"
```

With `known by ts`, each trade gets the last bar that has ended:

```sancho
--8<-- "examples/sancho/complete_bar.sancho"
```

```text
--8<-- "examples/sancho/complete_bar.txt"
```

The trade at 14:31:40 finds nothing, because the bar of 14:30 is still running. Five minutes without a
trade produce no bar, so `last(bars of sym known by ts)` returns the most recent bar that exists.

`last(bars of sym before floor(ts, 5 min))` works too: the bar before the present one is over. In a table made from
the bars themselves, `prior(high)` is the bar before.

The same holds for days. The lowest temperature of a day is known when that day is over, so each reading looks at an
earlier day:

```sancho
--8<-- "examples/sancho/daily.sancho"
```

```text
--8<-- "examples/sancho/daily.txt"
```

`before date(ts, NY)` is the last day before today that has readings. With `through date(ts, NY)` a reading would find
its own day, and Sancho refuses that. `known by ts` gives the same answer here, and it is right also for values that are
published later.

Daily data that you have as a table work in the same way, with `time day : date in "America/New_York"` in the input. If they
come out two hours after the end of the day, add the line `known day + 2 h`.

### Weeks and months

A week, a month, a quarter or a year is known when its last day has ended in its time zone:

```sancho
--8<-- "examples/sancho/months.sancho"
```

```text
--8<-- "examples/sancho/months.txt"
```

`daily` has 100 shares for each day of January and 200 for each day of February. On 2 March, `newest` is the total of
February, although that has only 28 days. `last(monthly of sym before this_month)` finds the same one, and `monthly[sym, this_month - 1 month]`
does, too. `before date(ts, NY)` is refused, since the month of today still goes on.

In a table made from `monthly`, a row can use all days of its month: `last(daily of sym before month + 1 month)` is the last one. Quarters made from
months are known when they have ended. Months made from weeks are known up to six days later, as a week can begin in one month and end in the next.

## Data that arrive late

Some data get their time from the event, but reach you later. Say in the input how much later. Here the quotes come
within ten seconds:

```sancho
--8<-- "examples/sancho/late.sancho"
```

```text
--8<-- "examples/sancho/late.txt"
```

The trade at 14:36:10 finds the quote of 14:35:15. The trade at 14:35:20 does not, although that quote is five seconds
older, because it was still on its way. A table made from these quotes is known later as well.

## Look at what came later

To judge a signal, you want to know what happened after it. Mark such a column with **`hindsight`**:

```sancho
--8<-- "examples/sancho/hindsight.sancho"
```

```text
--8<-- "examples/sancho/hindsight.txt"
```

- **The mark goes on.** A column that uses `moved` needs the mark too, so later data cannot slip into a signal
  through a second table.
- **A mark that is not needed is an error.** So each one tells the reader something.
- `hindsight table name: …` marks a whole table. Use it if a `where`, a `having`, `sort by` or
  `first n rows` looks ahead.
- **Mind the end of the data.** `through ts + 5 min` finds the last quote there is, also if the data end after one minute. In the
  output above, this is the case for the trade at 14:36:10.

`next(price)`, `next 5 rows of price` and `next 5 min of price` look ahead and always need the mark.

## Totals

A total over the whole table is known when the data end. So a trade cannot use the volume of the whole day without a mark:

- **The total so far** is `sum(history of size)`, and that of the last hour `sum(last 1 h of size)`.
- **The share of the whole** is `hindsight share = size / sum(size within sym)`.
- **A report** has no time and needs no mark. Leave the line `time` out of the input, or make a table of groups
  without a time.

## Days and time zones

An `instant` is a moment, and it has a day and an hour only in some place. So everything about days takes the name of a
time zone:

```sancho
--8<-- "examples/sancho/days.sancho"
```

```text
--8<-- "examples/sancho/days.txt"
```

The reading of 04:30 UTC on 8 March belongs to 7 March in New York, where it was 23:30. The clocks changed on 8 March, so that
day has 23 hours.

| You want | Write |
| --- | --- |
| the day in a place | `date(ts, "America/New_York")` |
| the time on the clock there | `time_of_day(ts, "America/New_York")` |
| the moment at which a day, week or month begins there | `floor(ts, 1 week, "America/New_York")` |
| the moment of the opening | `instant(day, 09:30, "America/New_York")` |
| the beginning of a day | `midnight(day, "America/New_York")` |
| only the trades between 09:30 and 16:00 | `where time_of_day(ts, "America/New_York") from 09:30 before 16:00` |
| the next month, or the Monday of a week | `day + 1 month`, `floor(day, 1 week)` |

- **A day is no length of time.** `ts + 24 h` is a length, and `day + 1 day` the next day. `ts + 1 day` is refused, because it does
  not say in which place.
- **A clock that is set back** shows some times twice. `instant` takes the first one. A time that a clock skips
  becomes the next one there is.
- The rules of all zones come with Quixote, for the years 1970 to 2199. A name such as `"New York"` is refused, and
  the message suggests similar ones.

## What Sancho cannot know

It trusts what the program says about the inputs:

- **The `time` of an input is up to you.** If a file has the time of the event but came an hour later, only a line `known`
  tells Sancho.
- **An input without a time counts as known.** A list of the companies of today, used for trades of ten years ago, leaves out
  those that have failed since.
- **It cannot look into a view in SQL.** A rounded time in a view is a mistake that Sancho cannot see:
  with `date_trunc('hour', ts)` as the `time`, a trade at 14:30 could find one of 14:36. Make the bars in Sancho.
