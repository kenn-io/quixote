---
type: Explanation
title: "Time series operators"
description: "Explain how operators find rows by series and time, and what they need from their input."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T20:02:00Z" }
---

# Time series operators

A time series operator looks at rows of one *series*, such as a symbol or a
sensor, in the order of time. The code lies in `src/timeseries/`.

## The index of series

`SeriesIndex` holds a table in memory and gives each row a position, counted by
series and then by time. It keeps three things: the range of positions of each
series, the times of all positions in one array of 64-bit integers, and a hash
table from the keys to the series. Every search for a time runs through that one
array.

Time series mostly arrive with each series in one piece and in the order of time.
The index checks that while it reads the times, on all threads. If it holds, a
position is just the number of the row, and nothing is sorted or copied. The order
of the series among each other does not matter.

Other tables are distributed to their series in one pass over the rows. That covers
two common cases without a sort: rows by time with the series mixed, as in a feed,
and one sorted piece for each day. A series is sorted only if its times still go
backward after that. One thread sorts a series, so a single long series in random
order gains nothing from more threads. Rows with a null key or time are left out.

Keys are looked up once for each stretch of rows with equal keys. In a feed nearly
every row is such a stretch, so the lookup must be cheap there too. It loads the
keys column by column into 64-bit words, and the table of known keys holds the same
words. A string is compared by its hash first and then by its bytes.

The build runs in phases with tasks for all threads. Between two phases one
thread numbers the series, while the others are free to work on other stages.

## As-of join

`Query::AsofJoin` indexes its right input. Then the left input streams past,
in any order, so it is neither sorted nor collected. Each thread takes a range of
left rows, looks up each stretch of equal keys once, and searches the time of
each row from the last match in that series outward. For increasing times this
costs little more than a merge. Left columns pass through without a copy. The
threads publish their ranges in the order of the input.

In the plan it is a left join with the time as a property of its own,
`JoinPlan::asof`, and not as an equality key. A join tells the scan of its probe
side which keys can match. For the time that would be wrong, because the match
of a row can lie far from it.

Imported Arrow data does not count towards the memory limit, as in other joins.

If less than a quarter of the memory is left for the rest of the query, if the threads
could not all look for matches at once, or if there is no memory for the index,
`AsofSpill` takes over. It puts the rows of both inputs into
one sort by series and time. After that sort the match of a left row is the last
right row above it, so one pass finds all matches, and it holds a single right row at
a time. A second sort by the number of the left row restores their order. Both sorts
go to disk by themselves. Unlike partitions by the keys, this needs no keys at all,
and one series with most of the rows does no harm.

The rows of both inputs share the columns for the keys and the time. The other columns
of one input are null in the rows of the other one. The number of the left row is part
of the sort, and right rows have -1 there. So a right row comes before the left rows of
its time, or after them with `strict`, where it must not match them. A forward join
sorts the times downward and is otherwise the same.

## Window join

`Query::WindowJoin` uses the same index and the same schedule, `SeriesProbe`, but it
cannot go to disk. For
each left row it searches two positions instead of one, the start and the end of a
range. The functions are those of `ORDER BY` windows with a frame:
`RangeFunctions` hands them these ranges in place of frames. So each range costs
what differs from the one before it, and a minimum or a floating-point sum is
never undone.

An end can count from a column of the left rows of its own instead of from their time.
So the two ends of neighboring ranges move apart from each other, and one range can lie
inside of the next one. That needs nothing else: each row that leaves a range has entered
it before, so all steps together are at most twice the rows of all ranges. If the left
rows come in no order, the ranges of a series are put in order by their start and then by
their end. Whether a range ends before it starts is asked for each row, because no row is
valid at the start of such a one.

`valid_at_start` begins a range one row earlier, at the row that was valid when it
starts. A `time_mean` always does that, so it gets ranges of its own. It also gets the
times from which and until which each range goes, without rounding to the unit of the
time. A row counts until the next one of its series, so what the rows inside of a range
add is the same for all ranges. It is folded like a sum. Only the first and the last row
are cut to the range, for each left row anew. The next row after a range is never read:
it may lie in the future. `WeightedMean` holds a sum in two doubles, so that a value
which does not change comes out as it is.

The functions read their columns by position. If the index had to distribute the
rows, the columns are put into that order once, before the first left row.

In the plan the right input has one column for each function. Then come the columns
that some functions read besides, such as what an `arg_max` compares, and then the keys
and the time. So the number of a function is that of its column, and column pruning can
drop both together. It keeps a second column as long as one of its functions stays.
