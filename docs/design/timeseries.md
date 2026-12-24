---
type: Explanation
title: "Time series operators"
description: "Explain how operators find rows by series and time, and what they need from their input."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T19:18:06Z" }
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

The build runs in phases with tasks for all threads. Between two phases one
thread numbers the series, while the others are free to work on other stages.
