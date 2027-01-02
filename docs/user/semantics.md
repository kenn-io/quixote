---
type: Guide
title: "Behavior and limits"
description: "Describe query behavior, null handling and supported limits."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T21:36:10Z" }
---

# Behavior and limits

## Values and reductions

### Aggregates

On empty input, a scalar aggregate returns one row and a grouped aggregate
returns no groups. Sum, average, minimum and maximum ignore nulls and return
null when there are no non-null values. `count()` counts non-null values,
including false. `count_rows()` counts every selected row. Both counts return
zero on empty input.

Variance and standard deviation ignore nulls and return nullable Float64.
Sample functions (`variance()` or `var_samp()`, `stddev()` or `stddev_samp()`)
need at least two values. Population functions (`var_pop()`, `stddev_pop()`)
return null for no values and zero for one value, including NaN or infinity.
With two or more values, any NaN or infinity gives NaN. The result is also
NaN if the Float64 calculation overflows.

`bit_and()`, `bit_or()` and `bit_xor()` combine the bits of the non-null
integers and return their type, or null if there are none.

`any_value()` returns one non-null input with its original type. It is null only
if all inputs are null, so it never gives a null where there is a value. The
chosen value can vary with execution order. Within a group
its result is nullable only if its input is; without a group it is always
nullable, because no input still returns one row.

`median()`, `quantile_cont(fraction)` and `quantile_disc(fraction)` ignore nulls
and return null when nothing is left. The continuous form interpolates between
the two nearest values. It returns Float64 for integers, a microsecond
Timestamp for dates, and the input type for floating-point numbers, decimals,
timestamps, times and lengths of time, rounding decimals, times and lengths toward zero. The discrete form
returns the first value with at least that fraction of the values at or before
it, and accepts every sortable type. `median()` is continuous where the type
allows it, and takes the lower middle value of strings, bytes and booleans.

`string_agg(separator, order_by=...)` joins the non-null strings of a group and
returns null when there are none. `list_agg(order_by=...)` collects every value,
nulls included, into a list. Without `order_by` the values can come in any
order, and it can change between runs. Rows that tie come in any order too.

`first(order_by=...)` returns the value in the first row of a group, which can
be null. Without `order_by` it is any row. `last(order_by=...)` takes the last row
and needs the order. As in a sort, a null key comes last, so it wins unless you use
`SortKey("ts", nulls_first=True)`. `arg_max(by)` and `arg_min(by)` return
the value in the row where `by` is greatest or least, leaving out rows where
either is null.

Where rows tie, these take the one that stands first in the source: files in
their order, and rows in theirs. `last` takes the one that stands last. So the closing price of a bar is the same in every run, also if
several trades have its last time. `first()` in descending order gives the first
of those trades, and not the last one. This holds for a scan, a table or a stream,
with or without filters, computed columns and a limit. The rows that `unnest` makes
stand in the order of the elements. After a join, a
grouping, a union, a window or a sort, rows have no place of their own, and any
of those that tie can win. Add another key to the order there.

`y.corr(x)`, `y.covar_pop(x)`, `y.covar_samp(x)` and `y.regr_slope(x)` return a
Float64 over the rows where both numbers are present, or null if there are none.
`covar_samp` of one row is null. An infinity or NaN gives NaN. `corr` is NaN if either number never changes, and
`regr_slope` is NaN if `x` never does. On several threads the last digits can
differ between runs.

A group keeps all the values that quantiles, `string_agg()` and `list_agg()`
need until the end. Groups can spill to disk, but the values of each one must
fit the query budget together with its result, or the query raises
`ResourceLimitError`.

### Types and overflow

| Type | Operations and limits |
| --- | --- |
| Int8, Int16, Int32, Int64 | Addition, subtraction, multiplication and negation raise an error if the result does not fit into its type. Sums return Int64. |
| UInt8, UInt16, UInt32, UInt64 | Addition, subtraction and multiplication raise an error if the result does not fit into its type. Sums return UInt64. Unsigned negation requires a cast. |
| Float32, Float64 | Arithmetic, comparisons and reductions. NaNs compare equal to each other and sort after numbers in ascending order. |
| Utf8, LargeUtf8 | Bytewise comparisons, sorting, grouping, string operations and regular expressions. |
| Binary, LargeBinary | Raw bytes, including NUL. Compares in unsigned byte order. Use `byte_length()` to count bytes. |
| Timestamp | Signed seconds, milliseconds, microseconds or nanoseconds since 1970-01-01 UTC, naive or in a named zone. Date parts use UTC. Comparisons and join keys require matching types; SQL compares mixed units exactly, and a constant can lie outside the range of the column: every nanosecond timestamp is before `DATE '9999-12-31'`. Parquet output is naive or in UTC, not in another zone. |
| Time32, Time64 | Time of day as seconds or milliseconds (Time32), microseconds or nanoseconds (Time64). Comparisons, sorting, grouping and casts between units. |
| Duration | A length of time: a signed 64-bit count of seconds, milliseconds, microseconds or nanoseconds, with days of 24 hours and without months. In SQL it is an `INTERVAL`. Comparisons, sorting, grouping, joins, reductions, and calculations with times, numbers and other lengths. A result that does not fit is an error. |
| Boolean | Comparisons, where false is less than true, sorting, grouping, null tests and three-valued logic. `sum()` counts the rows where it is true. |
| Date32, Date64 | Signed days or milliseconds since 1970-01-01. Date64 comparisons use the stored milliseconds. Both support calendar parts and day arithmetic. |
| Decimal128 | Precision 1 to 38 and scale 0 to precision. Supports exact addition, subtraction and multiplication. Arrow decimals with a negative scale are rejected. |
| Struct | Ordered named fields. Extracting a field from a null struct returns null regardless of the child's stored value. |
| Map | Ordered key-value pairs with required keys. Values can be nullable. |
| List, LargeList | Ordered elements of one type, including nested values. List uses signed 32-bit offsets and LargeList uses signed 64-bit offsets. |

The sum of two Int32 columns is an Int32, so a query that adds 1 to 2,147,483,647 there
fails. Cast an operand first if a result can be larger: `qe.col("a").cast(qe.Type.int64) + qe.col("b")`,
or `CAST(a AS BIGINT) + b` in SQL. A `TRY_CAST` of that sum to `INTEGER` gives `NULL` where
it is too large, but `TRY_CAST(a + b AS BIGINT)` still fails, because `a + b` comes first.

A value that fails is an error only if a row needs it. You can rely on this:

- The select list, `GROUP BY` and `ORDER BY` compute nothing for a row that a join or `WHERE` drops.
  There is one exception: with a declared primary key, a number that does not fit in an
  aggregate can be an error also for a row that the join drops.
- A filter outside of a subquery drops its rows before the subquery computes a value for them,
  also above a `UNION`, `GROUP BY`, `DISTINCT` or `ORDER BY`. This needs a condition that cannot
  fail itself and has no subquery. Above a `GROUP BY`, only what it says about the keys counts. There
  and above a `DISTINCT`, it can compare a floating-point number with constants and do nothing else
  with it, and it must not read a list or a struct. If it reads values that the subquery computes, it
  must be short: with these written out, at most 100 columns, constants and operators. It does not
  reach through a `LIMIT`, `EXCEPT` or `INTERSECT`, into a recursive query, to the values that a
  function of your application reads, or into the side of an outer join that gives NULLs to a row
  without a partner. It reaches the values that a window function reads only if it says something
  about columns in `PARTITION BY` alone.
- The conditions in `WHERE` on the same table can stand in any order.
- A column of a subquery that nobody reads is not computed.
- A `CASE` computes nothing for a branch that it does not take, except for an aggregate, a
  window or a subquery in it.

Do not rely on it for anything else, even where it works:

- a condition beside one that reads another table or has a subquery. The order of the joins and the
  parts of an `OR` that read one table decide which rows it sees
- what a subquery computes, if only a join, `IN` or `EXISTS` outside of it drops the row
- a row or a group that only `HAVING` or `LIMIT` leaves out
- a date or time plus an interval that leaves its type, such as one past the year 294,247 in microseconds
  or 2262 in nanoseconds. If a join drops that row, there can be an error or none
- a value that nobody reads, if it is that of a scalar subquery that reads the outer row, of a
  `sum(DISTINCT x)` without other aggregates, or of an aggregate beside one that you registered

Put the filter where the value is computed, or use `TRY_CAST`, `a // nullif(b, 0)` or a larger
type. If `s` is a number only for the groups in `u`, then
`SELECT x FROM (SELECT g, CAST(s AS INTEGER) AS x FROM t) q WHERE g IN (SELECT g FROM u)` fails,
and `SELECT CAST(s AS INTEGER) AS x FROM t WHERE g IN (SELECT g FROM u)` works. In Python and
C++, call `filter` before the step that computes the value.

A sum of integers is added up exactly, also in a window. If the total does not fit
into 64 bits, the query fails, whatever the order of the rows. To get such a total,
cast the values first: `qe.col("x").cast(qe.Type.decimal128(38, 0)).sum()`. The error always comes if
the answer depends on such a total: because it is in the result, decides which groups come
first, or is read by `HAVING`. Any other total can cause it, but need not: that of a
group that a later step drops, or one that no later step reads.

### Lists, structs and maps

A null list and an empty list are distinct. List length counts null elements.
Python and C++ count positions as Python does, from 0 and without the end of a
slice. SQL counts from 1, and with the end. A negative number counts from the end
everywhere. For the list `[10, 20]`:
{ #positions-in-a-list }

| Python | C++ | SQL | Result |
| --- | --- | --- | --- |
| `items[0]` | `ListElement(0)` | `items[1]` | 10 |
| `items[-1]` | `ListElement(-1)` | `items[-1]` | 20 |
| `items[0:1]` | `SliceRange(0, 1)` | `items[1:1]` | `[10]` |
| `items[1:]` | `SliceRange(1)` | `items[2:]` | `[20]` |

An absent element is null, as SQL `items[0]` is, and a slice without elements is
empty. The same slices cut a text by its characters: `name[1:-1]` leaves out the
first and the last one. The ends of a slice can be expressions, and it has no step.

Membership ignores null elements, returns false for an
empty list, and returns null for a null list or a null needle in a nonempty list.
Equality compares fields or elements in order. Two null children compare equal.
A null value at the outermost level gives a null comparison result.
Map keys and values keep entry order. Map length counts entries, including
those with null values. A null map gives null for length, keys and values.
An empty map has length zero and yields two empty lists. Map lookup returns
null for a missing key, a null key or a null map. Arrow maps can contain
duplicate keys. Quixote returns the first matching entry. DuckDB 2.0.1
rejects duplicate keys and null keys when constructing a map.

A cast between two list types, two maps or two structs converts the parts. Structs
match their fields by name: a new field is null, and others are left out. It is an
error if a part that can be null goes into one that cannot. `try_cast` makes a
part null that it cannot convert, or the whole map if that part is a key.

A list, struct or map can be a key of a group, of `distinct` and of `UNION`,
`INTERSECT` and `EXCEPT`. Equal keys are equal as above, two NaN are equal, and
so are 0.0 and -0.0. Recursive queries with `UNION` do not support such columns.
These operators return 0.0 for a key of -0.0, and the same NaN for every NaN, also
where a group has only one row. That holds for plain floating-point keys too.

Sorts, the keys of a window, `min` and `max`, `greatest` and `least`, and
comparisons with `<` or `between` order them element by element, and structs field
by field. A shorter list goes before a longer one that starts the same, and a map
is a list of its entries. A null inside a value is greater than anything else,
whatever `NULLS FIRST` says about values that are null as a whole. `min` and `max`
return 0.0 for -0.0 inside such a value.

Nested types support up to 32 levels, including the entries struct in a map.
Join by a scalar key to carry nested data through a query.

#### Fixed-size lists

Vectors, such as the embeddings of texts, often come as an Arrow `fixed_size_list` or a
Polars `Array`. Quixote reads them as a `List` and does not copy the values. That holds for
tables, streams, ADBC and Vortex files, and for Parquet files that Arrow wrote from such
columns. Results and written files then have lists too. To get the fixed size back, cast the
result in Arrow:

```python
vectors = result["v"].cast(pa.list_(pa.float32(), 768))
```

One batch can have up to 2,147,483,647 values in such a column, which is 2.7 million rows of 768.
Split a larger one first, for example with `table.to_reader(max_chunksize=1_000_000)`.

### Arithmetic and conversions

LargeUtf8 and LargeBinary use signed 64-bit byte offsets. Cast between offset
widths within either type. A cast to Utf8 or Binary fails if the output array
would exceed 2,147,483,647 bytes; `try_cast` nulls individual values over that
limit. Values that exceed it only together mostly go into several batches. If they
get into one array, both casts fail.
Casts between text and binary types keep the bytes, as in Arrow. A cast to text
raises an error for bytes that are not valid UTF-8, and `try_cast` returns null.
A SQL `CAST` writes a `BLOB` as DuckDB does instead; see [SQL](sql.md#numbers-and-casts).

Integer arithmetic uses the wider operand type when signedness matches. For mixed
signedness it uses the smallest signed type that can hold both ranges. Combining
UInt64 with a signed integer requires an explicit cast for arithmetic, conditional
branches and coalesce. Integer comparisons are exact across all widths. Integer
division returns Float64.
Integer remainder (`%` or `modulo`) truncates the quotient toward zero.
What a zero divisor does depends on the operator, in SQL too:

| Operator | Integers and decimals | Floating-point numbers |
| --- | --- | --- |
| `/` | infinity, or NaN for `0 / 0` | the same |
| `%`, `modulo()` | an error | NaN |
| `int_divide()`, SQL `//` | an error | an error |

Integer casts check the destination range. Cast to Utf8 for base-ten text.

Two Float32 operands produce Float32 for addition, subtraction, multiplication and
division. Combining Float32 with another numeric type uses Float64. All other
divisions, floating-point sums and averages return Float64. A decimal becomes the nearest
Float64, in a cast, a comparison, a division and an average. Decimal sum uses precision 38 and keeps
the input scale. Decimal arithmetic raises an error if the exact result of an
addition, subtraction or multiplication overflows. Use `cast(type)` to convert
between numeric types. If the type keeps fewer digits, the number is rounded as in
a SQL `CAST`: a floating-point number becomes the nearest integer, and a half the
even one, while a cast to a decimal or from one takes a half away from zero. So
2.7 becomes 3 as an Int64, 2.5 becomes 2, and 0.125 becomes 0.13 with two digits.
NumPy, pandas and Polars drop the digits instead, and 2.7 becomes 2 there. For that,
use `cast(type, rounding="truncate")`, or `Rounding::Truncate` in C++. It cuts the
number as it is stored: 0.29 is stored as a little less, and becomes 0.28. Use
`try_cast(type)` to return null instead of raising when a conversion or
overflow fails; errors from the input expression still propagate.

Quixote does not check that the values of a decimal column from Arrow have as few
digits as its type allows. A value with more digits is taken as it is, and a query
that cannot compute with it exactly raises an error. This can happen even for a
row that a join would leave out. Cast such a column to a type with 38 digits first.

An error in one condition of a filter does not count for a row that another one drops,
wherever they stand. So `10 // x > 2 AND x <> 0` never fails. In the same way, an error in one
argument of `&` or `|` (`AND` or `OR` in SQL) does not count if the other decides alone, as in
`CASE WHEN x <> 0 AND 10 // x > 2 THEN 1 END`. A null does not decide: if `x` is null,
`x > 0 AND 10 // 0 > 1` is an error in a `CASE` or a `FILTER`, but not in a `WHERE`, which drops
the row. An error that is not about one value, such as too
little memory, always counts.

Arithmetic and comparisons with a null return null. Filters keep only true,
non-null values.
`false & null` is false and `true | null` is true. Other combinations with null
return null.

`if_else(condition, yes, no)` selects `yes` for true and `no` for false or null.
Decimal branches use a common scale and can include integer literals. A selected
value that needs more than 38 digits at that scale raises an overflow error.

`null_if(a, b)` returns null when the operands compare equal, including two
NaNs. Otherwise it returns `a`, including when `b` is null. Its operands
follow the type rules for conditional branches. `nullif(a, b)` in SQL returns the type
of `a` instead.

`coalesce(a, b, ...)` returns the first non-null value per row. Supply at least
two arguments. Mixing Float32 with another numeric type promotes both to Float64.
Integer arguments follow arithmetic promotion, and integers mixed with floating-point arguments use Float64. Other types must match, including decimal precision and scale or timestamp timezone. The result is nullable only when every argument is nullable.

`greatest(a, b, ...)` and `least(a, b, ...)` return the largest or smallest
non-null value per row across two or more compatible scalar arguments (including
decimals of mixed precision and scale). Nulls are ignored unless every argument
is null. For floating-point inputs, `NaN` sorts after all finite and infinite
values.

`abs()` accepts integers, floating-point values and Decimal128. The minimum signed integer
raises an overflow error. `floor()` and `ceil()` accept the same types and leave
integers unchanged. `round(digits=0)` accepts them too and rounds
ties away from zero. Negative digits round to the left of the decimal point, so `round(-2)`
gives hundreds. An integer keeps its type, and it is an error if the result does not fit:
255 as a UInt8 cannot become 260.
Both floating-point types round the stored binary value. For example, the Float64 value written
as `2.675` is just below the halfway point and rounds to `2.67` at two places.
Decimal results retain their precision. Floor and ceil use scale zero. Round
clamps the output scale to the range between zero and the input scale.
A result outside the decimal precision raises an overflow error.
`trunc(digits=0)` accepts the same types and truncates toward zero. `sqrt()`, `power()`, `ln()`, `log10()`, `log2()` and
`exp()` accept numeric inputs and return Float64, following IEEE 754 for domain
edges (`NaN`, `-inf`, `inf`). `sign()` accepts numeric inputs and returns Int8
(`-1`, `0`, or `1`, with `0` for `NaN`). `int_divide()` truncates integer
quotients toward zero and raises on zero divisors or minimum signed integer
division by `-1`; for floating-point and decimal inputs it performs floating-point
division and raises on zero divisors. `modulo` also supports Decimal128.
These operations preserve nulls.

`sin()`, `cos()`, `tan()`, `cot()`, `asin()`, `acos()`, `atan()`, `atan2(x)`,
their hyperbolic forms, `cbrt()`, `degrees()` and `radians()` accept any number
and return Float64, with `NaN` outside the domain. `is_nan()`, `is_infinite()` and
`is_finite()` accept any number and return Boolean. `gcd()` and `lcm()` accept
integers and return Int64; a larger result raises an overflow error.

`bitwise_and()`, `bitwise_or()`, `bitwise_xor()`, `bitwise_not()`, `shift_left()`
and `shift_right()` accept integers and return their common type. `shift_left()`
raises an error for a negative value or count, and when a set bit would leave the
type. `shift_right()` keeps the sign, and a count that is negative or not smaller
than the width of the type gives zero. In SQL a plain number is a `BIGINT`, so `i >> 32` of an
`INTEGER` column has 64 bits. All of these preserve nulls.

### Casts of texts, dates and times

Text casts to a number, and numbers cast to text. Text may have a sign, a
decimal point, an exponent and space around it. For an integer, `cast()` accepts
only a sign, digits and space around them, while a SQL `CAST` accepts and rounds the rest. For a
decimal, both round the digits beyond its scale. For a floating-point number,
`cast()` reads `0x10` as 16 and fails for a number beyond the range, such as `1e400`.
A SQL `CAST` fails for `0x10` and gives infinity for `1e400`. A floating-point number
prints the shortest digits that read back as the same number, with `.0` for a
whole one and an exponent from `1e+16` up and below `0.0001`. Text casts to
Boolean from `true`, `t`, `yes`, `y`, `1` and their opposites in any case, and a
Boolean prints `true` or `false`. A number is false only when it is zero.

Casting a timestamp to Int64 gives its signed count in the unit of its type, since
1970-01-01 UTC: seconds, milliseconds, microseconds or nanoseconds. Casting an
Int64 to a timestamp reads it in the unit of the target. So 1 becomes one second
after midnight as `timestamp("s")` and one nanosecond after it as
`timestamp("ns")`. Cast through the unit that your numbers have. A Duration converts to and
from Int64 in the same way in Python and C++. In SQL such a cast is an error that names
`epoch(x)` and `to_seconds(n)`, whose unit is clear. A cast of a Duration to a coarser unit
cuts off what that cannot say, and one to text gives `33 days 01:30:00.5`.

Casting Date64 to Date32 floors to the start of the day. For example,
`-1` millisecond becomes 1969-12-31. Casting to Timestamp converts the
milliseconds to the unit of the target. For seconds it floors, so `-1`
millisecond becomes `-1` second. Casting back floors to the preceding
millisecond.
Casting Timestamp to Date32 floors to the start of the UTC day, casting Date32
to Timestamp yields midnight UTC in the destination unit, and casting Timestamp
to Time32 or Time64 extracts the UTC time of day. All of these casts check the
destination range. A cast to Date64 gives whole days too, as Arrow requires: from
a Timestamp or an Int64 it floors to the start of the UTC day. A Date64 column
from outside keeps the milliseconds that it has, and so does a cast of it to Date64.
Casting Date32, Date64, Timestamp, Time32, or Time64 to Utf8
or LargeUtf8 formats ISO text (UTC with a `+00` suffix for zoned timestamps,
trailing fractional zeros omitted, and `(BC)` for years before 1 CE). Casting
Utf8 or LargeUtf8 back parses ISO dates, timestamps, and times; naive
timestamps ignore any written UTC offset, while zoned timestamps apply it.

### Dates and times

For a Date32, Date64 or Timestamp column `d`, `d.year()` returns the Gregorian year,
`d.month()` 1 to 12 and `d.day()` 1 to 31.
`d.day_of_week()` (0 for Sunday to 6 for Saturday), `d.iso_day_of_week()` (1 for
Monday to 7 for Sunday), `d.day_of_year()` (1 to 366), `d.week()` (ISO 8601 week
1 to 53), and `d.quarter()` (1 to 4) are the others. `hour()`, `minute()` and `second()` take a Timestamp,
Time32 or Time64 column, and in SQL also a date, where they are 0. All of them return Int64. `d.epoch()` returns seconds
since 1970-01-01 00:00:00 UTC as Float64 and also accepts Time32 and Time64
(seconds since midnight).
Use `date_trunc("year")`, `"quarter"`, `"month"`, `"week"`, or `"day"`
on a date or Timestamp column (`"week"` truncates to Monday). Timestamps
also accept `"hour"`, `"minute"` and `"second"`, and so does a date in SQL, which stays as it is. Calendar parts and truncation
are computed in UTC; truncation keeps the input's type and timezone. An
unrepresentable start raises an overflow error.

`ts.time_bucket(timedelta(minutes=15))` returns the start of the bucket that a date or
timestamp lies in. The width can also be a pair such as `(3, "month")`, with the units of
`date_add_interval`. As in SQL and DuckDB, buckets of months count from January 2000 and all
others from Monday, 3 January 2000, in UTC. A day is always 24 hours. The result has the
type of the input. Only if a column of whole seconds or milliseconds cannot hold the starts, as with
a width of 1.5 seconds, they come in microseconds. A date gives the
day in which its bucket starts, so with a width that divides a day it stays the same.

For date columns, `d.date_add_days(n)` accepts signed Int32 or Int64 days
and preserves the input type and any time within the day.
A result outside the signed 32-bit day range raises an overflow error.
`d.date_add_interval(unit, count)` shifts a Date32, Date64 or Timestamp by a
signed Int32 or Int64 count of `"year"`, `"quarter"`, `"month"`, `"week"`,
`"day"`, `"hour"`, `"minute"`, `"second"`, `"millisecond"`, or `"microsecond"`.
Month, quarter, and year shifts clamp the day of month to the last day of the
target month (for example, Jan 31 plus 1 month is Feb 28 or Feb 29). Adding a
sub-day unit to a date returns a microsecond Timestamp; adding a finer sub-second
unit to a coarser Timestamp widens its precision while keeping its timezone.
`end.date_diff_days(start)` returns the signed number of days from start to
end as Int64, and `end.date_diff(unit, start)` counts unit boundary crossings
(with `"week"` dividing elapsed days by 7 toward zero, and nanosecond inputs
flooring to the target unit) across dates, timestamps, or compatible times.
Calendar interval shifts and `date_diff` compute calendar fields in UTC while
keeping the input timezone. These date operations propagate nulls and check overflow.

### Lengths of time

`end - start` of two timestamps, of a date and a timestamp, or of two times of day is a
Duration in the finer unit of the two. For two dates it is the number of days, an Int64. A
timestamp with a time zone and one without have no difference: cast one of them. In SQL the
one without a zone counts as UTC.

A Duration can be added to and subtracted from a date or a timestamp, which gives a timestamp.
Multiplied or divided by a number it stays a Duration. An integer and a Decimal give the exact
result, cut toward zero after a division by an integer and rounded to the nearest tick for a
Decimal. A float has 53 bits, so more ticks than that are not exact. Divided by another
Duration it is a Float64. `int_divide()` gives the whole quotient of two of them, and `%` the rest.
`abs()` and a minus sign work, too. `epoch()` returns the seconds as Float64. `day()` is the
number of whole days, and `hour()`, `minute()` and `second()` are the parts beside them, all
with the sign of the length.

Two lengths with different units compare by how long they are, wherever values are compared:
in conditions, `IN`, `CASE`, joins and searches in lists and maps. That is exact, and works for
lengths that do not fit into the unit of the other one. Only if whole lists or structs with
different units inside are compared, such a length is an error. A result that can be either of
two, as of `greatest()`, `coalesce()` or `UNION`, has the finer unit, and fails if a length does
not fit.
In the C++ and Python API, the keys of a join need the same unit.

Calculations with two units are exact, too, and only the result has to fit: `1700-01-01` in
nanoseconds minus `1600-01-01` in seconds are 100 years, although 1600 has no place among
nanoseconds.

`sum()` adds the ticks up exactly and fails if the total does not fit into 64 bits: that is
292 years in nanoseconds and 292,000 years in microseconds. `avg()` gives the nearest tick, and
the even one of two that are as near. `stddev()` and `variance()` need numbers, such as `epoch()`.

### Date formats

`d.strftime(format)` formats a Date32, Date64 or Timestamp in UTC as Utf8, and
`s.strptime(format)` parses text into a microsecond Timestamp. Both take the
specifiers that DuckDB has:

| Specifier | Meaning |
| --- | --- |
| `%Y` `%y` `%m` `%d` `%j` | year, year in two digits, month, day, day of the year |
| `%H` `%I` `%p` `%M` `%S` | hour 00 to 23, hour 01 to 12, AM or PM, minute, second |
| `%g` `%f` `%n` | the fraction of a second in 3, 6 or 9 digits |
| `%a` `%A` `%b` `%B` | weekday and month names in English, short and long |
| `%w` `%u` | weekday from Sunday as 0, weekday from Monday as 1 |
| `%U` `%W` `%V` `%G` | week from Sunday, week from Monday, ISO week, ISO year |
| `%z` `%Z` | UTC offset, time zone name |
| `%x` `%X` `%c` `%%` | `%Y-%m-%d`, `%H:%M:%S`, both of them, a percent sign |

`%-d` and the like leave out leading zeros. The whole text must match the
format, apart from space around it, and names match in any case. Fields that the
format lacks come from 1900-01-01 00:00:00. With `%z` the result is a UTC
timestamp, and with `%n` it has nanoseconds. Parsing does not support `%U`, `%W`,
`%V`, `%G` or `%Z`, and does not compare a weekday with the date. Text that does
not match is an error; `try_strptime(format)` returns null for it.

`make_date(year, month, day)`, `make_time(hour, minute, second)` and
`make_timestamp(year, month, day, hour, minute, second)` build Date32, Time64 and
Timestamp values in microseconds from integers. Seconds may have a fraction and
round to a microsecond, and 60 seconds count as the next minute. A row with a
null part is null, and one with a part out of range is an error, as is a time of
24:00.

For integer, string, binary, date and timestamp columns, `is_in(values)` returns null for null inputs.
A missing value returns null if the list contains null, and false otherwise.

### Strings

String expressions support `starts_with`, `ends_with`, and `contains`.
`like(pattern, escape="")` and `ilike(pattern, escape="")` match the whole
string against a literal or expression pattern. Use `%` for any sequence, `_`
for one Unicode code point, and an optional single non-NUL ASCII `escape`
character to match wildcards literally. `ilike` uses Unicode simple case
folding (matching regex `(?i)`), which differs from DuckDB's lowercasing on a
few characters such as `ſ`/`ς`/`µ`/`İ`.
`substr(start_1based, length)` counts code points starting at one. A negative
start counts from the end, and zero is the position before the first character.
Without a length it returns the rest of the string. Start and length can be
integer expressions; a negative length from an expression returns the
characters before the start. `slice(first, last)` returns the code points from
`first` to `last`, both included. Negative positions count from the end, and
`last` is the end by default. On a list it returns the list of these elements.
`strpos(needle)` returns the one-based Unicode code-point position of the first
match as Int64, `1` for an empty needle, or `0` when absent. These operations
preserve nulls.

`replace(old, new)` replaces non-overlapping matches from left to right. An
empty search string leaves the input unchanged. `split_part(delimiter, part)`
counts fields from one, or from the end for negative positions. Zero and
out-of-range positions return an empty string. An empty delimiter splits on
Unicode code points. `left(n)` and `right(n)` keep `n` code points from the
start or end, or drop `|n|` code points from the opposite end when `n` is
negative. `lpad(length, pad=" ")` and `rpad(length, pad=" ")` pad with repeated
code points of `pad` to `length` code points, truncate to the first `length`
code points when the string is already long enough, return `""` for nonpositive
lengths, and raise an error if padding is needed with an empty `pad`.
`repeat(n)` repeats the string `n` times and returns `""` for nonpositive `n`.
`reverse()` reverses Unicode code points (matching PostgreSQL; unlike DuckDB, it
does not group combining marks or multi-code-point emoji into grapheme clusters).
These functions preserve nulls and `Utf8`/`LargeUtf8` offset width (`lpad` and
`rpad` widen to `LargeUtf8` if either string operand is `LargeUtf8`).

### Regular expressions

`regexp_like(pattern)` searches anywhere in a string. `regexp_extract(pattern, group=0)`
returns the first match. Group 0 selects the whole match and groups 1 through 9
select captures. A missing match or capture returns `""`. Indices outside 0 through 9
raise an error. Both methods propagate nulls.

`regexp_replace(pattern, replacement)` changes the first match. Pass `replace_all=True`
to change every non-overlapping match. In a Python raw replacement string, `\0` inserts
the whole match, `\1` through `\9` insert captures, and `\\` inserts a backslash.
A reference must name a group in the pattern. `$1` is literal text. An empty pattern
inserts at character boundaries. Global replacement skips an empty match at the end
of the previous match. Extraction and replacement preserve Utf8 or LargeUtf8.

Patterns support `.`, `^`, `$`, bracket classes, ASCII `\d`, `\w`, `\s` and their
uppercase complements, groups, alternation and greedy or lazy repetition. `\b` matches
where a word of ASCII letters, digits and `_` begins or ends, so `é` is not part of a
word. `.` matches one Unicode code point except newline. Use `(?s)` to include
newlines, `(?m)` for line anchors, and `(?i)` for Unicode simple case folding. Scope
flags with `(?i:...)`.
The binder rejects lookarounds, pattern backreferences, repeat counts above 1,000
and patterns exceeding its size or nesting limits.

These forms, which DuckDB accepts, also raise an error: `\B`, `\A`, `\z`, `\C`,
Unicode classes such as `\pL`, `\x` and octal escapes, `\Q...\E`, classes such as
`[[:alpha:]]`, named groups, the flag `U`, flags that are turned off as in `(?-i)`,
and a `{` that does not begin a repeat count. Write `\{` for a literal brace.

### Length, case and other text functions

`s.length()` counts Unicode code points, including combining marks.
`s.byte_length()` counts UTF-8 bytes. Both return Int64.
`lower()` and `upper()` change the letters of all scripts, as Unicode 15.0 lists
them, always one character for one: uppercasing `"café"` gives `"CAFÉ"`, and `"ß"`,
whose capital is `"SS"`, stays as it is. DuckDB makes `"ẞ"` of it. Neither the language
nor the place in the word counts, so lowercasing `"ΟΔΟΣ"` gives `"οδοσ"`, with the `σ`
that stands inside a word. `initcap()` capitalizes the first letter of each word and
lowercases the others. A word is made of ASCII letters and digits, and of all characters
outside of ASCII that are no spaces. `ascii()` returns the Unicode code point
of the first character as Int32, or `0` for `""`. `chr()` turns an integer
Unicode code point (`0` through `0x10FFFF`, excluding UTF-16 surrogates) into a
one-character Utf8 string and raises an error for any other value.
`translate(from_chars, to_chars)` replaces each code point in `from_chars` with
the matching code point in `to_chars` (the first occurrence in `from_chars`
wins, and characters in `from_chars` with no counterpart in `to_chars` are
removed; `LargeUtf8` widens if either the input or `to_chars` is `LargeUtf8`).
`trim()`, `ltrim()` and `rtrim()` remove Unicode
space separators (category Zs) from both ends, the start or the end,
respectively. Tabs and line breaks are preserved. With an argument, as in
`trim("xy")`, they remove any of its code points instead. `hex()` returns the
upper-case hexadecimal digits of the bytes of a string or binary value, or of an
integer without leading zeros; a negative integer has the 16 digits of its
64-bit form. `md5()` returns the digest of the bytes as 32 lower-case digits.
`s.concat(t)` joins two
strings and returns null if either input is null. All unary string operations
return null for a null input.

### Grouping and sorting

Group keys may be of any type, also lists, structs and maps. Null keys form their own groups.
Use `group_by(*keys).agg()` or C++ `GroupBy(keys, {})` for one row per distinct tuple.
Without keys, `group_by().agg(...)` and C++ `GroupBy({}, aggregates)` make one group of all rows
and return one row, also for an empty input, as `select(...)` with the same aggregates does.
Use `distinct()` or C++ `Distinct()` to compare all columns, including decimals.
Rows with nulls in the same positions compare equal when their other values match.
In a group, `count_distinct()` (C++ `CountDistinct()`) ignores nulls and
returns a non-nullable Int64. A group with only nulls returns zero.
Group order is unspecified. Filter/project/limit preserve source order, subject
to any earlier unordered grouping. Direct column aliases retain field metadata;
computed expressions clear it. Schema metadata survives. Duplicate output names
and mixed scalar/reduction projections are errors.

#### Aggregates in one expression

`agg()`, `select()` without keys, `window()` and `window_join()` take expressions over several
aggregates or window functions, as in `price.max() - price.min()` or `price - price.lag()`. The engine
computes each different one once and puts the results together afterwards. So the types and nulls are
those of the parts: `sum() / sum()` is null if a sum is.

Outside of the aggregates only some columns have one value:

- in `agg()` the keys, by their names in the result,
- in `window()` those of the row,
- in `window_join()` those of the left row. If both sides have a `price`, `price - price.max()` takes the left row's
  own `price` and the largest one of the other side.

An aggregate inside of another one, as in `price.max().sum()`, is refused. Compute the inner one in a query
of its own first. `window()` and `window_join()` need an `alias()` for each result.

`sort("key", "other", descending=[False, True])` orders rows by named columns.
Equal keys keep incoming order. Nulls come last by default in either direction;
use `nulls_first=True` to put them first. With a positive limit immediately
after the sort, Quixote scans all rows but keeps only the best candidates and
the batches they reference. With an offset, these are the rows up to the end of the page.
Set a spill directory to sort inputs larger than the working budget.

## Window functions

A window appends a value to each input row. All supported types can partition and
order rows. Null partition keys group together. Equal order keys form a peer
group, including equal nulls and NaNs. Within a tie, navigation and row
numbering follow input order. Add a unique order key when that order matters.
Use a final sort to choose the order of the result. Without one, the rows can come in
any order: functions over whole partitions, such as `sum(x) OVER (PARTITION BY k)`,
often need no sort at all.

`row_number()`, `rank()` and `dense_rank()` start at one in each partition.
Peers share a rank. After a tie, rank skips the occupied positions and dense
rank advances by one. With no order keys, all rows in a partition are peers.
`lag()` and `lead()` look back or ahead by a nonnegative row count. Zero
selects the current row. The default applies only outside the partition.
An in-range null stays null.

With order keys, an aggregate includes every row through the last peer of the
current row. Without order keys it covers the entire partition. A frame chooses
other rows. `rows_between(-2, 0)` takes the current row and the two before it.
`groups_between` counts groups of peers instead of rows, and `range_between`
measures distance in the only order key, so `range_between(-10, 0)` takes the
rows whose key is at most 10 less than the current one. For a descending key,
rows before the current one have larger keys. `None` reaches the end of the
partition. An integer or decimal key takes an integer or `Decimal` distance, and
only a floating-point key takes a float. Dates, timestamps, times and lengths of time take a `timedelta` or a pair such as
`(-1, "month")`, which clamps to the end of a shorter month, or `(-500, "nanosecond")`, which a `timedelta` cannot say. A row with a null
order key is at a distance only from other null keys. An empty frame counts
zero and otherwise returns null. Pass `exclude="current_row"`, `"group"` or
`"ties"` to leave out the current row, its peers and itself, or only its peers.
`"following"` leaves out every row after the current one, and `"preceding"` the
current row and every one before it. So `range_between(-10, 0, exclude="following")`
does not take later rows with the same key. Peers stand in input order. SQL has no
words for these two.

Of rows that tie, `arg_min(by)` and `arg_max(by)` take the first one in the frame.
`string_agg()`, `list_agg()` and the bitwise aggregates are not supported in windows. A
quantile sorts the values of each partition once and keeps up to 36 bytes for each row of it.

`first_value()`, `last_value()` and `nth_value(n)` read a row of the frame. The
default frame ends at the current row's last peer, so `last_value()` needs
`rows_between(None, None)` to reach the end of the partition. With
`ignore_nulls=True` they, `lag()` and `lead()` pass over nulls. Row numbers,
ranks, `lag()` and `lead()` take no notice of the frame.

`ewm_mean()` averages all rows of the partition up to the current one, with weights
that fall with their age. Give one of these:

- `alpha`: a row that lies k rows back has the weight `(1 - alpha) ** k`.
- `span`: the same with `alpha = 2 / (span + 1)`.
- `half_life`: weights halve every so many rows. A `timedelta`, or a pair such as
  `(5, "minute")`, makes them halve with the time in the only order key instead,
  for rows that are not evenly spaced.

The result is Float64: the weighted sum divided by the sum of the weights. With
`adjust=False` it is `alpha * x + (1 - alpha) * previous` instead, starting from the first
value, as is common for charts. Nulls take no part, but their rows count as age, and a row
with a null shows the mean so far. Rows with equal order keys count one after the
other. An infinity or NaN stays in all later results of its partition. The function takes
no notice of the frame.

Integer and decimal totals over a moving frame are exact. A floating-point sum,
average or variance adds up only the values in its frame, so a NaN, an infinity or a much larger number leaves
no trace after it. The order of the additions can differ from a frame that
starts at the first row, and the last digits with it.

Partitions run on several threads. Several threads also share one large
partition, or a window without partitions, if all functions of the window are
among these:

- `row_number()`, `rank()` and `dense_rank()`
- `lag()` and `lead()` by at most 32,768 rows, without `ignore_nulls`
- over a frame with a fixed number of rows, which reaches at most 32,768 rows to
  either side and has no `exclude`: aggregates without `DISTINCT`, and
  `first_value()`, `last_value()` and `nth_value()` without `ignore_nulls`
- of all rows so far: `count`, `min`, `max`, `first_value()`, `last_value()`, and
  integer or decimal `sum` and `avg`
- without partitions, and if a function in the same window has an `ORDER BY`, also
  `percent_rank()`, `cume_dist()`, `ntile()` and integer or decimal totals of all
  rows, or of those from the current one on

With any other function in the window, one thread does each partition, or the whole
window if it has no partitions. That is also so for:

- the first, nth, last, smallest or largest text of several rows, because one long
  string could go into every row
- a list, struct or map column that passes through the window. One thread then does
  all partitions. A column that the query does not use does not count.

A running total of floating-point numbers is not in the list, because its last
digits would change with the number of threads. If an exact total will do, cast the
numbers to a decimal type first.

The sort of a window can [spill to disk](#disk-spilling). The rows that a function
needs at the same time must fit the query budget, or the query raises
`ResourceLimitError`:

- If several threads can share the rows, as above, each needs some ten thousand rows
  at a time. Ranks and aggregates of all rows so far also need all rows with the same
  order key at once.
- Any other window needs its largest partition as a whole. Without partitions, that
  is the whole input. With one CPU thread or `max_contexts=1`, every window with
  partitions needs this.
- `DISTINCT` and `ignore_nulls` can also keep up to 40 bytes for each row of the
  largest partition.

## Appending queries

Use `left.union_all(right)`, C++ `left.UnionAll(right)`, or
`qe.union_all(queries)` for a nonempty iterable. Rows arrive in input order,
including duplicates. All inputs must belong to the same session. Fields match
by position and must have identical types, including decimal precision, scale,
and timestamp timezone. The first input supplies field names and metadata. A
field is nullable if any input allows nulls there.

Independent inputs stream in sequence. When branches read the same one-shot
source, they share one cursor on the source. The query budget must cover the
batches that later branches still need to read, also with a spill directory. This
differs from a part of a query that is computed once and read several times, which
[can go to disk](#disk-spilling).

## Intersecting and subtracting queries

`left.intersect(right)` returns each row that occurs in both inputs once.
`left.except_(right)` returns each row that occurs only in the left input once.
Pass `all=True` to count copies. For a row that appears five times on the left
and twice on the right, intersection returns two copies and subtraction returns three.

Both operations use the same session and positional schema rules as
`union_all`. They keep the left field names, field metadata and schema metadata.
A field is nullable if either input allows nulls. Equality compares every column.
Nulls match nulls, NaNs match NaNs, and signed zeros match. Text and binary
values compare byte for byte. With zero columns, all rows compare equal.

Quixote counts both inputs before emitting results. Set a spill directory for
counts larger than the working memory limit. Stream large results and use
`sort()` when row order matters.

## Joining queries

Both inputs must come from the same session. Use `left.join(right, on="id")`
for shared key names, or pass `left_on` and `right_on` for different names.
For composite keys, list the columns in matching order. A key can have any type
except a list, struct or map. These can be other columns of the join. To join by a
part of one, take it out first, for example with `struct_field("id")`.
Corresponding types must agree. A null in any key prevents a match.

For Float32 and Float64 keys, positive and negative zero match, and NaNs match each other.
The default inner join returns every matching pair. A left join also returns
each unmatched left row. Use `how="right"` for matching pairs and each unmatched right
row, or `how="full"` to keep unmatched rows from both inputs.
All four joins keep the columns of both sides. On an unmatched row, every
column from the missing side is null.

A key in `on` is one column of the result, as with `USING` in SQL. It stands in its
place among the left columns and has its value in every row, also where only the
right side has the row. So a null in the key does not show that a row has no
match: look at another column that is never null in its own table. To keep the keys
of both sides, name them twice, as in `left_on="id", right_on="id"`. Then the key of
the missing side is null.

Other right fields that share a left name get `suffix` (default `"_right"`).
The resulting names must be unique. A cross join takes no keys and considers
every pair. Joins with keys, or with a range in `filter`, can spill to disk when the
runtime has a spill directory. Other joins without keys keep their build input in memory.

Use `how="semi"` to keep left rows with a match or `how="anti"` to keep
those without one, and `how="right_semi"` or `how="right_anti"` to filter right
rows the same way. The optional `filter` expression sees fields from both
inputs, including suffixed names. Only pairs where it evaluates to true count
as matches. Semi and anti joins return the original columns of the kept side.

With a `filter`, a join of any kind can leave out its keys, as in
`left.join(right, how="left", filter=qe.col("start") < qe.col("time"))`. It keeps
its right input in memory then, as a cross join does. A range like this one is looked
up: a number, date or time of the right side is compared with something from the left
side, at one end or at both. For any other condition the join tests every pair of
rows, so its time grows with the product of the two row counts. Give at least one key
where you can.

### The latest row at a time

`trades.asof_join(quotes, on="ts", by="sym")` gives each trade the last quote of
its symbol at or before the trade's time. It keeps every left row once, in its
order, and the right columns are null where there is no such row. The keys in `by`
are there once. The time of the right row is a column too, with the suffix if it
has the same name, so that you can tell how old the match is. In SQL, write
[`ASOF JOIN`](sql.md#the-nearest-row-in-time).

- `within=timedelta(seconds=5)` leaves out matches that lie further away. A
  distance of exactly five seconds still counts. For an integer time, pass an integer.
  A `timedelta` is a whole number of microseconds. For times in nanoseconds a pair such as
  `(500, "nanosecond")` goes further, and so does a `Timedelta` of pandas.
- `strict=True` leaves out right rows with exactly the same time.
- `direction="forward"` takes the first row at or after the time instead.
- Leave out `by` for a single series, or list several columns. Use `left_on`,
  `right_on`, `left_by` and `right_by` where the names differ.

Neither input has to be sorted. If several right rows share the nearest time, the
last one in the order of the input counts, or the first one with
`direction="forward"`. A null in a key or a time matches nothing. The time must be
a timestamp, date, time of day or integer of the same type on both sides. Keys can
be integers, strings, bytes, booleans, dates, timestamps and times, but not
floating-point numbers or decimals.

The right input is held in memory. That is fastest if the rows of each series lie
together in the order of time, because they are then not sorted. If the right input
does not fit, the join uses the disk when the runtime has a [spill directory](#disk-spilling).
The rows and their order stay the same, but it takes several times as long, because the
join then sorts both inputs and the result.

### Aggregates around a time

`news.window_join(trades, ...)` gives each news item aggregates over the trades of
its symbol around its time. It keeps every left row once, in its order:

```python
news.window_join(
    trades, qe.col("size").sum().alias("volume"), qe.count_rows().alias("trades"),
    on="ts", by="sym", start=-timedelta(minutes=5), end=0, closed="left")
```

`start` and `end` count from the time of the left row, negative before it. Pass
`None` for a side without an end. `closed` says whether rows exactly at the end
points count: `"both"` (the default), `"left"`, `"right"` or `"none"`. The call above
takes the five minutes before the news and leaves out trades at its own time.

**Each of the two can also be a time that the left row has itself**, such as when an order was opened, or 9:30 of its day:

```python
orders.window_join(
    trades, qe.col("size").sum().alias("volume"),
    by="sym", right_on="ts", start=qe.col("opened"), end=qe.col("closed"))
```

- It is a column or an expression with one, such as `qe.col("ts").date_trunc("day")`, and has the type of the time on the right.
- A column is always the moment itself, and never a distance, also if both are numbers. For a distance that is
  another one in each row write `start=qe.col("ts") - qe.col("lookback")`.
- The other end can be a distance, as in `start=qe.col("opened"), end=0`. Only a distance needs the time of the left row,
  so here `left_on` can stay out.
- If such a time is null, or the range ends before it starts, no row is in it.

It takes the aggregates of [window functions](#window-functions), and
also `first_value()`, `last_value()` and `nth_value()` in the order of time. They have the same
types, and several can stand [in one expression](#aggregates-in-one-expression), also with columns of the left row. Without rows a sum is null and a count zero.
An aggregate reads the rows of the right side, and the left row can stand outside of it: `qe.col("bid").avg() - qe.col("price")`. For a value of
both inside of one, [join the pairs and group them](python.md#match-rows-by-time).
`qe.col("price").arg_max("size")` is the price of the largest trade in the range, and the first of them in time if several are equally large.
Keys, times and nulls follow the rules of `asof_join`, but the right input has to fit
into memory. The last digits of a
floating-point sum or average can depend on the order of the left rows and on how they
are divided into batches.

**With few left rows, a long table on the right costs little.** Up to about a million of them, the join reads the left side
first. Of the right one it then keeps only what these rows need: their own series, such as ten symbols out of thousands, the
times around them and, where the match can be as old as you like, the last row of each series before. That holds for
`asof_join()`, `valid_at_start=True` and `time_mean()`, too. Of a file that says which times each of its row groups has, the
join reads only those that it needs. A limit on the age, such as `within`, lets it leave out the older row groups as well.

**`valid_at_start=True` also takes the row that was still valid when the range begins:** the last one before the
start, unless one lies exactly there. A quote holds until the next one comes, so a range in which
nothing arrives still has a price:

```python
trades.window_join(
    quotes, qe.col("bid").min().alias("low"),
    on="ts", by="sym", start=-timedelta(minutes=2), end=0, valid_at_start=True)
```

- Use it for a state, such as a quote, a level or a temperature. A trade from before the range did not
  take place in it, and would count in a sum.
- `valid_at_start=timedelta(hours=1)` takes that row only if it is at most one hour old at the start.
- Of several rows with one time before the start the last one counts, as in `asof_join`. A null in it stays a null:
  nothing looks further back.
- To choose among the quotes, filter them before the join. Then the last one of those is valid.
- `closed` changes nothing for a row exactly at the start: it was valid then, so it counts.

**`time_mean()` is the mean over time:** each value counts for as long as it holds, which is until the next row of its
series comes, or until the end of the range. Only `window_join()` has it, and the range needs an end.

- It always begins with the row that was valid at the start, also without `valid_at_start`. If there is none, it
  begins with the first row of the range.
- The time of a null does not count. To leave out other values, make them null, as in
  `qe.null_if(qe.col("bid"), 0).time_mean()`.
- If no time counts at all, the result is that of a range which ends a moment later: the value that holds at the
  end, or null. So a range without any length gives the value that is valid then.
- With `valid_at_start=timedelta(minutes=5)`, `avg()` takes the row before the start if it is at most 5 minutes old
  there. `time_mean()` counts every value until it is 5 minutes old, which can be in the middle of the range.
- Integers and decimals are rounded to a `double` first. The result never lies outside of the values, and a value that
  does not change comes out as it is. Of several rows with one time the last one counts.
- The time cannot be a date yet.

The left rows can be in any order. It costs little if only neighboring rows are mixed up, as in
a file that several programs wrote. If many rows come in no order at all, it is quicker to sort
them by time first: `news.sort("ts").window_join(...)`. Otherwise the join goes through the
right rows again for each batch of left rows.

### Missing rows of a series

`bars.fill_gaps("minute", by="sym", every=timedelta(minutes=1), carry="close", zero="volume")`
adds a row for each minute that is missing between two bars of a symbol. It adds none
before the first or after the last bar. All rows of the input stay as they are, with
their nulls.

An added row has the keys and its own time. For the other columns, say what it gets:

- `carry`: the last value of the series that is not null.
  `within=timedelta(minutes=5)` carries no value for longer than that.
- `zero`: 0. The column must hold numbers.
- Any column that you do not name is null.

The times of a series must lie whole steps apart. A time in between is an error that
names the series. For timestamps, and for dates with a step of whole days, `time_bucket` with the
width of the step gives times that fit. Its days begin at midnight UTC, also in a column with another time zone. Several rows can have the same
time. All of them stay, and the last one in the order of the input is carried on. Rows without
a time stay too and count for nothing. Null in a key is a series of its own.

A step is a fixed length of time: one day is always 24 hours, also in a time zone with
daylight saving time. For local days, fill a column of dates. Months are not supported.
The time can be a timestamp, date, time of day or integer, and for an integer the step
is an integer. As after a window, sort the result if its order matters.

The input is sorted and can [spill to disk](#disk-spilling) like that of a window. The rows that
are added take no memory of their own until something keeps them.

## Execution and lifetimes

Queries are immutable. In-memory array inputs and unchanged local Parquet scans
are repeatable; an imported Arrow stream has one admitted execution. Failed
admission does not consume that stream. After execution starts, failure or
cancellation does not make it reusable.

`limit(rows, offset=0)` skips the first `offset` rows and returns up to `rows`
in input order. An offset at or beyond the end returns an empty result.
`limit(0)` validates the plan/schema without pulling input. Other limits stop
upstream work after the required rows, then drain already accepted work. Errors
from accepted work still propagate, but rows that are never read raise none.
The expressions of the select list right before a limit are computed after it, so
a row that the limit or its offset leaves out raises no error there either. That is
also so with a sort between them, but not for what the sort needs. DuckDB
does the same for a `LIMIT`, but raises the error of a row that an `OFFSET` without
a `LIMIT` leaves out. Filters, sort keys, window functions and the inputs of aggregates
are computed for all rows that the limit needs to choose from.

A join can stop, too. If an inner join finds no rows on the side that it keeps in
memory, usually the smaller one, it does not read the other table to its end. It does
so only if nothing that the query computes for the rows of that table can fail, as with
plain columns and comparisons. With a cast or a division it reads all of them, so an
error does not come in one run and stay away in the next. Only data that cannot be read,
such as a damaged page of a file, can fail in one run and not in the next.

A limit on groups with no sort between them returns any groups, each with all of
its rows. Quixote groups only the rows it needs for them, and stops reading early
when there is nothing to aggregate. Foreign stream callbacks and blocking file
I/O cannot be forcibly interrupted and can delay cancellation/close.

Results, exported Arrow objects and delivered batches remain valid after closing
their stream, session or runtime. Keep borrowed input storage immutable until
released. A `Result` has repeatable batch cursors/exports; a `Stream` is one
single-consumer cursor, so choose iteration or an Arrow consumer for that cursor.

A query that reads an Arrow table or stream directly, with `from_arrow()` or `tables=`,
takes and checks only the data of the columns that it needs. So damaged data in another
column, like offsets that descend, is not an error then. A PyArrow table or a Polars or
pandas frame is read in parts of up to 32,768 neighbouring rows. The columns of a condition
are checked in every part, and the others only in parts where a row passes. Registering a
table checks all of its data.

Arrow data can have a column of a type that Quixote does not have, such as a calendar interval. In SQL,
only a query that needs the column fails, and says which one it is. `SELECT * EXCLUDE (x)`
leaves it out. `from_arrow()` fails at once: leave the column out of the data first.

The first execution failure is preserved; unpublished output is discarded and
accepted work drains. Already delivered batches remain valid. `Session.cancel()`
affects active queries in that session; closing the session rejects new work.
Closing a runtime drains its sessions and executors. Close is idempotent.

## Memory budgets

Each query has a working memory budget. It covers execution state, temporary
buffers and results that have not been handed to the caller.

In Python and ADBC, an omitted `Runtime` `memory_limit` defaults to 80% of the
memory of the host, or of the container's cgroup if that is less (`R`). In a
container below 480 MiB, `R` leaves 96 MiB free, but is at least half of it. It
does not depend on how much is free. An omitted `Session` `query_memory_limit`
defaults to `R // 4` (`Q`). Keeping `Q` at a quarter of `R` leaves admission
headroom for a nested `collect()` while a `stream()` is open. A query with this
default can get more, up to `R // 2`, when it would otherwise go to disk or fail:
if it ends by itself (not a stream), runs no code of the application, no query
waits, `R // 4` stays unreserved, and the system says that the memory is there.
A query that does not find `Q` free first tries with
[a small part of it](python.md#runtimes-sessions-and-limits). Queries with the default
`Q` leave a sixteenth of `R` for that, so three of them run at a time.
A limit that is set, for a session or for one execution, never changes. In C++,
`RuntimeOptions{}` keeps explicit defaults (`1` CPU thread, `1` I/O thread, `512
MiB` memory), and `RuntimeOptions::HostDefaults()`, `DefaultIoThreads()` and
`DefaultQueryMemoryLimit()` compute the same host-sized defaults on request. A
C++ `Session(runtime)` always gives each query 128 MiB, also if the runtime has
the host's defaults. For a quarter, write `Session(runtime,
RuntimeOptions::DefaultQueryMemoryLimit(runtime->memory_limit()))`.

- `collect()` keeps the whole result inside this budget until completion.
- `stream()` hands over one batch at a time. Once delivered, a batch belongs to
  the caller. Keeping earlier batches does not block the next pull.
- A stream keeps the rows of a file in order, and its threads read ahead for
  that. If you take batches faster than one thread reads them, this uses up to
  16 MiB for each thread, and together at most a quarter of the budget. If you
  take them slowly, little is read ahead. With less than 64 MiB for each thread,
  a file with large row groups gets faster with more threads only up to a point.
  The same is true of a `collect()` whose result takes most of the budget.
- `to_arrow()` hands over the buffers without copying, so an Arrow table still counts
  toward `held_bytes` until you release it. `to_polars()` does the same where Polars
  can use the buffers, as for integers. Polars copies the types that it stores in
  another way, such as short strings and timestamps in seconds, and these copies do
  not count.
- A slice keeps its entire backing allocation alive; two views of the same
  allocation count it once.

The runtime's `memory_limit` controls which queries can start. Most queries
reserve their full working budget. A scalar aggregate over a Parquet scan can
reserve less. A request fails immediately if its budget
exceeds the runtime limit, or if results you still hold leave too little space.
Release those results and retry. If active queries are the blocker, it may wait.
Smaller fitting queries can pass a larger waiting query.

An admitted stream keeps progressing even if the results you hold grow beyond
the runtime limit. Process memory can exceed the runtime limit. Imported
Arrow data, some metadata, adapter/codec allocations and allocator overhead are
outside the working budget. A large
page, dictionary or group table can exhaust the budget even when streaming.

`runtime.stats()` / C++ `MemoryStats` expose `active_reserved_bytes`,
`working_live_bytes`, `held_bytes`, `imported_logical_bytes` and
`metadata_logical_bytes`. Logical imported/metadata totals are not RSS or unique
physical bytes. The lifetime peaks for working, reserved and held memory are
`peak_working_bytes`, `peak_reserved_bytes` and `peak_held_bytes`. These
maxima can occur at different times. `kept_bytes` is freed memory that the
runtime keeps for its next queries. It counts towards the runtime's
`memory_limit` but not towards any query's budget, and goes back to the system
first when used or held memory needs the room.

## Errors

Python budget errors use `ResourceLimitError(MemoryError)`; actual allocation
failure can also raise `MemoryError`. Cancellation uses `CancelledError` and
Ctrl-C uses `KeyboardInterrupt`. Other binding/type/I/O/unsupported failures map
to ordinary Python exceptions. C++ uses exported `EngineError` with an `ErrorCode`.
Arrow C callbacks never propagate C++ exceptions: check status/error text and
release all exported objects.

An error of a SQL statement names a place in it, and shows the line with a mark below the
place. If a value fails while the query runs, such as a text that is not a number, that is
the expression that failed:

```text
SQL error at line 3, column 8: invalid cast: a string cannot be converted to int32
LINE 3:        CAST(quantity AS INTEGER) AS total
               ^
```

For an operator such as `+` it is the operator itself, and for `x::INTEGER` the type. In a
view the error says `of view 'v'` and counts from the start of the view's query. If a
statement reads a query that another `session.sql()` made, and the value fails in there,
the error says `of the statement behind 'a'`, with the name that the statement reads it by.
If statements read it by several names, it says `of another statement`.

A column is the number of a character in its line. Of a long line, the error shows about 80
characters around the place. The first line of the message is complete without the others.
So an error, and a log that has it, can contain what you write into a statement, also a
password.

An error about a file is the one that Python's own `open` raises, such as
`FileNotFoundError`, `PermissionError` or `FileExistsError`. All of them are an `OSError`.
`errno` says what is wrong, and `filename` is the path that you passed. If a file goes away
after you built the query, `filename` is its whole path, because the working directory can
have changed. A pattern without a match and a directory without `.parquet` files also raise
`FileNotFoundError`. In C++ the message has the path.

## Common problems

| Problem | Next step |
| --- | --- |
| Import has no `Runtime` or `Session` | Check `quixote.__file__` in the interpreter you run. Use an isolated environment with `quixote-engine`; the unrelated `quixote` distribution shares the import name. |
| A query exceeds its budget | Use streaming for a large output, or increase the query budget and runtime limit together. Streaming still needs enough working memory for pages and group tables. |
| A second query cannot start while you hold results | Release unneeded results and retry. Raising the runtime limit allows more admission space. |
| "3 open results hold 6.1 GiB of memory, and nobody has read any of them for 30 seconds" | Streams or cursors have rows that you have not read, and a new query has no room beside what they hold. Read one to its end, close it, or lower the [limit of each query](adbc.md#several-open-cursors). |
| "stream input has already been executed" | A stream or a reader, such as a PyArrow `RecordBatchReader`, runs once, because its rows are gone after that. Make a new reader and import that, or `register()` the reader before its first query, which keeps the rows. The old reader imported again gives no rows, and no error. A table, a `ChunkedArray`, a batch or a frame can run any number of times. |
| "Parquet file changed since planning" | A file was written or replaced after you built the query. Build the query again. |
| Texts of a Parquet file come back as bytes | The file does not say that they are text. Read it with [`binary_as_string=True`](parquet.md). |
| A Parquet field is unsupported | Pass `columns=[...]` with the top-level fields you need. Every leaf in a selected field must have a supported type. |
| Output already exists | Choose another path or explicitly pass `overwrite=True`. Failed writes preserve the existing destination. Only a power failure soon after a write can leave a damaged file, and the one that it replaced is gone then, because Quixote does not wait until the disk has all of it. If that matters, sync the file and its folder after the write, in Python with `os.fsync`, or on macOS with `fcntl.F_FULLFSYNC`. |

## Disk spilling

Sorts, the sorts of [windows](#window-functions), hash joins, joins by a range, as-of joins, grouped aggregates, intersections and differences can use temporary files when the runtime has a spill directory. So can a part of a query that is evaluated once and read several times, such as a `WITH` query with a window. It takes no more than half of the spill byte limit, and keeps the rest of its rows in memory. Without a directory, the parts that are kept only to save time get a quarter of the memory limit together. A join or a filter with more rows than that is computed again for each of its readers, if there are at most four, and `explain()` says so in its last lines. An empty directory setting disables spilling. A zero spill byte limit allows unlimited disk use. The working memory limit still applies to input, each merge, and collected output. Stream results to consume an output larger than the query budget.

Sorts, grouped aggregates and `count(DISTINCT)` go to disk only when their next step does not fit into the budget. A sort with up to twice as many rows as fit often writes only a part of them. A hash join keeps the rows of one side until its end,
so it leaves room for the rest of the query and goes to disk a little earlier. `count(DISTINCT)` over texts or with texts as group keys goes there from a quarter of the budget on. On disk
a query takes several times as long ([#1297](https://github.com/kenn-io/quixote/issues/1297)). So if your data fit into memory with little to spare, it can be faster without a directory.

Runtime statistics report live disk use (`spilled_bytes`), its lifetime peak (`peak_spilled_bytes`), and all bytes written including intermediate merges (`total_spilled_bytes`). Closing or cancelling the query releases its files.
