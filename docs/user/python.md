---
type: Guide
title: "Python"
description: "Run queries over PyArrow data using the Python API."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T19:16:55Z" }
---

# Python

With Quixote and PyArrow installed, run `examples/getting_started.py`
to filter a nullable Arrow column, compute a total and stream the selected values.

```python
--8<-- "examples/getting_started.py"
```

The filter keeps 1, 2 and 3. Adding 10 gives 11, 12 and 13, for a total of 36.

Top-level helpers (`qe.from_arrow`, `qe.from_polars`, `qe.scan_parquet`,
`qe.scan_vortex`, `qe.sql`, `qe.execute`, `qe.register`, `qe.unregister`,
`qe.tables`) run on a lazily created default session and runtime that use all
available CPU cores. To write queries in SQL instead of chaining Python methods,
see [SQL](sql.md), or connect through [ADBC](adbc.md).
Build with [Vortex support](vortex.md) to use `scan_vortex` and `sink_vortex`.

## Group and sort

To find the two regions with the highest average sale, group by region and sort
the averages. The second sort key breaks ties by region name.

```python
--8<-- "examples/grouped_averages.py"
```

Use `qe.col("sale").stddev_samp()` or `.var_samp()` for a sample. Use
`.stddev_pop()` or `.var_pop()` for the whole population. To keep an arbitrary
non-null label per group, include `qe.col("label").any_value()` in `agg()`. For the
first or last value of a group say in which order, as in
`qe.col("price").first(order_by="time")`.

You can also filter, select or aggregate again after grouping. Operations run
in their written order. Filtering before a limit can give a different result
from limiting before the filter.

To page through sales by amount, choose a fallback for missing payments, round
the amount, then skip the first row in sort order.

```python
--8<-- "examples/sales_page.py"
```

## Profile a query

See [Profile a query](profiling.md) for operator timings, memory use and execution traces.

## Build and run a query

- Use `qe.from_arrow()` or `qe.from_polars()` (or the matching `Session`
  methods) with a Polars `DataFrame` or `Series`, a PyArrow `Table`, `ChunkedArray` or
  `RecordBatch`, or any Arrow C Array / C Stream producer. A query over a table, an array, a
  frame or a batch can run any number of times. One over a stream or a reader, such
  as a PyArrow `RecordBatchReader`, runs once, because the rows are gone after that;
  `register()` keeps them. Call `.collect()` before passing a `polars.LazyFrame`.
  A pandas `DataFrame` works too, if PyArrow is there. While you use a query or its result, do
  not change the data that it reads in place: not a frame, and not a NumPy array or buffer that
  a table or the batches of a stream use. Quixote does not copy them, so the answer can be
  wrong or the program can crash.
- An Arrow file that PyArrow has mapped into memory (`pa.memory_map()`) works like any other
  table. Open it once and keep the table: a new mapping has to load its pages again. The file
  must not get shorter or change meanwhile. If it gets shorter, the operating system ends
  the program with a bus error (`SIGBUS`), in Quixote as in PyArrow itself.
- Pass names or expressions to `select()`. Use `qe.col("amount")` to refer to a
  column. A keyword names an output, as in `select("city", total=qe.col("fare") + qe.col("tip"))`,
  and so does `.alias("total")`. `agg()` takes names in the same way.
- Use `with_columns(total=qe.col("fare") + qe.col("tip"))` to keep all columns and add one.
  If there is a column of this name already, the new one takes its place. `drop("tip")`
  leaves a column out.
- If a loop computes each step from the one before it, as in `total * rate + total`, give each step
  a `with_columns()` of its own. In a single expression every such step doubles the time to plan
  the query, and after 18 of them it raises `ResourceLimitError`.
- Use `qe.count_rows()` to count rows, and `head()` for the first five.
  `qe.col("fare").between(10, 20)` includes both ends.
- Sort by names, with `descending=True` for all of them or a list such as `descending=[True, False]`.
  Or give a key its own direction: `sort(qe.SortKey("fare", descending=True), "city")`.
- Build typed literals with `qe.lit()` or typed helpers. `qe.lit()` maps Python
  `int` to Int64, `float` to Float64, `bool` to Boolean, `str` to Utf8, `bytes` to Binary,
  `datetime.date` to Date32, `datetime.time` to Time64 in microseconds,
  `datetime.timedelta` to a Duration in microseconds,
  `decimal.Decimal` to Decimal128, and a naive or UTC
  `datetime.datetime` to a microsecond timestamp. Use helpers such as
  `qe.lit_int8(-128)`, `qe.lit_uint64(2**64 - 1)` and `qe.lit_float32(1.5)` for
  other numeric widths, and `qe.lit_null(qe.Type.int64)` for a null of a type.
  Integer membership lists accept the full UInt64 range.
- Cast to the types in `qe.Type`, as in `qe.col("x").cast(qe.Type.int64)`, and
  compare the fields of a schema with them. Simple types are values, such as
  `qe.Type.utf8`, `qe.Type.date32` and `qe.Type.uint16`. The others are calls:
  `qe.Type.decimal128(12, 2)`, `qe.Type.date64()`, `qe.Type.large_utf8()`,
  `qe.Type.large_binary()`, `qe.Type.binary()`, `qe.Type.time("us")`,
  `qe.Type.duration("us")`, `qe.Type.timestamp("us")` and `qe.Type.timestamp("us", tz="UTC")`.
- Subtract two times to get the length between them, as in
  `trips.filter(qe.col("dropoff") - qe.col("pickup") > timedelta(minutes=5))`. It is a
  `timedelta` in Python and a `duration` in Arrow, pandas and Polars. See
  [lengths of time](semantics.md#lengths-of-time).
- A cast rounds, as in SQL: 2.7 becomes 3 as an Int64. Polars, NumPy and pandas drop the
  digits and give 2. Pass `rounding="truncate"` for that. `try_cast()` gives null for a value
  that cannot be converted, where `cast()` raises an error.
- Use `qe.col("ordered").date_add_days(7)` to add a week and
  `qe.col("shipped").date_diff_days(qe.col("ordered"))` to count elapsed days.
  Format a date with `.strftime("%Y-%m")` and parse text with
  `.strptime("%d/%m/%Y")`.
  Extract calendar parts with `.month()` and `.day()`, and find the start of a time
  bucket with `.time_bucket(timedelta(minutes=15))`.
- Use `qe.col("name").trim().lower()` to remove surrounding spaces and
  lowercase ASCII letters. Chain `.concat(other)` to append another string.
  Use `.trim("-")` to remove other characters, `qe.col("name")[1:-1]` to cut by
  position, `.replace(old, new)` to replace literal text and `.split_part("/", -1)`
  to take the last field of a path. To extract the digits from a label such as
  `"item-42"`, use `qe.col("label").regexp_extract(r"item-(\d+)", 1)`.
  See [Behavior and limits](semantics.md) for whitespace and length rules.
- Use `qe.null_if(qe.col("amount"), 0)` to treat zero as missing. Use
  `qe.col("amount") % 10` to compute a remainder.
- Combine parenthesized comparisons with `&`, `|` and `~`.
- In `agg()` and in `select()` without keys, use `sum()`, `avg()`, `min()`, `max()`, `count()`
  and `count_distinct()`, but also `median()`, `quantile_cont(0.9)`, `quantile_disc(0.9)`,
  `string_agg(",")`, `list_agg()`, `first(order_by="ts")`, `last(order_by="ts")`,
  `arg_max("price")` and `arg_min("price")`. See [Aggregates](semantics.md#aggregates).
- Read `query.schema` (and `query.schema.names`) or call `query.explain()` to
  inspect a plan before execution. Call `collect()`, `to_arrow()`, `to_polars()`
  or `stream()` to read results, or `collect().rows()` for
  [Python values](#read-rows-as-python-values). Use `sink_parquet(path)` or
  `write_parquet(path)` to write them to a file.
- Print a collected `Result` to look at it. `print(result)` shows its first ten rows under
  the names and types of the columns, and how many rows there are. Long values are cut, and so
  are the columns that do not fit on a line of 120 characters. `repr(result)` is the same text,
  so a log that has the result in it has data of these rows, too.
- Convert a collected `Result` with `result.to_arrow()` or `result.to_polars()`
  (or pass it directly to `pa.table(result)` or `polars.DataFrame(result)`).
  Neither PyArrow nor Polars is required unless you call those helpers.
  `result.iter_batches()` goes through its batches.
  To read incrementally, use `with query.stream() as stream:` and call
  `batch.to_arrow()` (or `pa.record_batch(batch)`). The context manager closes
  the stream even if you stop early. A query cannot read a stream of its own
  runtime: use the first query itself in the same session, or its `collect()`.
  A stream that you have not read to its end counts like a running query, also while
  nothing reads it. After three or four of them the next query
  [waits](#runtimes-sessions-and-limits), without a message, and in a program with one
  thread for ever. Read each stream to its end or close it. If you need more at once,
  give each a smaller limit: `query.stream(memory_limit="256 MiB")`.

Pass `memory_limit` to `collect()`, `to_arrow()`, `to_polars()` or `stream()`
to override the session's query budget. Byte limits accept integers or strings
such as `"64 MiB"`. Set `max_contexts=1` to run with one execution context.

## Read rows as Python values

For a few rows you need neither PyArrow nor Polars:

```python
--8<-- "examples/rows.py"
```

Each row is a tuple. A null is `None`, and the other values are those of Python, such as `Decimal`,
`date`, `datetime`, `timedelta` and `bytes`. A list stays a list, a struct is a `dict`, and a map is a
list of pairs. For many rows use `to_arrow()` or `to_polars()`: here every value becomes an object of
its own, which takes more time and memory.

Python's times have no nanoseconds, so a time that has some is an error. Cast the column to
microseconds first, as in `.cast(qe.Type.timestamp("us"))`, or use Arrow.

## Runtimes, sessions and limits

Importing `quixote` does not start any worker threads. The first top-level call
or `qe.Session()` creates one shared default `Runtime` sized to your machine
(and container cgroup limits on Linux):

- `cpu_threads`: the hardware threads that the process may use, which are two for each core on
  many machines. It is the most that queries can use, and [a query can take
  fewer](#how-many-threads-a-query-takes)
- `io_threads`: `min(cpu_threads, 8)`. They read and write files. Each Arrow stream that a
  query reads has a thread of its own, so no other query needs the thread of one that waits
- `memory_limit`: 80% of the memory of the machine, or of the container if that is less. How
  much of it is free at the moment does not matter. In a container below 480 MiB it is less,
  because Python and Arrow need room too: 96 MiB stay free, or half of the container
- default `Session` `query_memory_limit`: `runtime.memory_limit // 4`. Most queries reserve
  all of it while they run. A stream that you do not read at the moment
  [lends what it does not use](adbc.md#several-open-cursors) to other queries. A query that is
  alone can get up to half

**A query that is alone gets more.** When a quarter is not enough, a `collect()` or a query
that writes a file or a table asks for more before it goes to disk or fails. It gets up to half of
`runtime.memory_limit`, as long as no other query waits and a quarter stays free for the next one.
The machine must also have enough free memory for three other processes with a query each, so
beside large programs a query stays at its quarter. So does a query that reads from your own code. A
stream or a cursor gets a little less than half, 7/16, because it can stay open for long.
`result.profile.memory_limit` says what a query had in the end.

A limit that you set stays exact: `qe.Session(query_memory_limit="2 GiB")` for a session, or
`query.collect(memory_limit="2 GiB")` for one query. To go back to an exact quarter, pass
`query_memory_limit=runtime.memory_limit // 4`. Then four queries can take all the memory, and even a
lookup waits until one of them ends.

**A small query does not wait for large ones.** With these defaults, three large queries run at a time,
and a fourth one waits, so that small ones find room. A query that does not find its quarter begins with
a small part: 1/256 of `runtime.memory_limit`, and at least 1 MiB. To look up a few rows takes no more than that. If it is not
enough, the query begins again as soon as all of its memory is free, at its old place in the
queue. So it never begins later than if it had waited. Small queries that begin like this take about a
quarter of the threads while large ones run, and more if the large ones leave any. Some queries always
wait for all of their memory:

- a query that clearly has much work, such as a grouping of many millions of rows
- a query that writes a file, an `INSERT` and a `CREATE TABLE ... AS`
- a query that reads from your own code, such as an Arrow stream or a Python function
- `EXPLAIN ANALYZE` and `collect(profile=True)`, because a profile shows a single run

If such small queries run beside large ones, or if more than three large ones are to run at once,
give the large ones a session with a lower limit:

```python
limit = qe.default_runtime().memory_limit // 16
reports = qe.Session(query_memory_limit=limit)
```

Four large queries then reserve only a quarter of the memory. A query that needs more than
its limit fails, or [writes to disk](#disk-spilling) if the runtime has a `spill_directory`.

### How many threads a query takes

All queries of a runtime share its `cpu_threads`. With 32 cores or fewer, a query takes all of
them, unless it has a join and little memory: then it takes one thread for each 2 MiB of its memory
limit, because more of them would mostly wait for memory. With 16 threads that begins below 32 MiB.

On a machine with more than 32 cores, one query leaves some idle, and is faster for it:

- **It takes at most one thread for each core.** With a second thread on each core, most queries
  were slower there when we measured it. Several queries at once still use all threads.
- **A small query takes fewer, but at least 32.** Each thread has to be woken and its groups have to
  be merged at the end, so a query of a tenth of a second is slower with 192 threads than with 32.
  Quixote estimates the work of a query over Parquet files or tables before it runs. If it cannot
  know the work, for a stream for example, it takes one thread for each core.

Only the cores that the process may use count, for example after `taskset` or in a container. A
query that writes a file takes all threads, as it takes much work to encode the rows.

The [profile](profiling.md) and `EXPLAIN ANALYZE` say how many threads a query took. To set the number
yourself, pass `max_contexts` to `collect()`: it counts exactly.

Set `QUIXOTE_CPU_THREADS`, `QUIXOTE_IO_THREADS`, `QUIXOTE_MEMORY_LIMIT` or
`QUIXOTE_QUERY_MEMORY_LIMIT` before the first call to override those defaults.
Use `with qe.Session() as session:` when you want an isolated SQL catalog that
still shares the default runtime's thread pools and memory limit. Use
`qe.default_runtime()`, `qe.default_session()`, `qe.set_default_session()` and
`qe.close_default_session()` to inspect, swap or reset the default session. The limits that
apply are in `runtime.cpu_threads`, `runtime.io_threads`, `runtime.memory_limit`,
`runtime.kept_memory_limit` and `session.query_memory_limit`.

For resource-bounded or multi-tenant embedding, create an explicit `Runtime`
and `Session`. Results remain readable after both close:

```python
--8<-- "examples/in_memory.py"
```

Read `runtime.stats()` after collection to see how much memory the query used.
`peak_working_bytes`, `peak_reserved_bytes` and `peak_held_bytes` give the
maximum working, reserved and caller-held bytes over the runtime's lifetime.
Use a fresh runtime to measure one query.

## When the program ends

Python cancels nothing by itself, so Quixote cancels the queries that still run
when the program ends, and releases what they use. You need not close runtimes,
sessions or streams for that. A query in a daemon thread ends that thread with
`SystemExit`, which Python does not report, and so does a new one. Functions
that you gave to `atexit` before you imported Quixote run later than this and
can still use it.

The end of the program waits up to a second for a Python source that has not
returned, such as a reader that waits for the network. After that its cleanup
does not run, and queries in later `atexit` functions raise `CancelledError`.
The cleanup itself, such as a `finally` block that closes a connection, has no
such limit.

## Memory between queries

On Linux with memory pages of 4 KiB, the usual size, a runtime keeps some memory
that its queries have freed, so that the next query need not ask the system for
it. Queries that follow each other closely then run faster, above all with many
threads. By default the runtime keeps up to a quarter of its `memory_limit` and
at most 8 GiB.

The memory goes back to the system when a query or its result needs the room,
after about two seconds without use, and when the runtime closes. While queries
go on, what none of them has needed for about ten seconds goes back. If the
machine or its container has little memory left, the runtime keeps at most as
much as is still free there, so that other programs get their share. It
only keeps what still fits within `memory_limit` beside the memory that queries
use and results hold, and no query fails or spills to disk because of it.
`runtime.stats()["kept_bytes"]` shows how much is kept now. Pass
`kept_memory_limit` to change the limit, or zero to keep nothing:

```python
runtime = qe.Runtime(kept_memory_limit=0)
```

Two values cost more than they seem to:

- **A small limit makes queries slower than none.** Keep at least 32 MiB for each
  thread. With 1 MiB for all of them, queries take more than half as long again.
- **With zero, each query gets its memory from the system again.** That makes short
  queries slower: a join of 30 ms can take twice as long. Use zero if the memory
  matters more, such as for a process that runs few queries beside others. While
  queries run, the runtime still uses up to 4 MiB for each thread again.

In both cases the C library can keep small pieces of memory, in our tests up to
250 MiB with 64 threads.

The runtime reserves addresses for this memory, far more than it can ever use:
16 TiB with 64 threads and a `memory_limit` of 64 GiB, and never more than 32 TiB.
No memory stands behind them. Tools that show virtual memory, such as the `VSZ`
column of `ps` or `VIRT` in `top`, count them all the same. Watch resident memory
instead (`RSS` or `RES`).
If the program crashes, neither these addresses nor the rows in them are in its
core dump on Linux. Small blocks of query data and the data of your own program
still can be, so treat a dump as if it had your rows.

## Match rows by time

Look up what was known at the time of each row, such as the latest quote for
each trade. Every trade stays, also without a quote. Neither table has to be sorted.

```python
--8<-- "examples/asof_join.py"
```

See [the latest row at a time](semantics.md#the-latest-row-at-a-time) for ties,
nulls and looking forward.

To aggregate all rows around a time instead of taking one, use `window_join`:

```python
--8<-- "examples/window_join.py"
```

The range can also begin or end at a time that the row has itself, such as when an order was opened:

```python
--8<-- "examples/window_ends.py"
```

An aggregate there reads the rows of the other side only. To compare each of them with the left row itself, join the pairs with a condition and group them:

```python
--8<-- "examples/rows_in_a_range.py"
```

A quote or a level holds until the next one comes. `valid_at_start=True` also takes the one that was still valid when the range begins:

```python
--8<-- "examples/valid_at_start.py"
```

`time_mean()` counts each value for as long as it holds:

```python
--8<-- "examples/mean_over_time.py"
```

`fill_gaps` adds the rows that are missing between the times of a series:

```python
--8<-- "examples/fill_gaps.py"
```

See [missing rows of a series](semantics.md#missing-rows-of-a-series) for the rules.

## Window functions

Rank sales within each region and show the cumulative total on every sale.
The two sales tied for first place both include the full tie in their total.

```python
--8<-- "examples/window_sales.py"
```

Use `qe.col("amount").lag(default=0)` to read the preceding sale in the
same region. Pass `frame=qe.rows_between(-2, 0)` to total each sale with the two
before it, or `frame=qe.range_between(-timedelta(days=7), 0)` to total the last
week of a date key. See [window functions](semantics.md#window-functions) for
all frames. `ewm_mean(span=20)` averages with weights that fall with age. Chain another `window()` to change the partition, ordering or frame.

A frame by distance also takes later rows with the same key. In a backtest, a trade
would then see others of the same moment that come after it. Pass
`exclude="following"` to stop at the current row:

```python
--8<-- "examples/trailing_price.py"
```

## Give a calculation a name

An expression can put several aggregates together, such as `(price * size).sum() / size.sum()`.
A Python function that returns it gives the calculation a name. It then works in `agg()`, in `select()`
without keys, in `window()` and in `window_join()`:

```python
--8<-- "examples/named_calculation.py"
```

Outside of the aggregates you can use constants. `agg()` also takes the keys of the grouping there,
`window()` the columns of the row, and `window_join()` those of the left row.
See [Aggregates in one expression](semantics.md#aggregates-in-one-expression).

## Disk spilling

Pass `spill_directory` to `Runtime` to let sorts, also those of windows, hash joins, as-of joins, grouped aggregates, set operations and parts of a query that are read several times write temporary files. For example, `Runtime(spill_directory=path, max_spill_bytes="16 GiB")` caps live runs across queries. No part of the path may be a symbolic link, so on macOS, where the temporary directory lies behind one, pass `os.path.realpath(tempfile.gettempdir())`. A query can have hundreds of these files open. If they take more than a quarter of what the process may open, further ones share a single large file on Linux and macOS, and its space can come back to the disk later.

## Compare two query results

Use `left.intersect(right)` for rows in both queries and `left.except_(right)`
for rows found only on the left. To compare counts as well, pass `all=True`.
For example, `actual.except_(expected, all=True)` returns the extra copies
in `actual`.

## Count distinct values

Use `distinct()` to keep one copy of each row. Use `count_distinct()` to count
different non-null values in a group. To count across the whole input, use it
in `select(...)`, or omit the keys in `group_by().agg(...)`.

```python
--8<-- "examples/distinct_suppliers.py"
```

Distinct counts beside other values, such as a sum, are computed in the same
pass as those values, and one query can count several columns. The query keeps
one entry for each distinct value. If that outgrows the query's memory limit,
the query spills to the runtime's spill directory when one is set, and
otherwise fails with the memory limit error.

## Nested Arrow columns

Use `qe.col("order").struct_field("items")` to select a struct field. List
expressions support `list_length()` and `list_contains(value)`. `items[0]` is the
first element of a list and `items[0:2]` a list of the first two, as in Python:
see [positions in a list](semantics.md#positions-in-a-list). Build a struct with
ordered keyword arguments, such as `qe.struct_(id=qe.col("id"),
items=qe.col("items"))`, and a list of values in each row with
`qe.list_(qe.col("low"), qe.col("high"))`. `qe.list_()` is an empty list of
int32; cast it to another list type.

Inspect child descriptors through `type.fields`, `list_type.value_field` and
`list_type.value_type`. Construct them with `qe.Type.struct([qe.Field("id", qe.Type.int64)])`,
`qe.Type.list_(item)` and `qe.Type.large_list(item)`.

Declare a map with `qe.Type.map_(key_type, value_type, keys_sorted=True)`.
Inspect `key_field`, `item_field` and `keys_sorted` on the type. Use
`qe.col("labels").map_get("region")` to look up a value. Use `map_keys()`,
`map_values()` or `list_length()` to get the keys, values or entry count.
