---
type: Guide
title: "C++"
description: "Use the C++20 SDK to query Arrow data."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T21:28:31Z" }
---

# C++

Use the installed SDK to query an Arrow array from a C++20 application.
Build the supplied example from the source root, replacing `/path/to/sdk`
with the SDK prefix:

```sh
cmake -S examples/cpp -B build/quickstart -G Ninja -DCMAKE_PREFIX_PATH=/path/to/sdk
cmake --build build/quickstart --target quixote_quickstart
./build/quickstart/quixote_quickstart
```

The program prints `total=36 rows=3`. Without `--target`, CMake builds all examples of this
page. The CMake file links
`Quixote::interchange`, which also links the core query engine.

```cmake
--8<-- "examples/cpp/CMakeLists.txt"
```

The program imports a nullable Int64 array, filters it, computes a total and
exports the result through Arrow C Data. The input buffers stay in scope while
the query uses them.

```cpp
--8<-- "examples/cpp/main.cc"
```

## Build a query

- **Inputs and core steps.** Start with `Session::FromTable`,
  `Session::FromSource` or `ScanParquet`. To read data that your application
  supplies, see [Read your own data source](#read-your-own-data-source). Use
  `Filter` to keep rows, `Select`
  to compute columns, `GroupBy(keys, aggregates)` to reduce rows by key, also with several
  aggregates [in one expression](semantics.md#aggregates-in-one-expression), and
  `query.Limit(rows, offset)` to page through a sorted query. For SQL and ADBC
  from C++, see [SQL](sql.md#c) (`<quixote/sql.h>`) and
  [ADBC](adbc.md#c-and-c) (`<quixote/adbc.h>`).
- **Literals and types.** Use `Lit(int64_t{10})` for Int64, `LitInt8(-128)` for
  Int8, `LitUInt64(UINT64_MAX)` for UInt64, `LitFloat32(1.5f)` for
  `Type::Float32`, `Lit("west")` for text and `LitDecimal("0.05")` for an
  exact decimal. Pass a `std::string_view` to `LitBinary` for opaque bytes.
  Use `LitTimestamp({micros, true})` for UTC and `LitTimestamp({micros, false})`
  for a naive timestamp. For another unit or time zone, a time of day or a length of time, use
  `LitTicks` with a count in the unit of the type:
  `LitTicks(nanos, Type::Timestamp(TimeUnit::Nano))`,
  `LitTicks(seconds, Type::Time(TimeUnit::Second))` or
  `LitTicks(5000, Type::Duration(TimeUnit::Milli))`. `LitNull(type)` is a null.
  Dates use `std::chrono::sys_days`. Check type descriptors with
  `Type::Date64()`, `Type::LargeUtf8()`, `Type::LargeBinary()`, `Type::Binary()`,
  `Type::TimestampUtc()` and `Type::TimestampUs()`.
- **Dates and text.** Use `Col("shipped").DateDiffDays(Col("ordered"))` for
  elapsed days, `Col("ordered").DateAddDays(Lit(int64_t{7}))` to shift a date,
  `Month()` and `Day()` for calendar parts, and `Col("time").DateTrunc("hour")`
  or `Col("time").TimeBucket(15, "minute")` to bucket timestamps. For text, use `Trim()`, `LTrim()`, `RTrim()`, `Lower()`,
  `Upper()`, `Concat(other)`, `Replace(old, replacement)`,
  `SliceRange(begin, end)` and `SplitPart(delimiter, part)`. `Length()` counts code points and `ByteLength()`
  counts bytes. Use `Expr::RegexpLike`, `Expr::RegexpExtract` and
  `Expr::RegexpReplace` for regular expressions (pass `true` as the third
  argument to `RegexpReplace` to replace every match). See
  [Behavior and limits](semantics.md) for case and whitespace rules.
- **Math and aggregates.** Use `Coalesce({a, b})` for the first non-null value,
  `NullIf(a, b)` to turn matching values into null, `a.Modulo(b)` for
  remainders, and `Abs()`, `Floor()`, `Ceil()` and `Round(digits)` on numbers.
  In `Select` or `GroupBy`, use `StddevSamp()`, `StddevPop()`, `VarSamp()` and
  `VarPop()` to measure spread, and `AnyValue()` to keep one non-null value in
  its original type. It is null only if all values are. `Col("price").First({{"time"}})` and `Col("price").Last({{"time"}})`
  take the value in the first and in the last row by time.
- **Set operations, joins and sorting.** Use `left.Intersect(right)` to keep
  common rows and `left.Except(right)` to keep rows found only on the left
  (pass `true` as the second argument to compare duplicate counts).
  `Query::Join` takes the right query, two key lists, a `JoinType`, an optional
  filter and a suffix for duplicate names; use `JoinType::Right` or
  `JoinType::Full` for right or full outer joins, and empty key lists for
  `JoinType::Cross`. The result has the keys of both sides. For keys that have one name on both,
  `left.JoinUsing(right, {"id"}, JoinType::Full)` gives each of them once, always with its value.
  `Query::AsofJoin` finds the latest row of a series
  instead: `trades.AsofJoin(quotes, {"sym"}, {"sym"}, "ts", "ts", {.within = {5, "second"}})`.
  The last argument is an `AsofOptions`, which can also look forward or leave out the same time.
  `trades.AsofJoinUsing(quotes, {"sym"}, "ts", "ts")` gives the key once.
  See [The latest row at a time](semantics.md#the-latest-row-at-a-time).
  `Query::WindowJoin` aggregates all rows of a series in a range of time around each row, which a
  `TimeRange` gives:
  `news.WindowJoin(trades, {"sym"}, {"sym"}, "ts", "ts", {Col("size").Sum().Alias("volume")}, {.start = {-5, "minute"}, .end = 0})`.
  `bars.FillGaps("minute", {"sym"}, {1, "minute"}, {.carry = {"close"}, .zero = {"volume"}})` adds the
  [missing rows of a series](semantics.md#missing-rows-of-a-series). Its last argument is a `GapOptions`.
  In a window, `Expr::EwmMean` and `Expr::EwmMeanByTime` give exponentially weighted means.
  Sort with `query.Sort({{"key"}, {"total", true}})` (here, ascending `key` then
  descending `total`). Call `Collect()` for a table or `Stream()` for a move-only
  cursor; both accept `ExecutionOptions` with `memory_limit`, `max_contexts` and `cancel`. Without `max_contexts`, a query
  [takes as many threads as its work is worth](python.md#how-many-threads-a-query-takes).
  Without a limit of its own, a query gets that of its session, which is 128 MiB for
  `Session(runtime)`. With 32 threads or more, this can be too little for all of them to
  read a Parquet file at the same time, and the query is slower than it could be. Give the
  session a larger limit then, for example the one that Python takes: see
  [Memory budgets](semantics.md#memory-budgets).
- **Casts.** `Cast(type)` and `TryCast(type)` round as a SQL `CAST` does, so 2.7 becomes 3.
  Pass `Rounding::Truncate` to drop the digits.
- **Views.** `Table::batches()`, `Type::fields()`, `Type::timezone()` and `Value::as_string()`
  show what their object holds, so they do not compile on a temporary one, as in
  `session.Sql(text).Collect().batches()`. Keep the table in a variable.

## Profile and memory stats

Capture a query profile with `auto profile = query.Collect({.profile = true}).profile();`.
Print `profile->Summary()` for operator timings and row counts, or export data
with `ToJson()`, `ToOtelJson()` and `ToChromeTraceJson()` (for Perfetto).
A profiled stream exposes its profile after EOF or `Close()`. Use
`WriteParquetWithProfile` to include writing in the profile. Trace storage uses
the query budget, `spans_dropped` counts omitted phases, and retained profiles
count toward caller-held memory. See [Profile a query](profiling.md) for
operator details.

Read `Runtime::stats()` after a query finishes. In the returned `MemoryStats`,
`peak_working_bytes` is the most working memory in use at once,
`peak_reserved_bytes` is the largest total of active query reservations, and
`peak_held_bytes` is the most memory held by callers. Each peak covers the
lifetime of the runtime. `kept_bytes` is the freed memory that the runtime keeps
now for its next queries. Set `RuntimeOptions::kept_memory_limit` to change how
much it may keep, or to zero to keep none. See
[memory between queries](python.md#memory-between-queries) for the default and
for when the memory goes back.

Call `Runtime::Executions()` or `Session::Executions()` from any thread to list
in-flight queries as `ExecutionInfo` snapshots. Each entry reports a runtime-unique
`execution_id` (matching `ResultStream::execution_id()`, which stays valid after
EOF or `Close()`), `session_id` (matching `Session::id()`), `state` (`Queued`,
`Admitted`, or `Stopping`), `elapsed_ns` (since registration), `admission_wait_ns`
(time spent waiting for initial memory admission before starting), `memory_limit`
(the execution's current working-memory budget), `reserved_bytes` (working-memory
bytes currently reserved for this execution in the runtime's admission ledger, zero
while queued or once released during cleanup), and the optional
`ExecutionOptions::tag` string. When an unread open result gives unused memory back,
`reserved_bytes` drops to what it still holds and rises again when memory is
restored; the execution stays `Admitted` even while waiting to get its memory back.
A query that [began with a small part of its memory](python.md#runtimes-sessions-and-limits) and
needs more is `Queued` again until it has all of it. Its `admission_wait_ns` goes on, and it still
has a few kilobytes reserved.
Entries in one list are read as active queries are walked and do not represent a
single simultaneous instant.

To let SQL on a session read runtime-wide diagnostics (`quixote_memory()`,
`quixote_spill()`, runtime rows of `quixote_settings()`, and other sessions'
executions in `quixote_queries()`), call `session.SetRuntimeDiagnostics(true)`. By
default (`false`), a session can inspect only its own settings in
`quixote_settings()` and its own in-flight executions in `quixote_queries()`, and
SQL cannot change this setting.

## Share an in-memory database

Use `Database::Make(runtime)` and `db->Connect()` to open several sessions
against the same in-memory `main` schema on one runtime. Ordinary tables and
views survive after all sessions close while the database handle stays alive;
temporary objects, registered queries, host functions, external catalogs,
file-format SQL hooks and `Session::Cancel()` remain per session. Materialize remote or expensive inputs once with `CREATE TABLE ... AS SELECT`:
stored tables stay in `held_bytes` until dropped or until the database, its
sessions, and any `Query` built from those sessions are destroyed. Another
session reading a shared file registered with `RegisterParquet` or
`RegisterVortex` still needs `EnableParquetSql` or `EnableVortexSql` on that
session.

## Exchange Arrow data

Link `Quixote::interchange` and include `<quixote/interchange.h>` for the functions below. They
use only the structs of the Arrow C Data Interface, so your program needs no Arrow library. If it
uses Arrow's own C++ classes, link [`Quixote::arrow`](installation.md#optional-cmake-components) as
well. `FromArrow` and `ToArrow` in `<quixote/arrow.h>` then convert record batches and readers.

On success, `ImportArray` and `ImportStream` take ownership of the C structs
and clear their release callbacks. On failure the caller retains ownership.
Keep imported buffers immutable until release.

Pass empty output structs to `ExportArray`, `ExportTable` and `ExportStream`.
Each export stays valid after the runtime closes. Call each release callback
when finished. Serialize all calls on a C Stream, including release. Check the
return status of `get_schema` and `get_next`. At end of stream, `get_next`
succeeds with a null array release callback.

For a native `ResultStream`, `Next()` blocks until a batch, end of stream or
failure. Use `WaitFor(duration)` for a bounded wait and `Close()` to stop early.
Call `Next()`, `WaitFor()` and `Close()` from your own threads. They fail inside code that
the same runtime calls while a query runs or ends: `open`, `Next()` and `Evaluate()`,
`RequestCancel()`, and the destructors of sources and functions.

Such code can own a stream, a session or a runtime, and can be the last to give it up.
The destructor then cancels the queries and does not wait for them. `RequestCancel()` of
their sources is called on another thread meanwhile, or when your code returns. Memory
and sources stay until the queries have ended. The threads of a runtime end in the
background in that case. If your program must know that all is over before it exits, keep
the runtime in your own code and close it there.

If the stream or session belongs to another runtime, its destructor waits as usual. Two
runtimes whose sources wait for each other in this way hang.

## Window functions

Call `query.Window({"region"}, {{"sales", true}}, {Rank().Alias("place")})`
to rank sales within each region, highest first. Use an empty vector for
either set of keys. Each expression needs a unique output alias. Add
`Col("sales").Lag(1, Lit(int64_t{0})).Alias("previous")` to the same call
to read the preceding Int64 sale, with zero for the first sale in each region.
Pass a frame last to choose the rows that aggregates read:
`{WindowFrame::Unit::Rows, -2, 0}` takes the current row and the two before it,
and `{WindowFrame::Unit::Range, {-1, "month"}, 0}` the month up to a date key.
Add `WindowFrame::Exclude::Following` to leave out later rows with the same key.
See [window functions](semantics.md#window-functions) for the rules.

## Disk spilling

Set `RuntimeOptions::spill_directory` to a writable directory to let sorts, also those of windows, hash joins, as-of joins, grouped aggregates, set operations and parts of a query that are read several times write temporary files. Set `max_spill_bytes` to limit their combined live size across queries. No part of the path may be a symbolic link; `std::filesystem::canonical` resolves them. A query can have hundreds of these files open. If they take more than a quarter of what the process may open, further ones share a single large file on Linux and macOS, and its space can come back to the disk later.

## Nested Arrow columns

`Type::Struct({{"id", Type::Int64}, {"items", Type::List(Type::Utf8)}})`
describes a record containing a list. Use `Type::LargeList` for 64-bit offsets.
Pass a `Field` to either list constructor to preserve the item name, nullability
and metadata. Use `StructField`, `ListLength`, `ListElement` and `ListContains`
on expressions. `StructPack({{"id", Col("id")}, {"items", Col("items")}})`
constructs a non-null struct in the given order. `ListPack({Col("low"), Col("high")})`
makes a list of these values in each row. They need a common type.

Build a map with `Type::Map(key_type, item_type)`. The overload taking two
fields preserves their names, nullability and metadata. The key field must
be required. Pass `true` as the third argument for sorted keys. Use
`MapKeys()`, `MapValues()`, `MapGet(key)` or `ListLength()` on a map expression.

## Read your own data source

`Session::FromSource(schema, open)` makes a table from data that your
application supplies. Quixote calls `open` when a query runs and tells it which
columns the query needs. You return a `BatchSource` that delivers those columns
in batches. Register the query under a name to use it in SQL as often as you like.

```cpp
--8<-- "examples/cpp/table_source.cc"
```

The program prints `events=5, sent 5` and `latest=98, sent 33`. The first query asks for
column `id` from 95 on, so the source sends five rows of its hundred. The second asks
for the events of one site. A query that just counts rows asks for no columns: return
`Batch::WithoutColumns(request.Project(schema), rows)`. In every case,
`request.Project(schema)` is the schema that your source and its batches must have. If
you already have an Arrow C Stream of the requested columns, return
`ImportStream(&stream)` instead of writing a class.

- **When it runs.** Planning, `Explain()` and `LIMIT 0` do not call `open`. Each
  execution calls it at most once, even if the query names the table twice, so
  both uses see the same rows. This holds for each table: if you call
  `FromSource` twice for the same data, you get two tables, and a query that reads
  both opens both. Two queries that run together each call `open`, possibly at the
  same time.
- **Filters.** Quixote filters every row itself, so you can return all of them. To
  send less, use `request.filters`. Each entry has a `column`, which is a position in
  the registered schema, and says what a row needs there to pass:
    - `min` and `max`: the smallest and largest value of an integer, date, unzoned
      timestamp, or floating-point column, from filters such as `id >= 95`, `lat < 40.0`,
      or `BETWEEN`. Each has a `value`. If `inclusive` is false, that value itself does
      not pass.
    - `one_of`: a text column must have one of these values, from `site = 'oslo'`.
    - `none_of`: it must have none of these, from `site <> 'oslo'`. Never beside `one_of`.
    - `nulls`: `Only` for `IS NULL`. `None` if a null cannot pass, from `IS NOT NULL`
      and whenever one of the others is set.

    Each of them stands for itself. Use the ones you like, leave out the rows that
    break them, and no others. A later release can fill them for more types, so skip an
    entry if you do not handle the type of its column. `as_int64()` reads a date as
    days since 1970 for Date32, as milliseconds for Date64, and as ticks in the column's
    time unit for an unzoned timestamp. Compare those numbers and not whole days or
    seconds: for `day < DATE '1970-01-03'`, the largest value is the last millisecond of
    the day before, and for `time < TIMESTAMP '2025-01-01 05:00:00'` on a microsecond
    column, it is `2025-01-01 04:59:59.999999`. For `Float32` and `Float64`, read bounds
    with `as_double()`; `inclusive` describes the emitted endpoint (adjusted to a
    representable value of the column's type and never `NaN` or `-0.0`), `-0.0` equals
    `0.0`, and `NaN` is greater than every number (including `+inf`), so `x > 5` lets
    `NaN` pass in SQL — treat `NaN` as above `+inf` (and keep rows or chunks that may
    hold `NaN` when there is no `max`), because a plain C++ `>` check would drop it.
    Text is compared byte by byte, zeros included.

- **What leaves the machine.** A hint contains values from the query: its literals and the
  values of its parameters. If you send hints to a server, it sees them.
- **When there is no hint.** A filter can always come without one. That is so for
  `OR`, most `IN`, `LIKE`, a range on a UInt64 or zoned timestamp column, and a filter
  that follows one that can fail. If a query reads the table twice, the source is
  opened once for both, and usually gets no hints, even if both parts have the same
  `WHERE`.
- **Size.** If you know about how many rows the table has, say so with
  `FromSource(schema, open, {.estimated_rows = 5'000'000})`. A join keeps its smaller
  side in memory, and Quixote assumes 10,000 rows if you say nothing. Count the whole
  table, not what a filter leaves. A wrong number never makes a result wrong, although a
  `LIMIT` without an order can pick other rows. But if a large table claims to be small, a
  join keeps it in memory. The query is then slower, or fails at its memory limit.
- **Keys of a join.** With `.allow_join_bounds = true`, `min` and `max` can also come from a
  join. For the keys 2, 5 and 8 of a small table, your source hears 2 to 8 and can leave
  out all other rows. Quixote reads the small table first and then calls `open`. If that
  table has no key, or none within the filter of the query, it does not call `open`. A
  range comes under these conditions:
    - A row of your table counts only if it has a match, as in an inner join,
      `IN (SELECT ...)` or `EXISTS`, or if it comes second in a `LEFT JOIN` with a
      smaller table. A list such as `IN (2, 5)` is not a join.
    - The keys are compared as `INTEGER`, `BIGINT` or `DATE`. Your column can have a smaller
      whole-number type if the other side has one of these.
    - The query reads your table only once, and the other side fits in memory.

    It is off because it shows your source values of another table: with a single key, the
    key itself. If the source asks a server, the server sees them. So the application
    should decide about it. A library that provides the source should ask and not turn it
    on by itself.

- **Waiting.** `open` and `Next()` may wait for a server as long as they like. Each
  call runs on a thread that has nothing else to do, so other queries, files and
  [your functions](#call-your-own-function) go on meanwhile. Quixote starts such a thread
  when it needs one, and it ends after about two seconds without work. If the system
  gives no more threads, calls take turns on those that are there. One that waits for long
  then holds up the others, even in the same query. Only if there is no such thread at all
  does the query fail with `ErrorCode::ResourceLimit`. A query keeps its
  [memory budget](semantics.md#memory-budgets) while its source waits. Give sessions small
  budgets if many of them wait, or the next query has to wait for memory.
- **Limits of a server.** Sources wait at the same time, however many there are.
  `RuntimeOptions::io_threads` does not limit them. Those threads read and write local
  files, spill to disk and call an [`OutputFile`](parquet.md#write-to-your-own-storage).
  If a server allows a certain number of requests, count them in your code, for example with a semaphore. The wait for it must
  end when the query is cancelled.
- **Reading ahead.** While other queries are at work and `Next()` answers within 50 µs,
  Quixote calls it again at once, for up to 32,768 rows more than the query needs at the
  moment. So small batches cost less then. If a `LIMIT` can end the query early, it asks
  for one batch at a time.
- **Connection pools.** `open` and `Next()` may wait for a server, but not for
  something that another source keeps between its calls, such as the last connection
  of a pool. Quixote calls the other source again only when its query needs more rows,
  and that can be after yours. Borrow a connection at the start of each `Next()` and
  give it back at the end. If a source has to keep its connection, for example for an
  open cursor, throw an error when the pool is empty instead of waiting.
- **Cancelling.** When a query is cancelled or a `LIMIT` has enough rows, Quixote
  calls `RequestCancel()` at most once, usually while `Next()` still waits on
  another thread. Make `Next()` return soon, with `std::nullopt` or an
  `EngineError` of `ErrorCode::Cancelled`. Quixote cannot interrupt it.
  `Session::Cancel()` can return while `Next()` still runs, but the query does not
  end before `Next()` returns. If it never returns, `Close()` of its session or runtime
  never does either, as in earlier versions, but other sessions now go on.
- **Cancelling `open`.** `open` can connect to a server too. There is no source yet
  that Quixote could call, so `open` gets a `CancelToken` in `ScanRequest::cancel`. Its
  rules are those for [a lookup that waits](#cancel-a-lookup-that-waits). You can keep
  the token and use it in `Next()` as well. It is cancelled just before
  `RequestCancel()`, so you need only one of the two. This part is experimental.
- **Lifetime.** `open` lives as long as any query made from it. Let it own what
  it uses. The source is destroyed after its last batch, on an error, or when the
  query ends, on any thread. A batch can outlive the source, the session and the
  runtime. Its release callback runs when the last reader is done.
- **Memory.** Quixote borrows your buffers. They do not count toward
  `memory_limit` and appear in `MemoryStats::imported_logical_bytes`. A sort or a
  join can hold many batches at once, so keep the total size in mind. Do not make
  `Next()` wait until an earlier batch is released. A sort can keep all of them until
  it has read the last one, so the query would hang. When a query reads the table
  twice, the copies that Quixote keeps for the second read do count, and the query
  fails if they exceed the limit. They cannot go to a spill directory.

Quixote checks what it can and fails the query when a check does not hold:

- `open` returned a source that no other query has used.
- The source and every batch have exactly the requested columns: same order,
  names, types, nullability and metadata as registered.
- `ImportArray` checks array lengths, offsets, and nulls in required columns.

You must guarantee the rest. Breaking one of these can crash the process or give
wrong results:

- Every Arrow buffer is as long as its array's length, offset and type require.
  Arrow's C structs carry no buffer sizes, so nobody can check this. String views
  are the exception: they come with sizes, and those must be true.
- Buffers do not change until Quixote releases them.
- Text is valid UTF-8, and values fit their type.
- `open` can be called from several threads at once.
- `schema()` always returns the same value.
- Destructors and release callbacks can run on any thread and do not throw.

Do not start or read a query on the same runtime inside `open` or `Next()`.
`Collect()` and `ResultStream::Next()` fail with an error there. Do not wait in
destructors or release callbacks, and do not let `RequestCancel()` take a lock
that a waiting `Next()` holds, or the query hangs. The same goes for a lock that you
hold on a thread of your own while you call `Cancel()` or `Close()`, or destroy a stream,
a session or a runtime: all of these can call `RequestCancel()` and destroy sources before
they return. Starting a query and releasing a batch never do. Code that Quixote calls,
such as `Next()` or a release callback, may call `Session::Cancel()` too. Quixote then
calls `RequestCancel()` on another thread, or after your code has returned, so do not wait
for it there.

### Wait without holding a thread (experimental)

If many queries wait on external readiness at once, `Session::FromSource(std::shared_ptr<PollBatchSource>)`
lets a single-use source park without occupying a waiting thread. `PollNext(SourceWake)`
runs on an engine worker thread without holding any engine lock and must not block: return
a `Batch`, `BatchEnd{}`, or keep `wake` and return `BatchPending{}` until `wake.Wake()` is
called from any thread.

```cpp
--8<-- "examples/cpp/poll_source.cc"
```

The program prints `total=42`.

- **Wake tokens.** After `Wake()`, the token is empty (`!wake`) and another `Wake()` does
  nothing. Dropping `wake` without calling `Wake()` is allowed after returning a `Batch` or
  `BatchEnd{}`, or after `RequestCancel()`; dropping a live token after `BatchPending{}`
  fails the query on an engine worker thread, never on the caller's thread.
- **Single use.** Like `BatchSource`, each `PollBatchSource` can be executed once; a second
  execution fails with `ErrorCode::Invalid`.
- **Memory while waiting.** While parked on `BatchPending{}`, the query keeps its memory
  reservation. By default a query reserves a quarter of the runtime's memory, so four or
  five idle waiting queries block every other query (even `SELECT 1`). Set
  `ExecutionOptions::memory_limit` low (or use a small session limit) when many poll
  queries may wait at the same time.

## Look up tables on demand

If your application has many tables, you do not have to register each of them.
Register a catalog name and a function. When SQL reads `name.schema.table`,
Quixote calls the function with a `TableName`, which is the schema and the table,
and reads the query that it returns.

```cpp
--8<-- "examples/cpp/catalog.cc"
```

The program prints `lookup: eu.orders` and `total=55`.

- **What to return.** Return a query of `context.session()`, such as one from
  `FromSource(schema, open)`. Return nothing if there is no such table: the statement
  then fails with "unknown table or view". An exception from your function reaches the
  caller unchanged.
- **When it runs.** The function runs while a statement is planned, once for each
  table that the statement names, and when you call `GetTableSchema` for a view that
  reads the catalog. Only names with three parts reach it, so tables, views and CTEs of
  the session keep their meaning. Listing tables does not call it and does not show its
  tables.
- **Names.** Quixote treats names that differ only in ASCII case as one name. Your
  function gets one of the spellings in the statement, so compare without regard to
  case. The name `quixote` is taken by the session's own tables.
- **Threads.** The function runs on the thread that called `Sql` or `Execute`, and
  several threads can call it at once. It may wait and may use the session. If it plans
  SQL that needs the same table again, that statement fails with "cyclic catalog
  lookup".
- **Views.** A temporary view looks its tables up again each time it is read. A
  persistent view cannot use the catalog.
- **Writes.** Such a catalog is read-only, but a class of your own can
  [let `INSERT` write to it](#let-insert-write-to-your-catalog),
  [change its rows](#let-update-and-delete-change-your-tables) and
  [create and drop tables](#let-create-table-and-drop-table-change-your-catalog).
  `CREATE TABLE ... AS SELECT` and `INSERT` can copy from a catalog into tables of the session.
- **Lifetime.** `UnregisterCatalog(name)` and a new registration of the name make the
  session drop the function. Queries that are already planned keep working.
  `Session::Close()` drops it too. It also cancels the statements and queries of the
  session and waits for the queries, and no other can start. None of these calls waits
  for the function: a statement on another thread can still call it and holds it until
  the statement ends. So let the function own what it uses, for example through a
  `std::shared_ptr`. The session is the exception. Take it from the context, because the
  two would keep each other alive.

Instead of a function you can register a `std::shared_ptr` to your own class that
derives from `Catalog` and overrides `ResolveTable`. It gets the same arguments.

### One moment for all tables of a statement

This feature is experimental and can still change.

If somebody commits while a statement is planned, two of its tables could be from different
moments. To prevent that, override `BeginStatement` in your class. Quixote calls it before the
first table of your catalog that a statement names. All tables of the statement then come from
the object that it returns, and none from `ResolveTable` of your class. The same object can give
a table as it was before:

```cpp
--8<-- "examples/cpp/catalog_versions.cc"
```

The program prints `now=140` and `change=20`.

- **What shares the object.** All tables of one statement, also those in SQL that you run with
  `context.session()` on the thread of a lookup to answer it, such as a view. That SQL also has
  the same `now()`, and it keeps your catalog even if you register another one by its name
  meanwhile. A table that both name is looked up once if you return it. If a lookup fails and
  such a view goes on without it, Quixote can ask again. Otherwise each statement has its own
  object, also in a script and on other threads.
- **Calls inside calls.** While you plan such a view, Quixote asks the same object for its
  tables. So do not hold a lock that your lookup takes.
- **How long it lives.** Until the statement is planned, or fails, and before it runs.
  So the queries that you return must keep what they need, for example a pin of the snapshot.
  A plan can run several times or never. Only a statement that writes to the catalog keeps the
  object until its end.
- **SQL that you run.** Return the query of a view without running it, if you can. If you call
  `Collect()` in a lookup, rows are read while your object still lives, and the statement can
  read the same tables again. So they need a source that can be opened several times, as in
  `FromSource(schema, open)`.
- **`AT (VERSION => ...)`** takes a whole number, or a text such as the name of a tag.
  **`AT (TIMESTAMP => ...)`** takes a timestamp or a date. You always get microseconds, and a
  time with finer digits is an error. Both can be any constant expression. They can stand
  before the alias or, as in DuckDB, after it.
- **No such version.** Throw an exception that says why. Quixote never reads the current table
  instead. If your class does not override `ResolveTableAt`, `AT` is an error, and so it is
  for a table that is not in your catalog.

### Let `INSERT` write to your catalog

This feature is experimental and can still change.

Override `ResolveWriteTarget` and `Commit` in the class that `BeginStatement` returns.
`ResolveWriteTarget` gives the columns of the table and a function that opens a `TableWriter`.
The writer takes the rows and keeps them where nobody sees them. `Commit` makes them visible.

```cpp
--8<-- "examples/cpp/catalog_insert.cc"
```

The program prints `copied=2` and `refused, orders=4`.

- **The order of the calls.** `BeginStatement`, `ResolveWriteTarget`, `open`, one `Insert` for
  each batch, `Finish`, `Commit`. They come one after another on the thread that called
  `Execute`, and each may wait. Without rows, only `Insert` is left out. The number of rows that
  `Execute` returns is what `Insert` got.
- **Failures.** If the query, a call or a cancel ends the statement before `Commit`, Quixote
  calls `Abandon`, unless there is no writer or it called `Finish` before, and then
  `Rollback`. The caller of `Execute` gets the error that came first. An exception from
  one of these calls arrives unchanged. An `EngineError` from your source or function in the query
  can get the name of the table in front of its text.
- **The commit.** What `Commit` does is the result, also if somebody cancels meanwhile. If it
  throws, Quixote calls nothing more, and the caller gets your exception. The rows may be there
  even so, for example if the answer of a server was lost. So say in your exception whether it
  is safe to run the statement again.
- **Tables that take no rows.** Return nothing from `ResolveWriteTarget` if there is no such
  table. If there is one that takes no rows, throw an exception that says so. In both cases
  there is nothing to roll back, and Quixote calls neither `Rollback` nor `Commit`.
- **Only planned.** Finding the types of parameters or a mistake in the query also calls
  `ResolveWriteTarget`. So open files in `open` or later. `Rollback` follows each target that is
  not committed.
- **Columns.** The rows have the columns that the statement names, in the order of the table,
  whatever their order in the statement. `WriteRequest::columns` says which ones. Quixote
  casts them to the types in `schema` and refuses a null in a column that is not nullable. To
  leave out such a column is an error, unless you list it in `columns_with_default` and fill
  it yourself. Fields inside of lists, maps and structs should be nullable in `schema`: a
  required one only takes rows from a column that has it too.
- **Staging.** When `Finish` returns, all rows have to be staged, also those that your writer
  has collected. An error in `Finish` still rolls back, and one in `Commit` does not.
- **Memory.** The input can be larger than memory, because the query waits while you are in
  `Insert`. If you keep batches, their memory counts as held by you. This does not stop the
  statement, so limit it yourself. But another query, such as one that you run in `Commit`,
  fails at its start if the runtime has too little room beside them.
- **Slow writers.** While you are in `Insert`, the query mostly keeps the memory that it has
  reserved, and other queries of the runtime may have to wait for it. In `Finish` and `Commit`
  it has given it back. So a long upload is better placed there than in `Insert`.
- **Small batches.** Batches come as the query makes them, and one can have a single row. If
  each of your calls to a server or each file has a cost, collect rows first.
- **What `Insert` must not do.** The query is still running and keeps its memory. So no other
  query can run on the same runtime in there: `Collect()`, `ResultStream::Next()` and an `Execute`
  that reads rows fail with an error. Do not wait for another thread that calls them, or for something that a source of the
  query holds, such as the last connection of a pool. In `open`, `Finish` and `Commit` you can
  run queries. A statement in there has a `BeginStatement` of its own, so do not hold a lock that it
  needs.
- **Reading the same table.** `INSERT INTO t SELECT * FROM t` reads while it writes. Answer
  `ResolveTable` with the table as it was at `BeginStatement`, without the new rows.
- **Cancelling.** `WriteRequest::cancel` also says that the query has failed. An `Insert` that
  waits should then return or throw.
- **What is missing.** `RETURNING` and `MERGE` do not work with your tables yet.

### Let `UPDATE` and `DELETE` change your tables

This feature is experimental and can still change.

Quixote finds the rows that a statement changes, but only you know where they are stored. So
your catalog gives the rows with more columns behind those of the table, which say which row it
is: a key, or a file and the place in it. For each row that changes, your writer gets these
columns back.

```cpp
--8<-- "examples/cpp/catalog_change.cc"
```

The program prints `changed=10 deleted=11` and `left=9`. It keeps a table as a list of Parquet
files that never change, as table formats do. A deleted row is hidden from then on, and a changed
one is also written into a new file.

- **What to return.** `ResolveWriteTarget` gets the kind of the statement. Refuse one that you do
  not know, because others can come. For `UPDATE` and `DELETE`, put a query of the session into
  `WriteTarget::rows`: the columns of `schema`, in the same order, and at least one more. If you leave
  it out, the statement fails with "its catalog does not support this". So a catalog that only takes
  `INSERT` needs no change.
- **What the writer gets.** `Update` gets the columns that say which row it is and then the new
  values of `WriteRequest::columns`, which are those that the statement sets. If you have to write the
  whole row, set `whole_rows`: then all columns of the table come instead, with the old values where
  nothing is set. `Delete` gets only the columns that say which row it is.
- **Columns that nobody may change.** `WriteRequest::columns` always has only those that `SET` names.
  If a key or the column of a partition is among them and you cannot take that, throw in `open`.
- **Each row comes once,** in batches of any size and in any order. Rows that are the same in all
  columns of the table are still different rows.
- **Which rows you give.** Those that `ResolveTable` would give, as they were at `BeginStatement`. What
  the writer has staged must not be among them, because the query still runs while it writes.
- **Hidden names.** No statement can name the additional columns.
- **Somebody else is faster.** If another program has changed the table since `BeginStatement`,
  throw in `Commit`, as the example does. The caller can run the statement again.
- **The rest** is as for `INSERT`: the order of the calls, failures, memory and what a writer must
  not do. The number of rows that `Execute` returns is what `Update` or `Delete` got.

### Let `CREATE TABLE` and `DROP TABLE` change your catalog

This feature is experimental and can still change.

Override `CreateTable` and `DropTable` in the same class. Like the writer, they only stage, and
`Commit` makes the change visible.

```cpp
--8<-- "examples/cpp/catalog_create.cc"
```

The program prints `large=2` and `orders are gone`.

- **There already, or not there.** Return false, and stage nothing. Quixote then reports the
  error, or does nothing if the statement says `IF NOT EXISTS` or `IF EXISTS`. If something
  else has the name, such as a view, throw an exception.
- **`CREATE TABLE AS`** creates and fills the table in one transaction, so a failure before
  `Commit` leaves nothing. Quixote calls `CreateTable` with the columns of the query, which can all hold
  nulls, and then `ResolveWriteTarget` for the new table, which has to find what is staged. Its
  `schema` may differ: the rows are cast to your types, and the columns go by name.
- **Reading and writing in one statement.** `ResolveTable` answers with the tables as they were
  at `BeginStatement`, and `ResolveWriteTarget` with what is staged. So `CREATE OR REPLACE TABLE
  t AS SELECT ... FROM t` reads the old table.
- **If somebody else is faster.** Another program can create or drop the table between your
  answer and `Commit`. Then throw in `Commit`. The caller gets this error also with `IF NOT
  EXISTS` or `IF EXISTS`, and can run the statement again.
- **When they are called.** Only when the statement runs. `CREATE TABLE IF NOT EXISTS ... AS`
  plans its query before it asks you, so an unknown column in the query is an error even if the
  table exists.
- **Names.** A name that begins with that of your catalog never means a table of the session. `CREATE
  TEMP TABLE` cannot use your catalog, and views, schemas and `ALTER TABLE` cannot either.

### Keep a transaction open over several statements

Quixote has no `BEGIN` and `COMMIT` in SQL. If several statements belong together, such as new
orders and the number of the import that brought them, keep the transaction in your catalog.
The object that `BeginStatement` returns for each statement then works on top of it: its `Commit` only
stages the rows, and `ResolveTable` answers with what is staged.

```cpp
--8<-- "examples/cpp/catalog_transaction.cc"
```

The program prints the number of orders and the last import, as each session sees them:

```text
open: mine=2/42 other=0/0
rolled back: mine=0/0 other=0/0
committed: mine=2/42 other=2/42
```

- **One catalog object for each session.** So the statements of one session see its open
  transaction, and those of another do not.
- **One statement after another.** While a transaction is open, do not run two statements of
  its session at the same time. Quixote does not put them in an order.
- **A statement that fails** has staged nothing. Your application decides whether to go on or
  to roll back all of it.
- **The end.** Quixote does not know about your transaction. If your application ends or
  closes the session, roll back what is still open.

### Let SQL and ADBC list your schemas, tables and columns

This feature is experimental and can still change.

By default, Quixote never asks a registered `Catalog` to list its objects: unscoped
`SHOW TABLES`, `Session::ListTables()`, `information_schema` and ADBC `GetObjects` stay local
so name-only and offline catalogs are never contacted unexpectedly.

To let users discover your catalog, override `Catalog::SupportsListing()` to return `true`
and override `ListSchemas`, `ListTables` and `ListColumns` on your `Catalog` (or on the
`CatalogTransaction` returned by `BeginStatement()` so every lookup and listing in one
statement sees the same snapshot):

- **Where it runs.** `information_schema.schemata`, `information_schema.tables`,
  `information_schema.views`, `information_schema.columns`, catalog-scoped
  `SHOW TABLES FROM <catalog>[.<schema>]` (or `IN`), and ADBC `GetObjects` all call the same
  methods. Unscoped `SHOW TABLES` and `Session::ListTables()` remain local.
- **Filters and batches.** Direct `WHERE` conditions (`column = constant` or
  `table_catalog IN (constants)` in the top-level `AND`, on a column belonging to one
  non-nullable listing table outside `USING`/`NATURAL` joins) route only to those catalogs
  and pass exact schema and table filters in `CatalogListFilter`. With any other condition
  all opted-in catalogs are listed, and one that fails makes the query fail. Pass results to
  `emit` in batches and stop when `emit` returns `false`, which lets simple `LIMIT` queries
  end early.
- **Metadata only.** Listing schemas and table names should not open data files or resolve row
  sources. Honor `context.cancel()` while waiting.

### Cancel a lookup that waits

`Session::Cancel()` cancels all statements and queries of the session, and so does
`Session::Close()`. `Runtime::Close()` does it for all sessions. A statement that is still being planned fails with
`ErrorCode::Cancelled`, whether it waits for a lookup or not. What you start after
`Cancel()` is not affected. After `Close()` you cannot start any.

To cancel one execution without stopping the rest of the session, create a
`CancelSource` and pass `source.token()` in `ExecutionOptions::cancel` (experimental).
`source.Cancel()` may be called from any thread, including from a callback of a query,
and returns without waiting for the cancelled query to end. Copies share state, and
destroying a `CancelSource` does not cancel its token.

Quixote cannot interrupt your function. The statement ends when the function returns,
and its answer or exception no longer counts. So let a function that waits for a server
react to `context.cancel()`:

```cpp
--8<-- "examples/cpp/catalog_cancel.cc"
```

The program prints `cancelled`.

- **The callback.** `OnCancel` calls it once, usually on the thread that calls
  `Cancel()`. If the statement was cancelled before, it runs at once on your own
  thread. Several callbacks run in no particular order.
- **What it must not do.** It must not wait, use the session, or take a lock that you
  hold while you call the session. Above all, it must not wait until the call that it is
  to end has returned, such as a lookup or `Next()`. That call waits for the callback in
  turn, when it destroys the object that `OnCancel` returned. Quixote drops an exception
  from it.
- **How long it stays.** Keep the object that `OnCancel` returns. Its destructor takes
  the callback back, and waits if the callback runs at that moment. After that you can
  free what the callback uses. Do not destroy it under a lock that the callback takes.
- **Statements inside a lookup.** `Sql` and `Execute` that your function calls to find
  its answer are cancelled together with the statement that asked, on any session. This
  holds for calls on the thread on which Quixote called your function. A query of another
  session that you run yourself, with `Collect()` for example, is not cancelled.
- **Timeouts.** Set your own as well. Nobody may be there to cancel.
- **`Close()`** cancels a lookup but does not wait for it. Before you destroy the
  session, wait for the threads that still use it.

For a library that takes a `std::stop_token`, keep a `std::stop_source` and declare it
before the callback:

```cpp
std::stop_source source;
const auto follow = context.cancel().OnCancel([&] { source.request_stop(); });
```

## Call your own table function

This feature is experimental and can still change.

`Session::RegisterTableFunction` lets SQL call a function of your application in
`FROM`. You give its name, the names and types of its parameters, and a `bind`
function that returns the rows of a call as a query.

```cpp
--8<-- "examples/cpp/table_function.cc"
```

The program prints `total=47055`, `pairs=3`, and an error, because there is no
series with the name `roots`:

- The name of the series is a text. It decides which columns the call has.
- A call can leave out `start`, because it is registered as optional. SQL gives it by
  name, `start => 95`.
- An `EngineError` with `ErrorCode::Invalid` tells the user what is wrong with an
  argument. The example checks the name and the size of `stop`.
- `context.cancel()` ends the wait for a server if the statement is cancelled.

The details:

- **What to return.** A query of `context.session()`, such as one from
  `FromSource(schema, open)`. The columns can depend on the arguments. From there the
  call is a table like any other: you can filter it, join it and use it in a subquery
  or in `INSERT`. `AS t` names the table and `AS t(a, b)` also its columns.
- **When it runs.** `bind` runs while a statement is planned, and again when you plan the
  same text again. `EXPLAIN` and `LIMIT 0` run `bind` too, but do not open the source. A
  planned query that you run twice calls `open` twice and `bind` no more. If `bind`
  returned a query over a single `BatchSource`, it can run only once.
- **The rows.** All that [Read your own data source](#read-your-own-data-source) says about
  `open` and the source holds here too.
- **Equal calls.** Calls with equal arguments in one statement are one call: `bind`
  runs once, and all of them read the same rows. The values must be exactly the same,
  however SQL writes them: `2` and `1 + 1` are, and it does not matter whether a value has
  a name. As with a catalog table that a query
  reads twice, Quixote can then keep all rows of the call in memory, and they count toward
  the memory limit.
- **Arguments by name.** The first arguments can go by position. The others are written as
  `name => value` or `name := value`, in any order, also for parameters that are not
  optional. `f(size = 3)` is an error, because `=` compares.
- **Optional parameters.** Set `optional` for a parameter that a call can leave out. Such
  parameters come after all others. An argument that was left out is NULL in `call`, so a
  function that treats both alike needs only `is_null()`. `call.given("start")` tells them
  apart: it is false for an argument that was left out, and true for a NULL that somebody
  wrote. If you hand the arguments on to a service, ask `given` and do not skip every NULL.
- **Arguments.** `call["stop"]` gives a `Value` of the type that you registered, and so
  does `call.arguments()[1]`, since `stop` is the second parameter. Read whole numbers
  with `as_int64()` or `as_uint64()`, a `REAL` or `DOUBLE` with `as_double()`, a `DECIMAL`
  with `as_decimal()`, text and binary with `as_string()`, and a `BOOLEAN` with
  `as_bool()`. These fail for NULL, so ask `is_null()` first. `as_int64()` also reads
  dates, times, timestamps and intervals, in the unit of the type: a `Date32` counts days and a
  `Date64` milliseconds. `ToString()` works for every type. A copy of `call` can outlive
  the statement.
- **What SQL can pass.** Constants and expressions of them, such as `10 * 10` or
  `current_date - 7`. Computing one argument can take up to 16 MiB of memory.
- **Numbers of another type.** A value of a type for whole numbers becomes any type for
  numbers that holds it exactly. So `100` fits an `INTEGER` parameter, `3000000000` does
  not, and `9007199254740993` does not fit a `DOUBLE`. A `DECIMAL`, `REAL` or `DOUBLE`
  becomes the nearest `REAL` or `DOUBLE`, as in a `CAST`. So `0.1` works, and a `DOUBLE`
  for a `REAL` parameter loses digits without an error. A number with a decimal point,
  such as `16777217.0`, is a `DECIMAL`. For a `DECIMAL` parameter it is an error if a
  digit would be lost, and a `REAL` or `DOUBLE` always needs a `CAST`.
- **Other types.** These need no `CAST`: a `DATE` for a `TIMESTAMP`, unless the type of the
  date is `DATE64` and the timestamp counts whole seconds; a timestamp without a
  time zone, as UTC, for one with a zone; timestamps and times for a finer unit; and text
  or binary for its large type and back. A quoted date, time, timestamp, `DECIMAL`,
  `BOOLEAN` or `BLOB` works too, if nothing of it is lost. `'2024-02-29 12:34:56'` for a
  `DATE` is an error. Everything else needs a `CAST`.
- **What it cannot pass yet.** Columns of another table and subqueries. A parameter cannot
  be a list, a struct or a map. A persistent view cannot call the
  function, but a temporary view can.
- **Threads.** `bind` runs on the thread that called `Sql` or `Execute`, and several
  threads can call it at once. It may wait and may use the session. If it plans SQL that
  makes the same call again, that statement fails with "cyclic call of table function".
- **Cancelling.** This works as for the lookup of a table: `context.cancel()` tells `bind`
  to give up. See [Cancel a lookup that waits](#cancel-a-lookup-that-waits). Do not use this
  token in `open` or in the source: it can end with the planning. A query that is cancelled
  while it runs calls `RequestCancel()` of its source, as for any table.
- **Errors.** An exception from `bind` reaches the caller unchanged, unless the statement
  was cancelled. Then the statement says that.
- **Names.** The rules are those of [scalar functions](#call-your-own-function): use a
  prefix, such as `acme_`. One name can stand for a scalar and a table function.
- **Lifetime.** `UnregisterTableFunction(name)`, a new registration of the name and
  `Session::Close()` make the session drop the function. Queries that are already planned
  keep working, except after `Close()`. None of these waits for a `bind` that runs on
  another thread. Do not keep the session in `bind`: `context.session()` gives it to you,
  and one function can then serve several sessions. `context` ends when `bind` returns.

## Call your own function

This feature is experimental and can still change.

`Session::RegisterFunction` lets SQL call a function that your application computes,
for example by asking a remote service. You give its name and a `ScalarFunction`: the
types of its arguments and of its result, and `open`, which makes a `FunctionEvaluator`.
Quixote passes the arguments to that in batches.

```cpp
--8<-- "examples/cpp/scalar_function.cc"
```

The program prints `most=2`.

- **Where you can call it.** In a `SELECT` list, also inside an expression, an
  aggregate or another call. `GROUP BY` and `ORDER BY` can use the item's alias or
  repeat the whole item. `UPDATE t SET score = acme_score(body)` works too. For a
  filter, use a subquery:
  `SELECT * FROM (SELECT id, acme_score(body) AS s FROM reviews) WHERE s > 0.5`.
- **Where you cannot.** Other clauses, a correlated subquery and a stored view report an
  error. So does a place that does not need the call for every row, such as
  `CASE WHEN rare THEN acme_score(body) END` or an aggregate with `FILTER`: Quixote
  makes all calls before it looks at the condition. A call with constant arguments
  alone is an error in a `SELECT` that groups.
- **Which rows it gets.** The rows that pass `FROM` and `WHERE` of the same `SELECT`.
  A call that takes an aggregate, such as `acme_score(max(body))`, gets one row for each
  group that passes `HAVING`.
  `LIMIT 10` alone sends 10 rows, but `ORDER BY ... LIMIT 10` sends all of them. Put
  the `LIMIT` into a subquery and call the function outside it to send fewer.
  A `WITH` query that is read twice makes all its calls before it gives its first row,
  so a `LIMIT` outside it does not end them early.
- **What it must promise.** The result depends only on the arguments. Quixote may
  repeat a call, leave it out when nobody reads the result, or make it for a row that
  the query drops later. A view that a query reads twice calls the function twice.
- **Batches.** Each has 1 to 32,768 rows, and a filter can leave few. Nulls are passed
  on. The arguments have the types that you registered. SQL converts a value for you
  where that is safe, such as a smaller number or a quoted date. Otherwise the
  statement needs a `CAST`. Return one column with a row for each row you got.
- **Pointers into the arguments.** They are valid until you release the array that
  `ExportArray` gave you. Release it before `Evaluate` returns, and copy what you need
  later, for example for a request that is still being sent. Quixote uses the memory
  again at once: a pointer that you read after the release can show the data of another
  query.
- **Threads.** Each run of a query makes its own evaluators. An evaluator gets one call of
  `Evaluate` at a time, not always on the same thread. `RequestCancel()` can come on another
  thread while `Evaluate` runs, so guard what the two share. Runs can overlap.
- **Waiting.** As with a data source above, `open` and `Evaluate` may wait for a server as
  long as they like, and nothing else waits for them. They must not wait for something that
  another evaluator or source keeps between its calls. Borrow a connection for each call.
- **Limits.** Each call in the SQL of a running query is made for one batch at a time.
  Different calls and queries run at the same time, however many there are. If a server
  allows only a certain number of requests, count them in your code. A function that
  computes instead of waiting takes a core beside the CPU threads of the runtime.
- **Cancelling.** Quixote calls `RequestCancel()` when the query is cancelled or needs
  no more rows. The call comes at most once, on any thread, and can come just before
  `Evaluate` starts, so remember it. Make `Evaluate` return soon, with any batch or by
  throwing an `EngineError` of `ErrorCode::Cancelled`. Any other exception fails the
  query. The query ends only after `Evaluate` returns. Set your own timeouts. For the
  time before there is an evaluator, `open` gets a `CancelToken` in
  `CallRequest::cancel`. It works as for a [data source](#read-your-own-data-source).
- **Errors.** An exception ends the query and reaches the caller unchanged. Return null
  for a row that has no answer.
- **Memory.** Quixote borrows your result, as with a data source.
- **Names.** Give your functions a prefix, such as `acme_`. The name of a built-in
  function is an error, and a later release can add one with a plain name. Functions
  belong to the session. `UnregisterFunction(name)` removes one, and queries that are
  already planned keep it.

### Register your own aggregate

This feature is experimental and can still change.

`Session::RegisterAggregate` lets SQL call an aggregate function that your application
defines, for values that SQL cannot combine, such as sketches of distinct users. You name
a type for what the function keeps for one group, its state, and give four functions that
make a state, add rows, merge two states and return results. Quixote finds the groups,
stores the states and calls you with whole batches.

```cpp
--8<-- "examples/cpp/merge_sets.cc"
```

The program prints `home: visits=12, users=4` and `shop: visits=2, users=1`.

- **Where you can call it.** Wherever SQL allows an aggregate, also beside built-in ones,
  with `FILTER`, in `HAVING` and `ORDER BY`, with `ROLLUP`, and without `GROUP BY`.
- **Where you cannot.** `DISTINCT` or `ORDER BY` inside the call, `OVER`, a stored view, a
  subquery without `GROUP BY` that reads columns of the outer query, and a `SELECT` that also
  has `count`, `sum` or `avg` with `DISTINCT` report an error. You can call one of your
  scalar functions on the result in the same `SELECT`, as in `acme_estimate(acme_sketch(users))`.
- **Order.** Threads group their rows independently of each other and merge their states at
  the end. Rows and merges come in an order that changes from run to run, so the result
  should not depend on it.
- **States.** A state never moves in memory. No two threads use it at the same time, but the
  thread can change. Calls with other states can run meanwhile, so guard what your functions
  share. After `merge`, the states in `from` are destroyed, so you can move their contents.
- **Waiting.** The functions run on the threads that do the query's work. They must not wait
  for a server, a lock that is held for long, or another query.
- **Pointers into the arguments.** As in a scalar function, release what `ExportArray` gave you
  before `update` returns, and copy what the state needs.
- **Nulls and empty groups.** Null arguments are passed on. A group whose rows a `FILTER`
  drops has a state that has seen no row. So has a query without `GROUP BY` that reads no
  rows.
- **Constant arguments.** The precision in `acme_sketch(12, users)` arrives as a column with
  the same value in each row.
- **Memory.** What you allocate from `AggregateRequest::memory` counts against the query's
  limit, and memory from elsewhere does not. Keep the pointer only in the state, because it
  is valid as long as the state. Each thread has states of its own for the
  groups it sees, so with many groups there can be several states for each. A query that
  exceeds its limit ends with an error, because states cannot go to temporary files.
  `list(x)` in a subquery and a scalar function that takes the list can use them.
- **Results.** Return one column with a row for each state. Its buffers must be your own: they
  must not lie in a state or in memory from `AggregateRequest::memory`, although Quixote
  copies the result. `finish` can be called again for the same states, for example if there
  was no memory for that copy, so do not change them.
- **Errors and cancelling.** An exception in any function ends the query and reaches the
  caller unchanged. Quixote looks for a cancel between two calls, but `create` can run up to
  256 times before that.
- **Names.** The rules are those of `RegisterFunction`. One name cannot stand for a scalar
  function and an aggregate.

## Inspect available functions

`Session::ListFunctions()` (experimental) returns the signatures of all built-in SQL
functions and any host scalar, aggregate, or table functions registered on that session,
one `FunctionInfo` per overload, without invoking host callbacks. Attach optional
`FunctionMetadata` (`description` and `examples`) to `ScalarFunction`, `Aggregate<State>`,
or `TableFunction` before registering it. SQL queries can inspect the same catalog through
`SELECT * FROM quixote_functions()`.
