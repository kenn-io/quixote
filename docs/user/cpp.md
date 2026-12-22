---
type: Guide
title: "C++"
description: "Use the C++20 SDK to query Arrow data."
generated: { by: human:wesm, at: "2026-12-06T02:59:40Z" }
---

# C++

Use the installed SDK to query an Arrow array from a C++20 application.
Build the supplied example from the source root, replacing `/path/to/sdk`
with the SDK prefix:

```sh
cmake -S examples/cpp -B build/quickstart -G Ninja -DCMAKE_PREFIX_PATH=/path/to/sdk
cmake --build build/quickstart
./build/quickstart/quixote_quickstart
```

The program prints `total=36 rows=3`. Its CMake file links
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
  `Session::FromSource` or `ScanParquet`. Use `Filter` to keep rows, `Select`
  to compute columns, `GroupBy(keys, aggregates)` to reduce rows by key, and
  `query.Limit(rows, offset)` to page through a sorted query. For SQL and ADBC
  from C++, see [SQL](sql.md#c) (`<quixote/sql.h>`) and
  [ADBC](adbc.md#c-and-c) (`<quixote/adbc.h>`).
- **Literals and types.** Use `Lit(int64_t{10})` for Int64, `LitInt8(-128)` for
  Int8, `LitUInt64(UINT64_MAX)` for UInt64, `LitFloat32(1.5f)` for
  `Type::Float32`, `LitUtf8("west")` for text and `LitDecimal("0.05")` for an
  exact decimal. Pass a `std::string_view` to `LitBinary` for opaque bytes.
  Use `LitTimestamp({micros, true})` for UTC and `LitTimestamp({micros, false})`
  for a naive timestamp. Dates use `std::chrono::sys_days`. Check type
  descriptors with `Type::Date64()`, `Type::LargeUtf8()`, `Type::LargeBinary()`,
  `Type::Binary()`, `Type::TimestampUtc()` and `Type::TimestampUs()`.
- **Dates and text.** Use `Col("shipped").DateDiffDays(Col("ordered"))` for
  elapsed days, `Col("ordered").DateAddDays(Lit(int64_t{7}))` to shift a date,
  `Month()` and `Day()` for calendar parts, and `Col("time").DateTrunc("hour")`
  to bucket timestamps. For text, use `Trim()`, `LTrim()`, `RTrim()`, `Lower()`,
  `Upper()`, `Concat(other)`, `Replace(old, replacement)` and
  `SplitPart(delimiter, part)`. `Length()` counts code points and `ByteLength()`
  counts bytes. Use `Expr::RegexpLike`, `Expr::RegexpExtract` and
  `Expr::RegexpReplace` for regular expressions (pass `true` as the third
  argument to `RegexpReplace` to replace every match). See
  [Behavior and limits](semantics.md) for case and whitespace rules.
- **Math and aggregates.** Use `Coalesce({a, b})` for the first non-null value,
  `NullIf(a, b)` to turn matching values into null, `a.Modulo(b)` for
  remainders, and `Abs()`, `Floor()`, `Ceil()` and `Round(digits)` on numbers.
  In `Select` or `GroupBy`, use `StddevSamp()`, `StddevPop()`, `VarSamp()` and
  `VarPop()` to measure spread, and `AnyValue()` to keep one non-null value in
  its original type.
- **Set operations, joins and sorting.** Use `left.Intersect(right)` to keep
  common rows and `left.Except(right)` to keep rows found only on the left
  (pass `true` as the second argument to compare duplicate counts).
  `Query::Join` takes the right query, two key lists, a `JoinType`, an optional
  filter and a suffix for duplicate names; use `JoinType::Right` or
  `JoinType::Full` for right or full outer joins, and empty key lists for
  `JoinType::Cross`. Sort with `query.Sort({{"key"}, {"total", true}})` (here,
  ascending `key` then descending `total`). Call `Collect()` for a table or
  `Stream()` for a move-only cursor; both accept `ExecutionOptions` with
  `memory_limit` and `max_contexts`.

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
lifetime of the runtime.

## Exchange Arrow data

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
Call `Next()`, `WaitFor()` and `Close()` from your own threads, not inside a
callback.

## Window functions

Call `query.Window({"region"}, {{"sales", true}}, {Rank().Alias("place")})`
to rank sales within each region, highest first. Use an empty vector for
either set of keys. Each expression needs a unique output alias. Add
`Col("sales").Lag(1, Lit(int64_t{0})).Alias("previous")` to the same call
to read the preceding Int64 sale, with zero for the first sale in each region.
Pass a frame last to choose the rows that aggregates read:
`{WindowFrame::Unit::Rows, -2, 0}` takes the current row and the two before it,
and `{WindowFrame::Unit::Range, {-1, "month"}, 0}` the month up to a date key.
See [window functions](semantics.md#window-functions) for the rules.

## Disk spilling

Set `RuntimeOptions::spill_directory` to a writable directory to let sorts, hash joins, grouped aggregates and set operations write temporary files. Set `max_spill_bytes` to limit their combined live size across queries.

## Nested Arrow columns

`Type::Struct({{"id", Type::Int64}, {"items", Type::List(Type::Utf8)}})`
describes a record containing a list. Use `Type::LargeList` for 64-bit offsets.
Pass a `Field` to either list constructor to preserve the item name, nullability
and metadata. Use `StructField`, `ListLength`, `ListElement` and `ListContains`
on expressions. `StructPack({{"id", Col("id")}, {"items", Col("items")}})`
constructs a non-null struct in the given order.

Build a map with `Type::Map(key_type, item_type)`. The overload taking two
fields preserves their names, nullability and metadata. The key field must
be required. Pass `true` as the third argument for sorted keys. Use
`MapKeys()`, `MapValues()`, `MapGet(key)` or `ListLength()` on a map expression.
