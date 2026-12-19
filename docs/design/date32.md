---
type: Explanation
title: "Date32 query slice"
description: "Design Date32 storage and execution for Arrow and Parquet queries."
generated: { by: unknown/unknown, at: "2026-11-11T15:12:29Z", x-time-estimated: true }
---

# Date32 query slice

Date32 is the next numeric workload increment toward Q6. It represents signed
32-bit days since 1970-01-01, using Arrow's `tdD` interchange format and Parquet
INT32 with DATE annotations. Store four bytes per value; do not widen arrays to
int64 or introduce Arrow C++ objects into the core.

Public C++ additions are `Type::Date32`, `Expr Lit(std::chrono::sys_days)` and
`Expr::LessEqual(Expr)`. The literal checks the Date32 day range. Python `lit`
and expression operands accept `datetime.date`; `datetime.datetime` remains a
different, unsupported type. Python adds `<=`, `>=` and `>`, reversing operands
for the greater comparisons. Existing int64/bool semantics remain unchanged.

Dates support projection, same-type equality/order comparisons, grouping keys
and counts. Nulls propagate and filters retain valid true rows.
Gregorian year extraction returns Int64, and month and day return Int32.
Day addition checks the Date32 range after adding a signed Int32 or Int64 offset.
Subtracting the start date from the end date with `DateDiffDays` returns Int64.
Generic numeric operators and sum over dates fail at binding.
The full signed day range survives Arrow interchange even when a Python date
consumer cannot represent a value outside years 1 through 9999.
Column and interchange storage stay 32-bit. The existing generic grouping table
uses 64-bit key lanes; this slice does not change that layout.

The private file reader handles PLAIN/dictionary, V1/V2 and uncompressed/ZSTD
DATE columns, both required and nullable. Untagged INT32 and contradictory
annotations remain unsupported. Rename the private int64-only cursor to
ColumnReader and specialize its value loops by 32/64-bit word width outside
the row loops. Preserve bounded input windows, leases and selected hydration.
The writer emits INT32 and DATE metadata and retains its existing publication,
budget and cancellation contracts.

Qualification covers native, fatal sanitizer, C and installed Python paths on
Linux and M4. Cases include sliced/unaligned storage, negative days, both date
extremes, inclusive boundaries, null grouping keys, invalid arithmetic, metadata
annotations and external-reader file round trips. An installed wheel and a
relocated C++ consumer execute date predicates. One caller/worker retains a
required-date stream larger than both its working budget and runtime admission
limit. See the qualification note.

This slice does not implement decimal arithmetic, wide-schema pruning or Q6.
It makes no SIMD or throughput claim. Existing Acero/page, actual-memory,
writer and concurrent-query performance targets remain open.
