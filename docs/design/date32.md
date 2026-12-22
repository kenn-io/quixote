---
type: Explanation
title: "Date32 query slice"
description: "Date32 storage, expressions, Arrow interchange, and Parquet contracts."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-22T09:54:24Z" }
---

# Date32 query slice

Date32 is the numeric workload increment toward Q6. It represents signed 32-bit
days since 1970-01-01, using Arrow's `tdD` interchange format and Parquet INT32
with DATE annotations. Store four bytes per value. Do not widen arrays to int64
or introduce Arrow C++ objects into the core.

## Public API and operations

Public C++ additions are `Type::Date32`, `Expr Lit(std::chrono::sys_days)`, and
`Expr::LessEqual(Expr)`. The literal checks the Date32 day range. Python `lit`
and expression operands accept `datetime.date`, while `datetime.datetime`
remains a different, unsupported type. Python adds `<=`, `>=`, and `>`,
reversing operands for the greater comparisons. Existing int64 and bool
semantics stay unchanged.

Dates support projection, same-type equality and order comparisons, grouping
keys, and counts. Nulls propagate, and filters retain valid true rows.
Gregorian year extraction returns Int64, while month and day return Int32. Day
addition checks the Date32 range after adding a signed Int32 or Int64 offset.
Subtracting the start date from the end date with `DateDiffDays` returns Int64.
Generic numeric operators and sum over dates fail at binding.

The full signed day range survives Arrow interchange even when a Python date
consumer cannot represent a value outside years 1 through 9999. Column and
interchange storage stay 32-bit. The existing generic grouping table uses 64-bit
key lanes, and this slice does not change that layout.

## Parquet reader and writer

The private file reader handles PLAIN and dictionary encodings, V1 and V2 pages,
and uncompressed and ZSTD DATE columns, both required and nullable. Untagged
INT32 and contradictory annotations remain unsupported. Rename the private
int64-only cursor to ColumnReader and specialize its value loops by 32-bit and
64-bit word width outside the row loops. Preserve bounded input windows, leases,
and selected hydration. The writer emits INT32 and DATE metadata and retains its
existing publication, budget, and cancellation contracts.

## Qualification and scope

Qualification covers native, fatal sanitizer, C, and installed Python paths on
Linux and M4. Cases include sliced and unaligned storage, negative days, both
date extremes, inclusive boundaries, null grouping keys, invalid arithmetic,
metadata annotations, and external-reader file round trips. An installed wheel
and a relocated C++ consumer execute date predicates. One caller and worker
retain a required-date stream larger than both its working budget and runtime
admission limit. See the qualification note.

This slice does not implement decimal arithmetic, wide-schema pruning, or Q6,
and makes no SIMD or throughput claim. Existing Acero, page, actual-memory,
writer, and concurrent-query performance targets remain open.
