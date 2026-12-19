---
type: Explanation
title: "Exact decimal execution"
description: "Design exact decimal execution for analytical queries over real data."
generated: { by: unknown/unknown, at: "2026-11-11T15:12:29Z", x-time-estimated: true }
---

# Exact decimal execution

The Q6 path uses real date and decimal columns from ordinary analytical files.
It does not normalize a dataset into int64 or delegate execution to DuckDB.
The pinned DuckDB lineitem schema uses DECIMAL(15,2) for quantity, extended
price, discount and tax. The reference hand fixture returns exactly 19.0000.

`Type` is a compact concrete value containing a kind, precision and scale.
`TypeId` identifies the kind; existing `Type::Int64`, `Boolean` and `Date32`
remain named values. `Type::Decimal128(p, s)` validates 1 <= p <= 38 and
0 <= s <= p. Precision/scale belong to the type so fields, bound expressions,
schema equality and Arrow interchange carry them together.

C++ `LitDecimal(string_view)` and Python `lit(decimal.Decimal)` construct exact
typed literals. Preserve trailing fractional zeros; no binary float conversion,
rounding or implicit int64/date/decimal casts. Nonfinite values and literals
outside the supported precision/scale range fail. Python decimal context does
not change native arithmetic. Arrow negative scales, decimal32/64/256 interchange
and decimal grouping keys remain unsupported in this Q6 increment.

Decimal add, subtract, multiply, equality/inequality, ordering, projection, count and scalar/grouped
sum compose with existing supported grouping keys and filters. Compare different
decimal scales exactly, without overflowing a rescale. Add and subtract use maximum input
scale and precision min(38, max(p1-s1, p2-s2) + scale + 1). Multiply uses summed
scale and precision min(38, p1+p2+1). Reject a result scale above 38; do not round.
Sum returns decimal128(38, input scale). Empty/all-null sums return null.
Mixed-scale addition/subtraction permits cancellation before a rescale would overflow; only
the exact result must fit its derived precision. This does not reassociate a
chain of arithmetic operators or relax each operator's precision check.

Evaluated arithmetic over valid selected rows is checked against the result's
precision. Failure raises Invalid at the batch boundary and fails the context;
kernels do not throw per row. Null and filtered-out values must not cause false
overflow, including in nested expressions. Int64 arithmetic remains modular.
Strict arithmetic/comparison operators propagate nulls: a null operand suppresses
checked failures from another branch on that row. Not also propagates nulls.
And/Or use three-valued logic and evaluate both operands; a decisive false/true
does not suppress a failure in the other operand. Null predicates evaluate their
argument and return a non-null boolean, propagating its checked failures.

Ruling for boolean composition: defer arithmetic failures as per-row error bits
until an expression root knows its null mask. Strict nodes discard errors when
another operand is definitely null. And/Or and null tests propagate errors
eagerly. An internal row with an error is treated as valid (poisoned), so the
arbitrary arithmetic payload cannot manufacture a null that hides that error.
A strict parent with a separate null operand can still mask the poisoned branch.
Roots raise once at the batch boundary before publishing values. Error bitmaps
are budgeted scratch for checked arithmetic; ordinary boolean/integer trees do
not allocate them. This replaces the assumption that root validity is always the
intersection of leaf validity, which is false for three-valued boolean operators.

Use signed 128-bit values for arithmetic. Decimal sums have independent 256-bit
state so intermediate partial sums may cancel before checking the final result.
Keep existing int64 group accumulators unchanged; allocate wide state only for
decimal sums. All scratch/state uses the query's existing budgeted resource.

Published batches and Arrow decimal128 interchange use 16-byte values. Foreign
buffers remain borrowable, including slices and unaligned input. Private scan
columns may retain 4/8-byte decimal values; canonical projection expands them
before publication. Private storage width is explicit and must not escape as
an incorrectly described Arrow buffer.

Parquet input supports DECIMAL on INT32, INT64 and fixed-length bytes up to 16,
with consistent legacy/logical annotations and validated precision, scale and
physical width. Preserve signed little-endian integer or big-endian fixed-byte
interpretation. Cover required/nullable, PLAIN/dictionary, V1/V2 and
uncompressed/ZSTD pages with the existing bounded I/O and lease contracts.
The writer chooses INT32 for precision 1–9, INT64 for 10–18, and fixed-length
16-byte DECIMAL for 19–38, retaining both logical/legacy annotations. Integer
physical storage uses the existing adaptive PLAIN/delta encoding. Narrowing
checks valid values against the declared precision at a batch boundary; null
payloads are ignored. Query output remains decimal128. Private scan-to-writer
batches may retain sealed 4/8-byte decimal storage through direct-column
projections and selected gathers for precision up to 18. Arithmetic and higher
precision projections retain canonical storage. These batches stay charged to
working memory; public C Data export and output transfer reject narrow storage.
Borrowed slices retain the entire input allocation, not just their logical bytes.
Variable-length byte-array decimals remain unsupported until required by an
actual workload. No additional runtime library or Arrow object model is needed.

Acceptance includes the hand fixture's date/discount boundaries, quantity 24,
nulls and empty input; checked overflow and partial-sum cancellation; typed C
interchange; real normal-schema Parquet; installed C++/Python Q6 examples; and
DuckDB parity on generated data. Qualify Linux and native M4, fatal sanitizers,
budgets, lifetimes, cancellation and downstream closure. This functional milestone
does not close the original Acero throughput, actual-memory or mixed-tail gates.
