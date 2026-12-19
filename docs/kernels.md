---
type: Reference
title: "Expression kernels"
description: "Describe batch expression evaluation and supported kernel operations."
generated: { by: unknown/unknown, at: "2026-11-11T15:12:29Z", x-time-estimated: true }
---

# Expression kernels

The private evaluator handles bound int64, Boolean, Date32 and decimal expressions in
batches. It binds raw buffer views and selects operations outside row loops.
Integer reads use `memcpy`, including foreign unaligned buffers; Boolean input
and output use Arrow bitmaps with their array offsets. Addition, multiplication
and sum use unsigned arithmetic to preserve the engine's modular int64 overflow
behavior. Decimal precision/scale travel with each bound expression; arithmetic
checks the result's precision and throws after the batch on overflow. Input views
read private four/eight-byte scan decimals or canonical Arrow sixteen-byte values.

The last operation feeds the consuming loop directly. A comparison can produce
selection indices, arithmetic can write projected values or feed a sum, and
count consumes validity. This applies to general bound expressions, including
aliases and composed filters. It adds no JIT or instruction-set dependency.
Unfiltered column projection still shares immutable input storage.
The first int64 column/literal less-than or equality predicate has private SIMD
selection paths: AVX2/POPCNT for non-null x86 input and baseline NEON for required
or nullable AArch64 input. Nullable NEON intersects four-row comparison masks
with validity after a bounded scalar prefix; tails need no padding. Other
predicates use the portable evaluator. See the [current qualification](development-progress.md).
Kernel inputs are spans of immutable column descriptors. Table inputs retain an
owning batch during invocation; scheduled scans keep descriptors in their context.
This avoids creating public batch/schema objects between filtering and hydration.
An absent selection means all rows; an empty selection means none. Compacted
scan output uses dense kernels, while borrowed scan views retain row indices.

Nested subexpressions materialize into context-owned PMR vectors. Slots form a
stack: after computing a parent, its children's slots can be reused. Payload
addresses remain stable when slot descriptors move. Each root evaluation resets
the stack; capacities are retained across invocations until query cleanup.
All scratch is charged to the execution's working budget. Exhaustion fails the
query through the existing task boundary and releases its working storage.

Current vectors cover a full scheduling morsel, at most 32,768 rows. Intermediate
Boolean values use int64 lanes; nullable intermediates also use a validity
bitmap. Memory therefore depends on expression depth and concurrent contexts,
not total input length. Smaller vectors and reuse of repeated expressions are
future measurement questions. Integer nested operands are evaluated over the
morsel; the final operation visits selected rows. Decimal nested arithmetic
evaluates only valid selected rows so rejected/null input cannot trigger false
overflow. Scratch capacity still covers the morsel.
Nullable trees with checked decimal descendants first intersect their referenced
leaf validity in a budgeted bitmap. Nested evaluation uses that mask while the
root retains its ordinary null propagation. Primitive trees and flat decimal
operations avoid this extra scratch. The bitmap holds at most 32,768 validity
bits per context; its allocated capacity remains charged to the working budget.

Scratch views borrow the invocation's input or context and cannot escape it.
Computed output is copied into independently owned immutable buffers before
handoff. Input schemas, null propagation, ordered output, reductions and the
public query/interchange interfaces retain their existing contracts.

Numeric grouping uses context-owned flat hash tables mapping fixed numeric tuples
to dense group IDs. Keys, validity, hashes and accumulators live in PMR vectors;
there is no allocation per group. Null keys are canonicalized before hashing and
equality still checks validity. A batch first resolves IDs, then consumes each
aggregate expression. Single-key ingestion computes the key/hash directly in the
lookup loop; multiple keys use dense tuple scratch. Group state grows with cardinality and fails at the query
budget; it does not spill. Decimal sums allocate separate 256-bit partial state
only when needed, preserving cancellation before checking the final 38-digit
result. Existing integer payloads stay unchanged. Decimal grouping keys remain
unsupported; integer, Boolean and Date32 keys can group decimal aggregates.

After input settles, context zero merges into the largest local table, at most
32,768 source groups per invocation. Consumed local tables are released. Output
uses independently owned batches of at most 32,768 groups and the existing
one-batch queue. A full queue sleeps until the next pull; caller-held output does
not block it. Group order is unspecified. These are resource/lifetime contracts,
not a throughput claim; the grouping probe measures ingestion and merge separately.

Validate with the native query, interchange and parallel suites on each executor,
the Python query suite, and sanitizer builds. The [benchmark probe](../benchmarks/README.md)
checks every ordered output value against an independent scalar oracle outside
the timed region. Use separate unprofiled comparisons and diagnostic profiles;
preserve the exact binaries for both.
