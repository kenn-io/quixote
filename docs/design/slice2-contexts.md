---
type: Explanation
title: "Parallel resumable contexts"
description: "Design parallel resumable execution contexts for queries."
generated: { by: codex/gpt-6.1-terra, at: "2026-12-19T08:30:48Z" }
---

# Parallel resumable contexts

Implementation scope 2026-10-18. Continue the approved
execution design inline on the existing feature branch. The previous source and
qualification are frozen in research `results/quixote-tbb-20261018`.

## Contracts and interfaces

- A query owns one reservation, cancellation hook and first exception. Contexts
  own invocation state, readiness, pending wake and I/O state. A context never
  has two CPU invocations, and cannot resume while its I/O is pending/running.
  Completing one context does not finish its siblings. Query cleanup waits for
  every accepted CPU/I/O task and the cancellation hook.
- Change the private invocation signature to `(QueryState&, size_t context)`.
  `StartIO(context, body)` addresses that context; external `Wake()` wakes all
  eligible contexts. RuntimeAccess::Start accepts a context count, default one.
  This is an internal interface change, not a compatibility adapter.
- Admission allocates the bounded context array from Q before dispatch. Shared
  pipeline control and per-context scratch/partials use budgeted PMR allocations.
  Scratch initializes on first use and survives worker migration. Allocation
  failure cancels the requesting query; no task waits for memory or descendants.
  Ruling: Q is shared, not partitioned into arbitrary per-context sub-budgets.
  Control slots are acquired before dispatch; later scratch growth may fail Q.
  Claim a one-shot source only after shared pipeline control storage succeeds,
  so a capacity failure before the first pull still permits a smaller retry.
- Runtime CPU/I/O limits apply across all contexts and queries. Fill capacity by
  visiting each query once per pass, selecting a ready context in rotation.
  Returning a CPU quantum moves its query to the end of the query rotation.
- Add `ExecutionOptions.max_contexts` and Python `collect/stream(max_contexts=)`.
  A supplied value is positive; omission uses CPU capacity. For tables cap the
  count by the number of 32K-row morsels (at least one). An explicit count may
  exceed worker count: waiting contexts do not consume CPU slots. One context
  uses the same pipeline code and preserves the existing result semantics.
- A shared input cursor issues 32K-row morsels. Imported C/Python streams still
  call Next serially on the fixed I/O pool; completed reads wake contexts.
  CPU filtering/projection/reduction runs outside the cursor mutex. Scheduled
  Parquet decoding will use this runtime in the next task.
- Each context has reusable selection storage and scalar partials. Integer sums
  and counts merge once after all morsels finish, preserving modular overflow,
  null/empty sum, and count semantics. Aggregate morsels need no output order.
- Materialized results use a fixed ring of at most C outstanding morsels, in
  source order. Completed later morsels cannot consume unbounded output slots
  behind a slow earlier morsel. Empty filtered morsels also settle their slot.
  A single streaming sink slot remains and counts toward C; caller handoff moves output to H and
  wakes producers without waiting for the release of earlier results.

## Implementation sequence and checks

1. Add failing real-runtime tests for multiple contexts sharing Q, independent
   I/O readiness, one-worker progress, first failure and complete drain. Extend
   the existing plain/TBB test matrix to run them with both executors.
2. Move lifecycle state into context records; preserve existing admission and
   cancellation tests. Keep all foreign capture destruction outside runtime and
   ledger locks. Exercise short-query progress while long-query I/O is delayed.
3. Add the ordered output ring and test out-of-order completion and full-window
   backpressure directly. Replace the single pipeline cursor with shared input
   and context-owned working state. Test real ordered values, scalar partial
   merges, nulls, empty input, overflow and retained output through both APIs.
4. Add the explicit execution option in C++/Python. Run existing native, C,
   Python, Arrow adapter and installed-consumer gates; run native ASan/UBSan with
   both executors. Qualify installed plain/TBB wheels and host TBB coexistence.
5. Review inline; preserve source, failed attempts, commands and hashes. Update
   the development status. No commit, manual review or performance
   claim follows from correctness tests. Profile only after this contract is
   stable, using the unchanged Acero controls as performance targets.
