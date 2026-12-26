---
type: Reference
title: "Allocation and ownership"
description: "Query budgets, buffer ownership, export handoff, and MemoryStats accounting rules."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T09:46:10Z" }
---

# Allocation and ownership

Each admitted execution owns a `QueryBudget`. Its reservation contributes to
`active_reserved_bytes` until the runtime drains and closes that execution.
Allocation owners retain a separate budget state and ledger, with no worker,
Session, or Runtime handle. Keeping output alive does not keep a reservation
alive. The runtime admission queue and notifications are described in
`runtime.md`.

Aligned data buffers and PMR allocations must fit the budget. Allocating growth
temporarily charges both the old and new storage until the old storage is freed.
Budget failure throws `EngineError(ResourceLimit)` before calling the upstream
allocator. A physical allocation failure propagates `std::bad_alloc` and rolls
back the provisional charge. Allocators run outside the ledger mutex.

## Buffer ownership and export

`MutableBuffer` is move-only. Consuming `Freeze()` relinquishes the writable
owner and creates immutable shared views. Previously obtained writable pointers
must no longer be used. Use `Buffer::Copy` when output still aliases mutable
scratch. `Buffer::Slice` retains the whole backing allocation, not just the
visible range.

At handoff, `Export()` atomically moves an allocation from working usage to held
usage once. Multiple slices, repeated exports, and concurrent exports cannot
count the allocation twice. The full retained capacity remains charged until the
last owner is released. No check against a runtime limit occurs here, because
already admitted queries must keep progressing while the caller retains earlier
output.

Batch column descriptors use a separate `BudgetResource` and PMR vector. Export
seals that resource and transfers its live storage along with the payloads. It
rejects further allocation and export during an in-flight allocation. The Batch
owns its resource longer than its vector. General PMR users must likewise keep
the resource alive until their containers are destroyed. Scratch and exported
descriptors must never share the same resource.

## Memory categories

`MemoryStats` reports five categories:

- `active_reserved_bytes`: capacity reserved for active executions.
- `working_live_bytes`: requested payload and PMR storage bytes still charged to
  those executions, including undelivered batches.
  Its peak is exact with one query, except at the limit: a claim that fails
  there can count for the peak of another thread in the same moment, but never
  for more than the grant. With several queries, the peak can be too high,
  because a claim counts for the others what they have announced, see below.
- `held_bytes`: full engine allocation bytes handed to consumers.
- `imported_logical_bytes`: declared imported buffer lengths, counted once per
  imported owner across its slices. Separate imports can describe overlapping
  external storage, so this metric makes no claim about physical capacity.
- `metadata_logical_bytes`: retained budget-state, allocator, and batch object
  sizes, plus copied schema descriptors and text lengths. This is logical
  bookkeeping size, not allocator capacity or RSS. The owner object of each
  buffer, about 100 bytes, is not in it: with many threads, a count for each
  buffer costs more time than the number is worth. Shared-pointer control
  blocks, allocator rounding, the ledger itself, and caller-owned input
  Table/Schema containers are outside these counters. A caller-created Table is
  immutable input metadata. The collecting sink uses a separate budgeted PMR
  descriptor vector and hands its resource to the Table, transferring that
  vector and its payloads to held usage together.

All threads of a query share one number for its memory, `BudgetState::remaining`,
because with many threads they wait for its cache line at every allocation. What
is in use follows from it. The other queries only see what a query announces.
When a claim returns, that is at least what the query uses and at most about
twice as much, so it changes rarely. Kept pages make room for the exact memory of
a thread's own query and for what the others have announced.

The runtime also reports logical scheduler metadata, with exclusions defined in
`runtime.md`. Held-storage release notifies a weak admission observer only after
unlocking the ledger. It does not retain the runtime through output owners.

## Accounting boundaries

The working budget covers execution data and containers. It is not a process
memory cap. The source plan, schema, and an external producer can allocate
outside it. Batch schemas are copied so mutating a caller's schema cannot alter
a batch.

Fields support only int64 and bit-packed boolean values and optional validity.
Internal construction checks buffer extents, offsets, and non-nullable fields,
but cannot validate arbitrary foreign pointers. See
[Arrow interchange](interchange.md) for the C Data lifetime and validation
contract. C adapter descriptors, cached stream-schema copies, and nanoarrow
validation and schema allocation overhead are currently outside the runtime
counters, while imported payload lengths are reported. They are also outside Q,
as are caller-owned plans and foreign producer state.

## Lifecycle qualification

The Python lifecycle qualification retains 8 MiB through list, PyArrow read_all,
and Polars with one caller and CPU worker, Q=2 MiB, and R=4 MiB. Collect on that
input fails at Q. Aliased columns and staggered slices keep one payload charge
until the last consumer releases it. H-blocked requests fail with Q/H/R
immediately, and a release on another thread permits caller-controlled retry. A
queued source rejected at output handoff remains unconsumed and can be retried.
