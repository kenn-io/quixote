---
type: Reference
title: "Allocation and ownership"
description: "Query budgets, buffer ownership, export handoff, and MemoryStats accounting rules."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T09:46:10Z" }
---

# Allocation and ownership

Each admitted execution owns a `QueryBudget`. Its reservation contributes to
`active_reserved_bytes` until the runtime drains and closes that execution. If
nobody has set its limit, `BudgetState::AskForMore` can raise both while it runs.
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
  those executions, including undelivered batches. While several queries claim
  and free memory, it can be too low or too high for an instant, because they
  are read one after the other.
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

### What is read together

These numbers change without a lock. A thread that has read one of them decides
with a number that another thread may have changed since. This is every place in
`memory.cc` where that can matter. The case is the one in `memory_orders_test`,
which runs the code in every order of its steps for two or three threads. If the
safeguard is taken out, the case fails. In three rows there is none to take out:
the first look of a claim, what is in use before an announcement, and `stats`.
The cases that begin with 3 take minutes and only run if they are named.

`combinations` is for what nobody has thought of: it runs any three of ten actions
at the same time, in every order in which a thread is interrupted at most once.
`memory_orders_test combinations 2` allows two interruptions and takes a minute.

| Read | Can change meanwhile | Why the decision is right | Case |
| --- | --- | --- | --- |
| What is left and the grant, in `Used` and in a release | The grant shrinks | `grant_changes_` is odd meanwhile and another number afterwards. Then they are read again. | release, shrink |
| The same | A claim that fails has not put its bytes back | What is left is then more than the grant, and is read again. If it is not, the number is too high for an instant, but not above the grant. | only one of two claims fits |
| What is left, then the grant, in a claim | The grant shrinks | A claim counts itself in `claiming` and does not begin while `settling` is set. A shrinking grant sets `settling` and waits for `claiming`. | claim, shrink |
| Whether a claim fits, then the subtraction | Any claim | The first look only avoids claims that must fail. What the subtraction returns decides. | a claim that never fits |
| The limit, before a claim asks for more memory | Another thread of the query has got a step | It is read again under the mutex, so one step is enough for both. | two claims that need more |
| What is left and the grant, in `Used` | The grant grows | As when it shrinks. | two claims of which one needs more |
| What all queries have reserved, before one gets a step | Another query gets a step, or `Close` | All three happen under the mutex. So a quarter of the memory stays free, and a closed query gets nothing. | claims of two queries that need too much; claim that needs more, close |
| What all have reserved, before a query begins | A query that runs gets a step | It is read again under the mutex where the grant is added. If that is too much now, the query waits. | claim that needs more, a query begins |
| What is left, in a claim under the mutex | Claims and releases | `settling` keeps other claims away, as above, and releases only add. | claim, release and claim at the limit |
| What the query has announced, and the sum of all queries | Another thread of the query announces | `announcements` is odd meanwhile and another number afterwards. It is not enough that the first number is the same again. | claim, release and claim |
| The own claim, then what is announced | An announcement that began before the claim | The claim waits for its end, and announces more if it is too low. | claim, release |
| The own release, then what is announced | Another release | Each looks after its own change, so the last one announces less. | two releases |
| What is in use, then the announcement of it | Claims and releases | They look at the announcement themselves, as in the two rows above. | 3: release, small claims |
| The sum of all queries, after an own claim | A claim of another query | Both announce first and read the sum then. So at least one of them sees both, and makes room. | claims of two queries |
| The sum of all queries, then held memory | Working memory becomes held | It is added to held memory first, and `MakeRoom` reads that last. It can count twice, but is never missing. | export, claim of another query |
| The sum of all queries alone, when held memory is freed or a profile is exported | Claims | It is one number, and not less than what all claims that have returned use. A later claim makes room itself. | export, claim of another query |
| Kept pages, when a block is freed | Other threads make room | The pages count as kept before the bytes are taken off, and room is made after both. | claim, release of another query, with kept pages; releases with much held |
| Whether the query is open, in a claim | `Close` | The claim looks again after the subtraction. `Close` closes first and then looks at what is in use. | close, claim |
| Whether a closed query uses nothing any more | The last release | As above. | close, release; close, small release |
| The same | A claim that succeeded just before `Close` | The announcement looks first whether the query is closed, and then at what is in use. The claim took its bytes before it looked, so they are in it. | combinations |
| `BudgetResource`: `closing_` and what is under way | `Export` | Each marks itself before it looks at the other. | resource: export, free; resource: export, allocate |
| The queries one after the other, in `stats` | Claims | Each number was right when it was read, but the sum need not have been right at any moment: if a query claims after it was read, and another one frees before it is read, both are missing. The engine decides nothing with this sum. Memory that becomes held can count twice, but is never missing. | stats, claim; stats, export; stats, claim and then release of another query |
| Any of these, in a forked child | The thread that would end the wait does not exist | `WaitForOthers` ends each wait, and `Announce` does nothing. | fork, claim |

Outside of `memory.cc`, the engine takes what the limit leaves from `Room`, which
reads the limit after `Used`, or subtracts `Used` from the grant. `Used` is never
above the grant, and who reads the grant holds the mutex under which it changes.
So this cannot wrap.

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
