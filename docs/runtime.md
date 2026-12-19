---
type: Reference
title: "Runtime and scheduling"
description: "Describe runtime pools, sessions, scheduling and cancellation."
generated: { by: unknown/unknown, at: "2026-11-11T15:12:29Z", x-time-estimated: true }
---

# Runtime and scheduling

`Runtime::Make` creates fixed CPU and I/O pools. Sessions share those pools and
the admission limit. `Session::Cancel` stops its current queries; `Session::Close`
also rejects new work for that session. `Runtime::Close` stops all sessions and
drains both executors. Close is idempotent. Blocking waits and close belong on external
threads; calling them on this runtime's workers raises `Invalid`.

Admission reserves the execution's requested Q, with the Session limit as its
default. Given runtime limit R, held output H and active reservations A:

- Q greater than R fails with `ResourceLimit`.
- Q greater than `max(0, R-H)` fails with a held-results diagnostic and Q/H/R.
  Release results and retry; another thread's imminent release does not make
  this request wait for external ownership.
- Otherwise the oldest queued request fitting `max(0, R-H-A)` is admitted.
  Smaller requests may pass a large waiting request; starvation freedom for
  that large request is not promised.

Handoff rechecks waiting requests, including requests made infeasible by the
new H. Releasing held storage notifies admission through a weak observer on the
ledger. It cannot retain a Runtime or its workers. An admitted query keeps its
working capacity when it hands off output, even when H exceeds R.

An admitted query has a bounded array of contexts sharing one reservation and
first-error state. An invocation returns ready, waiting, finished or cancelled.
Waiting frees the CPU worker. A wake arriving during invocation sets a pending
flag, so returning waiting neither loses that wake nor starts two invocations
of the same context. A context cannot resume while its I/O is pending/running.
Its invocation/I/O descriptors and reusable scratch use budgeted PMR storage.
All context descriptors must fit before any invocation starts; later working
allocations share Q and fail the requesting query on exhaustion.

The default context limit is CPU capacity; tables additionally cap it by their
32K-row morsel count, with at least one context. `ExecutionOptions.max_contexts`
or Python `collect/stream(max_contexts=...)` supplies a positive limit. More
contexts can use more scratch; choose one for a sequential control or small Q.
An explicit context limit may exceed CPU capacity to retain waiting work, but
does not increase the number of CPU workers.

The private query sink adds preparation contexts and one ordered I/O context.
`sink_parquet(max_contexts=...)` limits both producers and preparation separately.
Preparation is also capped by CPU capacity and the number of columns. Every
context shares the query's reservation and worker pools; these extra contexts
add no threads. They consume the bounded pipeline slot without exporting its
buffers to held results. Publication wakes scheduled sink contexts as well as
external stream readers. A preparation context owns its encoder across worker
migrations, and yields after each page. Ready columns drain in schema order.

The scheduler submits at most N CPU invocations and M I/O callbacks. Each pool
has a preallocated ring of N or M waiting slots and never executes work on its
caller. Each context can have one pending I/O request; waiting for an
I/O slot allocates no additional queue entries. Blocking I/O occupies an I/O
worker and leaves CPU capacity for other queries.

Dispatch visits each query once per pass and fills available capacity. Contexts
rotate within their query; a completed CPU quantum moves its query to the end
of the query rotation. A shared input cursor assigns morsels, then CPU kernels
run outside its mutex. Imported stream pulls remain serialized. Table/imported
stream output preserves source order through a fixed window: at most C morsels are
outstanding, including the consumer-facing sink slot. A slow early morsel blocks
new assignments when the window fills. Scalar reductions keep context-owned
partials and merge after all morsels finish; they do not need output ordering.

Expression evaluation dispatches operations and binds buffer views once per
batch. The final operation feeds its filter, projection or reduction directly;
nested expressions use reusable, budgeted vectors owned by the context. These
mutable vectors never back delivered output. See [kernels](kernels.md).

Scheduled scans instead retain one output slot per context plus the shared sink
slot (at most C+1 pending output morsels). This lets the earliest row group keep
advancing while later groups wait with completed output. Source row ranges determine
drain order. Storage reads and CPU decoding use separate phases of the same
context; [Parquet](parquet.md) owns no executor or thread pool.
One scan invocation consumes up to 32K source rows, processing smaller page
slices and their kernels together. The remaining row budget caps the next slice,
including when page sizes do not divide 32K. I/O waits and output backpressure
end an invocation early; cancellation is checked between slices. Contexts wake
their peers after the quantum rather than after every slice. This bounds rows
processed before yielding, not elapsed time spent decompressing a large page.
Scan ordinals and quanta count source rows even when hydration compacts the
kernel input. Context-owned column descriptors last until that context's next
slice; delivered batches retain immutable buffers independently. Predicate and
payload CPU phases share the same invocation and do not block on another worker.

The optional `MakeTbbRuntime` factory (`<quixote/tbb.h>`, `Quixote::tbb`) replaces
the CPU pool with `task_arena(N, 0)`. Python uses `cpu_executor="tbb"`; the default
is `"thread_pool"`. TBB has no reserved caller slot, and callers never enter the
arena. At most 2N task closures are accepted at a time, allowing an invocation
to submit its successor while its own closure is being destroyed. At most N
bodies execute. Drain waits for closure destruction as well as invocation return.
The fixed I/O pool and all engine admission policies are shared by both backends.
No process-wide TBB controls or preview leave APIs are used. The arena's capacity
does not cap other host work or TBB's total process-wide thread count.

Task completion uses a scope guard, including when a cancelled task reaches its
worker. Exceptions are caught at the CPU and I/O boundaries. The first exception
is retained, cancellation requests the source's nonblocking cancellation hook,
and a failed context never resumes. Finalization waits for accepted tasks and
the cancellation hook, releases context storage, then returns the reservation.
Foreign captures and cancellation hooks run without admission or ledger locks.
External callbacks that ignore cancellation can delay drain until they return.

A collecting caller transfers the complete table from Q to H, then requests
successful completion directly. The runtime stops producer contexts and drains
accepted tasks without scheduling another invocation to acknowledge that handoff.
A late task error or cancellation before finalization still takes precedence;
requesting success neither clears the first error nor releases the reservation
before accepted work settles. Streaming keeps its existing pull/wake protocol.

Runtime/session/query objects and fixed pool storage contribute to logical
metadata counters. Registry links, shared-pointer control blocks, opaque host
callback captures, allocator rounding and thread stacks are outside that count.
TBB's opaque arena and process-wide scheduler allocations are also outside it.
The registry uses a linear scan for admission and rotation. This is a
correctness baseline; no scheduler throughput or latency claim has been measured.
