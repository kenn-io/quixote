---
type: Reference
title: "Runtime and scheduling"
description: "Runtime pools, sessions, admission limits, scheduling, and cancellation contracts."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T10:59:17Z" }
---

# Runtime and scheduling

`Runtime::Make` creates fixed CPU and I/O pools. Code of the application that can
wait has [threads of its own](#threads-for-code-that-waits). Sessions share all of
them and the admission limit. `Session::Cancel` stops that session's current queries.
`Session::Close` also rejects new work for that session. `Runtime::Close` stops
all sessions and drains all executors. Close is idempotent. Blocking waits and
close calls belong on external threads. Calling them on this runtime's workers
raises `Invalid`, and so does a call inside `TableWriter::Insert`, whose query
keeps its memory until the call returns.

## Admission

Admission reserves the execution's requested query budget Q, defaulting to the
Session limit. Given runtime limit R, held output H, and active reservations A:

- Q greater than R fails with `ResourceLimit`.
- Q greater than `max(0, R-H)` fails with a held-results diagnostic naming Q, H,
  and R. Release results and retry. Another thread's imminent release does not
  make this request wait for external ownership.
- Otherwise, admission admits the oldest queued request that fits
  `max(0, R-H-A)`. Smaller requests may pass a large waiting request. Starvation
  freedom for that large request is not promised.

Handoff rechecks waiting requests, including any made infeasible by the new H.
Releasing held storage notifies admission through a weak observer on the ledger,
so held outputs cannot retain a Runtime or its workers. An admitted query keeps
its working capacity when it hands off output, even when H exceeds R.

## Execution contexts

An admitted query runs across a bounded array of contexts that share one
reservation and one first-error state. Each invocation returns ready, waiting,
finished, or cancelled. Returning waiting frees the CPU worker. A wake arriving
during invocation sets a pending flag, so returning waiting neither loses that
wake nor starts two invocations of the same context. A context cannot resume
while its I/O is pending or running.

A wake starts all contexts that wait. One that finds nothing to do waits again,
until the next wake. If a wake is missing, the query can stand still, but only if
its steps run in an unlucky order. A test of a change to the wakes therefore
chooses the order itself: with `tests/support/chosen_order.h` no thread runs on
its own, and a query that has no step left before it has finished is an error.
See `tests/native/stage_wakes_test.cc`.

On a busy machine, the other contexts can be done with everything before the one
that has woken them goes on. So a step that shares out work and wakes the others
looks again afterwards at what is left. With `tests/support/stands_at_wakes.h`, a
context stands still after some of its wakes until the others have gone as far as
they can. `sqltest --stress` and `tests/native/stands_at_wakes_test.cc` do that for
all stages.

Invocation descriptors, I/O descriptors, and reusable scratch use budgeted PMR
storage. All context descriptors must fit before any invocation starts. A
one-shot source is claimed only after shared pipeline control storage succeeds,
so an early capacity failure still permits a smaller retry. Later working
allocations share Q and fail the requesting query on exhaustion.

The default context limit equals CPU capacity. Tables also cap it by their
32K-row morsel count, with at least one context. `ExecutionOptions.max_contexts`
or Python `collect/stream(max_contexts=...)` supplies a positive limit. More
contexts can use more scratch, so choose one for a sequential control or small Q.
An explicit context limit may exceed CPU capacity to retain waiting work, but it
does not increase the number of CPU workers.

The private query sink adds preparation contexts and one ordered I/O context.
`sink_parquet(max_contexts=...)` limits producers and preparation separately.
Preparation is also capped by CPU capacity and the number of columns. Every
context shares the query's reservation and worker pools without adding threads.
Sink contexts consume the bounded pipeline slot without exporting its buffers to
held results. Publication wakes scheduled sink contexts as well as external
stream readers. A preparation context owns its encoder across worker migrations
and yields after each page. Ready columns drain in schema order.

## Scheduling and dispatch

The scheduler submits at most N CPU invocations and M I/O callbacks. Each pool
has a preallocated ring of N or M waiting slots and never executes work on its
caller. Each context can have one pending I/O request. Waiting for an I/O slot
allocates no additional queue entries. Blocking I/O occupies an I/O worker and
leaves CPU capacity for other queries.

Dispatch visits each query once per pass and fills available capacity. Contexts
rotate within their query. A completed CPU quantum moves its query to the end of
the query rotation. A shared input cursor assigns morsels, and CPU kernels run
outside its mutex. Imported stream pulls remain serialized.

Table and imported stream output preserves source order through a fixed window
of at most C outstanding morsels, including the consumer-facing sink slot. A
slow early morsel blocks new assignments when the window fills. Scalar
reductions keep context-owned partials and merge after all morsels finish, so
they do not need output ordering.

Expression evaluation dispatches operations and binds buffer views once per
batch. The final operation feeds its filter, projection, or reduction directly.
Nested expressions use reusable, budgeted vectors owned by the context. Those
mutable vectors never back delivered output. See [kernels](kernels.md).

Scheduled scans retain one output slot per context plus the shared sink slot,
for at most C+1 pending output morsels. This lets the earliest row group keep
advancing while later groups wait with completed output. Source row ranges
determine drain order. Storage reads and CPU decoding run as separate phases of
the same context. [Parquet](parquet.md) owns no executor or thread pool.

One scan invocation consumes up to 32K source rows, processing smaller page
slices and their kernels together. The remaining row budget caps the next slice,
including when page sizes do not divide 32K. I/O waits and output backpressure
end an invocation early, and cancellation is checked between slices. Contexts
wake their peers after the quantum rather than after every slice. This bounds
rows processed before yielding, not elapsed time spent decompressing a large
page. Scan ordinals and quanta count source rows even when hydration compacts
the kernel input. Context-owned column descriptors last until that context's
next slice, while delivered batches retain immutable buffers independently.
Predicate and payload CPU phases share the same invocation and do not block on
another worker.

A context that finds nothing to do looks for a wake for 20 µs before its thread goes
to sleep. A sleeping thread takes longer to get up than many steps of a query last, so
a query with many small steps would mostly wait for its own threads. The look ends at
once if another context, another query or any other work could use the thread. It does
not begin while the context waits for its own I/O. `LookTime` in `src/runtime.h` holds
the time, and a test can change it.

With more than 16 CPU threads, only four look at the same time (`kMostLook`), and the others
sleep at once. All that look go for the next batch. If a query gets one batch at a time,
such as from a single source, 30 or 60 threads at the same lock cost more than the look gains.

For the same reason, a step that only one context can do should go to the first one
that comes. If it belongs to a fixed one, such as context zero, all others can wait for
a thread that sleeps, although one of them is awake.

## Starting the threads

A runtime creates its threads when it is made. On Linux each thread creates two
more, so several are created at the same time. The constructor returns when all
exist, and reports the error if one cannot be created.

This also spreads the threads over the cores. A new thread soon goes to sleep. If
one thread created all, the kernel would put most of them on a core that the one
before has just left: 32 threads would rest on six cores, and the first query of a
process would wait for the kernel to spread them. macOS spreads them by itself. No
thread is bound to a core.

## Threads for code that waits

`open` and `Next()` of a source and `Evaluate()` of a function can wait for as long
as the application likes. On an I/O thread they would stop every other query that
needs a file, a source or a function, and even their own. So the I/O pool gets only
work that ends, and `QueryState::StartHostCall` gives the rest to
`src/waiting_threads.cc`:

- **No call waits behind another.** It goes to a thread that has none, or to a new one.
  The engine sets no limit on the number, because a call could then wait behind another
  that may never end.
- **If the system gives no more threads,** for example in a container with a limit, calls
  do stand in line for the threads that are there. A query that needs two calls at the same
  time can then wait until it is cancelled, if there is only one thread, as on a single I/O
  thread. A cancelled query waits until its call has had its turn. Only without any thread
  does a query fail, with `ResourceLimit`.
- **Which thread.** One that has finished a call looks for the next one for 20 µs before it
  goes to sleep, so it comes first. Then comes the one that went to sleep last. If all took
  turns, a burst of 100 calls and then one now and then would keep 100 threads.
- **Another thread may take the call first.** On a busy machine, the chosen one can stand
  in line for a core. Any thread without a call then takes that one before it sleeps.
  Without this, sources that answer at once took up to five times as long there.
- **No thread before the first call.** One ends after two seconds without work and joins
  those that have ended before. It leaves out a thread that is still in the destructor of
  a thread-local object of the host, since that can wait too. `Runtime::Close` joins the
  rest. On Windows, thread-local destructors of the host must not wait for other threads.
- **A call belongs to its query, not to a context.** The query does not end while the
  call runs. If the query ends before the thread has begun, the host is not called.
- **Cleanup.** If a cancelled query waited only for its call, that thread destroys the
  sources and functions of the query. Their destructors can wait as well.

A source or a call step makes one call at a time. To hand rows from one thread to
another costs more than many sources need to give them. So while the calls of a source
take less than 50 µs and other queries are at work, the thread makes the next one itself
(`ReadOne` in `src/pipeline.cc`). It stops when about as many rows wait as one step
takes, 32,768, or a sixteenth of the memory limit. Every batch can be taken as soon as it
is there, whatever the next call does, but only a context that has come in vain is woken
for it. Steps, and the release functions of the application after them, stay on the CPU
workers. If a `LIMIT` can end the query early, the source is asked for one batch at a
time.

The CPU workers of a query alone wait for each batch anyway. When they got several at
once, they fell asleep in between, and the query took up to a quarter longer. Even a
little more work before the hand-over does that, so the thread looks at the other queries
only after it, for the next call.

A source or a call step mostly needs one thread, and for moments two, because the next
call can begin before the thread of the last one sleeps. On a busy machine it can be
more, up to about 15 in a test. So a `UNION ALL` of 300 sources, which are read one
after the other, takes two threads, a scan of 1,000 files 16, and 32 queries with a
source each about 35.

## Optional TBB backend

The optional `MakeTbbRuntime` factory (`<quixote/tbb.h>`, `Quixote::tbb`)
replaces the CPU pool with `task_arena(N, 0)`. Python selects it with
`cpu_executor="tbb"`; the default is `"thread_pool"`. TBB has no reserved caller
slot, and callers never enter the arena.

At most 2N task closures are accepted at a time, allowing an invocation to
submit its successor while its own closure is being destroyed. At most N bodies
execute concurrently. Drain waits for both closure destruction and invocation
return. Both backends share the fixed I/O pool, the threads for code that waits and
all engine admission policies. Quixote uses no process-wide TBB controls or preview leave APIs. The
arena's capacity does not cap other host work or TBB's total process-wide thread
count.

## Errors, cancellation, and completion

Task completion uses a scope guard, including when a cancelled task reaches its
worker. Exceptions are caught at the CPU and I/O boundaries. The runtime retains
the first exception, requests the source's nonblocking cancellation hook, and
never resumes a failed context. Finalization waits for accepted tasks and the
cancellation hook, releases context storage, and then returns the reservation.
Foreign captures and cancellation hooks run without admission or ledger locks.
External callbacks that ignore cancellation can delay drain until they return.

A collecting caller transfers the complete table from Q to H, then requests
successful completion directly. The runtime stops producer contexts and drains
accepted tasks without scheduling another invocation to acknowledge that handoff.
A late task error or cancellation before finalization still takes precedence.
Requesting success neither clears the first error nor releases the reservation
before accepted work settles. Streaming keeps its existing pull and wake
protocol.

Rejected scheduler experiments: unconditional worker yield hurt serial
preparation, and yielding only with queued work and another active worker raised
Parquet short-query actual and scheduled p99 by about 17%.

## Metadata accounting

Runtime, session, and query objects and fixed pool storage contribute to logical
metadata counters. Registry links, shared-pointer control blocks, opaque host
callback captures, allocator rounding, and thread stacks are outside that count.
TBB's opaque arena and process-wide scheduler allocations are also outside it.
The registry uses a linear scan for admission and rotation. This is a
correctness baseline, with no scheduler throughput or latency claim measured.
