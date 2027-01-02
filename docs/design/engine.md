---
type: Explanation
title: "Quixote: independent C++ query engine design"
description: "Design an embeddable C++ query engine with Arrow interchange and interchangeable CPU executors."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T21:29:30Z" }
---

# Quixote: independent C++ query engine design

Decision, 2026-10-16: Quixote is an independent, embeddable query
library with interchangeable CPU executors, selected Parquet components and a
lazy Python expression API. Preserve Arrow interchange and offer direct
integration with official Arrow C++ objects. Performance targets guide changes
to this engine; missing them does not redirect the project back to Acero.

The immediate deliverable should be a complete, narrow query path callable from
both C++ and Python. Use that path to establish the lifetime, scheduling and
resource contracts before expanding the operator or file-format surface. This
is a proposed architecture; the examples below are not implemented APIs.

## Why a separate library now

Checkpoint 20 improved a restricted
required-int64, uncompressed, warm-file scalar query **inside Acero**. Its custom
source performs page reduction; its final aggregate is still an Acero operator.
The relevant gain is **9–12% over tuned stock** in paired medians, with reversals
in mixed-query runs. The 20–22% comparison uses the slower staged incremental
path. Allocation calls fall from 1,986 to 146 against that incremental control;
removing decoder copies alone produces variable 2–7% medians. These results
demonstrate improvements achievable within Acero. They do not establish a
performance advantage for the independent engine, which remains to be measured.

The concrete integration constraints are thread-indexed grouping state
(`acero/aggregate_internal.h:315–318`, `groupby_aggregate_node.cc:211–217`),
array-filter materialization for non-scalar masks (`filter_node.cc:100–110`),
and operator-specific state behind `ExecBatch` interfaces. The inspected node
contracts do not supply the proposed unified, exclusively owned, migratable
pipeline context. Acero does have async sources and `PauseProducing`/
`ResumeProducing` backpressure (`exec_plan.h:271–310`). Nodes can also call
downstream nodes directly (`map_node.cc:70–79`). These are costs of changing the
current interfaces, not proof that Acero cannot implement the same improvements.

The current all-enqueue TBB adapter has no consistent throughput advantage.
Borrowed-mode process CPU costs 64–66% more than Arrow's executor. Therefore
oneTBB is a candidate executor, not an established source of speedup.
The research also has not isolated a benefit from replacing shared pointers.

Fork selected Acero and Parquet algorithms aggressively: copy proven code and
tests, then edit their dependencies and state ownership. A wholesale Acero fork
would carry `ExecBatch`, `Datum`, arrays and the compute function registry, which
amounts to retaining Arrow's core object model. The chosen boundary keeps useful
algorithms and small private utilities while replacing that model. Acero remains
the performance reference and an interoperability consumer. Missing the target
means diagnose and improve the independent engine; upstream contributions remain
optional independent outcomes.

Internal representations are replaceable, including Quixote's current buffer,
column, and batch classes. Preserve Arrow C Data and C Stream interchange and
the query-facing semantics. Do not preserve Arrow's internal classes, ownership
patterns, or C++ source compatibility. Choose internal layouts and lifetimes for
efficient execution and simple implementation. Adapt them at the interchange
boundary, and verify lifetime, resource, and performance effects when changing
them.

Private C++ interfaces need not follow Arrow's conventions. Use mutable
references, in-place operations, and concrete value types when they simplify
access to owned state. Prefer contiguous layouts and direct calls where they
reduce allocation, pointer chasing, or barriers to inlining. Immutability applies to published or shared batch storage. Exclusively owned
working state may be mutated. References do not themselves eliminate indirection or
establish non-aliasing, so choose hot interfaces using generated code and
measurements rather than a blanket pointer or reference rule. Keep ownership,
synchronization, and exported lifetimes explicit.

Treat Apple Silicon as a primary performance target alongside x86-64. Optimize
the supported numeric and Parquet paths using native profiles, generated-code
inspection, and scalar/SIMD comparisons. Vector instructions are a means to
improve throughput and resource use, not an acceptance metric by themselves.
Preserve exact semantics for nulls, offsets, tails and unaligned foreign buffers;
verify kernel gains in whole queries and under concurrent load on native hardware.

## Library boundaries

Use one source repository with separate build targets. Keep Python and the
official Arrow C++ adapter optional for C++ consumers.

| Component | Responsibility | Intended dependencies |
| --- | --- | --- |
| Execution core | Typed plans, contexts, kernels, admission, cancellation, accounting | C++20, private vendored utilities, narrow executor contract; no mandatory oneTBB or `libarrow` |
| CPU executors | Run admitted work and drain accepted tasks | Plain fixed thread pool; optional shared-oneTBB backend |
| Parquet component | Metadata, pages, encodings, incremental read/write state | Core buffer contracts, private generated Parquet types and minimal vendored Thrift sources, selected static codecs |
| Arrow interchange | Import/export supported schemas, arrays and streams | nanoarrow C core; no `libarrow` requirement |
| Arrow C++ adapter | `RecordBatch` and `RecordBatchReader` convenience entry points | Interchange plus the application's official `libarrow` |
| Python package | Lazy expressions, query execution and result consumption | Native extension and the core; PyArrow optional |

These are build boundaries within one repository.
The first Parquet integration may use existing `libparquet` behind a research
source adapter while the core is evaluated. That configuration still has the
Arrow dependency closure and must be reported as such. The extracted Parquet
target replaces it in the standalone configuration; no automatic fallback to
the full reader for unsupported input.

## Porting scope and replacement dependencies

"Copy" means preserve the implementation with provenance and namespace/build
changes. "Port" changes its dependencies or ownership contract. "Rewrite" uses
the old behavior and tests as a reference but implements a new component.
The inventory below counts physical source lines, including comments, at the
clean Arrow pin; tests and benchmarks are excluded. It measures source to inspect,
not predicted output size or engineering effort. Exact files and hashes are in
the source inventory.

| Component | Source surface | Treatment |
| --- | ---: | --- |
| Grouper and declarations | 1,253 lines / 3 files | Port selected numeric grouping; replace builders, registry and `ExecSpan` entry points |
| Key map and hash, including AVX2 | 3,086 / 6 | Copy the algorithm; port allocation, errors and CPU dispatch |
| Row encoding and comparison | 4,355 / 10 | Port only selected numeric-key paths; variable-width keys remain a separate increment |
| Hash aggregates and Acero grouping state | 5,287 / 6 | Port selected sum/count kernels; rewrite thread-indexed orchestration as context-owned state |
| Compute scratch and lightweight arrays | 658 / 3 | Rewrite scratch ownership and views using core contracts |
| Parquet reader and decoder entry points | 7,155 / 6 | Rewrite incremental orchestration; port selected decoder loops without builders |
| Parquet metadata/schema and Thrift wrapper | 5,036 / 5 | Port the supported schema mapping; replace the Arrow-dependent wrapper |
| Bit packing excluding generated tables | 2,179 / 10 | Port dispatch/wrappers; copy qualified scalar/SIMD kernels |
| Generated bit packing | 17,270 / 2 | Copy only required generated kernels, with generator provenance |
| Bitmaps, RLE and bit streams | 3,900 / 7 | Copy selected helpers privately; port allocation dependencies and retain bounds/tails |
| ZSTD wrapper and CPU dispatch | 1,216 / 4 | Rewrite a narrow ZSTD C API adapter and a core dispatch table |

The grouping surface is **14,639 lines** including scratch dependencies, before
tests or further transitive dependencies. It is not a drop-in algorithm library.
Before slice 4, select the exact numeric subset, enumerate its remaining includes
and tests, and estimate the port from that list. Do not commit to porting all
hash-aggregate kernels, generic row encoding or the function registry.

Utility and ownership decisions for the core are:

- Keep `bit_util` and required small helpers from the clean pin under private
  namespaces, include paths and macro prefixes. Do not vendor `Status`, `Result`
  or their error-propagation macros. Convert selected algorithms to throwing
  calls while porting ownership: `RETURN_NOT_OK(f())` becomes `f()` once the
  callee throws; `ASSIGN_OR_RAISE` becomes ordinary value assignment. Preserve
  error meaning and cleanup behavior; this is a port, not a mechanical rename.
- Use a budget-aware aligned allocation resource, move-only owned buffers and
  non-owning spans. Core containers allocate through a `std::pmr::memory_resource`
  adapter to that resource. Exported buffers carry an independent release owner.
  Replace `MemoryPool`, `Buffer` and `TempVectorStack` dependencies at port sites.
- Copy required bitmap/RLE helpers and vetted generated kernels under the private
  namespace; edit their dependencies only where the core contract requires it.
- Start with a portable scalar implementation and dispatch once outside hot
  loops. Optional instruction sets such as AVX2 need separate translation units
  and explicit capability checks. Baseline AArch64 NEON can use a target guard
  within the private kernel implementation, without optional ISA flags or a
  runtime dispatch dependency. The optional x86 path checks both AVX2 and POPCNT
  and keeps their flags confined to its own translation unit. These paths
  compact first-predicate int64 column/literal less-than and equality selections.
  AArch64 also intersects comparison masks with nullable input validity, using
  bounded scalar prefixes/tails; x86 currently requires non-null input. General
  expressions retain the portable path. Do not require Arrow's `CpuInfo` or
  full dispatch framework in the core. Qualify native correctness and performance
  for each supported target before making a platform claim.
  Private dictionary decoding also uses baseline NEON widening for unsigned
  8/16-bit packed indices. Loads stay within each eight-value group; other
  widths and level decoding retain their existing implementations.

These choices add maintenance work. Tests must cover allocation failure, error
propagation and scratch ownership as well as numeric results; qualifying the
replacement infrastructure precedes importing the grouped algorithms.

## Failure model

Use exceptions throughout the core and public C++ API. The budgeted memory
resource throws `EngineError(ResourceLimit)` on budget exhaustion; physical
allocation failure may propagate `std::bad_alloc`. Deallocation and destructors
must not throw. This follows the [memory-resource allocation contract](https://eel.is/c++draft/mem.res.private).
Translate Thrift/Parquet exceptions once at their adapter boundary according to
their meaning. Official Arrow Status/Result conversion stays in the optional
Arrow adapter; it is not a second core error model.

Start with one public `EngineError : std::exception` carrying a code and owned
diagnostic. Use these mappings at the Python and C Stream boundaries:

| Code | Python exception | C Stream errno |
| --- | --- | --- |
| Invalid | `ValueError` | `EINVAL` |
| Type | `TypeError` | `EINVAL` |
| ResourceLimit | `qe.ResourceLimitError` (a `MemoryError`) | `ENOMEM` |
| Cancelled | `qe.CancelledError` (a `RuntimeError`) | `ECANCELED` |
| IO | `OSError` | `EIO` |
| NotImplemented | `NotImplementedError` | `ENOSYS` |
| Internal | `RuntimeError` | `EIO` |

C Stream maps `std::bad_alloc` to `ENOMEM`. Python preserves it as plain
`MemoryError`, distinct from the budget-specific `ResourceLimitError` subclass.
Unknown native failures map to Internal. Register one nanobind translator for the engine codes. Preserve Python-origin
exceptions, including `KeyboardInterrupt`, through their GIL-aware adapter. Error reporting must have
a nonallocating fallback if owned message construction fails.
[Nanobind supports custom exception translation](https://nanobind.readthedocs.io/en/latest/exceptions.html).

Every CPU/I/O task body and completion callback catches all exceptions at its
outer boundary, stores the first failure as `std::exception_ptr` in query state,
and requests cancellation.
Settle accepted work and drain before surfacing that error; cancellation and later
failures must not replace it. Never let an exception escape a pool worker or TBB
enqueue task. A context whose invocation throws is failed and never resumed.
Use RAII and exception-safe ownership updates so partially initialized state
remains safely destructible; release unpublished outputs during cleanup.

Ready, waiting, finished and cancelled are invocation return states, not
exceptions. Engine kernels record error flags/counts within row loops and throw
at the batch boundary, never per row. Public completion of a cancelled query
reports Cancelled unless a prior failure or Python interrupt takes precedence.

All engine C ABI entry points and callback implementations are `noexcept` and
contain all failures.
`get_schema` and `get_next` catch everything, leave no live output on failure,
and return an errno with stored text. `get_last_error` returns that text, valid
until the next stream callback, with a literal fallback. It does not return an
errno. C Data and C Stream `release` callbacks return void and cannot report
errors, so cleanup must be nonthrowing and a defensive catch must contain any
unexpected exception. Do not perform fallible query work during release. Follow
the [actual C Stream signatures](https://arrow.apache.org/docs/format/CStreamInterface.html).

Give the engine exception class default visibility, including in
hidden-visibility builds of the Python extension and shared-library consumers of
the static archives. Keep its virtual methods inline so separate static copies
loaded into one process remain catch-compatible. Apple ARM64 emits non-unique
RTTI for this keyless class and compares type names, so exporting strong RTTI
from each copy is insufficient. Any future exception subclasses need the same treatment. Private utility
symbols remain hidden. Qualify typed catches across both linked and dynamically loaded
module boundaries on Linux and macOS rather than infer them from flags.
[GCC documents this requirement for exceptions crossing DSOs](https://gcc.gnu.org/onlinedocs/gcc/Code-Gen-Options.html).
[LLVM describes the Apple ARM64 non-unique RTTI ABI](https://reviews.llvm.org/D47092).

## Execution and ownership

Lower a typed logical plan into pipelines separated at blocking operators such
as aggregation and joins. Begin with precompiled vector kernels and a small
expression evaluator. Measure expression dispatch before adding specialized
fusion; general JIT compilation is outside the first version.
The separate [query compilation direction](query-compilation.md) covers AOT
physical pipelines and optional compiler deployment, with staged evidence and
an explicit first deliverable.

A pipeline context owns its decoder state, scratch, selection and partial
aggregate state. It may migrate between workers but only one invocation may
mutate it at a time. Each invocation processes bounded work and returns ready,
waiting for input, waiting for output capacity, finished or cancelled. Waiting
contexts retain their state without occupying a CPU worker. Completion makes
them eligible to resume exactly once unless they are failed or cancelled.

A pipeline with shared lazy initialization may start only context zero. Its
peers begin waiting until the initializer publishes shared state and wakes them
through the normal scheduler. They hold no CPU slots while waiting. The finite in-memory filtered collector uses this policy. Initialization
failure follows the ordinary cancellation and drain path.

### Ordered stage composition

The installable-alpha composition contract uses immutable stage-local bound
plans linked in execution order. Aggregation is a boundary: downstream names
bind to its output schema, never to the original source. Filter/Select operations
within a row stage continue to fuse. Further aggregation may start another
stage. Limit will freeze the preceding stage so filters cannot move across it.
Binding validates every stage before source pulls or scheduling.

Compile a stage chain into pipelines joined by single-slot, nonblocking
channels. Channel batches are sealed and immutable, and they remain working
storage in the same Q. Only the final public handoff transfers bytes to held
results. Internal narrow decimal storage may cross private channels, while
public output stays canonical. There is no intermediate Table, recursive
Collect/FromTable, new runtime, or second query admission. All live stage
scratch, aggregate state, and data share Q. Multiple aggregate tables may
coexist and must fit in Q without spilling. Bound plan and graph metadata retain
their existing scope outside the working budget.
A filtered scan combines the small batches of a context before it publishes them,
within a fixed number of rows and bytes, if its consumer says that it takes rows
in any order (`accepts_gathered`). Join probes and groupings do. The default is
off, so that a new consumer never gets rows out of order by accident.

Use the query's existing context count for the whole chain, independent of
worker identity. Each invocation tries downstream stages first and stops after
one pipeline reports progress, retaining the bounded work quantum. Waiting for
a channel occupies no CPU or I/O worker. Taking a batch and publishing EOF wake
the existing scheduler; finished stages are skipped to avoid notification loops.
Each leaf tracks its own one-shot source claim so cancellation reaches only sources
owned by this execution.

All stages share the first-error and accepted-work drain contract. Cancellation
discards unpublished channel data; delivered batches remain valid. A stage does
not reinterpret a failure from an already executed upstream stage as null.
Staged execution initially reserves the declared Q rather than applying the
single-stage scalar reduction's smaller bound to a multi-stage working set.
The single-stage physical path and its measured optimizations remain available.

A join binds its two child plans in the same session. The right child builds
a columnar batch store and a SwissTable with duplicate chains. For a large build
side, the rows are divided by the upper bits of their hashes, each context makes
the tables of some parts, and a merge puts these into one table. A part visits its
rows in input order, so the order of the output does not change. The left child
starts after the build completes. Probe contexts take left-row ranges in order,
look up composite keys in minibatches and resume duplicate expansion across
invocations. Each context can hold one pending output batch. A range ordinal
orders publication even when probes complete out of order. A context waiting
for its ordinal or for output capacity keeps its pending range and yields
without starting another input read. Both children, the index and all probe
contexts share the query's admission and budget.

Conditions such as `b.t <= p.t AND b.t > p.t - 5` give each left row a range of one
value of the right rows (`RangeTerms`). A join first tests all rows with the same key.
Once it has tested as many as it keeps, or 16 times as many if the keys have few rows, it
takes memory for an order (`RangeSearch`). A key gets one when that costs less than the
tests of its rows so far: one thread puts its rows in the order of the value, and from
then on a binary search finds the range. So keys with few rows, or few that ask for them,
cost nothing, and no estimate is needed. The others go on testing rows while one thread
sorts, and turn to the order in the middle of a row. A key with more than 65,536 rows is
the exception. Its tests would be a waste, so the contexts that need it wait. If a range
begins in one column and ends in another, the order is that of the begins, and the
latest end so far, which never falls, tells where the search can start.

Whether a query fails must not depend on when a key gets its order. An error in one
condition does not count for a pair that another one drops, so the search can leave out
such pairs. Where a bound cannot be computed, all rows are tested as before. In two cases
a join does not search at all: if it could use one half of a `BETWEEN` and the other half
can fail, since a `BETWEEN` fails also if one half is false, and if a semi or anti join
has another condition that can fail, since it leaves a row at its first match.

The order and the bounds of the left rows are spare memory. The order takes at most a
quarter of what is free, and when the query runs out, `GiveBack` frees both at once, also
while a left row is in the middle of its range. That row then goes through all rows of
its key and leaves out what it had. Joins on disk do not search.

A join on disk finishes one partition after the other, so its rows come out in
another order. A plan can ask for the order of the left rows
(`JoinPlan::keeps_order`). If the next stage looks at the order too, each left row
gets its place as a number before it goes to disk, and `RestoredOrder` merges the
partitions by it. The result then goes to disk once more, unless it fits into a
small part of the memory. A grouping looks at the order too if it takes the first or
last of rows that tie. SQL does not ask for this: there a join promises no order.
A downstream limit stops the stages in its own input subtree.

`count(DISTINCT x)` without a key has one set of values, and with a key of 64 bits one set
of pairs of key and `x`. A small set is a table in each context. Once one of these has more
than 8,192 rows, all move to `DistinctParts`, where a hash divides them into partitions. A
context sends each partition its rows in blocks, and the blocks wait there. From time to
time a context makes a pass: it adds the rows that the partition keeps to a lookup, adds
those that wait, and keeps the new ones. The lookup stays with the context and serves one
partition after the other, so it fits into the cache. A table of its own for each partition
took two to three times the memory, and to let it grow took longer than all the rest.

A pass is worth it only if it finds repeats, about as many as there are different rows.
Nobody knows that before, but the hash divides the rows evenly. So one partition in 32 is a
scout that makes its passes early, and the others go by what it finds. If nearly all rows
differ, they wait until the input ends, and then each of them goes into a lookup once. From a
file or a table with a dictionary, a context takes the text of an entry only the first time.

A context puts texts one after the other into large blocks, whatever their partition, and a
pass moves only those that are new. At the end their number is enough, so nothing moves. A
block has texts of many partitions and is free only when all of them have made a pass. So the
first partition that is due begins a round for all. Texts take far more memory than numbers,
so the longer they are, the fewer repeats it takes for a pass.

Sets that can go to disk ask for memory before they grow (`GrowthRoom`), and an eighth of the
limit stays free to write them. So a count that fits stays in memory. For texts this works
because a slice of rows for a context never has more of them than a sixteenth of its share.
When those that wait take a quarter of what is free, a few rows are enough for a pass. Some
sets of texts do not ask and go to disk once they have a quarter of the limit: if the texts
are computed or have a key beside them, and with less than 16 MiB for each context. The same
holds once a single text is longer than a slice may be, because then there has to be room for
the next one.

For a count beside other keys or aggregates there are two ways. A grouping with
`count(DISTINCT x)` and other aggregates runs in one step, with a set of
values for each group, or in two: by the keys and `x` first, and then by the keys
(`distinct_steps.h`). With many groups two steps take a fraction of the time, and with few
they take longer. Only for whole numbers can the statistics of a file tell that there are
few. Otherwise the query reads a few thousand rows from four to eight places when it
starts, compares the number of groups in half of them with that in all, and prepares its
pipelines after that (`group_look.h`). If there is a filter, it counts what that leaves
first, because with few rows neither way takes long. This is not a part of planning. A look takes
threads and memory, and while the application plans a query, these can belong to another
one whose rows it has not taken yet. No query may fail on account of this choice. A look
reads rows that the query may never get to, so an error in it only means that nothing is
known. Without a directory for the disk, half of the memory limit has to be enough for two
steps even if no two rows are alike and the filter keeps all rows that the statistics leave.
The lengths of the keys, and of texts in `x`, `min()` and `max()`, come from the metadata of
the file or the table, because the texts that the look does not see can be longer. Nobody
knows the length of a text that an expression makes, or that comes from a dictionary in a
file without the sizes of its texts. Beside the keys, such a text means one step.

If half of the limit may not be enough, one step can still need more than two. Each thread has
a table of its own there, so a group with many rows is in all of them, each time with a set.
What counts is the part of a thread's rows that start a group in its table. If that is two
fifths or more, two steps take a fifth to two thirds of the memory of one step, by measurement
with 2 to 128 threads. With texts in `x`, `min()` or `max()` it has to be half, and then they
take up to as much. With a third or less they can take up to four times as much.

The keys of the rows that a look reads can all differ and come again elsewhere, for instance if
each of many devices has a row for each minute. So the query looks once more, at a thousand or
more random places of 32 rows, and takes the lower of the two answers. That works only for a
table in memory: in a file it would read too much. With a filter, with nested keys, and with
texts of more than about 170 bytes for a row in `x`, `min()` and `max()` together, it stays
with one step.

Two steps must give exactly what one step gives. The sum of a part can leave 64 bits where
the whole does not, so the first step can keep it in 128 (`BoundExpr::exact_sum`). The
second one checks the whole, with the same error as in one step. An average divides the
exact sum once at the end, so that it is rounded once. Sums and averages of floating-point
numbers depend on the order of the rows and stay in one step.

A list such as `list(DISTINCT x)` or `string_agg(DISTINCT x, ',')` always takes the two steps,
whatever the number of groups, because one step keeps every row of a group until the end
(`CollectsEachOnce`). The first step leaves one row for each value, and the second one collects
these. What makes the list then need not look for equal values again, if it takes `x` itself.
Something made of `x`, as in `count(DISTINCT x), list(DISTINCT x % 2)`, can be the same for two
of them (`TakesArgument`). Without keys the two steps are a grouping by `x` and a reduction.

A list stays in one step if it needs more than `x`, such as an order or a filter by another
column, or if there is a second distinct argument beside it. The same goes for a filter, an
order or a value that differs for equal `x` (`SameForEqual`): the first step keeps one of 0.0
and -0.0, and their texts are not the same. The key itself is 0.0 for both. So the list takes
`any_value(x)` of the first step instead, which is a value that is there.

If there are very many small groups and nearly all values differ, two steps take up to a third
longer. A look at some rows, as for `count(DISTINCT x)`, could find such a query. But it can be
wrong, above all if the same rows come again further on, and then one step takes up to hundreds
of times as long. That is too much to lose for a third.

If `count(DISTINCT x)` is the only aggregate, one step is also faster with one key that is a
number, as long as the statistics promise no more than a group for 64 rows. Each context
adds up the pairs of all partitions that it finishes in one table. With more groups, the
tables of all contexts have most of them, and to put these together takes longer than two
steps. Then the first step makes the pairs of keys and `x`
distinct. There are two ways to divide them into partitions, and a sample chooses. If at least
a tenth of its pairs have a key that no other pair has, there are many keys. Then the keys
alone choose the partition of a pair (`RadixGroupState::DivideByPrefix`), each partition counts
its pairs for good, and the second step passes the counts on. Else the whole pair chooses the
partition, its rows wait until the input ends if there is memory for them, and the second step
adds up what the partitions have counted for each key.

If the keys choose, a key with very many pairs would keep one context busy while the others
wait. Its partition is crowded: from then on its rows go to further partitions, which all
columns of the pair choose. Then a pair can be in both. So at the end all contexts look up the
pairs of the crowded partitions in the further ones, and those that are there too count only
there. That copies no pair, which matters if the keys are long texts. Then the counts of both
are added up. A key can become frequent at any time, so this does not rely on the sample.
Without memory for the counts, the pairs go on to the second step, which then counts them.

If the keys choose and only the keys with the most different `x` are wanted, as in
`ORDER BY count(DISTINCT x) DESC LIMIT 10`, the rows wait until the input ends if there is
memory for them. A key cannot have more values than rows. So each partition first counts the
rows of each key, and makes groups only for those with the most
(`RadixGroupState::GroupTheBestPrefixes`). That gives it ten keys and the number of values of
each. Another key can only win if it has more rows than the last of the ten has values. Those
that do have their turn in a second round, and nobody else can win then. With a second sort
key, as many rows are enough. The best of one partition spare the others work, too. Where
every key has as many rows, a partition sees that from the counts and makes all groups. A key
with very many rows ends the waiting, so that its partition can become crowded.

With two or three different arguments of `count(DISTINCT)`, each gets a grouping of its own
in two steps, and an inner join by the keys puts them together (`distinct_join.h`). All
other aggregates are in the first grouping. Every grouping has every group, because none
of them leaves out rows, so each row of the join has one partner. A NULL key gets a value
that stands for it, and a second join key that says so. This is the last change of a plan,
after the look, so nothing that reasons about joins sees one that nobody has written. The
input is read once for each argument. So it has to be a file or a table, and the keys and
the columns of the filters may have 16 bytes for each row in a file. Under a `LIMIT`
without an order there is one step, because it ends after a few groups.

`Limit(uint64_t rows)` / Python `limit(n)` is an ordered stage boundary. Later
filters/projections/reductions bind to its output, and cannot move ahead of it.
The quota applies after upstream filtering, in source order; grouping retains
its unspecified output order. A projection right before a limit is computed after
it, for the rows that are left, so an error in another row is not reported. One before a
sort with a limit is computed after both, except for the sort keys. Python accepts nonnegative integers through
UINT64_MAX, rejects bool/non-integers, and rejects negative or oversized values.
Zero validates the full bound plan but skips all preceding execution, source
claims and data pulls. Downstream reductions still see empty input normally.

A limit counts rows at its serialized ordered-output boundary, slicing the
final batch without mutating shared storage. Reaching its quota stops preceding
stages and discards unpublished output. It does not cancel the query: downstream
work and normal result delivery continue. Accepted CPU/I/O tasks drain before
completion. A claimed foreign source may receive RequestCancel to release an
outstanding read; only its resulting Cancelled exception is suppressed during
this successful upstream stop. Other accepted-work failures retain the shared
first-error policy. C Stream has no interruption callback: an in-flight foreign
get_next must return before drain can finish, as for explicit cancellation.
A sink that writes a file therefore starts its last step, which puts the file in
place, with `QueryState::StartPublish`. It runs once no other task of the query
runs or is ready to, so a query that reports an error has not replaced a file.
Only putting the file in place has to wait. A writer that has long work left at
the end, such as encoding its last rows, does that before, with `StartIO`.

Keep decode batch size, kernel vector size and scheduling quantum independent.
Start from the qualified 32K-row research setting, then measure their effects
separately. A row budget cannot bound the duration of a large decompression call;
report cancellation and short-query latency on those cases too.

`Sort(std::vector<SortKey>)` / Python `sort(*by, descending=False,
nulls_first=False)` freezes the preceding stage and orders its output by named
columns. Keys compare lexicographically in their declared direction. Null
placement is independent of direction. Equal keys preserve incoming row order,
while an earlier grouping still has unspecified tie order. Python accepts a bool
for all directions or a sequence of bools matching the key count. Binding
rejects empty or unknown keys and invalid direction arguments before pulling
input.

The first implementation covers the existing int64, boolean, Date32, and
decimal128 types. A single context retains sealed input batches and budgeted row
indexes. Each sorting invocation orders one run of at most 2048 rows or merges
at most 32K rows, then returns Ready so the runtime can rotate queries. Merge
cursors survive between invocations. The second index reserves capacity without
initializing all rows in one invocation. Canonical output arrives in batches of
at most 32K rows. Both indexes, descriptors, and engine-owned buffers share Q
with the upstream and downstream stages. Foreign buffers keep their usual
borrowed-input accounting. Sorting needs all input before output and raises
ResourceLimit on working-budget exhaustion. With an immediately following
positive limit k, a heap retains the best k row references and their backing
batches. That is one heap for k up to 2048, or one for each context for k up to
8192. A larger k uses the ordinary sort, which emits at most k rows. Once it has
4k rows, it takes a sorted sample and picks a row that a little more than k rows
should sort before. It counts them. If they are at least k, neither that row nor
any after it can be in the result, so the row becomes the bound. The scan and the
intake of the sort drop what does not sort before it. The search is repeated each
time the rows have doubled, and with half as many rows when a third of Q is in
use. Rows that the sort already has are dropped once nine in ten of them go, or
one in four when memory is short. Input ordinals break ties.
Each invocation removes at most 2048 rows from the final heap. A zero limit
validates the plan and skips the input. Output uses the ordinary channel,
handoff, first-error, and drain contracts. The output mutex protects
publication. Materialization and retained-input cleanup happen outside the
output mutex, because foreign array release callbacks and exported-buffer
accounting can re-enter cancellation synchronously. The same holds for rows that
a limit drops and for the build side of a finished join. Publication rechecks failure
after cleanup, and the EOF wake also runs unlocked. Sort comparisons check
cancellation every 4096 comparisons, and each invocation checks cancellation
before doing more work. Parallel and external sorting require separate workload evidence. No sort
performance target is claimed here.

With a spill directory, a sort stays in memory as long as its rows fit. It knows
what it takes to order them: 32 bytes for each. While it uses less than a third of
Q, there is nothing to decide. After that it takes more rows only if that and a
reserve are free. The reserve is 16 MiB for each context, or Q/16, or twice the
most that the stages below have taken so far, whichever is largest. It takes the
memory for its index while the rows come in, so that a scan does not count on it.
What is missing then, the sorts and joins of a query add up (`BudgetState::will_need`).
Once any stage of the query has written to disk, a third of Q is the limit again.

A sort with a limit has few rows, but the pages of the scan below it can take more than
that third all the time. So it goes to disk only if that frees more than an eighth of what
is free already. For this it counts whole allocations, because a few rows can keep a large
page in memory. If that eighth is less than 2 MiB, the third decides alone. With k up to
16384, such a sort first looks for a bound and drops the rows after it. If that does not
help, it goes on with a heap.

A stage above can need the memory while the sort still has all its rows, and it
does not ask before: a list that is full asks for twice its size at once. So
before each batch of output the sort looks whether twice what the query has taken
since the first one is still free. If not, it writes the rows that are left as one
run and reads that. A sort that never had more than a third of Q does not do that.
A run takes the memory to order it in one step, and if there is not enough, a part
of the rows goes first.

A sort that just misses its memory writes only the rows that come last in the
order. When the memory gets short for the first time, it takes a row from a sample
as a bound, like one with a large limit does. All contexts divide the batches there:
the rows after the bound go to disk, and the others stay. Later batches are divided
in the same way. At the end the rows in memory go out as if nothing was on disk, and
the files follow. So these rows can still go to disk too while they go out. If the
memory gets short once more and few rows after the bound are there, the sort writes
all rows. It keeps half of them at first. But if the source says how many rows will
come (`OutputState::all_rows`), it keeps as many as will fit, and with more than twice
as many it does not divide them at all. A sort with a limit does not do this, nor one
with rows of a table, which take no memory of the query.

A merge compares rows by a 64-bit word for each of their first four keys
(`KeyWords`), whose order is that of the keys. It makes the words only for the row
that is next in each run, so they need no memory. If two words are equal and can
stand for different keys, as with long texts, it compares the values.

Several contexts do the last merge (`MergeParts`). When a sort writes a run, it
notes the place of each block and the keys of its first row. Some of these rows
are borders, which divide all runs into parts. The order of the rows is total: rows
with equal keys follow their place in the input. So a part has a bounded number of
blocks whatever the values are, except for texts with the same first 256 bytes. A
block in which a border lies is read twice. The
parts go out in their order, and those that are ready too early wait in memory, up
to a limit. All of this takes at most Q/4, because the stages above need room for
the rows as well. If memory is refused, the later parts give theirs back and fewer
contexts go on. One context merges at most 16 runs at once, several up to 64.

Several contexts also make a run. They order its rows together. Then each takes
the next stretch of them (`RunWriter`), copies the rows, makes the bytes of a block
and writes these behind what the others have written so far. So the blocks of a run
lie in the file in any order, and the list of blocks says which comes first. The
stages below the sort go on meanwhile. So only as many contexts write as fit into
what is free without the bytes that these stages may ask for again. A context that
is refused memory leaves the rest of its stretch to the others. The last one can
write a block without a copy of its bytes.

With less than 8 MiB a block has to be shorter than 256 KiB, and every kilobyte
counts. There one context writes and merges, and no blocks are noted.

16 runs of a level share a file, because a process may have only a few hundred
files open. A merge takes that many of them at once, so the disk gets the space
back when it ends.

A hash join with a spill directory decides once it has all rows of its build side.
Until then these can go to disk at any time, so it only looks whether the answer
is already clear. It leaves out what the stages below hold, because a sort, for example,
lets go of its rows with the last one. After the decision nothing of the join can go
to disk, and it keeps the build side until its end. So it leaves half of Q to the
others, and its index takes at most half of what is free. If other joins or sorts
have claimed memory, that has to fit as well, with Q/8 beside it. For a single
integer key the size of the index is computed from its arrays. All other keys count
56 bytes for each row.

An explicit `Runtime` owns CPU and I/O capacity, memory admission, and query
rotation. Sources and functions of the application can wait without end, so they run
on [threads of their own](../runtime.md#threads-for-code-that-waits) and not on those.
Sessions share a caller-supplied runtime. Creating a session does not
create a pool or arena. Closing a session cancels and drains its queries without
closing other sessions. Closing the runtime drains all of them. Separate explicitly created runtimes have independent limits and no
cross-runtime fairness guarantee. Their configured capacities can add. The C++ core has no hidden process-wide
singleton and keeps explicit `RuntimeOptions{}` defaults (`1` CPU thread, `1`
I/O thread, `512 MiB` memory), with `RuntimeOptions::HostDefaults()`,
`DefaultIoThreads()` and `DefaultQueryMemoryLimit()` available as opt-in
helpers. On top of those explicit primitives, the Python package exposes a
lazily initialized process-default `Runtime` (using `HostDefaults()` and
optional `QUIXOTE_*` environment overrides) and process-default `Session`,
cleaned up on interpreter exit and reset in forked children. The exit also
cancels the queries of all other runtimes, because no engine thread can enter
Python once it shuts down (`python/bindings/gil.h`). Calling
`qe.Session()` without a runtime attaches a fresh isolated catalog to that
shared default runtime rather than spawning another thread pool.

Between admission and execution, define only nonblocking task submission,
capacity reporting, and external-thread drain. A submission is either rejected
without running or accepted and settled exactly once. Cancellation cannot drop
an accepted task without settling its completion. Tasks do not wait for
children. The engine owns futures, readiness, cancellation, fairness, and byte
admission. Keep this contract free of TBB types and worker indices. Implement a
plain fixed thread pool and a TBB backend as measured alternatives. The plain pool is the initial default. TBB selection stays explicit until it
earns a default change.

The cancel hook of a query and its final cleanup can need the query's locks, and
they can call the host. So they run only where the thread holds no lock of the engine or
of the host: after a task, or when a thread of the host cancels or closes something
(`Pump`). A wake, an I/O start, a new query and a free can come under a lock. They only
admit queries and start tasks (`PumpTasks`). The same goes for a call or a destructor that
stops a query on a worker, or in a cancel hook or a cleanup, which can also run on a thread
of the host. If a hook or a cleanup is due then, the body of a CPU task leaves it to its
end, which comes after the current turn. Any other thread gives it to a free worker, because
the code of the host around it can go on for long and even wait for what the cancel ends. If
no worker is free, the next CPU task that ends a turn makes room, or the next I/O task that
ends. A worker counts as busy while it runs a hook or a cleanup.

Blocking collection requires a caller outside that runtime's workers. Reject
`Collect()` from an imported producer before submitting or consuming its child
query. A worker also cannot take output from a collection started elsewhere, and
the external consumer must still be able to finish it after that rejection.
Creating a stream remains nonblocking.

A destructor of a stream, a session or a runtime cancels its queries. It waits for
them only if its thread may: not on a worker, and not in a cancel hook or a cleanup. A
runtime cannot join the thread that destroys it, so another thread closes it then. An
explicit wait in such a place is an error.

`cpu_threads=N` bounds simultaneously executing engine CPU tasks in one runtime,
including decode, decompression, and operator work, excluding I/O workers and
the caller. No caller executes CPU work while waiting. The TBB backend uses
`task_arena(N, 0)`, preserving the research adapter's zero reserved external
slots (`experiments/tbb_executor.h:28–33`), and no external caller enters it.
It must preserve this bound for child work too. A plain pool has N workers.
Neither configuration caps the host's other work or TBB's process-wide threads.
The arena does not promise N physical TBB workers, because the loaded runtime's
global limit can reduce actual concurrency. Qualification records detected
default concurrency and the active global limit, and measures actual
enqueued-task concurrency before interpreting worker-count comparisons.

Blocking storage work uses a separately bounded I/O facility. A read of a file
ends, so the execution context that starts it waits for it. A read of a stream or
a call of a host function can take forever and belongs to no context: a context
can hold rows that are ready, and no other one can hand them on. Decompression,
decoding and operators share the CPU capacity. If a scan has too few independent
row groups, bounded column fan-out is a later experiment, charged to that same
capacity. Worker-local TBB spawning is a separate experiment against the same
plain pool and all-enqueue controls. Host-supplied runtime configuration must not
alter process-global TBB settings. An arena limit is not a hard process-wide
thread or CPU limit; oneTBB documents arena and global controls separately.
([Arena](https://uxlfoundation.github.io/oneTBB/main/specification/source/task_scheduler/task_arena/task_arena_cls.html),
[global control](https://uxlfoundation.github.io/oneTBB/main/reference/source/task_scheduler/scheduling_controls/global_control_cls.html).)

Inside a pipeline, use lightweight typed views backed by an explicit owner.
Start with flat buffers, validity bits and a selection vector. Add constant and
dictionary representations only with corresponding kernels. Avoid constructing
an Arrow array or scalar object at each operator boundary. Retain coarse shared
ownership where independent consumers need it; no new intrusive pointer scheme
or general allocator is justified by current measurements.

A text column in a stored table is always text. If its rows came with a dictionary,
from a Parquet file, an Arrow table or another stored table, it also says which entry
each row has (`TextEntries`). The statement that makes the table takes these numbers
from its scans and joins as a grouping does, and its last step writes the texts out and
keeps the numbers beside them (`StoreTexts`). Nothing is hashed for that. Equal
dictionaries become one, and others stay apart, so a number means something only
together with its dictionary. Groupings, extremes, joins and comparisons read the
numbers where these are enough. Everything else may ignore them: slices keep them, a
column that is computed or copied has none, and none leave the engine. The one danger
is a number that does not fit its text, so builds with assertions compare both for each
batch that a query reads.

The numbers must earn their memory. `TextEntries::WorthKeeping` has the limits for a
dictionary, and all numbers and dictionaries of a table together take at most a tenth of
it, the longest texts first. Beyond that, a column keeps numbers that take at most 2/7
of its own texts and offsets: 2 bytes beside 3 characters. Without this, a table of
one or two narrow columns had no numbers, and a grouping was four times faster once it had
one more column. That is decided when the rows of a statement are all there.
Until then the numbers are memory that the query gives up before anything fails
(`BudgetState::AddSpare`). A sort writes texts only, because its rows mix dictionaries.

A sort in memory compares such texts as numbers (`TextRanks`). It puts the entries of all
dictionaries in one order first and gives each its rank among the different texts there.
So ranks of two dictionaries can be compared, and the order of the rows is that of the
texts. It does so if all rows of a key come with a dictionary, if there are 16 rows or
more for each entry, and if there is memory for it. Ranks never leave the sort: runs on
disk have texts. No row may have asked for an entry before, and one of the application can
lead out of its texts. So `EntriesAreValid` looks at all entries of a dictionary first.

A Parquet scan gives such numbers to a grouping, and to a sort that keeps all of its rows
(`OutputState::sorts_all`). Each part of a file that a context reads has a dictionary of
its own. In a sort it stays until the rows have gone out, so there can be as many as there
are parts. The reader decides for each batch (`ColumnReader::PaysCoded`): for a sort, the
dictionary and 4 bytes for each row may not be more than the texts of that part with their
offsets. A sort with a limit gets texts, as its few rows could keep all dictionaries.
What goes to disk or to the caller has its texts.

A scan can compute a function of a text once for each entry of its dictionary
(`ReadEntryValues`). A query that groups by `upper(t)` then asks the scan for one more
column. It has the numbers of `t` and a dictionary of its own, or plain values for a
function such as `length(t)`, so no step behind the scan knows of it. So far only Arrow
tables do this. The allowed functions are in a list, because a value has to be the same
for the same text at any time. An expression that can make a text more than 16 times as
long, or 1 KiB longer, is left to the query. The values for all entries are made when
enough rows want them, and if all that a scan has made take at most a sixteenth of the
memory limit. Until then the scan computes only what the rows of a step need, and an entry
that no row has never fails a query. Two entries can get the same value, as `A` and `a`
do from `lower`. So different numbers can stand for equal texts. Every step that reads
numbers has to look at the texts of the entries, or to check the dictionary for equal
ones first, as `DictCanonicalizer` does.

Parquet page views retain their backing allocation. A refill may reclaim that
allocation only when it has one owner, belongs to the same active query budget,
has sufficient capacity and has never been exported. Reclamation consumes the
old view; the full capacity stays charged even when the new readable window is
smaller. Shared, foreign and caller-held storage stays immutable. Refills expose
only bytes actually read, never unused capacity. Exported results remain valid
after later refills and after the query and stream are closed.

## Resource limits and completion

Each execution may supply its own `memory_limit` to `collect()` or `stream()`;
the session supplies a default. Reserve its working grant atomically before
starting the query. Small queries need not reserve the long query's budget. Admit the
oldest queued request that fits current free capacity, allowing small reservations
to bypass an infeasible head. CPU rotation is fair among admitted queries; this
initial admission policy does not promise starvation freedom for a large queued
request under a continuous stream of smaller requests. Measure that tradeoff.

Let R be the runtime admission limit, H the unique allocation bytes handed to
result consumers, A the sum of active query reservations, and Q a new query's
positive budget. G is its certified working grant, or Q without a certificate.
A is reserved capacity, not measured live bytes. Each query's
working allocations, including queued but undelivered output, must fit its Q.
Apply these rules atomically at submission and whenever reservations/results change:

- If Q > R, fail immediately with a query-budget `ResourceLimit` error.
- If Q > max(0, R - H), fail immediately with a held-results `ResourceLimit` diagnostic
  reporting Q, H and R. Waiting would require an external owner to release data.
- Otherwise, if A + G > R - H, queue it for active work to release capacity.
- Otherwise the request is eligible in oldest-fitting order. Recheck waiters on
  every handoff, release and query completion, failing requests that become
  infeasible alongside H. Saturate free-capacity arithmetic rather than underflow.

Before admission, an implementation may certify G below Q using immutable plan
and file metadata, without reading payloads. Include all charged startup storage:
execution contexts, pipeline allocation and shared ownership, local and ordered
slots, scan vectors, plus every execution and finalization allocation. After
preparation it may further reduce an active reservation with a conservative bound
on remaining allocations, added to bytes already in use. Total-limit and
held-result failure checks still use the caller's Q. Unknown or overflowing bounds
retain Q. A smaller reservation
does not change Q, permit waiting allocations or establish a peak-memory saving.
An allocation exceeding a prepared bound while fitting Q is an Internal engine
error. Exceeding Q remains ResourceLimit. The allocator enforces both limits.
Include capacity growth, overlapping input leases, scratch, retained output, and
finalization in the bound. Uncompressed Parquet column ranges may certify scalar reductions. Compressed
length alone cannot certify decoded pages. Grouping
and escaping projection output need their own complete bounds.

**A request that does not fit first tries with a small part.** Most small queries need far less than Q, but
only a run can tell. So if its whole reservation is not free, a query begins with max(R/256, 1 MiB) and runs a
pipeline of its own whose output nobody sees (`src/small_start.h`). If that comes to its end, its rows are the
result.

- An allocation beyond the small part does not wait. All contexts leave, everything that the query has is freed, and it
  waits for its whole reservation at its old place in the queue. Then it runs the real pipeline, which was
  prepared at submission and has not been touched. A query that waits holds nothing, so two that want all of R take turns.
- It gets the whole reservation at the moment when it would have got it without this, also if the small pipeline
  still runs then. If that one has as many contexts as the real one, it goes on with the whole. That is so from R/256 = 2 MiB
  for each context on. Otherwise, and for a stream, which would have to keep all rows before the first, the real
  one begins. So nothing is later than without a small start, and only work is lost that would not have been done yet.
- **The rule: at any time, exactly those requests hold their whole reservation that would hold it without small parts,** apart
  from the one step that it takes to stop. Two things make it hold. First, whoever would fit if the small parts were not there makes
  them stop, the youngest first: a request of any age, one that tries itself, and a stream that wants back what it has lent. A stream
  that can only get a part of that makes all of them stop. Second, until they have stopped, nobody behind that one gets any memory.
  Who may begin with a small part is a question of its own, below. Its answer can make a request wait until it may try, but it never
  takes memory from anybody.
  Check each change here against this rule. `SmallPartsDelayNobody` in `tests/native/small_start_test.cc` does: it plays random
  histories in two runtimes, one without small parts, and compares after each step who has how much.
- Rows that are there are the caller's: they count in H from then on, in a table and in a stream, also before the caller comes for them.
  So the request can end, and does not wait for its caller.
- One that tries still wants its whole reservation, so no budget grows meanwhile.
- Those that try get a quarter of the CPU threads first, and beyond that what nobody else wants (`RuntimeState::NextWithWork`). Up to 15
  of them can run beside three large requests. With the same turns for each, the large ones would take three times as long.
- A request whose estimated work (`src/query_work.h`) is more than half a second of one thread does not try, but waits at once. Large
  groupings and joins nearly always need their whole reservation, and trying in vain cost them a tenth more processor time. The estimate
  is made only then, so a request that finds its memory free does not pay for it. One whose work nobody knows tries.
- **Requests with the default Q leave R/64 free, room for four small parts,** while one of them runs that ends by itself (`RuntimeState::LeavesLocked`).
  So three of them run side by side and the fourth waits, or tries. Otherwise four of them would take all of R, and small ones would wait
  again. They had to wait like that before too, if callers held anything at all. This cannot keep anybody waiting for ever: whoever waits
  for this waits for a request that is no stream and calls no application code. With a Q that somebody has set, as many run as fit.
  A little less than R/4 for each would let four run, but then a query that needs nearly all of a quarter would fail or go to disk.
- All small parts together are at most R/16 less one of them. So the next large one still
  fits beside what callers hold, up to one small part. Otherwise a small one would have to stop for a few bytes each time a large one
  begins, and then wait behind all large ones. And a request begins with one only if the largest limit of an older request still fits
  beside them once all others have ended. So small starts never keep a large request waiting. The rows of a small stream can stay for
  ever. So one begins only if, beside what all streams can keep, there is room for the older request or stream that wants the most.
  That includes requests that still try with a small part.
- Whoever asks how much memory is free hears of the whole. Otherwise a step would go to disk, or choose a plan for little memory.
- A query must be able to run twice. So this is not for queries that call the application, read a source that can be read only once, or
  write their rows to a file or a stored table while they run, nor for those with a profile, which shows a single run. `UPDATE`, `DELETE`
  and `MERGE` first collect their rows and change nothing before, so that part of them can begin like this.

On a successful stream pull, atomically transfer the delivered allocation's
charge from that query's working bytes to H. Its active reservation, Q or a
certified prepared bound, stays in A for continued work, unless it is idle. Transfer only
independently owned, export-ready storage. Count full retained allocations once
across aliases and slices, and materialize if output shares mutable working
storage. The query can reuse its freed working capacity immediately, without
waiting for the caller to release earlier batches. Consumer backpressure is
waiting for the next pull from a bounded queue, never for exported-buffer
release.

**Who does nothing keeps only what it uses.** A stream is idle when no context has anything to do
and nobody reads: its output is full, and its reader may never come back. If a request does not fit,
idle streams return their unused reservation, no more of them than it takes, and none if that is not
enough. So a stream alone keeps its reservation.

- A stream takes the whole back before a context of it runs again. Finished batches are delivered without
  that. It waits for active queries and comes before queued ones.
- A new stream must leave room for the largest amount that one idle stream has to take back, unless the two
  can never fit together. So a stream can go on, whatever was started after it, unless several of them begin
  with little and keep much later. To count what they may keep later would admit no more of them than
  without this. Queries that end by themselves need not leave that room.
- If all other reservations belong to idle streams and the whole is still not free, the stream goes on with what
  is there. An allocation beyond that takes more as soon as it is free, or fails with `ResourceLimit`.
- The thread that waits cannot read at the same time. So streams that it has read last are idle at once, and
  those of other threads after 30 seconds without a read. Their readers can come back before, and a stream can
  then need its whole reservation, for example for the later part of a `UNION ALL`. If more of them had begun than fit, one could
  fail that would only have waited otherwise. So threads with a stream each are admitted as if nothing was returned.
- Of several streams that want to go on, each that fits does. Only if none of the others runs or will be read does the oldest
  go on with what is there.
- If only readers can free memory and none has read for 30 seconds, a queued request fails with `ResourceLimit` and
  names the open results. It never waits for ever. The thread that waits looks at both times, so there is no timer.

**H + A may exceed R after streaming handoffs, and H itself may exceed R.**
`Runtime.memory_limit` governs admission and active working reservations, not a
hard cap on caller-retained output or total process memory. Already admitted
queries retain their working budgets. Rising H blocks new admission, not their
progress. Decrement H only when the last allocation owner releases it. Thus
`list(q.stream())` or `read_all()` can retain output larger than Q or R,
provided the working set fits Q and physical memory is available.

Thus `r1 = q1.collect(); r2 = q2.collect()` cannot wait for `r1` to go out of
scope. For R=512 MiB, H=256 MiB, and Q=384 MiB, the second call fails
immediately, with both `r1` and the runtime still usable. The caller can release
results or lower the next query's budget and retry. In a multithreaded host,
another thread may release results just after this error. The caller may retry
after coordinating that release, using its own deadline and backoff. There is no
implicit retry or opt-in wait policy in the first version.

An admitted query reserves input, scratch and output within its own budget.
If irreversible state growth (for example a hash table or `collect()` output)
would exceed that budget, fail **the requesting query** with `ResourceLimit`.
Do not wait for another query, raise a limit that somebody has set or select a victim.
Transient waits for an in-flight read or the next consumer pull are allowed only
when progress needs no additional unavailable working capacity. Reserve a context's
minimum progress capacity before starting it; otherwise fail the request.

If nobody has set the limit of a query, its budget is the usual quarter of R, and that can
rise (`BudgetState::AskForMore`). The query asks where a stage would go to disk, and before
an allocation would fail. It gets R/16 at a time, up to a half (`kMostSixteenths`), if no
query waits for admission, if R/4 stays unreserved after that, and if the system says that
beside all that this runtime has promised, the memory is there for this step and for three
times R/4. So a second and a third query begin as if the first had not grown.

The three quarters are for other processes, which do not know of each other: what one was
promised shows only when it uses it. By default four queries together have 80 % of the
machine, in one process or in four. So a query gets more only if it can be alone on the
machine, and less than a half if other programs use much memory. What a query uses is never taken back,
because a stage that has decided to stay in memory cannot always go to disk later. That is
why a query that runs code of the application gets no more: the code can start another query and wait for it.
A stream can stay open for ever, but an idle one returns what it does not use. It can still use all of
it, so it gets up to 7/16, and each step must leave R/4 for the next query, R/16 for what callers hold,
and all that idle streams have lent. So however streams grow, a further query finds its R/4, and an idle stream gets
back what it was promised. Whatever is chosen when the pipeline is prepared goes by the first budget.

Track compressed input, decoded pages, scratch, blocking-operator state, queued
output and prepared writer pages separately. Spilling comes later.

A scan context lazily allocates one budgeted Zstd decoder workspace when needed
and reuses it across its sequential columns and row groups. Decoder scratch is
private working storage; it is never exported with a result page.

Each reader of a Parquet scan holds the pages and values of its part. Before it
takes the next part, it compares what the footer says about its size with the
memory that is free and that the running readers will still take. One reader
always goes on. The others ask before they take a part and not after it, because
a stage in row order waits for the next part.

Track engine-owned allocations separately from externally owned imported
buffers and result buffers retained by the caller. A result's owner and accounting
must survive query teardown; completed-query budgets must not leave exported
arrays pointing into a freed arena. Budgeted engine bytes do not imply a bound
on allocator retention, external producers or total RSS. `collect()` materializes within Q and transfers its output to H when returning,
releasing its reservation in the same update. It must not evade Q by internally
exporting batches early. Streaming bounds working memory while transferring
delivered output to H. At EOF, failure, or close, drain and release the stream's reservation and
undelivered buffers. Previously delivered batches remain valid. Report imported bytes and third-party metadata allocations separately.
The initial Thrift parser's ordinary allocations sit outside the aligned-buffer
budget and retain explicit parsing size limits.

Cancellation stops new admission and allows outstanding operations to settle.
Do not free context state before callbacks and tasks are drained. Catch failures
at task and foreign-interface boundaries and preserve the first useful error.
Blocking callbacks supplied by external stream producers are not inherently
interruptible; closing an import cannot promise to preempt such a callback.
Slow sinks must suspend production without accumulating an unbounded backlog.

### Memory kept between queries

A runtime keeps freed memory K for its next requests, so that the kernel need not
clear and map the same pages again (`src/page_heap.h`). K is outside the rules
above. A, G and Q never contain it, so no query fails, waits or spills because
memory is kept. Instead K yields: before a thread uses the memory that it takes,
enough of K goes back to the system that used, held and kept memory fit into R
together. Used and held memory can exceed R on their own while a result streams,
and then nothing stays kept.
K is also at most a quarter of R and at most 8 GiB by default, however small R is.
Each part of K belongs to a thread and notes the least that it had left over since it was
last asked, twice a second. What was left over for ten seconds goes back while queries run.
If nothing runs, all of K goes back after two seconds. Two seconds would be too short for
the first case: a large query that comes every three seconds would fetch all of its pages
from the system each time, which takes a fifth more CPU time.

K also yields to other processes. Twice a second a runtime asks how much memory the system
has left. It asks again once queries have freed half of what was left beyond K, and at least
64 MiB. In between it does not ask, because an answer can take milliseconds: for a group with
a limit the kernel first adds up the counts of all processors. If less is left than K, half of
the difference goes back. Then both are equal, and several processes that do the same share
what is left. The pages of files count as free, in a container too, because the system drops
them if it needs room. Asking glibc for its freed memory as well did not help.

A thread that takes memory adds it to the used bytes, and compares the sum that
this addition returned with R before it goes on. It does so also if the memory
came from K. So of many threads the last one to add sees what all others have
added, and once each has gone on the three fit. For a moment the counters can show
more: another thread has added its bytes but has not gone on, or a block that is
being freed counts twice. A thread that frees a block adds it to K before it takes
it off the used or held bytes, and compares the sum afterwards. Pages count as
kept until the system has them. Who needs room waits for pages that others are
giving back.

Requests from 64 KiB come from one reserved range of addresses. Freed space joins
its neighbours and serves requests of any size, the best fit first. Keeping whole
blocks by size does not work: blocks of one query rarely fit the next.

The range is divided into parts, each with a lock: twice as many as the runtime
has CPU threads, rounded up to a power of two, and at most 128. A thread always
asks the same part. Requests below 1 MiB get kept
memory from there or fresh pages, and never memory from another part. An earlier
version looked in all parts. The buffers of a scan then went round between the
threads: each used 9 MiB in turn where 1.4 MiB were in use, and TPC-H Q6 at 64
threads took 12 to 22% more user cycles for the same instructions. Larger
requests, such as the tables of a grouping, take kept memory wherever it is,
because the threads that need them change from query to query.

The heap also changes what the C library does with everything else. glibc returns
the free end of its own memory beyond a limit that starts at 128 KiB, and raises
the limit when a large block is freed. The engine's blocks used to do that by the
way. With the heap glibc never sees them, so it returned what the planner had
freed, and the next query mapped it again on one thread: 4.5 MiB and 3 to 5 ms for
the footer of a Parquet file with 915 row groups. The heap therefore allocates and
frees one block of 4 MiB when it is made. It sets no option of the C library, and a
limit that the program has set stays as it is.

All of K goes back when the runtime closes, and after two to two and a half
seconds without a request. A thread that watches for this runs only while
something is kept, and has ended when `Close()` returns. After a fork the
child's copy takes no lock, gives nothing back and leaves its lists alone, since
another thread may have been changing them.

With a limit of zero the heap still serves the queries: without it, glibc would
keep what they free, and a process became larger with zero than by default. While
queries run, K is then at most 4 MiB for each thread, and the last query that ends
gives all of it back before its caller goes on. To give back each block at once
made a short join take three times as long as by default. This way it takes twice
as long.

Under the address sanitizer nothing is kept by default, so that the C++ allocator
can hold freed blocks back and find a use after free. The heap's own tests switch
it on there. Kept pages, and a page behind each block, are then forbidden to
touch. Only Linux with 4 KiB pages keeps memory so far. Other systems use the C++
allocator as before. So do processes with a limit on their address space, and
systems that count reserved addresses as used memory (`vm.overcommit_memory=2`).

## Arrow interoperability

Use nanoarrow's C core for schema parsing, array views and validation helpers,
with IPC/device extensions disabled and private symbol namespacing. Its documented
`ArrowSchemaViewInit` and `ArrowArrayViewValidate` cover work that should not be
reimplemented here. The engine still enforces its supported type subset, budget
and ownership rules. C Data supplies pointers without general allocation lengths;
validation cannot establish arbitrary producer memory safety. Select and pin a
released nanoarrow source bundle in slice 1, then exercise offset/null/release
cases against real producers before accepting it. This is a dependency selection
based on its API, not completed integration qualification.
([nanoarrow C API](https://arrow.apache.org/nanoarrow/latest/reference/c.html),
[build options](https://github.com/apache/arrow-nanoarrow/blob/main/CMakeLists.txt).)

Make Arrow C Data and C Stream the interchange boundary. They describe supported
data and lifetime transfer without requiring the engine to adopt Arrow C++'s
object hierarchy. The official C++ bridge already exposes
`ExportRecordBatch`, `ImportRecordBatch`, `ExportRecordBatchReader` and
`ImportRecordBatchReader`. The optional adapter can use those functions to feed
the engine from existing Arrow applications and expose engine output to Acero.
([C++ bridge](https://arrow.apache.org/docs/cpp/api/c_abi.html).)

Zero-copy interchange applies to supported compatible buffers and slices.
Selection vectors, incompatible encodings or borrowed decode storage may require
materialization. Preserve schema metadata and nullability for supported fields;
reject unsupported logical or extension types rather than silently interpreting
their storage as plain numbers. Honor offsets and alignment without assuming
extra readable padding. Follow the C interface ownership and release rules.
([C Data interface](https://arrow.apache.org/docs/format/CDataInterface.html).)

C Stream is a blocking pull interface, with serialized calls unless the producer
offers a stronger contract. Keep it at the boundary; internal asynchronous
readiness uses the engine's own context protocol. Serialize imported stream
access outside CPU pipeline tasks. Export through a bounded result queue whose
consumer pulls on its own thread. Each returned array owns its lifetime
independently of the stream; successful handoff transfers its charge to H as
specified above. A slow consumer can fill the queue, but keeping earlier arrays
must not prevent the next pull from progressing.
([C Stream interface](https://arrow.apache.org/docs/format/CStreamInterface.html).)

The C++ convenience adapter is built against a supported Arrow version and
matching toolchain. C interchange does not make arbitrary C++ ABIs compatible.
Retain the target of PIC static archives and explicit transitive dependencies;
only the optional TBB backend requires shared libtbb. Qualify the installed Python
package, an executable and a shared-library consumer with the plain pool in
slice 1. Add TBB integration and its deployment checks in slice 2.

## TBB integration in slice 2

Checkpoint 6 already found 36–42% lower
eight-worker warm-file process CPU with fast leave, with small throughput changes
and a memory-scalar regression. This does not qualify the shorter page path.
Checkpoint 20 still measures 64–66% extra TBB CPU and 36–37% sampled yield leaves;
sample shares are not predicted savings. Compare both policies on that path
before attributing changes to a new task structure.

Fast leave uses `TBB_PREVIEW_PARALLEL_PHASE` at the pin
(`oneTBB/include/oneapi/tbb/detail/_config.h:555`, `task_arena.h:336–343`). Keep it
an explicitly enabled, pinned-runtime experiment. The ordinary optional backend
must also build against the stable API without that macro; fast leave is not a
required core capability or a portable ABI promise.

Slice 1 ships the plain pool with no TBB link dependency. Slice 2 adds the
backend and a development package locating an external shared runtime. Bundling
is later distribution work. Check the supported runtime and interface version
range using `TBB_runtime_version()` and `TBB_runtime_interface_version()`, which
report the loaded runtime (`oneTBB/include/oneapi/tbb/version.h:102–117`).
Accept compatible builds regardless of binary hash. Reject unsupported versions
with a diagnostic.
Record hashes for benchmark reproducibility only. In slice 2, test installed
execution, teardown and coexistence with a host's compatible TBB runtime. Preview
fast-leave experiments remain tied to their documented version requirements.

## A composable Parquet component

Separate file semantics from execution policy:

1. Parse metadata and plan required column byte ranges without scheduling work.
2. Fetch owned byte ranges through the runtime's storage interface.
3. Advance exclusive column cursors over pages, levels and values into supplied
   output storage or scoped views. A cursor owns no thread pool.
4. Let the query pipeline apply predicates and selections, delaying payload
   materialization when useful. Skipping rows may still require advancing the
   encoding or decompressing a page; do not promise arbitrary row seeking.
5. Prepare encoded/compressed output pages separately from serialized file
   offset assignment, metadata updates and footer completion. Bound prepared
   output bytes as well as input bytes.

Extract reviewed codecs, bit packing, level handling and format structures where
their dependency closure is small. Keep provenance and existing notices with
copied code. Rework control flow and ownership deliberately instead of deleting
validation to reduce source size. This includes an explicit `arrow/util` port:
`bpacking.cc` uses Arrow's dispatch framework; RLE and bit streams live there,
and `compression_zstd.cc` wraps libzstd. `parquet/decoder.cc:33–50` and
`column_reader.cc:33–48` use builders and bitmap utilities. The source inventory
above includes these surfaces; copying the `parquet/` directory alone is not the
extraction. Keep decoded and borrowed controls as ownership changes are made.

For metadata, **vendor the pin's generated `parquet_types.h/.cpp/.tcc` and the
minimal Thrift C++ compact-protocol/memory-transport sources**. The three generated files total 15,523 source
lines. Retain their generated provenance, move private symbols into the engine's
namespace and replace the small platform header dependency. The generated files
name compiler 0.23.0. Arrow's dependency recipe pins runtime 0.24.0. Pin
both inputs explicitly and test that combination. Do not regenerate
opportunistically.
Compile the required runtime sources into the private Parquet archive under a
private namespace. Do not require an external Thrift library at link or runtime.
Replace the Arrow-dependent `thrift_internal.h` wrapper with a narrow adapter
for those generated types. Preserve string/container limits and exception
translation. Footer and page-header parsing use the same supported runtime.

A handwritten Compact Protocol metadata parser is deferred: it would add another
format implementation before extraction demonstrates a benefit. Slice 3's
declared closure therefore includes vendored Thrift code, ZSTD, core allocation/executor
contracts and their actual platform dependencies, plus nanoarrow when interchange
is linked. TBB is optional. It excludes official `libarrow`, `libparquet` and
Acero only after a downstream link audit confirms that result. This is a smaller
feature surface, not a dependency-free Parquet reader.

The first extracted reader proof can match the existing required-int64 PLAIN
case. Before calling it a useful general numeric reader, add nullable int64,
dictionary/PLAIN transitions, V1/V2 pages and ZSTD. Use files produced by Arrow,
DuckDB, parquet-java/Spark and Polars, recording writer versions and options.
Include applicable `apache/parquet-testing` fixtures and `bad_data` cases at the
superproject's gitlink `56653c437c8092f704a092d0d1d4e600124cd49f`; that submodule is
currently uninitialized and is not claimed as executed coverage. Pin/download the
corpus for slice 3 and distinguish supported, unsupported and malformed fixtures.
Extend types and encodings based on real workloads. Nested reconstruction,
encryption, cloud filesystems and the full legacy compatibility
surface are later capabilities, not silent substitutions. The format's page and
encoding rules remain authoritative.
([Parquet format](https://parquet.apache.org/docs/file-format/),
[encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/).)

The first writer supports the same numeric schema subset, streaming row-group
preparation and a local-file sink. It reports success only after footer completion
and close. Define cancellation and partial-file cleanup before exposing the
Python sink. Cross-read output with official readers; do not validate it only
with our own reader. Keep writer throughput as a separate measurement from scans.

The writer has many row groups at once, so that each thread has a column to encode.
One thread at a time fills the next group from the input. Any thread takes a column
of any full group, the oldest first, and leaves the result with the group. All
columns that are ready go to the file together, in its order. So the order of the
rows, the size of the groups and the bytes do not depend on the threads.

If the plan says how many rows come at most, the writer takes no more threads than
there are columns in all of its groups. To wake 128 threads for a file with a few
rows takes several times as long as to write it.

Rows cannot be given back once the writer has them. So a further group begins only
if there is room for what all of them can need, and the stages below can still take
twice what they once had. If an encoder is refused memory, it drops its column,
later groups drop those that they have finished, and the writer goes on with one
group at a time. The query fails only if a single encoder does not get what it needs.
With one full group no more encoders than columns take turns, because each keeps
its buffers.

## Python interface

**Semantic difference from Polars:** empty or all-null sums return null here;
Polars returns zero. Document this beside `sum()` and the introductory examples,
and test it through the Python entry point. Familiar syntax is not a promise of
identical semantics. ([Polars sum](https://docs.pola.rs/api/python/stable/reference/expressions/api/polars.Expr.sum.html).)

Use familiar lazy expressions and explicit execution. Polars provides a useful
reference for composable expressions, `scan`, `filter`, `select`, `group_by`,
`agg`, `collect` and `explain`. Adopt that style with a deliberately smaller
operator surface and documented semantics, rather than promise drop-in behavior.
([Lazy API](https://docs.pola.rs/user-guide/concepts/lazy-api/),
[expressions](https://docs.pola.rs/user-guide/concepts/expressions-and-contexts/).)

Illustrative first query using the Quixote package:

```python
import quixote as qe

query = (
    qe.scan_parquet("input.parquet")
    .filter(qe.col("x") < 512)
    .select((qe.col("x") + qe.col("y")).sum().alias("total"))
)
print(query.explain())
table = query.to_arrow()
```

For resource-bounded or multi-tenant embedding, construct an explicit `Runtime`
and `Session`:

```python
import quixote as qe

with qe.Runtime(cpu_threads=8, io_threads=2,
                memory_limit="512 MiB", executor="thread_pool") as runtime:
    with qe.Session(runtime=runtime, query_memory_limit="128 MiB") as session:
        query = (
            session.scan_parquet("input.parquet")
            .filter(qe.col("x") < 512)
            .select((qe.col("x") + qe.col("y")).sum().alias("total"))
        )
        result = query.collect(memory_limit="64 MiB")
```

`Runtime()` defaults omitted capacities from `RuntimeOptions::HostDefaults()`:
available process and cgroup CPUs, `clamp(cpu_threads, 1, 8)` I/O threads, and
80% of host or cgroup memory. `Session(runtime=None, *, query_memory_limit=None)`
holds a shared reference to the supplied runtime, or to the lazily created
default runtime when omitted. When `query_memory_limit` is omitted, it defaults
to `runtime.memory_limit // 4`, matching the 4:1 ratio that keeps a nested
`collect()` admissible alongside an open `stream()`.
`collect(memory_limit=...)` and `stream(memory_limit=...)` override it per
execution. Multiple sessions can share one runtime. For streams, these limits bound working capacity and admission. Caller-retained
batches may exceed them. `collect()` must fit its whole output within its
budget. Expressions build a logical plan. The native binder checks types and
produces the executable plan once. Python does not drive each morsel. Release the GIL during native
execution. Initially support explicit columns, literals, comparison, arithmetic,
filtering, projection, sum and count, and `explain()`. `explain()` reports the
bound plan, selected columns, and physical pipeline without executing data work.
Grouped aggregation and Parquet output follow as separate complete query paths.

Provide `session.from_arrow(obj)`, `query.stream()`, `query.collect()`, and
top-level convenience functions (`qe.sql`, `qe.execute`, `qe.register`,
`qe.unregister`, `qe.tables`, `qe.from_arrow`, `qe.scan_parquet`,
`qe.scan_vortex`) backed by the lazy default session. An imported stream is consumed once. Reusable in-memory inputs retain their
owners. Streaming output is iterable and supports explicit close and context
management, with one consuming cursor. Streams and collected results expose
`__arrow_c_stream__`. Individual batches can expose `__arrow_c_array__`. Collected results own their
buffers. This uses the documented
[Arrow PyCapsule protocol](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html),
so PyArrow and Polars need not be core runtime dependencies. `Result.to_arrow()`,
`Result.to_polars()`, `Batch.to_arrow()`, `Query.to_arrow()`, and
`Query.to_polars()` import the target library on demand. On `Query`, they check
the import before executing and delegate through `collect()` so signal handling
and `ResourceLimitError` semantics stay intact. Verify actual PyArrow and Polars
interchange in the selected supported versions before advertising it.

Keep Python-facing producer calls and lifetime release in an adapter with an
explicit GIL policy; arbitrary imported callbacks must not be treated as native,
GIL-independent kernels. Test a Python-backed producer as well as native exporters,
early stream close, exceptions and results retained beyond session teardown.
Python row UDFs, eager DataFrame coverage and a second Python execution engine
are outside the first version.

For `collect()` and blocking stream pulls, the Python caller waits for completion
in intervals of at most 50 ms with the GIL released. Between waits, reacquire the
GIL and call `PyErr_CheckSignals()`. On an exception, preserve it, request native
query cancellation, release the GIL while draining tasks/callbacks, then restore
the Python exception. Also check signals at entry and before returning a result.
Do not block a TBB worker or hold the GIL during drain. The polling interval
bounds the intended check cadence, not OS scheduling or total drain time.

Python runs signal handlers only on the main thread of its main interpreter.
For a collection running on another Python thread, provide thread-safe
`Session.cancel()` to cancel that session's active queries; do not install a
global signal handler or claim worker-thread polling handles Ctrl-C. Slice 1
tests must send a real SIGINT to a subprocess blocked in main-thread `collect()`,
observe `KeyboardInterrupt`, and verify cleanup. Also test explicit background
cancellation, a pending I/O completion and a Python-backed producer needing the
GIL to settle. An uninterruptible external callback can still delay drain.
([Python signal checking](https://docs.python.org/3/c-api/exceptions.html#c.PyErr_CheckSignals).)

Use the existing C++20/CMake/Ninja toolchain initially, with `uv` for the Python
environment. A small nanobind binding and its documented CMake integration are
reasonable candidates; choose and pin the extension packaging dependencies when
building the first Python slice. Tool selection is not a claim of a hermetic
release SDK. ([nanobind build integration](https://nanobind.readthedocs.io/en/latest/building.html).)

## Initial semantic contract

Document these choices in the first API instead of inheriting accidental behavior
from either benchmark or surface syntax:

- Support int64, boolean, Date32 and decimal128 expressions, including nulls. Comparisons propagate
  nulls; filters retain true rows. Sum ignores nulls and returns null when no valid
  values exist; count of values returns zero. Row count is a distinct operation.
- Date32 stores signed 32-bit days since 1970-01-01. Same-type comparisons,
  grouping and checked day addition preserve its four-byte Arrow representation.
  Date differences return Int64 days. Generic numeric operators, sums and
  implicit date/integer conversions reject dates. See the
  [Date32 contract](date32.md) for the native/Python and Parquet behavior.
- Decimal precision/scale travel with the concrete type. Exact literals,
  comparisons, checked arithmetic and wide scalar/grouped sums follow
  [the decimal contract](decimals.md). Existing integer accumulator payloads stay
  narrow, and decimal grouping keys are outside this increment.
- For the first numeric path, use explicitly documented unchecked int64 arithmetic
  modulo 2^64, matching the research reduction. This is not a promise of Polars
  overflow semantics. Additional arithmetic modes require separate qualification.
- Simple scan/filter/project preserves source order. Parallel scans need sequence
  identifiers and bounded reordering, with progress capacity for the next required
  sequence. Grouped output has no ordering promise unless explicitly sorted.
- Bind column names and types before execution; reject unsupported operations.
  Preserve supported schema metadata through interchange and define schema
  changes introduced by expressions. Limit initial optimizer rules to required
  column pruning and transformations proven to preserve these semantics.

## Delivery sequence and evidence gates

| Slice | Observable result | Validation and measurements |
| --- | --- | --- |
| 1. Interchange, native pipeline and packaging | C++ and Python execute an in-memory query using the plain pool; installable artifacts feed official Arrow | Stream retention beyond budget, admission, exception boundaries, real Python interruption and downstream static/PIC consumers |
| 2. Scheduled Parquet query and TBB | Same Python expression scans Parquet using resumable contexts; add and measure the optional TBB backend | Performance targets against tuned Acero and checkpoint20 inside Acero; compatible-runtime package execution and teardown |
| 3. Extracted Parquet reader | Supported numeric files execute with the declared Thrift/codec closure, without official Arrow libraries | Actual link closure, corpus and multi-writer fixtures, malformed pages and focused fuzz/sanitizer coverage |
| 4. Grouped aggregation and writer | Numeric group-by and scan/filter/project to Parquet through both APIs | First select and size the exact port; then skew/cardinality, merge cost, slow sinks and cross-reader round trips |
| 5. Broader portability and distribution | Extend the already tested embedding/package configurations | Native Apple correctness/performance, qualified additional runtimes and distribution formats |

**Performance target:** at least 20% more throughput, or 2× lower retained memory
at comparable throughput, on two specified workloads. The scalar case must
include checkpoint20's page source **inside Acero** as a control. A miss calls
for profiling and changes to the independent engine, with the gap reported
plainly; it is not a project go/no-go or a reason to stop the algorithm forks.
Correctness and ownership remain gates for each slice. The
benchmark protocol
defines controls, budgets, repetitions and regression limits. TBB becomes the
default only if it earns that change in comparison with the plain pool.

Each slice retains a runnable path from the public entry point. Start Python in
the first slice to expose API and ownership costs early. Keep richer types,
joins, sorting and spilling as subsequent workload-driven increments. A SQL
parser, catalog, distributed runtime and broad kernel compatibility are not
prerequisites for these slices.

Single-worker progress, delayed I/O, slow consumers and retained results are
correctness gates. RSS, allocator retention and external-buffer ownership remain
separate from engine accounting. A gain in a restricted int64 benchmark is not
enough to claim general reader or query-engine superiority.
The slice 1 acceptance requirements
include retaining `read_all()` output larger than the stream budget and testing
real exception propagation across task, C and shared-library boundaries.

## Design references

The local Acero study,
DuckDB study and
morsel paper review supply the
source-backed execution analysis and its limits.

Extracted Arrow code comes from the **clean pinned commit**, accessed by commit
ID, not implicitly from the dirty research worktree. Record original paths,
hashes, licenses, selected tests and local port changes for each component.
Research filter/hash/NEON edits are separate opt-in inputs: import one only with
its exact patch or untracked-file snapshot, hash and qualification evidence.
Checkpoint20's research page cursor likewise requires its preserved source
snapshot; it is not part of the clean Arrow commit.

The implementation baselines remain Arrow
`9b34c4a6a8856212b885f6a1e934795af04f3192`, oneTBB
`3046c8b0c29df995980003ea24f4d78c80ec0c8d` and DuckDB
`87ef6e10b6f7b1325e9c66154feb54b06c2445ba`. Official interface documentation linked
above was consulted on 2026-10-16; it does not change those source pins.
The third revision record preserves
the reviewed `131bfffb…a8aa5` baseline, the new diff and source checks. The
second and
first records retain earlier history.
