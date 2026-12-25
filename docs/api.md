---
type: Reference
title: "Queries"
description: "Query nullable columns with filters, projections and scalar or grouped aggregates."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T17:19:44Z" }
---

# Queries

Queries support flat nullable Int32, Int64, Float64, Utf8, Boolean, Date32 and Decimal128 columns, filtering, projection,
and scalar or grouped sum, count, average, minimum and maximum reductions. **An empty or all-null sum returns null.**
Polars returns zero for that case. Counts return zero.

Given an immutable input `Table`, the native API is:

```cpp
#include <quixote/query.h>

using namespace quixote;
auto runtime = Runtime::Make({4, 1, 512 * 1024 * 1024});
Session session(runtime, 128 * 1024 * 1024);
auto query = session.FromTable(input)
    .Filter(Col("x").Less(Lit(int64_t{512})))
    .Select({Col("x").Add(Col("y")).Alias("value")});
auto result = query.Collect();
auto summary = query.Select({Col("value").Sum().Alias("total"),
                             Col("value").Count().Alias("non_null"),
                             CountRows().Alias("rows")}).Collect();
auto grouped = session.FromTable(input).GroupBy({Col("x")},
    {Col("y").Sum().Alias("total"), CountRows().Alias("rows")}).Collect();
```

The [Arrow interchange bridge](interchange.md) accepts C Data/C Stream input
and exports results without libarrow. The installed consumer imports a nullable
column, executes a sum and retains its C output after runtime shutdown. The
Python package binds this same execution path.

The optional [Parquet component](parquet.md) supplies
`ScanParquet(session, path)` / `session.scan_parquet(path)` as another query input.
It reads metadata during planning and schedules data reads/decode on execution.
The optional [Vortex component](vortex.md) does the same for Vortex files with
`ScanVortex` / `session.scan_vortex`; it is not in the default build.

`Query` is immutable. Filter and Select return new plans, and table queries can
execute repeatedly. Binding validates fields and types before scheduling.
`Explain()` uses the bound plan and never pulls a source batch. Projections bind
back to original input expressions; ordered predicates share a row selection,
without materializing an intermediate batch for each logical operator.
`Query::schema()` returns the bound output schema without executing. The reference
is valid for the query's lifetime.

- Integer, Float64 and decimal operands support arithmetic, sum and average.
  Division and average return Float64. Use `Cast` to convert numeric operands
  before combining different types. UTF-8 comparisons and extrema use byte order.
- Date32 stores signed 32-bit days since 1970-01-01. Use
  `Lit(std::chrono::sys_days{std::chrono::year{1994}/1/1})` for a C++ date literal.
  Dates support comparisons, grouping keys, counts and Gregorian calendar parts.
  Use `DateAddDays` to shift a date and `DateDiffDays` to count elapsed days.
  A date literal or shifted date outside the signed 32-bit day range raises `Invalid`.
- `Type::Decimal128(precision, scale)` carries precision 1–38 and scale 0–precision.
  `LitDecimal("0.05")` constructs an exact C++ literal. Decimal comparisons permit
  different scales; arithmetic derives precision/scale and raises `Invalid` on
  overflow. Sum returns decimal128(38, input scale), using wide partial state to
  preserve cancellation. Decimal grouping keys remain unsupported; supported
  key types may group decimal sums. See [the decimal contract](design/decimals.md).
- Arithmetic and comparisons propagate nulls. A filter keeps valid true values.
- `And`/`Or` accept booleans and use three-valued logic: false AND null is false,
  true OR null is true; true AND null, false OR null and null with null are null.
  `Not` preserves nulls. `IsNull`/`IsNotNull` accept every supported type and
  always return non-null booleans. Boolean operations evaluate both operands;
  a decisive value does not suppress a checked arithmetic failure in the other
  operand. Null tests also preserve argument failures.
- Int64 addition, subtraction, multiplication and summation use modular unsigned arithmetic,
  then interpret the resulting bits as int64. They do not invoke signed-overflow behavior.
- `Count` counts non-null values, including false booleans. `CountRows` counts
  every selected row. Scalar reductions return one row, including on empty input.
- `GroupBy` accepts integer, Float64, Utf8, Boolean and Date32 key expressions. Null keys group
  together, separately from zero/false. Output contains keys then aggregates,
  with unspecified group order. Empty input returns zero groups; an empty
  aggregate list returns distinct keys. Each group's sum/count follows the
  scalar semantics. Group tables must fit Q; there is no spilling.
- A direct projection retains field metadata. Alias also retains it and changes
  the name. Computed expressions clear field metadata and derive nullability;
  schema metadata survives. Duplicate output names and mixed scalar/reduction
  selects fail.

Filter/Select after scalar or grouped aggregation bind to the aggregate output.
For example, `grouped.Filter(Col("total").IsNotNull()).Select({Col("total")})`
finishes a grouped result within the same execution. Another scalar/grouped
reduction can start a further stage. All stages share one query admission, working
budget and first-error state; aggregate state and bounded intermediate batches
must fit the combined budget. Grouped order remains unspecified. No intermediate
table is collected or reimported. Failures from an executed upstream stage are
not reinterpreted as null by a downstream expression.

`Collect` retains output data and its descriptor vector inside Q until handoff;
the whole result must fit that working budget. An optional execution limit
overrides the Session default: `query.Collect({64 * 1024 * 1024})`.
After taking the complete table, the caller requests finalization directly;
producers do not need another worker invocation just to acknowledge delivery.
Completion still drains accepted work and preserves the first failure.

Execution uses bounded parallel contexts with reusable scratch. The default
context limit is runtime CPU capacity, capped by the morsel count for tables.
Use `query.Collect({.max_contexts = 1})` for sequential execution or specify a
larger positive limit. Contexts share Q; a larger limit can increase scratch
and queued-output memory. Filter/project rows retain source order and scalar
partials preserve the same null/count/modular arithmetic semantics.

`Stream()` has a one-batch output slot. `Next()` hands off a batch and resumes
production; `schema()` returns the cached schema, and `WaitFor()` waits for
batch/error/EOF readiness without consuming it. Terminal readiness includes
accepted-work drain within the wait deadline; a cancelled but still-running
producer does not force a timed caller into an unbounded Next wait. Batches may contain up to 32K
rows. Q must fit the active contexts, their scratch and bounded output. Retaining all prior
batches does not block the next pull, even when their total exceeds Q and R.
`Close()` cancels and drains; retained batches remain valid after stream, Session
and Runtime close. Stream cursors are move-only and have one consumer.

`FromSource` accepts a `BatchSource` with a stable schema, serialized blocking
`Next()` and nonblocking `RequestCancel()`. The reads run on
[threads for code that waits](runtime.md#threads-for-code-that-waits). One
source instance accepts one admitted execution, including across copied queries
or repeated FromSource calls. Failed admission neither consumes nor cancels it,
so the caller can release held results and retry. A competing execution cannot
cancel the execution that owns the source. Once execution starts, cancellation
or failure does not make the source reusable.

`FromSource(schema, open)` makes a repeatable input. Its leaf counts as an input
that must be evaluated once, so repeated readers share it as they share a
one-shot source. `PruneColumns` collects the columns that all readers need and
replaces the leaf with one execution-local source of the narrowed schema
(`table_source.cc`). That source calls `open` in its first `Next()`, claims the
returned `BatchSource`, checks its schema and passes on at most one
`RequestCancel()`, also when the cancel arrives during the open. The host hears of that
one through `ScanRequest::cancel`, a token of this source alone, which is told first and
no more after the source has ended. `CallStep` does the same for a function. It drops the
host's source on the thread of the call at end of stream or on an error. The pipelines
see an ordinary one-shot source. Its buffers are borrowed and not charged to Q,
except where an operator copies them, such as for a second reader or the text keys
of a join. [The C++ guide](user/cpp.md#read-your-own-data-source) lists what
is checked and what the host must guarantee.

A call of a host function (`Session::RegisterFunction`) is a stage of its own, like a
window (`BoundPlan::ExtendsRows`), and nothing is moved across either. `CallStep` in
`host_function.cc` evaluates the arguments on a CPU worker and hands them to the host on
a thread for code that waits. One context at a time takes rows, and
a call starts only after the next stage has taken the last result. That bounds what a
satisfied LIMIT wastes when calls are slow, but not to a fixed number. Column pruning
drops a call whose result nobody reads. The step of a recursion cannot call a host
function: a round does not pass on a cancel, and would ask again for rows that do not
change. Its seed can.

The request also carries conditions on single columns that `FilterHints` derives from
the leaf's filter: ranges with `BindIntegerRange`, equal and unequal texts with
`StringPredicate`, and tests for NULL. It stops at the first predicate that can raise an
error, since a skipped row would hide it. Conditions that contradict each other are left
out down to one that is true of every row that passes. It sends none when the readers have different
filter stages. The plan keeps its filter.

With `SourceOptions::allow_join_bounds`, a join also gives the range of its keys. A join
builds its right side before the left one starts. If a key comes straight from a column of
the host's table (`FindProbeKey`), the join writes its smallest and largest value into the
`SourceBounds` of this execution, before it opens the gate for that side. The source adds
them to the filters when it opens, or does not open if no row can match. `PruneColumns`
makes `SourceBounds` only if the table has a single reader: another one may need the rows
that find no match. Parquet scans use the same path through `JoinFilters`, which hold more
than a range.

Failure discards unpublished output and drains accepted work before surfacing
the first exception. Already handed-off batches remain valid. Foreign callbacks
that ignore cancellation can delay drain; the engine cannot interrupt them.

Input buffers from another ledger are borrowed through new owners on this
runtime's ledger. Sibling views share one imported owner within a batch, and the
last retained view removes its charge. Same-ledger owners are reused. Separate
imports can describe overlapping foreign storage: imported bytes are logical
lengths, not unique physical capacity or part of the engine's working budget.
Caller-owned inputs and expression plans remain outside the execution budget;
see `memory.md` and `runtime.md` for the accounting scope.

Execution uses portable [batch kernels](kernels.md). The optional
[Parquet component](parquet.md) feeds the same query pipeline. Performance
measurements and their scope are recorded in the development ledger separately
from these API correctness checks.

`Query::Limit(uint64_t rows)` keeps the first rows at that point in the plan.
Filter/Select/GroupBy after it start a new stage, preserving operator order.
For example, Limit(5) then Filter can return fewer than five rows, whereas Filter
then Limit(5) searches the filtered input for up to five rows. Grouped order is
unspecified. Zero preserves the bound schema and validates downstream expressions
without claiming or pulling the source; a later scalar reduction sees empty input.
Early success stops upstream producers and drains accepted work before completion.
Other accepted-work errors still propagate. Foreign C Stream callbacks already
in progress must return before drain can finish. A sliced final batch may retain
its original allocation capacity, which remains charged by capacity.

## Python

```python
import pyarrow as pa  # Optional consumer, not a Quixote runtime dependency.
import quixote as qe

with qe.Runtime(cpu_threads=2, io_threads=1, memory_limit="4 MiB") as runtime:
    with qe.Session(runtime, query_memory_limit="1 MiB") as session:
        query = session.from_arrow(pa.record_batch({"x": [1, None, 3]}))
        result = query.select((qe.col("x") + 1).alias("value")).collect()
assert pa.table(result).to_pydict() == {"value": [2, None, 4]}
```

Use `col`, `lit` and `count_rows` to build native expressions. `+`, `-`, `*`, `<`, `<=`,
`>`, `>=`, `==`, `!=`, `sum`, `count` and `alias` follow the native semantics above. Empty/all-null sums
return null; counts return zero. There are no Python row callbacks. Give computed
columns explicit aliases for stable output names; otherwise names describe the
expression, such as `(x + 1)` or `sum(x)`. `explain()` binds without executing.

Combine boolean expressions with `&`, `|` and `~`, using parentheses around
comparisons: `query.filter((qe.col("x") > 1) & qe.col("y").is_not_null())`.
Python `and`, `or`, `not` and chained comparisons try to convert expressions to
truth values and are rejected. `.is_null()` and `.is_not_null()` return expressions;
they do not execute the query. Empty/all-null boolean columns follow the same
three-valued rules, and null predicates never return null.

`query.select("x", (qe.col("y") + 1).alias("next"))` accepts column names
alongside expressions. Parquet read/write paths accept strings or
`os.PathLike[str]`, including `pathlib.Path`. Paths are resolved on the calling
thread; bytes and embedded NUL characters are rejected.

`query.schema`, `result.schema`, `batch.schema` and an open `stream.schema`
return independent, read-only schema snapshots. Inspection does not pull input
or import PyArrow. `schema.fields` is a tuple of `Field` values with `name`,
`type`, `nullable` and `metadata`. Compare types with `qe.Type.int32`, `qe.Type.int64`, `qe.Type.float64`, `qe.Type.utf8`,
`qe.Type.boolean`, `qe.Type.date32` or `qe.Type.decimal128(precision, scale)`;
`type.id` uses `qe.TypeId`. Metadata is an ordered tuple of `(bytes, bytes)`
pairs, preserving duplicate keys and binary values. Descriptors compare by value
and are unhashable. Retaining descriptors does not retain output buffers, and
they remain valid after their parent or runtime closes. A closed or exported
stream no longer exposes its schema.

Use `qe.lit(datetime.date(1994, 1, 1))` or compare a date column directly with a
`datetime.date`. Python datetime values are unsupported; the engine does not
implicitly discard their time or timezone. Arrow Date32 input preserves its
full signed day range, even outside Python's calendar range. The
[date example](../examples/dates.py) filters and groups dates through this API.

Use `qe.lit(decimal.Decimal("0.05"))` or compare a decimal column directly with
`Decimal("0.05")`. Native decimal arithmetic ignores Python's decimal context;
float/int/date operands are not implicitly converted. The
[Q6 example](../examples/tpch/q6.py) scans an ordinary wide `lineitem` Parquet file
and returns exact decimal revenue. Generate independent data/reference results
with [generate_q6.py](../examples/tpch/generate_q6.py); its optional DuckDB tool
dependency does not become an engine dependency.

`query.group_by("key", qe.col("flag")).agg(qe.col("value").sum().alias("total"),
qe.count_rows().alias("rows"))` builds a grouped query. Keys can be column names
or expressions. The builder retains its input query; binding errors surface at
`agg()`. Use `agg()` without arguments for distinct keys. Results are unordered;
sort in the consuming application when an order is needed.

Continue with `.filter(...)`, `.select(...)` or another reduction after `.agg()`
without collecting/reimporting the grouped result. Column names refer to that
stage's output, so an alias such as `total` replaces the original value column.
`schema` and `explain()` inspect the entire bound chain without pulling input.

Use `.limit(n)` at any stage to keep up to n rows, with the same ordering and
early-success rules as C++ Limit. It accepts nonnegative Python ints through
2**64-1; bool and non-integer values are rejected. For example,
`query.limit(5).filter(qe.col("x") > 2)` filters only those first five rows.

Memory limits accept positive integer bytes or integer `KiB`, `MiB`, `GiB` strings,
with an optional space before the unit. Floats, booleans, decimal units and
uint64 overflow are rejected. `collect(memory_limit=...)` and
`stream(memory_limit=...)` override the Session's default per query.
Both methods also accept `max_contexts=...`; the positive integer limit has the
same meaning as the native option. `max_contexts=1` uses the same pipeline with
one context. Runtime CPU/I/O capacities remain shared across all queries.

`from_arrow` accepts the Arrow PyCapsule array or stream protocol. Array inputs
are reusable; opaque stream inputs are one-shot, including a PyArrow Table's
stream export. Quixote Result and Batch inputs reuse their immutable owners.
Rejected array imports leave their capsules live. A successfully imported capsule
cannot be consumed again. Python producers remain alive until their last native
owner releases them. Unsupported requested schemas fail before transferring a
stream cursor.

Results expose repeatable `__arrow_c_stream__` readers. `query.stream()` returns
an iterable/context manager with `close()` and one consuming cursor; exporting
it transfers that cursor, so further use of the Python iterator fails. Each
returned Batch supports `__arrow_c_array__`. The pinned Polars 2.0 consumer returns
a struct Series from `pl.from_arrow(result_or_stream)`; `pl.DataFrame(...)`
returns a DataFrame. PyArrow supports `pa.table(result)`, `pa.record_batch(batch)`
and `pa.RecordBatchReader.from_stream(stream).read_all()`.

`result.iter_batches()` returns independent iterators over immutable batches;
creating another iterator starts at the first batch. An iterator retains its
result until released, and each yielded batch retains its own storage even after
the iterator/result/runtime closes. Use `query.stream()` for bounded production
when the complete result would not fit the query's working budget.

The package includes public type stubs and a `py.typed` marker. Types describe
accepted argument shapes; binding still checks column types, value ranges and
supported operations. In particular, integer arguments reject booleans at runtime,
and `datetime.datetime` literals are rejected even though Python subclasses
`datetime.date`.

`collect`, `sink_parquet` and iterator pulls check Python signals before and after native work,
and poll with the GIL released at intervals of at most 50 ms. Ctrl-C cancels and
drains before restoring KeyboardInterrupt. `session.cancel()` supports callers
on background Python threads. Foreign callbacks and Python owner releases acquire
the GIL; native CPU kernels contain no Python calls. Foreign callbacks that do not
settle can delay cancellation. Calls through an external C Stream consumer follow
that consumer's interruption policy, not Python iterator signal polling.

`ResourceLimitError` derives from MemoryError and identifies a query/admission
limit; physical allocation failure remains plain MemoryError. `CancelledError`
derives from RuntimeError. Original Python producer exceptions retain their type
and identity. Explicitly close streams, sessions and runtimes when done; retained
results remain usable. See [the executable example](../examples/in_memory.py).
