# Late-materialized top-K

## Why

A query that sorts and keeps the first K rows reads every column of every
row, even though only K rows reach the result. Quixote already runs sort plus
limit as one top-K stage, but that stage still receives each row's payload
columns from the scan. On a wide table most of that read and decode work is
wasted.

Late materialization splits the work in two. Phase 1 reads only the columns
the sort and filters need, plus each row's position in the source, and finds
the K winners. Phase 2 reads the payload columns for just those positions.
The research experiment E3 (`docs/development-progress.md`, on the Vortex
experiments branch) wrote both phases by hand over SF1 `lineitem` (6 M rows, 17
columns):

- At K=10 it was 8–10× faster than eager top-K on both Parquet and Vortex, on
  Linux and Apple M4. On one thread, the Parquet late plan used about 7.7× less
  CPU than eager.
- At K=10,000, late Vortex was 3.7–3.9× faster than eager Vortex. Parquet, using
  a `row_id IN (...)` filter as its fetch, fell to 1.07–1.21× of eager Parquet.

Part of E3's wall-clock gain on Parquet comes from a separate problem: eager
top-K over Parquet does not get faster with more threads (see Prerequisites).

The E3 Parquet file had page indexes, because Quixote's writer adds them. Most
Parquet files in the wild do not; pyarrow, for example, omits them by default.
A quick check on the same data written by pyarrow without page indexes gave
1.4–3× for the hand-written late plan.
The Parquet fetch must therefore work well without page indexes, and use them
only to save extra I/O when they exist.

## Goals

- The engine applies late materialization automatically to eligible top-K
  queries, through the native, Python and SQL entry points alike.
- Results are identical to eager top-K: the same rows, values and order. That
  includes ties, which keep source order today, nulls ordering, `OFFSET` and
  filters.
- Parquet supports fetching rows by position without page indexes. It skips
  row groups with no winners, and skips decompressing and decoding pages that
  hold no winners. With an offset index it also skips reading those pages.
- The scan capability is general, so the Vortex scan can implement it in a
  follow-on change after the Vortex component merges (#117).

## Non-goals

- Vortex support in this change. `MakeVortexTake` exists on the Vortex branch;
  wiring it to the new capability, including multi-file fetch, is a follow-on.
- Late materialization below joins, aggregates, windows, distinct or set
  operations. Only top-K reading directly from a scan is eligible.
- Late materialization for plain `LIMIT` without `ORDER BY`. That already
  stops early.
- A public user setting. The rewrite is an internal planning decision.

## Anti-goals

- Any difference in results, including tie order, compared with eager top-K.
  This would make the feature a regression whatever its speed.
- Slower queries for shapes where the second pass costs more than it saves
  (large K, or no payload beyond the sort keys). The rule must decline those.
- A second Parquet reader. Phase 2 reuses the existing Parquet scan's
  deferred-payload path.
- Holding a worker thread while waiting between phases.

## Constraints

- `ScanPlan` and `ScanState` (`src/scan.h`) are private and may change. Arrow
  C Data/C Stream lifetimes and query semantics are contracts.
- All held rows are charged to the query budget through budgeted PMR storage.
- Errors and cancellation follow the existing stage rules: the first error
  wins and all accepted work drains.
- Measurement follows `AGENTS.md`: two independent seven-block series on Linux
  x86-64 and on Apple Silicon, with frozen evidence and adverse results kept.

## Prerequisites

Both prerequisites landed on `main` in PR #128 before this change:

- **Parallel Parquet scans feeding sort and top-K.** Multi-context scans feeding
  `Sort`/`TopK` now deliver batches out of order with source row ordinals,
  preserving exact tie order while scaling across worker threads.
- **SQL top-K fusion for unselected sort keys.** `PlanSelectQuery` now applies
  `LIMIT` before dropping extra `ORDER BY` columns so `ORDER BY ... LIMIT`
  fuses into a top-K stage.

## Approaches

1. **Two phases inside one query (chosen).** The stage builder
   (`AppendStages` in `src/pipeline.cc`) recognizes top-K over a scan and
   builds four stages in place of two (described under Design). Phase 2 waits
   on a gate, the same way a join probe waits for its build side, so no thread
   blocks. This covers streaming, sinks, SQL and nested plans, and gives one
   profile and one cancellation path.
2. **Two queries run from `Collect`.** Simpler, but it holds the caller's
   thread between phases, and does not apply when top-K feeds a sink, a stream
   or a larger plan. Rejected.
3. **Require a `row_id` column**, as the E3 probe did. Not general: real data
   has no such column, and Parquet would still lack a positional fetch.
   Rejected.

For Parquet, a new page-level reader was considered and rejected. The existing
scan already reads filter columns first, decodes payload pages only for slices
with survivors, and skips the rest. A position filter fits that path.

## Design

### Eligibility

`AppendStages` already fuses a sort stage with the following limit stage into
one top-K stage. The rewrite applies to that fused stage when all of these
hold:

- The sort's input is a scan stage: the `Input` has a `scan`, and the stage
  plan has no aggregate, window, distinct, single-row step, order or limit of
  its own. Its predicates and computed projections are allowed.
- The scan plan supports fetch by position (the new capability below).
- Phase 2 must save at least one physical column read: some column the scan
  stage reads is needed neither by the sort keys nor by the predicates.
  Deferred computation alone does not qualify. *(Builder-check call.)*
- No deferred value can raise an error. Eager evaluation computes every value
  on every row that passes the filters, so an overflow on a losing row fails
  the query. Late evaluation would hide that error. Use the planner's existing
  check for expressions that cannot fail; plain columns always qualify.
  *(Builder-check call.)*
- `K + OFFSET` is no greater than the measured threshold: at most 16,384 rows
  (or 512 rows for multi-key sorts on more than one context), and at most 1/64
  of the scan's row count when metadata provides it.
- The query plan contains the fused top-K stage. Fusion does not happen for
  `LIMIT 0`, which stops its inputs instead, or for a positive offset with
  `K + OFFSET` above 2,048 rows. Those queries stay eager.
- When streaming (or feeding a downstream stage) with disk spilling enabled on
  the runtime, keep the spill-capable `Sort`/`TopK` plan unless all output
  columns are fixed-width and `K` fetched rows plus gather state fit within
  `limit / 4`.
- The scan stage does not receive join runtime filters.

Stages after the limit, such as a final projection, are unaffected. They
consume the rewritten output like any other channel.

Recognition must look at the scan `Input` before `AppendStages` replaces it
with the scan stage's output channel.

### Stages

Today: `scan stage → top-K stage → output`.

Rewritten:

1. **Key scan.** The scan stage plan restricted to the values the sort keys
   need, plus one hidden `UInt64` column holding each row's source position.
   Predicates are unchanged, so the scan reads key and filter columns only.
   Its output channel is ordered, as today.
2. **Key top-K.** The existing top-K stage over the key scan's output, with
   the sort keys remapped. It keeps source order for ties exactly as today,
   because the input is the same ordered stream minus some columns.
3. **Payload fetch.** A scan stage over a fetch plan for the K positions,
   evaluating the original scan stage's values with no predicates. It is
   gated and does not open until the positions are published.
4. **Rank gather.** A stage with two inputs, like a join. It reads all of
   phase 1 (K rows: positions in rank order), sorts a copy of the positions,
   publishes them to the fetch plan and opens the gate. It then reads the
   fetched rows and emits them in rank order.

Phase 2 re-evaluates the scan stage's values, including the sort keys, on the
fetched rows. Dropping the predicates there keeps the fetched row count equal
to the number of positions. A mismatch is an internal error.

Gather: the fetch returns one row per position, in increasing position order.
So the fetched row for a given position is at the index found by searching the
sorted positions. The gather copies rows in rank order into new batches,
charged to the query budget.

`OFFSET` is applied by the key top-K exactly as the fused stage applies it
today. Only the K rows after the offset are fetched.

### Source positions

A row's source position is the scan's `ordinal` for its slice plus the row's
index within that slice. For Parquet, ordinals are global across the files of a
multi-file scan.

On `main`, a filtered scan reports the positions of survivors in its
`selection`, and the Parquet scan does so. The Vortex branch relaxes this:
there, a scan that filters its own data may report survivor counts without true
positions. The key scan therefore asks for exact positions through a new
`ScanProjection` flag, so the rule is explicit before Vortex merges. A scan
that cannot honor the flag must not filter on its own for this scan; the
Vortex implementation will turn off its filter pushdown.

Where the hidden column is produced, as a new bound expression evaluated by the
stage or as an extra column filled in by the stage itself, is the builder's
choice.

### Fetch-by-position capability

`ScanPlan` gains a capability query and a factory:

- `bool CanFetchPositions() const`
- `std::shared_ptr<ScanPlan> FetchPositions(std::shared_ptr<const std::vector<uint64_t>> positions) const`,
  where positions are strictly increasing source positions. The returned
  plan has the same schema and delivers exactly those rows, in order.

Because the positions only exist at run time, phase 2's `Input` holds a small
proxy `ScanPlan`. The rank gather stage writes the positions into it before
opening the gate. Stage pipelines open their scan lazily on first invocation
(`LazyPipeline` in `src/pipeline.cc`), and a gated stage is not invoked before
its gate opens, so the proxy can build the real fetch plan inside `Open`.
Planning-time queries on the proxy (`SinkBound`, `ReductionWorkingBytes`)
return their conservative defaults.

### Parquet fetch

The fetch plan reuses `src/parquet/scan.cc`, with the positions acting as the
filter:

- Row groups whose row range holds no position are `Skipped` without I/O.
- There are no eager filter columns. Each slice's selection is the positions
  that fall in it, so slices without positions are `Skipped`.
- Payload columns go through the existing deferred-payload path, which skips
  rows between survivors. That path is active today only when the stage has
  predicates or runtime filters; with neither, the pipeline sets no filter
  plan and Parquet treats every column as eager. The fetch needs an explicit
  way into the deferred path.
- Whole pages are skipped while pages are prepared (`PageInput::Prepare` and
  `ColumnReader::Prepare`), before `ColumnReader::Skip` consumes rows. For flat
  columns a data page header's value count equals its row count, so pages
  without positions can be skipped without being decompressed or decoded. The
  builder must confirm this for every supported encoding.
- When the row group has an offset index, the fetch uses the page locations
  to skip reading pages without positions, as the indexed path does today.
- Nested payload columns decode their row group's chunk as today. They are
  correct, only slower. Today one nested column in the projection also turns
  off the page-index paths for its flat siblings. Per-column handling is out of
  scope; such projections take the slower path. *(Builder-check call.)*

### Profiles

The profile shows the rewrite: the key top-K keeps its `TopK` operator name,
and the fetch and gather stages add `Fetch` and `RankGather` operators. Tests
use this to confirm the rewrite applied.

## Verification

- Differential tests compare each eligible query with the same query over an
  in-memory table of the same data. Table inputs are never rewritten, so they
  serve as the eager reference. The cases cover:
  - ties on every key, with ties spanning row groups and files;
  - ascending and descending keys, nulls first and last;
  - `OFFSET`, including an offset past the end;
  - K larger than the input, K equal to zero;
  - filters that remove all rows, and filters on payload columns;
  - computed projections, both as sort keys and as payload;
  - string, decimal, date and nested payload columns, including nulls;
  - multi-file Parquet scans;
  - files with and without page indexes (pyarrow writes files without them).
- Profile checks confirm the rewrite applied, or was declined, for each
  eligibility rule.
- Failure, cancellation and memory-limit tests in phase 1, between phases and
  in phase 2. Collected and streamed results, Python and SQL entry points.
- Parquet fetch tests at the scan level: positions at row-group and page
  boundaries, first and last row, every row, and a single row in a large file.

## Measurement

An in-engine version of E3 over SF1 `lineitem`, comparing eager top-K with the
rewrite on:

- Quixote-written Parquet (with page indexes);
- the same data written by pyarrow without page indexes.

Use K = 10, 100, 1,000, 10,000, plus larger K to find where the rewrite stops
paying. Set the eligibility threshold from that crossover. Two seven-block
series per host, Linux x86-64 and Apple M4, recipes under
`benchmarks/experiments/`, frozen evidence, adverse results kept.

## Implementation choices and Linux measurements

Implemented decisions for the items originally left to the builder:

- **Hidden position column:** Stage-filled via `BoundPlan::emit_row_position`
  and `Project(..., row_positions)`, with `ScanProjection::require_positions`
  set on the Phase 1 key scan.
- **Eligibility threshold:** `kLateTopKMaxRows = 16384` (and
  `kLateTopKMultiKeyParallelMaxRows = 512` for multi-key sorts on `contexts > 1`)
  and `kLateTopKMaxRatio = 64` (1/64 of `ScanPlan::EstimatedRows()`). When
  streaming with disk spilling enabled, only fixed-width projections whose
  fetched payload and gather state fit within `limit / 4` rewrite; otherwise
  the spill-capable `Sort`/`TopK` plan is retained.
- **Proxy plan and lifetime:** `DeferredFetchPlan` reads the published sorted
  positions under `SharedFetchPositions::mutex`, calls `base->FetchPositions`,
  and stores the concrete `ScanPlan` in `SharedFetchPositions::opened` so it
  outlives `ScanState`. Any error thrown during `FetchPositions` or `Open`
  propagates through the normal stage failure path.
- **Unordered multi-context `Fetch` and chunked `RankGather`:** Multi-context
  `Fetch` runs unordered (`InvokeDirectUnordered`) with source-ordinal tags so
  row groups execute in parallel; `RankGather` sorts received batches by
  `batch_ordinal` before resolving ranks and materializes output in 4,096-row
  chunks using the shared `MaterializeRows` helper.
- **Parquet dense-row-group coalescing:** When a row group has at least 16
  selected positions spaced denser than 1 per 4,096 rows across both ends of
  the group, Phase 2 skips offset-index loading and enables chunk-read
  widening and pair coalescing instead of issuing one read per page.
- **Phase 2 sort-key re-evaluation:** Phase 2 re-evaluates the original scan
  stage's expressions on the K fetched rows; with K <= 16,384 this was under
  5 ms in profiles and avoids carrying key columns through `RankGather`.

Linux x86-64 development-host measurements on SF1 `lineitem` (6,001,215 rows,
16 columns, 5-run medians, `ORDER BY l_extendedprice DESC LIMIT K` vs eager
control using `l_orderkey % 100000000` to decline the rewrite):

- Quixote-written Parquet (46 row groups, with page indexes, 152.7 MiB):
  - 8 threads: K=10 10.71x (20.5 vs 220.0 ms, 36/46 RGs and 2,400/2,560 pages
    pruned), K=100 5.35x, K=1,000 1.82x, K=4,000 1.11x, K=10,000 1.11x,
    K=16,384 1.14x. Before setting the cap at 16,384, K=32,768 crossed to 0.96x.
  - 1 thread: K=10 17.53x (73.4 vs 1,287.5 ms), K=100 6.42x, K=1,000 1.93x,
    K=10,000 1.27x, K=16,384 1.24x.
- PyArrow-written Parquet (6 row groups, no page indexes, 198.7 MiB):
  - 8 threads: K=10 4.48x (50.1 vs 224.5 ms, 2,919/3,079 pages pruned via
    page-header skipping), K=100 2.68x (3,170/4,598 pages pruned), K=1,000
    1.46x, K=10,000 1.19x, K=16,384 1.12x.
  - 1 thread: K=10 4.96x (201.1 vs 997.8 ms), K=100 2.68x, K=1,000 1.30x,
    K=10,000 1.19x, K=16,384 1.28x.
- Original TPC-H Parquet (92 row groups, 1 page per RG, no page indexes,
  145.3 MiB):
  - 8 threads: K=10 4.27x (20.3 vs 86.7 ms, 82/92 RGs pruned), K=100 1.99x,
    K=1,000 1.39x, K=10,000 1.11x, K=16,384 0.99x.
  - 1 thread: K=10 6.37x (88.6 vs 563.9 ms), K=100 2.10x, K=1,000 1.53x,
    K=10,000 1.40x, K=16,384 1.49x.

Adverse case observed on Linux x86-64: on 8 threads with two sort keys
(`ORDER BY l_extendedprice DESC, l_orderkey ASC`), the single-threaded generic
multi-key `TopK` (~100 ms CPU) overlaps eager's 8-thread scan, so at K >= 1,000
where Phase 2 touches nearly every page, wall time is 0.74x-0.88x of eager on
Quixote-written Parquet and 0.68x-0.91x on the 92-RG file (while staying
1.11x-5.90x faster on 1 thread and 1.49x-2.07x faster at K <= 100 on
Quixote- and PyArrow-written Parquet). Formal two-seven-block frozen series and
Apple Silicon qualification remain pending.
