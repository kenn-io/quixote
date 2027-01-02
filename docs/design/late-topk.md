---
type: Explanation
title: "Late-materialized top-K"
description: "Design late materialization for top-K queries to avoid reading unused payload columns."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T10:45:00Z" }
---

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
The research experiment E3, on the Vortex experiments branch, wrote both phases
by hand over SF1 `lineitem` (6 M rows, 17 columns):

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
- The scan capability is general. The Vortex scan implements it too (see
  Vortex fetch below).

## Non-goals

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
- `K + OFFSET` is at most 16,384 rows.
- The second pass pays, by an estimate from metadata (see "When a second pass
  pays"). A scan without such an estimate, which today is Vortex, takes it up to
  1/64 of its rows.
- The query plan contains the fused top-K stage. Fusion does not happen for
  `LIMIT 0`, which stops its inputs instead, or for a positive offset with
  `K + OFFSET` above 2,048 rows. Those queries stay eager.
- When streaming (or feeding a downstream stage) with disk spilling enabled on
  the runtime, `K` fetched rows of fixed-width columns plus gather state fit
  within `limit / 4`. With a text or nested column nobody knows that before, so
  another stage takes the place of the gather (see "With a spill directory").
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

#### With a spill directory

The gather keeps all K rows in memory until they go out. A query with a directory
must not fail because of that: the few best rows can have by far the longest texts,
and neither the average length nor the footer tells. So if the rows do not go to a
collected result, which has to hold them anyway, and have a text or nested column,
stage 4 is split:

- A small stage behind the key top-K publishes the positions and opens the gate.
- The fetched rows go to a top-K stage with the keys of the query and the limit K.
  It writes to disk when it has to, like that of a single pass. Equal keys keep the
  order of the source in both top-K stages.

The two steps need some room beside each other. With a limit of less than 4 MiB for
each thread, one pass is taken instead.

It sorts K rows once more, which takes little beside the reads. An upper bound of the
fetched texts was tried instead. Large chunks of a file often have a dictionary and
plain pages, and then the footer only tells that a text is not longer than its chunk.
Ten rows of ClickBench could take 3.5 GB by that, and really take a few KB.

### Source positions

A row's source position is the scan's `ordinal` for its slice plus the row's
index within that slice. For Parquet, ordinals are global across the files of a
multi-file scan.

A filtered scan reports the positions of survivors in its `selection`, and
both the Parquet and Vortex scans do so. A future scan that filters its own
data might report survivor counts without true positions, so the key scan asks
for exact positions through `ScanProjection::require_positions`. A scan that
cannot honor the flag must not filter on its own for this scan. The Vortex scan
has no filter pushdown today; when it gains one, it must turn it off here.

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

### Vortex fetch

The Vortex scan implements the same capability through the C interface's row
selection (`vx_scan_options.selection`, which includes only the listed row
indices). Global positions are split by file, translated to file-local
positions, and cut into about one piece for each of up to 32 contexts, so that
they fetch at the same time. A piece has 64 to 2,048 positions, or what is left
of its file. Each piece starts a Vortex scan and can decode a chunk that another
piece has decoded, so a fixed small size made a fetch on one thread slower. Files
without positions are skipped. Vortex reads data itself, so unlike Parquet the I/O it
skips is up to its own reader; E1 found that a scattered fetch can read most of
the file.

### Profiles

The profile shows the rewrite: the key top-K keeps its `TopK` operator name,
and the fetch and gather stages add `Fetch` and `RankGather` operators. With a second
top-K stage in place of the gather, `Fetch` stands between two `TopK` operators. Tests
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
series per host, Linux x86-64 and Apple M4, with frozen evidence and adverse
results kept.

## Skipping rows that cannot win

Late materialization makes the payload cheap, but phase 1 still read the key
and filter columns of every row. A top-K that reads directly from a scan now
tells the scan which rows it would reject. This works with and without the
two-phase plan, so it also helps queries that filter on their only payload.

- **The bound.** Once a context's heap holds `K + OFFSET` rows, its worst row
  bounds the result. A sort of more than 2,048 rows builds its heap after twice
  that many have arrived. The operator publishes that row's first sort key, and its
  source position when there is only one key, in a `TopKCutoff`
  (`src/topk_cutoff.h`). Readers take a snapshot without a lock. An old
  snapshot keeps too many rows but never too few.
- **Few heaps for few rows.** A context takes a heap only for one batch, and
  the one that was used last. So if a filter leaves few rows, one or two heaps
  get them all, and the bound is there after the first `K + OFFSET` of them.
  With a heap for each context it came after about that many for each: with 192
  threads and `LIMIT 10`, 1,500 rows passed the filter and not 60, and the scan
  read six times as much. If many batches come at once, as many heaps are in use.
- **Row groups.** The scan starts with the groups whose statistics allow the
  best keys. It skips a group whose best key sorts after the bound, and leaves
  a group part way through once the rest of it cannot win.
- **Rows.** The scan reads the key before the other filter columns and tests it
  against the bound. The other columns decode only pages that hold a candidate,
  so an expensive string search runs on few rows. If more than half the rows of
  a batch remain, the next batches filter first as before.
- **Text.** A text or binary key bounds row groups only, not single rows. The
  bound holds the first 64 bytes of the string and whether more follow. If more
  follow, only strings that differ within these bytes are excluded, because the
  rest is unknown. Eight bytes would be too few: most URLs begin alike.
- **Ties.** With one key, rows equal to the bound lose only if their slice
  starts after the bounding row. With several keys they always stay.
- **Order.** The scan visits groups out of source order, so the channel to the
  top-K carries source positions on one context too.

The bound applies when the first sort key is a plain integer, date, timestamp,
text or binary column, or a decimal of up to 18 digits stored in at most eight
bytes. It also applies when the key is a conversion of such a column that never
goes down when the column goes up, or never goes up: `epoch_ms(t * 1000)`, a cast
to a wider type, `-x`, `date_trunc`, a time to its day. `WayBack` in
`src/column_range.h` takes each new bound back to the column, by the same list of
conversions as for conditions. If several values of the column give the same key,
as with `date_trunc`, the scan keeps all of them that are as good as the bound, and
the top-K drops the rest.

The conversion must not fail for any value between the bounds that the file states
for the column. Without statistics these are the first and the last value of the
type, so `date_trunc` and products of a `BIGINT` get no bound there.

No predicate or projected value may be able to raise an error, because
skipping a row would hide it. While the worst row's key is null there is no
bound. Floating-point keys never publish one. Scans that receive join filters or
share pages with another scan ignore the bound, and so does the Vortex scan.

## When a second pass pays

Since the scan leaves out rows that cannot win, one pass is often enough. It
reads the other columns only for rows that were among the best K at their time,
about `K * (1 + ln(rows / K))` of them. The second pass reads them for K rows,
but it reads the sort key again. `FetchPays` compares the two:

- **Pages count, not rows.** Of a column with P pages, K rows at random places
  touch a share of `1 - exp(-K / P)`. When K is larger than P, both ways read
  nearly everything, and the second pass has only costs. Every writer that we
  know states the number of pages in the footer: PyArrow and DuckDB in
  `encoding_stats`, Quixote through the length of the offset index. It differs a
  lot: 1, 16 and 53 pages for each column and row group.
- **Cost of a column.** Its compressed size, which has to be decompressed, plus
  its size without compression, which has to be decoded.
- **Rows that the top-K gets.** Each costs about half of decoding it. That
  matters if the scan cannot leave out rows, as with a key that is a `DOUBLE`: then
  one pass hands on all of them. A text key only excludes row groups.
- **Filters.** Each is taken to keep a fifth of the rows. Only the logarithm of
  that counts.
- **1.2.** The second pass starts when the first has ended, and threads have
  less of it to share.

Four row groups stand for all, because a table can have 100 columns and
hundreds of files.

If memory may get short, the older rule decides: up to 1/64 of the rows. That is
the case if one of the two ways may need more than a quarter of the query's limit
(`ShortOfMemory`):

- **The second pass** holds all K rows. Most of them come alone from their page,
  and then each value has buffers of its own: about 160 bytes on top of its size.
- **One pass** holds up to four batches of 32,768 rows in each context, and about
  2 K rows. That is also so if it can write rows to disk.

The size of a fixed-width value is known. For texts, PyArrow and Quixote state it
in the footer. DuckDB does not for texts in a dictionary. For the second pass a text
is then taken to be as long as all that is encoded in its chunk.

The constants come from 240 cases on a 64-core Threadripper PRO 5995WX: TPC-H
SF10 `lineitem` as written by Quixote, PyArrow and DuckDB, and 16 files of
ClickBench, with K from 1 to 10,000, 18 combinations of keys, filters and
columns, and 8 or 32 threads. Each was timed in both ways. Compared with always
taking the better one, this rule loses 3.7 % on average and 1.9 s in total. The
rule before it (up to 1/64 of the rows) lost 12.2 % and 16.2 s, and one pass
always loses 60 %.

| `lineitem` by `l_extendedprice`, 8 threads | K | One pass | Two passes |
| --- | ---: | ---: | ---: |
| All columns, Quixote | 1,000 | 968 ms | 323 ms |
| All columns, Quixote | 10,000 | 998 ms | 1,098 ms |
| Key and comment, DuckDB | 100 | 287 ms | 151 ms |
| Key and comment, DuckDB | 1,000 | 504 ms | 678 ms |
| Key and quantity, DuckDB | 1,000 | 105 ms | 217 ms |
| All columns, by a product, DuckDB | 10,000 | 1,597 ms | 316 ms |

## Implementation choices and Linux measurements

Implemented decisions for the items originally left to the builder:

- **Hidden position column:** Stage-filled via `BoundPlan::emit_row_position`
  and `Project(..., row_positions)`, with `ScanProjection::require_positions`
  set on the Phase 1 key scan.
- **Eligibility threshold:** `kLateTopKMaxRows = 16384`, and `FetchPays` below
  that. For a scan without `ScanPlan::CostsOf`, `kLateTopKMaxRatio = 64` (1/64 of
  `ScanPlan::EstimatedRows()`).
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
- **Threads share large row groups:** `Fetch` splits the groups that hold winners
  into row ranges, as a normal scan does, if there are fewer of them than
  threads. A PyArrow file with three groups would otherwise be fetched by three
  threads. At most 32 threads share the work, because more get in each other's way.
- **Parquet dense-row-group coalescing:** When a row group has at least 16
  selected positions spaced denser than 1 per 4,096 rows across both ends of
  the group, Phase 2 skips offset-index loading and enables chunk-read
  widening and pair coalescing instead of issuing one read per page.
- **Phase 2 sort-key re-evaluation:** Phase 2 re-evaluates the original scan
  stage's expressions on the K fetched rows; with K <= 16,384 this was under
  5 ms in profiles and avoids carrying key columns through `RankGather`.

The measurements below are older than the skipping of rows that cannot win. Their
control handed on every row, so they show more gain for large K than there is now.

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

With parallel per-context `TopK` and multi-key first-key scalar screening, the
previous 8-thread two-key regression (`ORDER BY l_extendedprice DESC,
l_orderkey ASC`) is resolved across every layout and `K = 10..16,384` (8T
speedups vs eager control: 1.19x–6.21x on Quixote-written Parquet, 1.07x–3.62x
on PyArrow-written Parquet, 1.83x–5.79x on the 92-RG file; 16T: 1.26x–5.77x,
1.16x–3.66x, 1.54x–4.09x), lifting the temporary 512-row parallel multi-key
cap. Formal two-seven-block frozen series and Apple Silicon qualification
remain pending.

Vortex screen (Linux x86-64, the E1 SF1 `lineitem` files plus `row_id`, which
hold identical data in Quixote-written Parquet and Vortex; 5-run medians, 4 I/O
threads, host load about 25 on 128 CPUs). The eager control makes
`l_linenumber` a modulo, which can fail, so the rewrite declines. Every late
result matched eager exactly.

| Order | Threads | Vortex late vs eager, K = 10 / 100 / 1,000 / 10,000 | Parquet late vs eager, same K |
| --- | ---: | --- | --- |
| `l_extendedprice DESC` | 1 | 21.7× / 14.6× / 13.5× / 7.4× | 14.7× / 6.2× / 1.6× / 1.2× |
| | 8 | 15.4× / 5.2× / 2.8× / 3.5× | 11.0× / 5.1× / 1.3× / 1.3× |
| | 16 | 12.1× / 3.7× / 2.6× / 3.0× | 9.3× / 4.4× / 1.3× / 1.2× |
| `l_extendedprice DESC, row_id` | 8 | 13.7× / 4.9× / 3.0× / 3.3× | 10.8× / 5.2× / 1.4× / 1.2× |
| `l_comment DESC` | 8 | 3.6× / 2.4× / 1.8× / 2.0× | 2.6× / 2.3× / 1.2× / 1.1× |

Vortex keeps more of the gain at large K, as in E3: at 8 threads and K=10,000,
late Vortex took 151 ms against 271 ms for late Parquet. Eager Vortex itself
does not speed up past 8 threads here (about 430 ms at both 8 and 16), because
Vortex decodes on the four I/O workers. Formal seven-block series and Apple
Silicon measurements are pending for Vortex as well.
