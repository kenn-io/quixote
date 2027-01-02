---
type: Explanation
title: "Group lookup on x86 and Apple Silicon"
description: "Evaluate group lookup algorithms for x86 and Apple Silicon."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T10:59:17Z" }
---

# Group lookup on x86 and Apple Silicon

## Current decision

Groupings use the original linear lookup in the table of each context, and
SwissTable lookup in hash partitions. A partition that only counts the rows of
each number uses a third table if its rows wait until the input ends, see
[below](#counts-of-a-number). And a fourth one counts hashes, where only the
groups with the most rows are wanted, see [below](#counts-of-hashes). Two
replacements for the linear lookup were tried:
Acero's batched SwissTable algorithms for every grouping, and a fingerprint
index. Both slowed common queries down, so neither was adopted.
Their code is no longer in the tree. Read it in
[the last commit that has it](https://github.com/kenn-io/quixote/tree/0d38c2f70fa4e223d7ede85e8f5d948b68cf5362), where
`QUIXOTE_EXPERIMENTAL_ACERO_GROUPING` turns the first one on and
`src/group_index.{h,cc}` is the second. The rest of this page says how they
worked and what they measured.

Eligible groupings switch to hash partitions and SwissTable lookup once a context passes
131,072 groups, fewer with more than eight contexts, or 16,384 with less
than 64 MiB per context. A context may hold more if its groups repeat and the
table still fits its share of the last cache (`RadixGroupState::TableLimit`).
For large inputs the contexts also count their groups together
(`GroupCensus`), and switch as soon as there are more than that limit.
Once 85% of the input is read they keep their tables, since to move the groups
would cost more than the rest of the rows can gain. That share is counted for all
contexts together, without what the scan skips. How much one of them has read, or how many rows it has for each
group, is chance, and the same query has to divide in every run or in none.
Other groupings and the initial per-context tables keep the original lookup.
Its [measurements](https://github.com/kenn-io/quixote/blob/9a5c7db2a1eafee3c9163cd1e1d5934cab4c6dd5/docs/development-progress.md#hash-partitioned-grouping-for-many-groups)
cover whole queries on Linux x86-64 and on an Apple M5 Max. The largest groupings
(`l_partkey, l_suppkey` and 6.0 million string keys) are two to four times
faster on both. The contexts share a `BudgetResource`. Its normal allocation
and deallocation paths use atomic counters (#257), so handing groups to
partitions does not serialize on the resource mutex. Export still takes the
mutex to transfer live bytes from working to held memory. With this change
the skewed integer key was 17% slower at 18 threads on the M5 Max, compared
with 130% slower when every allocation took the mutex. That loss, four slower
ClickBench queries and slower string-key groupings that spill are accepted.

With little memory for the number of contexts, only one of them begins a table. If the
keys come in no order, the table of each context gets nearly all groups, so many
contexts could fail where one does not. After a step it shows how often keys repeat,
and that tells how large the tables become. Then as many contexts join as have room,
twice as many each time (`Pipeline::MayGroup`). The hash partitions wait as long as the
tables fit, because for a few thousand groups they take several times as long.

Keys in order need no lookup. Each context appends its groups, and these need no merge
if the batches of all contexts follow one another. The smallest and the largest keys of the
row groups of a file, or some keys of a table, show beforehand if that cannot be
(`Pipeline::OutOfOrder`). A few rows may be at another place, as where a sorted file was
changed later, or where the files of two days overlap a little (`LateRows`). Each context
keeps the rows that do not fit into its order in groups of their own, at most one row in
32. After the input these groups are added to the others, and so are those where two
batches have keys in common, at most one group in 16. With more of them the partitions
take less time. This is for a single key that is a whole number or a date, and not for a
query that may write to a disk.

The November 16 decision supersedes the earlier choice to avoid SwissTable
in the initial numeric grouping implementation (provenance in
[slice4-grouping-provenance.json](slice4-grouping-provenance.json)). Reuse the
lookup algorithms while adapting their allocation and error handling to Quixote.
This does not require Arrow's arrays, builders, compute registry or
thread-indexed aggregate state.

### Counts of a number

In `SELECT UserID, count(*) ... GROUP BY UserID` the rows of a partition can
wait until the input ends, if there is memory for them
(`RadixGroupState::Defer`). Then one thread gets all of them at once. If the key
is one whole number, date or time, and nothing but `count(*)` is asked for, it
counts them in a `NumberCounts` (`src/number_counts.h`). Only `UBIGINT` does not
have this path.

SwissTable finds the number of a group, and the key and the count of the group
lie in two arrays. At least three places of the memory are read for a row. In
`NumberCounts` a slot holds the number and its count, so it is one place. The
slot comes from the upper bits of the hash, the next free one follows, and at
most three quarters of the slots are taken. Afterwards only the numbers that can
be among the first become groups. The table takes up to twice as much memory as
SwissTable with its arrays, so a partition does without it if memory is short.

Compared with SwissTable for the same waiting rows, best times in turns:

| Query | SwissTable | `NumberCounts` |
| --- | ---: | ---: |
| ClickBench 15, `UserID`, x86-64 with 16 threads | 108 ms | 89 ms |
| ClickBench 35, `ClientIP`, x86-64 with 16 threads | 96 ms | 81 ms |
| 40 million rows, 8 million numbers, Apple M2 with 8 threads | 176 ms | 134 ms |
| 40 million rows, 20 million numbers, Apple M2 with 8 threads | 272 ms | 193 ms |

It is not for other groupings:

- While input still arrives, a table has to ask for memory before it grows, and
  has to be written to disk if there is none. `GroupState` can do both.
- A slot with more values than one gets larger, and then a free slot costs as
  much as a taken one. SwissTable stores the values without gaps.

### Counts of hashes

`SELECT UserID, SearchPhrase, count(*), ... ORDER BY count(*) DESC LIMIT 10`
wants ten of 24 million groups. If the rows wait until the input ends, each has
32 bits of the hash of its key. `RadixGroupState::GroupTheBest` first counts the
rows of each hash in a `HashCounts` (`src/number_counts.h`), with eight bytes for
each. Then only the rows of about 1,000 of the most frequent hashes become
groups, with their texts and sums.

This is exact. Keys can share a hash, so the count of a hash is at least the
count of each of its keys. If as many groups as are wanted have at least as many
rows as any hash that was left out, they are the best. Else all other rows become
groups, too. With ties that matter, because there is a second sort key, they need
more rows than any such hash. `PartitionHooks().choice_mask` leaves fewer bits of
the hashes, so that a test can see all of that.

A query fails if the sum of any group does not fit into its type, also of a group
that nobody gets to see. So a group may be left out only if its sums fit. It has
fewer rows than the hashes that were chosen, and the count has looked for the
largest value too, so that is known without its sum. If the sums might not fit, or
if there is no room for the counts and a group for each row, all rows become
groups.

The counts are of no use if most rows would have to become groups anyway. That is
so if all keys have equally many rows and a second sort key decides between them.
A partition sees that after the count and groups all rows at once. If that happens
in more partitions than gain by the counts, the next ones do not count.

Compared with a group for each key, best times in turns, x86-64 with 16 threads:

| ClickBench query | all groups | the best |
| --- | ---: | ---: |
| 12, a text | 205 ms | 175 ms |
| 16, a number and a text | 387 ms | 304 ms |
| 18, two numbers and a text | 650 ms | 501 ms |
| 32, two numbers, with a sum and an average | 570 ms | 396 ms |

`RadixGroupState::GroupTheBestPrefixes` does the same for the keys with the most
different values of a column. [engine.md](engine.md) says how that goes with
`count(DISTINCT)`.

One whole number that is only counted stays with `NumberCounts`, which reads each
row once and is up to a tenth faster than this.

## Acero batch lookup

Source is the clean Arrow pin
`9b34c4a6a8856212b885f6a1e934795af04f3192`, not the research worktree's edits:

- `cpp/src/arrow/compute/key_map_internal.{h,cc}` provides `early_filter`,
  `find`, `map_new_keys`, compact group IDs and growth.
- `cpp/src/arrow/compute/key_map_internal_avx2.cc` supplies batch filtering
  and group-ID extraction with runtime-gated AVX2/BMI2.
- `cpp/src/arrow/compute/row/grouper.cc` shows the complete call sequence and
  key-comparison/append callbacks. Its minibatches start at 128 rows and grow
  to 1024. Quixote's 32768-row invocation must split into those minibatches.

Port these stages together. Merely comparing control bytes with SIMD leaves
row-at-a-time lookup dependencies intact. Keep Acero's eight-slot blocks,
stamp search, selection handling, duplicate insertion and resize algorithm.
Its table uses 32-bit hashes; qualify the matching hash path as part of the
port, including deliberately colliding hashes. Do not silently truncate and
assume the existing 64-bit hash has equivalent behavior.

The plan for the port was:

1. Copy the selected clean-pin files with source hashes and Apache attribution.
   Adapt private buffers and temporary vectors to context-owned budgeted PMR
   storage, and Status returns to exceptions. Use dense payload equality/append
   callbacks for numeric keys; retain the row encoder as the UTF-8 reference.
   Preserve failure-destructibility and never resume a failed context.
2. Integrate batch mapping in ingestion and context merging. Keep cancellation
   and query rotation bounded by the existing invocation contract. Test repeated
   new keys in one minibatch, stamp/hash collisions, growth, null/tuple equality,
   sliced inputs, resource exhaustion and cleanup through both public APIs.
3. Retain Acero's portable implementation and gated x86 kernels. Implement
   NEON equivalents for the batch operations, with scalar/native agreement,
   tails, offsets and guard-page coverage on Apple Silicon. The experiment's
   NEON control matcher alone does not qualify this port.
4. Run the same public-query comparisons against the original lookup and frozen
   fingerprint versions on both hosts. Include ingestion, final merging, CPU
   and live memory. Adopt only after whole-query evidence supports it; the
   original Acero/page and mixed-query latency gates remain independent.

## Portable Acero port

`src/swiss_table.{h,cc}` carries the portable filter/find/new-key mapping
and two-pass growth algorithm. The
[source receipt](acero-swiss-table-provenance.json) identifies every original
file by the clean-pin hash. Blocks keep Acero's reversed eight-byte stamps
and compact group IDs; temporary vectors use its padded LIFO discipline.
PMR vectors replace Arrow buffers, exceptions replace Status, and memcpy-based
loads avoid aliasing typed PMR storage through a different integer type.

The portable port landed as a standalone test in PR #9. The build option used
it for both ingestion and context merging. See the
[benchmark and qualification commands](https://github.com/kenn-io/quixote/blob/0d38c2f70fa4e223d7ede85e8f5d948b68cf5362/benchmarks/experiments/group_index/README.md).

In that build, key expressions produced dense selected values, validities
and Arrow's 32-bit integer hashes. Ingestion and merging split input into up to
1024 keys per lookup. The table
stores dense IDs and uses exact key and validity checks for hash collisions.
Keys, accumulators, table storage and reusable scratch belong to the query
budget. Empty contexts allocate no table. Finalization drops lookup storage
before publishing batches and keeps the existing 32768-group merge quantum.

The focused tests cover duplicate and null keys, equal hashes, wrapped
overflow, all three group-ID widths, non-full minibatches, repeated lookups,
allocation/callback failure, filtered offsets, and merge cancellation. The
candidate's initial screen used the portable filter on Linux. On Apple
Silicon, NEON compares two eight-byte blocks at a time.
It keeps Acero's synthetic last-slot hit for full blocks and uses the portable
filter for tails. Exact comparisons, overflow lookup and group-ID extraction
still use the portable implementation.

## Acero integration screen

On November 19, the public grouped-query probe validated every returned key,
sum and count. Each shape ran seven randomized pairs with 1,048,576 input
rows and four timed queries per process. The Apple comparison ran all three
images in each block. Ratios are median throughput relative to the original
linear lookup. Values above 1 favor the candidate.

| Shape | Linux portable | Apple M4 portable | Apple M4 NEON |
| --- | ---: | ---: | ---: |
| 1024 groups, one worker | 0.321 | 0.664 | 0.754 |
| 1024 groups, four workers | 0.388 | 0.665 | 0.800 |
| 262144 groups, four workers | 0.809 | 0.872 | 0.923 |
| Skew, four workers | 0.674 | 0.801 | 0.848 |
| Null keys, four workers | 0.428 | 0.668 | 0.801 |
| Two keys, four workers | 1.064 | 1.100 | 1.187 |
| Two nullable keys, four workers | 0.881 | 0.843 | 0.886 |

Apple stack samples from the one-worker case put the starting-block filter
at the top of the leaf counts. In a separate paired run, the NEON filter
improved the two low-cardinality cases by 18–20% over portable, winning all
seven pairs on each. The direct comparison against the original still shows
20–25% lower throughput on those cases. Linux portable used 3.12× the original
CPU time on the one-worker case. The integration still needs to meet the
performance target before adoption.

## Regression investigation

With the portable implementation on Linux, a one-worker profile attributed
28% of CPU samples to key preparation, 23% to the starting-block filter, and
19% to exact comparison. In the four-worker profile the same loops accounted
for 28%, 26%, and 16%. The generated code reloaded the staging buffers and
computed a variable row stride for each value.

Single-key grouping now fills keys, validity and hashes in 1,024-row
minibatches. It keeps the group IDs for the existing accumulator passes.
Comparisons choose the key width and selection once per batch. The lookup
counts candidate bits once and compacts missing IDs by word with a bounded
tail load. A C++ query grouping 32,769 rows into two groups now succeeds in
224 KiB of working memory. The previous integration exhausted that budget.
That case measures whether the query fits, while peak live memory across the
benchmark matrix remains unmeasured.

The x86 path uses Acero's eight-key AVX2 filter. A lane sign-bit mask replaces
the BMI2 extraction. On M4, a follow-up profile and disassembly showed repeated
loads of block metadata in the NEON filter. Holding the metadata outside the
loop and emitting four independent pairs per match byte brought both low-cardinality
cases closer to parity. Scalar group-ID extraction also keeps block stride and
shift outside the row loop.

Two independent seven-block series compared the Acero candidate at `9033b2b`
with the original linear lookup. Each process ran four timed queries over
1,048,576 rows and checked every result. Ranges show the two series medians
for throughput.

| Shape | Linux AVX2 | Apple M4 NEON |
| --- | ---: | ---: |
| 1024 groups, one worker | 0.761–0.830× | 0.998–1.044× |
| 1024 groups, four workers | 0.808–0.823× | 0.955–0.986× |
| 262144 groups, four workers | 0.896–0.984× | 0.969–1.014× |
| Skew, four workers | 0.987–1.029× | 0.909–0.943× |
| Null keys, four workers | 0.827–0.875× | 0.977–1.016× |
| Two keys, four workers | 1.216–1.271× | 1.395–1.396× |
| Two nullable keys, four workers | 1.018–1.032× | 1.026–1.038× |

Linux one-worker CPU use fell from 3.12× the original to 1.20–1.31×.
Non-null tuples won all 14 pairs on each host. Linux low-cardinality single
keys and M4 skew still lose. The original lookup stays in production.

On Linux the revised low-cardinality profiles still spend 9–10% of samples
extracting group IDs. A separate AVX2 gather trial improved one-worker
throughput by 2–3% over the revised candidate. The nullable tuple case lost
4% in one series and gained 2% in the other. The trial adds another gather
to a path that already loads the same blocks during filtering. It stays in
the measured research artifacts. Sharing block loads between filtering and
ID extraction was the next lookup experiment.

## Fused single-key lookup

The optional SwissTable filter uses the same block addresses to find the first
stamp match and fetch its compact group ID. AVX2 processes eight hashes at a
time. NEON compares pairs of blocks. The single-key path checks the candidate's
value and validity directly, then follows Acero's existing collision and insert
paths. Tuple lookup still uses the batch callbacks.

Each entry below shows the first and second independent seven-block series on
Linux x86-64. Wall time covers four complete queries over 1,048,576 input rows.
The four variants ran in randomized order within each block. Ratios are medians
of paired throughput ratios. The linear and fused builds used the same source
and compiler flags with `QUIXOTE_EXPERIMENTAL_ACERO_GROUPING` OFF and ON.
“Previous” is the original experimental executable from the November 19 capsule.

| Grouping query | Linear ms | Fused SwissTable ms | Fused / linear throughput | Fused / previous SwissTable throughput |
| --- | ---: | ---: | ---: | ---: |
| 1,024 groups, 1 worker | 20.64 / 21.28 | 32.36 / 31.11 | 0.683× / 0.709× | 0.791× / 0.833× |
| 1,024 groups, 4 workers | 7.51 / 7.46 | 10.47 / 10.77 | 0.707× / 0.690× | 0.870× / 0.860× |
| 262,144 groups, 4 workers | 134.47 / 148.71 | 154.48 / 148.15 | 0.861× / 1.013× | 1.004× / 0.972× |
| Skew, 4 workers | 23.85 / 25.12 | 25.34 / 25.64 | 0.911× / 0.978× | 0.976× / 0.970× |
| Null keys, 4 workers | 8.79 / 8.88 | 12.10 / 11.98 | 0.742× / 0.750× | 0.876× / 0.913× |
| Two keys, 4 workers | 30.81 / 31.19 | 25.90 / 25.44 | 1.185× / 1.277× | 0.997× / 1.014× |
| Two nullable keys, 4 workers | 34.39 / 34.92 | 33.67 / 34.28 | 1.000× / 1.000× | 1.005× / 1.021× |

The linear lookup stayed the default. Batching improved the first prototype,
but low-cardinality single-key queries still ran slower than both the linear
lookup and the previous experimental binary. Non-null tuples retained their
throughput advantage over linear. The nullable tuples were at parity.

The first fused prototype resolved each candidate immediately after reading its
block. It ran at 0.583× and 0.565× linear throughput for 1,024 groups with one
worker. Both trials and the historical executables are in the Linux evidence
capsule. Its research results directory is `quixote-fused-simd-20261129`.
The archive SHA-256 is `31a23a9dd8c83fccf1e4f29ed06dee72fa2e88e14e4d3cec40d0047694d8be96`.
It contains the measured executables, source, Q6 inputs, build flags and raw
results. The [recipe](https://github.com/kenn-io/quixote/blob/0d38c2f70fa4e223d7ede85e8f5d948b68cf5362/benchmarks/experiments/group_index/fused.toml)
replays all seven shapes.

## Fingerprint experiment

Quixote copied Arrow's integer hash primitives, not Acero's SwissTable or row
encoder. The experiment kept the dense group IDs, keys and accumulators and
replaced only the private index.

The index stores a seven-bit hash fingerprint beside each uint32 group ID.
Probe aligned groups of 16 control bytes; candidate fingerprints still require
exact key/validity equality. Empty slots use a distinct high-bit marker. Linear
group probing wraps at a power-of-two capacity. No deletion or tombstones are
needed. Keep the existing maximum 50% occupancy for the first implementation.
Allocation and rehashing use the query's PMR resource. Commit an index entry only
after its payload exists; failure leaves the context destructible.

The experiment avoided Acero's callback and memory interfaces and postponed
variable-width keys. Its results below do not justify continuing that approach.

The dependent PRs separate these components:

1. `src/group_index.{h,cc}` and GroupState integration. Test collision chains,
   wraparound, tag collisions, growth, reuse, exact equality and PMR failures.
   Existing public grouping tests retain null, tuple, merge and lifetime gates.
2. Native SSE2 and AArch64 NEON control-byte matching. Scalar matching remains
   the portable implementation and test oracle. Check every tag, lane and empty
   position, bounded loads, native instruction generation and actual Mac runs.
3. Reusable public-API grouping benchmark and runner recipes. Compare the
   original scalar index and fingerprint variants on cardinality, skew, tuples
   and nulls, including complete grouped queries and context merging. Qualify
   installed Python/C++ artifacts. Keep exact measured images and raw output.
4. Preserve a direct home-slot hit and use SIMD for displaced candidates. IDs
   use zero for empty and ID+1 for occupied slots. With no erasure, an empty home
   cannot hide an equal key later in the probe. Rotate empty-lane selection from
   the home lane, including wraparound. Keep the common GroupState hit small
   enough to inline; collision lookup and insertion use an out-of-line method.

No public API, executor or output-order changes. No new speed claim until native
measurements support it; these grouping checks do not replace the original
Acero/page throughput and mixed-query latency gates.

Control matching uses baseline SSE2 on x86-64 and NEON on AArch64, with bounded
16-byte loads and no optional ISA flags. NEON compares all lanes and reduces
weighted low/high halves to masks; every bit position agrees with the scalar
oracle. The [Arm intrinsic reference](https://arm-software.github.io/acle/neon_intrinsics/advsimd.html)
specifies these baseline operations. Tests also exercise every mask pattern and
unaligned loads, including a final group immediately before a guard page.

## Owning-query measurements

The first fingerprint table and the home-probe revision both pass functional
checks, but neither clears the performance target.
The original linear table remains the comparison, including cases where it wins.

Median throughput relative to that original, with values above 1 faster:

| Shape | Linux SIMD | M4 SIMD | Linux home | M4 home |
| --- | ---: | ---: | ---: | ---: |
| 1024 groups, one worker | 0.699 | 1.231 | 0.776 | 0.921 |
| 1024 groups, four workers | 0.755 | 1.252 | 0.798 | 0.900 |
| 262144 groups, four workers | 0.782 | 0.889 | 0.787 | 0.870 |
| Skew, four workers | 0.824 | 0.961 | 0.992 | 1.119 |
| Null keys, four workers | 0.832 | 1.166 | 0.779 | 0.996 |
| Two keys, four workers | 0.924 | 1.107 | 1.009 | 0.991 |
| Two nullable keys, four workers | 0.886 | 1.025 | 0.977 | 1.021 |

Each host runs randomized seven-block screens with 1048576 input rows and four
measured queries per process, plus a validated warmup. The initial screen has
147 processes; the home screen retains all four versions in 196 processes.
An ordered-map oracle checks every returned key, sum and count outside timing.
The frontend and compiler optimization flags match across each host's versions.

The initial GCC image outlines FindOne; the home revision removes that call.
The home revision still loses to the original despite removing that call.
Home placement and the smaller hot path changed together, so the screen does
not isolate their individual costs. The port of Acero's batch lookup came
next, as described above. Scope here is in-memory numeric grouping. The original
Acero/page, mixed-query latency and full Q1 gates remain open.
