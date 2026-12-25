---
type: Reference
title: "Development status"
description: "Record development status and qualification progress for the query engine."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T18:10:00Z" }
---

# Development status

Quixote is an experimental C++20 query engine for Apache Arrow data and local
Parquet files with Python (`quixote-engine`) and C++20 APIs.

## Current baseline (`8c70ca9`)

- **Arrow interchange and types**: Arrow C Data and C Stream interchange for 19
  nullable scalar types and nested `Struct`, `List`, `LargeList`, and `Map`
  columns.
- **Physical operators**: filters, projections, linear-time UTF-8 regular
  expressions, inner/left/right/full/semi/anti/cross joins, scalar and grouped
  aggregates, union/intersection/difference, stable sort and top-K, and window
  functions.
- **Standalone Parquet I/O**: V1/V2 reader and V2 writer for flat and nested
  columns without linking `libarrow` or `libparquet`; supports uncompressed,
  Zstd, Snappy, LZ4_RAW, and Gzip compression, plus row-group and page-index
  pruning. The reader also accepts Brotli.
- **Runtime, memory, and spilling**: work-stealing CPU thread pool with bounded
  fairness, lock-free memory accounting, optional disk spilling for sorts,
  Grace hash joins, grouped aggregates, and set operations, and `QueryProfile`
  export (JSON, OTLP/HTTP JSON, and Perfetto trace JSON).
- **SIMD**: runtime-dispatched AVX2 (x86-64) and NEON (arm64) kernels verified
  against scalar implementations.
- **Verification**: 45 native CTest suites, 1,974 Python tests (Linux) / 1,964
  Python tests (macOS arm64), 16 relocated C++ SDK consumer checks, and TPC-H
  Q01–Q22 verified against DuckDB 2.0.1 at SF 1.0, SF 10, and SF 100 on both
  Linux x86-64 and Apple Silicon.
  CI runs the native suites under GCC's ASan and UBSan on Linux: those that read
  outside data on engine pull requests, and all of them on `main`. No CI job
  covers the Python bindings, macOS or data races with a sanitizer.

## High-thread contention (`c9a3c4e`)

At 64 threads, Q22 and Q13 ran slower than at 8. Each aggregate scan morsel
woke every waiting context, and each woken context took the runtime lock about
four times before waiting again: Q22 at SF 100 woke 3.5 million contexts and
took the lock 16 million times. `c9a3c4e` removes that per-morsel wake, makes
CPU task entry lock-free, hands a finished context's successor to the same
worker, replaces the pool's park lock with atomic accounting, and lets internal
channels buffer several batches when memory allows.

Measured on the Linux workstation at SF 100, two runs each, in-process:

| Query | 8 threads | 64 threads before | 64 threads after |
| --- | ---: | ---: | ---: |
| Q22 | 0.67 s | 6.6 s | 0.38 s |
| Q13 | 2.8 s | 8.8 s | 2.1 s |
| Q02 | 0.46 s | 1.15 s | 0.61 s |

Q02 is still slower at 64 threads than at 8. It makes about 1.3 million
voluntary context switches, from many join and publication wakes that each
wake about one context. That is the next contention case to study.

### Allocation through a query's memory resource

Every allocation and deallocation through a `BudgetResource` took that
resource's mutex, and the contexts of a query share one resource. A path that
allocates often from many contexts then waits for the lock. The experimental
hash-partitioned grouping of #248 is such a path. On an Apple M5 Max at 18
threads a sampling profile put about 60% of its busy thread time in mutex wait
and wake under that resource, and a grouping by one integer key took the same
time at 6, 12 and 18 threads.

Those calls now count themselves in and out with atomics and take no lock.
`Export()` keeps the mutex, and a call that meets an export or follows one
takes it as before.

M5 Max, TPC-H SF 10 and a 40-million-row table with 6.0 million keys, `-O2`
builds of #248's head with that grouping on, 18 threads. A sample is the
better of two runs after a warm-up in a fresh process, and the table gives the
median of three. The two columns come from two runs twenty minutes apart:

| Query | Before | After |
| --- | ---: | ---: |
| `GROUP BY o_custkey` | 141 ms | 73 ms |
| 6.0 M integer keys, 85% of rows on one | 175 ms | 88 ms |
| `GROUP BY o_comment` | 366 ms | 295 ms |
| 6.0 M string keys, 85% of rows on one | 266 ms | 197 ms |
| `GROUP BY l_partkey, l_suppkey` | 370 ms | 306 ms |

In one run that alternated the two builds, the first two queries went from
140 to 73 ms and from 164 to 81 ms, and the second from 2.5 to 1.3 s of CPU
time.

The ordinary grouping, which `main` runs, does not change. With the
partitioned grouping off, builds with and without this change alternated over
14 grouping queries at 6, 12 and 18 threads: the sums of the medians differ by
0.3% to 2.5%. The largest single difference was a 57 ms query whose three
samples with the change ran from 55 to 75 ms. Not measured on Linux or on the
TPC-H queries.

### Memory kept between queries

ClickBench's large groupings spent much of their time on memory that the previous
query had just returned. At 64 threads Q18, Q32, Q33 and Q34 took about 700,000
page faults each, and the kernel cleared those pages again every time. A runtime
now keeps freed memory until it has been idle for about two seconds, at most a
quarter of its memory limit and 8 GiB. The rules are in
[engine.md](design/engine.md#memory-kept-between-queries).

One socket of a quiet dual 64-core EPYC 7763 host, compared with `8d82b4b`: the
total over a suite's queries of each query's median time, with one runtime for all
queries, a memory limit of 64 GiB and 16 GiB a query. At 32 and 64 threads, and for
TPC-H at 8, both builds took turns query by query in one process. The other rows
come from separate processes that took turns. Each total is the range over the
rounds:

| Suite | Threads | Rounds | Before | After | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| ClickBench | 64 | 3 | 8.06–8.18 s | 6.98–7.01 s | −13 to −15% |
| ClickBench | 32 | 2 | 10.39–10.52 s | 8.53–8.57 s | −18 to −19% |
| ClickBench | 8 | 3 | 26.1–26.5 s | 24.2–24.3 s | −8% |
| ClickBench, 12 queries | 1 | 3 | 113.1–114.7 s | 105.8–106.4 s | −7% |
| ClickBench, V2 files | 64 | 1 | 10.42 s | 7.95 s | −24% |
| ClickBench, V2 files | 32 | 1 | 12.94 s | 9.43 s | −27% |
| TPC-H SF 10 | 64 | 7 | 1.60–1.67 s | 1.61–1.68 s | 0 to +2% |
| TPC-H SF 10 | 32 | 2 | 1.85–1.88 s | 1.88 s | 0 to +1% |
| TPC-H SF 10 | 8 | 2 | 5.59–5.60 s | 5.59–5.61 s | 0% |
| TPC-H SF 10 | 1 | 3 | 40.8–40.9 s | 40.9–41.0 s | 0% |

The large groupings gain most: at 64 threads Q18, Q33 and Q34 take 27 to 28%
less time and Q32 39%. At 32 threads and more, one query was slower by over 2%
in every round of the ordinary files: Q10 at 32 threads, with 89 instead of 84
ms.

On a 12-core AMD Ryzen AI 9 HX 370 mini-PC with 28 GiB of memory, 12 threads and the
default limits, separate processes took turns for three rounds. ClickBench went
from 36.7 to 35.4 s (−3%), with V2 files from 40.3 to 39.3 s (−2%). TPC-H at SF 100
went from 45.5 to 43.8 s (−4%), with V2 files from 28.2 to 25.4 s (−10%). The SF 100
files fill 22.6 GiB of the page cache there, and no run had to read them again.

The price is memory while queries follow each other. After the ClickBench queries
at 64 threads the process held 8.8 GiB instead of 1.9 GiB. Three seconds later
it held 0.8 GiB instead of 1.8 GiB, because the C++ allocator had kept much of its
memory without a limit in time.

Two costs in TPC-H at 64 threads came to 3 to 5 ms and to 1 to 3% a query before
they were found:

- **glibc's own memory.** The heap hides the engine's large blocks from glibc,
  which then returned what the planner had freed after each query, and one thread
  mapped it again. The heap now frees one block of 4 MiB when it is made, from
  which glibc learns to keep more. 1 MiB was too little for a footer of 915 row
  groups, and 32 MiB left more memory behind for no gain in time.
- **A second read of a shared counter.** After each allocation the check for room
  read the bytes in use again. With 64 threads that moved the counter's cache line
  once more for everyone. It now uses the value that the claim returned.

What is left at 64 threads cannot be told from chance. In three rounds TPC-H took
0.2 to 0.8% more time with this change, and −0.2 to 0.6% more with the old code
when the new file was only linked in and never used.

What did not work:

- **Whole blocks by size.** Blocks of one query rarely fit the next. With 1 GiB
  kept, ClickBench at 64 threads took 9.0 s against 7.8 s without, and with 8 GiB
  7.5 s.
- **Taking kept memory from any part of the heap.** The small buffers of a scan
  went round between the threads. Each thread used 9 MiB in turn where 1.4 MiB
  were in use, and Q6 took 12 to 22% more user cycles for the same instructions.
- **Other ways to choose a block.** Parts by core instead of by thread, the block
  freed last first, block starts spread over the page, and sharing between threads
  only from 16 MiB on gained nothing.

Nothing is kept on macOS and Windows, where it has not been measured.

### Large pages while none are free

For arrays from 32 MiB on the engine asks Linux for pages of 2 MiB. If no free
block of that size is left, Linux stops the thread and moves other pages until
there is one. The engine now asks for at most half of what `/proc/buddyinfo`
shows as free on the node, less what the runtime has asked for already.

Three as-of joins against one billion rows (61 GB at the peak) on a workstation
with 64 cores and 512 GB that had been up for 16 days, 32 threads, a new process
each time, the variants in turn. Other work kept 70 to 180 threads busy, so read
the system CPU time before the wall time:

| State | Never asks | Always asks (before) | Asks for free ones |
| --- | ---: | ---: | ---: |
| One query, 31 to 45 GB in large blocks: wall | 11–14 s | 9–15 s | 10–13 s |
| the same: system CPU | 117–133 s | 85–118 s | 99–119 s |
| Two processes at once, memory short: wall | 19, 19, 32 s | 53, 52, 58 s | 20, 20, 56 s |
| the same: system CPU of each | 175–230 s | 1,086–1,306 s | 155–483 s |

The two processes need more memory together than was free. Linux then splits the
large blocks for ordinary pages before the engine gets to use them, so waits
remain in such a state. TPC-H SF 100 asks for 0.5 GB and ClickBench for 1.5 GB in
all, and there the variants do not differ by more than the noise.

Filling memory alone shows both sides. With enough free blocks large pages take
less than half the CPU time, from blocks of 4 MiB on. Once they ran out, filling
48 GB took 26 to 53 s instead of 1.9 s. Timing the first page of every 64 MiB
instead of reading the free blocks failed for blocks of 8 GB (7 and 16 s instead
of 2.4 s): the first pages say nothing about those that follow.

## Scaling past 32 cores (`ecad311`)

At SF 100 the 22 TPC-H queries took as long on 64 cores as on 32, and kept
only half of the 64 cores busy. Four causes are fixed:

- **Planning read the Parquet footer slowly on one thread.** Each `lineitem`
  scan spent 115 to 220 ms building objects for 146,000 column chunks. Row
  groups are now decoded in place.
- **Scans that publish in file order stalled together.** A scan feeding a
  join's build side could hold one or two finished batches per context, so 64
  contexts each read a row group and waited for the slowest. A filtered scan
  can now run 16 batches ahead while few rows are waiting.
- **Memory claims retried without bound.** Every allocation claimed budget
  bytes in a compare-and-swap loop that the other threads kept invalidating.
  A claim is now one subtraction, settled exactly when the budget is nearly
  used up.
- **Ordered join probes waited their turn.** A context that finished a later
  4,096-row range waited for every earlier range, and each finished range woke
  all the waiters. Finished output is now parked in order and the context goes
  on probing.

Sum of the best of three runs per query, one socket of the dual EPYC 7763
host, one thread per pinned core:

| Cores | Before | After | Context switches before | After |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 22.3 s | 16.6 s | 7.6 million | 2.2 million |
| 32 | 22.5 s | 19.6 s | 1.8 million | 0.72 million |
| 16 | 32.9 s | 30.8 s | 0.44 million | 0.23 million |

At 8 cores the total is 52.8 s with these changes; the baseline was not
measured with the same script. No query is more than 2% slower at 64 or 32
cores. These are not the published benchmark numbers: they come from a
diagnostic script, not `benchmarks/tpch/suite.py`.

### Parquet scans with few surviving row groups

ClickBench Q39 prunes 396 of 400 row groups on the 100-file, 100M-row
dataset. Only four workers could decode the remaining groups. When at least
two contexts are available per surviving group, flat scans can now divide
large groups into contiguous row ranges. Each reader seeks by offset index
or walks the page headers. Source row ordinals preserve output order across
range boundaries. Nested scans, position fetches, covering key checks and
scans that share selected rows or decoded pages keep whole groups.

Warm SQL medians against `c9653b65` on Linux (Threadripper PRO 5995WX,
four I/O threads). Two series of seven alternating pairs started in opposite
orders. Times include planning, collection and Arrow conversion. The Q36–42
rows use the median of each run's total.

| ClickBench | Physical cores | Before | After |
| --- | ---: | ---: | ---: |
| Q39 | 8 | 238.2 ms | 136.8 ms |
| Q39 | 16 | 176.7 ms | 108.3 ms |
| Q39 | 64 | 186.7 ms | 84.5 ms |
| Q36–42 | 8 | 424.0 ms | 291.4 ms |
| Q36–42 | 64 | 405.7 ms | 245.1 ms |

A separate Q39 trace at 64 cores showed 16 ranges across four groups.
Readers can repeat header reads and decode the same dictionary or boundary
page. On these unindexed files Q39 read 49.3 MB, up from 33.1 MB. Median
user CPU rose from 565 to 787 ms. Median peak working memory rose from 185
to 278 MiB at eight cores and from 176 to 282 MiB at 16 cores.

At 64 cores Q20–29 retained all 400 groups. Seven pairs put their combined
median at 1,746 ms, down from 1,758 ms. TPC-H SF100 Q01/Q06/Q09 together
rose from 2,053 to 2,088 ms. In a separate 14-pair comparison the Q06 median
rose from 210 to 216 ms. Both builds scanned 9,148 whole groups and issued
45,740 reads for Q06. These diagnostic runs leave a possible regression on
many-group scans. Apple Silicon remains unmeasured.

### Q13's count merge

Q13 counts orders per customer. Each context originally counted into its
own array over the customer key range, about 30 MB each. At the end of the
scan one context added all the arrays, 32,768 keys per invocation, and
then freed them: 1.2 s on one thread with 64 contexts, while the scan itself
took 0.7 s. That is why Q13 was slower on 64 cores than on 32. The earlier
note here blamed the 8-partition group merge, which Q13 does not use.

The contexts now split the key range between them to add the arrays, each
frees its own, and all of them emit the merged counts. Best of three runs,
same host and script as above:

| Cores | Q13 before | Q13 after | All 22 queries before | After |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 2,087 ms | 1,014 ms | 16.47 s | 15.44 s |
| 8 | 3,238 ms | 3,146 ms | 52.52 s | 52.38 s |

Q22 also got faster, from 428 ms to 336 ms at 64 cores. Four
queries measured 3% to 12% slower in that sweep (Q16, Q18, Q17, Q05). Seven
more runs of each build, alternated twice, put them within 3% of each other.

### Dense counts in Q13

With 64 contexts at SF100, most customers that a context sees appear just
once. The membership bitmap records that first order. Each block of 65,536
keys stores repeats as 16-bit offsets. A block switches to direct counters
for a new null-only group, after 16,384 repeats or when it receives counts
from another context. Empty ranges cost no counters. Hot keys still use
the overflow map. Scans with at most 16 contexts or a domain of at most
65,536 keys keep flat counters.

Q13 on SF100 Parquet, Linux x86-64, Threadripper PRO 5995WX, one thread per
physical core, GCC 15.2 at `-O2`. A is `c9653b65` and B is `e6d672c4`.

| Metric | 64 cores A | 64 cores B | 8 cores A | 8 cores B |
| --- | ---: | ---: | ---: | ---: |
| Wall time (ms) | 571.27 | 436.85 | 2,163.75 | 2,154.06 |
| Peak working memory (MiB) | 2,481.8 | 484.6 | 312.3 | 312.3 |
| Peak process RSS (MiB) | 2,653.6 | 879.6 | 452.6 | 456.4 |
| Minor faults | 146,886 | 147,305 | 42,610 | 45,055 |
| User CPU (ms) | 27,622 | 21,831 | 16,678 | 16,569 |
| System CPU (ms) | 2,894 | 1,269 | 477 | 502 |
| Voluntary context switches | 18,616 | 16,154 | 1,150 | 1,068 |

Two series of seven pairs alternated A/B and B/A, starting in opposite
orders. Each process warmed up once and ran twice. The table shows medians
over the 14 process medians, with the high-water mark per process for RSS.
Paired wall time fell 23.8% and 22.6% at 64 cores (14 wins) and 0.40% and
0.19% at eight (10 wins). Eight-core wall time was effectively unchanged,
with more minor faults and slightly higher system CPU time.

Linux used transparent huge pages on request (`madvise`). The old 32 MiB
arrays qualified for that hint. At 64 cores minor faults barely changed
and the host recorded no direct compaction stalls during the comparison.
With transparent huge pages disabled only for the benchmark processes,
another 14 pairs showed the effect on ordinary pages. A incurred 667,446
minor faults and took 803 ms. B incurred 181,422 and took 464 ms.

In seven separately profiled 64-core pairs the median span from the first
to last customer count merge event fell from 20.54 to 6.15 ms. Separate
context-switch traces of two executions per build found fewer switches
in futex waits under `Pipeline::InvokeBatch` (20,600 to 16,942),
`ThreadPool::Run` (7,978 to 5,965) and `JoinState::Invoke` (3,647 to 3,303).
These counts cover resolved user stacks only.

In an eight-core check, 33,552,384 of 33,554,432 rows had the same key.
Skipping empty ranges cut median time from 44.9 to 35.3 ms for keys
0, 1 and 12,000,000. With keys 0, 1 and 7 it stayed near 21.5 ms.

The driver called `_execute_query` in `benchmarks/tpch/eval.py` and checked
each result against DuckDB 2.0.1. Wall time includes planning through Arrow
conversion. CPU, faults and switches use `getrusage` deltas around the call,
including runtime setup and teardown. The equivalent query command is

```sh
for n in 64 8; do
  taskset -c "0-$((n-1))" uv run --no-sync python benchmarks/tpch/eval.py \
    --data-dir "$SF100" --build-dir build/profile --threads "$n" --io-threads 4 \
    --mode benchmark --queries 13 --runs 2 --memory-limit '8 GiB' \
    --query-memory-limit '8 GiB' --require-all
done
```

### Distinct counts of skewed keys

`COUNT(DISTINCT v)` by `k` first finds the distinct pairs `(k, v)` and then
counts the pairs of each `k`. If `v` was declared without nulls, one stage did
both. It split the pairs by `k` alone, so that one context owned each key and
could count it. If one key has most of the pairs, that context works while the
others wait. In ClickBench Q10 one of 165 phone models has 92% of the pairs.
With nulls allowed, two stages ran instead and had no such limit. So Q10 took
four times as long at 64 threads on files that declare their columns required as
on files that do not (#418).

The plan depended on nulls only because the binder writes `COUNT(v)` as
`COUNT(*)` where `v` cannot be null, and the shortcut knew just that form. Now
both take the shortcut, and no context has to own a key. The first stage may
return several partial counts for a key, and the next one adds them up:

- **At the end of input** the pairs still split by key. A sample of 128 pairs
  for each context finds the keys that have more pairs than a partition should
  hold. Only their pairs split by key and value. If there is no such key, every
  count is complete, and the next stage passes the rows on as they come.
- **With many pairs** the first stage now uses the same hash partitions as any
  other grouping, by key and value. Each partition counts its pairs by key before
  it hands them on, if that saves the next stage at least a quarter of its rows.
  The first pairs of a partition tell: Chao's estimator takes the number of keys
  from those seen once and twice.
- **After a spill** the pairs of a partition go to the next stage as they are. A
  second pass over the disk to count them is gone.

One socket of a quiet dual 64-core EPYC 7763 host, `-O2` builds of `669f62b0` and
this change, so before #416 and #422. With 64 threads: range of nine runs in three
alternating rounds. With 32 threads: median of two runs. With 8 threads: one run.
DuckDB wrote the ClickBench files, as Parquet V2, and declared every column
required.

| Query, required columns | 64 threads | 32 threads | 8 threads |
| --- | ---: | ---: | ---: |
| ClickBench Q10: users by phone model | 262–290 → 65–80 ms | 277 → 76 ms | 316 → 165 ms |
| ClickBench Q11: users by phone and model | 236–263 → 70–81 ms | 251 → 85 ms | 322 → 181 ms |
| ClickBench Q13: users by search phrase | 266–285 → 280–304 ms | 475 → 344 ms | 1,350 → 1,015 ms |
| `URL`s by `RegionID` | 3.00–3.29 → 1.74–1.92 s | 3.28 → 2.20 s | 6.32 → 4.48 s |
| Regions by search phrase | 325–405 → 300–310 ms | 499 → 379 ms | 1,354 → 1,264 ms |
| TPC-H Q16, SF 10 | 50–80 → 50–58 ms | 48 → 47 ms | 108 → 38 ms |
| TPC-H Q16, SF 100 | 128–159 → 129–139 ms | 156 → 151 ms | |

On the published ClickBench files, whose columns allow nulls, `URL`s by `RegionID`
took 5% less at 64 threads, and the other queries stayed within 2%. At 32 threads
the 43 ClickBench queries went from 10,321 to 10,327 ms and the 22 TPC-H SQL
queries at SF 10 from 1,746 to 1,750 ms, as sums of medians over three alternating
rounds, with every answer checked.

Q10, Q11 and Q13 ran again on `8d82b4bf`, nine times each. Q10 and Q11 gained the
same. Q13 is the query that gets slower:

| Q13 | 64 threads | 32 threads |
| --- | ---: | ---: |
| Required columns | 276 → 287 ms | 442 → 337 ms |
| Nullable columns | 275 → 289 ms | 316 → 330 ms |

It has 10.7 million pairs with 6.0 million keys, and no key is large. For required
columns the old plan merged by key, so its counts were final. The partitions split
by key and value, so nearly all pairs go through a second grouping. In return no
pair is held twice, and with 8 or 32 threads that saves more than the second
grouping costs. For nullable columns the second grouping was there before. It
counted rows then, and now it adds up a number for each.

Memory. The smallest limit without a spill directory was compared for about 260
random queries. In sum it fell by 21%. A count of distinct texts by a required
key, with 150,000 rows on four contexts, needed 40 MiB and now 16, because pairs
whose values are mostly new texts are no longer packed into words. That made each
context store every text and the merge store it again. Small inputs can need
more: up to 1.8 times as much with 60,000 to 200,000 rows on eight contexts, for
example 38 instead of 22 MiB. The difference is gone at 3.2 million rows.

Random queries were compared with exact counts while the change was built, about
40,000 in all and 2,600 with the final code. They used spills, limits from 8 MiB
and, in part, a build with lower thresholds. The final code had no wrong count.

Tried and dropped:

- No partitions at all for these counts, only the merge at the end of input. Q13
  at 8 threads held 70% more memory. It took 23% longer in a quick test on
  another, busier machine.
- The general merge for pairs that were not packed. It held every pair twice, and
  four of the random queries no longer fitted in 24 MiB.
- Counting in every partition. In Q13 most phrases occur once, so it saved the
  next stage 7% of its rows and cost 5% more time and 20% more memory. The share
  of pairs that repeat a key did not show this, because a few phrases are common.

### Group merge on more than eight contexts

A `GROUP BY` with many groups merges each context's groups into shared tables
when the input ends. Two steps of that merge did not use the contexts:

- **At most eight contexts merged.** The merge split into at most eight
  destinations, one context each, whatever the number of contexts. The limit
  dates from measurements on eight threads. The merge now splits into one
  destination per context, still with at least 8,192 groups each.
- **One context freed every merged input, under the operator's lock.** In Q10
  through SQL that took 104 to 138 ms with one core busy, after a merge that
  took about 170 ms. The contexts now free the inputs between them, outside
  the lock. The first group is emitted only when every input is freed, so the
  operator never emits or ends while it still holds them.

SF 10, 32 threads, `-O2` builds of `bd9ee1f` and this change, shared 128-CPU
Linux host under load averages of 22 to 45, range over alternating rounds of
best-of-5 warm runs:

| Query | Before | After |
| --- | ---: | ---: |
| TPC-H Q10 through SQL (7 keys, 381K groups) | 386–427 ms | 178–189 ms |
| `c_name`, 1.5M string groups | 287–288 ms | 81–97 ms |
| `p_name, p_brand`, 2M groups | 368–445 ms | 118–122 ms |
| `o_custkey, o_orderpriority`, 4.6M groups | 511–543 ms | 193–201 ms |
| `o_custkey, o_orderdate`, 15M groups | 577–850 ms | 281–315 ms |
| `l_partkey, l_suppkey`, 8M groups | 3,723–4,181 ms | 1,866–1,940 ms |
| `o_custkey`, 1M integer groups | 356–403 ms | 190–227 ms |
| `o_orderpriority, o_clerk`, 50K groups | 132–156 ms | 108–133 ms |
| `o_clerk`, 10K groups | 70–87 ms | 68–72 ms |
| `l_returnflag, l_linestatus`, 4 groups | 14–17 ms | 16–17 ms |

In an earlier measurement Q10 took 289 to 292 ms with only the wider merge and
316 to 386 ms with only the parallel free. The hand-written Q10 groups by one
integer key and takes 109 to 142 ms. The other 21 SQL plans and the 22
hand-written plans are within run-to-run noise. At 8 threads, where the
number of destinations does not change, `c_name` fell from 372–403 ms to
279–302 ms and the other queries above did not move. Peak working memory is
unchanged within noise.

**Correction, and the buckets sized once.** The paragraph above was wrong
about the hand-written plans: a quieter host showed the hand-written Q10 6%
slower after the wider merge (122 to 124 ms against 114 to 117 ms, three
alternating rounds). Its two `GROUP BY`s merge 350,000 to 470,000 partial
groups on one integer key, and their CPU time had doubled.

Before the merge, each context sorts its group IDs into one bucket for each
destination. The buckets grew one step at a time, so the number of budgeted
allocations rose with contexts times destinations, and every allocation takes
the budget's lock. With 32 destinations that step took 390 ms of CPU for
470,000 groups, against 113 ms with 8. Each bucket is now sized once, from the
mean occupancy plus a quarter, when its first row arrives: 11 to 51 ms with 32
destinations.

Same host under load averages of 50 to 66, alternating rounds:

| Measure | Before #153 | After #153 | Buckets sized once |
| --- | ---: | ---: | ---: |
| Hand-written Q10, best of six rounds | 112 ms | 122 ms | 104 ms |
| Its first `GROUP BY`, CPU | 305–324 ms | 534–750 ms | 292–400 ms |
| Its second `GROUP BY`, CPU | 149–168 ms | 336–417 ms | 215–225 ms |
| One merge of 470,000 groups, wall | 13–19 ms | 21 ms | 7–8 ms |
| Q10 through SQL, best of six rounds | — | 197 ms | 181 ms |
| `o_custkey, o_orderdate`, voluntary context switches | 4,100–4,500 | 9,600–10,800 | 2,900–3,300 |
| `c_name`, 1.5M groups | 287–288 ms | 84–99 ms | 74–83 ms |

The rise in context switches reported for the wider merge came from these
allocations, not from the merge: with the buckets sized once the counts are
back at or below their earlier level in all seven many-group queries, and
process CPU time is lower than after #153 in 20 of 21 comparisons, by 5 to
15% in most.

A quiet host confirms it and shows the smaller regressions that the busy one
hid (dual 64-core EPYC 7763, 32 threads pinned to 32 cores of one socket,
range over three alternating rounds of best-of-5 warm runs):

| Query | Before #153 | After #153 | Buckets sized once |
| --- | ---: | ---: | ---: |
| Hand-written Q10 | 117–121 ms | 125–127 ms | 108–112 ms |
| Q11 through SQL | 31–33 ms | 34–35 ms | 29–30 ms |
| Q15 through SQL | 93–95 ms | 96–98 ms | 85 ms |
| Hand-written Q15 | 88–90 ms | 90–93 ms | 80–82 ms |
| Hand-written Q03 | 77–78 ms | 79–80 ms | 75–76 ms |
| Hand-written Q21 | 145–146 ms | 149–150 ms | 141–142 ms |
| Q10 through SQL | 428–434 ms | 195 ms | 182–183 ms |
| All 22 through SQL, sum of best | 2,314 ms | 1,959 ms | 1,920 ms |
| All 22 hand-written, sum of best | 1,666 ms | 1,684 ms | 1,641 ms |

So #153 had made the hand-written total about 1% slower, through queries
whose merges are a few hundred thousand groups; with the buckets sized once
it is 1.5% faster than before #153. No query, SQL or hand-written, is more
than 2% slower than before #153 by its best round. Voluntary context switches
in the eight queries with 10,000 groups or more are 1,900 to 3,900 per run,
against 4,900 to 10,300 after #153 and 2,000 to 4,400 before it.

Limitations: measured on Linux x86-64 only. The second
`GROUP BY` of the hand-written Q10 still uses about 40% more CPU than before
#153; the destination tables grow by doubling, and there are now 32 of them.
The merge still costs about 1.3 µs for each partial group of Q10's seven keys
(#148). None of this applies to a `GROUP BY` that spilled to disk.

### Groups for a LIMIT without ORDER BY

`GROUP BY ... LIMIT n` with no `ORDER BY` grouped the whole input and kept `n`
groups at the end. The order of groups is unspecified, so any `n` complete
groups are a correct answer. The first context that has seen `n` different keys
now fixes a test on the key that all of them pass. Every context then drops the
rows that fail it before it groups them. A context can hold groups from before
the test was fixed. Those may have lost rows, so finished groups go through the
same test. A few keys can pass by accident, because the test on a string or a
tuple is a filter over hashes. They keep all their rows, since the test reads
only the key.

That holds only if nothing drops a row whose key passes the final test. On
Parquet an integer key column with no nulls is read first and filtered in the
scan, which also skips pages and row groups by the chosen values. The final
test therefore accepts only chosen values of that column. The first version
accepted accidental ones as well, and about one query in 140 on data built for
it returned a group without the rows of a skipped row group. The other columns
are read only for the rows that pass.

A grouping with no aggregates, such as `SELECT DISTINCT ... LIMIT n`, needs no
test: it stops reading once a context holds `n` groups. It never stores a
string twice, as other groupings of mostly new strings may, so that it counts
different groups. The rule covers a second grouping on the leading keys, as
`COUNT(DISTINCT)` plans it, and limits of up to 16,384 groups including the
offset.

ClickBench on 99,997,497 rows of Parquet, one socket of a quiet dual 64-core
EPYC 7763 host, one thread per pinned core, `-O2` builds of `1c91c98` and this
change. Each value is the best of two or three runs after a warm-up. A range
covers two or three alternating rounds, and a single value is one round. DuckDB
2.0.1 was timed later on the same files and cores with
`benchmarks/compare_sql.py`, which keeps its Parquet footers in memory. Its
values are medians of three rounds with the lowest and highest.

| Query | Threads | Before | After | DuckDB |
| --- | ---: | ---: | ---: | ---: |
| Q17: `UserID, SearchPhrase`, `LIMIT 10` | 64 | 587–595 ms | 36–39 ms | 277 (277–291) ms |
| Q17 | 8 | 1,675 ms | 71 ms | 1,014 (1,013–1,021) ms |
| Q17 | 1 | 11,744 ms | 879 ms | |
| `URL`, `LIMIT 10` | 64 | 1,191–1,197 ms | 275–282 ms | |
| `UserID` with a sum, `LIMIT 10000` | 64 | 399–427 ms | 72–80 ms | |
| `COUNT(DISTINCT UserID)` by `SearchPhrase`, `LIMIT 10` | 64 | 308–313 ms | 71–74 ms | |
| `DISTINCT UserID`, `LIMIT 10` | 64 | 250–256 ms | 16–17 ms | |
| `DISTINCT URL`, `LIMIT 1000` | 64 | 1,112–1,138 ms | 26 ms | |

The runtime's peak working memory for Q17 at 64 threads fell from 2.3 GiB to
81–92 MiB.

At 32 threads the 43 ClickBench queries went from 12.09 to 11.34 s and the 22
TPC-H SQL queries at SF 10 from 1,740 to 1,738 ms, as sums of the medians of
three alternating rounds. Only Q17 can use the rule. Its reference check counts
rows only, so its ten groups were compared with a full grouping separately. The
others matched their references and moved both ways without a cause we know:
ClickBench Q3 took 12% less time and Q9 3% more, and TPC-H Q16 18% less and Q2
6% more. Queries with fewer groups than their limit took the same time at 64
threads. A grouping by `RegionID` with a limit just below its number of groups
took 46 ms before and 46–49 ms after. The 32-thread runs used the build before
the final test became exact; Q17 takes the same time on both.

The rule is off where a dropped row or group could hide an error: an expression
in a key, an aggregate or the `SELECT` list that can fail, such as a modulo or
a narrowing cast, and a sum of decimals of more than 18 digits. It is off when
the choice could take more than a sixteenth of the query's memory limit. It is
also off with `HAVING`, a window or a sort between the grouping and the limit,
and with nested keys. A string key gets no filter in the scan, so `URL` above
still decodes and hashes every row. Vortex scans do not take the filter either.
Apple Silicon was not measured.

### String keys in hash partitions

ClickBench Q33 (count by URL) finished twice with a 6,300 MiB query
limit and spilling off. Both runs of `9efa0062` hit the limit. A partition
now looks up each incoming text key directly in its string pool. The
extra cache of string IDs could grow to 4 MiB per partition, or 512 MiB
across 128 partitions. Contexts still use the cache before partitioning.

ClickBench on 99,997,497 rows of Parquet, 16 CPU and 8 I/O threads,
16 GiB query limit, `-O2` on shared Linux x86-64. Each row gives the
median change within randomized blocks and the two median memory peaks.
Q33 and Q16 each ran in two series of seven blocks. The others ran in
three pairs each.

| Query | Wall time | CPU time | Peak working MiB | Voluntary switches |
| --- | ---: | ---: | ---: | ---: |
| Q33, first | −7.7% | −11.1% | 6,512 → 5,992 | +9.7% |
| Q33, second | −6.0% | −2.9% | 6,522 → 5,999 | +3.1% |
| Q16, first | −10.7% | −7.6% | 3,175 → 2,664 | −2.9% |
| Q16, second | −14.0% | −11.4% | 3,173 → 2,663 | −4.6% |
| Q34 | −7.6% | −4.2% | 6,797 → 6,292 | +6.0% |
| Q17 | −8.5% | −3.6% | 3,175 → 2,667 | +5.4% |
| Q18 | −7.2% | −4.1% | 5,771 → 5,252 | +14.8% |

A third build carried the string hash in each queued row to avoid hashing
the key again. It took eight more bytes per text key and the Q33 wall
time advantage reversed between series. The row layout stays unchanged.

Separate Q33 traces showed more context switches in condition waits
(4,880 → 5,756 and 4,288 → 4,690). Most of the new build's stacks ended
in libc, so we cannot assign that increase to a caller. Q34 wrote small
amounts to spill files in both builds (median 5,530 → 11,664 bytes).

All 43 ClickBench queries and all 22 TPC-H SF 10 queries matched their
references. TPC-H totals varied with run order on the shared host. For
SQL, two pairs took 20% longer and two in the opposite order took 19%
less time. The mean totals were 3.92 → 3.88 s wall and 41.0 → 42.0 s CPU.
A breakpoint in the text lookup fired on Q33 and never fired in a full
TPC-H SQL run. Hand-written plans took 4% less time across two pairs
with nearly unchanged CPU. These runs leave TPC-H performance uncertain.
Apple Silicon has yet to be measured.

### Hash-partitioned grouping for many groups

A `GROUP BY` kept one table of groups in each context and merged them when the
input ended. With many groups every context held most of them, so memory grew
with the number of contexts, and the merge ran after all rows had arrived.

Such a grouping is now partitioned. It was first behind a build option,
`QUIXOTE_EXPERIMENTAL_PARTITIONED_GROUPING`, which is removed: every build
partitions, and "the option" below means this grouping, on or off. A context
that passes 131,072 groups makes the grouping partitioned, or 16,384 groups
when each context has less than 64 MiB. Each context writes its
groups to 16 to 128 partitions by hash, once, and sends later rows to those
partitions in chunks. One context at a time groups a partition's queued chunks
into that partition's table, which uses the Acero SwissTable lookup
([group lookup](design/group-index.md)). Each group is stored once, and the
partitions are the result, so no merge follows. Groupings on a dense integer
key, an ordered key or a key range stay on their existing paths. So does a
grouping while any context holds its groups as a bitmap, since to write those
to partitions takes a full entry for each bit.

A partition can receive rows faster than one context groups them, which a key
that most rows share does. A context that finds such a queue past its limit,
and cannot drain it, takes the partition back. From then on it groups that
partition's rows in its own table, and hands them over when the input ends.
The queue stays bounded and no context waits. Each such context holds one copy
of that partition's groups.

SF 10 and a 40-million-row table with 6.0 million string keys, 16 threads,
`-O2` builds of `d8ad9fc` and this change, shared 128-CPU Linux host under
load averages of 12 to 47. Best of three runs with a fresh runtime, range over
three alternating rounds:

| Query | Before | After | Peak before | Peak after |
| --- | ---: | ---: | ---: | ---: |
| `GROUP BY l_partkey, l_suppkey` (8.0 M groups) | 2,850–3,073 ms | 658–719 ms | 7.1 GiB | 857 MiB |
| `GROUP BY o_custkey` (1.0 M) | 235–329 ms | 121–128 ms | 1,288 MiB | 157–296 MiB |
| `GROUP BY o_comment` (14.1 M strings) | 874–1,057 ms | 571–601 ms | 3.6 GiB | 2.5 GiB |
| 6.0 M string keys, even | 1,837–2,141 ms | 766–833 ms | 4.9 GiB | 1.5 GiB |
| 6.0 M string keys, 85% of rows on one | 563–595 ms | 358–383 ms | 2.0 GiB | 1.6 GiB |
| 6.0 M integer keys, 85% of rows on one | 131–134 ms | 146–156 ms | 966–1,022 MiB | 490–520 MiB |
| `count(DISTINCT l_partkey), avg, sum` by `l_returnflag` | 4,062–4,407 ms | 927–964 ms | 10.5 GiB | 1.2 GiB |
| `count(DISTINCT o_custkey), avg` by `o_orderpriority` | 839–851 ms | 293–326 ms | 2.4 GiB | 791–794 MiB |
| `count(DISTINCT o_custkey), avg` | 343–363 ms | 134–154 ms | 1.5 GiB | 407–434 MiB |

The three `count(DISTINCT)` queries group twice, and their first grouping is
the one that is partitioned. Four queries that never make partitions measured
the same before and after: `GROUP BY l_orderkey` (316–399 and 306–324 ms),
`o_clerk, o_orderstatus` (114–149 and 112–127 ms), `l_returnflag,
l_linestatus` (38–44 and 38–40 ms) and `l_suppkey` (158–202 and 146–187 ms).

A later change limits each drain to the rows its caller may group and extends
the take-back to keys that go through the cache. The string-key queries were
measured before it. Five alternating rounds of three of them, under load
averages of 55 to 82, showed no difference outside the spread between rounds
(390–673 ms before and 401–498 ms after for the skewed string key).

With a spill directory, a partitioned grouping that comes under memory
pressure writes its partitions to disk and goes on as a spilled grouping. It
uses the pressure rule of the ordinary path, and the contexts share the
workers and the partitions between them where that path writes frames in
parallel. Same builds and host, 16 threads, a spill directory and a memory
limit for the query, best of two or three runs, range over two or three
alternating rounds:

| Query | Limit | Before | After |
| --- | ---: | ---: | ---: |
| `GROUP BY l_partkey, l_suppkey` | 8 GiB | 4,389–4,416 ms, spills 4.1 GiB | 707–719 ms, no spill |
| | 2 GiB | 9,895–10,139 ms, spills 4.6 GiB | 680–701 ms, no spill |
| | 1 GiB | 27–33 s, spills 4.6 GiB | 27–34 s, spills 4.5 GiB |
| `GROUP BY o_comment` | 8 GiB | 1,086–1,187 ms, no spill | 728–939 ms, no spill |
| | 4 GiB | 1,140–1,300 ms, spills 0.9 GiB | 1,293–1,331 ms, the same |
| | 2 GiB | 1,231–1,366 ms, spills 0.9 GiB | 1,558–1,626 ms, the same |
| `GROUP BY o_custkey, o_orderdate, o_comment` | 8 GiB | 1,333–1,373 ms, no spill | 825–851 ms, no spill |
| | 4 GiB | 1,319–1,354 ms, spills 1.1 GiB | 1,547–1,634 ms, the same |
| | 2 GiB | 1,680–1,713 ms, spills 1.1 GiB | 1,921–2,066 ms, the same |

A grouping that fits where it did not before is several times faster. A
grouping with string keys that has to spill either way is 13% to 24% slower:
it makes the partitions and then gives them up.

Voluntary context switches rose in most partitioned queries: from 800–900 to
2,500–4,100 a run for `GROUP BY o_custkey`, from 3,600–4,100 to 5,700–8,300
for `o_comment`, and from 1,900–2,100 to 8,000–13,200 for the skewed integer
key. They fell for `l_partkey, l_suppkey`, from 3,600–4,400 to 2,400–3,200.

The pull request's smoke run, 16 pinned cores, measured the whole change
against main three times, on `dc13d19`, `5503692` and `d219f35`. The 43
ClickBench queries were 17.5%, 12.0% and 10.5% faster: 42.99 s before and
38.47 s after in the last run. Q18, Q33 and Q34 went from 3.33, 3.84 and
3.96 s to 2.15, 2.87 and 2.95 s there. The 22 TPC-H queries at SF 100 did not
change: the three runs gave 4.1% faster, 4.1% faster and 0.2% slower, and the
first two came from slow rounds of main (31.3 to 34.3 s a round, against 30.8
to 32.5 s for this change in all three).

Four ClickBench queries are slower, and that is accepted for this change:

- **Q04, Q15 and Q28**, whose keys repeat often: one integer key in Q04 and
  Q15, and in Q28 a computed string with few groups for its rows. A context's
  own table absorbs the repeats; the partitions get every row. The smoke runs
  measured about 0.47 to 0.70 s, 0.55 to 0.68 s and 4.6 to 5.0 s. On a quiet dual
  64-core EPYC 7763 host with 16 pinned cores the same queries were 6% slower,
  9% faster and 4% slower, each at about half the peak memory, so the size of
  the loss depends on the host.
- **Q39**, 233–264 ms before and 326–362 ms after on that host. Its first
  context passes the threshold when the scan is nearly done, so the query
  pays to hand the groups over and gains nothing. Four of its 16 contexts
  hold all the groups and each hands over its own, where the merge it
  replaces used every thread.

On an Apple M4 with 24 GB, 8 threads, the native tests pass with the option
on, the partition tests in 20 repeated runs. With the default memory limit of
that machine, about 4.8 GiB for a query, `GROUP BY l_partkey, l_suppkey` at
SF 10 fails with the memory limit before this change and finishes with it.
Under a 16 GiB limit, over three rounds, CPU time and peak memory were:

| Query | CPU before | CPU after | Peak before | Peak after |
| --- | ---: | ---: | ---: | ---: |
| `GROUP BY l_partkey, l_suppkey` | 20.6–24.3 s | 6.6–7.1 s | 7.1 GiB | 0.8 GiB |
| 6.0 M string keys, even | 19.2–20.4 s | 7.3–7.6 s | 5.3–5.7 GiB | 1.1 GiB |
| `GROUP BY o_comment` | 8.8–9.9 s | 6.0–6.6 s | 3.4–3.5 GiB | 2.2 GiB |
| `count(DISTINCT l_partkey), avg, sum` by `l_returnflag` | 26.2–29.5 s | 9.1–9.5 s | 6.5–7.1 GiB | 1.1 GiB |
| 6.0 M integer keys, 85% of rows on one | 1.42–1.49 s | 1.28–1.32 s | 0.9 GiB | 0.5 GiB |

The four queries that never make partitions used the same CPU time and memory
before and after. Wall time could not be measured on that machine: other
users' virtual machines held five to six of its ten cores.

Wall times on Apple Silicon are from an Apple M5 Max (18 cores, 128 GB), with
`-O2` builds of `7465e02` that differ only in the option, the same data and a
16 GiB limit. The partition tests passed five repeated runs there. A sample is
the better of two runs after a warm-up, in a fresh process. The two builds
alternated over three rounds and the table gives the median sample, off and
then on, in milliseconds. The three samples of a build were within 17% of each
other. Other processes used less than one core at the median and at most four.

| Query | 6 threads | 12 threads | 18 threads | Peak at 12, GiB |
| --- | ---: | ---: | ---: | ---: |
| `GROUP BY l_partkey, l_suppkey` | 1,707 → 590 | 1,272 → 419 | 1,058 → 370 | 6.0 → 0.8 |
| 6.0 M string keys, even | 1,528 → 727 | 966 → 477 | 662 → 390 | 4.5 → 1.4 |
| `count(DISTINCT o_custkey), avg` by `o_orderpriority` | 633 → 276 | 436 → 233 | 328 → 217 | 2.7 → 0.8 |
| `GROUP BY o_comment` | 755 → 637 | 487 → 449 | 344 → 366 | 4.5 → 2.5 |
| 6.0 M string keys, 85% of rows on one | 470 → 355 | 327 → 298 | 261 → 266 | 1.9 → 1.6 |
| `GROUP BY o_custkey` | 155 → 111 | 123 → 135 | 121 → 141 | 1.0 → 0.3 |
| 6.0 M integer keys, 85% of rows on one | 160 → 165 | 96 → 173 | 76 → 175 | 0.8 → 0.5 |
| `GROUP BY l_orderkey` (never partitioned) | 184 → 184 | 122 → 129 | 94 → 93 | 2.3 → 2.3 |

At 12 threads only: `count(DISTINCT l_partkey), avg, sum` by `l_returnflag`
went from 1,820 to 596 ms and from 7.9 to 1.1 GiB, the skewed string key with
a second key from 383 to 337 ms, and `count(DISTINCT o_custkey), avg` from 138
to 142 ms. `GROUP BY o_clerk, o_orderstatus`, `l_returnflag, l_linestatus` and
`l_suppkey` did not change (77 and 79, 37 and 37, 139 and 136 ms).

The partitioned grouping gains less from each added thread than the ordinary
one does there. The two-key grouping stays about 65% faster at every thread
count. The two groupings by one integer key do not get faster with threads at
all: the skewed key takes 165, 173 and 175 ms at 6, 12 and 18 threads, against
160, 96 and 76 ms without the option, and `GROUP BY o_custkey` goes from 28%
faster at 6 threads to 17% slower at 18. `GROUP BY o_comment` goes from 16%
faster to 6% slower.

Those builds took the query's memory resource mutex on every allocation
and deallocation. Each context allocates for evicted cache entries, encoded
groups during handover and the group state of each merged partial. At 18
threads, a sampling profile of the skewed integer key put about 60% of busy
thread time in mutex wait and wake under that resource.

The default implementation includes the
[allocator change](#allocation-through-a-querys-memory-resource) from #257.
With that change, builds with the option off and on alternated on the same
machine over three rounds. The table gives median times in milliseconds,
off and then on.

| Query | 6 threads | 12 threads | 18 threads |
| --- | ---: | ---: | ---: |
| `GROUP BY l_partkey, l_suppkey` | 1,673 → 564 | 1,224 → 365 | 969 → 306 |
| 6.0 M string keys, even | 1,477 → 753 | 978 → 445 | 711 → 333 |
| `count(DISTINCT o_custkey), avg` by `o_orderpriority` | 646 → 267 | 432 → 184 | 335 → 154 |
| `GROUP BY o_comment` | 763 → 636 | 480 → 389 | 335 → 295 |
| 6.0 M string keys, 85% of rows on one | 456 → 358 | 308 → 230 | 238 → 197 |
| `GROUP BY o_custkey` | 155 → 105 | 118 → 78 | 108 → 73 |
| 6.0 M integer keys, 85% of rows on one | 146 → 135 | 93 → 97 | 75 → 88 |
| `GROUP BY l_orderkey` (never partitioned) | 184 → 178 | 108 → 112 | 80 → 84 |

With #257 every partitioned query is faster with the option at every thread
count, except the skewed integer key, which is 4% slower at 12 threads and
17% slower at 18. At 12 and 18 threads `count(DISTINCT l_partkey), avg, sum`
by `l_returnflag` went from 1,651 to 498 ms and from 1,408 to 417 ms. A third
build in the same rounds, without #257 and with the option off, measured the
same as the build with #257 and the option off, so the ordinary grouping does
not change. The queries with a spill directory and the 22 TPC-H queries were
not run on that machine.

At 18 threads on the M5 Max, the skewed integer key was 130% slower with
the old allocator and 17% slower with the new one. The Linux timings above
used the old allocator on a busy host. There the skewed integer key was
11% to 16% slower at half the memory. Four ClickBench queries were slower
and a string-key grouping that spilled in both builds was 13% to 24% slower.
The context switches in those runs were not attributed to call sites.

A separate Linux x86-64 check compared `b53a89c` with the same code plus
`2f00c2a`. Eight threads counted two million rows by integer key under a
256 MiB query limit. One key held 85% of the rows and the other 300,000
keys appeared once each. Both builds partitioned and returned every count
correctly. In three alternating pairs, collection recorded 1,700–2,062
voluntary context switches before and 460–480 after. Separate `perf`
traces, one per build, recorded 537 switches waiting on the resource mutex
in `do_allocate` and 274 in `do_deallocate` before, and zero in either
after. These counts exclude waits inside the system allocator. This check
did not measure elapsed time or repeat the Apple Silicon runs.

A context keeps a partition it takes back for the rest of the query, even
when a short run of rows filled the queue. Groupings with a nested key
or a filter on their sums do not use partitioning. A
grouping that spills writes the partitions to disk and continues as before.

#### Repeated keys in partitioned grouping

At 64 threads ClickBench Q15 took 1.9 times the CPU time that it took at 8.
Counters on the EPYC host below show the same work at both: 244 and 246
instructions per input row. User cycles rose from 157 to 259 per row and kernel
cycles from 24 to 56. Loads from memory did not change. Loads from the cache of
another group of eight cores rose from 0.001 to 0.21 per row. So the extra time
is mostly the partitions, and the rows queued for them, moving between caches.
A lower clock with all cores busy adds about 15%.

Most of those rows need not travel. In two of the ClickBench files 77 to 89% of
the rows repeat the `UserID` of the row before, and 75 to 82% find their `URL`
among the last few thousand keys. A context now looks for a row's key among the
rows it has staged but not sent. A row with the same key, and with nulls in the
same columns, adds its sums to that staged row and raises its repeat count. The
count uses a header byte that was free, so a staged row keeps its size and
stands for up to 256 input rows. This covers every key type, with up to eight
keys and aggregates together, as long as each aggregate is a count or an exact
sum or average.

It replaces a cache of 2,048 partial groups for one or two fixed-width keys,
which took 128 bytes a group and filled half of a core's second-level cache.
That cache did help: without it Q15 took 30% more user cycles.

Three alternating rounds on one socket of a quiet dual 64-core EPYC 7763 host,
`-O2` builds of `1c91c98` and this change, one thread per pinned core. Each
value at 64 threads is the best of two runs after a warm-up, and at 8 threads
one run. DuckDB 2.0.1 was timed later on the same files and cores with
`benchmarks/compare_sql.py`, as a median of three rounds with the lowest and
highest.

| Query | 64 threads before | After | DuckDB | 8 threads before | After |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q15: `UserID` | 271–279 ms | 206–209 ms | 122 (116–124) ms | 825 ms | 711 ms |
| Q16: `UserID, SearchPhrase` | 476–482 ms | 384–415 ms | 274 (273–279) ms | 1,751 ms | 1,469 ms |
| Q18: `UserID`, minute, `SearchPhrase` | 862–872 ms | 794–823 ms | 494 (491–527) ms | 2,757 ms | 2,584 ms |
| Q33: `URL` | 956–1,038 ms | 836–871 ms | 659 (659–663) ms | 3,141 ms | 2,984 ms |
| Q34: `1, URL` | 979–1,039 ms | 865–887 ms | 679 (677–684) ms | 3,177 ms | 2,820 ms |
| Q35: `ClientIP` and three expressions | 188–203 ms | 143–150 ms | 102 (95–104) ms | 644 ms | 568 ms |

Q15 used 28% fewer user cycles, 25% fewer kernel cycles and less than half the
loads from memory. Its peak working memory fell from 1,350 to 1,050 MiB. Q32,
whose keys never repeat, did not change (758–813 and 751–789 ms), nor did a
grouping by `WatchID, Title` on a workstation (54.5 and 54.6 billion cycles).

All 43 ClickBench queries and the 22 TPC-H queries at SF 10 were also compared
at 32 threads, in three alternating rounds with every answer checked. The sum
of the medians went from 11.90 to 11.22 s for ClickBench and from 1,751 to
1,747 ms for TPC-H. Q35 took 22% less time, Q15 17%, Q16 16%, Q34 15%, Q17 13%,
Q33 10% and Q18 5%.

Q10, which counts distinct users for each phone model, took longer: 87–95 ms
against 78–87 ms. Six more rounds gave medians of 86 and 81 ms. Its CPU time
fell by 6% and its peak memory from 136 to 104 MiB. A timeline shows the scan
ending sooner and two to three times as much grouping left for after it. That
part cannot start until the slowest context has finished its last row group.
Q11, a similar query, did not change.

Three cheaper changes did not help Q15 in the same counters: 64 partitions in
place of 128, queues eight times as long with drains of 32,768 rows, and no
early drain of small queues. Draining sooner was tried for Q10, at 1,024 queued
rows in place of 4,096. Over four rounds at 32 threads Q10 stayed within its
range (87–93 against 82–104 ms), and the medians of Q15, Q16 and Q35 rose by 4
to 6%.

What is left at 64 cores is mostly the kernel's work on memory. Q33 now takes
less CPU time than DuckDB and more wall time, because it keeps 37 cores busy on
average against 50. Its last partition is grouped after 582 ms of 886. The rest
runs on about one core. Most of it returns 4.8 GiB to the kernel, which unmaps
memory for one thread of a process at a time. An allocator that keeps freed
memory in the process shows how much this costs. These are the same build and
queries at 64 threads, three alternating rounds, with glibc's `mmap_max` at 0
and its `trim_threshold` at 8 GiB:

| Query | glibc defaults | Memory kept | System CPU time |
| --- | ---: | ---: | ---: |
| Q16 | 395–422 ms | 289–293 ms | 2.1 → 0.2 s |
| Q18 | 779–827 ms | 513–530 ms | 4.9 → 0.5 s |
| Q32 | 814–830 ms | 457–503 ms | 6.6 → 0.6 s |
| Q33 | 807–864 ms | 750–776 ms | 4.3 → 1.4 s |

Each value is the best of two runs after a warm-up in one process, so the kept
memory is already mapped. The engine does not do this yet: memory that outlives
a query needs a policy for how much to keep and for how long. Two smaller
attempts did not work. Asking glibc for huge pages lowered page faults by 6 to
15% but not reliably the total cycles. Releasing pages with `madvise` before
freeing them, which can run in parallel, left the tail as long as it was.
Apple Silicon was not measured.

### When a grouping in one context goes to disk

A grouping with string keys in one context goes to disk once its table holds a
quarter of the memory limit. ClickBench Q33 on one thread, with a 16 GiB limit,
did so at 16,779,036 groups, just after its arrays had doubled. The table held
4.52 GiB, of which 2.86 GiB was text. It needed 4.8 GiB in the end, and 11.5 GiB
of the limit was free. It wrote 3.5 GiB to disk.

The quarter leaves room for a second copy of the whole table. But the pool of
strings keeps text and its entries in pages that never move. Only the arrays
and the hash slots are copied, and only when they are full. So some groupings
may now go past the quarter. Such a table goes to disk only if the free memory
does not cover all of the arrays that the next batch can fill, at twice their
size, and a reserve for the rest of the query.

The first version did this for every grouping by strings in one context. It was
wrong: the quarter also protects the rest of the query, and review found six
plans that ran before and then ended in a memory error. A result can be larger
than its table when groups share strings. A top-K with a second sort key can
keep every group. A sort, a join or another grouping in front can come to need
more memory later. Computed strings can be longer than the input they come from.
Writing a group to disk takes copies of its key. And a scan decodes a whole batch
before the grouping can react to it. A table may therefore go past the quarter
only if the rest of the query has a bound:

- the one context reads its input itself, from a scan or a source;
- a top-K without ties takes the groups, so at most 128 of them come out;
- the string keys are plain columns, no key, aggregate or filter builds strings,
  and the aggregates have a fixed size;
- no string so far was longer than 16 KiB, or less with several string keys. A
  large table is written out before a batch that has one is added.

The reserve is what else the query can hold at once. Most of it is known before
the query runs. The scan takes the size of the pages of every column it reads,
and of the decoder's arrays, from the metadata of the largest row group. The
Parquet writer already had this bound for its input. The scratch space of the
expressions follows from the plan. Only decoded text is not known, because a
dictionary or shared prefixes can make it much longer than its page. It counts
6 GiB for each string column: a page or a batch with 32-bit offsets holds at
most 2 GiB, and a scan holds up to three such copies. A sixteenth of the limit
is added for a batch of input. For ClickBench Q33 the reserve is 9.6 GiB.
Columns with 64-bit offsets have no such bound and keep the old rule, and so do
Vortex files, which do not report what they hold. The reserve is at least a
quarter of the limit, or what the rest of the query holds.

All other groupings keep the quarter. So a result that is not cut to a top-K
still goes to disk early on one thread, and so does Q33 with a limit of 14 GiB.

Three runs each on one thread with a 16 GiB limit, on one socket of a quiet dual
64-core EPYC 7763 host, `-O2` builds of `451fb34e` and this change:

| Query | Before | After | Spilled before | Peak memory |
| --- | ---: | ---: | ---: | ---: |
| Q18: `UserID`, minute, `SearchPhrase` | 32.8–33.2 s | 11.7–11.8 s | 2.3 GiB | 4.3 → 4.3 GiB |
| Q33: `URL` | 30.2–30.5 s | 17.4–17.6 s | 3.5 GiB | 4.6 → 4.8 GiB |
| Q34: `1, URL` | 30.4 s | 17.2–17.3 s | 3.5 GiB | 4.6 → 4.8 GiB |

None of them uses the disk now. With more threads the rule does not apply.

A random search compared `main` with this change on 5,937 groupings that end in a
top-K, with a smaller reserve so that limits of 32 to 96 MiB used the new rule.
It varied key lengths up to 40% of the limit, key columns, sort keys, batch and
page sizes, computed strings and the stage in front. Every grouping that ran on
`main` ran here, with exact counts and its peak within the limit. An earlier form
of the same search found 60 failures in 2,027 groupings with the first version.
That was before the reserve came from the file and the plan. The search ran again
on 2,482 groupings after that, with the same result.

Partitions on one thread were tried again for string and multi-column keys, now
against lookups that start their loads early. With 16 or 128 partitions Q5, Q12,
Q16, Q18 and Q33 all took longer, by 7 to 42% in single runs without a spill, so
one thread keeps one table.

### Narrow integer averages

`AVG` of signed and unsigned 8-, 16- and 32-bit integers keeps its total
in the existing 64-bit accumulator beside the non-null count. This saves
32 bytes per live group per average. Through 2³² values the total fits
when read with the input's signedness. Longer groups store a 128-bit
total separately. Partial merges and spill records preserve that total
until the final division. Decimal and 64-bit integer averages keep their
wide sums.

ClickBench Q32 groups 99,997,497 rows by `WatchID` and `ClientIP` and
averages the 16-bit `ResolutionWidth`. With spill enabled the engine
reuses partition tables, so the peak saving depends on how many groups
are live at once. Medians compare `c2cf57fc` → `c377b848` on a Linux
x86-64 Threadripper PRO 5995WX.

| Q32 | 64 cores | 16 cores | 8 cores |
| --- | ---: | ---: | ---: |
| Wall ms | 1,392 → 860 | 1,332 → 1,200 | 1,932 → 1,820 |
| Paired wall change by series | −39.6%, −37.9% | −8.9%, −10.5% | −5.5%, −5.1% |
| Peak working MiB | 8,570 → 7,514 | 4,211 → 3,847 | 4,046 → 3,664 |
| Peak RSS MiB | 8,460 → 6,940 | 4,219 → 3,833 | 4,178 → 3,799 |
| Minor faults | 2,441,316.5 → 1,383,588.5 | 1,017,982 → 912,633 | 941,208 → 919,297.5 |
| User CPU ms | 16,776 → 15,600 | 12,637 → 11,679 | 12,115 → 11,384 |
| System CPU ms | 11,099 → 6,297 | 2,494 → 2,255 | 2,130 → 2,074 |
| Voluntary switches | 55,069.5 → 38,447 | 7,183 → 6,453.5 | 3,448.5 → 3,208 |

Each series warmed both builds, then alternated order over seven pairs.
The second series reversed the starting order. Each process used
`taskset` on CPUs 0–63, 0–15 or 0–7, one thread per physical core,
four I/O threads, a 16 GiB query limit and a 16 GiB spill limit.
Both builds used the Parquet profile preset with GCC 15.2 and `-O2`.
The candidate won 38 of 42 pairs. It lost one pair at 16 cores
by 7.85% and three at eight cores by 1.3–7.0%. Neither build spilled
in the timed pairs. Estimated background load reached 1.6 CPUs at
64 cores including SMT siblings.

Without a spill directory, Q32 used radix grouping. One profiled run
per build with a 32 GiB query limit used 13,057 → 9,503 MiB at 64 cores,
13,364 → 9,184 MiB at 16 and 13,376 → 9,520 MiB at eight.

Separate spill-enabled `perf` profiles showed group lookup and numeric
partition replay dominating the work. Only two of 7,469 candidate CPU
samples included `AccumulateExtended`. At 64 cores, context switches
with recognizable wait frames fell from 15,151 to 4,050, including
2,038 → 31 in `ThreadPool::Submit` and 854 → 79 in
`RuntimeState::Complete`. Total switches with wait frames fell from
1,884 to 1,812 at 16 cores and 1,322 to 1,281 at eight. Kernel symbols
were unavailable. The counts do not measure blocked time or establish
a cause.

Two warm pairs in opposite orders also covered ClickBench Q12, Q13,
Q18, Q33 and Q34 and TPC-H SF100 Q01, Q06 and Q13 at each core count.
None uses the new average storage. TPC-H Q06 took 15.0% longer at
16 cores in those pairs but 0.6% less time over seven more pairs.
At 64 cores seven more pairs gave median changes of −3.0%, −3.5%,
+0.3%, −3.7% and −0.2% on ClickBench Q12, Q18, Q33, Q34 and TPC-H
Q06 respectively. Individual pairs varied widely, including −8.5%
to +14.4% on Q33.

Casting Q32's average input to `INTEGER` separately exercised the 32-bit
case. Both 64-core pairs spilled about 4.2 GB per run. Wall time fell
16.8% and 20.6%. Median peak working memory fell from 12,757 to
9,999 MiB and median peak RSS from 8,459 to 7,220 MiB.

All 43 ClickBench queries passed at zero tolerance, including checks
against the reference rows tied at the Q32 limit. All 22 TPC-H SF100
queries passed. Only Q01 needed tolerance. Both builds produced the
same decimal discount average, one floating-point step below DuckDB
for one group. Apple Silicon was not measured.

### Early loads in a context's own table

One thread never partitions a grouping, so its single table grows with the
number of groups. For a string key or a tuple each lookup then waited for
memory several times in a row: the slot of the string, its entry, its bytes,
the slot of the group and its key. Lookups of single integer keys already
started their loads ahead of time.

String columns are now looked up 64 rows at a time, one step of the lookup
for all of them before the next. Tuples load the slot 32 rows ahead and the
group 16 rows ahead. Both start once a context holds 4,096 groups or strings.
A row that repeats the key of the row before reuses its group without a hash
or a probe. That alone cut instructions by 30% on Q16 and cycles by 6%, since
a repeated key is already in the cache.

Three alternating rounds with one thread, on one socket of a quiet dual 64-core
EPYC 7763 host, `-O2` builds of `1c91c98` and this change. DuckDB 2.0.1 was
timed later on the same files with `benchmarks/compare_sql.py`, as a median of
three rounds with the lowest and highest:

| Query | Before | After | DuckDB |
| --- | ---: | ---: | ---: |
| Q5: distinct `SearchPhrase` | 5.51–5.56 s | 4.39–4.40 s | 4.57 (4.53–4.64) s |
| Q12: `SearchPhrase` | 4.10–4.14 s | 2.99–3.00 s | |
| Q15: `UserID` | 2.89–2.96 s | 2.94–2.95 s | 3.64 (3.56–3.70) s |
| Q16: `UserID, SearchPhrase` | 11.85–12.07 s | 7.95–8.75 s | 8.84 (8.75–8.88) s |
| Q18: `UserID`, minute, `SearchPhrase` | 40.2–40.4 s | 33.5–33.7 s | |
| Q33: `URL` | 34.6–34.7 s | 30.4–30.6 s | 18.24 (18.19–18.28) s |

With more threads a grouping this large is soon partitioned, and the new code
runs only until then. At 32 threads, three rounds of all 43 ClickBench queries
and the 22 TPC-H queries at SF 10 gave sums of medians of 11.85 and 11.95 s,
and 1,749 and 1,753 ms, with every answer checked. Q32 took 3 to 5% longer in
two series there. Its CPU time did not change, and neither did the code that it
spends its time in. Q33 looked 5 to 9% slower in the same two series and equal
in six more rounds. Seven TPC-H queries on one thread stayed within 1%, but for
Q10, which took 7% less.

One thread still spills Q33 to disk with a 16 GiB query limit. The rule for
string keys spills at a quarter of the limit, 4.8 GiB here, and the whole
grouping needs 5.0 GiB. Without the spill, at a 40 GiB limit, Q33 took 37%
fewer cycles before this change and 44% fewer after it. Partitions on one
thread were also tried: they took 14 to 20% fewer cycles than the old lookups
on Q16, Q18 and Q33 and 32% more on Q15, and have not been compared with this
change. Apple Silicon was not measured.

### Smaller spill records for numeric groups

Partition handoffs and spill files now use four bytes per count and four more
per integer or decimal total for groups made up of `COUNT`, `SUM` and
`AVG`. If any count or total does not fit, or a sum or average uses
floating point, the whole group keeps its full accumulators. The same
key bytes partition both forms together. An average keeps its sum and
non-null count until the final division.

ClickBench Q32 on 99,997,497 rows wrote 3.91 GiB against 9.50 GiB at
`606ad17d` (59% less). With spill space capped at 5 GiB the earlier build
hit the limit and the new build matched DuckDB. Both used 16 threads
and a 16 GiB query memory limit on Linux x86-64. The memory pressure
threshold and hash table are unchanged.

On eight pinned cores Q32 took 12.30 s against 15.29 s (19.6% less),
and CPU time fell from 94.0 s to 79.3 s. Peak working memory was
7.77–7.90 GiB against 7.59–7.77 GiB. Voluntary context switches for
the benchmark process fell from 26,905–27,500 to 21,190–22,014.
These are two pairs, one in each order, on a Threadripper PRO 5995WX
with `-O2`. One further pair exceeded the 0.5-CPU background limit.
All 43 queries matched DuckDB on 16 cores, but the full runs were
too busy for a timing comparison.

All 22 TPC-H SF10 queries passed without spilling. The sum of medians
was 2.520 s against 2.536 s on 16 cores and 7.77 s against 8.16 s on
four cores, two quiet pairs each. The regression check flagged no query,
but Q13 took 171 ms against 147 ms on 16 cores. In two further pairs
with a warmup and five timed runs per side it took 168 ms against 151 ms.
Profiles of Q13 on both builds showed neither partition handoff nor
spill. Apple Silicon and larger scale factors have not been measured.

### Parallel join builds and unordered scans

At 64 cores, single-threaded hash-join build work stalled upstream scans and left
large pauses between stages: `JoinState::Invoke` decoded build keys on one
thread, `IntegerIndex` initialized and filled dense and paired slot tables on
one thread, and `MakeFilters` allocated, zeroed, and populated large runtime
filter bitmaps (up to 134 MiB) on one thread. Unordered scan pipelines also
contended on `Pipeline::mutex_` and `OrderedBatches` when feeding downstream
joins or aggregates.

Integer join builds with multiple contexts now stage batches without decoding
keys under the build lock, extract keys and order/run metadata in parallel at
EOF into uninitialized storage, fill dense and paired slot tables across
disjoint key partitions, and zero and populate large runtime filter bitmaps in
parallel. Unordered internal-sink scans now push directly to their output
channel without taking `Pipeline::mutex_`, and filter-only semi-joins forward
bursts with `try_to_lock`.

Paired SF 100 medians (3 runs per query, pinned to 64 physical cores on a
64-core Threadripper PRO 5995WX, `io_threads=8`; diagnostic script, not the
published `benchmarks/tpch/suite.py` sweep):

| Scope | Before | After | Speedup |
| --- | ---: | ---: | ---: |
| All 22 TPC-H queries @ 64 cores | 15.59 s | 12.60 s | 1.24x |
| Q03 @ 64 cores | 1,054 ms | 604 ms | 1.75x |
| Q09 @ 64 cores | 1,770 ms | 1,222 ms | 1.45x |
| Q21 @ 64 cores | 1,778 ms | 1,330 ms | 1.34x |
| Q13 @ 64 cores | 938 ms | 803 ms | 1.17x |

Representative 8-core checks on the same host also improved or stayed flat
(Q03 1.08x, Q05 1.03x, Q09 1.10x, Q13 1.05x, Q15 1.00x, Q21 1.26x).

### Follow-up from the 64-core sweep

- [Q13](#dense-counts-in-q13) now avoids 64 full count arrays during the
  `orders` scan.

### Shared replay into Q21's final semi-join

Workers combine small fixed-width batches once in source order before either
reader starts. In 64-core SF 100 Parquet profiles, each reader took 228 batches
instead of 6,647. The unordered semi-join kept those batches together through
the probe and passed the same 396,100 rows to the supplier join. Queries with
at most eight contexts or too little spare memory keep the original batches.

On one Linux x86-64 host, the hand-written Q21 plan at `691dd601` took
867 ms at 64 physical cores, down from 936 ms at `c9653b65`. Voluntary context
switches fell from 174,477 to 95,368. At eight cores, wall time was flat
(3,179 to 3,170 ms). These are medians across two series of seven alternating
pairs with four I/O threads and two timed runs after warmup per block.
All results matched DuckDB. These diagnostics cover only this host and plan.

### Build sides that hold a join

A join read its build side in order. If the build side is a join itself, that order
reaches down to its scan: the contexts hand on their batches in turn, and the scan does
not gather small ones (see the next section). TPC-H Q8 at SF 10 over files that
Quixote wrote made about 80,000 voluntary context switches in 0.3 s. In a profile
62,000 of them were waits for the lock of a stage or a join. The filtered `lineitem`
scan handed on 24,254 rows in 7,027 batches, and each passed three joins. There are
now 288 batches.

Such a build side now runs in any order, unless it has one or two integer or date keys
and the file's metadata says that the first is sorted: at least eight row groups, of
which up to 16 are sampled, with bounds that ascend and do not overlap. Sorted keys
need no hash table, and a single one can give an exact filter for the probe side.

One socket of a quiet dual 64-core EPYC 7763 host, SF 10, 32 threads, `30a33e46` against
`b5092008`, planning included. Each number is the mean of the medians of two processes
with nine runs each, in milliseconds. The files hold the same rows. PyArrow's have row
groups of ten million rows, so `lineitem` has six. Those without bounds come from the
writer of `8d82b4bf`.

| Query | PyArrow, large row groups | Quixote | Quixote, without bounds | DuckDB |
| --- | ---: | ---: | ---: | ---: |
| Q3 | 1,326 → 245 | 83 → 85 | 93 → 74 | 79 → 78 |
| Q5 | 1,340 → 217 | 84 → 86 | 88 → 68 | 108 → 104 |
| Q7 | | 95 → 97 | 192 → 81 | 108 → 105 |
| Q8 | | 266 → 99 | 102 → 80 | 137 → 131 |
| Q9 | | 226 → 226 | 272 → 145 | 170 → 171 |
| Q21 | 4,482 → 821 | 298 → 302 | 311 → 185 | 198 → 199 |

Q9 over DuckDB's files is from six processes each. On the files with large row groups
Q7, Q8 and Q9 take 228, 327 and 540 ms now. Before, 22 runs of Q7 and Q8, or 11 of Q9,
did not end in a minute. Q2, Q10, Q11, Q18 and Q20 do not change on any of the files.
Q10 and Q18 were not run on the large row groups.

Voluntary context switches in a run fell from 1,492,000 to 128,000 for Q21 over the
large row groups, from 86,000 to 16,000 for Q8 over our files, and from 86,000 to
26,000 for Q21 over those without bounds.

At SF 100 over DuckDB's files an earlier version, `bdeea104`, took Q8 from 1,227 to
1,162 ms. Q2, Q5, Q7, Q9, Q20 and Q21 did not change. Not measured on Apple Silicon.

A first version gave up the order for sorted keys as well. Over our files Q9 then went
from about 305 to 143 ms, but over DuckDB's from 171 to 203 ms, and Q7 from 107 to
117 ms. Two joins of Q9 used 409 and 523 ms of CPU time instead of 185 and 334, and
the filter from Q7's build side let 125,857 `lineitem` rows pass instead of 117,014.

**Not solved: small batches that must stay in order.** A scan hands on at least one
batch for each page that has matches, and joins and projections pass on one batch for
each that they read. Our writer puts 8,192 rows in a page. DuckDB's files have larger
pages, so they give a quarter to a third as many batches. At SF 10 over our files:

| Query | Ordered input | Rows | Batches | Rows a batch |
| --- | --- | ---: | ---: | ---: |
| Q21 | `lineitem`, two joins on the build side | 734,523 | 7,323 | 100 |
| Q9 | `lineitem`, two joins on the build side | 3,261,613 | 7,323 | 445 |
| Q7 | `orders`, one join on the build side | 1,205,808 | 1,832 | 658 |

All three join on the sorted order key, so they keep the order. It is also needed by
plain results, `LIMIT`, windows, single-row subqueries, sorts (ties keep their order)
and the joins below them. Two ideas, neither tried: combine neighbouring batches of a
row group before they are handed on in turn, or read the build side in any order and
sort its gathered batches by their first key.

### Small batches from filtered scans

A filter can leave a few rows of each Parquet page. At SF 100 with 64 threads,
Q07's `lineitem` scan handed on 61 rows a batch and Q08's 13. Every batch took
the lock of each join and grouping after the scan, and more than 90% of the
voluntary context switches in Q05, Q07 and Q21 were waits for those locks
(#151). A context now gathers batches of fewer than 2,048 rows and hands them on
as one, once they have 4,096 rows or 1 MiB, or there are 64 of them. It hands the
first one on at once and doubles the wait from there, so that a query that can
stop early does not read much more than before.

A batch that loses no row to the filter is a view of its page and keeps the whole
page in memory, so it counts as the whole page. A first version counted only the
rows in view. A query over files with 1 MiB pages, each ending in 100 matching
rows, then went from 22 to 252 MiB. No TPC-H or ClickBench query showed that.

Ordered scans, scans that feed a sort, nested columns, one thread, and budgets
below 64 MiB a context keep their batches. So do scans that a join reads directly as
its build side, because that is ordered.

Measured on one socket of a quiet dual 64-core EPYC 7763 host, one thread per
physical core, `30b1a5f9` with and without the change, best run of each round,
planning included, medians of the rounds:

| Queries | Threads | Before | After | Rounds |
| --- | ---: | ---: | ---: | ---: |
| TPC-H SQL, SF 100, all 22 | 64 | 12.50 s | 12.07 s | 3 |
| TPC-H SQL, SF 100, all 22 | 32 | 15.87 s | 15.78 s | 3 |
| TPC-H SQL, SF 100, all 22 | 8 | 51.5 s | 51.4 s | 1 |
| TPC-H SQL, SF 100, 12 of 22 | 8 | 35.89 s | 35.82 s | 3 |
| TPC-H SQL, SF 10, all 22 | 1 | 38.2 s | 38.2 s | 2 |
| ClickBench, all 43 | 64 | 7.99 s | 7.97 s | 3 |
| ClickBench, all 43 | 32 | 9.89 s | 9.83 s | 2 |
| ClickBench, all 43 | 8 | 26.2 s | 26.0 s | 2 |

The rows for 64 threads, and for all 22 queries at 8 threads, are the final
version. The others are the version before the change to how a view counts, which
gathers the same batches in TPC-H.

At 64 threads Q07 is 19% faster, Q05 13%, Q12 11%, Q19 8%, Q04 6%, Q03 5% and Q10
5%, all of them in every round. At 32 threads only Q07 gains more than 2%. No
TPC-H query is more than 2% slower in every round at any thread count. Some
ClickBench queries of 20 to 120 ms looked slower in the two or three rounds of the
table. Repeated in six to eight rounds of 15 runs, none was. The highest peak
memory does not change: 1.8 GiB for TPC-H at 64 threads and 7.3 GiB for ClickBench.

Voluntary context switches a run at 64 threads, by the source line that waits,
from `perf record -e context-switches -c 1`:

| Waiting for | Q07 before | after | Q05 before | after | Q21 before | after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A join's lock (`JoinState::Invoke`) | 66,400 | 11,100 | 84,000 | 12,300 | 150,500 | 107,100 |
| A stage's lock, to take a batch (`Pipeline::InvokeBatch`) | 33,600 | 16,400 | 49,500 | 19,100 | 102,600 | 105,900 |
| A stage's lock, after a batch | 5,000 | 4,100 | 7,100 | 4,800 | 33,100 | 32,000 |
| Work, parked in the thread pool | 3,200 | 3,000 | 3,100 | 3,700 | 12,800 | 13,200 |
| All | 116,500 | 41,700 | 153,600 | 47,000 | 328,500 | 289,300 |

Queries that can stop early take as long as before. A `LIMIT` right above a join
reads in order, so its scan never gathers. A `DISTINCT` or `GROUP BY` below the
`LIMIT` reads in any order. Time to the first row at SF 100, `lineitem` joined to
a few parts, two medians of seven runs:

| Query | Threads | Before | After |
| --- | ---: | ---: | ---: |
| `DISTINCT ... LIMIT 10` | 64 | 23–24 ms | 20–24 ms |
| `DISTINCT ... LIMIT 10` | 8 | 63 ms | 62–63 ms |
| `GROUP BY ... LIMIT 10` | 64 | 359–360 ms | 350–354 ms |
| `GROUP BY ... LIMIT 10` | 8 | 1.95–1.96 s | 1.95 s |

The `DISTINCT` stops after 0.3 to 1.8 million of the 600 million rows, before and
after. Peak memory rises by at most 9 MiB, in the `GROUP BY` at 64 threads, which
used 118 MiB.

Q08 does not change and Q21 gains little, because their filtered scans feed build
inputs. Reading build inputs in
any order was tried, so that they could be gathered too, and is not worth
repeating. It removed more switches but made seven TPC-H queries 12% slower in
total and Q09 33%, in three rounds. The rows then lie in the table in no order:
Q09 had 22% more cache misses and more than twice the data TLB misses. Checking
for an empty queue before taking the lock made no measurable difference. Not
measured on Apple Silicon.

## SQL frontend and ADBC (shipped in `0.2.0`, planner work in progress)

- `Session::Sql`/`Execute` and Python `session.sql`/`execute`/`register` lower
  PostgreSQL-style SQL with DuckDB analytical conventions into `Query` plans.
  Design: [docs/design/sql-and-adbc.md](design/sql-and-adbc.md).
- `Session::FromSource(schema, open)` registers a table that a C++ host opens
  again for each execution and that receives the needed columns. An execution
  opens it at most once. The source also receives inclusive ranges for integer and
  date columns that the filter compares with constants, and may skip rows outside
  them. Not included: other filter hints, row counts for the planner, parallel or
  asynchronous sources, and Python. Its rows are
  borrowed like other Arrow input, so a sort or join build can hold more than the
  query's memory limit.
- `Session::RegisterCatalog(name, resolve)` lets a C++ host answer for the tables of
  a catalog when SQL names them, once per statement. Not included: listing the
  host's tables, `ATTACH`, writes, two-part names, and Python.
- `Session::RegisterFunction(name, arguments, result, open)` lets SQL call a function
  that a C++ host computes. It is experimental. Each call in a SELECT list is a plan
  step of its own on an I/O worker. Not included: calls in other clauses, overloads,
  joining small batches after a selective filter, several calls of one step at a time,
  a path for cheap functions on CPU workers, and Python. Scoring in a `WITH` query that
  is read twice, or below `ROLLUP`, keeps the rows in memory and cannot spill.
- A batch that failed its checks on entry to a query stayed visible to the other
  contexts until the query stopped, and one of them could read its rows. They now
  stop reading input at that point and publish nothing without the batch. Batches
  are checked when they are imported from Arrow, so this needed a producer that
  changed its buffers afterwards. Any `BatchSource` could cause it.
- SQL `CAST`, `::`, `INSERT`, and `UPDATE` round numeric and string-to-integer
  conversions to match DuckDB (ties to even from floating point to integer; ties
  away from zero for decimals, strings, and floating point to decimal), while
  Python and C++ `cast()` keep truncating toward zero.
- Text that follows a value in SQL no longer turns into an alias by accident.
  `1_000` read as `1 AS _000`, `k ISNULL` as `k AS isnull`, and `t ASOF JOIN u
  USING (k)` as an equality join on a table named `asof`. The first two now
  mean what they do in DuckDB and the third raises an error. Each of the 502
  words in DuckDB 2.0.1's `duckdb_keywords()` was tried as a bare column and
  table alias; every other difference is a word that one engine rejects.
- Deeply nested SQL no longer overflows the stack. With a Clang build on a
  512 KiB thread, `k + 1 + 1 ...` crashed at 21 terms, because one function that
  calls itself took 22 KiB. It now runs to about 340 terms and then raises an
  error. Fifty kinds of deep statement, each at about 60 sizes, ran or raised an
  error on stacks of 512 KiB, 1 MiB and 8 MiB with GCC and Clang builds. So did 616
  pairs of one deep form around another, and 171,000 random statements that nest
  them, with `LATERAL`, correlated subqueries, ordered aggregates and joins
  without an equality among them. Counting the depth of each expression alone was not enough: a long
  `UNION ALL` around a deep expression still crashed. Chains of
  `AND` and `OR`, `concat` arguments, rows of `VALUES` and grouping sets are built
  as balanced trees. On two threads, 3,000 rows of `VALUES` with a function call
  went from 2.6 s to 0.16 s, and a `CUBE` of ten columns from 0.74 s to 0.10 s.
  On Windows an error near the end of the stack still crashed in 10 of 100 blocks of
  100 random statements, because the destructors it runs execute on top of the
  function that threw. Syntax trees are now destroyed in a loop. After that, 30,000
  statements left at least 28 KB of a 512 KiB stack.
  Limitation: a stack that the system does not know, such as a fiber's, is not
  checked.
- SQL has string subscripts and slices (`s[1]`, `s[-3:]`), `trim`, `ltrim` and
  `rtrim` with the characters to remove, `hex`, `to_hex`, `md5`, `bit_length` and
  `strlen`, and `substr` takes expressions for its start and length. A negative
  start of `substr` now counts from the end, in every API; before, it counted
  positions in front of the string. Every start, end and length from -8 to 8
  gives DuckDB's answer. Still missing: columns as the search text of `replace`,
  `contains`, `starts_with`, `ends_with` and `split_part`, and `format`,
  `printf`, `sha256`, `base64`, `levenshtein` and `GLOB`.
- Text casts to `DECIMAL` and `BOOLEAN` in a column, and every number and
  `BOOLEAN` casts to `VARCHAR`. A constant and a column go through one parser. The
  integer parser was folded into it and gave the same result as before on
  300,000 random texts for each of ten numeric types. `FLOAT` to text changed:
  it printed `0` and `1e+05`, and now prints `0.0` and `100000.0` as DuckDB does.
  For about 1% of random `FLOAT` values DuckDB prints more digits than are needed.
- DuckDB's unmodified TPC-H Q01 through Q22 SQL matches DuckDB 2.0.1 names,
  Arrow types, decimal scales, rows and order at SF 0.01
  (`tests/tools/test_tpch_sql.py`) and was checked once at SF 1 on Linux x86-64.
  The only type difference is `SUM(int)`: `int64` instead of `decimal(38, 0)`
  (Q12).
- `SELECT` aliases work in later items, `WHERE`, `HAVING` and `ORDER BY`
  expressions, and `ORDER BY ALL` is supported. The planner replaces the alias
  with its expression before it binds anything. This also corrected a silent
  difference: in `EXISTS (SELECT u.k AS v FROM u WHERE u.k = t.k AND v = 2)`, `v`
  was read as a column of the outer query when it had one. Limitations: a
  repeated alias is evaluated each time it is used; a `SELECT` list, and each
  expression in another clause, may expand to 100,000 nodes (a chain of about
  300 aliases, or 100 copies of a subquery); and a subquery cannot see the
  aliases of the query around it.
- `ORDER BY name` and `DISTINCT ON (name)` refuse a name that two different
  outputs share, as PostgreSQL 18 does. Before, they took the first output
  without a word, where DuckDB takes the last in a `SELECT` and the first after a
  set operation. Outputs that repeat one expression, such as `k` and `t.k`, can
  share a name in every clause.
- **SF 100 through SQL (`37ed0f7`, 64 threads on the 64 cores of one socket
  of a dual EPYC 7763 host):** all 22 queries return the golden answers inside
  the suite's 8 GiB query budget (#118). The largest peak working memory is
  6.7 GiB (Q10); the next are Q13 2.7 GiB, Q15 2.5 GiB and Q09 1.8 GiB. By the
  best of two rounds of best-of-3 warm runs, the 22 queries take **14.7 s
  through SQL and 12.0 s hand-written** (#119). At `755d70a`, five queries
  exceeded 64 GiB and the other 17 took 148.5 s. Each failure had one of
  three causes, found by running these queries on the commits in between:

  | Query | Before #136 | After #136 | After #139 | After #144 | `37ed0f7` |
  | --- | ---: | ---: | ---: | ---: | ---: |
  | Q05 | over 64 GiB | 25.6 GiB, 4.3 s | 0.5 GiB, 0.76 s | | 0.5 GiB, 0.75 s |
  | Q08 | over 64 GiB | 29.8 GiB, 30.8 s | 0.5 GiB, 0.89 s | | 0.5 GiB, 0.86 s |
  | Q09 | over 64 GiB | 43.2 GiB, 36.5 s | 1.8 GiB, 1.22 s | | 1.8 GiB, 1.21 s |
  | Q18 | over 64 GiB | 21.7 GiB, 13.2 s | 0.6 GiB, 0.51 s | | 0.6 GiB, 0.49 s |
  | Q21 | over 64 GiB | 46.7 GiB, 23.4 s | 1.3 GiB, 3.51 s | | 1.3 GiB, 1.71 s |
  | Q17 | 47.5 GiB, 20.8 s | 46.2 GiB, 18.4 s | 46.6 GiB, 19.1 s | 0.2 GiB, 0.99 s | 0.2 GiB, 0.95 s |
  | Q20 | 16.5 GiB, 8.6 s | 16.2 GiB, 8.0 s | 16.5 GiB, 7.6 s | 0.3 GiB, 0.65 s | 0.3 GiB, 0.59 s |
  | Q02 | 13.9 GiB, 4.0 s | 3.5 GiB, 1.06 s | 2.8 GiB, 0.63 s | 0.2 GiB, 0.24 s | 0.2 GiB, 0.19 s |

  - **Joins carried every column of their inputs.** Whole-plan column pruning
    (#136) brought Q05, Q08, Q09, Q18 and Q21 under 64 GiB and Q02 under
    8 GiB.
  - **Joins ran in the order of the `FROM` clause, with the larger input as
    the build side.** Cost-based join order and build-side choice (#139)
    brought those five under 8 GiB and made them 6 to 35 times faster.
  - **A correlated aggregate grouped all of its inner table.** Q17 and Q20
    each grouped all of `lineitem`, and Q02 all of `partsupp`; reading only
    the keys the outer query asks for (#144) fixed all three.

  Q21 then fell from 3.5 s to 1.7 s with the changes to joins that emit build
  rows (#152) and to scan filters (#155). What is left at SF 100, SQL against
  hand-written: Q10 2.24 s against 0.67 s (the per-row cost of a seven-key
  `GROUP BY`, #148, which is also the 6.7 GiB), Q21 1.71 s against 1.04 s,
  Q17 0.95 s against 0.61 s, Q18 0.49 s against 0.31 s, Q16 0.24 s against
  0.17 s, Q19 0.60 s against 0.48 s and Q07 0.84 s against 0.69 s. Seven
  queries are faster through SQL, Q04 (0.28 s against 0.53 s) and Q14 (0.48 s
  against 0.69 s) most. These are diagnostic timings from a probe script, not
  `benchmarks/tpch/suite.py` results; published benchmarks still use the
  hand-written plans. Earlier warm SF 1 medians on Linux x86-64 (8 CPU
  threads, `755d70a`) showed the same pattern as the SF 100 failures: Q01
  84 ms (hand-written 29 ms), Q03 183 ms (37 ms), Q07 860 ms (39 ms), Q18
  869 ms (21 ms), Q19 860 ms (32 ms).
- **What SQL still loses to the hand-written plans at SF 100:** measured with
  #363 and #364 on `1c91c98`, on one socket of a quiet dual 64-core EPYC 7763
  host with one thread per core. All 22 queries take 12.5 s through SQL and
  10.5 s by hand at 64 threads. Planning is 1.0 s of the difference.
  - **Planning.** SQL decoded all 16 `lineitem` columns of the footer on one
    thread, about 90 ms a query ("A footer is decoded only for the columns in use"
    below changes that). The hand-written plans name four or five columns and
    take 38 ms. Footers are 55% to 62% of the planning time of Q10, Q18, Q20
    and Q21, and estimating the same scans again is 22% to 30%.
  - **Locks.** Q05, Q07, Q08 and Q21 make 1.8 to 3.5 times as many voluntary
    context switches as by hand and keep 46 to 53 cores busy instead of 54 to 58.
    Filtered `lineitem` scans hand on 13 to 278 rows a batch, and every join and
    grouping takes a shared lock for each batch. More than 90% of the switches in
    Q05, Q07 and Q21 are waits for those locks (#151).
  - **Names carried through joins.** Q05, Q07 and Q09 carry `n_name` through
    joins of millions of rows and group by it. Rewritten by hand to group by the
    nation's key and add the name afterwards, they run 8%, 14% and 4% faster, and
    `orders` counted by nation name 64% faster. The same rewrite by `p_partkey`,
    with 20 million keys, is 31% slower. A planner rule would need a small limit
    on the number of keys. Not built.
  - **Q21 reads `lineitem` three times.** Keeping the second scan's rows for the
    third would hold about 34 million rows, 0.8 GB, where the cache of selected
    rows stops at 128 MiB. `EXISTS` and `NOT EXISTS` both mark rows of the same
    build, by the same key, from the same table. One probe could set two marks a
    row and hold no input. From operator times that would save about 11 of 43 s
    of CPU on one thread. Not built or measured.
  - On one thread Parquet scans are 83% of the operator CPU of the 22 queries
    (326 of 393 s).
- **A spill directory made Q21 several times slower:** a join counts 56 bytes of
  index for each build row and spills when they no longer fit beside the rest of
  the query. Q21 joins on 73 million orders, but it needs no index: a bitmap of
  their keys lets the probe scan drop every row without a partner. Without a spill
  directory the join finds that out after its last build row. With one, it had
  written its rows to disk by then.

  A join that can end this way now keeps its build rows until the last one, up to
  an eighth of the query limit, and then fills the bitmap or spills. These are semi
  joins, and inner joins that need no column of the build side, on one integer key,
  with a scan as the probe side. If the keys seen so far are already too far apart
  for a bitmap, the join spills at once, as before. All other joins keep their rule.

  One socket of a dual 64-core EPYC 7763 host, 8 I/O threads, 32 CPU threads, SF 100,
  a spill directory and an 8 GiB query limit: Q21 takes 2.32 s, before 5.81 s, and
  writes nothing, before 725 MiB (`de5af6dd` before and after, medians of three
  alternating rounds). Without a directory it takes 1.82 s either way. The other 21
  queries spill nothing and take 14.95 s in total either way.

  For the joins below, 11M filtered `lineitem` rows of SF 10 probe the 15M keys of
  `orders`. Both rules ran in turn in one process, on top of #437: the median change
  of 18 pairs, and twice its standard error.

  | Semi join | Limit | 8 threads | 32 threads |
  | --- | ---: | ---: | ---: |
  | The bitmap settles it | 1,400 MiB | 945 → 282 ms, −71% ± 2 | 1,177 → 166 ms, −86% ± 1 |
  | Spills, known from the first row | 1,400 MiB | +0% ± 3 | +1% ± 1 |
  | Spills, known from the first row | 480 MiB | −3% ± 5 | −2% ± 4 |
  | Spills, known only from the last row | 1,400 MiB | +7% ± 4 | +3% ± 3 |
  | Spills, known only from the last row | 480 MiB | +1% ± 4 | +0% ± 4 |

  - **What got worse.** A join that learns only from its last rows that it has to
    spill has read its build side before it writes, so the two no longer overlap.
    That costs up to 7%.
  - **Near the memory limit.** Of 7,680 runs of semi joins that a bitmap may settle,
    at limits around what they need, 34 worked only before and 22 only after the
    change. Repeated ten times, those that had failed after it work as often with it
    as without. No answer differed. Other random joins came out even too, but few of
    them take this path. A first version failed here: with 1.2 to 1.5 MiB for the whole
    query, a sort or window after the join no longer had enough beside the scan that
    goes on. So a join waits only if there are at least 4 MiB for each thread.
  - **What is left.** With a directory, Q21 is still 27% slower than without
    one. A join that may spill takes in its build rows one batch at a time,
    and it does not read keys on several threads. Below about 5 GiB, Q21 still spills,
    because its build rows take more than an eighth of the limit. Filling the bitmap
    while the rows arrive would avoid keeping them. At tight limits, most joins and
    groupings of TPC-H at SF 1 that spill although they would fit still do so.
  - **What did not work.** A wider rule also estimated the other compact forms of the
    index, such as consecutive keys. It saved little more, and queries near their
    limit failed that had spilled before. Reserves of different sizes moved that
    problem, but did not remove it.
  - Separate processes of the same binary differed by 10% to 20% in the joins that
    spill. That hides changes of this size, hence the comparison in one process.
- **Joins of any kind on any condition:** a join without an equality is a nested
  loop, the hash join with no keys and the condition as its filter. A range of
  probe rows now covers about a million pairs. It was 1,024 rows, so a smaller
  probe side ran on one thread. At SF 10 and 32 threads on a dual 64-core EPYC 7763
  host, 40 customers joined to 15M orders on `o_totalprice > c_acctbal * 50` went
  from 37.2 s to 1.7 to 1.8 s. The same join as `LEFT`, `RIGHT` or `FULL` takes 1.2
  to 1.3 s. 20,000 orders joined to themselves on two inequalities take 1.3 to
  1.6 s for each kind. The tables were in memory, and the joins added at most 22 MiB.
  DuckDB 2.0.1 took 0.11 to 0.14 s and 0.29 to 0.33 s. It sorts both sides on an
  inequality, which is the next step here.
- **Scalar subqueries anywhere in an expression:** `v > (SELECT avg(w) FROM u) OR
  k = 1` and the same under `NOT` and `CASE` join the value to the outer rows as
  a comparison in a `WHERE` conjunct does. A subquery with a second row is an
  error even if no row needs its value, as in DuckDB 2.0.1. 4,200 random
  statements gave no value that differs from DuckDB. The 65 TPC-H and ClickBench
  plans are unchanged.
- **Correlated subqueries with any comparison, and `LATERAL`:** a `SELECT` that
  equality joins cannot answer is planned once for the distinct outer values it
  reads (`src/sql/unnest.cc`). A first version also took outer reads in `FROM`, set
  operations, windows and nested subqueries. Two reviews found wrong answers in it,
  because it settled names twice and kept outer columns beside the subquery's own.
  Names are now settled once and outer columns are constants, and those forms are
  refused. 79,000 random statements with colliding names gave no value that differs
  from DuckDB 2.0.1, and nothing that `main` accepted changed. The 65 TPC-H and
  ClickBench plans are unchanged. With no equality between the subquery and the
  outer query, the join tests every pair of rows.
- **Names in `ON`:** the planner collects a tree of inner joins before it looks up
  their conditions, so `ON` saw the tables of later joins. A name that a later
  table also has was called ambiguous, and one that only a later table has was
  accepted. `SettleOnNames` now looks each name up at its own join. Of 15,120
  joins that combine every way to clash, 456 gave another answer than DuckDB 2.0.1
  without an error and 2,420 valid ones failed. Now none and 440 do. Those 440 have
  a subquery in `ON` that names a table before the join, which is an error. The
  plans of 7,534 random joins that worked before are unchanged.
- **Aliases that are also outer columns:** in `QUALIFY` and in the aggregates of
  `HAVING`, DuckDB reads the outer column where 0.5.1 read the alias, with no
  error. The same holds for an alias of the outer query. A subquery now reads the
  outer value too or refuses the name. Of 9,000 random statements with such names,
  401 gave another answer than DuckDB 2.0.1 before and none do now.
- **Correlated aggregates read only demanded keys:** a correlated scalar
  aggregate is decorrelated into a `GROUP BY` over the subquery's correlation
  keys. When the outer relation is estimated to have fewer rows than that
  grouping has groups, the subquery is first semi-joined to the outer
  relation's distinct keys, so only those groups are aggregated. At SF 10
  (`16d4621` plus this change; shared 128-CPU Linux host under load averages of
  50 to 70, 32 threads, 6.4 GiB query budget, median of four best-of-3 warm
  rounds in alternating order) Q17 fell from 1,445 ms and 4.9 GiB peak working
  memory to 154 ms and 0.06 GiB (hand-written 95 ms), Q20 from 596 ms and
  2.0 GiB to 120 ms and 0.13 GiB (108 ms), and Q02 from 101 ms and 0.32 GiB to
  56 ms and 0.08 GiB (50 ms). The other 19 plans are unchanged. A diagnostic
  query outside TPC-H, each `part` row compared with its parts' average
  `lineitem` price, ran in the same time as before when the outer query kept
  98% of the parts (about 1.3 s) and in 0.6 s, 0.12 s and 0.08 s when it kept
  50%, 10% and 2%. Limitations: the rule depends on row estimates, so a wrong
  estimate keeps the old plan or adds one semi join; the outer relation is
  evaluated once and shared, which holds its rows in memory, or evaluated
  twice when a `LIMIT` without `ORDER BY` elsewhere in the query turns sharing
  off and a second read must give the same rows.
- **Outer keys that are already unique are not made distinct again:** the keys
  above come from the outer relation, and the planner removed repeats before it
  filtered the subquery by them. In Q20 they are `partsupp`'s primary key, so it
  hashed 868,888 rows and dropped none. A declared key among the correlated
  columns now skips that step, for subqueries with and without an aggregate. The
  keys only filter the subquery, so a repeat could never change an answer.
  - At SF 100 and 64 threads Q20's execution falls from 531 to 502 ms, against
    457 ms by hand, and uses 1.8 s less CPU. These are medians of four
    alternating rounds, best of seven, on one socket of a quiet dual 64-core EPYC
    7763 host, `1c91c98` with #363 and #364 and an 8 GiB query limit. At 8 threads
    Q20 does not change.
  - On one thread at SF 1, two correlated averages over `orders` and `lineitem`
    use 9% and 14% less CPU.
  - Of the 65 TPC-H and ClickBench plans only Q20's changes.
  - Without the step the planner took the groups for twice as many as before. In
    a query outside TPC-H it then built the last join's table from the wide outer
    rows, at up to 11 times the memory. When only demanded keys are grouped there
    are never more groups than outer rows, so the join now always builds on the
    groups.
  - A conversion that maps several keys to one value still makes the filter larger
    than it has to be. Measured on Linux x86-64 only.
- **A relation read twice is evaluated once when a second read could differ
  (#146):** one query can read the same relation twice: a CTE named twice, a
  self-join of a `Query` object, or a planner rewrite that reads the outer
  relation again for its keys. The engine shared such a relation only as an
  optimization, and not at all in a query with a `LIMIT` without `ORDER BY`.
  A relation with its own `LIMIT` then kept different rows on each read:
  `WITH x AS (SELECT k FROM t GROUP BY k LIMIT 50) SELECT count(*) FROM x a
  JOIN x b ON a.k = b.k` returned 0 instead of 50 in 7 of 12 runs on a 2M-row
  Parquet file with 8 threads, and a stream table read twice failed with
  `stream input has already been executed`. Sharing is now required for the
  subplan where the difference starts: a stream source, a `LIMIT`, a window
  function, `any_value`, or a floating-point `SUM`, `AVG`, `MIN` or `MAX`.
  Subplans above it keep the optional rules. The reproducers return the right
  answer in 30 of 30 runs. Limitations: a required shared result is held in
  memory in full; a bare stream that feeds a `UNION ALL` keeps its
  batch-by-batch replay, so that an unbounded stream still works under a
  `LIMIT`; two `Query` objects built separately over one stream are still two
  reads.
- `* EXCLUDE`, `* REPLACE`, queries that start with `FROM`, `TABLE t` and
  `UNION [ALL] BY NAME` are supported in SQL. All are rewritten to forms the
  planner already had, so they add no operator. `exclude`, `replace`, `table`,
  `from`, `by` and `name` stay usable as unquoted column names. A correlated
  `IN`, `ANY`, `ALL` or scalar subquery still cannot select a star, and a
  correlated `EXISTS` cannot select a modified one. That form took several
  rounds of fixes and nobody needs it, so it was dropped. A correlated `EXISTS`
  now checks the columns of a plain star: `EXISTS (SELECT *, count(*) ...)` was
  true for every outer row, where DuckDB refuses it.
- **Recent planner and SQL improvements (`d4ea564`..`09f0c11`, #125, #127, #128, #112):**
  - Constant folding (`TryFoldConstant`) evaluates pure constant scalar
    expressions during binding while preserving deferred runtime errors, and
    bare integer literals in decimal arithmetic, comparisons, `CASE` and
    `COALESCE` size by their significant digit count (for example,
    `1 - l_discount` stays `DECIMAL(16, 2)` instead of widening past 18 digits)
    (#125).
  - `BETWEEN` and `BETWEEN SYMMETRIC` predicates push into Parquet row-group
    pruning and SIMD range selection (#127).
  - Parquet scans feeding `ORDER BY` and `ORDER BY ... LIMIT` scale across
    worker threads using source row ordinals, and SQL `ORDER BY ... LIMIT` with
    unselected sort keys fuses into top-K (#128).
  - Parquet scans (`scan_parquet`, `register`, `read_parquet(...)`, and bare
    `FROM '...'` / `DESCRIBE '...'` literals) expand `*`, `?`, `[...]`, and `**`
    globs, and `read_parquet(?)` supports bound string parameters in ADBC
    prepared statements (#112).
- **Math functions, bit operators and powers in SQL.** The trigonometric
  functions, `cbrt`, `gcd`, `lcm`, `&`, `|`, `<<`, `>>`, `~` and `xor` are engine
  operations with Python and C++ spellings, and `^` and `**` are powers. A filter
  that uses them can be pushed into a scan, unless a row can make it fail, as in
  `<<`, `gcd` and `lcm`. Limitations: no bit operator takes a `UBIGINT` together
  with a signed column, and a Parquet scan does not skip row groups by them.
- **Date functions in SQL.** `strftime`, `strptime`, `make_date` and `make_time`
  are engine operations with Python and C++ spellings. `dayname`, `last_day`,
  `epoch_ms`, `to_timestamp`, `time_bucket` and compound intervals are built from
  them and from existing operations. On 600,000 random timestamps between the
  years 1 and 9999, every format specifier, bucket width and interval tried gave
  DuckDB 2.0.1's answer. `time_bucket` with a width of one calendar unit is
  planned as `date_trunc`. Limitations: `strptime` refuses week numbers and time
  zone names, `time_bucket` takes no origin, and `INTERVAL (column) DAY`, `age()`
  and `ts - ts` are still missing. The last two need an interval column type.
- **`range` and `generate_series` in SQL.** They are a scan that computes its
  numbers, so several threads can work on one, `LIMIT` ends it early, and joins
  know its size and bounds. 3,306 random calls gave DuckDB 2.0.1's answers.
  With dates or timestamps the step is an interval, and 32,000 random calls gave
  the same rows. One case differs on purpose: DuckDB adds the parts of a
  backward interval in reverse order for `TIMESTAMPTZ` and not for `TIMESTAMP`.
  Limitation: no column of another table as an argument.
- **Cost-based planning (#136, #139):** joins are ordered from metadata-only
  cardinality estimates, unused columns are pruned through the whole plan, and
  a cross-table `OR` also filters each table that every arm restricts.
- **SF 10 after the Q19 fix (`16d4621` plus this change; shared 128-CPU Linux
  host under load averages of 30 to 100, 32 threads, 6.4 GiB query budget,
  median of three best-of-3 warm rounds):** all 22 SQL queries pass. Q19 fell
  from 1,744 ms to 92 ms (hand-written 74 ms). Its `OR` arms compare with
  `1 + 10`-style constants, and a syntactic check treated any arithmetic as
  able to fail, which disabled `OR` filter extraction; the check now runs on
  the bound, constant-folded expression. The other 21 plans are unchanged.
- **References to one file in a statement share its scan (#119):** each table
  reference opened the file and parsed its footer again, on one thread. One
  `lineitem` reference costs about 40 ms at SF 100. Planning opened that file
  four times for Q21, three for Q18 and twice for Q4, Q17 and Q20. A statement
  now opens each file once, and every reference gets its own query node over the
  shared metadata. All 66 SQL plans (22 queries at SF 1, 10 and 100) are
  unchanged.

  Planning time, Apple M1 Pro, `-O2`, `1c91c98` before and after, two series of
  seven alternating pairs, medians of series 1 / series 2:

  | SF 100 | Before | After |
  | --- | ---: | ---: |
  | Q04 | 94 / 92 ms | 52 / 50 ms |
  | Q17 | 104 / 104 ms | 59 / 58 ms |
  | Q18 | 153 / 152 ms | 67 / 66 ms |
  | Q20 | 112 / 113 ms | 66 / 65 ms |
  | Q21 | 195 / 194 ms | 71 / 69 ms |
  | Q06, one reference | 41 / 41 ms | 40 / 40 ms |
  | All 22 | 1,303 / 1,298 ms | 937 / 926 ms |

  - At SF 10 all 22 fall from 124 / 116 to 90 / 88 ms.
  - Whole-query timing was inconclusive. Other work on the desktop (load
    averages of 4 to 18) moved the unchanged Q06 and Q12 by -43% to +51%
    between pairs, and the total of seven queries was faster in 3 of 7 pairs
    in both series.
  - Only the plan holds a shared scan, so a file that planning reads and then
    drops is closed before the statement runs. Q20 opens `partsupp` twice for
    that reason: the first query over it is discarded.
  - A second statement still parses the footer again. Sharing it between
    statements needs a rule for files that change and for the memory held.
  - On one socket of a dual 64-core EPYC 7763 host at SF 100, `1c91c98` with and
    without this change alone, planning all 22 queries falls from 2.12 to 1.76 s.
    The whole run falls from 12.97 to 12.56 s at 64 threads (five rounds) and from
    52.9 to 52.5 s at 8 (three rounds). Q04 is 14% faster at 64 threads,
    planning included. Q21 holds 19 MB of file metadata instead of 53 MB.
- **A footer is decoded only for the columns in use:** planning used to build
  the position, size and bounds of every column of every row group. Now one pass
  over the footer checks it and notes where the column chunks begin. An entry is
  decoded when planning or a scan asks for it. The columns that a scan estimate
  goes through stay decoded with the scan. Integers in the footer are loaded
  eight bytes at a time. Bounds of four or eight bytes are loaded directly, and a
  scan estimate decodes each of them once for the whole table and for the row
  groups left.

  Planning plus clean-up at 32 threads, one socket of a quiet dual 64-core EPYC
  7763 host, `de5af6dd` without and with this change, sums of the medians per
  statement, two blocks each. All 65 plans are unchanged:

  | Statements | Tables from | Before | After |
  | --- | --- | ---: | ---: |
  | 22 TPC-H, SF 100 | paths | 1,427 / 1,426 ms | 874 / 871 ms |
  | 22 TPC-H, SF 100 | opened scans | 228 / 229 ms | 74 / 74 ms |
  | 22 TPC-H, SF 10 | paths | 105 / 105 ms | 92 / 92 ms |
  | 22 TPC-H, SF 10 | opened scans | 28 / 28 ms | 15 / 15 ms |
  | 43 ClickBench, 100 files | paths | 580 / 584 ms | 385 / 383 ms |
  | 43 ClickBench, 100 files | opened scans | 14 / 14 ms | 14 / 14 ms |
  | 43 ClickBench, one file of 763 row groups | path | 1,125 / 1,126 ms | 456 / 455 ms |

  The last file has one million rows, written by Quixote with bounds for all 105
  columns. Its footer has the shape of one file with all rows.

  - Whole queries at 32 threads, tables from paths, all 65 answers verified:
    ClickBench 9.24 s before and 8.76 s after in one round against `de5af6dd`,
    10.19 to 10.33 s and 9.89 to 10.14 s in three rounds against `8d82b4bf`. TPC-H
    SF 10 is level. At SF 100 and 64 threads, Q6 from a path falls from 280 to
    230 ms and Q3 from 545 to 497 ms.
  - `metadata_logical_bytes` now counts what a scan holds: the footer, the
    positions and the kept columns. An opened SF 100 `lineitem` scan (16.8 MB
    footer) holds 18 MB instead of 24 MB, of which 17 MB were reported. After a
    join it held 34 MB, because the estimate asked for the bounds of all 11
    numeric columns and the scan keeps them. The next entry changes that.
- **A join estimate reads the bounds of only those columns that it uses:** the
  planner now tells a scan which columns those are: join keys, group keys,
  filters, and sums with a condition on them. The join order estimates its tables
  once, when it knows which columns are compared.

  The same measurement as above, `cd60fc25` without and with this change, three
  alternating blocks each, planning plus clean-up:

  | Statements | Tables from | Before | After |
  | --- | --- | ---: | ---: |
  | 22 TPC-H, SF 100 | paths | 877 / 883 / 893 ms | 560 / 554 / 571 ms |
  | 22 TPC-H, SF 100 | opened scans | 74 / 74 / 74 ms | 36 / 36 / 37 ms |
  | 43 ClickBench, 100 files | paths | 381 / 379 / 381 ms | 374 / 372 / 378 ms |

  - An opened SF 100 `lineitem` scan holds 19 MB after a join on its order key
    instead of 32 MB. All eight tables hold 27 MB after Q3 instead of 39 MB, and
    37 MB after all 22 statements instead of 43 MB.
  - Plans do not change: 219 TPC-H and ClickBench plans at four scales and 1,012
    random joins are identical. A build that made every estimate with all columns
    and with the needed ones found no difference in 197,611 of them.
  - A statement asks for the same estimate more than once: 163 times in the 22
    statements, of which 78 differ. Remembering them would save about 7% of the
    time in estimates, because the scan keeps what it has decoded.
- **A query notices that a Parquet file changed after planning.** A scan of one
  file never looked. After the file was rewritten in place, a filter for the new
  rows returned nothing, because the old statistics excluded every row group. A
  scan of several files looked only at files whose data it read. Now every file
  that a result depends on is compared by device, inode, size, write time and
  change time, and open files once more after each read. 0.5.1 has the bug.

  The check costs one `stat` for a scan of one file, and one for each file that no
  thread opens. Four alternating blocks for each build on one socket of a quiet dual
  64-core EPYC 7763 host against `8d82b4bf` (`-O2`, opened scans, medians):

  | Query | Threads | Before | After |
  | --- | ---: | ---: | ---: |
  | `count(*)`, ClickBench, 100 files | 32 | 3.90 ms | 4.13 ms |
  | ClickBench Q1, 100 files | 32 | 8.08 ms | 8.23 ms |
  | ClickBench Q19, 100 files | 32 | 8.23 ms | 8.13 ms |
  | TPC-H Q6, SF 10, one file | 64 | 22.8 ms | 23.1 ms |
  | TPC-H Q6, SF 100, one file | 64 | 200.5 ms | 198.7 ms |

  All 65 ClickBench and TPC-H SF 10 answers verify in three rounds on 32 threads.
  ClickBench took 10.26–10.31 s before and 10.28–10.37 s after, TPC-H 1.72–1.74 s
  and 1.74–1.75 s.

  Limitations:
    - A write through a mapping that was already written to moves no time. Older
      Linux kernels count file times in steps of milliseconds. A change within
      such a step is noticed only if the size changes.
    - A statement that reads one file twice fails if the file is replaced in
      between, although its first scan would have been right.
    - 16 more bytes in each scan context made Zstd 10% slower in a query of 1 ms,
      with the same number of instructions. The placement of the decompression
      buffers matters and is left to chance.
- **Spilled joins probe in ranges that fill a batch (#151):** a spilled join
  stopped getting faster after 4 threads. Its contexts took 1,024 probe rows
  at a time and published in order, so at 8 threads they mostly waited for
  their turn: probing took 187 ms of wall time, against 83 ms at 4 threads.
  A range now covers up to 4,096 rows, as in memory. Its size follows the
  matches per row seen so far in the build chunk, so that one range gives
  about one batch. Output order is unchanged.

  Apple M1 Pro, `-O2`, `30b1a5f` before and after, SF 10, 8 threads, two series
  of seven alternating pairs, medians of series 1 / series 2. `lineitem` with
  `l_quantity < 10` probes 15M `orders` rows under a 480 MiB limit. The
  `partsupp` join has four matches per probe row, and the control does not
  spill:

  | Join | Before | After | Context switches |
  | --- | ---: | ---: | ---: |
  | Inner | 713 / 711 ms | 614 / 624 ms | 82,000 → 50,000 |
  | Right | 826 / 842 ms | 713 / 731 ms | 111,000 → 68,000 |
  | Left | 704 / 718 ms | 612 / 618 ms | 88,000 → 57,000 |
  | Inner, `partsupp` build, 256 MiB | 634 / 628 ms | 636 / 630 ms | 66,000 → 66,000 |
  | Inner, in memory (control) | 161 / 164 ms | 164 / 163 ms | 12,000 → 12,000 |

  - CPU time falls by 13% to 18% in the first three rows. Switches are
    voluntary plus involuntary; macOS does not separate them reliably.
  - In four pairs, semi and anti joins took 11% and 13% less time, a residual
    filter 9% less, and a 64 MiB limit 3% less. About 15 matches per row did
    not change. Inner joins at 1 and 4 threads changed by about 1%.
  - Always taking 4,096 rows made the join with four matches per row 84%
    slower: one range then gives four batches, and the others wait for it.
  - Reading several build frames per I/O task did not change the wall time.
  - TPC-H at SF 10 with a 256 MiB limit spills only in Q9 and Q14. All 22
    answers match, and Q9 was unchanged within noise (620 and 616 ms).
  - Partitioning and writing still run on one thread each. Not measured on
    Linux or above 8 threads.
- **Right and full outer joins probe on every context (#149):** a join that
  keeps the unmatched rows of its build side records which build rows matched.
  Each probe context recorded its matches while holding the join's lock, so
  the other contexts waited: at 32 threads the query kept about 6 cores busy
  where the same inner join kept about 23. Each context now records its
  matches before taking the lock; the matched set was already atomic. A SQL
  `LEFT JOIN` is affected whenever the planner builds on the preserved table,
  as in Q13. At SF 10 (`313227d` plus this change; shared 128-CPU Linux host
  under load averages of 25 to 35, 32 threads, 6.4 GiB query budget, two
  alternating rounds of best-of-5 warm runs) `customer LEFT JOIN orders`
  counted in 36 to 38 ms instead of 105 to 114 ms (inner join 34 ms), the same
  join carrying a string column in 70 to 75 ms instead of 127 to 140 ms, as a
  `FULL JOIN` in 71 ms instead of 126 to 140 ms, with a residual condition in
  156 ms instead of 214 to 221 ms, and a right join of `lineitem` to a 15M-row
  `orders` build in 380 to 418 ms instead of 674 to 686 ms. Q13 through SQL
  fell from 152 to 161 ms to 106 to 108 ms (hand-written 79 to 82 ms); the
  other 21 SQL plans and all 22 hand-written plans are within run-to-run
  noise. At 1 and 4 threads there is no measurable difference. Limitations:
  measured on Linux x86-64 only; a join that spilled still records matches
  under its lock.
- **Build rows emitted after the probe use every context (#149):** a right or
  full outer join emits its unmatched build rows after the probe, and a right
  semi or anti join emits all of its output then. One context did this, one
  build batch per call, so a build that arrived in small batches produced
  small output batches one at a time. In Q21 through SQL the two joins that
  implement `EXISTS` and `NOT EXISTS` each have a 0.7M-row build that arrived
  in about 2,400 batches; emitting them took 52 to 67 ms and 20 to 30 ms with
  one core busy. Contexts now take ranges of 4,096 build rows the way they
  take probe ranges, gather across build batches, and publish in build order
  when the consumer needs order. At SF 10 (same host and settings as above,
  load averages of 40 to 58, against the previous change) Q21 through SQL fell
  from 290 to 345 ms to 220 to 274 ms (hand-written 134 to 179 ms) and Q04
  from 44 to 52 ms to 32 to 43 ms; the other SQL plans and the hand-written
  plans are within run-to-run noise. Joins outside TPC-H against a 15M-row
  `orders` build: a right anti join that emits 12.9M rows 364 to 196 ms, a
  right semi join that emits 2.1M rows 271 to 202 ms, right and full outer
  joins with 12.9M unmatched rows 605 to 451 ms and 658 to 426 ms. One thread
  is unchanged. Limitations: measured on Linux x86-64 only; in these joins
  the voluntary context switches per run rose from about 29,000 to about
  36,000, because 32 contexts now feed the consumer after the probe where one
  did; a join that spilled still emits these rows from one context.
- **Every context assigns rows to the partitions of a spilled join (#151):**
  one context at a time hashed the rows and listed them by partition, under the
  join's lock. That took about 157 ms per run of the inner join below, and
  about 310 ms at the 64 MiB limit. A context now takes a slice of up to 32,768
  rows under the lock and assigns its rows outside it. Each slice has its own
  row lists, read in slice order, so rows keep their input order. A flush waits
  for the slices taken before it. A join with room for only one context keeps
  the lock.

  Apple M1 Pro, `-O2`, `8d82b4bf` before and after, SF 10, 8 CPU and 8 I/O
  threads, two series of seven alternating pairs, medians of series 1 /
  series 2. `lineitem` with `l_quantity < 10` probes 15M `orders` rows:

  | Join | Limit | Before | After | Median change per pair |
  | --- | ---: | ---: | ---: | ---: |
  | Inner | 480 MiB | 576 / 589 ms | 512 / 503 ms | −11.6% / −14.6% |
  | Right | 480 MiB | 699 / 685 ms | 642 / 633 ms | −8.9% / −7.7% |
  | Inner | 64 MiB | 1,699 / 1,697 ms | 1,663 / 1,672 ms | −1.5% / −1.4% |
  | Inner, in memory (control) | 8 GiB | 170 / 173 ms | 171 / 165 ms | −0.5% / −4.1% |

  - Fewer pairs: a left join took 8% less time and a join with four matches per
    row 5% less at 8 threads (five pairs). The inner join took 6% less at 4
    threads and 1% less at 2 (four pairs), and was unchanged at 1 (+0.7%, seven
    pairs).
  - The 64 MiB limit gains little: a flush there holds one or two slices, so few
    contexts can work at once. Its CPU time rises by about 5%. At 480 MiB, CPU
    time falls by about 2% and context switches by 7% to 9%.
  - A first version woke the other contexts after every slice. At the 64 MiB
    limit that gained nothing (between 0% and 2% slower).
  - An earlier pair of series ran beside other work and is not used: its control
    moved between −31% and +64% per pair.
  - Not measured on Linux or above 8 threads.
- **Several I/O threads write the partitions of a spilled join (#151):** one
  I/O task gathered and wrote all 17 partitions of a flush in turn, 188 ms per
  run of the inner join below. Up to four contexts now share a flush. Each
  partition has its own file and only one flush is live, so rows keep their
  order. Partitioning keeps a context and scans keep an I/O thread. With one or
  two contexts, fewer than three I/O threads, or a query limit below 64 MiB,
  one task writes as before.

  Apple M1 Pro, `-O2`, `8550e50` before and after, SF 10, 8 CPU and 4 I/O
  threads, two series of seven alternating pairs, medians of series 1 /
  series 2. `lineitem` with `l_quantity < 10` probes 15M `orders` rows, except
  in the `partsupp` join:

  | Join | Limit | Before | After |
  | --- | ---: | ---: | ---: |
  | Inner | 480 MiB | 713 / 713 ms | 652 / 656 ms |
  | Right | 480 MiB | 837 / 840 ms | 780 / 784 ms |
  | Inner | 64 MiB | 1,943 / 1,945 ms | 1,696 / 1,711 ms |
  | Inner, `partsupp` build | 256 MiB | 635 / 630 ms | 602 / 596 ms |
  | Inner, in memory (control) | 8 GiB | 162 / 163 ms | 161 / 162 ms |

  - CPU time rises by 1% to 7%, or by 8% to 10% at the 64 MiB limit with the
    default I/O threads. Peak memory rises by up to 6 MiB at the 480 MiB limit.
  - With as many I/O threads as CPU threads, the default, the inner joins took
    3% and 12% less time at 4 threads and 8% and 12% less at 8 (four pairs).
  - A first version also shared a flush with one or two I/O threads. At 4 CPU
    threads that made the inner join 1% and 4% slower, since the writers took
    the I/O threads the scans needed.
  - One thread still assigned rows to partitions here, under the join's lock;
    the entry above changes that. Not measured on a slow disk.
- **A large build that becomes a scan filter is filled on every context:** a
  semi join, or an inner join that needs no column of its build side and has
  unique build keys, is settled by an exact bitmap of the build keys that the
  probe scan tests. One context filled that bitmap. Ordinary join filters of
  the same size were already filled in parallel; a build of 65,536 keys or
  more now uses the same tasks. At SF 10 (`ccfb050` plus this change; shared
  128-CPU Linux host under load averages of 31 to 54, 32 threads, three
  alternating rounds of best-of-5 warm runs) `lineitem JOIN orders` on a
  15M-key build counted in 67 to 68 ms instead of 115 to 117 ms, `lineitem`
  filtered by a 7.3M-key `IN` subquery on `orders` in 98 to 115 ms instead of
  126 to 130 ms, and Q21 through SQL fell from 248–251 ms to 216–225 ms.
  Builds of 2M and 1.5M keys gained 3 to 8 ms; smaller builds, process CPU
  time and voluntary context switches did not change. On a quiet host (dual
  64-core EPYC 7763, 32 threads pinned to 32 cores of one socket, three
  alternating rounds) Q21 through SQL fell from 223–225 ms to 196–197 ms and
  the 15M-key join from 130–135 ms to 56–59 ms, with the other 21 SQL queries
  and the hand-written plans unchanged; the 7.3M-key `IN` query showed no
  clear change there (159–177 ms against 159–182 ms). Limitations: measured
  on Linux x86-64 only; a join that spilled is not affected.
- **A decimal group key of at most 18 digits is grouped by its value
  (#148):** every `Decimal128` key was treated as a wide value: each row's 16
  bytes were interned through the context's string pool, at the cost of a
  string key. A decimal of at most 18 digits fits the lookup's 64-bit lane,
  so it now takes the integer path; wider decimals are unchanged. On a quiet
  host (dual 64-core EPYC 7763, SF 10, 32 threads pinned to 32 cores of one
  socket, `37ed0f7` plus this change) `customer JOIN orders` grouped by
  `c_custkey, c_acctbal` (15M rows, 1M groups) fell from 831 ms to 282 ms,
  from 1,385 ns to 442 ns of CPU per row, and from 2.9 GiB to 1.4 GiB of peak
  working memory; the same query grouped by two integers takes 256 ms. Q10,
  where `c_acctbal` is one of six wide keys, fell from 183–184 ms to
  171–174 ms through SQL. At SF 100 with 64 threads, over 24 runs of each
  build, its `GROUP BY` used 43–44 s of CPU before and 37–38 s after, its
  wall time was 2.30–2.67 s before and 2.15–2.38 s after, and its peak
  working memory fell from 6.7 GiB to 5.0 GiB. The other 21 SQL queries and
  the hand-written plans did not move by more than 3%, except the
  hand-written Q02 and Q16, which vary by 15 to 20% between rounds on both
  builds and group by no decimal. Limitations: measured on Linux x86-64
  only. One of the 24 unchanged runs of Q10 at SF 100 took 1.94 s with the
  same `GROUP BY` CPU, and a few earlier ones about 1.8 s; no run with the
  change was that fast, and the cause of those fast runs is not known.
  String keys, which are five of Q10's six wide keys, are unchanged.
- **An interned group key keeps its hash (#148):** a CPU sample of
  `customer JOIN orders` grouped by `c_custkey` and four string columns
  (15M rows, 1M groups, 16 threads) put 67% of the query's CPU in the
  string pool's `Intern`. The pool is a `std::unordered_map` with a custom
  hash, so libstdc++ does not cache hash codes in its nodes: finding where a
  bucket ends hashed the next stored key's bytes, growing the map hashed
  every key again, and one new key was hashed three times (the caller's
  cache, the find and the insert). A merge and its partitioning hashed each
  source key once more. The pool now stores each key's hash beside it and
  takes the caller's hash, and a merge or partition reads the stored hash.
  On a quiet host (dual 64-core EPYC 7763, SF 10, 32 threads pinned to 32
  cores of one socket, `3ced8bb` plus this change, best of two alternating
  rounds) the query above fell from 3,708 ms to 3,345 ms and its `GROUP BY`
  from 79.4 s to 69.7 s of CPU; one string key (`c_name`) from 875 ms to
  830 ms; `orders` by `o_clerk` (10K groups) from 72 ms to 66 ms; `part` by
  `p_name, p_brand` (2M groups) from 98 ms to 88 ms; Q10 through SQL from
  174 ms to 164 ms in both rounds. Group-bys on integer keys and the other
  21 SQL queries showed no clear change: `orders` by `o_custkey,
  o_orderdate` took 215–242 ms before and 227–240 ms after over five rounds.
  Limitations: measured on Linux x86-64 only. The sample after the change
  shows the same share of CPU in `Intern`, now as cache misses on map nodes
  (each lookup loads a bucket, a node and often a second node); a 5 to 10%
  gain is what removing the hashing was worth. libc++ caches hash codes in
  its nodes, so there only the repeated hashing of the looked-up key and of
  merged keys is saved. The MSVC library was not examined, and neither was
  measured.
- **A context appends string keys that are nearly all new (#148):** a
  `GROUP BY` on string keys looked every string up twice, once in the
  context's own pool and once in the merge's destination, and each lookup
  costs several cache misses in a large pool. Where nearly every row of a
  context brings a new string, its own lookup finds nothing. Such a context
  now stores the string under a new ID and the row as a new group, unless the
  row before it has the same key, and leaves the lookup to the merge. The
  rules, each of which replaced a version that measured worse:
    - The choice is made for each string key column. A column with few values
      stays interned. Appending every column made `orders` by `o_custkey,
      o_orderpriority` 60% slower with twice the memory (311 ms, 1.62 GiB),
      because five strings were stored once per row.
    - The choice comes from a sample. Keys whose hash falls in one sixteenth
      of the hash space are always looked up, and a column appends while at
      least half of the sampled runs bring it a new string (three quarters to
      start). Choosing from all rows switched the mode on every batch for an
      input that repeated each key once, because an appended key looks new
      again when it is next looked up.
    - The choice is made again after every 1,024 rows. Made once per batch,
      a context appended a whole batch of up to 32,768 keys it already held.
      With 16 threads on three cores that raised the peak of a 16-context
      merge test from 76–102 MiB to 92–110 MiB, and the test once exceeded
      its 128 MiB limit on the macOS runner.
    - A state stops appending when under half the expected share of runs has
      a sampled key over 2,048 runs. Most rows then carry a few keys outside
      the sample, and no sampled run would ever show that they repeat. Review
      found this: after a run of new keys, two alternating keys outside the
      sample were stored once per row without end.
    - A column's new strings are counted, not the groups that carry one, and
      each batch is counted once. Review found both: when two tags that the
      state had not seen arrived on every new group, the tag column was
      taken for all new and copied once per row until the next choice; and
      an appended batch was counted a second time by the lookup path.
    - A context starts only when its pool holds 16,384 strings and the
      parallel merge is certain to run, that is when the contexts other than
      the largest hold 32,768 groups. A single context has no merge; appending
      there doubled its peak (190 MiB to 329 MiB for 300,000 unique keys).

  On a quiet host (dual 64-core EPYC 7763, SF 10, 32 threads pinned to 32
  cores of one socket, `ed5a452` against this change, both built on that
  host, two alternating rounds) `customer JOIN orders` (15M rows, 1M groups)
  grouped by `c_custkey` and five string or decimal customer columns fell
  from 3,367–3,377 ms to 2,169–2,354 ms and its `GROUP BY` from 70.5–70.8 s
  to 37.3–38.0 s of CPU; by `c_custkey, c_name, c_phone` from 1,683–1,699 ms
  to 1,114–1,237 ms; by `c_name` alone from 823–844 ms to 627–669 ms. Peak
  working memory fell 4 to 9% with three or more keys and changed by −5% to
  +8% with one string key (2.72 GiB to 2.91–2.93 GiB for `c_name`). Q10
  through SQL fell from 162–163 ms to 154 ms at SF 10. At SF 100 with 64
  threads its peak fell from 5.65–5.67 GiB to 5.35–5.40 GiB; its time was
  2,019 and 1,635 ms before and 1,410 and 1,912 ms after, where four rounds
  of the two preceding versions of this change gave 2,033–2,085 ms before
  and 1,863–1,955 ms after. The fast runs are the ones already recorded
  above as unexplained, now seen on both builds, so the SF 100 time is not
  evidence either way. Queries the change must leave alone did not move:
  `orders` by `o_custkey, o_orderpriority` (4.6M groups, five priorities)
  196–212 ms before and 185–186 ms after, by `o_clerk` 66 ms and 66–67 ms,
  `c_custkey` alone 194–195 ms and 191–193 ms, the SQL total 1,885–1,891 ms
  and 1,879–1,882 ms, and the hand-written total 1,659 ms and 1,661 ms in
  one round. Over nine rounds of the last two versions of this change,
  `orders` by `o_custkey, o_orderdate` ranged
  from 213 to 249 ms before and from 212 to 245 ms after, although five
  consecutive rounds of one session had every run after the change above
  every run before. `part` by `p_name, p_brand` (2M groups) took 87–89 ms
  before and 88–92 ms after over the same rounds: its contexts keep the sample
  and gain nothing, because each holds only about 62,000 rows. Hand-written
  Q16 ranged from 34 to 58 ms before and from 37 to 56 ms after over twelve
  alternating runs. With 16 threads on three cores the 16-context merge
  test peaked at 82–102 MiB before and 88–110 MiB after. Limitations:
  measured on Linux x86-64 only. A runtime with a spill directory,
  `COUNT(DISTINCT)` plans, plans with a pushed `HAVING` filter, string keys
  that are expressions, wide decimal keys and states built from sorted key
  ranges keep their lookups. A heavily skewed input can still cost memory:
  while keys outside the sample carry up to about half of the runs, their
  rows are appended and merged later. Q10 gains little. Its merge still
  interns five strings per group, and, as an inference from its memory use
  and not a count, about half of its rows repeat the key of the row before,
  which the context's lookup removed before as well.
- **A filter decides `OR` and `AND` over plain comparisons arm by arm:**
  Q19 through SQL spent 491 ms of CPU in the `lineitem` filter against 106 ms
  hand-written. The SQL planner already splits out the conditions every arm
  of Q19's `OR` shares, so the filter was `l_shipmode IN (...)`,
  `l_shipinstruct = ...` and an `OR` of three quantity ranges. The `OR` was
  the cost: the expression evaluator handles a boolean node by reading every
  operand for every row, one row at a time through a type switch, and it
  cannot skip a row, because an arm with arithmetic must still report its
  error. When every leaf is a comparison of columns and literals, a
  membership or null test on a column, or a Boolean column, no arm can fail.
  The filter then narrows a copy of the rows by the left arm, narrows the
  rows the left arm did not keep by the right arm, and merges the two; a
  nested `AND` narrows in sequence. Any other boolean expression is evaluated
  whole as before. Measured on a busy shared 128-CPU host (SF 10, 16 threads
  under a CPU quota, `045a15f` against this change, three alternating
  rounds): the Q19 filter's CPU fell from 491 ms to 97 ms, Q19 through SQL
  from 126–152 ms to 101–127 ms, and a `lineitem` filter of the same three
  conditions from 634–646 ms to 197–201 ms of filter CPU. All 22 queries
  returned the same answers through SQL and hand-written; no other query
  moved beyond the host's noise. Limitations and what this does not fix:
    - An `OR` that is the first condition still runs over every row. The
      three quantity ranges alone cost 4,263–4,315 ms of filter CPU before
      and 3,176–3,183 ms after, against 42 ms for one range, which the range
      path handles with SIMD. Most of that is the comparison itself: the
      literal `1` is a `DECIMAL(1,0)` and the column a `DECIMAL(15,2)`, so
      every row is rescaled to compare them. Rescaling the literal once when
      the expression is bound is the next change.
    - The order of conditions matters and the planner keeps the written
      order: the same three conditions with the `OR` first cost 4,816–4,855
      ms of filter CPU. Ordering conditions by cost is not done.
    - Measured on Linux x86-64 only, on a host too busy to resolve
      differences under about 5%.
- **Text read from Parquet must be valid UTF-8.** A STRING column with the
  bytes `ff fe` used to be read without an error, and the result was not valid
  Arrow text. A dictionary is now checked once, when its page is decoded. A
  string from any other page is checked when it leaves the reader, which covers
  results, keys, expressions, late reads and nested leaves. The error names the
  column and the file. Limitations:
    - A filter or `octet_length` that works on the page itself does not check
      the text, so damage that only such a query reads raises no error. DuckDB
      reports it. With the check there, ClickBench Q20–Q22 took 8 to 14%
      longer and a search in `Title` 21% (three rounds, 32 threads).
    - Text from Arrow and Vortex inputs is not checked.
    - Apple Silicon timings are unmeasured.

  A check costs less if it covers many strings. The four bytes of a PLAIN length
  below 128 are ASCII, so one check can run across them into the next string: a
  string that ends inside a character is an error next to ASCII anyway. Only a
  length with a high bit in one of its bytes ends the run. On blocks of 64 URLs
  in the cache of one Zen 3 core this reaches 34 GB/s, against 7 GB/s for one string
  at a time. In a scan the gain was smaller than that suggests. Mispredicted
  branches, which a benchmark on repeated blocks hides, are the likely reason.
  String dictionaries are checked this way, without the copy they needed before.

  Against `8d82b4bf` on a quiet dual 64-core EPYC 7763 host, one socket, `-O2`,
  best runs of three alternating rounds:

  | Query | Threads | Before | After |
  | --- | ---: | ---: | ---: |
  | `max("Title")` | 1 | 6,998–7,132 ms | 7,875–7,912 ms |
  | `max("Title")` | 32 | 260–266 ms | 289–291 ms |
  | `max("URL")` | 1 | 7,853–8,308 ms | 8,301–8,354 ms |
  | `max("URL")` | 32 | 303–310 ms | 324–331 ms |
  | `max("SearchPhrase")` | 32 | 115–116 ms | 118–121 ms |
  | `max(l_comment)` | 32 | 120–122 ms | 126–132 ms |
  | `count(*)` where `"URL" LIKE '%google%'` | 32 | 232 ms | 233–238 ms |
  | ClickBench, 43 queries | 32 | 10.29–10.44 s | 10.29–10.41 s |
  | ClickBench, CPU time | 32 | 224.0–224.8 s | 225.5–226.2 s |
  | TPC-H SF 10, 22 queries | 32 | 1.73–1.74 s | 1.73–1.75 s |

  `Title` costs most. Almost every 64 bytes of it contain Cyrillic text, so the
  check can hardly ever take its shorter path for ASCII.
- **Parquet scans search strings before copying them.** A literal substring
  filter on PLAIN pages keeps the byte offset of each surviving value until
  the scan needs its contents. For a single literal without nulls the scan
  searches up to 64 values at once and rejects matches in length fields or
  across rows. Dictionary entries use the same literal search as expressions.
  Patterns with `_` still use the general `LIKE` matcher.

  On the 100-partition ClickBench input, Q20–Q23 together took 1.87 s
  against 2.27 s at `606ad17d` (17.9% faster). CPU time fell from 33.1 s
  to 26.7 s. All four queries improved, by 12% to 25%. These are sums
  of per-query medians from four alternating pairs of two runs per side
  on 16 pinned cores (Linux x86-64, Threadripper PRO 5995WX, `-O2`).
  All 43 queries matched DuckDB on 99,997,497 rows. The full suite took
  34.56 s against 35.02 s in two quiet pairs, one in each order. Q32
  took 0.35 s longer. Two other pairs exceeded the 0.5-CPU background
  limit and were excluded.

  All 22 TPC-H SF10 queries passed in four quiet pairs, taking 2.474 s
  against 2.480 s. Q13 took 172 ms against 155 ms despite lower CPU use.
  A separate quiet pair with five timed runs after warmup went the other
  way (154 ms against 198 ms). Q13 latency remains uncertain. Apple
  Silicon and larger scale factors are unmeasured.
- **Any filter on one text column runs once per dictionary entry:** the scan
  tested equality, `IN` and `LIKE` on the entries of a Parquet dictionary. Any
  other condition, such as `substr(s, 7, 3) = '000'`, first copied the text of
  every row. A condition that reads one text column alone now runs on the
  entries, when a selected row first uses them. So a value that no row needs
  cannot raise an error, and a condition after a selective one stays cheap. Null
  is not in a dictionary, so it is tested apart.

  Best runs of one or two rounds against `8550e509` on a quiet dual 64-core EPYC
  7763 host, `-O2`, SF 10 and ClickBench:

  | Filter | 1 thread, ms | 32 threads, ms |
  | --- | --- | --- |
  | `lower(l_shipmode) = 'air'` | 2,577 to 174 | 88.5–90.9 to 13.1–13.4 |
  | `substr(o_orderpriority, 1, 1) = '1'` | 740 to 233 | 27.6 to 9.8–10.1 |
  | `o_clerk IS NULL OR o_clerk LIKE '%0009%'` | 851 to 256–257 | 31.5–31.7 to 12.3–12.7 |
  | `substr(o_clerk, 7, 3) = '000'` | 674 to 231 | 25.6–26.0 to 14.3–15.3 |
  | `upper(o_clerk) LIKE '%00095%'`, selected | 1,314 to 510 | 52.5–54.4 to 27.2–28.3 |
  | `lower("SearchPhrase") LIKE '%google%'`, grouped | 4,518 to 2,374–2,377 | 184–185 to 120–122 |
  | `length("SearchPhrase") > 20` | 2,627 to 1,773–1,779 | 111 to 84.9–85.8 |
  | `substr("URL", 1, 12) = 'http://yandex'` | 9,399 to 8,629–8,644 | 354–358 to 342–346 |
  | `length("Referer") > 100` | 7,344 to 7,359–7,367 | 274–277 to 273–274 |
  | `substr(c_phone, 1, 2) IN (...)` | 93.0 to 93.7–93.9 | 6.3–6.5 to 6.3–7.0 |
  | `length(o_comment) > 60` | 1,188 to 1,186–1,188 | 50.2–51.8 to 48.1–49.1 |

  The last three have no useful dictionary and do not change. The benchmarks'
  own queries hardly use such filters. The best runs of all ClickBench queries
  add up to 10.08 and 10.02 s before and after on 32 threads (two rounds) and to
  263.5 and 262.4 s on one (one round), and those of TPC-H SF 10 to 1.73 and
  1.73 s, and 40.7 and 40.8 s. All answers verified.

  Testing entries costs more than testing rows if few of them repeat. The scan
  reads a chunk as text if its dictionary has more than three entries for four
  rows, and pauses for a growing number of row groups after one in which most
  entries served one row. A column of unique values that overflowed its
  dictionary in every row group took up to 4% more cycles.

  Limitations: a condition over two columns still reads both as text. Pages
  without a dictionary are tested by row. Apple Silicon timings are unmeasured.
- **A dictionary without a match skips its data pages.** ClickBench Q19 looks up
  one `UserID`. The minimum and maximum of a row group say little about such a
  column, so the scan decoded every page of it. The dictionary already shows that
  the value is absent. Its entries are now tested once when it is loaded, and if
  none passes, the scan reads only the headers of the pages that use it. Other
  filter columns skip the same rows, and the column that last ruled out a page is
  read first.

  Best runs of three alternating rounds, lowest to highest, `61a84211` against
  this change on a quiet dual 64-core EPYC 7763 host, `-O2`:

  | Query on ClickBench data | 1 thread, ms | 32 threads, ms |
  | --- | --- | --- |
  | `UserID = ...` (Q19) | 252–253 to 63–64 | 27.8–28.0 to 22.9–25.1 |
  | `RegionID = 229 AND UserID = ...` | 491–493 to 73–75 | 34.5–35.3 to 22.9–24.1 |
  | `UserID IN` three values | 351–357 to 92–93 | 29.4–29.7 to 21.5–21.8 |
  | `UserID = ...`, latest 10 with `URL` | 246–248 to 78–80 | 32.7–33.6 to 29.8–32.1 |
  | `SearchPhrase = 'zzz nothing'` | 1,017–1,019 to 824–829 | 53.4–54.3 to 47.1–48.2 |
  | `RegionID = 229`, a common value | 307–318 to 308–310 | 27.0–28.0 to 27.3–28.0 |

  The best runs of all ClickBench queries at 32 threads add up to 9.96 and 9.98 s
  before and after, and those of TPC-H SF 10 to 1.73 and 1.73 s. All answers
  verified.

  Testing the entries first costs little if one matches, because the test stops
  there. A comparison on a column of unique integers whose match comes last took
  the same number of instructions. A computed filter took 19% more cycles, so it
  is tried only on dictionaries with at most one entry for 16 rows.

  Limitations: decimals stored as big-endian bytes, which PyArrow writes by
  default, are not tested. Neither is a sort key that a top-K reads first. Apple
  Silicon timings are unmeasured.
- **A top-K tells its Parquet scan which rows cannot win.** ClickBench Q23
  searches `URL` for a word and keeps the ten earliest rows. It decompressed
  and searched every URL, although the ten rows it keeps rule out almost every
  other row by time alone. The worst row a full heap holds now bounds the scan.
  The scan starts with the row groups that can hold the best keys, skips groups
  whose statistics cannot beat the bound, and reads the sort key before the
  other filter columns. See [late top-K](design/late-topk.md).

  Medians in milliseconds on a quiet dual 64-core EPYC 7763 host (`-O2`,
  99,997,497 rows, three alternating rounds against `1c91c98`). Ranges are the
  medians of each round.

  | Query | Threads | Before | After | DuckDB 2.0.1 |
  | --- | ---: | ---: | ---: | ---: |
  | Q23 | 1 | 6,647–6,659 | 540–545 | 3,435 |
  | | 8 | 896–905 | 111–115 | 535 |
  | | 64 | 249–266 | 99–116 | 210 |
  | Q24 | 1 | 1,846–1,849 | 147–152 | 635 |
  | | 8 | 291–301 | 48–52 | 138 |
  | | 64 | 83–92 | 40–45 | 60 |
  | Q26 | 1 | 1,825–1,830 | 159–161 | 718 |
  | | 8 | 285–292 | 50–54 | 133 |
  | | 64 | 90–96 | 39–46 | 62 |

  Process CPU at 64 threads fell from about 8,600 to 1,100 ms on Q23. ClickHouse
  26.11 repeats these queries faster at 8 threads (86, 24 and 24 ms), because
  its query condition cache keeps filter results between runs. With that cache
  off it took 253, 62 and 63 ms.

  All 43 ClickBench and 22 TPC-H SF 10 answers verified in three rounds at 32
  threads. In the first two, six grouping queries took 7 to 13% longer than the
  older baseline binary with nearly equal CPU time. Against current `main`, and
  against this change with the bound disabled, their three-round ranges overlap.
  On one thread, 14 other top-K shapes used between 1.4% more and 99%
  fewer instructions. A row group sorted against the requested order costs up to
  2% more.

  Limitations: floating-point keys publish no bound, and text keys only one for
  whole row groups (next entry). With 64 contexts the first 64 row groups start
  before a bound exists. The Vortex scan does not use one. Apple Silicon is
  unmeasured.
- **A top-K over text skips row groups too.** `ORDER BY "URL" DESC LIMIT 10` read
  every row group, although the statistics show that few can hold a winner. The
  bound that number keys had now also exists for text and binary keys. It holds
  the first 64 bytes of the worst string that is kept. The scan starts with the
  row groups that can hold the best strings and skips those that cannot win. It
  does not compare single strings.

  Best runs in milliseconds, three alternating rounds against `8d82b4bf` on one
  socket of a quiet dual 64-core EPYC 7763 host (`-O2`, ClickBench and TPC-H
  SF 10):

  | Query | Threads | Before | After |
  | --- | ---: | ---: | ---: |
  | `"URL"` by `"URL" DESC`, 10 rows | 1 | 6,715–6,751 | 132–144 |
  | | 32 | 356–362 | 107–146 |
  | `"SearchPhrase"` by itself `DESC`, 10 rows | 1 | 1,692–1,700 | 52–53 |
  | | 32 | 89–90 | 31–33 |
  | `"SearchPhrase", "UserID"` by `"SearchPhrase"`, 10 rows | 1 | 1,728–1,734 | 16 |
  | | 32 | 87–89 | 19–22 |
  | `"Title", "URL"` by `"Title" DESC, "URL"`, 10 rows | 32 | 580–604 | 140–147 |
  | `l_comment` by itself, 10 rows | 1 | 2,741–2,756 | 37–42 |
  | | 32 | 99–102 | 26–29 |
  | `"URL"` where not empty by `"URL"`, 10 rows | 32 | 354–368 | 274–287 |
  | ClickBench Q25 | 1 | 1,214–1,218 | 1,215–1,235 |
  | | 32 | 71–74 | 72–74 |

  All 43 ClickBench queries together take 10.32–10.37 s before and 10.18–10.28 s
  after, the 22 TPC-H queries 1.74–1.78 s and 1.73–1.79 s, and all answers verify.

  Limitations:
    - Q25 orders the phrases that are not empty. Every row group also has an empty
      one, so its minimum says nothing and no group can be skipped. Comparing the
      strings inside the pages with the bound could save at most about 30% of
      Q25, because the scan has to decompress every dictionary first.
    - Strings that share their first 64 bytes cannot be told apart.
    - A file needs `min_value` and `max_value` with a declared order. Bounds in the
      deprecated fields may be in the order of signed bytes and are ignored.
    - Page indexes are not used. Apple Silicon is unmeasured.
- **Repeated and narrow dictionary values decode faster.** Most ClickBench
  columns are 16-bit integers with long repeated runs. Counting or summing one
  spent a quarter to a third of its time storing decoded values. GCC compiles
  `std::fill_n` to one store per value at `-O2`, so the reader now stores runs in
  32-byte blocks. It also checks a narrow column's dictionary once, where it used
  to check every row. If an entry does not fit the column's type, the row check
  stays, because an unused entry of that kind is legal.

  Medians in milliseconds on one thread of a quiet dual 64-core EPYC 7763 host
  (`191ebb1` against this change, `-O2`, three alternating rounds, ranges of
  round medians):

  | Query | Before | After |
  | --- | ---: | ---: |
  | Q01 | 87–90 | 70–72 |
  | Q02 | 345–346 | 302–305 |
  | Q06 | 53–54 | 45–46 |
  | Q29 | 302–307 | 279–282 |

  Q19 reads 64-bit values and stayed at 252–254 ms. At 32 threads other work
  hides the gain. All 43 ClickBench and 22 TPC-H SF 10 answers verified in each
  round.

  The first version of the lookup loop ran 10% fewer instructions on Q02 and took
  22% longer. It wrote through a captured pointer with `memcpy`, and the compiler
  reloaded that pointer for every value. Instruction counts alone missed this.
  The change adds no SIMD code. Apple Silicon timings are unmeasured.
- **Dictionary strings of one width are expanded by ID:** the Parquet
  reader copied each dictionary-encoded string through its general path:
  two dictionary offsets read per row, a start position kept per row in
  scratch, and a second pass to copy. When every entry of the dictionary has
  the same width the ID gives the source position and the row the
  destination, so one pass with no offset lookup is enough. One-byte entries
  already had such a path; this covers every other width, for rows without
  nulls and 32-bit offsets. The idea comes from a study of string views on a
  research branch, which measured it as a patch at 18% on `SELECT o_clerk
  FROM orders` over 14 paired runs. Measured here on a busy shared 128-CPU host (SF 10, 4 threads
  under a CPU quota, `045a15f` against this change, five alternating rounds,
  best of nine runs each): `SELECT o_clerk FROM orders` (15M rows of 15
  bytes) fell from 72–91 ms to 57–66 ms, and `SELECT p_brand, p_mfgr FROM
  part` from 13.3–15.0 ms to 11.4–12.5 ms. Controls on other paths did not
  move beyond the host's noise: `o_orderpriority` (mixed widths) 91–96 ms
  and 85–93 ms, `o_orderstatus` (one byte) 35–40 ms and 35–40 ms,
  `l_shipmode` 358–391 ms and 357–400 ms, `count(*)` by `o_clerk` 234–270 ms
  and 240–242 ms, and all 22 TPC-H queries through SQL 2,646–2,808 ms and
  2,675–2,742 ms at 16 threads over three rounds. A filtered read that keeps
  one row in ten of `o_clerk` took 55–60 ms before and 56–62 ms after.
  Limitations: measured
  on Linux x86-64 only, on a host too busy to resolve differences under
  about 5%; no TPC-H query materializes enough such strings to move. A copy
  of two fixed-size moves for entries of up to 16 bytes, tried in place of
  `memcpy`, was slower than both in three rounds on another host that was
  not quiet at the time, and is not used.
- **`OCTET_LENGTH` reads Parquet lengths without copying the text.**
  ClickBench Q27 averages `OCTET_LENGTH(URL)` by site. The scan copied every
  URL out of its page, and the expression then read back where each copy began
  and ended. A PLAIN or delta-length page already stores each length and a
  dictionary needs one length per entry, so the scan now returns an integer
  column. The Vortex scan already did this, and both share the planner rewrite.
  It applies when nothing else in the query reads the string. Filters on the
  column still see the text.

  Q27 took 6,861–6,883 ms on one thread against 7,871–8,042 ms, and 297–304 ms
  on 32 threads against 349–361 ms (`191ebb1`, three alternating rounds on a
  quiet dual 64-core EPYC 7763 host, `-O2`, ranges of round medians). An average
  over `Title` with no filter or group used 25% fewer instructions. All 43
  ClickBench and 22 TPC-H SF 10 answers verified in each round.

  Q28 does not gain, because its `REGEXP_REPLACE` and `MIN` read the same
  string. DELTA_BYTE_ARRAY pages still rebuild their text. Apple Silicon timings
  are unmeasured.
- **A decimal literal is rescaled once, when a comparison is bound:**
  `l_quantity <= 11` compares a `DECIMAL(15,2)` column with a `DECIMAL(2,0)`
  literal. The range path for a filter's leading conditions rescales such a
  literal itself, but everywhere else the comparison rescaled both sides for
  every row. A literal of a smaller scale than the other operand is now
  rescaled when the comparison is bound, if it still fits 38 digits; the
  comparison then reads both sides at one scale. Measured on a busy shared
  128-CPU host (SF 10, 16 threads under a CPU quota, `045a15f` against this
  change, three alternating rounds, filter CPU over 60M `lineitem` rows):
  `l_quantity <= 11 OR l_quantity >= 20` fell from 1,419–1,428 ms to
  644–651 ms, and an `OR` of three quantity ranges from 4,230–4,288 ms to
  2,012–2,042 ms. Conditions the range path already handled did not move:
  one range 43–44 ms and 43 ms. All 22 TPC-H queries returned the same
  answers through SQL and hand-written, with no query moving beyond the
  host's noise; Q19 does not gain from this alone, because its `OR` runs on
  few rows and the cost there is the evaluator's, not the comparison's.
  Limitations: measured on Linux x86-64
  only. A literal of a larger scale than the column, a literal too long to
  rescale, `BETWEEN` and `IN` are unchanged. An `OR` over 60M rows still
  costs 15 times one range.
- **String aggregates keep their values in the context's arena:**
  `MIN`, `MAX` and `ANY_VALUE` of a string keep one string per group. Each
  was allocated through the query's budgeted resource, which takes a mutex
  that every context shares, so with many groups every thread queued on one
  lock for one small allocation per group. A context's group keys already
  come from its own arena, which takes large blocks from the budget and
  hands out small ones without a lock; the aggregate values now come from
  the same arena. Measured on a busy shared 128-CPU host (SF 10, 16 threads
  under a CPU quota, `045a15f` against `0d615aa` with this change, three alternating
  rounds) on `customer JOIN orders` grouped by `c_custkey` (15M rows, 1M
  groups): `any_value(c_name)` fell from 6,148–7,552 ms to 472–503 ms, its
  `GROUP BY` from 98–132 s to 3.9–4.2 s of CPU, and its voluntary context
  switches from 1.9–4.7 million to about 2,100; `min(c_name)` from
  6,786–8,916 ms to 578–590 ms; `max(o_comment)`, whose winner is replaced
  often, from 9,512–11,706 ms to 611–652 ms; four `any_value` strings from
  17.7–26.4 s to 1.5–1.8 s. The same query with only `sum(o_totalprice)`
  took 294–310 ms before and 298–328 ms after, and `any_value` of a decimal
  or an integer did not change. All 22 TPC-H queries gave the same answers;
  none aggregates a string, and none moved beyond the host's noise.
  Limitations: an arena frees nothing until its context is released, so a
  value replaced by a longer one leaves its old bytes behind. Peak working
  memory rose 4 to 12% (1.94 GiB to 2.16–2.20 GiB for `max(o_comment)`).
  Values of 4 KiB or more still go to the budget one by one. Measured on
  Linux x86-64 only.
- **`ANY_VALUE` stores a repeated string once:** `ANY_VALUE` of a string
  kept a separate copy for every group in every context, and another for
  every group after the merge. It never changes the string it has kept, so
  groups that keep the same text can share one. Each grouped state now looks
  a new text up in a table for its column before storing it. A column with
  more than 16,384 kinds has little to share: its table is dropped and the
  rest of its texts are stored as before, without a lookup. `MIN` and `MAX`
  replace their string in place and keep one per group. Measured on a busy
  shared 128-CPU host (SF 10, 16 threads under a CPU quota, the arena change
  above against this change on top of it, three alternating rounds, best of
  three runs each). Over `orders JOIN lineitem` grouped by `o_orderkey` (60M
  rows, 15M groups): `any_value(o_orderpriority)` (5 kinds) fell from
  1,146–1,158 ms to 885–939 ms and its peak working memory from 4.29–4.38
  GiB to 2.98–2.99 GiB; `any_value(o_clerk)` (10,000 kinds) from 1,121–1,162
  ms to 923–1,019 ms and from 4.34–4.40 GiB to 2.94–3.01 GiB; those two with
  `any_value(o_comment)` from 2,414–2,557 ms to 1,861–1,966 ms and from
  11.08–11.54 GiB to 6.66–7.07 GiB. Over `customer JOIN orders` grouped by
  `c_custkey` (15M rows, 1M groups): `any_value(c_mktsegment)` fell from
  590–629 ms to 478–517 ms and from 2.16–2.17 GiB to 1.48–1.53 GiB.
  Controls: the same queries with no string aggregate took 582–593 ms and
  572–643 ms, and 276–307 ms and 284–323 ms; `min(o_clerk)` 995–1,002 ms and
  978–1,032 ms. Columns with nothing to share did not move beyond that
  noise: `any_value(o_comment)` 1,231–1,363 ms and 1,291–1,423 ms with the
  same peak, `any_value(c_name)` 619–622 ms and 615–674 ms, four such
  customer strings 1,692–1,834 ms and 1,715–1,863 ms. Limitations: a column
  of between 16,384 kinds and one kind per group is stored as before; the
  tables are per context, so each context and each merge partition stores
  its own copy of a kind; an aggregate without `GROUP BY` is unchanged.
  Measured on Linux x86-64 only, on a host whose controls moved by up to 5%.
- **A declared primary key shortens `GROUP BY`:** the SQL planner could not
  know that a customer's key identifies the customer, so a query that groups
  by the key and lists the customer's name, address, phone and comment had
  each of those strings hashed and looked up for every row. A table can now
  declare its primary key (`register(..., primary_key=)` in Python,
  `Session::DeclarePrimaryKey` in C++, `ALTER TABLE ... ADD PRIMARY KEY (...)
  NOT ENFORCED` in SQL and ADBC). Nothing checks it, and any write to the
  table drops it. The planner follows a declared key to its table's columns
  and an inner join's equality between two columns of one type to the other
  column. A `GROUP BY` key reached that way from the keys still kept is taken
  out of the key and carried as `ANY_VALUE`. Two rules narrow this: nothing
  is carried when a key that is still unique is among the keys, since each
  group is then one row, and a decimal stays a key. A floating-point or
  nested column, and one whose field has metadata, also stays a key: grouping
  folds -0.0 into 0.0 and keeps a field's metadata, and `ANY_VALUE` does
  neither, so the answer would differ. Measured on a busy shared
  128-CPU host (SF 10, 16 threads under a CPU quota, one build with and
  without the TPC-H keys declared, alternating). All 22 queries gave the same
  answers and schemas both ways. Q10 fell from 216–231 ms to 194–208 ms over
  four rounds (hand-written 133–137 ms), and its `GROUP BY` from 1,223–1,541
  ms to 954–1,021 ms of CPU: it now compares `c_custkey` and `c_acctbal` and
  carries five strings. Q3 and Q18 change plan and not time (99–103 ms and
  99–119 ms; 96–97 ms and 95–103 ms). No other query's plan changes, and the
  22 together took 2,568–2,637 ms and 2,551–2,763 ms. Other shapes, five
  alternating rounds, best of three runs each:
    - `customer JOIN orders` (15M rows, 1M groups), key and name:
      1,346–1,438 ms to 638–696 ms. The same reached through `o_custkey`:
      1,307–1,313 ms to 619–681 ms. Key, name, phone, address and comment:
      4,270–4,688 ms to 1,794–2,021 ms, and peak working memory from 9.12
      GiB to 6.46–7.03 GiB. Key and `c_mktsegment`: 559–609 ms to 494–515
      ms. Key and `c_nationkey`: 411–444 ms to 390–438 ms.
    - `orders JOIN lineitem` (60M rows, 15M groups), key and `o_comment`:
      2,234–2,369 ms to 1,350–1,404 ms.
    - `customer JOIN nation` grouped by the nation's key and name (25
      groups): 9–12 ms to 6–8 ms.
    - Plans the rules leave alone did not move: `orders` grouped by its own
      key with one to three more columns (one row per group) took 741–789 ms
      and 738–771 ms, 840–898 ms and 832–887 ms, 936–1,007 ms and 956–1,024
      ms, 417–445 ms and 410–450 ms; key and `c_acctbal` 456–474 ms and
      448–471 ms.
  Adverse result and limitations:
    - **One shape is slower when carried.** `orders JOIN lineitem` grouped by
      `o_orderkey, o_orderdate, o_orderpriority, o_clerk` went from
      1,006–1,028 ms to 1,439–1,487 ms, its `GROUP BY` from 6.2–6.9 s to
      11.2–11.5 s of CPU and its peak from 2.49–2.61 GiB to 4.06–4.14 GiB.
      The four-key plan runs on a path for input sorted by an integer first
      key that appends groups without a hash table, and its two strings have
      few distinct values, so interning them is cheap. Carried, each column
      costs an accumulator per group in every context and again after the
      merge. The planner cannot tell this case from the `o_comment` one: it
      has no distinct-value estimate for strings.
    - The cost of a carried column is per group and per context. A design
      that stores carried values as key columns, written once when a group
      is created, would remove the accumulators; it is not built.
    - Before the change that shares `ANY_VALUE` strings, the same rewrite was
      10% slower on key and `c_mktsegment`, and that shape used half as much
      memory again.
    - Carrying decimals too left Q10 within noise (196–212 ms against
      201–220 ms) and raised peak memory on key and `c_acctbal` from 1.41 GiB
      to 2.0–2.2 GiB.
    - Keys do not pass through outer, semi or anti joins, derived tables,
      views or CTEs: those relations start with none. The other gaps that
      need key knowledge (Q10's late fetch of customer columns, Q17, Q18,
      Q21) are not addressed.
    - Two fixed-width keys cost more per row than four keys that include
      strings on this sorted input (144 ns against 117 ns of `GROUP BY` CPU
      per row), and an integer with a string more still (178–224 ns). This is the engine's
      own path selection, not the planner's, and is not investigated here.
    - Measured on Linux x86-64 only, on a host whose unchanged plans moved by
      up to 6% between modes.
- **`GROUP BY` runs below a join that only looks a table up:** with a declared
  key the planner knew that Q10's customer columns cannot split a group, but
  it still joined the customer and nation to every row and carried six
  columns through the grouping. When each grouped row meets at most one row
  of a table, by a key of that table, and the aggregates read nothing from
  it, the planner now groups first, by the columns the lookup is by, and
  joins the table to the groups. The `GROUP BY` keys must fix those columns,
  so each group finds one row or none. It repeats this from the top join
  down, so Q10 groups `lineitem` and `orders` by `o_custkey` and then joins
  `customer` and `nation`, which is the shape of the hand-written plan. Two
  cost rules narrow it: a looked-up table that a filter has cut down stays
  below the grouping, where it leaves fewer rows to group (done by hand, that
  rewrite took 204–208 ms against 100–104 ms as written), and nothing moves
  when each group is one row. A floating-point or nested key from the
  looked-up table also keeps the join below, because the column would come
  out as stored where grouping folds -0.0 into 0.0. Measured on a shared
  128-CPU host (SF 10, 16 threads under a CPU quota, load averages of 4 to
  16, `9478526` against this change with the TPC-H keys declared in both,
  three alternating rounds of best-of-3):

  | Query | Before | After | Peak before | Peak after |
  | --- | --- | --- | --- | --- |
  | TPC-H Q10 (hand-written 132–145 ms) | 201–209 ms | 132–136 ms | 0.43–0.45 GiB | 0.23 GiB |
  | `lineitem` and `orders` by order key, date, priority, clerk (60M rows, 15M groups) | 1,400–1,446 ms | 710–735 ms | 4.21–4.45 GiB | 3.27–3.41 GiB |
  | `orders` and `customer` by key, name, address, phone, comment (15M rows, 1M groups) | 1,778–1,794 ms | 281–303 ms | 6.56–6.81 GiB | 1.26 GiB |
  | `orders` and `customer` by key, name | 663–691 ms | 250–265 ms | 2.39–2.44 GiB | 1.26 GiB |
  | `lineitem` and `part` by key, name, type (60M rows, 2M groups) | 3,009–3,098 ms | 913–931 ms | 6.25–6.41 GiB | 2.88–2.89 GiB |
  | `orders` and `customer` by customer, order date, name (about one row a group) | 1,474–1,548 ms | 766–851 ms | 5.05–5.20 GiB | 2.93–3.14 GiB |
  | one day of `orders` and `customer` by key, name, address | 34–37 ms | 31–37 ms | 0.09 GiB | 0.08–0.09 GiB |
  | `customer` filtered to one segment (not moved) | 101–107 ms | 100–102 ms | 0.36 GiB | 0.36–0.39 GiB |

  The second row is the shape that the declared-key change made 43% slower;
  it is now faster than that change measured it with no key declared
  (1,006–1,028 ms). All 22
  TPC-H queries return the same answers and took 2,571–2,615 ms before and
  2,491–2,577 ms after through SQL (2,260 ms hand-written in one round); only
  Q10 moved beyond the host's noise. Limitations:
    - The planner tells a filtered table by the row estimate of that input
      alone. It cannot use the estimate of the join's output, which takes a
      column's range for its count of distinct values and puts `lineitem`
      joined to `orders` at 15M rows. A table with no filter whose key few
      rows refer to is therefore still looked up after the grouping; that
      groups rows the join would have dropped.
    - Rows with no match in the looked-up table are aggregated before the
      join drops their group, so an error in one of them now fails the
      query: `sum(10 % amount)` with a zero amount, a cast that fails, a
      decimal product past 38 digits, or a decimal sum that overflows. The
      planner does not test for this. A `WHERE` clause on one table of a
      join is already evaluated below the join and fails the same way
      without a declared key, and a rule that held back every aggregate
      that can fail on paper would hold back every decimal sum, Q10's among
      them. Declared foreign keys would let the planner prove that every
      row has a match.
    - Only the joins at the top of the join tree move, one table at a time.
      `lineitem`, `supplier` and `nation` grouped by the nation's key and
      name is unchanged (327–335 ms both ways): the planner joins `supplier`
      to `nation` first, and that pair is looked up by a supplier key the
      `GROUP BY` does not fix.
    - A join with a condition beyond its key equalities, an outer join, an
      aggregate that reads the looked-up table and a `GROUP BY` key that is
      an expression all keep the join below the grouping.
    - Q10 still fetches every customer column for every group before its
      `LIMIT 20`; the hand-written plan fetches them for the 20 it keeps.
      Q17 (160 ms against 98 ms), Q21 (271 ms against 191 ms) and Q18 (96 ms
      against 75 ms) are the largest remaining gaps and are not addressed.
    - Measured on Linux x86-64 only.
- **Q18 reuses its subquery's sums whatever the join order (#119):** since
  #284 the planner joins `orders` straight to the groups of the `IN` subquery
  and drops the second scan and grouping of `lineitem`. It only did so when
  the filtered `orders` was itself an input of the join to `lineitem`. At
  SF 10 it is. At SF 1 and SF 100 the row estimates put the join of `orders`
  to `customer` first, the planner did not look below that join, and Q18 ran
  its old plan. It now looks through such lookups to the filtered table, and
  joins the other tables after the groups. Among the 22 SQL plans at SF 1, 10
  and 100 only Q18's at SF 1 and SF 100 change. Measured on an Apple M1 Pro
  (macOS 15, Apple clang 17, `-O2 -g0 -DNDEBUG`, 8 CPU and 4 I/O threads,
  8 GiB query budget), `1c91c98` against this change in two series of seven
  alternating pairs, each a fresh process with one warmup and the median of
  two runs (five at SF 10). Medians of those:

  | Q18 | Series | Wall before | Wall after | Hand-written | CPU before | CPU after |
  | --- | ---: | ---: | ---: | ---: | ---: | ---: |
  | SF 100 | 1 | 2,274 ms | 1,572 ms | 1,435 ms | 16.4 s | 11.0 s |
  | SF 100 | 2 | 2,344 ms | 1,650 ms | 1,488 ms | 16.9 s | 11.2 s |
  | SF 10 (same plan) | 1 | 167 ms | 176 ms | | 1.12 s | 1.14 s |
  | SF 10 (same plan) | 2 | 178 ms | 169 ms | | 1.15 s | 1.12 s |

  All 14 SF 100 pairs were faster, by 28% to 34%. Peak working memory was
  24 MiB in all of them. All 22 queries match the golden answers at SF 1 and
  SF 10 through both frontends, and Q18 at SF 100. On one socket of a dual
  64-core EPYC 7763 host, execution without planning falls from 451 to 286 ms at
  64 threads (five rounds) and from 2,132 to 1,555 ms at 8 (three rounds). By
  hand it takes 271 and 1,554 ms. Planning takes 10 to 20 ms longer. Limitations:
    - The SF 10 control runs one plan on both sides and still moved by +6.9%
      and −4.0% (median pair). The desktop was in use, so treat differences of
      that size as noise.
    - The 10% to 11% left to the hand-written plan at SF 100 is not diagnosed.
    - It needs the declared keys. The other tables must keep nearly all their
      rows: for this join order, a filter on `customer` turns the reuse off
      when the planner estimates that it drops more than 10% of the rows.
- **A correlated aggregate over the outer query's own rows reads the table
  once:** Q17 keeps the lines of a few parts whose quantity is below a
  fraction of that part's average. The planner cut the subquery down to the
  part keys the outer join produced, so the second scan of `lineitem` could
  not start until the first had finished: the two ran one after the other.
  But for a part the outer query keeps, the lines the subquery averages are
  the outer query's own lines of that part. The planner now groups the outer
  rows for the subquery and does not read the table again. It does so when
  the subquery reads one whole table with nothing but equality correlations,
  the outer relation is one whole read of that table joined by plain column
  equalities to an input with a key no two rows share on those columns (the
  record the grouping rule above keeps), each correlation compares the
  subquery's column with the outer query's copy of it, and the correlation
  columns are exactly the join's columns. Each row of the table is then in
  the outer relation once or not at all, rows that agree on the correlation
  columns are all in it or all out, and none of those columns is null in an
  outer row. A correlation on one more column is left alone: that column
  can be null in an outer row, which matches nothing, and grouping the outer
  rows would aggregate a row the subquery never reads. It applies only where the planner already cut the subquery down
  to the outer keys, that is, when the outer relation is estimated smaller
  than the subquery's groups. Measured on a shared 128-CPU host (SF 10, 16
  threads under a CPU quota, load averages of 13 to 21, the change above
  against this one with the TPC-H keys declared in both, three alternating
  rounds of best-of-3):

  | Query | Before | After | Hand-written |
  | --- | --- | --- | --- |
  | TPC-H Q17 | 158–184 ms | 108–117 ms | 98 ms |
  | orders above their customer's average, one nation and segment | 62–63 ms | 41–46 ms | |
  | lines above their order's average quantity, one order date | 155–157 ms | 119–125 ms | |
  | the dearest line of each part of one size and container | 215–225 ms | 136–154 ms | |

  The answers are the same, and each query reads two tables where it read
  three. All 22 TPC-H queries took 2,478–2,580 ms before and 2,420–2,463 ms
  after through SQL (2,257 ms hand-written in one round); only Q17's plan
  changed. Limitations:
    - It needs the declared key: without one a line could meet two parts,
      and the outer rows would hold it twice.
    - The table must be the direct input of the join. A table reached
      through a second join, a view, a subquery in `FROM` or a CTE is read
      again as before.
    - A filter on the table in either query turns it off, even the same
      filter in both.
    - Of two such subqueries in one query, only the first is answered this
      way: the second sees the first one's result joined on.
    - The 10 ms left to the hand-written Q17 is not diagnosed.
    - A one-scan form of Q17 with a window function was tried by hand and is
      no faster than the plan as written (159–160 ms), because a full sort
      costs about 600 ns a row (#174).
    - Measured on Linux x86-64 only.
- **A full sort no longer compares rows pairwise (#174):** the sort kept an
  index of `(batch, row)` pairs and ordered it with a comparison sort on one
  thread. Every comparison found both rows' batches and columns, tested
  validity, switched on the type and widened the value to 128 bits, at about
  600 ns a row. The sort now copies an order-preserving 8-byte word of each
  row's first key next to its index and orders the words with a stable radix
  sort over the bytes that differ. Rows with equal words form a run, and a
  run is ordered the same way on the next word of a long value or on the
  next key, so only rows that tie are looked at again. A word holds a null
  flag for a column with a validity buffer, then the value; a string takes
  one word for every seven bytes. Each pass is stable and the rows start in
  source order, so ties keep it. A run is ordered as soon as it is found, and
  only the rest of the range it came from waits, so the working memory is the
  index and one scratch copy however many rows tie. A step still visits a
  bounded number of rows or batches (65,536) before it yields: looking the
  batches over, and putting them in source order when they arrived out of
  it, count against the same bound. Writing the sorted rows out was the larger
  cost once the ordering was fast, at about 40 ns a value: it looked up the
  batch and column for every value. It now finds each batch's column once
  and copies values of one constant width. Measured on a shared 128-CPU host
  (one million rows of `orders` in memory, four columns carried, 16 threads
  under a CPU quota, load averages of 9 to 16, three alternating rounds of
  best-of-3, DuckDB 2.0.1 on 16 threads in one round):

  | `ORDER BY` | Before | After | DuckDB |
  | --- | --- | --- | --- |
  | `o_custkey` | 604–635 ms | 85–96 ms | 22 ms |
  | `o_orderdate, o_custkey` | 731–771 ms | 115–119 ms | 22 ms |
  | `o_totalprice DESC` | 692–732 ms | 92–104 ms | 23 ms |
  | `o_custkey, o_orderdate DESC` | 639–682 ms | 102–107 ms | 22 ms |
  | `o_orderpriority, o_totalprice` | 1,180–1,244 ms | 181–203 ms | 69 ms |
  | `o_clerk` | 931–1,008 ms | 205–224 ms | 66 ms |
  | `o_comment` | 1,249–1,358 ms | 301–306 ms | 69 ms |
  | `avg(...) OVER (PARTITION BY o_custkey)` | 707–739 ms | 214–226 ms | 52 ms |
  | `o_custkey LIMIT 100` | 8–10 ms | 8–9 ms | 2 ms |

  Peak working memory is the same (50–73 MiB). The same rows sorted within
  a 64 MiB query budget spill 91 MiB either way and take about half as long
  (one round, best of three): by `o_clerk` 1,223 ms before and 662 ms after,
  by `o_comment` 1,503 ms and 750 ms, by `o_totalprice` 1,163 ms and 575 ms.
  The spilled sort's special case for a single string key is gone; the new
  ordering covers it. All 22 TPC-H queries are unchanged (2,430–2,452 ms
  before, 2,449–2,459 ms after); none sorts more than a few rows.
  Limitations:
    - The sort still runs on one thread. DuckDB is 3 to 5 times faster on
      these with 16.
    - Of the 85–96 ms for one integer key, about 30 ms orders the rows and
      about 18 ms builds the index as batches arrive, one entry at a time
      (both timed in one run). The rest, about 40 ms, is writing the rows
      out.
    - A string key costs a pass over its rows for every seven bytes they
      share, and each pass reads the strings again.
    - The window query spends 64–69 ms in its sort now; the rest is in the
      window operator and is not diagnosed.
    - A join that feeds a sort still delivers its batches in source order,
      and many small batches still cost more than one large one: sorting
      61K rows out of a selective join takes 136 ms where the rows alone
      take 89 ms (it was 165 ms).
    - Two or more keys with at most 254 values each keep the counting sort
      they already had. Sorts with a small `LIMIT` and merges of spilled
      runs are unchanged.
    - Measured on Linux x86-64 only.
- **A window finds its partitions and peer groups a column at a time
  (#184):** the note above ends with the window operator's time not
  diagnosed. Timers around its two halves put most of it in the half that
  reads the sorted input: 1.0–2.5 s of a 15M-row query, against 0.2–1.0 s to
  compute and write the results. For every row and every key, that half
  built a generic value for the row and for the row before, through a
  function call each, and compared the two. It now walks each key column of
  a batch once, in the column's own width, and marks the rows that differ
  from the row before; strings, floats and nulls have their own loops, and
  booleans and nested keys keep the generic comparison. Measured on a shared
  128-CPU host (SF 10, 16 threads under a CPU quota, `8e5638d` against this
  change, two alternating rounds of best-of-2, load averages of 33 to 72):

  | Query over `orders` (15M rows) | Before | After |
  | --- | ---: | ---: |
  | `row_number() OVER (PARTITION BY o_custkey ORDER BY o_orderdate)` | 4,729–5,193 ms | 3,535–3,722 ms |
  | `sum(o_totalprice) OVER (PARTITION BY o_custkey)` | 4,410–5,867 ms | 3,418–3,487 ms |
  | `sum(o_totalprice) OVER (PARTITION BY o_custkey ORDER BY o_orderdate)` | 7,506–8,391 ms | 5,542–5,546 ms |
  | `lag(o_orderdate) OVER (PARTITION BY o_custkey ORDER BY o_orderdate)` | 5,330–7,716 ms | 3,925–3,971 ms |
  | `dense_rank() OVER (PARTITION BY o_orderpriority ORDER BY o_clerk)` | 9,196–10,232 ms | 7,298–7,810 ms |
  | `min(o_clerk) OVER (PARTITION BY o_custkey)` | 4,796–4,832 ms | 3,839–3,937 ms |
  | `rank() OVER (ORDER BY c_acctbal DESC)` on `customer` (1.5M rows) | 309–498 ms | 195–222 ms |

  The window operator's own CPU, from one profiled run of each build (load
  averages of 24 and 37), fell from 1,640 to 395 ms for the first query,
  from 2,674 to 813 ms for the third, from 2,220 to 430 ms for the fifth and
  from 1,490 to 829 ms for the sixth. Limitations:
    - The sort in front of the window is now 57 to 83% of the CPU of these
      queries (2.6–6.6 s in the profiled runs) and runs on one thread.
    - The half that writes results still builds a generic value for every
      row: 0.4–0.8 s here, most for a running sum, `lag` and a string `min`.
    - One entry is kept for each peer group, so a window whose rows are all
      distinct holds 8 bytes a row for them, as before.
    - Measured on Linux x86-64 only.
- **One `COUNT(DISTINCT)` beside other reductions groups twice:** a
  `COUNT(DISTINCT x)` was answered by a hash `DISTINCT` only when it was the
  query's sole reduction. Beside a `count(*)` or a `sum`, the plan sorted the
  whole input by the keys and `x` on one thread and marked the first row of
  each run. With one distinct operand and reductions that can be reduced in
  two steps (`sum`, `count`, `min`, `max`), the plan now groups by the keys
  and `x`, reducing within each value of `x`, and then by the keys: the
  distinct count is a count of groups, a sum a sum of sums and a count a sum
  of counts. The same holds in the Python and C++ APIs, where the rewrite is
  made. Measured on a shared 128-CPU host (SF 10, 16 threads under a CPU
  quota, `a4cfff8` against this change, three alternating rounds of
  best-of-3, load averages of 4 to 6; DuckDB 2.0.1 on 16 threads, one round):

  | Query | Before | After | DuckDB | Peak before | Peak after |
  | --- | ---: | ---: | ---: | ---: | ---: |
  | `orders`: `count(*)`, distinct `o_custkey` | 1,242–1,303 ms | 17–18 ms | 50 ms | 574 MiB | 81 MiB |
  | `orders` by `o_orderpriority`: distinct `o_custkey`, `sum` | 4,490–4,690 ms | 705–721 ms | 112 ms | 866 MiB | 2.0–2.1 GiB |
  | `orders` by `o_custkey`: distinct `o_clerk`, `count(*)` | 4,852–5,159 ms | 792–813 ms | 231 ms | 846 MiB | 1.8 GiB |
  | `lineitem`: distinct `l_orderkey`, `count(*)`, `sum` | 5,529–5,769 ms | 252–258 ms | 128 ms | 2.5 GiB | 1.8–2.0 GiB |
  | `lineitem` by `l_returnflag`: distinct `l_partkey`, `sum` | 18.5–18.6 s | 2.7–2.8 s | 372 ms | 3.0 GiB | 6.1 GiB |
  | `customer` by `c_nationkey`: distinct `c_mktsegment`, `min`, `max` | 367–390 ms | 14–15 ms | 17 ms | 140 MiB | 68 MiB |

  A lone `COUNT(DISTINCT o_custkey)` keeps its plan (13 ms both ways).
  Limitations:
    - Memory. Where the keys and `x` together are nearly as many as the rows,
      the first grouping holds a group for almost every row and the query
      peaks at 2 to 2.4 times what the sort did. Where they are few it peaks
      lower. Both plans can spill with a spill directory; that was not
      measured.
    - CPU time rises in the same cases (5.6–5.8 s to 9.1–9.5 s for `orders`
      by priority) while the query finishes 6 times sooner: the grouping
      runs on every thread and pays the merge cost of #148.
    - A sum of decimals with more than 18 digits keeps the sorting plan. The
      first grouping ends the sum of each distinct value, and such a subtotal
      could pass 38 digits where the total, kept wide until the end, does
      not.
    - `avg`, `any_value`, the statistical reductions and a second distinct
      operand keep the sorting plan: `count(DISTINCT o_custkey),
      avg(o_totalprice)` over `orders` takes 2.5–2.8 s against 69 ms in
      DuckDB, and two distinct counts over `lineitem` 10.8 s against 289 ms.
    - A sum of floating-point values is added in another order and can
      differ in its last digits.
    - Measured on Linux x86-64 only.
- **A sort copies decimals stored in 4 or 8 bytes through its batch table
  (#184):** timers around the three parts of a 15M-row sort showed that
  writing the sorted rows took 0.35 s for an integer and a date column, and
  1.7 s when one column was `o_totalprice`. A Parquet scan keeps a decimal
  of up to 18 digits in 4 or 8 bytes. The sort's fast copy, which finds each
  batch's column once, took only columns stored at their type's width, so
  such a decimal fell to the copy that looks up the batch and the column
  again for every row. The fast copy now takes these columns too and widens
  each value to 16 bytes as it writes it; the sorted batches are the same.
  Measured on a shared 128-CPU host (SF 10 Parquet, 16 threads under a CPU
  quota, `8e5638d` against this change, three alternating rounds of
  best-of-2, load averages of 16 to 26):

  | Query | Rows sorted | Before | After |
  | --- | ---: | ---: | ---: |
  | `o_orderkey, o_custkey, o_orderdate, o_totalprice` of `orders` by `o_custkey` | 15,000,000 | 3,041–3,353 ms | 1,763–1,844 ms |
  | `o_orderkey, o_totalprice` of `orders` by `o_totalprice DESC` | 15,000,000 | 2,713–2,840 ms | 1,518–1,571 ms |
  | Five columns of `lineitem` shipped before 1993, by `l_extendedprice` | 7,595,510 | 3,675–4,081 ms | 1,215–1,280 ms |
  | `c_custkey, c_acctbal` of `customer` by `c_acctbal` | 1,500,000 | 151–169 ms | 120–127 ms |
  | `max` of `sum(o_totalprice) OVER (PARTITION BY o_custkey)` | 15,000,000 | 3,925–4,030 ms | 2,670–2,705 ms |
  | `o_orderkey, o_custkey, o_orderdate` of `orders` by `o_custkey` (no decimal) | 15,000,000 | 1,554–1,600 ms | 1,530–1,891 ms |

  Limitations:
    - The copy still reads one row at a time from wherever the order sends
      it, on one thread. For 15M rows and two columns that is about 0.35 s.
    - The values leave the sort 16 bytes wide. Keeping them narrow for the
      next operator would halve the bytes written and is not done.
    - String columns are copied as before: about 2.4 s for two of them over
      15M rows.
    - Measured on Linux x86-64 only.
- **Anchored regular expressions can keep captures in place.** ClickBench Q28
  uses `regexp_replace` to extract the host from a referrer. After an anchored
  literal prefix, extraction and replacement try the highest-priority path
  through the compiled pattern. A successful run avoids copying captures for
  every alternative at each character. If the path fails, the ordered matcher
  retries from the prefix, so ambiguous patterns can scan the same text twice.

  Against `e37d73d8` on Linux x86-64 (Threadripper PRO 5995WX, `-O2`), all 43
  ClickBench queries matched DuckDB on 100 partitions (99,997,497 rows).
  In two alternating pairs on 16 pinned cores, the sum of query medians
  fell 6.0%, from 50.03 s to 47.04 s. Q28 went from 5.15 s to 2.47 s.
  Q35 was 85 ms slower overall, losing time in one of the two pairs. In
  four more pairs on its own the difference was 2.5 ms (0.2% slower).
  Four pairs on eight cores cut Q28 from 9.93 s to 4.66 s and its CPU time
  from 76.7 s to 35.2 s.

  All 22 TPC-H SF 10 queries passed in four pairs at each core count. The
  sum of query medians went from 7.48 s to 7.40 s on four cores and from
  2.42 s to 2.41 s on 16. Neither crossed a smoke regression threshold.
  At 16 cores Q13 went from 136 to 173 ms. Repeating Q13 alone with five
  timed runs per side gave 171.8 and 172.5 ms across four quiet pairs.
  Two further pairs exceeded the background limit and were excluded.
  An earlier four-core run with competing work was 7% slower and flagged Q9.
  The effect did not recur below the 0.5-CPU background limit. Apple Silicon
  remains unmeasured.
- **Regular expressions skip to the first byte that can begin a match.** The
  matcher tried its whole start at every position of the text. For a pattern
  that begins with one literal it already jumped to the next such byte. It now
  also collects the bytes that can begin a match of any other pattern that
  cannot match the empty string, such as `[aeiou]+`, `\s+` or `(a|b)c`, and
  skips all others. Two smaller costs went as well: a new path through the
  pattern no longer clears room for ten captures, and replacement writes each
  row directly into the buffer that earlier rows left. It runs the pattern a
  second time only if that buffer is too small.

  Against `90d7bc25` on a quiet dual 64-core EPYC 7763 host, one socket, `-O2`,
  best runs of three alternating rounds on 32 threads (SF 10 and ClickBench):

  | Query | Before | After | CPU time |
  | --- | ---: | ---: | ---: |
  | `regexp_replace(c_comment, '[aeiou]+', '-', 'g')` | 1,830–1,921 ms | 418–436 ms | 24.1 to 6.0 s |
  | `regexp_replace(c_comment, '\s+', '', 'g')` | 569–1,236 ms | 184–204 ms | 13.0 to 2.5 s |
  | `regexp_replace(c_comment, '(\w+) (\w+)', '\2 \1', 'g')` | 1,119–1,200 ms | 351–444 ms | 24.9 to 7.7 s |
  | `regexp_replace(c_address, '\d', '#', 'g')` | 174–458 ms | 41–71 ms | 3.8 to 0.9 s |
  | `regexp_extract(o_comment, '[xyz]\w+')` | 700–704 ms | 145–147 ms | 20.1 to 4.2 s |
  | `regexp_matches(o_comment, '(special\|pending) +(requests\|deposits)')` | 2,302–2,311 ms | 294–296 ms | 66.2 to 8.5 s |
  | `regexp_matches("URL", '[?&]q=[^&]+')` | 8,599–8,622 ms | 853–857 ms | 221 to 20.9 s |

  On one thread the first four take 15.3 to 3.5 s, 10.7 to 1.7 s, 24.7 to 7.5 s
  and 3.8 to 0.8 s. All 43 ClickBench queries together take 10.14–10.31 s before
  and 10.31–10.32 s after, and the 22 TPC-H queries 1.74–1.76 s both times.

  About 244,000 random patterns, replacements and texts were compared with
  DuckDB 2.0.1, with empty matches, groups, flags and damaged patterns. Of the
  190,824 cases that both accept, 26 differ. All 26 are `regexp_matches` on a
  pattern with an empty group next to other text, such as `(?:)x`, where DuckDB
  finds no match but its own `regexp_replace` does.

  Limitations:
    - A pattern that can match the empty string, such as `x*`, still starts at
      every position.
    - A pattern that can begin with any byte, such as `.`, gains nothing from
      the skip.
    - Measured on Linux x86-64 only.
- **Functions that build a string no longer allocate one for every row:**
  `upper(c_comment)` over 1.5M customers took about 400 ms on one thread,
  630 ms on four and about 1,000 ms on sixteen, and its CPU time rose from
  0.3 s to 11.9 s.
  `upper`, `lower`, `||`, `concat_ws`, `replace`, `regexp_replace` and the
  casts of numbers to strings each kept a `std::pmr::string` for every row of
  a batch. A string over 15 bytes was allocated and freed through the query
  budget, and every thread of the query met on the budget's shared counters
  twice a row. An expression now writes the strings of a batch one after
  another into blocks owned by its scratch slot (4 KiB doubling to 1 MiB, a
  longer string in a block of its own), keeps one block for the next batch,
  and builds a string of unknown length in one reused buffer first. Measured
  on a shared 128-CPU host (SF 10 `customer`, `sum(length(f(...)))`, 16
  threads under a CPU quota, `a4cfff8` against this change, three alternating
  rounds of best-of-3, load averages of 5 to 7; one round on one thread):

  | Function | 16 threads before | After | 1 thread before | After |
  | --- | ---: | ---: | ---: | ---: |
  | `upper(c_comment)` | 1,016–1,112 ms | 43–46 ms | 347 ms | 197 ms |
  | `lower(c_comment)` | 932–1,209 ms | 44–46 ms | 277 ms | 196 ms |
  | `c_name \|\| c_address` | 805–1,046 ms | 14–15 ms | 215 ms | 131 ms |
  | `concat_ws('-', c_name, c_phone, c_mktsegment)` | 1,559–1,754 ms | 15–16 ms | 294 ms | 155 ms |
  | `replace(c_comment, 'e', 'EE')` | 2,591–2,815 ms | 52–53 ms | 578 ms | 329 ms |
  | `regexp_replace(c_comment, '[aeiou]+', '-', 'g')` | 1,384–1,503 ms | 1,146–1,255 ms | 11.6 s | 11.5 s |
  | `CAST(o_orderkey AS VARCHAR)` (15M rows) | 38–39 ms | 38–42 ms | 488 ms | 505 ms |

  `length(c_comment)` and `substr(c_comment, 3, 10)`, which build nothing,
  took 14–15 ms before and 13–17 ms after. Limitations:
    - `regexp_replace` gains little: its time was the regular expression
      engine's, about 7.7 µs a row here. The entry above is about that part.
    - The casts did not change: their strings are short enough to have needed
      no allocation.
    - Other code that allocates through the budget once a row or once a group
      will meet the same counters. The budget itself is unchanged.
    - Measured on Linux x86-64 only.
- **Integer sort keys that follow one another share a word (#184):** ordering
  15M rows of `orders` took 0.8 s by `o_custkey` and 2.2 s by `o_custkey,
  o_orderdate`. The key sort orders the rows on a word of the first key and
  then orders each run of tied rows on the next key, reading that key from
  its column for the rows of the run. Those rows lie wherever the first key
  sent them, so every read of the second key was to a different place: a
  million runs of fifteen rows here. The sort now measures the least and
  greatest value of each integer key (integers, dates, times, timestamps,
  booleans and decimals stored in 4 or 8 bytes) in a pass over the batches,
  and puts the keys that follow one another in one word where their ranges
  fit in 64 bits together: each key takes the bits its range needs, less its
  least value or reversed for a descending key, with one more bit for null.
  The first read of the columns, which is in source order, then orders the
  rows on all of those keys. A key alone keeps its own word, unless it has
  nulls: its null flag and value then share one where they took a pass each.
  Measured on a shared 128-CPU host (SF 10 Parquet, 16 threads under a CPU
  quota, `8e5638d` against this change, three alternating rounds of
  best-of-2, load averages of 4 to 10):

  | Query | Rows sorted | Before | After |
  | --- | ---: | ---: | ---: |
  | `orders` by `o_custkey, o_orderdate` | 15,000,000 | 2,793–2,873 ms | 1,961–2,022 ms |
  | `orders` by `o_orderdate, o_custkey` | 15,000,000 | 2,630–2,791 ms | 1,933–2,019 ms |
  | `orders` by `o_orderdate DESC, o_custkey, o_orderkey` | 15,000,000 | 2,607–2,646 ms | 2,296–2,432 ms |
  | `lineitem` shipped before 1993 by `l_suppkey, l_partkey` | 7,595,510 | 1,799–1,895 ms | 1,115–1,144 ms |
  | `row_number() OVER (PARTITION BY o_custkey ORDER BY o_orderdate)` | 15,000,000 | 4,470–4,570 ms | 3,520–3,617 ms |
  | `lag(o_orderdate) OVER (PARTITION BY o_custkey ORDER BY o_orderdate)` | 15,000,000 | 4,845–5,209 ms | 4,049–4,094 ms |

  Two sorts the change should leave alone (two rounds of best-of-3; a third
  was disturbed by other load on both builds): `orders` by `o_custkey` took
  1,596–1,606 ms before and 1,578–1,582 ms after, and by `o_clerk,
  o_orderdate` 6,020–6,183 ms before and 6,123–6,274 ms after. The ordering
  span of that last query overlapped in three profiled runs of each build
  (4,233–4,859 ms and 4,344–4,566 ms), and its path gained only a test of
  one flag for each word, so the 1.5% is read as noise between builds.
  Limitations:
    - Keys share a word only where their measured ranges fit in 64 bits.
      Two keys that each use most of 64 bits are ordered as before, and so
      is an integer key beside a string, float or 16-byte decimal key.
    - Three keys that fill most of a word gain little: the rows take a pass
      for each byte that differs, eight here where the first key took two.
    - Measuring is one more pass over each integer key that has a neighbour
      or nulls. It reads values one at a time through the general reader.
    - Measured on Linux x86-64 only.
- **String group keys are stored in blocks and found through a flat table
  (#148):** the note above on keeping a key's hash ends with the string
  pool's `Intern` still taking the same share of CPU, as cache misses on the
  nodes of a `std::unordered_map`. Counters around the merge of
  `GROUP BY c_name` (1.5M groups) put 83% of the merge loop there, about
  430 ns a string. Each distinct string was a map node holding a
  `std::pmr::string`: two allocations through the query budget, and a bucket,
  a node and the string's bytes to load for every lookup. The pool now copies
  the bytes of each string into blocks that never move (1 KiB doubling to
  1 MiB, a longer string in a block of its own), keeps a pointer, length and
  hash for each in one vector, and finds strings through an open-addressing
  table of IDs. An appended string is stored without a slot, as before, so a
  later lookup does not find it. Measured on a shared 128-CPU host (SF 10,
  16 threads under a CPU quota, `a4cfff8` against this change, three
  alternating rounds of best-of-3, load averages of 16 to 18):

  | `GROUP BY` | Groups | Before | After | Peak before | Peak after |
  | --- | ---: | ---: | ---: | ---: | ---: |
  | `customer` by `c_name` | 1,500,000 | 86–97 ms | 55–59 ms | 530–534 MiB | 333–334 MiB |
  | `customer` by `c_phone` | 1,499,963 | 78–82 ms | 53–58 ms | 420–429 MiB | 316–317 MiB |
  | `customer` by `c_comment` | 1,496,636 | 132–138 ms | 80–84 ms | 690–695 MiB | 487–488 MiB |
  | `customer` by `c_custkey, c_name, c_phone, c_address, c_comment` | 1,500,000 | 495–562 ms | 221–256 ms | 1,932–1,942 MiB | 1,096–1,148 MiB |
  | `customer` by `substr(c_phone, 1, 6)` | 22,500 | 26–27 ms | 21–22 ms | 96–97 MiB | 78–79 MiB |
  | `customer JOIN orders` by `c_custkey` and five customer columns | 999,982 | 3,968–4,190 ms | 2,465–2,537 ms | 8.9 GiB | 5.2 GiB |
  | `customer JOIN orders` by `c_custkey, c_name, c_phone` | 999,982 | 1,899–2,102 ms | 1,220–1,403 ms | 4.0–4.1 GiB | 2.5 GiB |
  | `customer JOIN orders` by `c_name` | 999,982 | 1,013–1,139 ms | 570–766 ms | 2.2–2.3 GiB | 1.5 GiB |
  | `orders` by `o_clerk` | 10,000 | 67–69 ms | 47–53 ms | 45 MiB | 40 MiB |
  | `part` by `p_name, p_brand` | 1,999,991 | 140–143 ms | 85–95 ms | 773–785 MiB | 550–563 MiB |

  The `GROUP BY` of the first joined query fell from 46.0–47.5 s to
  24.9–25.5 s of CPU. Queries the change should leave alone did not move
  beyond noise: `customer` by `c_mktsegment` (5 groups) 6 ms both ways,
  `orders` by `o_custkey, o_orderpriority` (4.6M groups, five strings)
  440–501 ms before and 448–543 ms after, `orders` by `o_custkey,
  o_orderdate` 507–603 ms and 507–589 ms, the 22 SQL queries 2,626–2,801 ms
  and 2,572–2,874 ms, and the hand-written plans 2,273–2,472 ms and
  2,261–2,292 ms (two rounds, load averages of 26 to 41).
  Limitations:
    - Interning is still 70% of the merge loop for one string key, now about
      190 ns a string: the source's entry, its bytes and the destination's
      slot are each a cache miss. The next note starts those loads early.
    - A single string key is still looked up twice, in the pool and then in
      the group table by its ID.
    - A pool with one short string now takes a 1 KiB block where it took one
      small allocation.
    - Measured on Linux x86-64 only.
- **A distinct count that outgrows its memory runs again sorted (#184):**
  grouping twice, the plan for one `COUNT(DISTINCT)` beside other reductions,
  holds a group for each distinct (keys, value); the sorting plan it replaced
  holds each row once. Where the pairs are nearly as many as the rows the
  groups need 2 to 3 times what the sorted rows do, so 0.3.0 fails some
  queries with the memory limit that 0.2.0 ran: `count(DISTINCT o_custkey),
  sum(o_totalprice)` over 15M orders needs 1.5 GiB grouped and 0.67 GiB
  sorted. Neither plan always needs less, though. With few distinct values
  the groups are few and the sorted rows are not: `count(DISTINCT
  l_suppkey)` over 60M rows needs 0.2 GiB grouped and 2.5 GiB sorted.
  A check before the query starts cannot tell these apart. One was built,
  taking the grouping plan only where a group for every row fits the limit,
  and measured: it sent the second query to the sorting plan under a 1 GiB
  limit, where it failed, and it sorted queries that fit with room to spare
  (all six at 4 GiB), because the true peak is a third of the worst case. An estimate of the sorted rows' size erred the other way. So the
  choice is made by running: binding keeps both plans, the grouping plan
  runs first, and where it meets the memory limit before delivering
  anything and its inputs can be read again, the query runs again on the
  sorting plan. Six queries at SF 10 on 16 threads (a shared 128-CPU host,
  one run each, load averages of 7 to 24; time, and peak working memory):

  | Query | Limit | 0.3.0 | This change |
  | --- | ---: | --- | --- |
  | `orders`: distinct `o_custkey`, `sum` | 1 GiB | fails | sorted, 3.3 s, 0.67 GiB |
  | `orders` by `o_orderpriority`: distinct `o_custkey`, `sum` | 1 GiB | fails | sorted, 5.3 s, 0.85 GiB |
  | `orders` by `o_custkey`: distinct `o_clerk`, `count` | 1 GiB | fails | sorted, 6.1 s, 0.83 GiB |
  | `orders JOIN customer` by `c_mktsegment`: distinct `o_custkey`, `sum` | 1 GiB | fails | sorted, 6.1 s, 0.86 GiB |
  | `lineitem`: distinct `l_suppkey`, `count`, `sum` | 1 GiB | grouped, 0.25 s, 0.2 GiB | grouped, 0.2 s, 0.2 GiB |
  | `lineitem` by `l_returnflag`: distinct `l_partkey`, `sum` | 1 GiB | fails | fails: neither plan fits |
  | the same | 4 GiB | fails | sorted, 21.3 s, 3.0 GiB |
  | the same | 8 GiB | grouped, 3.1 s, 6.0 GiB | grouped, 3.1 s, 6.0 GiB |
  | the other five | 4 GiB and up | grouped, 0.2–0.9 s | grouped, 0.2–0.9 s |

  Limitations:
    - The failed run is paid for: it took 0.26–1.2 s here before it met the
      limit, on top of the 2.7–19 s of the sorting plan.
    - A stream is spent by its first reader, so a query over a one-shot
      Arrow source has no second run and fails as in 0.3.0. So does a query
      written to Parquet, whose writer has no restart.
    - Only a query whose own plan has the distinct count runs again. One
      inside a join input or a union branch fails as before.
    - A spill directory makes the question moot: grouping spills and fits
      (2.4–13 s at 1 GiB for four `orders` queries).
    - The plan that `explain()` prints is the first one tried.
    - Measured on Linux x86-64 only.
- **An average beside one `COUNT(DISTINCT)` groups twice too (#184):** the
  note on grouping twice left `avg` on the plan that sorts the whole input on
  one thread, because an average of averages is not the average. It is a sum
  over a count, though, and both add up in two steps. The engine's own
  average adds its values exactly and divides once as doubles, so the
  rewrite keeps the sum exact: a decimal of up to 18 digits is summed as it
  is, and an integer as a 20-digit decimal, which holds every 64-bit value
  and leaves the sum 18 digits to grow. The result is then the sum over the
  count, both cast to double, which is the division the engine does. A
  decimal of more than 18 digits keeps the sorting plan, as for a sum.
  Measured on a shared 128-CPU host (SF 10 Parquet, 16 threads under a CPU
  quota, `8e5638d` against this change, three alternating rounds of
  best-of-3, load averages of 39 to 59; DuckDB 2.0.1 once on the same threads):

  | Query | Before | After | Peak before | Peak after | DuckDB |
  | --- | ---: | ---: | ---: | ---: | ---: |
  | `count(DISTINCT o_custkey), avg(o_totalprice)` from `orders` | 2,889–3,434 ms | 366–428 ms | 689 MiB | 1.6 GiB | 65 ms |
  | the same by `o_orderpriority` | 4,885–5,745 ms | 845–955 ms | 866 MiB | 2.4 GiB | 108 ms |
  | `count(DISTINCT o_clerk), avg(o_totalprice)` by `o_custkey` | 7,282–7,455 ms | 1,274–1,432 ms | 960 MiB | 3.3–3.6 GiB | 263 ms |
  | `count(DISTINCT l_partkey), avg(l_quantity), sum(l_extendedprice)` by `l_returnflag` | 27.3–30.4 s | 4.2–4.4 s | 3.3 GiB | 10.8 GiB | 391 ms |
  | `count(DISTINCT l_suppkey), avg(l_discount), count(*)` from `lineitem` | 12.3–12.7 s | 258–281 ms | 2.5 GiB | 243 MiB | 149 ms |

  `avg(o_totalprice)` by `o_orderpriority` with no distinct count took
  42–54 ms before and 45–50 ms after, and `count(DISTINCT o_custkey),
  sum(o_totalprice)` 268–349 ms and 266–319 ms. Limitations:
    - Memory is the cost, more than for a sum. Where the keys and the
      distinct value are nearly as many as the rows, every thread holds a
      group for almost each of its rows, each with a 16-byte sum and a count
      for the average: 10.8 GiB where the sort took 3.3 GiB in the fourth
      row, and 51 s of CPU where it took 32 s. Under a limit the groups
      outgrow, the query runs again on the sorting plan, as the note above
      describes, where its inputs can be read again. The first grouping
      does not yet tell that its groups are not combining.
    - Averages of floats add up in another order than before, as they do on
      several threads, and can differ in the last digits.
    - A sum of integers that passes 64 bits is exact here and in the
      engine's average, but the two turn a sum of more than 64 bits into a
      double by different steps and could differ in the last bit for some
      values. The test sums past 64 bits and the two agree there.
    - Two distinct operands in one query still sort.
    - Measured on Linux x86-64 only.
- **Quantiles, `string_agg` and `list` collect each group's values:** the
  grouping appends them to one binary value, so hashing, partitioning, merging
  and spilling treat it as a string aggregate. A projection above the groups
  selects the quantile, joins the strings or builds the list. The values of one
  group must fit the query budget.

    - Sorting by group and value and reading each group's middle row through a
      window was tried first and dropped. The sort dominated its profile, and
      its last grouping ran on one thread, to pick one value from each group.
    - `std::stable_sort` takes a buffer that no budget counts. Collected rows
      are sorted by pointer instead, with their position as the last key.
    - One group can hold every row, so reading it checks for cancellation as it
      sorts. That costs each execution context 8 bytes for a pointer to its
      query.
    - Existing queries gained one test in the aggregate kernels. At one thread
      TPC-H at SF 1 took 0.02% more user instructions than `1c91c98`, and
      ClickBench over three of its files 0.12%.
    - A computed string that is much longer than its input, such as
      `string_agg(repeat(s, 100), ',')`, can exceed a small budget before the
      grouping spills. `GROUP BY` and `max` over such a string do that too.
    - `median(x) OVER (...)` and a list of quantiles are not supported.
    - A Parquet or Vortex scan reads lengths in place of text for
      `median(octet_length(s))`, but not for `list(octet_length(s))`. An
      aggregate with an order or a condition of its own takes a struct, and the
      rule for lengths looks only at a plain operand. Results are the same.

  Milliseconds at SF 10 on one socket of a quiet dual 64-core EPYC 7763 host,
  32 threads on 32 pinned cores. Separate processes alternated between an `-O2`
  build of `61a84211` and DuckDB 2.0.1 with its metadata cache. A value is the
  median of three rounds with the lowest and highest, and a round the median of
  three runs after a warm-up. Footers stayed in memory in both, no keys were
  declared, and all answers agreed. DuckDB's own client was within 20% of these
  times. DuckDB 2.0.1 wrote the v1 files, and a 2.1 development build rewrote
  them as v2:

  | Statement | Quixote, v1 | DuckDB, v1 | Quixote, v2 | DuckDB, v2 |
  | --- | ---: | ---: | ---: | ---: |
  | median of all orders | 393 (370–403) | 268 (265–292) | 389 (382–401) | 270 (254–278) |
  | 0.9 quantile of an integer column | 382 (333–385) | 211 (182–217) | 365 (332–376) | 202 (185–228) |
  | median by order status, 3 groups | 392 (391–396) | 172 (162–178) | 403 (393–419) | 157 (156–157) |
  | median and sum by order date, 2,406 groups | 181 (149–193) | 288 (287–289) | 180 (176–181) | 287 (286–296) |
  | median by supplier, 100,000 groups of 600 | 312 (311–317) | 542 (523–569) | 264 (264–265) | 494 (480–512) |
  | median by customer, 1 million groups of 15 | 161 (160–164) | 217 (196–223) | 154 (152–157) | 202 (179–207) |
  | three quantiles by customer | 176 (176–177) | 501 (493–510) | 167 (166–168) | 473 (458–502) |

  How the rows are spread over groups matters more than how many there are.
  With many groups every thread works on groups of its own. The three quantiles
  by customer read one collected set of values, so they cost little more than
  one median. With one group or three, a single thread joins the values that the
  others collected and selects from them. In a profile of 15 million values the
  selection alone took about 150 ms. Several threads could select from one large
  group together. That has not been tried.

- **`arg_max`, ordered `first` and `last`, `corr`, the covariances and
  `regr_slope`:** these use the path above with a state that does not grow with the
  rows of a group. `arg_max(x, y)` and `first(x ORDER BY y)` keep one row, the first
  in their order. `arg_max` puts `y` before the keys of its own `ORDER BY`, so
  that those decide between rows that tie. The statistics keep a count, two
  means and three sums of products, and add up partial groups with Chan's
  method.

  Milliseconds, measured like the table above, with this change on `61a84211`:

  | Statement | Quixote, v1 | DuckDB, v1 | Quixote, v2 | DuckDB, v2 |
  | --- | ---: | ---: | ---: | ---: |
  | `first`, newest order by customer, 1 million groups | 390 (383–413) | 127 (121–138) | 387 (378–397) | 106 (103–119) |
  | the same through `row_number` | 360 (349–371) | 216 (214–216) | 372 (358–375) | 199 (197–202) |
  | `arg_max(o_clerk, o_orderkey)` by customer | 484 (431–484) | 126 (125–126) | 466 (433–485) | 108 (105–111) |
  | `first`, earliest line by supplier, 100,000 groups of 600 | 351 (349–370) | 288 (283–290) | 327 (327–330) | 250 (245–250) |
  | `first`, clerk of the largest order by status, 3 groups | 52 (47–55) | 53 (51–53) | 41 (35–42) | 34 (34–36) |
  | the same through `arg_max` with an `ORDER BY` for ties | 50 (49–55) | 1,212 (1,200–1,225) | 38 (37–38) | 1,222 (1,204–1,257) |
  | `corr` of price and quantity, all lines | 123 (122–132) | 78 (73–95) | 102 (101–102) | 67 (55–85) |
  | `regr_slope` by supplier, 100,000 groups of 600 | 344 (344–348) | 255 (253–255) | 319 (318–325) | 217 (209–220) |
  | `regr_slope` by return flag and status, 4 groups | 131 (131–135) | 97 (95–98) | 114 (110–114) | 71 (70–71) |

  With few groups the two engines are close, and what is left is the cost of
  one row. With a million groups of 15 rows DuckDB needs a third of the time,
  and `row_number` in Quixote is slightly faster than `first`. Almost every
  thread meets almost every group there, so 32 partial states of a group are
  merged at the end. The next note is about that.

  DuckDB turns `first(x ORDER BY y)` into a running comparison, but it keeps the
  general form of an ordered aggregate for `arg_max(x, y ORDER BY z)`, which
  sorts the rows of each group. So the same question takes it 53 or 1,212 ms.
  Quixote plans both in one way.

  Fetching the stored bytes of a group ahead of time took the two statements
  over 100,000 groups from 805 and 690 ms to 402 and 344 ms in earlier runs of
  the v1 files. Each row needs three loads that depend on each other: the
  accumulator, its string and the bytes.

    - Every row is compared with the kept one through its stored bytes. Reading
      them into the cell that nested values use took up to a third of the time
      of `first` over 10,000 groups on one thread. A smaller struct replaced it.
    - Casting both numbers of a pair to `DOUBLE` in the batch, before the
      aggregate, was tried and dropped. It took 57% more instructions than
      converting them in the aggregate, because the cast converts each value
      through 128 bits.
    - At one thread TPC-H at SF 1 took as many user instructions as `61a84211`,
      and ClickBench over three of its files 0.25% more.
    - `arg_max(x, y, n)` and these aggregates with `OVER` are not supported.

- **`list`, `string_agg`, `arg_max`, `first`, `corr` and their relatives use the
  [partitioned grouping](#hash-partitioned-grouping-for-many-groups):** it sends
  each key to one partition once a context holds many groups, so that nothing is
  left to merge at the end. It used to refuse these aggregates, because their
  operand is a struct. A row now travels as the bytes that the aggregate would
  store for that row alone, and the partition merges them as it merges the state
  of a context.

  Milliseconds and peak working memory at SF 10, against `01abc004`, `-O2`, one
  socket of a quiet dual 64-core EPYC 7763 host, best run of two alternating
  processes for each build:

  | 15M orders by a computed key | 16 threads | Peak, MiB | 32 threads | Peak, MiB |
  | --- | ---: | ---: | ---: | ---: |
  | `arg_max`, 100,000 groups | 204 → 188 | 359 → 331 | 151 → 117 | 625 → 374 |
  | `arg_max`, 300,000 groups | 355 → 206 | 1,066 → 310 | 237 → 125 | 1,169 → 386 |
  | `arg_max`, 1 million groups | 565 → 240 | 1,960 → 322 | 381 → 141 | 1,975 → 396 |
  | `first` by two keys, 1 million groups | 597 → 246 | 1,962 → 316 | 384 → 146 | 1,968 → 417 |
  | `corr`, 100,000 groups | 165 → 190 | 308 → 353 | 121 → 120 | 613 → 427 |
  | `corr`, 1 million groups | 566 → 243 | 2,020 → 396 | 344 → 148 | 2,200 → 483 |
  | `list`, 1 million groups | 515 → 266 | 2,170 → 712 | 355 → 161 | 2,268 → 770 |
  | `string_agg`, 1 million groups | 584 → 314 | 2,740 → 1,012 | 374 → 191 | 2,704 → 1,086 |

  The statements of the note above beside DuckDB 2.0.1, with
  `benchmarks/compare_sql.py` on the same host. 32 threads, no declared keys, no
  spill directory, v1 files, median of three rounds in milliseconds. The v2 files
  give the same picture:

  | Statement | Before | After | DuckDB |
  | --- | ---: | ---: | ---: |
  | `first`, newest order by customer, 1 million groups | 430 | 143 | 120 |
  | `arg_max(o_clerk, o_orderkey)` by customer | 445 | 165 | 122 |
  | `list` of the orders by customer | 559 | 257 | 236 |
  | `string_agg` of the clerks by customer | 782 | 382 | 466 |
  | `corr` of price and quantity by part, 2 million groups of 30 | 1,548 | 501 | 498 |
  | `first`, earliest line by supplier, 100,000 groups of 600 | 369 | 348 | 290 |
  | `regr_slope` by supplier, 100,000 groups of 600 | 344 | 340 | 253 |

    - **`corr` over 100,000 groups is 15% slower at 16 threads.** Its state has a
      fixed size and adding a pair to it is cheap. With 150 rows for each group a
      context absorbs about nine rows in its own table for each state that is
      merged. Through the partitions every row travels. With fewer than about
      65,000 groups at 16 threads nothing changes, and from 300,000 on the
      partitions win.
    - Leaving a grouping in its contexts when the last batch brought few new
      groups was tried and dropped. It helped `corr`, `arg_max` and one integer
      sum by one integer key. With two decimal sums the partitions were faster
      from 70,000 groups on, whatever the keys, so it would have slowed down
      common queries.
    - At first, writing each row field by field took about half of the time of
      `first` over 100,000 groups. A small buffer, a cheaper look at the type and
      fetching the stored bytes ahead of time took `arg_max` over 60M rows in a
      million groups from 1,274 to 694 ms.
    - Sending only the two numbers of a pair in place of its 48 bytes of totals
      took another 2 to 10% off `corr`. It was left out, because the stored state
      would have had two forms.
    - A long value is copied once more on its way. `arg_max` over strings of
      about 2 KB in 200,000 groups went from 689 to about 1,100 ms. With 400 bytes
      the partitions were still faster. `max` over such strings behaves the same.
    - `covar_pop` by part and supplier at SF 1 now runs in 256 MiB, where 512 MiB
      were too little. In four such queries every limit that was enough before
      still is, with and without a spill directory.

- **`bit_and`, `bit_or`, `bit_xor` and `count_if`:** the bitwise aggregates keep
  one 64-bit word in the accumulator that `sum` uses. `count_if` is a count of a
  conditional value and has no engine code. Existing queries gained one test in
  the kernel for `avg`, `min` and `max`. At one thread TPC-H at SF 1 took up to
  0.03% more user instructions than `1c91c98`, and ClickBench over three of its
  files 0.08%. `bit_xor(DISTINCT x)` and `OVER` are not supported.

- **Distinct aggregates are reduced in the grouping pass (#184):** this
  replaces the three notes above. Grouping twice kept an accumulator for
  every distinct (keys, value) in every context, the sorting plan ran on one
  thread, and the second run was a patch over both. A `COUNT`, `SUM` or
  `AVG` of distinct values beside other reductions, or of several operands
  in one query, now stays an aggregate of the one `GroupBy` or reduction.
  Beside the group table, each distinct operand has a set of its (keys,
  value) tuples: the tuple's key words and validity bytes and an index made
  with the SwissTable lookup of `docs/design/group-index.md`, with no stored
  hash and no accumulator. The aggregates of one operand share its set. A
  context starts with a set of its own. Once one holds more than 8,192
  tuples and the query has two or more contexts, the operand's tuples are
  split by hash into 16 to 128 partitions: contexts stage rows in chunks of
  64 to 256, queue full chunks on the partition under its mutex, and the
  context that finds a partition free inserts what is queued. No row is
  handled under a lock. At end of input a context keeps its partition
  while it merges, reduces and folds the results into its group state.
  Each step handles at most 8,192 tuples or groups before the scheduler
  can run another query or act on cancellation. A single context reduces
  its own set in place. With spilling enabled, replay keeps the input file
  until the per-group totals fit. If they exceed the budget, replay drops
  the unfinished totals and splits the file before emitting any partials.
  The kernels skip distinct aggregates while rows arrive. After that,
  merging, spilled partials and output use the same code as ordinary
  sums, averages and counts. Distinct aggregates of one operand
  with nothing beside them keep the plan that deduplicates and then reduces.
  Binding no longer builds a second plan, and `RunWithLessMemory`, the
  mark-distinct stage and its kernel are removed. The following timings
  predate the bounded finalization steps and spill retry. The SF 10
  Parquet runs compared `1e8a4a4` with native distinct aggregates on a
  shared 128-CPU host at 16 threads under a CPU quota. Each of three
  alternating rounds took the best of three in a fresh runtime. Load
  averages ranged from 7 to 20. DuckDB 2.0.1 ran once on the same threads.

  | Query | Before | After | Peak before | Peak after | DuckDB |
  | --- | ---: | ---: | ---: | ---: | ---: |
  | `count(DISTINCT o_custkey), avg(o_totalprice)` from `orders` | 333–395 ms | 76–82 ms | 1.5 GiB | 56 MiB | 74 ms |
  | the same by `o_orderpriority` | 816–926 ms | 213–216 ms | 2.4 GiB | 265 MiB | 132 ms |
  | `count(DISTINCT l_partkey), avg(l_quantity), sum(l_extendedprice)` by `l_returnflag` | 4.1–4.2 s | 575–667 ms | 10.5 GiB | 263 MiB | 478 ms |
  | `count(DISTINCT l_partkey), count(DISTINCT l_suppkey)` from `lineitem` | 9.3–9.5 s | 391–451 ms | 3.6 GiB | 89 MiB | 370 ms |
  | the same by `l_returnflag` | 14.1–14.5 s | 799–816 ms | 4.0 GiB | 298 MiB | 676 ms |
  | `count(DISTINCT l_orderkey), sum(l_quantity)` from `lineitem` | 212–222 ms | 215–228 ms | 1.5–1.6 GiB | 473 MiB | 159 ms |
  | `sum(DISTINCT o_custkey), avg(DISTINCT o_totalprice), count(*)` by `o_orderpriority` | 4.7–4.8 s | 416–440 ms | 1.4 GiB | 880 MiB | 275 ms |
  | `sum(DISTINCT l_partkey), avg(DISTINCT l_partkey), sum(l_extendedprice)` by `l_returnflag` | 3.0–3.4 s | 539–589 ms | 6.0 GiB | 262 MiB | 443 ms |

  CPU for the rows in order, before and after: 3.9–4.4 s and 1.1–1.2 s,
  9.7–11.4 s and 3.1–3.2 s, 46–47 s and 8.9–10.3 s, 16.1–16.4 s and
  6.1–7.1 s, 24.7–25.4 s and 12.4–12.7 s, 1.7–1.9 s and 2.9–3.1 s,
  8.1–8.6 s and 6.2–6.5 s, 37–41 s and 8.2–9.1 s. Voluntary context
  switches of a run: 840–1,112 and 1,815–3,073, 1,006–1,143 and
  2,601–4,238, 1,619–1,762 and 2,504–3,890, about 172,000 and 5,766–6,389,
  about 172,000 and 5,954–9,253, 243–350 and 2,690–2,984, about 54,000 and
  5,134–8,212, 1,556–2,087 and 2,427–3,672. On one thread (one round, best
  of 2) the first four rows took 1.1 s, 4.0 s, 15.4 s and 12.5 s before and
  0.93 s, 2.7 s, 6.2 s and 4.0 s after, with peaks of 102, 882, 1,394 and
  3,628 MiB before and 63, 486, 486 and 129 MiB after. Queries that do not
  take this path, as the best of 15 runs in one runtime, three alternating
  rounds: `sum`, `count(*)` by `l_returnflag, l_linestatus` 38–43 ms and
  37–44 ms, a lone `count(DISTINCT l_suppkey)` 55–56 ms both ways,
  `sum(o_totalprice)` by `o_custkey` 263–275 ms and 261–288 ms. The smallest
  Parquet sink query needs 8,171 bytes of working memory where it needed
  8,191.

  On Linux x86-64, one context streamed 16,384 and 64,000 unique
  groups at 512 KiB with `COUNT`, `SUM` and `AVG` of the same distinct
  integer beside `count(*)`. Both queries previously exhausted the budget.
  Collecting a distinct sum and row count over 100,000 integers on one
  worker recorded two voluntary context switches before and one after.
  Separate futex traces including startup and shutdown found eight waits
  in the thread pool and two joins in both runs. `Collection::WaitFor`
  waited twice before and three times after. One observation per build
  cannot establish a performance change.

  Limitations:
    - A distinct operand that is a dense integer costs more CPU than before
      at the same time: the sixth row's 1.7–1.9 s became 2.9–3.1 s.
      Grouping twice gave such a key the array path; the tuple sets have
      none.
    - Contexts switch more often than before on the rows that were grouped
      twice. The switches were not attributed to call sites.
    - With no spill directory, a set that outgrows the memory limit fails
      the query. Nothing runs again.
    - A sum or average of distinct floats adds them in the order of the
      sets, which differs between runs, so its last digits can differ. A
      plain float sum beside it still spills its rows in order.
    - A query with a distinct aggregate does not take the masked reduction,
      the decimal product, the ordered and range merges, or the parallel
      spill flush.
    - Two distinct aggregates whose operands differ only in an `IN` list or
      a regular expression each keep a set of their own.
    - The 22 TPC-H queries were not timed for this change; none takes this
      path, and Q16's lone distinct count keeps its plan.
    - Measured on Linux x86-64 only.
- **A merge starts the loads for a string key a few rows ahead (#148):**
  interning a string from another pool waits for three loads in turn: the
  source pool's entry, the string's bytes and the slot in the destination.
  The merge knows which strings the next rows carry, so it now prefetches
  the entries of the row 16 ahead and the bytes and slots of the row 8
  ahead. `GroupBy.Merge` CPU on the host and setup of the note above (three
  alternating rounds of best-of-3, load averages of 9 to 14 over the run): `customer` by
  `c_phone` 463–486 ms before and 386–390 ms after, by `c_name` 474–504 ms
  and 392–431 ms, by `c_comment` 564–620 ms and 496–516 ms, by `c_custkey`
  and four string columns 1,695–1,749 ms and 1,346–1,376 ms. The queries
  take 53–59 ms and 49–51 ms, 55–59 ms and 47–53 ms, 74–85 ms and 69–74 ms,
  233–239 ms and 206–218 ms. Keys with few values are unchanged
  (`c_nationkey, c_mktsegment` 10–11 ms both ways, `substr(c_phone, 1, 6)`
  21 ms and 20–22 ms). Limitations: the distances are fixed and were not
  tuned; the build's own lookups and the group table's lookup by ID are not
  prefetched; measured on Linux x86-64 only.
- **Remaining SQL gaps at SF 10 (`ccfb050`, load averages of 25 to 28, best
  of two best-of-3 rounds, SQL against hand-written):** all 22 queries take
  1,885 ms through SQL and 1,616 ms hand-written; before the outer-join and
  `GROUP BY` changes (`313227d`) the SQL total was 2,203 ms. Q11 34 ms against
  18 ms, Q17 114 ms against 70 ms, Q10 194 ms against 123 ms (the per-row cost
  of a multi-key `GROUP BY`, #148), Q22 32 ms against 21 ms, Q21 218 ms
  against 147 ms before the change above (it reads `lineitem` three times
  where the hand-written plan reads it twice), Q18 68 ms against 50 ms, Q19
  83 ms against 63 ms and Q13 106 ms against 85 ms. The rest are within 1.2
  times. Q11, Q17, Q22 and Q18 are not diagnosed. These are diagnostic timings
  on a busy host, not suite results. SF 100 is in the first item of this
  section.
- ADBC 1.1 driver: `Quixote::adbc` (static) and `libquixote_adbc` (exports only
  `AdbcDriverInit` and `QuixoteAdbcDriverInit`; links no Arrow, Python or Parquet
  shared library), bundled in the Python package as `quixote.adbc`. Checked by
  C11 tests (static and `dlopen`), `adbc_driver_manager` tests, and the ADBC
  Driver Foundry validation suite (`validation/`, framework pinned to `e4c18a5`:
  326 passed, 12 expected skips for unsupported metadata/catalog/transaction
  features and negative-scale decimals). The wheel workflow runs the validation
  suite against candidate wheels on Linux, macOS and Windows. Parquet does not
  yet write non-microsecond timestamps or zones other than UTC, and does not
  read or write time-of-day types.

## Parquet files with V2 encodings

`benchmarks/prepare_parquet.py` rewrites the benchmark datasets with DuckDB's
`PARQUET_VERSION V2`. Columns that do not fit a dictionary then use
DELTA_BINARY_PACKED or DELTA_LENGTH_BYTE_ARRAY instead of PLAIN, and every
column chunk is one page.

### Integers in DELTA_BINARY_PACKED

Reading one value at a time took half to two thirds of the CPU of scanning such
a column. The decoder now unpacks eight values at a time, with AVX2 where the
CPU has it, and adds the deltas in a second pass. A selective read decodes
blocks of 1,024 values, because every delta before a value must be added anyway.

`69e9213d` against the same commit with only this change (`f7335ffe`), on the
same host and in the same way as the strings below. The change to the strings is
in neither build:

| | Files | Before | After |
| --- | --- | ---: | ---: |
| 32 threads: TPC-H SF 10, 22 queries | V2 | 1.82 s (1.80 to 1.84) | 1.25 s (1.25 to 1.25) |
| 32 threads: TPC-H SF 10, 22 queries | current | 1.77 s (1.76 to 1.77) | 1.76 s (1.76 to 1.77) |
| 32 threads: ClickBench, 43 queries | V2 | 18.51 s (18.38 to 18.67) | 18.07 s (18.03 to 18.08) |
| 32 threads: ClickBench, 43 queries | current | 11.33 s (11.32 to 11.43) | 11.34 s (11.30 to 11.38) |
| One thread: seven TPC-H queries | V2 | 14.17 s (14.14 to 14.22) | 6.58 s (6.56 to 6.59) |
| One thread: seven TPC-H queries | current | 13.55 s (13.53 to 13.57) | 13.59 s (13.57 to 13.71) |
| One thread: six ClickBench queries | V2 | 9.32 s (9.29 to 9.35) | 8.56 s (8.55 to 8.67) |
| One thread: six ClickBench queries | current | 8.34 s (8.33 to 8.34) | 8.38 s (8.32 to 8.39) |

The one-thread TPC-H queries are Q1, Q3, Q6, Q9, Q13, Q14 and Q18. The
ClickBench ones are Q2, Q7, Q12, Q30, Q36 and Q38, counted from zero. Those
rounds ran each query once. CPU time for all of TPC-H on the V2 files at 32
threads fell from 45.4 to 23.0 s. ClickBench gains little because its V2 cost is
in long strings.

ARM64 unpacks with NEON and keeps a scalar running sum. Its speed is not
measured on Apple Silicon.

### Strings in DELTA_LENGTH_BYTE_ARRAY

The reader decoded such a page into new buffers and copied each batch out of
them, and it could not filter on the page. It now decodes lengths batch by
batch, copies each batch once and filters on the page.

`69e9213d` against the same commit with only this change (`6b5d5514`), on one
socket of a quiet dual 64-core EPYC 7763 host, `-O2`, warm page cache, all
answers verified. Each round sums the
per-query medians of three runs. The table gives the median of three alternating
rounds, with the lowest and highest:

| 32 threads | Files | Before | After |
| --- | --- | ---: | ---: |
| ClickBench, 43 queries | V2 | 18.51 s (18.38 to 18.67) | 14.93 s (14.78 to 15.00) |
| ClickBench, 43 queries | current | 11.33 s (11.32 to 11.43) | 11.28 s (11.23 to 11.34) |
| TPC-H SF 10, 22 queries | V2 | 1.82 s (1.80 to 1.84) | 1.77 s (1.77 to 1.78) |
| TPC-H SF 10, 22 queries | current | 1.77 s (1.76 to 1.77) | 1.75 s (1.74 to 1.77) |

Eight ClickBench queries scan all of `URL` or `Referer` (Q20 to Q23, Q27, Q28,
Q33, Q34). On one thread they took 159.1 s on the V2 files and now take 132.8 s.
On the current files they take 118.8 s with either build.

Decoding was not the main cost at 64 threads. Before this change, the V2 files
added 40 s of work to these queries on one thread, which 64 threads could share
in under a second, but they added 5.2 s of wall time. Much of the difference is
page faults. DuckDB writes one page for each row group, and each `URL` page of
about 34 MB is unpacked into a fresh buffer. V1 files from DuckDB have the same
problem, and this change does not solve it.

Borrowing the bytes from the page measured the same as copying them once, and a
`LIMIT 100` result would have kept the whole page. Not measured on Apple
Silicon.

## Footer bounds of the Parquet files that Quixote writes

Until December 2026 the writer recorded a minimum and maximum in the footer only
for narrow and unsigned integers, binary, large strings, Date64, timestamps and
floats. Nobody had decided against the others. The first writer had no
statistics, and each type that came later added its own. Every column chunk now
has them, taken from the bounds of its pages or, for text and binary, from one
more comparison for each page.

What the files taught us about other readers (PyArrow 26, DuckDB 2.0.1, Polars
2.0.0, DataFusion 52), with 114,868 random filters on our files and on the same
rows without statistics:

- **A missing bound is not harmless.** DataFusion merges the bounds of all row
  groups and takes a missing maximum for "nothing larger". `max()` is then wrong
  and filters drop rows. This happens when a cut value cannot be raised, for
  example 300 bytes of `0xFF`. The writer therefore leaves the maximum out of
  every row group of such a column.
- **`is_max_value_exact` matters.** DataFusion answers `min()` and `max()` from
  exact bounds without reading a page.
- **NaN is still a trap.** Bounds leave out NaN, as the format says. DataFusion
  sorts NaN above all numbers but trusts the bounds, so `x > 5` can lose NaN rows.
  Files from PyArrow have the same problem, and our float columns did not change.
- **Not every reader tests a bound.** With a maximum that is too low in its last
  byte, DataFusion, PyArrow and our own scan lose rows. DuckDB and Polars return
  them, so an agreement with those two proves little about cut text.

The page index uses the same cut. Before, one value over 256 bytes took the page
bounds from its whole column chunk. In 6 of the 100 ClickBench files that was so
for 79 of 4,830 chunks, all in `URL`, `Title`, `Referer` and `OriginalURL`. Now all
of them have page bounds, and the file grows by 0.03%. In the same rows sorted by `URL`, a
search for one URL of 457 bytes reads 0.27 instead of 2.08 MB and takes a tenth of
the instructions. A `LIKE` filter on `URL` takes as many as before.

A bound has at most 256 bytes, like those of the page index. On ClickBench a limit
of 64 bytes would save a sixth of what the bounds add to the footer, and it would
lose the difference between long URLs with one prefix.

The same engine (`8d82b4bf`) over files from the old and the new writer, taking
turns in one process on one socket of a quiet dual 64-core EPYC 7763 host. Times are
medians, SF 10 and all 99,997,497 ClickBench rows in one file:

| Query | Threads | Old files | New files |
| --- | ---: | ---: | ---: |
| last 10 rows by `l_orderkey` | 1 | 6,774 ms | 12.1 ms |
| last 10 rows by `l_orderkey` | 32 | 73.1 ms | 7.4 ms |
| 10,000 order keys of 60 million | 1 | 6.6 ms | 2.2 ms |
| the same range, `orders` joined with `lineitem` | 1 | 8.1 ms | 3.1 ms |
| one `CounterID`, by `URL` | 32 | 91.8 ms | 69.0 ms |
| `l_shipdate`, no order in the file | 1 | 144.9 ms | 145.5 ms |
| TPC-H, 22 queries | 32 | 2,139 ms | 2,093 ms |
| ClickBench, 43 queries | 32 | 11,669 ms | 11,768 ms |

- The page index had already saved most reads, so skipping by the footer mainly
  saves reading page indexes. A top-K is different: it had no other bound to use.
- **Planning reads the bounds of every column.** It takes 0.5 ms longer on
  `lineitem` (458 row groups) and 3.5 to 4 ms longer on ClickBench (763 row groups
  of 105 columns), where it already took 28 ms. Most ClickBench queries lose this
  much. A copy of the old files showed no such difference.
- **Join orders change for 7 of the 22 TPC-H queries.** All 22 plans are now those
  that the original files get. Q7 falls from 161 to 93 ms and Q2 from 83 to 61 ms.
  Q8 rises from 97 to 216 ms: the planner now builds a join on the filtered
  `lineitem` instead of probing with it, and that scan keeps only about 7 of 32
  cores busy. The original files get the same plan and take 152 ms. On our files
  the contexts waited for each other to keep a build side in order. They
  [no longer do](#build-sides-that-hold-a-join), and Q8 takes 98 to 100 ms.

Writing, on the same host, `2b250a67` against `8d82b4bf`, alternating runs, output in
memory:

| Write | Runs each | Before | After | Footer |
| --- | ---: | ---: | ---: | ---: |
| `lineitem`, SF 10, 32 threads | 4 | 19.44 to 19.97 s | 19.55 to 19.89 s | 0.49 to 0.67 MB |
| ClickBench, 12 of 100 files, 32 threads | 3 | 22.63 to 22.77 s | 22.47 to 22.76 s | 0.76 to 0.91 MB |
| `orders`, SF 10, one thread | 2 | 7.80 to 7.83 s | 7.75 to 7.85 s | 0.07 to 0.11 MB |

The one-thread runs used `2c03122b`, which writes the same bytes. The files grow by
about 0.01%. Peak working memory stays the same within 0.5%. Not measured on Apple
Silicon.

## Vortex scan and writer

- Optional `Quixote::vortex` component (`QUIXOTE_BUILD_VORTEX`, off by default)
  wraps Vortex 0.93.0's C FFI (commit `c1439e6`, Rust 1.99.1). C++ `ScanVortex`,
  `WriteVortex`, `EnableVortexSql`, `RegisterVortex`; Python `scan_vortex`,
  `sink_vortex`; SQL `read_vortex` and `COPY ... (FORMAT VORTEX)`. Not in the
  default wheel or ADBC. Design and research plan:
  [docs/design/vortex.md](design/vortex.md); reference: [docs/vortex.md](vortex.md).
- **SQL parity and query profiles.** On Linux x86-64 at SF 1, all 22 Python
  plans and all 22 SQL queries matched between Parquet and Quixote-written
  Vortex files. Both sets of SQL answers also matched the DuckDB 2.0.1
  reference results. The [parity command](vortex.md#compare-tpc-h-results-and-profiles)
  saved 88 profiles with eight CPU and four I/O threads. All identified the
  correct format and none dropped spans. The SF 0.01 SQL tests check both
  formats against DuckDB with and without declared primary keys when Vortex
  is enabled.
- **Vortex reduction inputs and string filters.** Unfiltered groups and
  distinct aggregates read the charged batch until the next pull. At
  99,997,497 ClickBench rows, Q21's nonempty phrase test left 13,172,392
  URLs to search. Q22 searched the same number of titles and requested
  the remaining columns for 7,128 positions. Q23 searched every URL and
  fetched ten complete rows after sorting by event time. Its search and
  URL decoding cost much more CPU than the final fetch.
- At SF 100, Q10's join bitmap kept 28,042,863 of 600,037,902 line items.
  That 4.7% pass rate never reached the 20% cutoff for deferred reads.
  Pushing the exact return flag predicate first avoids exporting the
  flag and leaves only fixed-width inputs. Q12 still fetches order
  priorities after filtering the order keys.
- In separate 16-core operator profiles at SF 100, scan CPU fell from
  18.12 to 15.91 seconds for Q1 and 7.19 to 5.04 seconds for Q10's
  line items. Q1 grouping changed little (6.19 → 6.13 seconds). Reading
  each one-byte flag and checking its length in one pass reduced the
  share of sampled user cycles in Arrow normalization from 15.7% to
  10.2%. Vortex decimal export and AVX2 narrowing still accounted for
  about a third of samples. On full ClickBench, Q23 filter CPU fell
  from 1.34 to 1.21 seconds but scan CPU rose from 3.65 to 4.56 seconds.
- On shared Linux x86-64, two series of seven randomized pairs compared
  SQL through Arrow export with `a5f789cf` on 16 physical cores and eight
  I/O threads. Each process ran one warmup and one measured query per
  case. Across the first eight ClickBench files, median paired process
  CPU for Q4, Q5, Q20–23 and Q33–34 together fell 6.7% and 11.0%. Wall
  time fell 2.6% and 0.9%. Parquet CPU fell 2.3% and 8.5%. Vortex Q33
  and Q34 each used at least 10% less CPU in both series. Q21 varied
  from 7.6% less CPU to 1.1% more.
- At SF 10, the paired CPU changes for Q1 were −4.1% and −1.9%, for
  Q10 −5.4% and −6.3%, and for Q12 +2.1% in both series. The combined
  wall time changed by −1.9% and +25.2%. Parquet CPU for the three
  queries together changed by less than 1.2% in each series. All 22
  SQL and 22 Python plans matched Parquet at SF 1.
- In two full-size pairs with reversed order, the eight ClickBench
  queries matched their golden results and the three SF 100 queries
  agreed across builds and formats. Q12 used 7% more CPU at SF 100.
  A separate repeat with six timed runs per build gave median Vortex
  CPU of 10.84 → 10.81 seconds and Parquet CPU of 9.05 → 8.25 seconds.
  Other jobs shared the host. These comparisons cannot rule out small
  regressions or establish parity in speed. Apple Silicon remains untested.
- **Decimal and fixed-width Vortex scans.** At SF 1, the four Q1 decimals
  arrived without validity buffers. Narrowing added all-valid bitmaps because
  the fields allowed nulls. Omitting them let decimal arithmetic use dense
  batches. Expression evaluation fell from 51% to 6% of sampled CPU. Both
  flags arrived as UTF-8 views with inline values. Separate thread CPU timers
  put normalization at 52 ms per query before and 48 ms after. The ledger
  check took under 0.2 ms with 8, 16 and 32 threads.
- On shared Linux x86-64, two series of seven randomized pairs against
  `1bdaf51d` measured SQL through Arrow export with 16 CPU and four I/O
  threads, one warmup and five timed runs per process. Median paired wall
  time fell 43% and 42% for Q1 and 17% and 11% for Q6. Q12 took 2% and 3%
  longer. Across all 14 process medians, Q1 fell from 65.0 to 36.7 ms,
  still above Parquet's 15.1 ms. All 22 SQL and 22 Python plans matched
  Parquet. The eight-file ClickBench sample used the same eight million
  rows in both formats, with just the four referenced columns converted to
  Vortex. Reading fixed-width inputs directly and combining adjacent ranges
  cut scan starts from 128 to 32. Paired wall time fell 51% in both Q2
  series, 15% and 25% for Q3, 44% and 49% for Q6, and 28% and 25% for Q29.
  Parquet Q12 took 10% and 6% longer. In a Parquet-only repeat it was
  3% faster and 13% slower, while two copies of the same control differed
  by −6% and +13%. With 19 timed runs per process, Parquet Q12 was 1%
  slower in both series. These shared-host runs cannot resolve small
  regressions. SF 100, full ClickBench and Apple Silicon remain unmeasured.
- **Dense filtered Vortex scans.** Q1 kept 5,916,591 of 6,001,215 rows
  from SF 1 Parquet converted by `benchmarks/prepare_vortex.py` with
  `vortex-data` 0.93.0. The adaptive scan at `87ca91f8` pushed the date
  filter for the first 4,980,736 rows. Keeping it in Vortex throughout
  let grouping read normalized flags directly and narrow all four decimals
  in contiguous slices. Seven instrumented runs averaged 298 → 251 ms of
  scan worker CPU, including 153 → 139 ms in Arrow `get_next`, 52 → 47 ms
  normalizing views, 48 → 47 ms narrowing decimals and 24 → 0 ms gathering
  flags. Parquet scan CPU averaged 127 → 130 ms.
- On shared Linux x86-64 with 16 CPU and four I/O threads, two series of
  seven randomized pairs measured SQL through Arrow export, one warmup
  and five timed runs per process. Median Q1 wall time fell from 39.4
  to 35.1 ms. The paired wall changes were +4% and −21%, while process
  CPU fell 18% and 22%. With the same file registered eight times and
  three timed runs, 43 million rows reached the old plain scan. Q1 fell
  from 271 to 184 ms (−33% and −27% paired). This repeats cached data.
  ClickBench Q27 on the first eight million rows fell from 63.1 to
  49.6 ms. In a Parquet-only repeat with 19 timed runs, process CPU
  medians changed by at most 1.1% on TPC-H Q1, Q6 and Q13 and ClickBench
  Q2, Q6 and Q27. Shared-host timing cannot rule out small regressions.
  All 44 SF 1 SQL and Python results matched Parquet. SF 100, full
  ClickBench and Apple Silicon remain unmeasured for this change.
- **Deferred Vortex columns.** A scan can now request the remaining columns
  by file position after testing join keys or the first of two string searches.
  With Vortex 0.93.0 at SF 1, Q17 requested payload for 6,088 of 6,001,215
  rows and Q12 for 48,896 of 1,500,000 orders. Q12 already pushed the full
  `lineitem` predicate and exported 30,988 rows. On eight million ClickBench
  rows, Q22 read 1,323,519 titles and requested URLs for 1,052 rows.
  The counts measure rows returned by Vortex. Compressed blocks can contain
  additional rows.
- On shared Linux x86-64 with 16 CPU and four I/O threads, median wall
  time against `87ca91f8` fell from 11.1 to 8.1 ms on Q17, 17.2 to 15.7 ms
  on Q12 and 120.6 to 64.8 ms on Q22. Q4 changed little (11.9 to 11.7 ms)
  and took longer at 32 threads (11.7 to 12.8 ms). At eight threads Q21,
  which kept the original scan, rose from 74.9 to 81.2 ms.
  Each median covers two series of seven pairs, one warmup and three timed
  runs per process, through Arrow export. With 19 timed runs per process
  the Q21 loss did not repeat (72.3 to 70.9 ms). SF 1 results matched
  Parquet on all 22 SQL queries and all 22 Python plans. SF 100, full
  ClickBench and Apple Silicon still need measurement.
- **Runtime join filters.** Quixote checks keys in decoded Vortex buffers
  before copying payload columns. In the earlier SF 1 study, filters removed rows
  in 17 of 22 SQL queries on Vortex and 18 on Parquet. Q17's first join received
  6,088 of 6,001,215 `lineitem` rows. In Q19, Vortex returned 128,371 rows
  after predicate pushdown. Quixote sent 323 to the join, which produced
  121 rows. Both probe counts matched Parquet. Checking bounds alone
  rejected no rows in Q14 and cost 11% more wall time in three pilot pairs,
  so the scan skips those checks.
- On shared Linux x86-64, two series of seven randomized pairs against
  `1a6d953b` measured SF 1 SQL through Arrow export, with eight CPU and four
  I/O threads, one warmup and four timed runs per process. All answers matched
  DuckDB 2.0.1. Median paired wall time fell 57% and 50% on Q17, 27% and 25%
  on Q3, and 23% and 14% on Q7. Q17 used 52% and 45% less peak working
  memory. Q19 used 45% and 44% less, with mixed wall times (+3% and −2%).
  The two queries without runtime filtering varied as well (Q6 −1% and −7%,
  Q14 +0.3% and −8%). Quiet-host and Apple Silicon timings remain open.
- **Parquet and Vortex on 16 physical cores.** Quixote SQL (`d0160778`)
  ran both formats on the same AMD EPYC 7763 cores with a warm page cache,
  eight I/O threads, a 96 GiB runtime limit and a 64 GiB query limit.
  Vortex 0.93.0 converted each source file separately. All 22 TPC-H SF 100
  and 43 ClickBench queries matched DuckDB 2.0.1 on both formats. Other
  processes used at most 0.33% of the pinned cores. Summing query medians
  over three runs after one warmup, Parquet and Vortex took 29.57 and
  31.32 seconds on TPC-H and 19.16 and 20.48 seconds on ClickBench.
  Vortex led on 13 and 14 queries respectively. The [raw results](https://github.com/kenn-io/quixote/commit/afb55d7d)
  include all samples. See the [reproduction commands](vortex.md#compare-sql-speed-on-parquet-and-vortex).
- **TPC-H Q18 memory.** The first SF 100 Vortex run exceeded the default
  8 GiB query limit on Q18. With the higher limit, Q18 took 4.67 seconds
  and peaked at 33.4 GiB of working memory on Vortex, versus 1.32 seconds
  and 44 MiB on Parquet. In a separate profile, the Vortex memory peak
  occurred during the first `GroupBy` over 600,037,902 `lineitem` rows.
  These figures exclude Vortex's internal allocations. Without disjoint key
  bounds the grouping contexts kept every order until the merge. A validity
  bitmap on all-valid quantities also forced wide decimal accumulators.
- **Q18 on ordered Vortex data.** A key-only pass now checks integer order
  across every range and file before the engine drops any failing interior
  sums. It keeps tied endpoints for the merge. Vortex 0.93 exposes no column
  maximum for estimating how many rows a sum needs to pass `HAVING`. For a
  positive lower bound on a grouped decimal sum without scan statistics,
  the planner estimates 5% of groups pass. Low thresholds can pass many
  more. This estimate affects planning only.
- On shared Linux x86-64, two series of seven paired runs compared SQL
  planning through Arrow export against `1bdaf51d` at SF 1 with 16 CPU and
  eight I/O threads, an 8 GiB query limit, one warmup and two timed runs
  per query. Vortex Q18 built on 57 qualifying orders instead of 150,000
  customers. Median wall time fell from 30.9 to 25.0 ms, CPU time from
  281.5 to 195.3 ms and peak working memory from 168 to 34 MiB. It also ran
  under 64 MiB. All 22 SQL results matched exactly across formats and
  matched DuckDB 2.0.1 under the benchmark rules. All Parquet plans stayed
  the same. The sum of Parquet query medians went from 448 to 445 ms.
  Parquet Q18 varied (+8.7% and −3.0% median paired wall time). In 14
  more pairs running only Parquet Q18 with eight timed runs per process,
  the median went from 23.0 to 22.4 ms. Quiet-host, SF 100 and Apple Silicon
  checks remain open.
- **Parquet and Vortex at SF 10.** A Linux pilot used the same Quixote
  0.4.1 build (`1bdaf51d`) for all 22 TPC-H SQL queries with declared primary
  keys, a warm page cache, eight I/O threads and one AMD EPYC 7763 socket.
  Two passes ran the format and core combinations in opposite orders. Each
  query had one warmup and three timed runs per pass, from SQL planning
  through Arrow export. All 1,056 results matched DuckDB 2.0.1.
  Summing each query's median over six timed runs, Parquet and Vortex took
  5.70 and 4.05 seconds at 8 physical cores, 2.28 and 2.19 at 32, and
  1.85 and 2.25 at 64. In both passes at every core count, Vortex took less
  time on Q11, Q20 and Q22, and Parquet on Q1, Q12 and Q18. Q17 favored
  Vortex at 8 and 32 cores but changed winners at 64. This pilot used
  `scripts/experiment.py` and covers neither cold reads nor larger datasets.
- Initial qualification on Linux x86-64 only: 57 native tests (5 Vortex), 1,818 Python tests
  with Vortex and Parquet enabled, the GCC ASan/UBSan runner over all 5 Vortex
  targets (`benchmarks/experiments/vortex_baseline/sanitize.toml`; Rust code not
  instrumented), installed-SDK consumers (`lib` and `lib/x86_64-linux-gnu`), a
  build with the component off, and TPC-H Q01–Q22 at SF 1 returning identical
  results from Quixote-written Vortex files and the original Parquet
  (`benchmarks/tpch/vortex_parity.py`).
  macOS arm64 is not yet built or tested.
- Sizes from the RelWithDebInfo development build: `libquixote_vortex.a` 8.3 MB,
  Rust `libquixote_vortex_ffi.a` 155 MB (no Rust debug info), a linked test
  executable about 149 MB. SF 1 tables: 253 MB as Vortex, 221 MB as Parquet.
  The initial scan pushed down only column selection.
- Found while qualifying: Vortex 0.93 never fully frees a session that has run a
  scan (about 90 KB, RSS +91 KB per scan over 2,000 scans with one session each).
  Queries now share one session that rotates only when a scanned file is
  replaced; RSS then stayed flat over 2,000 scan queries. Vortex also reads
  paths as globs, so Quixote resolves paths and rejects glob characters.
  Neither is reported upstream yet.
- The writer still rejects nested columns with string or binary values.
  Arrow import converts views only at the top level.
- Scan threads (`feature/vortex-scan-scaling`): Vortex decodes on the thread
  that calls it, and the scan used to call it from I/O workers, so decoding
  never used more threads than `io_threads` (default 1). The scan context now
  calls Vortex itself. Screen at SF 10 on a quiet dual 64-core EPYC 7763 host,
  Quixote-written files, warm page cache, medians of 5: with one I/O worker at
  32 threads, `sum(l_extendedprice)` 336 to 28 ms, `l_comment LIKE` 3,918 to
  212 ms, Q1 4,022 to 478 ms, Q6 782 to 127 ms, Q12 3,114 to 223 ms; 1 thread
  unchanged. With 8 I/O workers, 1.0x to 2.3x faster at 8 to 32 threads.
  Adverse: with the Vortex file evicted from the page cache and 8 I/O workers,
  Q1 was 14% slower at 8 threads (2,077 to 2,425 ms) and 8% slower at 32 (663
  to 720 ms), because a CPU thread now waits while Vortex reads. Hiding that
  wait needs Quixote-owned reads through the C interface. Screen only: no
  seven-block series and no Apple Silicon run. Vortex Q1 was still about 6x
  slower than Parquet (478 vs 80 ms at 32 threads); see the next entry.
- Decode costs (`feature/vortex-decode-speed`): a profile of Q1 on one thread
  showed three costs Parquet does not pay. Vortex 0.93 exports every decimal of
  up to 38 digits as `Decimal128`, so Q1's arithmetic and sums ran on 128-bit
  paths; the scan now keeps a decimal of at most 18 digits in eight bytes. The
  scan returned every row with a selection, which keeps grouped decimal sums
  off their dense path; it now gathers the passing rows, as the Parquet scan
  does. Converting string views appended one value at a time; views without a
  dictionary now convert in one direct pass, which helps any Arrow import of
  views. Measured on the busy shared development host, not the quiet one: SF 10,
  one I/O worker, three alternating rounds of main, candidate and candidate
  without the decimal change, medians of round medians. One thread:
  `sum(l_extendedprice)` 1,190 to 329 ms, Q1 15,494 to 6,947 ms, Q6 3,711 to
  2,386 ms, Q12 3,895 to 3,140 ms, `l_comment LIKE` unchanged. Eight threads:
  Q1 1,721 to 758 ms, Q6 343 to 219 ms, Q12 709 to 545 ms, `LIKE` 761 to
  649 ms, `sum` unchanged (56 to 59 ms). Without the decimal change, Q1 was
  about 13% slower than the candidate and the plain sum kept its old time.
  Every query returned the same result in every stage. Vortex is still slower
  than Parquet here (Q1 758 vs 255 ms at 8 threads): the scan copies each batch
  once into the budget and again when compacting, and Vortex expands
  dictionary strings into views before export. Screen only: no seven-block
  series, no quiet-host or Apple Silicon run.
- One copy (`feature/vortex-single-copy`): a filtered scan now evaluates its
  filters on Vortex's buffers in place and copies only the passing output rows
  into the budget, narrowing small decimals during that gather. Small decimal
  filter columns are narrowed first, per slice. The held Vortex batch is
  charged to the budget by its buffer sizes until released. Busy shared host,
  SF 10, one I/O worker, four alternating rounds of main and the candidate,
  medians of round medians. One thread: Q1 7,123 to 2,199 ms, Q6 2,654 to
  480 ms, Q12 2,840 to 2,304 ms, `LIKE` 6,841 to 3,806 ms, `sum` 313 to
  281 ms. Eight threads: Q1 659 to 636 ms, Q6 195 to 143 ms, Q12 566 to
  391 ms, `LIKE` 633 to 571 ms, `sum` 83 to 55 ms. Same results in every run.
  Eight-thread Q1 still uses about twice the CPU time of one thread (4.4 s
  against 2.2 s), so its remaining gap to Parquet (255 ms) is not the copy;
  not yet profiled. Screen only, as above.
- Filter pushdown (`feature/vortex-filter-pushdown`): when every scan
  predicate has an exact Vortex form (integer, date and decimal comparisons,
  string equality and `IN`, `BETWEEN`, null tests, `AND`/`OR`/`NOT`) and the
  scan reads a string column, Vortex evaluates the filter on its encoded data
  and returns only passing rows. A pushing context reads four 65,536-row
  granules as one Vortex scan; pushdown stops when more than half the rows of
  the first four pushed scans pass. Tests compare 26 predicate forms pushed
  and unpushed over nulls, two files and 1 and 4 contexts. Quiet dual 64-core
  EPYC 7763 host, SF 10 Quixote-written files, warm cache, one I/O worker,
  `-O2` modules of `5fad076` and the branch plus a layout control (`5fad076`
  with one unused function), rotated per round; medians of round medians of 5
  runs; all 22 queries returned identical results in every stage. 8 threads (5
  rounds): Q19 636 to 144 ms, Q12 447 to 224 ms, Q10 606 to 327 ms, Q4 204 to
  172 ms, Q21 909 to 840 ms; every other query within 2.5% of the control. 32
  threads (3 rounds): Q19 207 to 98 ms, Q12 149 to 111 ms, Q10 244 to 180 ms,
  Q4 85 to 76 ms; others within 3.5% of the control. 16 threads (3 rounds):
  Q19 350 to 111 ms, Q12 252 to 152 ms, Q10 367 to 215 ms; others within 3% of
  the control. One thread (2 rounds): Q19 3,858 to 716 ms, Q12 2,882 to 1,310
  ms, Q10 3,805 to 1,943 ms; Q1 is bimodal there (about 2.85 or 4.2 to 4.8 s)
  in every stage. Main and the control differ by up to 6% on `sum_price`, a
  code-layout effect. Pushing one granule per Vortex scan made Q12 33% slower
  at 32 threads: time inside Vortex calls rose from 1.7 to 2.8 s across
  contexts while CPU fell, consistent with every scan sharing one Vortex
  executor. Pushing scans of fixed-width columns too (with merged granules)
  made Q6 1.6x faster at 8 threads and 5.5x at one, but Q3 21% and Q7 13%
  slower at 32 threads, so that version kept fixed-width filters in Quixote.
  Vortex decodes pushed filter columns outside the query budget. No
  seven-block series or Apple Silicon run.
- **Vortex scans for grouped reductions on many cores.** On Linux x86-64,
  an SF 10 TPC-H Q1 profile of `86e0236e` attributed 14.3 billion user
  cycles at 16 cores and 31.2 billion at 64 cores to two conversions.
  Vortex expands small decimals for Arrow in `to_arrow_decimal`. Quixote
  reads the 16-byte values again in `NarrowAvx2` to get eight-byte
  coefficients. The group sum itself used 4.5 and 4.2 billion cycles.
  These are estimates from five executions per profile, including warmup.
  With 64 cores the two conversions fell to 21.8 billion cycles when the
  scan used at most 32 readers. This limit applies to grouped reductions
  with string and small decimal outputs when Vortex evaluates the entire
  filter and there are no runtime keys. It leaves the worker pool alone.

  Unfiltered reductions also read normalized strings from the charged
  batch. Each reduction consumes the slice before the next pull and owns
  the values it keeps. A projection still copies any output that can
  outlive the batch.

  Scan threads waited in `parking::Inner::park` under
  Vortex's Arrow `RecordBatchIteratorAdapter`. At 64 cores on Q1, matched
  non-preempted switch pairs there fell from 3,179 to 2,543 and summed
  off-CPU time fell from 9.9 to 8.3 seconds. The control spent only 33 ms
  off CPU under `async_executor::State::active`. On SF 10 Q21, reader
  parks fell from 17,959 to 15,470 but summed off-CPU time rose from 16.4
  to 38.1 seconds. These totals include wakeup delay, contention from other
  jobs and profiler overhead. They overlap time spent in `pread` on
  Vortex's blocking pool. On ClickBench Q21, readers also waited on
  `OnceLock` while Vortex decoded shared dictionaries. OnPair decoding
  accounted for 23% of user cycles in the 64-core control.

  Two seven-block series alternated `86e0236e` and this change at 64
  physical cores and four I/O workers on shared Linux x86-64. Each build
  went first seven times. Each process warmed up once per query and then
  timed one execution from SQL planning through Arrow export without a
  profiler. These are medians of the 14 runs per build. The percentages
  are medians of the 14 within-block wall-time changes.

  | Query | Wall ms | Paired change | User CPU s | System CPU s | Voluntary switches | Involuntary switches |
  | --- | ---: | ---: | ---: | ---: | ---: | ---: |
  | TPC-H SF 100 Q1 | 1,045 → 969 | −8.8% | 47.11 → 25.75 | 6.08 → 3.58 | 35,338 → 36,964 | 11,397 → 2,525 |
  | ClickBench 100M Q21 | 474 → 447 | −5.1% | 6.69 → 6.60 | 2.61 → 2.64 | 34,876 → 36,722 | 4,134 → 3,418 |
  | ClickBench 100M Q33 | 1,260 → 1,154 | −8.2% | 45.83 → 39.02 | 3.64 → 3.42 | 29,108 → 32,207 | 6,410 → 6,026 |

  Q1 wall time fell 15.2% and 7.4% in the two series. Q33 fell 8.6%
  and 7.7%. Q21 on ClickBench still spends much of its time waiting.
  That filtered query does not use either new path, so its change gives
  a sense of the variation. In a separate three-run comparison, SF 100
  Q21 at 64 cores rose from 2,149 to 2,207 ms. The sum of the four
  Vortex query medians at 32 cores rose 28.5%, then fell 3.0% in a
  single run with the builds reversed. At 16 cores it fell 8.0%, then
  rose 2.5%. The corresponding Parquet sums fell 4.5% and 4.4% at
  16 cores and 6.7% and 0.4% at 64 cores. Individual controls moved in
  both directions. These runs leave small regressions, full-suite scaling
  and Apple Silicon performance open. All 44 SF 1 SQL and Python plan
  results matched Parquet.
- **Filtering Arrow strings from Vortex.** Vortex 0.93 returned plain
  `Utf8View` for URL, Title and SearchPhrase in the first batch sampled
  from each of 16 ClickBench files and for o_comment in TPC-H SF 1.
  Many views reused bytes. In the first file, 20,639 external URL views
  used 4,863 distinct addresses. The scan now searches views directly,
  reuses substring results for identical addresses and lengths in a slice,
  and tests each dictionary entry once when the producer supplies codes.
  It copies only selected output strings. A projection or aggregate that
  needs only `OCTET_LENGTH` can use the lengths in the views.

  On shared Linux x86-64, two seven-block series compared `87ca91f8` and
  this change at `-O2`, with 16 physical cores and four I/O workers. Each
  build ran first in seven blocks. Each process ran one warmup and three
  timed executions per query from SQL planning through Arrow export.
  On ClickBench partitions 00–14 and 57 (16 million rows, all columns),
  medians of the 14 process medians in ms went from 107 to 77 for Q20,
  106 to 94 for Q21, 204 to 207 for Q22, 123 to 92 for Q23 and 127 to 67
  for Q27. Summed CPU time fell from 6,707 to 4,868 ms. Q22 used 11% and
  8% less CPU in the two paired series, but wall time rose 4% in one and
  fell 4% in the other. A repeat with five runs and reversed build order
  put Q22 about 1.5% faster in each series. Its wall-time result remains
  inconclusive. Parquet wall medians for the five queries summed to 420
  and 422 ms in the original series. Small regressions remain possible
  on a shared host.

  In separate profiles, Q20 scan and filter CPU fell from 763 and 304 ms
  to 442 and 228 ms. Q27 scan CPU fell from 1,139 to 475 ms while its
  filter rose from 15 to 24 ms. Median voluntary context switches on Q20
  rose from 1,128 to 1,204. Across the five queries their sum fell from
  11,459 to 10,991.

  The formats agreed on all 53 Q21 groups and 871 Q22 groups. Ties at
  the tenth row allow different top tens. Q20, Q23, Q27 and TPC-H SF 1
  Q13 matched exactly. All 44 SF 1 SQL and expression cases passed the
  Parquet comparison. Vortex Q13 fell from 23.6 to 17.8 ms.
  Full ClickBench, SF 100 and Apple Silicon remain unmeasured here.
- **Selective Vortex filters.** On ClickBench partitions 00–14 and 57,
  Vortex returned 2,064,514 of 16 million rows for Q21 and Q22 after
  rejecting empty search phrases. Quixote's remaining filters kept 94 and
  1,317 rows. On Q40, Q41 and Q42, Vortex returned 89,914, 102,676 and
  671,519 rows. The C API exposes no counts of regions skipped by statistics.
  On TPC-H SF 1, all 22 queries matched Parquet through both SQL and Python.
  On a shared Linux host, two seven-block series compared the engine from
  `1bdaf51d` with this change at `-O2`. Each build went first in seven
  blocks. Each query had one warmup and three timed runs per block, from
  SQL planning through Arrow export. At 16 physical cores and four
  I/O workers, medians of the 14 block medians fell from 122 to 99 ms for
  Q21 and 241 to 171 ms for Q22. Q40, Q41 and Q42 went from 26, 25 and
  19 ms to 12, 12 and 15 ms. Q7 rose from 8.5 to 9.0 ms despite using
  16% less CPU. Q19 found no matches in this sample.
  On SF 1, Q6 went from 22.2 to 8.6 ms at 8 threads, 10.4 to 7.3 at
  16 and 10.4 to 9.6 at 32. Grouping four ranges at 32 threads left
  only 23 scans for Q14 and slowed it from 11.9 to 14.0 ms in an earlier
  run. With two ranges, 46 scans shared the work and Q14 took 12.0 ms
  against 12.6 for the control.
  Q3 at 16 threads rose from 16.6 to 17.5 ms after the ClickBench queries.
  With just Q3 and Q7 in seven paired blocks of seven runs, Q3 took 19.7
  and 19.5 ms. At 32 threads their median paired changes were +1.3% and
  −4.9%. Both kept the join filters first. These runs leave full-scale,
  quiet-host and Apple Silicon performance open.

## Sort and window throughput

- **All workers order rows that begin alike (#197).** A sort key is ordered in
  words of 8 bytes, and a word holds 7 bytes of a text. Only the first word was
  ordered in parallel. Rows that tied on it went to one thread. Texts often begin
  alike, so `ORDER BY o_clerk, o_orderkey` spent 4.3 of 4.4 s there (15M orders,
  16 threads).

  The slices now go on with the next word. All long runs of tied rows take each
  round together, so the number of rounds depends on the length of the keys and
  not on the number of runs. A shorter run belongs to the slice it begins in.

  Best of two runs in milliseconds, two alternating blocks for each build, on one
  socket of a quiet dual 64-core EPYC 7763 host against `de5af6dd` (`-O2`, SF 10
  Parquet, SQL collection):

  | Orders by | Threads | Before | After |
  | --- | ---: | ---: | ---: |
  | Clerk, order key | 16 | 4,553, 4,660 | 435, 438 |
  | | 64 | 5,154, 5,384 | 298, 312 |
  | Comment | 16 | 5,376, 5,454 | 660, 661 |
  | | 64 | 5,657, 5,669 | 355, 356 |
  | Priority, customer, order key | 16 | 1,113, 1,119 | 301, 301 |
  | | 64 | 1,169, 1,169 | 305, 305 |
  | `row_number()` by clerk | 16 | 4,998, 5,115 | 793, 851 |
  | | 64 | 5,897, 6,355 | 1,268, 1,271 |

  These sorts take 0–8% more CPU time on 16 threads and 5–19% more on 64. Number
  keys that fit in one word take the same time as before: −2 to +2% in four
  alternating blocks for each build, on 16 and on 64 threads.

  The rest was measured with the same change on the build of the next entry. All 65
  ClickBench and TPC-H SF 10 answers verify in three rounds on 32 threads.
  ClickBench took 10.41–11.25 s before and 10.25–10.71 s after, TPC-H 1.75–1.82 s
  and 1.76–1.87 s.

  Shapes that could defeat it, from memory on 16 threads, best of three runs:

  | Rows | Before | After |
  | --- | ---: | ---: |
  | 8M, 99.9% of them with the same text, then a number | 884, 917 | 196, 219 |
  | 8M in 100 groups of equal texts, then a number | 1,347, 1,468 | 214, 223 |
  | 2M texts that differ after 300 bytes | 4,190, 4,190 | 445, 456 |
  | 2M equal texts of 300 bytes, then a number | 3,985, 4,288 | 444, 463 |

  The memory stays the same. The sorts of 8M rows peak at 32 bytes per row before
  and after. The lists for long runs are allocated before the first row moves. If
  they do not fit, the sort goes on with one thread. Limitations:
    - One worker orders a run of up to 131,072 tied rows to its end. A sort that
      has few such runs, with long texts, keeps few workers busy.
    - A longer run gets one worker for every 65,536 rows.
    - Apple Silicon is unmeasured.

- **The workers prepare a parallel sort as well (#197).** In a sort of 15M orders
  by customer and key on 16 threads, the ordering phase took about 140 ms, and
  76 of them ran on one thread at a time. 60 ms went to finding the least and
  greatest value of each key, which decides whether the keys share a word.
  Another 12 ms went to writing one entry per batch into the new index. These
  entries lie closer together than the 2 MiB pages of the index, so the first
  write to each page made the kernel zero all 240 MB on that thread.

  Slices now measure the keys. They find their rows through a table of where each
  batch starts, so the workers touch the index first, when they fill it.

  Best of six runs in milliseconds, two alternating blocks for each build, on one
  socket of a quiet dual 64-core EPYC 7763 host against `8d82b4bf` (`-O2`, SF 10
  Parquet, SQL collection). The cores ran at nearly the same clock rate for both
  builds, 3.07 and 3.08 GHz on 16 threads and 2.9 and 3.0 GHz on 64.

  | Orders by | Threads | Before | After | On one thread at a time |
  | --- | ---: | ---: | ---: | ---: |
  | Customer, order key | 16 | 213, 216 | 145, 147 | 76 to 2–3 |
  | | 64 | 264, 266 | 189, 196 | 84–89 to 6–11 |
  | Date, order key | 16 | 139, 139 | 104, 106 | 41–42 to 2 |
  | | 64 | 208, 209 | 166, 169 | 46 to 4–6 |
  | Customer | 16 | 139, 140 | 132, 133 | 14–15 to 2 |
  | | 64 | 196, 198 | 184, 185 | 18–19 to 5–11 |

  All 65 ClickBench and TPC-H SF 10 answers verify in three rounds on 32 threads.
  ClickBench took 10.07–11.02 s before and 10.32–10.82 s after, TPC-H 1.80–1.84 s
  and 1.76–1.84 s. Q18 looked 9% slower there. Over 48 more runs of each build its
  medians differ by 0.9%.

  If the tables for slices do not fit the query's memory, the sort goes on
  with one thread, in the memory that a serial sort needs. Limitations:
    - A sort that spills to disk still orders each run on one thread.
    - Apple Silicon is unmeasured.

- **Fit the parallel sort index in one word per row (#197).** Sorting
  15M order keys by date and key took 12–17% less time and 13% less
  CPU. Peak working memory fell from 632 to 404 MiB. The sorter already
  measures the value ranges to combine the two keys. They take 38 bits
  here, leaving room for a 25-bit batch and row position. Each of the
  two buffers now uses eight bytes per row when the entire key and
  position fit. Only the key bits participate in the stable passes.
  At a 512 MiB query limit, the previous sort hit the limit and the
  compact sort returned all 15M rows without spilling.

  A and B show median paired changes in two independent series of seven
  randomized pairs against `9aceec5d` on shared Linux x86-64 (SF 10
  Parquet, SQL collection, `-O2`, 16 pinned CPU threads, two I/O threads,
  4 GiB per query). All row counts and result digests matched DuckDB.

  | Orders query | Wall time A / B | CPU time A / B | Peak working memory |
  | --- | ---: | ---: | ---: |
  | Date, order key | −12.2% / −17.4% | −13.5% / −13.2% | 632 → 404 MiB |
  | Date, order key descending | −19.9% / −24.5% | −20.8% / −23.2% | 632 → 404 MiB |
  | Date, customer | −16.3% / −18.3% | −17.0% / −20.7% | 746 → 522 MiB |
  | Row number by customer ordered by date | −13.0% / −16.5% | −16.5% / −18.2% | 632 → 418 MiB |

  The date and key sort was faster in 12 of 14 pairs. The other three
  queries were faster in every pair. Customer and order key needed 72
  bits with the position and kept the wide index. Wall times for that
  query, the already sorted order key, the partitioned sum and global
  rank changed by at most 3% in either series. In three one-thread
  pairs the date sort took 2.7% less time and a 12,503-row sort
  stayed at 2.85 ms.

  Measuring a single dense integer key just to fit the position cost
  27% on the already sorted input and 5% on the partitioned sum in four
  pairs. The sorter keeps the existing range measurement policy.

  Radix pass counts were unchanged for all eight queries. On the
  date and key sort, voluntary context switches rose 2.8% and 5.8%.
  One pair of separate traces recorded 1,649 → 2,415 worker condition
  waits and 390 → 591 mutex waits in `ThreadPool::Submit`, with 2,018
  and 2,304 switches unclassified. Removing the unconditional
  wake after each input batch in a separate four-pair experiment cut
  voluntary switches by 30–47% on three full sorts, but they took 3–6%
  longer. The wake stays in place.

  In two more series of seven randomized pairs, each engine ran the
  date and order key query through Arrow table collection at 16 threads.
  Quixote finished faster in 12 of 14 pairs (medians of 176 and 178 ms
  against 201 and 191 ms for DuckDB 2.0.1). It used 33–34% less CPU
  and 11–12% less peak process memory (496–499 versus 564–566 MiB),
  with about five times as many voluntary switches.

  All 22 TPC-H queries and the SIMD audit passed in four runs. Totals
  were 3.09 → 2.89 s and 3.01 → 2.86 s. Suite CPU time changed by
  less than 1%. Quiet-host and Apple Silicon measurements remain open.

- **Skip radix passes for keys already in order (#197).** Sorting 15M
  order keys by date and key used 21% less CPU in both series and ran
  faster in 12 of 14 pairs. All results matched DuckDB by row count
  and digest. A and B are median paired changes in independent series
  of seven randomized pairs against `1fc4cb09` on shared Linux x86-64
  (SF 10 Parquet, SQL collection, `-O2`, 16 pinned CPU threads, two I/O
  threads, 4 GiB per query). Peak working memory changed by less than 1 MiB.

  | Order by | Radix passes | Wall time A / B | CPU time A / B |
  | --- | ---: | ---: | ---: |
  | Date, order key | 5 → 2 | −28.7% / −10.3% | −20.8% / −21.1% |
  | Customer, order key | 6 → 3 | −10.9% / +0.7% | −19.8% / −17.3% |
  | Order key | 4 → 0 | −32.2% / −41.7% | −54.9% / −48.2% |
  | Date, customer | 5 → 5 | +8.2% / −2.4% | −2.4% / −3.2% |
  | Date, order key descending | 5 → 5 | −1.9% / −3.9% | +0.4% / −1.1% |

  Order keys increase in source order in these files. Workers check
  the encoded words and the bits after the leading key within each
  slice. Once every slice is ready, the coordinator checks the boundaries
  in source order. A stable sort on the leading key preserves an ordered
  suffix within ties. The first remaining digit can start partway through
  a byte. Equal words still need any later keys or string continuations.

  Median time for date and key fell from 538 to 375 ms and from 384 to
  351 ms. Voluntary switches rose 18% and 1%. In one pair of traces,
  worker condition waits fell from 1,379 to 1,122 and mutex waits in
  `ThreadPool::Submit` rose from 155 to 166. Stacks left 2,643 and 2,947
  switches unclassified.

  In seven more pairs on a different CPU set, date and order key fell
  from 231 to 179 ms. Date and customer took 0.7% longer and customer
  and order key took 10.4% less time.

  In two separate series of seven randomized pairs, Quixote and
  DuckDB 2.0.1 each won seven date and key sorts. Both timed SQL
  through Arrow table collection with 16 CPU threads. Median times
  were 218 and 208 ms for Quixote and 196 and 224 ms for DuckDB.
  Quixote used 29–32% less CPU but 24% more peak process RSS (700 MiB
  versus 564–566 MiB) and had roughly five times the voluntary switches.

  The partitioned sum and global rank kept their original pass counts.
  On one thread the date and key sort took 10.5% longer in three pairs
  and 2.3% less time in seven more on a different CPU set. All 22 TPC-H
  queries and the SIMD audit passed in four runs (7.39 to 7.19 s and
  8.56 to 7.44 s). Load varied widely. Quiet-host and Apple Silicon
  measurements remain open.

  An 11-bit prototype added 3.1 MiB to the date sort. In three pairs
  it took 19.5% less time on that query but 4.6–6.9% more on the date and
  customer sort, partitioned sum and rank. The sorter keeps 8-bit digits.

- **Window frames (#372).** `ROWS`, `RANGE` and `GROUPS` frames follow their
  ends through a partition with a constant number of steps per row on average.
  Integer and decimal totals subtract the rows that leave. Floating-point sums,
  averages, variances, `min` and `max` fold each frame from two halves instead,
  because a `NaN`, an infinity or a very large value cannot be subtracted again.
  Existing windows keep their code path. User instructions at one thread, SF 1
  orders, against `1c91c98`:

  | Window by customer, `-O2` | Change |
  | --- | ---: |
  | `sum`, `row_number`, `lag`, and `rank` without a partition | within 0.2% |
  | `sum` ordered by date | -1.0% |
  | `count` ordered by date | -0.7% |
  | `min` ordered by key | +1.2% |

  The first version cost 3 to 5% on the last three. One added branch made GCC
  stop inlining `AccumulateFrame`, which runs for every peer group, so that
  function is now always inline.

  `COUNT`, `SUM` and `AVG` of `DISTINCT` values sort the values of each
  partition. Each partition used to reserve a buffer for that and free it.
  Reserving memory writes to counters that all threads of a query share, so with
  many small partitions the threads mostly waited for those counters. The buffer
  now stays with the function, up to 4,096 rows. A larger one is still freed
  before the values are counted. `count(DISTINCT o_custkey)` by `o_orderkey` over
  15M rows in 1.5M partitions, on a 128-CPU Threadripper 5995WX host, `-O2`,
  median of three alternating processes against `8d82b4bf`:

  | Threads | Elapsed | CPU time of the window |
  | ---: | ---: | ---: |
  | 8 | 548 → 223 ms | 2,770 → 474 ms |
  | 16 | 455 → 186 ms | 5,186 → 541 ms |
  | 32 | 404 → 228 ms | 8,919 → 605 ms |
  | 64 | 446 → 426 ms | 13,910 → 628 ms |

  Four distinct counts in one window over 1.5M rows with a partition each went
  from 1,055–1,193 to 36–37 ms at 16 threads. Partitions of 4,000 rows and more
  took the same time. Peak memory did not change by more than 3 MiB, and the same
  limits between 64 MiB and 2 GiB were enough. Above 16 threads the elapsed time
  is not spent in the window function.

  Times of the new forms in milliseconds, on one socket of a quiet dual 64-core
  EPYC 7763 host: SF 10 orders, 16 threads, `-O2` build of `61a84211`.
  `benchmarks/compare_sql.py` timed both engines on the same files, with DuckDB's
  metadata cache. A value is the median of three rounds with the lowest and
  highest. DuckDB 2.0.1 wrote the v1 files, and a 2.1 development build rewrote
  them as v2:

  | Statement | Quixote, v1 | DuckDB, v1 | Quixote, v2 | DuckDB, v2 |
  | --- | ---: | ---: | ---: | ---: |
  | `sum`, `ROWS 5 PRECEDING`, by customer | 419 (416–420) | 437 (437–439) | 399 (395–409) | 402 (398–403) |
  | `avg` of `DOUBLE`, `ROWS 5 PRECEDING`, by customer | 391 (391–391) | 444 (442–445) | 388 (379–389) | 403 (403–405) |
  | `min`, three rows either side, by customer | 410 (408–412) | 441 (440–443) | 395 (394–396) | 402 (402–403) |
  | `sum`, `RANGE INTERVAL 30 DAY PRECEDING`, by customer | 350 (347–352) | 496 (489–499) | 335 (333–340) | 471 (470–474) |
  | `first_value` by customer | 425 (422–430) | 307 (307–316) | 428 (427–450) | 267 (267–269) |
  | `count(DISTINCT)` by customer | 311 (311–314) | 231 (223–234) | 309 (306–311) | 207 (203–207) |
  | `sum`, `ROWS 100 PRECEDING`, no partition | 1,412 (1,401–1,447) | 260 (257–267) | 1,380 (1,330–1,422) | 237 (233–238) |
  | `avg` of `DOUBLE`, `ROWS 1000 PRECEDING`, no partition | 1,277 (1,275–1,313) | 318 (308–319) | 1,341 (1,265–1,418) | 285 (275–321) |

  With frames by customer the two engines need about the same time, and the
  differences come from single functions: `RANGE` over dates is quicker here,
  `first_value` and `count(DISTINCT)` are quicker in DuckDB. A window without a
  partition still runs on one thread, which is the largest gap left. Frames could
  be split by rows, since a block's partial results do not depend on the rows
  before it.

  More threads change this table a lot. With 32 of them DuckDB took 15% to 33%
  less time, and six of the eight windows in Quixote took 19% to 52% more. With
  a partition, threads waited for their turn to publish, which #457 is about. The
  distinct count has gained from #447 since. A spill directory, which is off by
  default, made the windows by customer 3.3 to 6.4 times slower in this build,
  even if nothing was spilled. #439 removed most of that.

  An integer or decimal key refuses a floating-point `RANGE` distance. An
  earlier version turned the distance into an exact decimal, and three review
  rounds each found another extreme value that it got wrong.

- **Parallel partitioned windows (#197).** Summing order prices by customer
  with `OVER` took 33–36% less time. The same window with `ORDER BY`
  on the order date took 50–56% less time. All three queries below ran
  faster in all 14 pairs and matched DuckDB by row count and digest.

  A and B are independent series of seven randomized pairs against
  `f2a4f7cb`. Percentages are medians of paired changes. These
  were SQL collections of 15M rows from SF 10 Parquet on shared Linux
  x86-64 (`-O2`, 16 pinned CPU threads, two I/O threads, 4 GiB per query).

  | Window by customer | Wall time A / B | CPU time A / B | Peak working memory before → after |
  | --- | ---: | ---: | ---: |
  | Sum prices | −35.7% / −32.5% | −22.1% / −20.2% | 690 → 699 MiB |
  | Sum prices in date order | −56.2% / −49.7% | −22.8% / −17.4% | 752 → 766 MiB |
  | Number rows in date order | −32.3% / −23.5% | −20.1% / −17.3% | 632 → 632 MiB |

  Each context evaluates one range of complete partitions at a time.
  The last partition in a sorted batch travels with the next range.
  Completed ranges wait their turn to publish, which costs some memory. The
  next note says how.
  Insufficient room for the pending results switches the remaining input to
  one reader. A partition of several batches makes one large range, unless a
  function can repeat a long string in every row: that switches to one reader too.
  Nested columns and budgets below 64 MiB per context keep the serial evaluator.
  Text columns did too, until the note on them below. With a spill directory the
  ranges may take an eighth of the budget, so that 256 MiB per context are needed.
  After a sort that did spill, the window had one reader in all cases tried.

  Under heavy load the sum without `ORDER BY` fell from 988 to 661 ms
  and from 867 to 595 ms. Voluntary context switches fell 76% and 81%.
  In seven more pairs under lighter load the same sum fell from 495 to
  259 ms, with 18% less CPU and 48% fewer voluntary switches. A profile
  showed all 16 workers evaluating partitions. In separate traces, worker
  condition waits fell from 80,012 to 16,782 and mutex waits in
  `ThreadPool::Submit` from 11,817 to 5,470. Stacks left 14,053 and
  8,270 switches unclassified.

  In five control pairs, the 12,503-row sum took 4.1% longer (medians
  5.67 and 5.72 ms). A single partition took 0.6% less time but used
  4.2% more CPU. Unpartitioned rank took 6.1% less time. The customer
  sum on one thread took 4.7% less time in three pairs. All 22 TPC-H
  queries and the SIMD audit passed in four runs. Suite totals varied
  with load (3.93 to 3.78 s and 3.75 to 3.07 s). Quiet-host and Apple
  Silicon measurements remain open.

- **Window ranges leave in order without holding up their threads.** A context
  that finished its range used to wait until all earlier ranges were published,
  and only then took another. So each range waited for one sleeping thread to
  wake up. After the sort 4 to 6 threads were busy, with 16 threads or with 32.
  Finished ranges now wait in a list, and their context goes on. Whoever finishes
  the range that is due publishes it and every finished one after it.

  Median of three alternating processes in milliseconds, each the mean of five
  runs. 15M orders at SF 10, by customer, one socket of a quiet dual 64-core EPYC
  7763 host, `-O2`, against `b216cbcc`:

  | Window | 8 threads | 16 | 32 | 64 |
  | --- | ---: | ---: | ---: | ---: |
  | `sum`, `ROWS 5 PRECEDING` | 533 → 459 | 440 → 304 | 614 → 245 | 785 → 304 |
  | `avg` of `DOUBLE`, `ROWS 5 PRECEDING` | 494 → 473 | 401 → 325 | 361 → 261 | 459 → 264 |

  At 32 threads the moving sum took 4.4 s of CPU time where it took 9.0 s, and
  24,000 voluntary context switches where it took 203,000. Waking every context
  after each batch was suspected first. A trial without those wake-ups removed
  three quarters of the switches at 16 threads, but the moving sum took 8%
  longer.

  The windows of #372 beside DuckDB 2.0.1, with `benchmarks/compare_sql.py` on the
  same host and data. No declared keys, no spill directory, median of three
  rounds in milliseconds. Quixote is `51cea564` with this change, so the numbers
  also contain the parallel start of the sort (#448) and the kept buffer of
  distinct windows (#447):

  | Window at 32 threads | Quixote, v1 | DuckDB, v1 | Quixote, v2 | DuckDB, v2 |
  | --- | ---: | ---: | ---: | ---: |
  | `sum`, `ROWS 5 PRECEDING`, by customer | 169 | 372 | 166 | 350 |
  | `avg` of `DOUBLE`, `ROWS 5 PRECEDING`, by customer | 193 | 373 | 207 | 352 |
  | `min`, three rows either side, by customer | 159 | 373 | 164 | 351 |
  | `sum`, `RANGE INTERVAL 30 DAY PRECEDING`, by customer | 157 | 399 | 166 | 389 |
  | `first_value` by customer | 159 | 257 | 164 | 233 |
  | `count(DISTINCT)` by customer | 127 | 159 | 132 | 139 |
  | `sum`, `ROWS 100 PRECEDING`, no partition | 1,593 | 187 | 1,687 | 181 |
  | `avg` of `DOUBLE`, `ROWS 1000 PRECEDING`, no partition | 1,612 | 231 | 1,568 | 194 |

  A window without a partition ran on one thread then. The next note is about it.

  At most one range for each context is unpublished, as before, so a slow first
  range stops the others after a while. A query with 24 results for each of 3M
  rows and a first range that takes longest ran on a 128-CPU Threadripper host
  with 16 threads. Its peak was 358 MiB before and at most 342 MiB after, under limits
  of 1 to 4 GiB, and it went from 645 to 157 ms. Under smaller limits, and with
  half of all rows in one partition, one thread evaluates the windows in both
  versions, with the same peak.

- **Windows without a partition take ranges of rows.** One thread evaluated them,
  after it had read the whole sorted input into memory. Functions whose frames
  reach a fixed number of rows need only the rows around a range. So contexts now
  take ranges of 32,768 rows of the sort's output, with references to the batches
  that hold the rows before and after them. The results leave in order through the
  list of the note above. One context works in the same way.

  Median of three alternating processes in milliseconds, each the median of three
  runs in a warm session. 15M orders on a 128-CPU Threadripper 5995WX host, `-O2`,
  against `d8658e2b`, which is #457 on `de5af6dd`:

  | Window ordered by key | 8 threads | 16 | 32 | 64 |
  | --- | ---: | ---: | ---: | ---: |
  | `sum`, `ROWS 100 PRECEDING` | 853 → 224 | 935 → 146 | 1,074 → 124 | 1,548 → 164 |
  | `avg` of `DOUBLE`, `ROWS 1000 PRECEDING` | 848 → 292 | 893 → 185 | 1,046 → 169 | 1,379 → 139 |
  | `min`, three rows either side | 756 → 215 | 822 → 135 | 1,031 → 118 | 1,526 → 162 |
  | `row_number` | 187 → 98 | 210 → 75 | 331 → 95 | 644 → 147 |
  | `lag` | 344 → 139 | 376 → 93 | 478 → 88 | 822 → 149 |

  Partitioned windows took as many user instructions as before on one thread,
  within 0.1%, and equal or less time on 8 to 64.

    - **Floating-point results keep their bits, for any number of threads.** The
      sum of a frame depends on the order of its additions. `FoldWindow` folds a
      frame from two sides of a split. With `ROWS` frames of a fixed length the
      split moves on by one row more than that length. A range starts its folds at
      the last such split before it and drops the rows that are not its own. 330
      random cases on 1, 2, 4 and 16 threads had the same bits as `main` on one
      thread, with `NaN`, infinities, signed zeros and numbers that nearly cancel.
      Without the extra rows 16 of 20 cases differed.
    - Those rows are evaluated twice. A range has more rows where frames are long,
      up to three times as many. With frames of 20,000 rows one thread executes 7%
      more instructions than before.
    - **Memory:** with a spill directory a `sum` over 4.5M rows ran in 48 MiB,
      where one thread needed 128 MiB before and 16 threads 192 MiB. While memory
      is short only one range is open at a time. Without one, a limit of 256 MiB
      was enough on one thread, where 384 MiB were needed.
    - **These stayed on one thread, with all rows in memory:** running totals,
      `rank` and `dense_rank`, until the note on them below. Other frames with an
      open end. `RANGE` and `GROUPS` frames, and `EXCLUDE`. `DISTINCT` aggregates
      and `IGNORE NULLS`. Frames, `lag` and `lead` that reach more than 32,768 rows.
      Nested columns. Functions that can write one string into many rows, such as
      `min` of a text column. One such function keeps the whole window there.

- **Text columns no longer keep a window on one thread.** One text column was
  enough for that, even if it only passed through. The estimate of the memory for a
  range knew fixed widths only. It now adds the text that the batches of the range
  hold. `lag` and `lead` write each string at most once, so their input counts
  twice. `min`, `max`, `first_value`, `last_value`, `nth_value`, and `lag` with
  `IGNORE NULLS` can write one string into every row, so there the longest string
  counts once for each row.

  With partitions the rest of the input goes to one thread when a range does not
  fit, as before. Without partitions there is no way back to one thread, so there
  the functions that can repeat a string stay on it.

    - **While memory is short, results leave batch by batch.** At first a range
      without partitions kept its results until it was complete. `lag` of a text of
      900 characters in 150,000 rows, 136 MiB in all, then failed in up to five of
      six runs with a working limit of 150 MiB, which was enough for one thread
      before. Now the only open range hands over each batch and waits while the
      output is full. The same query works with 88 MiB in all runs. Twelve
      `DECIMAL` columns had not shown this at any of 17 limits.
    - With partitions no limit that worked before fails now, in 4 runs at each of 11
      limits, for text as a key, as a column that passes through and as a result.
      With 512 MiB `lag` of this text went back to one thread. With a spill
      directory, where ranges may use an eighth of the limit, all of them did with
      1 GiB.

- **Running totals and ranks without a partition run on all threads.** Such a
  window, `sum(x) OVER (ORDER BY t)`, ran on one thread with all rows in memory. A
  range of rows only lacks what all rows before it add up to. So each context first
  adds up its own range. The totals of the ranges are then added in order, which
  takes a few additions for each range under a lock. After that a range is
  evaluated by the code that one thread uses, starting from the true total.

  Median of three alternating processes in milliseconds, each the median of three
  runs in a warm session. 15M orders on a busy 128-CPU Threadripper 5995WX host,
  `-O2`, against the version of the note above:

  | Window ordered by a key | 8 threads | 16 | 32 | 64 |
  | --- | ---: | ---: | ---: | ---: |
  | `sum` by key | 398 → 164 | 504 → 137 | 685 → 160 | 1,121 → 201 |
  | `sum` by date, with ties | 387 → 141 | 449 → 115 | 605 → 151 | 960 → 214 |
  | `sum`, `ROWS UNBOUNDED PRECEDING` | 844 → 206 | 971 → 159 | 1,266 → 174 | 1,647 → 198 |
  | `avg` of a decimal by key | 333 → 144 | 364 → 118 | 529 → 115 | 847 → 185 |
  | `max` by key | 412 → 159 | 507 → 128 | 661 → 123 | 1,019 → 191 |
  | `count(*)` by date | 158 → 79 | 245 → 75 | 397 → 110 | 611 → 182 |
  | `rank` by date | 145 → 76 | 227 → 75 | 367 → 120 | 630 → 223 |
  | `dense_rank` by date | 144 → 78 | 266 → 78 | 396 → 112 | 655 → 181 |

  Windows without a change varied by up to 45% in the same runs, in both
  directions, with the same number of instructions within 0.6%.

    - **A context does not wait for an earlier range.** If one is not added up yet,
      the next range is set aside with its own total, and its context takes more
      input. Whoever adds the missing total makes the ranges behind it ready.
    - **Equal keys share one value**, because the default frame ends at the last peer
      of the current row. A range therefore ends where a group of equal keys ends.
      About 15 comparisons find that place. A group longer than a range makes the
      range longer. If all keys are equal, one thread evaluates all rows as before.
    - **Results are the same to the last bit for any number of threads.** Integer and
      decimal sums are added in 256 bits, so neither the order of additions nor an
      overflow on the way matters. In 192 cases on 1, 2, 4 and 16 threads `avg`,
      `min`, `max` and `sum` had the same bits as on one thread before, with NaN,
      infinities and both zeros. `sum` and `avg` of floating-point numbers stay on
      one thread, since the order of additions decides their last bits.
    - `ROWS UNBOUNDED PRECEDING` used the evaluator for moving frames. It now takes
      the shorter path of the default frame. On one thread that saves 8% to 22% of
      the instructions of a query with `sum`, `avg` or `count(*)`. `count` of a column takes
      6% more. The default frame takes about 1% more, for adding up each range first.
    - No limit on memory that was enough before fails now, in 4 runs at each of 9 to 11
      limits for five shapes of input. A `sum` over 3M rows with a rank worked with
      125 MiB, where it needed 175.
    - 3,526 random queries agreed with DuckDB 2.0.1 on ranges of 7 to 9,000 rows,
      with ties from none to all rows, nulls, NaN and up to four functions.
    - **Still on one thread:** `first_value`, `last_value` and `stddev` over the
      default frame, frames that end before the current row, and totals over all rows
      such as `sum(x) OVER ()`. `percent_rank`, `cume_dist` and `ntile` need the number
      of all rows, so only their ranks run on all threads.

- **Less serial work in radix sorts (#197).** The 15M-row date and key
  sort took 40% and 48% less time in two series of seven randomized
  pairs against `a1a29ba1`. It won 13 of 14 pairs. The table gives median
  paired changes for SQL collection from SF 10 Parquet on shared Linux
  x86-64 (`-O2`, 16 pinned CPU threads, two I/O threads, 4 GiB per query).
  All results matched DuckDB by row count and digest.

  | Query | Wall time A / B | CPU time A / B | Peak working memory |
  | --- | ---: | ---: | ---: |
  | Order keys by date and key, 15M rows | −40.0% / −47.6% | −14.6% / −10.6% | 632 MiB |
  | Sum prices by customer with `OVER`, 15M rows | −14.4% / −6.7% | −1.9% / +2.3% | 690 MiB |
  | Rank customers by descending balance, 1.5M rows | −21.6% / −25.9% | −1.7% / −2.7% | 59 MiB |

  Workers build row positions as they encode the first word. The first
  slot of each batch fragment holds its source position and length until
  the worker fills it. Output and spill writers read the index directly.
  This avoids a serial 240 MB copy for 15M rows. Peak memory barely
  changed because the radix passes still need two buffers.

  Those two changes alone gave mixed results on the date and key sort
  (−6.2% and +2.9%). Finding the two key ranges still took most of the
  serial ordering time. Dense signed 32-bit and 64-bit columns now take
  their minimum and maximum in batches. The 32-bit path reuses the
  aggregate kernel. Columns with validity bitmaps keep the per-row check.
  In three separate profiles per build, median CPU in `Sort.Order` fell
  from 262 to 49 ms. Voluntary switches varied (+18% and −19% in the two
  unprofiled series). In one pair of traces, worker condition waits fell
  from 1,527 to 1,252 and mutex waits in `ThreadPool::Submit` from 218 to
  128. Stacks left 3,108 and 2,694 switches unclassified.

  The date and key sort took 11% less time on one thread (three pairs).
  At 16 threads, sorting by customer alone took 18% less time (seven
  pairs). A 12,503-row sort immediately afterwards took 3.54 and 3.50 ms.
  In isolation its paired time changed by −2.5% and +3.0%, while CPU
  rose 3–5%. All 22 TPC-H queries and the SIMD audit passed in four runs.
  Suite totals were inconclusive under load (6.21 to 8.33 s and 7.52 to
  6.88 s). Quiet-host and Apple Silicon measurements remain open.

- **Parallel radix ordering (#197).** On SF 10 Parquet, the full `orders`
  sort and both window queries finished faster in all 14 pairs. The table
  gives median wall times in milliseconds and median **paired** CPU changes
  for two independent series of seven randomized pairs against `c9f224bc`.
  Both used SQL collection on shared Linux x86-64, `-O2`, 16 pinned CPU
  threads, two I/O threads and a 4 GiB query budget. Every result matched
  the DuckDB reference by row count and digest.

  | Query | Series A (ms) | Series B (ms) | CPU A / B |
  | --- | ---: | ---: | ---: |
  | `o_orderkey` ordered by date and key, 15M rows | 1,828 → 892 | 1,859 → 745 | −0.6% / −4.5% |
  | `sum(o_totalprice) OVER (PARTITION BY o_custkey)`, 15M rows | 1,636 → 947 | 1,606 → 947 | +4.6% / +0.2% |
  | `rank() OVER (ORDER BY c_acctbal DESC)`, 1.5M rows | 149 → 90 | 147 → 83 | +0.9% / −0.8% |

  The full sort uses about 0.46 MiB more peak working memory (632 MiB
  total). Median voluntary context switches fell from 20,550 to 4,014
  and from 21,698 to 4,538. In a separate pair of context-switch traces,
  worker condition waits fell from 13,818 to 1,717 and mutex waits in
  `ThreadPool::Submit` from 2,575 to 305. Stacks left 2,689 and 1,398
  switches unclassified. Individual sort times ranged from 670 to 1,300 ms.

  On one thread the full sort fell from 2,089 to 1,863 ms (three pairs).
  At 16 threads sorting by customer alone fell from 1,251 to 485 ms
  (seven pairs). A 12,503-row sort immediately afterwards slowed from
  2.86 to 4.01 ms in those pairs. In isolation its medians went from
  4.29 to 4.24 and 4.36 to 4.02 ms. In three separate profiles after
  the large query the small sort ordered its keys serially. Median minor
  page faults rose from 29 to 609 and scan CPU from 1.39 to 1.89 ms. With glibc's
  mmap threshold fixed at 32 MiB both builds took about 4.3 ms. The
  cause is unresolved. The engine leaves allocator settings unchanged.

  All 22 TPC-H queries and the SIMD audit passed in each guard run. Suite
  totals moved in opposite directions under load (4.00 to 3.07 s, 3.59
  to 4.06 s). These are Linux screening results. Apple Silicon and
  quiet-host measurements remain open.

  Unlimited in-memory sorts skip the input index that `KeyOrder` would
  discard unless dictionary sorting needs it. Contexts process the first
  key word in slices of up to 65,536 rows. Prefix sums in source order
  preserve ties. If the histograms do
  not fit, ordering continues serially. Subtracting the minimum for digit
  selection reduced the balance sort from eight passes to three. Without
  it, `rank()` used 37–42% more CPU in two earlier series. Later words of
  tied runs, spill runs and the window calculations still run serially.

- Parallel sort materialization (`feature/parallel-sort-materialize`): `SortState`
  now materializes sorted 32,768-row output chunks in parallel across all
  available contexts (direct indexed slots for collection and a bounded ordered
  ring for streaming and internal channels, with per-worker `BudgetResource`
  scratch and automatic serial fallback on `ResourceLimit`). `MaterializeRows`
  resolves string offsets once into a scratch span array with 32-row prefetch
  tiles for both offsets and payloads (falling back to two-pass `MakeStrings`
  when budget is tight), prefetches fixed-width and decimal gathers in 32-row
  tiles, skips validity allocation and output zeroing when no input batch has
  nulls, and preserves 4- and 8-byte decimal storage when writing to streaming
  internal sinks (`Sort -> Window`, `Sort -> ParquetWrite`, `Sort -> Project`).
  Screen on a shared Linux x86-64 host, SF 10 Parquet, 16 CPU threads / 2 I/O
  threads, three alternating rounds of `87f67b8` and the branch (medians):
  - `orders` 15M rows, 2 string columns (`o_clerk`, `o_comment`) collect:
    4,119 to 1,644 ms (2.51x), voluntary context switches 13,444 to 4,430;
    stream: 3,848 to 1,685 ms (2.28x), voluntary context switches 23,653 to
    5,739; 1-thread control: 5,769 to 4,752 ms (1.21x).
  - `customer` 1.5M rows, 3 string columns: 575 to 186 ms (3.09x); 1-thread
    control: 877 to 715 ms (1.23x).
  - `orders` 15M rows, 4 fixed/decimal columns: 1,806 to 1,152 ms (1.57x);
    1-thread control: 2,426 to 2,362 ms (1.03x).
  - `orders` 15M rows, 1 int column (`ORDER BY o_orderdate, o_orderkey`):
    1,796 to 1,492 ms (1.20x), voluntary context switches 28,057 to 18,108.
  - `sum(o_totalprice) OVER (PARTITION BY o_custkey)` (15M rows): 2,087 to
    1,590 ms (1.31x), peak working memory 819 to 705 MiB (-114 MiB), voluntary
    context switches 111,579 to 98,124.
  - `rank() OVER (ORDER BY c_acctbal DESC)` (1.5M rows): 217 to 182 ms (1.20x),
    peak working memory 90 to 82 MiB.
  - TPC-H Q01-Q22 SF 10 (SQL, 16 threads): 22/22 passed, SIMD audit pass,
    total 2,612 to 2,622 ms (+0.38%).
  At that point sort ingest and `KeyOrder` ordering still ran on one context
  (about 1.2 s of the 1.49 s remaining on `orders`), and `Window` still ran on
  one context with `Cell`/`Pack`. Linux x86-64 screen only; no Apple Silicon or
  seven-block series run yet.

## Windows

- clang-cl (LLVM 23.1.6) with the MSVC runtime builds core, Parquet, the ADBC
  driver and the Python extension; setup is in
  [docs/development.md](development.md#windows). Windows x86-64 wheels shipped
  in `0.2.0` (#113), and the `Windows` and `Wheel candidates` workflows build
  and test native, Python and ADBC validation suites on `windows-2025` (x86-64).
- Checked on a Windows 11 ARM64 host: all 52 native tests pass natively and as
  an x86-64 build under emulation. Python tests need pyarrow, which has no
  Windows ARM64 wheels.
- Container growth differs from libstdc++: three Python memory-limit tests and
  one native join test need 3 to 35% more working memory on Windows and use
  measured Windows limits.
- Still open on Windows: standalone C++ SDK qualification and
  `QUIXOTE_TASK_TRACE` (the nested-schema accounting race in #122 was fixed by
  releasing query metadata before waking `Wait()` callers in #129).
  The SQL front end needs about 1.5 MiB of stack at its nesting limits, more
  than a default Windows thread (1 MiB) or macOS secondary thread (512 KiB)
  provides.

See [docs/user/benchmarks.md](user/benchmarks.md) for current TPC-H reference
numbers and reproduction steps, [docs/design/engine.md](design/engine.md) for
architecture contracts, and [docs/user/changelog.md](user/changelog.md) for
the release history.
