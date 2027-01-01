---
type: Explanation
title: "Lance table support"
description: "How the optional scan of Lance 2.2 and 2.3 tables works, and the exploration that led to it."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-24T17:10:15Z" }
---

# Lance table support

Status of 1 January 2027: a read-only scan is built as an optional component. It is
not in the default build, and it pins Lance 16.0.0-rc.4 until the final release is
out. The [first section](#how-the-scan-works) describes it. The sections after it are the exploration of 24 December that
led to it. Their numbers come from a prototype on a workstation that was busy with
other work, so they say nothing exact about the scan of today.

## How the scan works

- **Two parts.** `rust/quixote_lance` is a crate of about 400 lines over
  `lance-table-runtime`. It becomes the shared library `libquixote_lance`, which
  shows only the 14 functions of `src/lance/quixote_lance.h`. `src/lance` loads it
  when the first table is opened, and checks that both have the same version of the
  interface. So a program can have Lance and Vortex, although each brings the runtime of Rust.
- **Rows without the deleted ones.** The position of a row is its number among the
  rows that are left. Lance can read ranges and fetch rows by that number. So the
  engine never sees a deleted row, needs no mask for them, and knows the exact
  number of rows from metadata.
- **Filter first.** Lance takes no conditions. The scan reads the columns of the
  condition, tests them with the engine's own code, and then reads the outputs:
  - row by row, if at most one row in eight of its part passes
  - as a whole range, if more pass
  - all columns at once, while more than a quarter of the rows pass
- **Work by bytes.** A context takes about 4 MB of rows at a time, but 1,024 to
  131,072 rows and never more than the rest of a fragment. How large a row is comes
  from the batches that the query has read so far, as texts and lists have no size in the schema.
- **Threads.** Each reader drives a Tokio runtime on the thread that calls it. Up to
  four more threads wait for its files. The pool of Lance for large dictionaries has at most
  eight threads for the process.
- **Memory.** Batches of Lance are charged while the scan holds them, and what the query keeps
  is copied into its budget. The cache of a table has at most 64 MB, or a sixteenth
  of the memory limit of the session. It is charged to the query as long as there is room. What Lance
  allocates while it decodes a batch is not counted. When several threads
  need the same page at the same moment, `moka`, the cache crate of Lance, can lose about
  300 bytes. In a test that provokes it, that was 5 bytes for each query.
- **Errors.** An unsupported column fails only if it is selected. Damaged files fail the
  query with the name of the table. If the table says format 2.3, the error adds that a
  preview version may have written it.

The scan does not share its plan with Vortex, as the exploration proposed. More than half
of that plan passes conditions on to Vortex, keeps its string views and checks
the order of keys. Lance has none of that. Both share the import of columns
(`src/interchange/file_columns.h`), the charge for a held batch, and the code for small decimals.

Left for later: measurements on a quiet machine, filters from joins before the fetch,
lengths of texts without the texts, and columns handed on without a copy.

## Recommendation

Build a read-only scan as an optional component, once Lance 16 is final. Leave
out writing, and leave the default wheel as it is.

- **It works today.** About 200 lines of Rust over Lance's own table crate read
  tables in format 2.2 and stable 2.3 through C. Quixote's Vortex scan ran on top
  of them with about 100 added lines and returned the same answers as Parquet.
- **It pays for wide rows fetched by position.** `SELECT * ... ORDER BY k LIMIT
  1000` took 7 ms on a table with long texts, against 27 ms from Parquet. On
  ClickBench it took 26 ms against 38 ms.
- **It rarely pays for full scans.** Parquet was clearly faster on numbers and on
  ClickBench's URLs. Lance files are 1.2 to 2.1 times as large as Parquet with the
  writer's defaults.
- **Most Lance tables hold vectors.** Quixote refused them when this was written. The
  import of fixed-size lists comes before the scan, see [the decisions](#decisions-of-27-december-2026).

The main risk is the crate that the prototype uses, `lance-table-runtime`.
Version 15.0.0 is its only release on crates.io, and I found no promise that its
interface stays stable. If it changes, we stay on the pinned version until we have
adapted our 200 lines. If it disappears, the fallback is the `lance` crate, which
brings about 600 crates with it, among them DataFusion.

## Which library

I wrote 19 columns of different types with Lance 16.0.0-rc.3 in stable 2.3 and
compared every value after reading.

| Route | Stable 2.3 | What it brings |
| --- | --- | --- |
| lance-c 0.2.1 as released, on Lance 15.0.0 | 16 of 19 columns fail | shared library of 340 MB |
| lance-c 0.2.1 built against Lance 16.0.0-rc.3 | all correct | about 600 crates, two small source fixes |
| Our own layer on `lance-table-runtime` 16.0.0-rc.3 | all correct | about 300 crates, shared library of 43 MB |

lance-c also starts one Tokio pool for the process, with a worker for each CPU.
Only an environment variable changes that. In our own layer each call drives Tokio
on the thread that makes it.

Upkeep is the same as for Vortex. We pin one Lance release, its commit, a
`Cargo.lock` and one Rust version (1.98.1 today), and an upgrade reruns all tests.
We own the C header, so no foreign header can change under us.

### Two formats are called 2.3

Lance 15 could already write files marked 2.3, in a layout that changed before the
format became stable. Lance 16 fails on most of them, and Lance 15 fails on most
stable ones. In my tests both always reported an error and never returned wrong
values.

I found no mark in the files that tells them apart, and the footer is the same. The
table's metadata names the Lance version that wrote the latest table version, but
older fragments may come from another one. So the scan should read what it can. If
decoding a 2.3 file fails, the error should say that a preview version of Lance
may have written it.

## How it fits the scan contract

A Lance table is a list of fragments. A row's address is its fragment and its
physical offset there. Quixote's position is the number of physical rows in earlier
fragments plus that offset. It costs one prefix sum when the table is opened, and
it stays valid for one table version.

| Requirement | Result |
| --- | --- |
| Several contexts claim ranges | 16 threads with shuffled claims gave the right rows in order |
| Fetch by position | right across fragments, with deleted and appended rows |
| Cancel | stops between batches; a dropped read released all its Rust memory |
| First error | a truncated file fails the query and names the cause |
| Own threads | mostly, see below |

### What leaves our threads

- **File reads.** Lance reads cached data on the calling thread. It opens files and
  reads the rest on an I/O thread of its own.
- **Large dictionaries.** Lance decompresses dictionaries of 16 KiB or more, and
  those of sparse 2.3 pages, in a separate pool with a thread for almost every CPU.

For numbers and short, mostly unique strings, 99 % of the CPU time stayed on the
calling thread. For ClickBench's
URLs and titles in 2.3, 18 % ran in Lance's pool, on up to 28 threads. Lance lets us
cap the pool once per process. With one thread there, the same scan took 315 ms
instead of 90 ms, so a cap needs care. Eight threads were as fast as 32.

This breaks the rule that we set for Vortex, that a format brings no second worker
pool. It needs either an exception with a small cap, or a change in Lance.

### Memory

One thread held about 1 MB of Rust memory while it read numbers in batches of 8,192
rows, and 9 to 18 MB for URLs and titles. Memory that the zstd library allocates is
not included.

The cache for page metadata matters more. Its default limit is 1 GiB, and four
ClickBench columns left 545 MB in memory. A scan must set a much smaller limit and charge it
to the budget. A small limit has a price, because Lance then decompresses
dictionaries again.

We can count Rust's allocations in our layer. A single shared counter made 32
threads use seven times the CPU, so the counters have to be per thread. Lance also
offers a memory budget for reads, which I have not tried.

## Measurements

One build of Quixote with the flags of the wheel, from the pull request that
fetches the rows of a top-K on all threads (#614), ran every query on 32 threads.
The formats alternated within each of five rounds, and all answers agreed. Times are
medians in milliseconds of warm sessions with the files in the page cache. The Vortex
scan passed its filters to the library, and the Lance prototype did not.

The machine has 128 hardware threads and a load of about 20 to 35 while this ran. **A quiet
machine has to confirm all of this.** Differences below about 20 % mean nothing here.

### Late fetch: `SELECT * ... ORDER BY k LIMIT n`

With a pause of 20 ms before each query. Lance and Vortex fetched in pieces of 64
rows, see [below](#what-the-scan-needs).

| Table | n | Parquet | Vortex 0.93 | Lance 2.2 | Lance 2.3 |
| --- | ---: | ---: | ---: | ---: | ---: |
| TPC-H `lineitem`, SF 10, 16 columns | 10 | **18** | 51 | 50 | 38 |
| | 100 | **49** | 133 | 70 | 54 |
| | 1,000 | 135 | 220 | 77 | **59** |
| ClickBench, a tenth, 105 columns | 10 | 24 | 36 | **15** | **15** |
| | 100 | 33 | 61 | **20** | **20** |
| | 1,000 | 38 | 45 | **26** | **26** |
| Long texts, 300,000 rows | 10 | 7.2 | 6.7 | 2.9 | **2.8** |
| | 100 | 14 | 10 | 3.9 | **3.8** |
| | 1,000 | 27 | 11 | 7.1 | **6.6** |

Parquet wins small limits on `lineitem` because its statistics shorten the first
pass over the sort key. The Lance prototype has no such shortcut.

With the files dropped from the page cache, in three rounds, 1,000 rows took 268 ms from Parquet and
108 ms from Lance 2.3 on `lineitem`, 73 and 46 ms on ClickBench, and 35 and 9 ms on
the texts.

### Full scans and filters

Without a pause. With one, the order of the formats was the same.

| Query | Parquet | Vortex 0.93 | Lance 2.2 | Lance 2.3 |
| --- | ---: | ---: | ---: | ---: |
| `lineitem`, 7 number columns | **44** | 120 | 95 | 75 |
| `lineitem`, comments | 117 | 125 | 111 | 107 |
| ClickBench, `URL` and `Title` | 75 | **47** | 114 | 131 |
| Texts, `body` | 22 | 40 | 103 | 99 |
| TPC-H Q6 | 27 | 25 | 35 | 27 |
| `URL LIKE '%google%'` | 35 | **29** | 107 | 119 |
| All columns for one `l_orderkey` | 7.8 | **3.9** | 518 | 523 |
| All columns for one `l_partkey` | **28** | 108 | 247 | 234 |

Two of these rows show gaps in the prototype and say little about the format:

- **`body`** has only five ranges of 65,536 rows, so 32 threads had little to share.
  With 2,048 rows for each range, Lance 2.3 took 8 ms. I did not try that with Vortex.
- **The two lookups** decode all 16 columns of every row. Reading only the key took
  12 to 16 ms, and ten rows by position took 5 ms. I expect about 20 ms from a scan
  that filters first and then fetches. That is not built.

### Reading into Arrow, and file sizes

Five columns of `lineitem` took 38 ms through our layer on 32 threads, 170 ms with
PyArrow from Parquet, and 1,058 ms with lance-c on Lance 16. PyArrow and lance-c also
built one table from the batches, and our layer did not, so this shows only the order
of magnitude.

| Table, sizes in MB | Parquet with zstd | Vortex 0.93 | Lance 2.2 | Lance 2.3 |
| --- | ---: | ---: | ---: | ---: |
| `lineitem`, SF 10 | 1,572 | 1,826 | 3,262 | 1,937 |
| `orders`, SF 10 | 390 | 513 | 750 | 458 |
| ClickBench, a tenth | 1,103 | 1,223 | 2,321 | 2,113 |

These are the writers' defaults. Lance can compress more on request, which I did not
measure.

## What the scan needs

1. **Filter first, then fetch the other columns by position.** Without it, selective
   filters are slower than on Parquet by a factor of 8 to 67.
2. **Ranges by bytes.** A fixed number of rows is too coarse for wide rows.
3. **Small pieces for a fetch.** With pieces of 64 rows, 1,000 rows of `lineitem` took
   59 ms, and with today's 2,048 rows 103 ms. Vortex gains as well: 362 ms became
   220 ms on `lineitem`, and 93 ms became 47 ms on ClickBench. That change is worth
   making for Vortex alone.
4. **Deleted rows as a mask.** Lance can return deleted rows and list them separately.
   The scan can then remove them before the first condition runs, as proposed for
   Parquet in #617. I read this in the source and have not run it. The prototype lets
   Lance drop them, which also gave right results.
5. **A limit for the cache and for the dictionary pool,** both set by us.

## What a Lance table means for users

**Right from the first day:** the latest version or a given one, deleted rows,
appended fragments, and columns that a later change stored in files of their own. I
tested deleted rows and appended fragments. The rest still needs tests, and so do
tables after compaction.

**Refused with a clear error:** tables with features that the pinned Lance does not
know (Lance refuses those itself), blob columns, tags and branches, and remote paths.

| Type | Today |
| --- | --- |
| Integers, floats, `decimal128`, strings, binary, dates, times, timestamps, durations, lists, structs, maps | read, values equal |
| `string_view`, dictionaries, `float16`, fixed-size binary | read as string, float and binary |
| Fixed-size lists (vectors) | read as lists, with the import that comes first |
| `decimal32`, `decimal64`, `decimal256`, null | refused, naming the column |

Blob columns are untested. A refused column does not block the others.

**Writing can wait.** The prototype wrote `lineitem` in 12 s with Lance's own writer,
so it is possible. But an append or overwrite is a commit to a table with versions, and
that belongs with the work on outside catalogs. People who write Lance tables today
have tools for it.

## Build and packaging

- A clean build of the layer took 2 min 10 s with 16 jobs and 1.5 GB of disk. The
  toolchain and downloaded sources took another 1.3 GB, part of that for lance-c.
- The static archive has 243 MB, against 155 MB for Vortex.
- **Lance and Vortex cannot both be linked statically into one program.** Both archives
  bring Rust's runtime, and the linker stops at the symbol `rust_eh_personality`. They
  also share 281 zstd symbols. One of them has to be a shared library that shows only
  its own C functions, or both have to come from one Rust build.
- All licenses are permissive. Two crates have uncommon ones, `tiny-keccak` (CC0) and
  `xxhash-rust` (Boost).

I would build Lance as a shared library that Quixote loads when a Lance table is
opened. That solves the conflict with Vortex, and it allows a separate package such as
`quixote-lance` later. The default wheel gets neither Rust nor more bytes. Start with a
source build, as for Vortex, and decide on a package when somebody asks for it.

## What to share with Vortex

This was the proposal. [What was built](#how-the-scan-works) shares less.

The Vortex scan needed almost no change, because it touches its library in few places.
`scan_plan.cc`, more than half of the scan code, needed only a switch for pushdown.
What it needs from a format is small:

- open a source with its columns and exact row count
- read a range of rows, or rows at given positions, as an Arrow stream

`ffi.cc`, `pushdown.cc` and `file_sink.cc` belong to Vortex. When the second format
arrives, move the plan into a shared folder behind those two operations. I would not
move anything before that.

## Decisions of 27 December 2026

1. **Fixed-size lists come first.** They come in as lists, without a copy of the values. Results and written
   files have lists too, so the size is lost until a type of our own keeps it.
2. **Lance may keep its pool for dictionaries,** with a cap of about eight threads.
3. **Lance becomes a shared library** that Quixote loads when a Lance table is opened. How to ship one package
   with Lance and Vortex in it is a question of its own.

With the import of fixed-size lists, the prototype on `main` of 27 December gave the same answers as Parquet
for a table with two vector columns, in 2.2 and 2.3: all rows, filters, a filter on a vector's element, a top-K
and a grouping by a vector.

**For the Lance project, not asked yet:** a way to run dictionary work on the calling
thread, a promise for the interface of `lance-table-runtime`, and a clear error for
files from the preview of 2.3.

**To measure on a quiet machine:** both tables above with 1, 16 and 64 threads, first
runs, SF 100, all of ClickBench, and a filter that fetches by position.
