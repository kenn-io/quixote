---
type: Reference
title: "How we benchmark"
description: "What we measure, how, and what must be true before we publish a benchmark number."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T20:10:00Z" }
---

# How we benchmark

This is how we measure Quixote and other engines, and what must be true before we publish a
number. It is for us, and for anyone who wants to repeat our work or find a mistake in it.
If you find one, please [open an issue](https://github.com/kenn-io/quixote/issues). The
advice in [#357](https://github.com/kenn-io/quixote/issues/357) has already changed it twice.

## Two conditions

A query can be fast because the engine is fast, or because the engine has seen the files
before. So we measure two conditions and never put their times into the same table.

| | First run | Warm session |
| --- | --- | --- |
| Process | A new one for every query | One for the whole suite. `clickhouse-local` is the exception: it starts one for each query. |
| Connection | A new one for every query | One for the whole suite |
| Before the timer starts | The library is loaded and the engine has started. It knows no table yet. | Each query has run once, untimed. |
| What we time | Registering the tables, and then the query. We record both and show the sum. | The query |
| Runs in each round | 3 processes for each query | 3 runs for each query |

The clock of the first run starts before the tables are registered, because engines read the
footers of Parquet files at different moments: some when you register a file, some when you
query it. The sum is fair to both. Starting the process and importing the library are not in
the time. A first run fails if Python loads a module while the clock runs, because a package can
do that with its first result. Every engine registers only the tables that the query uses, so that none pays for
files that the query does not need.

**Interruptions.** Our mini-PC has other work, which comes first and stops a benchmark at any moment.
`clickhouse-local` then goes on with its next query later, because it starts a process for each query
anyway. All other engines start their session again. We tried going on for them too, with a new
process for each query of TPC-H SF 10. DuckDB and DataFusion then took 3% less time, more than their
rounds differ, and one query of chDB took more than twice as long.

**Not measured: cold storage.** In both conditions the files are in the page cache of the
operating system. Reading them from a disk first would mostly measure the disk.

### What the difference means

The first run is slower than the warm session, and not only because of metadata. It also
pays for fresh memory, for starting threads and for loading code. These numbers help to tell
the causes apart:

- DuckDB with and without its cache for footers, in both conditions.
- Quixote with file paths, whose footers it reads for every query, and with opened scans,
  whose footers it keeps. Also in both conditions.
- The time for planning, where an engine reports it.
- How often each engine opens a file and reads a footer. We count that with `strace` in a
  separate run without a timer.

## Engines and versions

We measure DuckDB, ClickHouse, DataFusion and Polars beside Quixote. Until 0.6.0 we also
measured chDB, which is almost the same engine as ClickHouse. Before a set of
measurements we choose a day. Every engine runs in the newest stable release that was out by
then, and no version changes until the set is complete. A development build of DuckDB's next
release has rows of its own beside the release, marked as what it is: many of its changes concern
what we measure. Quixote runs twice: the last release and one commit of `main`, so you can read
before and after. A set for a new release can have that release alone.

If a machine is not free for a new set, the page can keep its results of the set before, or
those of its first runs. Every
table and chart with them names the older version, and we compare no time of one set with a time
of the other.

We use the Python packages, because that is what most people install. That is the rule for Quixote,
too: a set measures the wheels as our workflow builds them for PyPI, and no build of our own.
The sets since 0.7.0 do that. In the one for 0.6.0 only the laptop did, and the other machines had a build of our own.
ClickHouse runs as
`clickhouse-local`. All engines run the same SQL, except Polars: it runs only TPC-H, with
queries written by hand. Quixote's own hand-written plans for TPC-H have a separate row.

### How each engine is built

A package has to run on many processors. Some projects build it for older ones and choose faster code when the program runs, and
others ask for a newer processor. We read the build files of December 2026 and looked at the instructions in the x86-64 packages
that we measure:

| Engine | Built for | Chosen when it runs |
| --- | --- | --- |
| Quixote | any x86-64 processor | AVX2 in its own inner loops |
| DuckDB 2.0.1 and its development build | AVX2 (`x86-64-v3`) | |
| ClickHouse 26.12 | AVX2 (`x86-64-v3`) | AVX-512 in some functions |
| Polars 2.2.0 | AVX2 | AVX-512 in some functions |
| DataFusion 56.0.0 | any x86-64 processor | AVX2 and AVX-512 in a few libraries that it uses |

On a Mac with Apple Silicon, DuckDB is built for the M1.

We also built two of them ourselves for the processor of our server. DuckDB's development version was within 1% of its package.
DataFusion took 4 to 6% less time, which changes no engine's place in a table.
[Both comparisons](https://github.com/kenn-io/quixote/tree/benchmark-data/investigations/2026-12-28-engine-builds).

For 0.6.0, the server and the mini-PC had builds of our own: GCC 15.2 with `-O2 -DNDEBUG`. The package on PyPI had GCC 14.2 with
`-O3 -DNDEBUG` on Linux. On our server the two were within 3% of each other in total, in warm sessions at 64 threads.

### Settings

One rule holds for every engine, Quixote included:

> Every engine runs with its default settings. We change a setting only if that makes the
> engine faster over the whole suite, and we show both totals. No engine may reuse the
> result of a query, whole or in part.

- One setting counts for all machines. If machines disagree, the setting with the better
  times over all of them wins.
- The whole suite decides, not a single query.
- An engine may remember what it learned about the files, such as footers, row counts or the
  sizes of earlier joins. The page says what each one keeps.
- We tell no engine the primary keys. Quixote can use them, so one separate line shows what
  they change.

Every change of a setting has a reason and a number in a review that the page links to.

### Is our script fair?

A script of ours can slow an engine down. So we run the same queries through DuckDB's and
DataFusion's own clients and compare. If our script is more than 5% slower, or more than 5%
faster, we find out why before we publish. If we know the cause and it is not our script, the
page shows both numbers and the cause. That is the case for DataFusion: its client and its
Python package contain different versions of a memory allocator. `clickhouse-local` is
ClickHouse's own client. Polars has none, and we compare no client with a development build.

## Files

Both suites run on Parquet files with Zstandard compression.

- **TPC-H** with scale factors 1, 10 and 100. DuckDB generated the data. This is not an
  audited TPC-H result.
- **ClickBench**, about 100 million rows in 100 files, with its 43 queries unchanged.

Each suite has two sets of files with the same rows in the same order:

- **`v1`**: Parquet V1 encodings. DuckDB wrote the files for TPC-H, and PyArrow those for
  ClickBench.
- **`v2`**: rewritten with Parquet V2 encodings by a development version of DuckDB 2.1.

For ClickBench the two sets differ in more than their encodings, because PyArrow writes many
small pages and DuckDB writes large ones. A third set, V1 written by DuckDB, shows how much
of a difference that alone makes.

## Machines

| | Server | Mini-PC | Laptop |
| --- | --- | --- | --- |
| Processor | AMD EPYC 7763, one of two sockets | AMD Ryzen AI 9 HX 370 | Apple M5 Max |
| Cores we use | 64, also 32, 16 and 8 | 12 (4 fast and 8 compact) | 18 (6 fast and 12 others) |
| Memory | 251 GiB on that socket | 28 GiB | 128 GiB |
| Clock | `schedutil`, 1.5 to 3.5 GHz | `amd-pstate`, `balance_performance`, up to 5.2 GHz | set by macOS |

We leave the clock as the system set it, for every engine. On Linux each engine gets as many
threads as cores, is bound to these cores and uses the memory beside them. macOS cannot bind
a program to cores.

On the mini-PC the files of scale factor 100 nearly fill the memory. Before each suite, the tool
therefore drops the files of the others from memory and reads the ones it needs. An engine that
needs much memory itself still reads some of them from the disk again. We record that.

## Rounds

A round is one pass over a suite with every engine. Rounds are hours apart and run the
engines in another order, so that a slow hour does not always meet the same engine. The
release and the commit of `main` can have rounds of their own, before or after those of the
other engines, because that commit is often chosen last.

- The warm session runs at every thread count: at least three rounds with the highest of a
  machine, and two with the others.
- What a first run adds is mostly fixed work, which weighs most at the highest thread count. So
  we measure it only there, with three rounds.
- If two rounds of an engine differ by more than 5%, it gets another one. We keep all of
  them and leave none out.
- The time of a query is the median over all timed runs of all rounds. For the first run these
  are the processes of all rounds. The total is the sum of these medians.
- We call two totals equal if they differ by less than the rounds of either engine do.

## A quiet machine

Other programs must not use more than half a processor on the socket that we measure.

- Before every few queries the tool checks the load. If others use more, it waits.
- During every query it records how much they used. If it was more than half a processor on
  average over any 20 seconds, the result is set aside and measured again. The same happens if it
  was more than one whole processor beside a single query. Other programs can also make a short
  query faster, because they keep the processors awake.
- A shared lock file keeps our own benchmarks apart. We copy no files while a machine
  measures.

A laptop is never that quiet. There the other programs together may use two and a half cores,
and nothing runs while somebody works on it. Its speed also changes with its temperature. So
the page says how far its rounds are apart, which is how far to trust a total. We measure it with
all its cores only, because somebody works on it during the day.

## Is a difference of 1 to 3% real?

This is about two versions of Quixote, for example before and after a change. Two builds of the
same source differ by up to 3% on TPC-H if only the addresses of their code differ. So a small
difference can be luck, even if it comes back in every round. More rounds with the same two
builds only measure that luck more exactly.

To find out:

1. Build each version three or four times, and move its code a little each time. One line at
   the end of `src/interchange/array.cc` does that, with another number for each build:
   `asm(".section .text.shift,\"axR\",@progbits\n.skip 1088, 0x90\n.text");`. Use
   1088, 2240 and 3392, which spread the code over a page of 4096 bytes. In a file that is
   linked later, the line leaves the code before it where it was. Without the `R` the linker
   drops the bytes, because nothing uses them. Compare the addresses with `nm`, to be sure.
   On a Mac the line is `asm(".text\n.no_dead_strip _QxPad\n_QxPad:\n.skip 1088, 0x90\n.text");`.
2. Run all builds in turns, in a new order every round, for 9 to 12 rounds. Four or five
   queries are enough.
3. Compare the mean over the builds of one version with the mean over those of the other, in
   processor cycles if you can. How far the builds of one version lie apart tells you how far
   to trust the difference.

Count instructions too, with one thread. Then the count is exact, and more instructions are
more work. With many threads it varies, because the order in which threads meet changes how much
each of them groups. Equal instructions do not prove that nothing changed: lines that a query
never runs can still make the compiler arrange a busy function worse. One change ran 0.3% more
instructions and needed 1.6 to 4% more cycles, until its new lines moved into a function of
their own.

The bot that comments on pull requests (`benchmarks/tpch/pr_smoke.py`) starts with one build of
each version. If a total moves by more than its limit, or a query does so in most rounds, it
makes three more builds of each and judges by the mean over all of them.

Large tables do not show what every query costs, however small it is. So the bot first runs
`benchmarks/small_queries.py` with both builds in turns: five queries over 1,000 rows, planning
and running apart, with one thread and with eight. A verdict needs a change of more than 2%.
Builds of the same source differed by less than 1%. Two things would make that far more:

- **Fast and slow cores.** One of these queries takes about a tenth of a millisecond or less, all of it
  on one kind of core or on the other. So they all get cores of one kind.
- **A processor that speeds up.** Ours gets 40% faster after about ten seconds of work. So the bot
  compares the two builds within each round, not their medians over all rounds.

## Answers and failures

DuckDB writes a reference answer for every query. Each engine must match it, decimals exactly
and floating-point numbers within 0.001%. In a first run we check the answer that was timed.
In a warm session we check the one of the untimed run. A wrong answer is a failure.

If an engine cannot run a query, we record the query and the error and go on with its next one. The
table shows the failure and the times of the other queries, and gives that engine no total. To compare it
with the others, the table per query has a second total, over the queries that every engine ran.

## From a run to the page

1. The suites in `benchmarks/` measure one condition on one machine. They can stop and go on.
2. Every result names its condition, the versions, settings, files, commit, exact command,
   cores, clock and the load of other programs.
3. All result files go to the branch
   [`benchmark-data`](https://github.com/kenn-io/quixote/tree/benchmark-data), as they are.
   Nobody edits them.
4. Every table, ratio and chart of the page comes from these files. Nobody types a number.

A set counts only if it is complete. If an engine, a query, a round, a comparison with an
engine's client or the check of an answer is missing, there is no page. A result without a
condition does not count, and no table of times shows both conditions.

A page can start with one machine. It is complete for that machine, and the script writes on
the page which others are not ready yet. The engines' own clients run only on our Linux machines,
so a comparison with them may come from a machine whose times are not on the page yet.

The tools refuse what breaks these rules, so that nobody has to remember them:

- `benchmarks/whole_set.py` says what a set needs, and measures all of it with one command.
- `scripts/publish_benchmarks.py` writes the page from a set. It finds every round itself, so
  nobody can leave one out silently, and it stops if something is missing, wrong or mixed.
- The documentation build fails if a number on the page differs from the results.

Some rounds of the other engines are older than the names of the two conditions. They count
only if a list on `benchmark-data` has their checksum. For each of them the list says how
it was measured and what we know about the load of the machine.

## When we publish a mistake

It has happened. Our page said that Quixote SQL was 2.32 times as fast as DuckDB on TPC-H.
That was unfair, because our script made DuckDB plan every query twice. We found it when we
followed a reader's advice, and [withdrew the numbers](https://github.com/kenn-io/quixote/pull/404).

1. We say so at the top of the page on the same day, and take the wrong numbers down. We do
   not wait for the new ones.
2. An issue says what was wrong, since when, which numbers it touched, and who found it.
3. We change the tools so that the same mistake stops them, with a test.
4. We measure every table again that the mistake could have touched. We never replace a
   single number.
5. The page keeps a list of corrections: the date, the mistake, and the old and the new
   numbers. The old result files stay on `benchmark-data`, marked as wrong.
6. We answer the person who found it.

## Run it yourself

[Repeat our measurements](../benchmarks/README.md#repeat-our-measurements) has the commands, from
an empty directory to a comparison of your numbers with ours. We have followed them ourselves in a new clone.
