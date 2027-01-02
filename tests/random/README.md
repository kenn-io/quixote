---
type: Guide
title: "Random tests"
description: "Tables and statements at random, compared with a second way to the same answer."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-30T16:00:00Z" }
---

# Random tests

Each script here makes tables and statements at random and compares the answer of the engine with one that comes another way. They look for
what no written test has thought of: rows that get lost where threads divide the work, or at the end of a block, or when memory gets short.

They need an installed Quixote with Parquet, and `pyarrow`, `polars`, `numpy` and `adbc-driver-manager`. NumPy is not among the packages of the other tests, so
`requirements.txt` names it:

```console
$ uv pip install -r tests/random/requirements.txt
$ uv run --no-sync python tests/random/groupings.py --seed 7 --seconds 60
```

The last line counts the answers that were right. If one is not, the script prints the statement, the tables in words, what it expected and what it
got, and the command that tries this turn again alone, such as `--seed 7 --turn 144`. Then the exit code is 1. With many threads a fault does not have to
come back the first time.

**A second process watches each script.** If a statement takes longer than `--patience` seconds, 120 if nothing is said, or if the process crashes, it prints that
statement with the command that tries it again.

The nightly job runs each of them for some minutes, each night with another seed: the number of the run. The last line of each script has it, and so
has the command in a report. Whoever adds a script adds it to that job.

`types_of_parameters.py` has a second part that the nightly job leaves out, because it needs another version of Quixote. It looks for statements that run there and
fail here:

```console
$ uv run --no-sync python tests/random/types_of_parameters.py --part before --before ../before/.venv/bin/python --seconds 300
```

A version from before #1796 runs about one statement in 8,000 that fails since then. #1804 says which.

| Script | What it compares |
|---|---|
| `tables_brought_along.py` | A PyArrow table or a Polars frame that a statement brings along, with the same table registered in the session. Columns of all types, chunks of all lengths, 1 to 32 threads |
| `groupings.py` | Groupings with NumPy, 1 to 96 threads. `--part keys` has whole numbers of all kinds and filters that pass many rows in one part of the table and few in another. `--part merges` has 4,000 to 70,000 groups, and aggregates that hold memory. `--part statistics` has filters over Parquet files whose statistics rule out most rows |
| `different_values.py` | `count(DISTINCT x)` with NumPy, 1 to 16 threads. `--part by_keys` has numbers and texts of all lengths, random, in turn, rising, or few at first and then many, without a key and by one or two. `--part side_by_side` has up to 60 such counts in one statement, with little memory, and very long texts that come late |
| `joins_with_a_range.py` | Joins with a key and a range, such as "the quotes in the 5 minutes before each trade", with NumPy, which looks at every pair. `--long 300000` is for an engine that does not do that itself ([#1223](https://github.com/kenn-io/quixote/issues/1223)) |

`trial.py` has what they share, and `columns.py` makes columns of numbers and texts that NumPy can group and join by. Random programs in Sancho are in [`tests/sancho_slow`](../sancho_slow/README.md).

## Do they notice a fault?

A random test that finds nothing proves nothing, unless it finds a fault that somebody has planted. **Whoever adds a script or a fast way to the engine
plants one,** in a local build that is thrown away. The first twelve were tried on December 30, 2026, one at a time. Each was found within a minute, but the seventh,
which needs one or two, and the one in `Prepare`, which needs about three. The others are of January 2, 2027, and were found within a minute, too, or within three for
the one in `LongTextWaits`. That one, the one from #1878 and the five from the work on #1796 are real ones:

| Planted in | Fault | Found by |
|---|---|---|
| `src/interchange/table_scan.cc`, `ReadRows` | The last part of a large batch begins at row 0 of the batch | `tables_brought_along.py` |
| there, `Context::Drop` | The columns that are read late stay those of the part before | the same, and then the process ends |
| there, `State::Next` | The last part is never read | the same |
| there, `State::Next` | All parts of a few rows say that they are the first | the same, because it does not end |
| there, `State::Hydrate` | If a filter drops one row, it is given out as if all had passed | the same |
| there, `State::At` | The offset of a slice counts only for columns without NULLs | the same |
| `src/grouping.cc`, `MergeDistinctRange` | The last counter of a range is left out when two threads merge theirs | `groupings.py`, with keys without gaps |
| `src/radix_group.cc`, `FlushLocalGroupState` | The first group of each later piece is lost on the way to the partitions | `groupings.py`, with many groups |
| `src/distinct_parts.cc`, `Flush` | The rows that wait for the last partition are forgotten at the end | `different_values.py --part by_keys` |
| there, `Keep` | If a block is full, the wrong rows go to the next one | the same |
| `src/short_texts.h`, `Find` | Short texts are equal if their first eight letters are | the same |
| #1878 at 5dee1c993 | If few keys become many, some pairs of large numbers count twice | the same, in about half of the runs of a minute |
| `src/pipeline.cc`, `LongTextWaits` | After a write that gives no memory back, a long text waits for the next one, for ever (#1806 before 706e57d72) | `different_values.py --part side_by_side` |
| `src/pair_filter.cc`, `SetRow` | A NULL counts as the number that lies in memory below it | `joins_with_a_range.py` |
| `src/join_range.cc`, `Prepare` | A NULL at the end of a range counts as the smallest number of the type | `joins_with_a_range.py` |
| `src/join.cc`, `JoinState::Invoke` | A block of rows that is too large for a lookup is searched all the same | the same, and then the process ends |
| `src/number_ops.cc`, `FloatLess` | NaN is not greater than all numbers | the same |
| `src/sql/planner.cc`, `CombineSetOp` | A guessed type that fits by chance is not written down | `types_of_parameters.py` |
| `src/sql/decorrelate.cc`, `RecordParamIndex` | The first guess stays, also if a later one says more | the same |
| there, `map_entries` | A parameter that is a whole map counts as one of its entries | the same, with `--part before` |
| there, `CastTo` | A cast decides what is known of a parameter already | the same, with `--part before` |
| `src/sql/planner.cc`, `PlanForTypesAs` | `len($1)` makes a text of a parameter that is a list in another place | the same, with `--part before` |
