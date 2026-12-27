# The queries of db-benchmark on our own data

[db-benchmark](https://duckdblabs.github.io/db-benchmark/) ("database-like ops benchmark") was
started by H2O.ai and is kept by DuckDB Labs. It asks ten questions about one table and five about
four tables that are joined. Everything is in memory, so it shows what grouping and joining cost
without reading files.

We ask the same questions. The generator, the SQL and the scripts here are our own, and so are the
rules. **Our numbers cannot be compared with those of its page.**

## Data

`generate.py` makes the tables. Each value follows from its column and its row number alone, so the
same call gives the same rows on every machine.

**Grouping.** One table `g`:

| Column | Values |
| --- | --- |
| `id1`, `id2` | texts, K different ones |
| `id3` | texts, rows / K different ones |
| `id4`, `id5` | integers from 1 to K |
| `id6` | integers from 1 to rows / K |
| `v1`, `v2` | integers from 1 to 5 and from 1 to 15 |
| `v3` | fractions from 0 to 100 with six digits |

**Joins.** A table `x` and three others: `small` with a millionth of its rows, `medium` with a
thousandth, and `big` with as many. Of the keys of `x`, 90 % are in the other table, and of the other
table's keys 90 % are in `x`. Each key is there as an integer and as a text.

There are eight sets for each number of rows:

| Name for ten million rows | |
| --- | --- |
| `grouping-1e7-k100`, `-k10`, `-k2` | K = 100, 10 and 2 |
| `grouping-1e7-k100-nulls5` | NULL for 5 % of the different keys, and for 5 % of the values |
| `grouping-1e7-k100-sorted` | sorted by all six keys |
| `join-1e7`, `join-1e7-nulls5`, `join-1e7-sorted` | the same for joins. Only `x` has NULLs. |

## Run it

Make the data, and ask every engine in three rounds. The first round also checks all answers:

```sh
uv run --no-project benchmarks/dbops/generate.py --out-dir /dev/shm/dbops --rows 1e7
uv run --no-sync python benchmarks/dbops/suite.py --data-dir /dev/shm/dbops --rows 1e7 \
  --out-dir build/dbops-results --threads 8 --rounds 3
```

The tables are then in `build/dbops-results/tables.md`. The folder with the data should be in memory
too, because the answers go there while they are checked. ClickHouse needs its own client;
[Query measurements](../README.md) says how to get it, and how to make `build/duckdb-dev` for a
development build of DuckDB. Add `duckdb-dev` to `--engines` for a row with that one.

One engine and one data set, with the check:

```sh
uv run --no-sync python benchmarks/dbops/bench_quixote.py \
  --data-dir /dev/shm/dbops/grouping-1e7-k100 --threads 8 --answers /dev/shm/answers --out quixote-8t.json
uv run --no-sync python benchmarks/dbops/check.py \
  --data-dir /dev/shm/dbops/grouping-1e7-k100 --answers /dev/shm/answers
```

The scripts of the other engines take the same options. All but the one for ClickHouse run with
`uv run --no-project`.

`check.py` lets DuckDB answer each query again and compares. DuckDB's own answers count as checked
when another engine agrees with them.

## What we do as the original does

- Loading is not part of the time of a query. The report has it as a number of its own.
- An engine keeps the whole answer in memory. DuckDB, chDB and ClickHouse write it into a table, and Quixote,
  DataFusion and Polars keep it as they made it. The joins have about as many rows in the answer as
  in `x`, so fetching them in one common format would mostly measure the conversion.
- The report has the first run of each query and the later ones.

## What we do differently

- **Data.** The original loads CSV files. We load Parquet files.
- **Runs.** It shows the first and the second run. We compare the median of the runs after the first,
  as in our warm sessions, and show the first run beside it.
- **Types.** It lets each engine choose. Here every engine gets the same plain types first. With
  `--types own` it gets those that its makers chose for db-benchmark, and we compare with the faster of
  the two: ENUM for texts with few values in DuckDB, LowCardinality in chDB and ClickHouse, Categorical in Polars,
  dictionaries in DataFusion. We leave out one choice, 32-bit fractions for `v3` in DuckDB, because
  they cannot hold its digits.
- **The same function for all.** For the standard deviation, some scripts of the original use the
  formula for a sample and others the one for a whole population. We use the one for a sample
  everywhere, and an exact median.
- **Tables in memory.** Polars reads a mapped file in the original, and chDB uses MergeTree tables,
  which are files. Here all tables are in memory. The scripts of chDB and ClickHouse have
  `--storage merge-tree` for comparison.

## A billion rows

The original also has 1e9 rows. The table for grouping then takes about 60 GB in memory. The largest
join has two tables of that size, and an answer of roughly 100 GB. We do not run it.
