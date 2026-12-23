# Would each engine's authors call this fair?

Before we publish a comparison, someone has to look at it as the other engines'
authors would. This is a summary of that review, for the sweep that begins on
22 December 2026. An AI model took the place of each engine's authors in turn, and we
checked its points. No real author of another engine has looked at it yet. If you are one
and disagree with something here, [please tell us](https://github.com/kenn-io/quixote/issues).

## The rule

It is the same for every engine, Quixote included. An engine runs with its default
settings. We change a setting only if that makes the engine faster over a whole suite,
TPC-H or ClickBench, and we show both totals. No engine may reuse the result of a query,
whole or in part. Every engine runs in its newest stable release of 20 December 2026.

`benchmarks/engines.py` on `main` has the settings. Totals below are for 64 threads on one
socket of an AMD EPYC 7763 server and our published (`v1`) files, unless a line says otherwise.

## DuckDB 2.0.1

| What its authors could ask | What we did |
| --- | --- |
| Keep the footers of Parquet files in memory | On. TPC-H SF 100 takes 18.6 s, from 24.4 s; ClickBench 9.1 s, from 9.4 s. |
| `preserve_insertion_order = false` | Tried once: no difference (18.64 s and 18.65 s; 9.10 s and 9.09 s). |
| `pin_threads = 'off'`, because we bind the process to cores | Tried once: no difference. |
| Cache file contents in the process (`cache_local_files`) | Tried once: slower on both suites (24.1 s and 9.5 s). The files are in the page cache already. |
| Our Python call copies the result once more | True, and too small to measure here. The largest result has 27,840 rows. |
| Is our script slower than DuckDB's own client? | No more than 2.3%. |

## ClickHouse 26.12.2 and chDB 4.5.1

| What their authors could ask | What we did |
| --- | --- |
| Sizes of earlier joins | ClickHouse remembers them and plans the next run with them. That helps TPC-H SF 100 on the server: ClickHouse takes 30.1 s, from 31.5 s, and chDB 53.1 s, from 56.0 s. On the mini-PC chDB takes 383 s, from 410 s. On the laptop it is 2% slower with it. One setting counts for all machines, so it stays on for both. |
| `use_query_condition_cache` | Off for both. It keeps which parts of a file passed a filter, and that is a part of a result. |
| ClickBench columns are nullable in our files | `schema_inference_make_columns_nullable = 0`, tried once with 26.11.1: slower (8.9 s, from 7.4 s). |
| Compile expressions at once and not during the timed runs | Tried once with 26.11.1: no difference (7.43 s and 7.37 s). |
| `max_parsing_threads` equal to the threads of the run | Tried once with 26.11.1 at 8 threads: no difference (24.1 s and 24.0 s). |
| Over plain files ClickHouse has few statistics to order joins with | True. We run the SQL of TPC-H as it is for every engine, and do not reorder it for one. |
| chDB is not `clickhouse-local` | They differ in version and build, so each has its own row. |

## DataFusion 56.0.0

| What its authors could ask | What we did |
| --- | --- |
| Filter pushdown and a larger footer cache | On for both suites. TPC-H SF 100 takes 26.9 s, from 43.5 s; ClickBench 10.8 s, from 12.5 s. With 55.0.0, pushdown did not help TPC-H. |
| `reorder_filters` | Tried once with 55.0.0: slower on both suites. |
| A larger cache for file statistics | Tried once with 55.0.0: no difference beyond 2%. |
| A memory limit on a small machine | On the mini-PC with 28 GB, 20 GB made Q21 fail and nothing faster. |
| Tell it that the files are sorted | No engine gets hints about the data. For the same reason Quixote's main rows do not declare primary keys. |

## Polars 2.2.0

It runs TPC-H only, with plans that we wrote by hand in its Python API. Quixote's own plans
are also written by hand, by people who know Quixote better than Polars. Someone who knows
Polars well could probably improve ours, and we would be glad about it. Polars has no
command-line client to compare our script with, and it computes decimals with 128 bits.

## Quixote

- **Opened scans.** The main row registers tables as opened scans, which keep their footers,
  as DuckDB's metadata cache does. The row with plain paths shows the default.
- **Primary keys.** Quixote plans some queries better if a program declares them, and does
  not check them. The main rows declare none. One separate line does.
- **I/O threads.** Next to its N worker threads Quixote starts up to 8 threads that read
  files. They run on the same N cores.
- **UTF-8.** DuckDB checks that all strings in a file are valid UTF-8. Quixote 0.5.1 does not,
  which saves it some work. Later versions check dictionaries.
- **Memory limits.** Version 0.5.1 ran with 8 GiB for a query on TPC-H and 16 GiB on ClickBench,
  set by us. No query needed that much.

## What we have not answered

- **Small row groups.** Our TPC-H files have 65,536 rows in a row group, so `lineitem` at SF 100
  has about 9,000 of them. That costs every engine time for footers, unless it keeps them. We
  have not measured files with larger row groups.
- **Page indexes.** Our files have none. An engine that can skip pages with them does not
  get the chance.
- **Settings together.** We tried most settings one at a time, once, on one machine.

The first look at these settings, with the raw files, is in
[`investigations/2026-12-22-how-we-measure`](../investigations/2026-12-22-how-we-measure/README.md).
