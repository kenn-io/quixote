---
type: Guide
title: "Benchmarks"
description: "How fast Quixote is on TPC-H and ClickBench, beside other engines."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-28T18:30:00Z" }
---

# Benchmarks

We time Quixote and other engines on the 22 queries of TPC-H and the 43 queries of ClickBench. All of them read the same Parquet files, and every
answer is checked. [Benchmark details](benchmarks-details.md) has every number, setting and rule.

![Total time on the server with 64 threads: TPC-H SF 100 and ClickBench, for each engine and set of files](assets/totals-on-the-server-light.svg#only-light)
![Total time on the server with 64 threads: TPC-H SF 100 and ClickBench, for each engine and set of files](assets/totals-on-the-server-dark.svg#only-dark)

`v1` and `v2` are the same rows. `v2` uses the newer encodings of Parquet, and most programs write files like `v1` today.

## TPC-H

On one 64-core socket of an AMD EPYC 7763, DuckDB 2.0.1 takes <!-- benchmarks: ratio tpch-100/epyc-7763/warm-session/v1 64 duckdb-metadata-cache quixote-sql-open -->1.93 times as long as<!-- /benchmarks --> Quixote on the `v1` files, and its development
build <!-- benchmarks: ratio tpch-100/epyc-7763/warm-session/v1 64 duckdb-dev-metadata-cache quixote-sql-open -->1.72 times as long as<!-- /benchmarks --> Quixote. [All tables](benchmarks-details.md#tpc-h-sf-100-on-a-server), also for a
[mini-PC](benchmarks-details.md#tpc-h-on-a-mini-pc) and a [laptop](benchmarks-details.md#tpc-h-on-a-laptop).

## ClickBench

![ClickBench: how much less time the faster one of Quixote and ClickHouse takes, on three machines](assets/clickbench-by-machine-light.svg#only-light)
![ClickBench: how much less time the faster one of Quixote and ClickHouse takes, on three machines](assets/clickbench-by-machine-dark.svg#only-dark)

ClickHouse is ahead with 16 threads and fewer on the server, and on the laptop. If each query runs in a new process, the two are about even on the server.
These are not the official ClickBench files, so do not compare the times with the public table. [All tables](benchmarks-details.md#clickbench-on-a-server).

## Corrections

**22 December 2026: our DuckDB times were too high.** This page said that Quixote SQL was 2.32 times as fast as DuckDB on TPC-H SF 100, and
gave 30.15 s for DuckDB 2.0.1. Our script made DuckDB plan every query twice, so it read the footers of the files twice. We also had not
turned on DuckDB's cache for these footers, and did not say so. A reader's advice in
[#357](https://github.com/kenn-io/quixote/issues/357) led us to both. We [withdrew the numbers](https://github.com/kenn-io/quixote/pull/404)
on the same day.

With the corrected script DuckDB takes <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 duckdb -->24.20 s<!-- /benchmarks --> with its default
settings, <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 duckdb-metadata-cache -->18.58 s<!-- /benchmarks --> with the cache, and <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v2 64 duckdb-metadata-cache -->13.65 s<!-- /benchmarks --> on the `v2` files. All other engines were measured
again as well. Since then our script is compared with [each engine's own client](benchmarks-details.md#settings) before we publish a time.

## Run it yourself

With [uv](https://docs.astral.sh/uv/), CMake 3.28 or later, Ninja and a C++20 compiler, three commands
give you a first comparison in a few minutes:

```sh
git clone https://github.com/kenn-io/quixote.git
cd quixote
uv run benchmarks/tpch/run.py --scale 1 --threads 8
```

The script builds Quixote as we do for our measurements, makes the Parquet files with DuckDB, checks every answer and
writes the times of a warm session to `build/tpch-results/sf1/summary.md`.

[Repeat our measurements](https://github.com/kenn-io/quixote/blob/main/benchmarks/README.md#repeat-our-measurements)
has every step for all tables: both conditions, both sets of files, all engines and ClickBench.
