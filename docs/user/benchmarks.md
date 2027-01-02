---
type: Guide
title: "Benchmarks"
description: "How fast Quixote is on TPC-H and ClickBench, beside other engines."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-28T18:30:00Z" }
---

# Benchmarks

We time Quixote and other engines on the 22 queries of TPC-H and the 43 queries of ClickBench. All of them read the same Parquet files from
memory, and we check every answer. The charts show warm sessions, where each query has run once before.

These are the versions of Quixote on this page. We measure a machine again when it is free, and every table and chart names the version.

| Machine | TPC-H | ClickBench |
| --- | --- | --- |
| Server | 0.8.0 | 0.8.0, and 0.6.0 in first runs |
| Mini-PC | 0.8.0, and 0.6.0 at SF 100 | 0.8.0 |
| Laptop | 0.7.2 | 0.7.2 |

The other engines are in their newest releases of 29 December 2026, or of the 27th beside Quixote 0.6.0.

**Later releases changed little here.** On the laptop, 0.7.2 takes less time than 0.6.0 for TPC-H on V1 files, because
[0.7.0 unpacks Zstd faster on a Mac](changelog.md#faster-070). On the server, 0.8.0 takes a few percent less time than 0.6.0 for ClickBench with every number
of threads, and DuckDB takes as long as before. Most other totals changed by a few percent, and so did those of engines whose version is the same
as before, so we do not call that a gain. What [0.7.1](changelog.md#faster-071), [0.7.2](changelog.md#faster-072), [0.8.0](changelog.md#faster-080),
[0.9.0](changelog.md#faster-090) and [0.10.0](changelog.md#faster-0100) make faster
are mostly tables in memory, the first queries of a program, joins with a range, distinct counts, views over many files and queries with a spill directory.

![Total time on the server with 64 threads, on TPC-H SF 100 and on ClickBench, for each engine and both sets of files](assets/totals-on-the-server-light.svg#only-light)
![Total time on the server with 64 threads, on TPC-H SF 100 and on ClickBench, for each engine and both sets of files](assets/totals-on-the-server-dark.svg#only-dark)

V1 and V2 files hold the same rows. V2 uses the newer encodings of Parquet. Most programs still write files like V1.

## TPC-H

Quixote SQL has the lowest total on all three machines, with every number of threads we measured. On the laptop the gap is smaller.

![TPC-H: total time of Quixote SQL and of the next fastest engine, on three machines and with 8 to 64 threads on the server](assets/tpch-next-fastest-light.svg#only-light)
![TPC-H: total time of Quixote SQL and of the next fastest engine, on three machines and with 8 to 64 threads on the server](assets/tpch-next-fastest-dark.svg#only-dark)

With 64 threads on the server, DuckDB 2.0.1 takes <!-- benchmarks: factor tpch-100/epyc-7763/warm-session/v1 64 duckdb-metadata-cache quixote-sql-open -->2.01<!-- /benchmarks --> times as long as Quixote SQL on V1 files and <!-- benchmarks: factor tpch-100/epyc-7763/warm-session/v2 64 duckdb-metadata-cache quixote-sql-open -->2.45<!-- /benchmarks --> times on V2 files. The development
build of DuckDB 2.1 takes <!-- benchmarks: factor tpch-100/epyc-7763/warm-session/v1 64 duckdb-dev-metadata-cache quixote-sql-open -->1.80<!-- /benchmarks --> and <!-- benchmarks: factor tpch-100/epyc-7763/warm-session/v2 64 duckdb-dev-metadata-cache quixote-sql-open -->2.00<!-- /benchmarks --> times as long. These are not audited TPC-H results.

All tables: [server](benchmarks-details.md#tpc-h-sf-100-on-a-server), [mini-PC](benchmarks-details.md#tpc-h-on-a-mini-pc),
[laptop](benchmarks-details.md#tpc-h-on-a-laptop).

## ClickBench

Here it is close, and who is ahead depends on the machine and the number of threads.

![ClickBench: how much less time the faster one of Quixote and ClickHouse takes, on three machines](assets/clickbench-by-machine-light.svg#only-light)
![ClickBench: how much less time the faster one of Quixote and ClickHouse takes, on three machines](assets/clickbench-by-machine-dark.svg#only-dark)

ClickHouse is ahead on the laptop. In a warm session with the V1 files it takes <!-- benchmarks: time clickbench/m5max/warm-session/v1 18 clickhouse-local -->5.44 s<!-- /benchmarks --> there, and Quixote SQL <!-- benchmarks: time clickbench/m5max/warm-session/v1 18 quixote-sql-open -->6.21 s<!-- /benchmarks -->.
On the server, ClickHouse is ahead with 8 threads. With 16 the two are about even, and with 32 and 64 Quixote is ahead. If each query runs in a
new process, they are about even with 64 threads, too. DuckDB and DataFusion take longer than both on every machine.

Even where Quixote has the lower total, on the server with 64 threads, ClickHouse is the fastest engine at <!-- benchmarks: wins clickbench/epyc-7763/warm-session/v1 64 clickhouse-local -->9<!-- /benchmarks --> of the 43 queries on V1 files. [Which ones](benchmarks-details.md#clickbench-on-a-server).

These are not the official ClickBench files, so do not compare times with the public table.

All tables: [server](benchmarks-details.md#clickbench-on-a-server), [mini-PC](benchmarks-details.md#clickbench-on-a-mini-pc),
[laptop](benchmarks-details.md#clickbench-on-a-laptop).

## What else to know

- **First runs.** With a new process for each query, DuckDB 2.0.1 takes <!-- benchmarks: ratio tpch-100/epyc-7763/first-run/v1 64 duckdb-metadata-cache quixote-sql-open -->2.40 times as long as<!-- /benchmarks --> Quixote SQL on TPC-H (server, V1). [More](benchmarks-details.md#what-a-first-run-adds).
- **Settings.** Engines run with their defaults. We change one only if the whole suite gets faster. No engine may reuse a result.
  [All settings](benchmarks-details.md#settings).
- **Builds.** Quixote is the package from PyPI. Only the times of 0.6.0 on the server and the mini-PC are from a build of our own, within 3% of the package on the server.
- **Help us.** If you know a better setting for an engine, please [open an issue](https://github.com/kenn-io/quixote/issues).

<!-- Keep the heading "Corrections" in every later version: the README of 0.6.0 on PyPI links to it, and that text cannot change any more. -->

## Corrections

**22 December 2026: our DuckDB times were too high.** This page said that Quixote SQL was 2.32 times as fast as DuckDB on TPC-H SF 100, and
gave 30.15 s for DuckDB 2.0.1. Our script made DuckDB plan every query twice. We also had not turned on
DuckDB's cache for footers, and did not say so. A reader's advice in
[#357](https://github.com/kenn-io/quixote/issues/357) led us to both, and we [withdrew the numbers](https://github.com/kenn-io/quixote/pull/404).

With the corrected script DuckDB takes <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 duckdb -->24.33 s<!-- /benchmarks --> with its default
settings, <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 duckdb-metadata-cache -->18.69 s<!-- /benchmarks --> with the cache, and <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v2 64 duckdb-metadata-cache -->13.55 s<!-- /benchmarks --> on the V2 files. We now compare our script with [each engine's own client](benchmarks-details.md#settings) before we publish a time.

## Run it yourself

With [uv](https://docs.astral.sh/uv/), CMake 3.28 or later, Ninja and a C++20 compiler:

```sh
git clone https://github.com/kenn-io/quixote.git
cd quixote
uv run benchmarks/tpch/run.py --scale 1 --threads 8
```

It checks every answer and writes the times to `build/tpch-results/sf1/summary.md`.

[Repeat our measurements](https://github.com/kenn-io/quixote/blob/main/benchmarks/README.md#repeat-our-measurements)
has every step.
