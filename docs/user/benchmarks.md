---
type: Guide
title: "Benchmarks"
description: "Compare analytical benchmark workloads and reproduce their measurements."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-16T14:12:57Z" }
---

# Benchmarks

We time two local Parquet workloads across Quixote, Polars, DuckDB, Apache
DataFusion, and chDB (embedded ClickHouse): all 22 TPC-H queries and all 43
ClickBench queries. Before timing any query, the harness checks each engine's
answer against a DuckDB reference result.

For a comparison of file formats within Quixote 0.5.0 (`faa130c`), see
[Parquet and Vortex](vortex.md#parquet-and-vortex). On 64 EPYC cores, Quixote
SQL finishes TPC-H SF 100 in **13.09 s** on Parquet and **12.28 s** on Vortex,
and ClickBench in **9.59 s** on Parquet and **9.68 s** on Vortex.

The engine comparisons below use Quixote 0.5.0 (`faa130c`, `-O2 -g0 -DNDEBUG`).
On 64 cores of an AMD EPYC 7763 server, Quixote SQL finishes all 22 TPC-H SF 100
queries in **13.01 s** (1.8 GiB peak memory inside an 8 GiB per-query budget):
2.32x faster than DuckDB 2.0.1 (30.15 s), 4.00x faster than DataFusion 55.0
(52.11 s), 4.15x faster than chDB 4.5.1 (54.04 s), and faster than Polars 2.2.0
hand-written plans (15.92 s). Hand-written Quixote plans finish the same 22
queries in **10.71 s** (1.4 GiB peak memory).

On ClickBench (100M rows, 100 Parquet files, 43 queries), Quixote SQL finishes
in **8.24 s** on an 18-core Apple M5 Max (beating DataFusion at 10.40 s, DuckDB
at 10.65 s, and chDB at 17.83 s), **25.95 s** on a 12-core AMD Ryzen AI 9 HX 370
mini-PC (beating DuckDB at 29.53 s, chDB at 30.72 s, and DataFusion at 52.94 s),
and **9.64 s** on 64 EPYC cores (beating DuckDB at 9.65 s and DataFusion at
12.74 s, behind chDB at 8.10 s; Quixote beats DuckDB and DataFusion at every
measured thread count from 8 through 64 cores, while chDB leads on EPYC).

## TPC-H SF 100 at a glance (64 cores)

23 GiB of Zstd Parquet (`lineitem` has 600 million rows) on one 64-core AMD
EPYC 7763 socket (512 GiB server), warm page cache, median of 3 runs. Every row
passes all 22 queries verified against DuckDB reference answers.

<div class="qx-chart" markdown>
![TPC-H SF 100 total time at 64 cores comparing unmodified SQL engines (Quixote SQL 13.01 s, DuckDB 30.15 s, DataFusion 52.11 s, chDB 54.04 s) and hand-written plans (Quixote plans 10.71 s, Polars plans 15.92 s)](assets/tpch-sf100-64c-summary-light.svg#only-light)
![TPC-H SF 100 total time at 64 cores comparing unmodified SQL engines (Quixote SQL 13.01 s, DuckDB 30.15 s, DataFusion 52.11 s, chDB 54.04 s) and hand-written plans (Quixote plans 10.71 s, Polars plans 15.92 s)](assets/tpch-sf100-64c-summary-dark.svg#only-dark)
</div>

| Engine | Input | Total (22 queries) | Peak working mem |
| --- | --- | ---: | ---: |
| **Quixote** | SQL | **13.01 s** | 1.8 GiB |
| **DuckDB 2.0.1** | SQL | 30.15 s | - |
| **DataFusion 55.0** | SQL | 52.11 s | - |
| **chDB 4.5.1** | SQL | 54.04 s | - |
| **Quixote** | Plans | **10.71 s** | 1.4 GiB |
| **Polars 2.2.0** | Plans | 15.92 s | - |

All six rows come from quiet-machine `suite.py` runs on the same host and
dataset hash with recorded CPU pinning and report hashes (both Quixote plans and
Quixote SQL ran with a 16 GiB runtime limit and an 8 GiB per-query budget;
Polars, DuckDB, DataFusion, and chDB used default server memory).

**Why hand-written plans and SQL are separate rows.**
[Quixote](https://github.com/kenn-io/quixote/tree/main/benchmarks/tpch) runs
fixed hand-written physical plans that choose the join order, hash-join build
sides, filter placement, and subquery decorrelation ahead of time and pay no
SQL parse or optimization cost.
[Polars](https://github.com/kenn-io/quixote/blob/main/benchmarks/tpch/bench_polars.py)
runs hand-written `LazyFrame` queries that also specify the join order and
subquery structure in Python, while Polars' lazy optimizer (projection and
predicate pushdown, common subplan elimination, and engine selection) still
runs inside every timed `.collect(engine="auto")` call. DuckDB, DataFusion,
[chDB](https://github.com/kenn-io/quixote/blob/main/benchmarks/tpch/bench_chdb.py),
and Quixote's SQL frontend take unmodified SQL and plan every query themselves
from scratch. Closing the remaining 1.21x gap between Quixote's SQL planner and
its hand-written plans is tracked in
[#119](https://github.com/kenn-io/quixote/issues/119)
([help close it](contribute.md)).

These numbers are an informal engineering benchmark, not an audited TPC-H
result.

## Hand-written plans vs. SQL (SF 100, 64 cores)

<div class="qx-chart" markdown>
![TPC-H SF 100 per-query latency at 64 cores for Q01 through Q22 comparing Quixote hand-written plans, Quixote SQL, and DuckDB 2.0.1 SQL](assets/tpch-sf100-64c-queries-light.svg#only-light)
![TPC-H SF 100 per-query latency at 64 cores for Q01 through Q22 comparing Quixote hand-written plans, Quixote SQL, and DuckDB 2.0.1 SQL](assets/tpch-sf100-64c-queries-dark.svg#only-dark)
</div>

Both Quixote columns come from the same quiet-machine `suite.py` sweep at
Quixote 0.5.0 (`faa130c`) on the 64-core EPYC server with the default 16 GiB
runtime / 8 GiB per-query budget (no query spills):

- **20 of 22 queries run within 1.5x of the hand-written plans.** Five queries
  (Q02, Q04, Q13, Q14, and Q22) run faster through SQL than through the
  hand-written plans, and the largest remaining gaps are Q18 (2.0x) and Q21
  (2.0x).
- **Against SQL engines:** Quixote SQL beats DuckDB 2.0.1, DataFusion 55.0,
  and chDB 4.5.1 on all 22 queries.
- **Against Polars 2.2.0 plans:** Quixote plans lead on 17 of 22 queries
  (10.71 s vs. 15.92 s), and Quixote SQL leads on 14 of 22 queries (13.01 s vs.
  15.92 s).

Median seconds per query (lower is better), with Quixote SQL's peak working
memory per query.

| Query | Qx plans | Polars plans | Qx SQL | SQL/plans | SQL peak | DuckDB | DataFusion | chDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 0.52 s | 1.92 s | 0.54 s | 1.0x | 131 MiB | 1.21 s | 1.53 s | 2.33 s |
| Q02 | 0.19 s | 0.14 s | 0.14 s | 0.8x | 241 MiB | 0.31 s | 0.60 s | 0.45 s |
| Q03 | 0.52 s | 0.78 s | 0.62 s | 1.2x | 781 MiB | 1.49 s | 1.83 s | 2.09 s |
| Q04 | 0.51 s | 0.50 s | 0.41 s | 0.8x | 381 MiB | 1.10 s | 0.96 s | 1.54 s |
| Q05 | 0.64 s | 0.82 s | 0.78 s | 1.2x | 445 MiB | 1.55 s | 3.01 s | 8.03 s |
| Q06 | 0.28 s | 0.35 s | 0.31 s | 1.1x | 83 MiB | 0.89 s | 0.81 s | 1.26 s |
| Q07 | 0.62 s | 0.82 s | 0.84 s | 1.4x | 626 MiB | 1.51 s | 4.00 s | 2.23 s |
| Q08 | 0.77 s | 0.94 s | 0.94 s | 1.2x | 537 MiB | 1.81 s | 3.32 s | 2.22 s |
| Q09 | 1.00 s | 1.53 s | 1.18 s | 1.2x | 1.8 GiB | 2.79 s | 5.24 s | 3.89 s |
| Q10 | 0.59 s | 0.67 s | 0.63 s | 1.1x | 730 MiB | 1.65 s | 2.83 s | 2.28 s |
| Q11 | 0.09 s | 0.10 s | 0.11 s | 1.2x | 357 MiB | 0.23 s | 0.55 s | 0.37 s |
| Q12 | 0.38 s | 0.46 s | 0.43 s | 1.1x | 163 MiB | 1.07 s | 1.23 s | 1.95 s |
| Q13 | 0.51 s | 0.75 s | 0.46 s | 0.9x | 482 MiB | 1.27 s | 1.37 s | 1.78 s |
| Q14 | 0.62 s | 0.55 s | 0.58 s | 0.9x | 468 MiB | 1.16 s | 1.24 s | 1.40 s |
| Q15 | 0.44 s | 0.55 s | 0.53 s | 1.2x | 268 MiB | 1.08 s | 1.81 s | 2.75 s |
| Q16 | 0.12 s | 0.19 s | 0.13 s | 1.1x | 415 MiB | 0.27 s | 0.36 s | 0.34 s |
| Q17 | 0.57 s | 0.48 s | 0.64 s | 1.1x | 137 MiB | 1.87 s | 4.71 s | 2.32 s |
| Q18 | 0.33 s | 1.72 s | 0.67 s | 2.0x | 165 MiB | 2.55 s | 6.42 s | 2.75 s |
| Q19 | 0.47 s | 0.51 s | 0.52 s | 1.1x | 246 MiB | 1.18 s | 1.27 s | 1.79 s |
| Q20 | 0.50 s | 0.62 s | 0.67 s | 1.4x | 301 MiB | 1.29 s | 1.91 s | 1.96 s |
| Q21 | 0.87 s | 1.33 s | 1.71 s | 2.0x | 917 MiB | 3.53 s | 6.38 s | 9.89 s |
| Q22 | 0.17 s | 0.17 s | 0.16 s | 1.0x | 314 MiB | 0.34 s | 0.72 s | 0.44 s |
| **Total** | **10.71 s** | **15.92 s** | **13.01 s** | **1.2x** | **1.8 GiB** | **30.15 s** | **52.11 s** | **54.04 s** |

## Core scaling from 1 to 64 cores (SF 100)

<div class="qx-chart" markdown>
![TPC-H SF 100 total time from 1 to 64 cores for Quixote plans and Polars plans vs Quixote SQL, DuckDB 2.0.1, DataFusion 55.0.0, and chDB 4.5.1](assets/tpch-sf100-scaling-light.svg#only-light)
![TPC-H SF 100 total time from 1 to 64 cores for Quixote plans and Polars plans vs Quixote SQL, DuckDB 2.0.1, DataFusion 55.0.0, and chDB 4.5.1](assets/tpch-sf100-scaling-dark.svg#only-dark)
</div>

Total median time for all 22 TPC-H queries at SF 100, pinned to 1 through 64
physical cores on one AMD EPYC 7763 socket.

| Cores | Qx plans | Qx SQL | Polars plans | DuckDB | DataFusion | chDB | Plans peak | SQL peak |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | **10.71 s** | **13.01 s** | 15.92 s | 30.15 s | 52.11 s | 54.04 s | 1.4 GiB | 1.8 GiB |
| 32 | **14.99 s** | **17.40 s** | 22.83 s | 37.69 s | 57.26 s | 68.97 s | 1.3 GiB | 1.7 GiB |
| 16 | **26.48 s** | **29.12 s** | 41.58 s | 58.30 s | 91.49 s | 109.00 s | 1.3 GiB | 1.7 GiB |
| 8 | **48.45 s** | **52.83 s** | 78.21 s | 98.98 s | 160.86 s | 192.93 s | 1.3 GiB | 1.7 GiB |
| 4 | **94.47 s** | **101.62 s** | 147.45 s | 179.84 s | 283.60 s | 366.17 s | 1.2 GiB | 1.6 GiB |
| 2 | **186.16 s** | **198.79 s** | 282.10 s | 343.63 s | timed out (90 min) | 700.87 s | 1.2 GiB | 1.6 GiB |
| 1 | **367.96 s** | **393.61 s** | 543.98 s | 648.16 s | not run | timed out (90 min) | 1.7 GiB | 2.0 GiB |

Quixote plans scale 13.9x from 1 to 16 cores and 34.3x to 64 cores (Polars
plans reach 34.2x). Quixote SQL scales 13.5x to 16 cores and 30.3x to 64 cores
(DuckDB reaches 21.5x), beating DuckDB, DataFusion, chDB, and Polars plans at
every core count from 1 through 64. Scaling flattens above 32 cores; open work
is tracked in [#120](https://github.com/kenn-io/quixote/issues/120) and
[#121](https://github.com/kenn-io/quixote/issues/121). DataFusion timed out at
2 cores after 90 minutes (its Q18 stalls at low thread counts), so we skipped
its 1-core run; chDB timed out at 1 core after 90 minutes on Q21.

## ClickBench (100M rows, 43 queries)

ClickBench tests high-cardinality grouping, string search, regular expressions,
and wide scans on the 99,997,497-row web analytics `hits` table split into 100
typed Zstd Parquet files (12 GiB on disk). Every engine runs identical
unmodified SQL and is verified on all 43 queries (`Q00` to `Q42`) against
DuckDB reference answers before timing.

<div class="qx-chart" markdown>
![ClickBench total time across AMD EPYC 7763 (64 cores), Apple M5 Max (18 cores), and AMD Ryzen AI 9 HX 370 (12 cores) for Quixote SQL, DuckDB 2.0.1, DataFusion 55.0, and chDB 4.5.1](assets/clickbench-summary-light.svg#only-light)
![ClickBench total time across AMD EPYC 7763 (64 cores), Apple M5 Max (18 cores), and AMD Ryzen AI 9 HX 370 (12 cores) for Quixote SQL, DuckDB 2.0.1, DataFusion 55.0, and chDB 4.5.1](assets/clickbench-summary-dark.svg#only-dark)
</div>

| Machine | Threads | Quixote SQL | DuckDB 2.0.1 | DataFusion 55.0 | chDB 4.5.1 | Quixote peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Apple M5 Max** (18 cores, 128 GiB) | 18 | **8.24 s** | 10.65 s | 10.40 s | 17.83 s | 4.6 GiB |
| **Apple M5 Max** (18 cores, 128 GiB) | 8 | **14.39 s** | 18.09 s | 18.76 s | 17.19 s | 4.5 GiB |
| **Linux server** (AMD EPYC 7763, 64 cores) | 64 | 9.64 s | 9.65 s | 12.74 s | **8.10 s** | 7.3 GiB |
| **Linux server** (AMD EPYC 7763, 64 cores) | 32 | 11.99 s | 12.57 s | 16.39 s | **9.45 s** | 5.0 GiB |
| **Linux server** (AMD EPYC 7763, 64 cores) | 16 | 18.24 s | 21.41 s | 25.89 s | **14.67 s** | 4.6 GiB |
| **Linux server** (AMD EPYC 7763, 64 cores) | 8 | 30.90 s | 40.79 s | 47.77 s | **26.06 s** | 4.5 GiB |
| **Linux mini-PC** (Ryzen AI 9 HX 370, 12 cores) | 12 | **25.95 s** | 29.53 s | 52.94 s | 30.72 s | 4.5 GiB |
| **Linux mini-PC** (Ryzen AI 9 HX 370, 12 cores) | 8 | **27.87 s** | 32.77 s | 54.72 s | 30.62 s | 4.5 GiB |

<div class="qx-chart" markdown>
![ClickBench total time from 8 to 64 cores on AMD EPYC 7763 for Quixote SQL, DuckDB 2.0.1, DataFusion 55.0, and chDB 4.5.1](assets/clickbench-scaling-light.svg#only-light)
![ClickBench total time from 8 to 64 cores on AMD EPYC 7763 for Quixote SQL, DuckDB 2.0.1, DataFusion 55.0, and chDB 4.5.1](assets/clickbench-scaling-dark.svg#only-dark)
</div>

On Apple M5 Max (18 and 8 threads) and the 12-core Linux mini-PC (12 and 8
cores), Quixote SQL finishes faster than DuckDB, DataFusion, and chDB with zero
disk spilling inside its 16 GiB per-query budget. On Apple M5 Max at 18 threads,
Quixote SQL leads chDB on 27 of 43 queries (and chDB spends 7.47 s on `Q28`'s
regular expression on Arm, compared to 0.86 s in Quixote and 0.67 s in chDB on
x86-64). On the 64-core EPYC server, chDB leads at every thread count (8.10 s at
64 cores and 9.45 s at 32 cores), while Quixote SQL beats DuckDB and DataFusion
at every measured thread count from 8 through 64 cores (9.64 s vs. DuckDB's
9.65 s and DataFusion's 12.74 s at 64 cores). High-cardinality string `GROUP BY`
and `COUNT(DISTINCT)` queries (`Q16` to `Q18`, `Q32` to `Q34`) remain the main
gap to chDB above 32 cores.

<details markdown="1">
<summary>Per-query ClickBench breakdown (Q00 to Q42, EPYC 64 cores and Apple M5 Max 18 cores)</summary>

Median time per query across 3 runs (43/43 verified).

| Query | EPYC Qx SQL | EPYC DuckDB | EPYC DataFusion | EPYC chDB | EPYC Qx peak | M5 Max Qx SQL | M5 Max DuckDB | M5 Max DataFusion | M5 Max chDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q00 | 18 ms | 47 ms | 2 ms | 33 ms | 0 MiB | 9 ms | 15 ms | 2 ms | 36 ms |
| Q01 | 25 ms | 45 ms | 37 ms | 34 ms | 13 MiB | 18 ms | 15 ms | 8 ms | 20 ms |
| Q02 | 31 ms | 45 ms | 39 ms | 41 ms | 15 MiB | 26 ms | 31 ms | 19 ms | 33 ms |
| Q03 | 34 ms | 40 ms | 35 ms | 51 ms | 81 MiB | 40 ms | 34 ms | 20 ms | 34 ms |
| Q04 | 130 ms | 99 ms | 149 ms | 56 ms | 564 MiB | 85 ms | 102 ms | 138 ms | 58 ms |
| Q05 | 246 ms | 142 ms | 186 ms | 104 ms | 913 MiB | 217 ms | 154 ms | 147 ms | 141 ms |
| Q06 | 26 ms | 37 ms | 3 ms | 9 ms | 10 MiB | 19 ms | 17 ms | 1 ms | 8 ms |
| Q07 | 28 ms | 47 ms | 41 ms | 36 ms | 13 MiB | 18 ms | 15 ms | 8 ms | 28 ms |
| Q08 | 167 ms | 130 ms | 188 ms | 177 ms | 854 MiB | 117 ms | 139 ms | 196 ms | 268 ms |
| Q09 | 192 ms | 169 ms | 362 ms | 206 ms | 868 MiB | 167 ms | 202 ms | 240 ms | 372 ms |
| Q10 | 87 ms | 60 ms | 63 ms | 64 ms | 218 MiB | 74 ms | 48 ms | 37 ms | 77 ms |
| Q11 | 93 ms | 66 ms | 65 ms | 67 ms | 248 MiB | 82 ms | 58 ms | 43 ms | 78 ms |
| Q12 | 202 ms | 147 ms | 200 ms | 187 ms | 1.0 GiB | 141 ms | 155 ms | 147 ms | 219 ms |
| Q13 | 311 ms | 247 ms | 317 ms | 258 ms | 1.4 GiB | 258 ms | 267 ms | 222 ms | 318 ms |
| Q14 | 215 ms | 156 ms | 203 ms | 178 ms | 1.2 GiB | 170 ms | 178 ms | 150 ms | 239 ms |
| Q15 | 273 ms | 129 ms | 164 ms | 116 ms | 1.3 GiB | 174 ms | 142 ms | 162 ms | 164 ms |
| Q16 | 466 ms | 276 ms | 366 ms | 290 ms | 2.3 GiB | 394 ms | 354 ms | 344 ms | 481 ms |
| Q17 | 617 ms | 297 ms | 348 ms | 107 ms | 2.3 GiB | 386 ms | 282 ms | 351 ms | 236 ms |
| Q18 | 842 ms | 486 ms | 757 ms | 454 ms | 4.4 GiB | 644 ms | 585 ms | 722 ms | 740 ms |
| Q19 | 30 ms | 37 ms | 35 ms | 14 ms | 78 MiB | 34 ms | 14 ms | 14 ms | 9 ms |
| Q20 | 187 ms | 325 ms | 357 ms | 265 ms | 106 MiB | 232 ms | 449 ms | 310 ms | 473 ms |
| Q21 | 208 ms | 311 ms | 356 ms | 169 ms | 181 MiB | 275 ms | 413 ms | 302 ms | 224 ms |
| Q22 | 206 ms | 447 ms | 700 ms | 352 ms | 378 MiB | 328 ms | 631 ms | 531 ms | 544 ms |
| Q23 | 227 ms | 219 ms | 2.17 s | 150 ms | 181 MiB | 281 ms | 152 ms | 1.74 s | 52 ms |
| Q24 | 75 ms | 64 ms | 67 ms | 28 ms | 254 MiB | 126 ms | 42 ms | 22 ms | 13 ms |
| Q25 | 63 ms | 88 ms | 105 ms | 131 ms | 242 MiB | 67 ms | 95 ms | 61 ms | 171 ms |
| Q26 | 76 ms | 65 ms | 64 ms | 27 ms | 260 MiB | 123 ms | 46 ms | 22 ms | 12 ms |
| Q27 | 242 ms | 292 ms | 359 ms | 540 ms | 207 MiB | 309 ms | 369 ms | 293 ms | 446 ms |
| Q28 | 638 ms | 2.00 s | 993 ms | 668 ms | 2.1 GiB | 864 ms | 2.84 s | 1.25 s | 7.47 s |
| Q29 | 32 ms | 62 ms | 56 ms | 58 ms | 14 MiB | 24 ms | 30 ms | 22 ms | 53 ms |
| Q30 | 164 ms | 161 ms | 197 ms | 166 ms | 874 MiB | 149 ms | 196 ms | 148 ms | 344 ms |
| Q31 | 175 ms | 237 ms | 265 ms | 198 ms | 2.2 GiB | 165 ms | 231 ms | 155 ms | 284 ms |
| Q32 | 803 ms | 588 ms | 817 ms | 537 ms | 7.3 GiB | 440 ms | 512 ms | 595 ms | 919 ms |
| Q33 | 1.04 s | 671 ms | 870 ms | 875 ms | 4.7 GiB | 750 ms | 746 ms | 829 ms | 1.82 s |
| Q34 | 970 ms | 676 ms | 908 ms | 850 ms | 4.7 GiB | 753 ms | 799 ms | 811 ms | 1.18 s |
| Q35 | 209 ms | 109 ms | 147 ms | 93 ms | 900 MiB | 151 ms | 127 ms | 146 ms | 114 ms |
| Q36 | 60 ms | 93 ms | 146 ms | 82 ms | 99 MiB | 21 ms | 35 ms | 42 ms | 33 ms |
| Q37 | 32 ms | 93 ms | 105 ms | 59 ms | 46 MiB | 15 ms | 20 ms | 17 ms | 17 ms |
| Q38 | 36 ms | 90 ms | 109 ms | 76 ms | 41 MiB | 16 ms | 20 ms | 26 ms | 22 ms |
| Q39 | 104 ms | 179 ms | 233 ms | 152 ms | 209 MiB | 38 ms | 57 ms | 82 ms | 53 ms |
| Q40 | 23 ms | 65 ms | 55 ms | 54 ms | 43 MiB | 13 ms | 10 ms | 8 ms | 13 ms |
| Q41 | 21 ms | 60 ms | 53 ms | 45 ms | 29 MiB | 12 ms | 11 ms | 8 ms | 11 ms |
| Q42 | 23 ms | 54 ms | 50 ms | 38 ms | 24 MiB | 11 ms | 11 ms | 7 ms | 8 ms |
| **Total** | **9.64 s** | **9.65 s** | **12.74 s** | **8.10 s** | **7.3 GiB** | **8.24 s** | **10.65 s** | **10.40 s** | **17.83 s** |

</details>

## Apple M5 Max and Linux mini-PC (TPC-H)

To measure Quixote's Arm NEON kernels and smaller desktop hardware, we ran the
full six-engine TPC-H suite on an 18-core Apple M5 Max (128 GiB unified memory,
macOS) and a 12-core AMD Ryzen AI 9 HX 370 mini-PC (28 GiB RAM, Ubuntu Linux).

<div class="qx-chart" markdown>
![TPC-H SF 100 total time at 18 cores on Apple M5 Max comparing unmodified SQL engines (Quixote SQL 17.19 s, DuckDB 27.15 s, DataFusion 41.49 s, chDB 53.32 s) and hand-written plans (Quixote plans 15.90 s, Polars plans 21.85 s)](assets/tpch-sf100-m5max-18c-summary-light.svg#only-light)
![TPC-H SF 100 total time at 18 cores on Apple M5 Max comparing unmodified SQL engines (Quixote SQL 17.19 s, DuckDB 27.15 s, DataFusion 41.49 s, chDB 53.32 s) and hand-written plans (Quixote plans 15.90 s, Polars plans 21.85 s)](assets/tpch-sf100-m5max-18c-summary-dark.svg#only-dark)
</div>

On Apple M5 Max at 18 threads, Quixote SQL finishes SF 100 in **17.19 s**
(1.7 GiB peak): 1.08x of hand-written plans (**15.90 s**, 1.3 GiB peak), 21%
faster than Polars 2.2.0 hand-written plans (21.85 s), 1.58x faster than DuckDB
2.0.1 (27.15 s), 2.41x faster than DataFusion 55.0 (41.49 s), and 3.10x faster
than chDB 4.5.1 (53.32 s), beating DuckDB and chDB on all 22 queries and
DataFusion on 21 of 22. On the 28 GiB Linux mini-PC at 12 cores, Quixote SQL
finishes SF 100 in **32.08 s** inside a 1.7 GiB peak (2.18x faster than DuckDB
at 69.95 s and faster than Polars plans at 56.30 s, while DataFusion takes
190.53 s and chDB takes 385.07 s under tighter host memory).

| Scale | Machine | Threads | Qx plans | Qx SQL | Polars plans | DuckDB | DataFusion | chDB | SQL peak |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SF 1 | Apple M5 Max | 18 | **0.23 s** | **0.25 s** | 0.29 s | 0.36 s | 0.39 s | 0.69 s | 88 MiB |
| SF 1 | Apple M5 Max | 8 | **0.29 s** | **0.32 s** | 0.38 s | 0.49 s | 0.55 s | 0.67 s | 43 MiB |
| SF 1 | Linux mini-PC | 12 | **0.41 s** | **0.42 s** | 0.57 s | 0.84 s | 1.38 s | 1.44 s | 61 MiB |
| SF 1 | Linux mini-PC | 8 | **0.42 s** | **0.42 s** | 0.60 s | 0.85 s | 1.41 s | 1.52 s | 43 MiB |
| SF 10 | Apple M5 Max | 18 | **1.62 s** | **1.77 s** | 2.25 s | 2.84 s | 3.70 s | 5.10 s | 204 MiB |
| SF 10 | Apple M5 Max | 8 | **2.98 s** | **3.07 s** | 3.48 s | 4.46 s | 6.08 s | 5.13 s | 181 MiB |
| SF 10 | Linux mini-PC | 12 | **3.11 s** | **3.27 s** | 4.80 s | 6.95 s | 15.80 s | 13.14 s | 191 MiB |
| SF 10 | Linux mini-PC | 8 | **3.79 s** | **3.84 s** | 5.55 s | 7.38 s | 16.54 s | 14.01 s | 182 MiB |
| SF 100 | Apple M5 Max | 18 | **15.90 s** | **17.19 s** | 21.85 s | 27.15 s | 41.49 s | 53.32 s | 1.7 GiB |
| SF 100 | Apple M5 Max | 8 | **27.35 s** | **29.47 s** | 35.96 s | 44.97 s | 68.72 s | 61.09 s | 1.7 GiB |
| SF 100 | Linux mini-PC | 12 | **29.93 s** | **32.08 s** | 56.30 s | 69.95 s | 190.53 s | 385.07 s | 1.7 GiB |
| SF 100 | Linux mini-PC | 8 | **34.47 s** | **36.86 s** | 64.21 s | 77.24 s | 206.27 s | 376.54 s | 1.7 GiB |

<details markdown="1">
<summary>Per-query TPC-H SF 100 breakdown on Apple M5 Max (18 cores)</summary>

<div class="qx-chart" markdown>
![Per-query TPC-H SF 100 latency at 18 cores on Apple M5 Max for Q01 through Q22 comparing Quixote plans, Quixote SQL, and DuckDB 2.0.1 SQL](assets/tpch-sf100-m5max-18c-queries-light.svg#only-light)
![Per-query TPC-H SF 100 latency at 18 cores on Apple M5 Max for Q01 through Q22 comparing Quixote plans, Quixote SQL, and DuckDB 2.0.1 SQL](assets/tpch-sf100-m5max-18c-queries-dark.svg#only-dark)
</div>

Median seconds per query.

| Query | Qx plans | Polars plans | Qx SQL | SQL/plans | SQL peak | DuckDB | DataFusion | chDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 0.85 s | 2.09 s | 0.85 s | 1.0x | 40 MiB | 1.18 s | 1.81 s | 2.00 s |
| Q02 | 0.17 s | 0.14 s | 0.13 s | 0.8x | 201 MiB | 0.23 s | 0.55 s | 0.44 s |
| Q03 | 0.75 s | 1.14 s | 0.75 s | 1.0x | 693 MiB | 1.21 s | 1.33 s | 2.42 s |
| Q04 | 0.48 s | 0.61 s | 0.42 s | 0.9x | 314 MiB | 0.79 s | 0.66 s | 1.20 s |
| Q05 | 0.96 s | 1.29 s | 1.01 s | 1.1x | 325 MiB | 1.50 s | 2.05 s | 7.93 s |
| Q06 | 0.46 s | 0.54 s | 0.46 s | 1.0x | 25 MiB | 0.68 s | 0.67 s | 1.08 s |
| Q07 | 1.02 s | 1.30 s | 1.09 s | 1.1x | 497 MiB | 1.51 s | 3.01 s | 2.45 s |
| Q08 | 1.26 s | 1.56 s | 1.29 s | 1.0x | 397 MiB | 1.80 s | 1.96 s | 2.55 s |
| Q09 | 1.55 s | 2.24 s | 1.68 s | 1.1x | 1.7 GiB | 2.52 s | 3.48 s | 4.40 s |
| Q10 | 0.86 s | 1.08 s | 0.83 s | 1.0x | 604 MiB | 1.39 s | 1.75 s | 2.81 s |
| Q11 | 0.12 s | 0.12 s | 0.12 s | 1.0x | 402 MiB | 0.24 s | 0.42 s | 0.41 s |
| Q12 | 0.55 s | 0.57 s | 0.58 s | 1.0x | 109 MiB | 0.82 s | 1.12 s | 1.85 s |
| Q13 | 0.74 s | 1.23 s | 0.72 s | 1.0x | 292 MiB | 1.94 s | 1.60 s | 2.05 s |
| Q14 | 0.81 s | 0.87 s | 0.77 s | 1.0x | 393 MiB | 1.05 s | 0.76 s | 1.57 s |
| Q15 | 0.70 s | 0.85 s | 0.70 s | 1.0x | 175 MiB | 0.99 s | 1.47 s | 3.37 s |
| Q16 | 0.16 s | 0.19 s | 0.17 s | 1.0x | 358 MiB | 0.22 s | 0.24 s | 0.34 s |
| Q17 | 0.86 s | 0.77 s | 0.75 s | 0.9x | 78 MiB | 1.55 s | 3.74 s | 2.24 s |
| Q18 | 0.50 s | 1.47 s | 0.90 s | 1.8x | 48 MiB | 1.92 s | 5.77 s | 1.88 s |
| Q19 | 0.77 s | 0.89 s | 0.77 s | 1.0x | 76 MiB | 1.15 s | 1.47 s | 1.88 s |
| Q20 | 0.83 s | 0.96 s | 0.92 s | 1.1x | 219 MiB | 1.19 s | 1.39 s | 1.69 s |
| Q21 | 1.33 s | 1.77 s | 2.09 s | 1.6x | 872 MiB | 2.96 s | 5.92 s | 8.27 s |
| Q22 | 0.16 s | 0.17 s | 0.20 s | 1.2x | 163 MiB | 0.30 s | 0.30 s | 0.49 s |
| **Total** | **15.90 s** | **21.85 s** | **17.19 s** | **1.1x** | **1.7 GiB** | **27.15 s** | **41.49 s** | **53.32 s** |

</details>

## How we measure

**The same data.** For TPC-H, DuckDB's extension generates the tables once as
Zstd-compressed Parquet with 65,536 rows per row group (23 GiB at SF 100, 600
million `lineitem` rows). For ClickBench, `benchmarks/clickbench/prepare.py`
downloads the official 100-file partitioned `hits` Parquet dataset (99,997,497
rows) and normalizes binary strings, `EventDate`, and timestamps once into typed
UTF-8, `date32`, and `timestamp[us]` Zstd Parquet (12 GiB) so every engine runs
identical standard SQL without dialect casts. Every engine reads the same local
files with the OS page cache warm.

**The same answers.** DuckDB writes a reference answer for every query. Before
timing, each runner executes the query once and compares its result against that
reference (exact match for decimals, relative error within 1e-5 for floats). A
mismatch fails the run.

**What the timer covers.** Timing starts from the query plan, `LazyFrame`, or
SQL text and ends when the full result is an Arrow table in Python. For DuckDB,
DataFusion, chDB, and Quixote SQL, that includes SQL parsing and query planning;
for Polars, it includes lazy query optimization and execution in
`.collect(engine="auto")`. We report the median of 3 timed runs for TPC-H SF 100
and ClickBench, and 5 timed runs for TPC-H SF 1 and SF 10.

**Declared keys (TPC-H).** Quixote's TPC-H SQL runner declares the primary keys
the TPC-H specification (clause 1.4.2) defines when it registers the Parquet
tables ([how](sql.md#declare-a-primary-key)), enabling functional-dependency
`GROUP BY` reduction and group-below-join planning. Quixote trusts declared
keys without checking. DuckDB, DataFusion, and chDB read the same Parquet files
without declared keys. ClickBench uses a single flat `hits` table with no
declared keys.

**chDB SQL notes.** chDB runs embedded ClickHouse over the same local Parquet
files with stock analyzer and Parquet reader defaults. The TPC-H runner enables
`join_use_nulls=1` so Q13's `LEFT OUTER JOIN` keeps SQL `NULL` semantics for
unmatched orders, and casts the final 2-row denominator in Q08
(`CAST(sum(volume) AS DOUBLE)`) so ClickHouse's `Decimal(38,4)` division does
not truncate `mkt_share` to 4 decimal places. On ClickBench, `bench_chdb.py`
casts `UserID` to `Float64` in Q03 (ClickHouse accumulates `AVG(Int64)` into a
64-bit integer sum that wraps on 100M 64-bit IDs) and uses ClickHouse string
escaping (`\\.` and `\\1`) with `[^\\n]*` in Q28 so RE2 matches standard
non-newline `.` semantics without disabling ClickHouse's fast regex path.

**Threads and pinning.** On Linux, "N cores" means the engine is set to N
threads and pinned with `numactl` to N physical cores and local memory on one
CPU socket. Other processes used at most 0.24% of the benchmarked cores across
the EPYC sweeps and at most 0.06% across the mini-PC sweeps. On macOS, runs set
thread counts without core pinning.

| Engine | Thread settings |
| --- | --- |
| Quixote (plans and SQL) | `cpu_threads=N`, `io_threads=8` |
| Polars 2.2.0 | `POLARS_MAX_THREADS=N`, `collect(engine="auto")` |
| DuckDB 2.0.1 | `threads=N` |
| DataFusion 55.0.0 | `target_partitions=N`, `TOKIO_WORKER_THREADS=N` |
| chDB 4.5.1 (embedded ClickHouse) | `max_threads=N`, `join_use_nulls=1` |

**Memory limits and scope.** We do not measure cold-cache reads, concurrent
queries, or disk spilling. On TPC-H, both Quixote plans and Quixote SQL ran
with `suite.py`'s default 16 GiB runtime limit and 8 GiB per-query budget. On
ClickBench, Quixote SQL ran with `suite.py`'s default 64 GiB runtime limit and
16 GiB per-query budget (peaking at 7.3 GiB on 64 cores and 4.5 to 4.6 GiB on
8 to 18 cores). Polars, DuckDB, DataFusion, and chDB ran with their default
memory settings. No query spilled.

**Hardware and provenance.** Quixote was built with `-O2 -g0 -DNDEBUG` and
picks AVX2 (x86-64) or NEON (Apple Silicon) kernels at run time.

| Machine | CPU | Memory | OS |
| --- | --- | --- | --- |
| Linux server | 2 x AMD EPYC 7763, 64 cores each (one socket used) | 512 GiB | Ubuntu Linux |
| Apple M5 Max | Apple M5 Max, 18 cores (6 super, 12 performance) | 128 GiB | macOS |
| Linux mini-PC | AMD Ryzen AI 9 HX 370, 12 cores | 28 GiB | Ubuntu Linux |

All published sweeps (with full `suite.json` manifests, source revisions,
dataset hashes, CPU placement, quiet-machine measurements, and report SHA-256
hashes) are archived on the
[`benchmark-data` branch](https://github.com/kenn-io/quixote/tree/benchmark-data):

- EPYC 7763 TPC-H SF 100 Quixote plans and SQL (`1` to `64` cores, Quixote 0.5.0 `faa130c`): `tpch/sf100-scaling/2026-12-14-faa130c` (overlaid onto same-host, same-dataset baselines `2026-12-06-polars-2.2.0`, `2026-12-08-chdb-4.5.1`, and `2026-12-05-755d70a`)
- EPYC 7763 Parquet vs. Vortex SQL (`8` to `64` cores, Quixote 0.5.0 `faa130c`): `tpch/sf100-scaling/2026-12-14-faa130c-formats` and `clickbench/epyc-7763/2026-12-14-faa130c-formats`
- Apple M5 Max TPC-H SF 1, SF 10, and SF 100 (`18` and `8` threads): `tpch/m5max/2026-12-14-faa130c` overlaid onto same-host six-engine baselines `tpch/m5max/2026-12-13-f263f51`
- Linux mini-PC TPC-H SF 1, SF 10, and SF 100 (`12` and `8` cores): `tpch/ryzen-ai-9-hx-370/2026-12-14-faa130c` overlaid onto same-host six-engine baselines `tpch/ryzen-ai-9-hx-370/2026-12-13-f263f51`
- ClickBench partitioned-100 (`43` queries, `Q00` to `Q42`): `clickbench/epyc-7763/2026-12-14-faa130c`, `clickbench/m5max/2026-12-14-faa130c`, and `clickbench/ryzen-ai-9-hx-370/2026-12-14-faa130c` overlaid onto their matching `2026-12-13-f263f51` and `2026-12-13-chdb-d9751f2` baselines

`scripts/render_benchmark_charts.py` regenerates every light and dark SVG on
this page directly from a checkout of `benchmark-data`.

## Run it yourself

You need [uv](https://docs.astral.sh/uv/), CMake 3.28 or later, Ninja, and a
C++20 compiler. uv downloads Python and every engine at its pinned version:

```sh
git clone https://github.com/kenn-io/quixote.git
cd quixote
uv run benchmarks/tpch/run.py --scale 10
```

The script builds Quixote with `-O2 -g0 -DNDEBUG`, generates the Parquet files
with DuckDB, checks every answer against DuckDB, and saves a `summary.md` table
and scaling chart under `build/tpch-results/sf10/`. Re-running it resumes where
it stopped.

Start with `--scale 1` for a quick check (a few minutes). SF 10 needs about
3 GiB of disk; SF 100 needs about 60 GiB while generating data. Pass
`--threads 8` for a single thread count, or
`--engines quixote,quixote-sql,polars,duckdb` at any scale.

For ClickBench, install the project environment and Parquet-enabled build once
(or run the TPC-H command above first), then prepare the 100-file dataset and
run `suite.py`:

```sh
uv sync --group interop --no-install-project
uv pip install --no-build-isolation --no-deps \
  -C cmake.build-type=Release \
  -C cmake.define.CMAKE_C_FLAGS_RELEASE="-O2 -g0 -DNDEBUG" \
  -C cmake.define.CMAKE_CXX_FLAGS_RELEASE="-O2 -g0 -DNDEBUG" \
  -C cmake.define.QUIXOTE_BUILD_PARQUET=true -e .
uv run --no-project benchmarks/clickbench/prepare.py build/clickbench-data/partitioned --download --threads 8
uv run --no-sync python benchmarks/clickbench/suite.py \
  --data-dir build/clickbench-data/partitioned \
  --out-dir build/clickbench-results/partitioned \
  --engines quixote-sql,duckdb,datafusion --threads 8 --runs 3
```

On Linux, `numactl` pins runs to physical cores when installed; macOS leaves
scheduling to the OS.
