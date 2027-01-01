---
type: Guide
title: "Benchmark details"
description: "Every benchmark table, the settings of each engine, and how we measured."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-28T18:30:00Z" }
---

# Benchmark details

Every number behind the [benchmarks page](benchmarks.md): all tables, how we measured, the settings of each engine, and the raw results.

- [How to read the tables](#how-to-read-the-tables)
- [TPC-H SF 100 on a server](#tpc-h-sf-100-on-a-server)
- [ClickBench on a server](#clickbench-on-a-server)
- [TPC-H on a mini-PC](#tpc-h-on-a-mini-pc)
- [ClickBench on a mini-PC](#clickbench-on-a-mini-pc)
- [TPC-H on a laptop](#tpc-h-on-a-laptop)
- [ClickBench on a laptop](#clickbench-on-a-laptop)
- [What a first run adds](#what-a-first-run-adds)
- [Settings](#settings)
- [Rounds that differed](#rounds-that-differed)
- [What surprised us](#what-surprised-us)
- [Raw results](#raw-results)

## How to read the tables

- **First run or warm session.** We measure two conditions, and every table says which one it
  shows. In a *first run* each query gets a new process, and the time includes registering the
  tables. In a *warm session* one process runs the whole suite, and each query has run once
  before we time it. In both, the files are already in memory. We do not measure reading them
  from a disk.
- **Files `v1` and `v2`.** `v1` are the Parquet files that we have used from the start. `v2` holds
  the same rows, rewritten with Parquet V2 encodings by a development version of DuckDB 2.1.
  An engine has a `v2` row if those files change its total by more than its rounds differ.
  For ClickBench, PyArrow wrote `v1`, with many small pages where DuckDB writes one large page,
  so there the two sets differ in more than their encodings.
- **Two versions of DuckDB.** 2.0.1 is the newest release. "DuckDB development build" is what will become 2.1, as of
  21 December 2026. It is not released, and it can still change in both directions.
- **Rounds.** A time is the median over all runs of at least three rounds, or two rounds at the lower thread counts. An engine whose rounds are more than 5% apart
  runs one or two more, and all of them count.
  We call two times equal if they differ by less than the
  rounds do. On the laptop the engines ran in turns: one round of all of them, and then the next.
  On the server and the mini-PC, Quixote 0.8.0 ran after the other engines. DuckDB ran once more before and after it, and on ClickBench ClickHouse did as well.
  In warm sessions those runs took up to 1% longer than the times in the tables on the server, and up to 2% longer on the mini-PC. So the machines were,
  if anything, a little slower for Quixote than for the others. In first runs on the mini-PC they were within 2%. On the server with 8 to 32 threads, the times of DuckDB, DataFusion and Polars
  on TPC-H are from 24 to 28 December, with the same versions.
- **Totals hide a lot.** The tables per query show where an engine is fast or slow.
- **What the clock sees.** It starts with the text of the query, the plan or the lazy query, and stops when the whole result is an
  Arrow table in Python. So it includes planning. `clickhouse-local` has a clock of its own and writes its result to `/dev/null`.
- **The same SQL, with a few exceptions.** ClickHouse needs a cast in TPC-H Q8, because its division of decimals keeps too
  few digits, and one in ClickBench Q3, because its sum of 64-bit integers overflows. It writes the backslashes of the regular
  expression in ClickBench Q28 in its own way, and runs with `join_use_nulls = 1`, so that an outer join gives `NULL`. DuckDB calls the
  length of a text in bytes `STRLEN`, and the others `OCTET_LENGTH`.

[How we benchmark](https://github.com/kenn-io/quixote/blob/main/docs/benchmarking.md) has all the
rules, and what we do when we publish a mistake.

## TPC-H SF 100 on a server

Every engine runs on one 64-core socket of a dual AMD EPYC 7763 server and uses the memory beside it. We have
not measured both sockets together, and the numbers here say nothing about that. `lineitem` has 600 million rows. Quixote plans
and Polars plans are written by hand and choose the order of the joins themselves. The other
engines get [the SQL of TPC-H](#how-to-read-the-tables).

### Warm session

![Warm session: total time of the 22 queries of TPC-H SF 100 on 64 cores, for each engine and set of files](assets/tpch-sf100-warm-session-totals-light.svg#only-light)
![Warm session: total time of the 22 queries of TPC-H SF 100 on 64 cores, for each engine and set of files](assets/tpch-sf100-warm-session-totals-dark.svg#only-dark)

At 64 threads DuckDB 2.0.1 takes <!-- benchmarks: ratio tpch-100/epyc-7763/warm-session/v1 64 duckdb-metadata-cache quixote-sql-open -->2.01 times as long as<!-- /benchmarks -->
Quixote SQL on the `v1` files and <!-- benchmarks: ratio tpch-100/epyc-7763/warm-session/v2 64 duckdb-metadata-cache quixote-sql-open -->2.45 times as long as<!-- /benchmarks -->
Quixote SQL on the `v2` files.
Its development build takes <!-- benchmarks: ratio tpch-100/epyc-7763/warm-session/v1 64 duckdb-dev-metadata-cache quixote-sql-open -->1.80 times as long as<!-- /benchmarks -->
Quixote SQL on the `v1` files and <!-- benchmarks: ratio tpch-100/epyc-7763/warm-session/v2 64 duckdb-dev-metadata-cache quixote-sql-open -->2.00 times as long as<!-- /benchmarks -->
Quixote SQL on the `v2` files.

**Which engine is fastest at which query.** Of Quixote, this counts only the SQL, and not its hand-written plans.

<!-- benchmarks: fastest tpch-100/epyc-7763/warm-session 64 quixote-sql-open -->

**Warm session**, TPC-H SF 100, AMD EPYC 7763. Each query has run once before we time it.

| Fastest engine | `v1` files | `v2` files |
| --- | --- | --- |
| Quixote SQL | 20, all others | 20, all others |
| Polars plans | 2: Q11, Q17 | 1: Q11 |
| DuckDB development build | 0 | 1: Q02 |

<!-- /benchmarks -->

<!-- benchmarks: threads tpch-100/epyc-7763/warm-session -->

**Warm session**, TPC-H SF 100, AMD EPYC 7763. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it.

| Engine | Files | 64 threads | 32 threads | 16 threads | 8 threads |
| --- | --- | ---: | ---: | ---: | ---: |
| Quixote SQL 0.8.0 | v1 | 9.29 s | 13.93 s | 26.22 s | 50.80 s |
| Quixote SQL 0.8.0 | v2 | 5.54 s | 6.69 s | 11.21 s | 20.55 s |
| Quixote plans 0.8.0 | v1 | 8.08 s | 12.23 s | 23.07 s | 44.87 s |
| Quixote plans 0.8.0 | v2 | 4.86 s | 5.63 s | 9.35 s | 16.98 s |
| DuckDB 2.0.1 | v1 | 18.69 s | 26.29 s | 46.77 s | 87.20 s |
| DuckDB 2.0.1 | v2 | 13.55 s | 17.15 s | 28.26 s | 49.99 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 16.68 s | 24.04 s | 43.63 s | 81.58 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 11.10 s | 14.76 s | 24.68 s | 43.37 s |
| ClickHouse local 26.12.11.7 | v1 | 30.20 s | 43.77 s | 77.50 s | 146.12 s |
| ClickHouse local 26.12.11.7 | v2 | 26.20 s | 36.44 s | 62.73 s | 115.89 s |
| DataFusion 56.0.0 | v1 | 28.27 s | 38.89 s | 69.92 s | 132.95 s |
| DataFusion 56.0.0 | v2 | 23.47 s | 31.37 s | 53.27 s | 99.53 s |
| Polars plans 2.2.0 | v1 | 16.08 s | 22.79 s | 41.52 s | 78.09 s |
| Polars plans 2.2.0 | v2 | 12.96 s | 17.99 s | 31.79 s | 58.25 s |

<!-- /benchmarks -->

![Warm session: TPC-H SF 100 by thread count, for both sets of files](assets/tpch-sf100-warm-session-scaling-light.svg#only-light)
![Warm session: TPC-H SF 100 by thread count, for both sets of files](assets/tpch-sf100-warm-session-scaling-dark.svg#only-dark)

<details markdown="1">
<summary>Warm session, time per query at 64 threads</summary>

<!-- benchmarks: queries tpch-100/epyc-7763/warm-session/v1 64 -->

**Warm session**, TPC-H SF 100, `v1` files, AMD EPYC 7763. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it.

| Query | Quixote SQL | Quixote plans | DuckDB | DuckDB development build | ClickHouse local | DataFusion | Polars plans |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 389 ms | 405 ms | 715 ms | 614 ms | 1.66 s | 1.18 s | 1.95 s |
| Q02 | 143 ms | 150 ms | 260 ms | 190 ms | 254 ms | 370 ms | 145 ms |
| Q03 | 398 ms | 421 ms | 924 ms | 666 ms | 1.17 s | 961 ms | 782 ms |
| Q04 | 192 ms | 227 ms | 536 ms | 398 ms | 508 ms | 621 ms | 527 ms |
| Q05 | 497 ms | 475 ms | 970 ms | 820 ms | 7.11 s | 1.08 s | 827 ms |
| Q06 | 186 ms | 191 ms | 404 ms | 331 ms | 398 ms | 797 ms | 360 ms |
| Q07 | 508 ms | 505 ms | 934 ms | 815 ms | 1.62 s | 1.08 s | 818 ms |
| Q08 | 627 ms | 653 ms | 1.20 s | 980 ms | 923 ms | 1.07 s | 952 ms |
| Q09 | 873 ms | 842 ms | 2.17 s | 1.44 s | 1.96 s | 4.47 s | 1.56 s |
| Q10 | 638 ms | 481 ms | 1.03 s | 881 ms | 1.07 s | 1.56 s | 680 ms |
| Q11 | 136 ms | 85 ms | 182 ms | 173 ms | 672 ms | 314 ms | 97 ms |
| Q12 | 281 ms | 276 ms | 503 ms | 464 ms | 744 ms | 918 ms | 463 ms |
| Q13 | 608 ms | 408 ms | 1.20 s | 985 ms | 1.58 s | 1.50 s | 755 ms |
| Q14 | 435 ms | 334 ms | 655 ms | 582 ms | 524 ms | 625 ms | 555 ms |
| Q15 | 374 ms | 355 ms | 582 ms | 563 ms | 951 ms | 1.73 s | 549 ms |
| Q16 | 122 ms | 110 ms | 240 ms | 201 ms | 263 ms | 358 ms | 193 ms |
| Q17 | 532 ms | 364 ms | 944 ms | 2.14 s | 720 ms | 918 ms | 485 ms |
| Q18 | 327 ms | 258 ms | 1.55 s | 1.31 s | 1.62 s | 2.92 s | 1.70 s |
| Q19 | 364 ms | 345 ms | 699 ms | 657 ms | 772 ms | 970 ms | 521 ms |
| Q20 | 482 ms | 422 ms | 743 ms | 642 ms | 755 ms | 803 ms | 639 ms |
| Q21 | 1.05 s | 664 ms | 1.98 s | 1.64 s | 4.70 s | 3.68 s | 1.35 s |
| Q22 | 124 ms | 105 ms | 273 ms | 195 ms | 241 ms | 340 ms | 164 ms |
| **Total** | 9.29 s | 8.08 s | 18.69 s | 16.68 s | 30.20 s | 28.27 s | 16.08 s |

<!-- /benchmarks -->

<!-- benchmarks: queries tpch-100/epyc-7763/warm-session/v2 64 -->

**Warm session**, TPC-H SF 100, `v2` files, AMD EPYC 7763. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it.

| Query | Quixote SQL | Quixote plans | DuckDB | DuckDB development build | ClickHouse local | DataFusion | Polars plans |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 301 ms | 319 ms | 580 ms | 475 ms | 1.58 s | 1.14 s | 1.88 s |
| Q02 | 103 ms | 135 ms | 187 ms | 103 ms | 197 ms | 291 ms | 110 ms |
| Q03 | 226 ms | 271 ms | 653 ms | 411 ms | 985 ms | 756 ms | 621 ms |
| Q04 | 140 ms | 186 ms | 438 ms | 307 ms | 431 ms | 535 ms | 574 ms |
| Q05 | 209 ms | 191 ms | 594 ms | 426 ms | 6.81 s | 848 ms | 548 ms |
| Q06 | 78 ms | 82 ms | 289 ms | 194 ms | 300 ms | 778 ms | 259 ms |
| Q07 | 235 ms | 233 ms | 552 ms | 432 ms | 1.38 s | 788 ms | 563 ms |
| Q08 | 207 ms | 438 ms | 667 ms | 460 ms | 555 ms | 728 ms | 578 ms |
| Q09 | 492 ms | 491 ms | 1.73 s | 881 ms | 1.59 s | 3.71 s | 1.25 s |
| Q10 | 444 ms | 295 ms | 724 ms | 553 ms | 879 ms | 1.39 s | 512 ms |
| Q11 | 76 ms | 67 ms | 108 ms | 97 ms | 653 ms | 237 ms | 75 ms |
| Q12 | 248 ms | 239 ms | 428 ms | 325 ms | 698 ms | 919 ms | 401 ms |
| Q13 | 547 ms | 364 ms | 1.03 s | 864 ms | 1.52 s | 1.42 s | 864 ms |
| Q14 | 286 ms | 117 ms | 435 ms | 340 ms | 326 ms | 482 ms | 335 ms |
| Q15 | 163 ms | 149 ms | 377 ms | 321 ms | 577 ms | 1.41 s | 364 ms |
| Q16 | 128 ms | 114 ms | 210 ms | 178 ms | 241 ms | 330 ms | 184 ms |
| Q17 | 255 ms | 175 ms | 575 ms | 1.78 s | 467 ms | 602 ms | 260 ms |
| Q18 | 180 ms | 156 ms | 1.35 s | 1.09 s | 1.48 s | 2.47 s | 1.62 s |
| Q19 | 160 ms | 123 ms | 439 ms | 295 ms | 563 ms | 824 ms | 321 ms |
| Q20 | 239 ms | 186 ms | 497 ms | 354 ms | 528 ms | 589 ms | 399 ms |
| Q21 | 720 ms | 445 ms | 1.46 s | 1.06 s | 4.24 s | 2.96 s | 1.10 s |
| Q22 | 102 ms | 82 ms | 223 ms | 153 ms | 200 ms | 273 ms | 142 ms |
| **Total** | 5.54 s | 4.86 s | 13.55 s | 11.10 s | 26.20 s | 23.47 s | 12.96 s |

<!-- /benchmarks -->

</details>

### First run

In a first run DuckDB 2.0.1 takes <!-- benchmarks: ratio tpch-100/epyc-7763/first-run/v1 64 duckdb-metadata-cache quixote-sql-open -->2.25 times as long as<!-- /benchmarks -->
Quixote SQL on the `v1` files and <!-- benchmarks: ratio tpch-100/epyc-7763/first-run/v2 64 duckdb-metadata-cache quixote-sql-open -->2.71 times as long as<!-- /benchmarks -->
Quixote SQL on the `v2` files.
Its development build takes <!-- benchmarks: ratio tpch-100/epyc-7763/first-run/v1 64 duckdb-dev-metadata-cache quixote-sql-open -->2.13 times as long as<!-- /benchmarks -->
Quixote SQL on the `v1` files and <!-- benchmarks: ratio tpch-100/epyc-7763/first-run/v2 64 duckdb-dev-metadata-cache quixote-sql-open -->2.52 times as long as<!-- /benchmarks -->
Quixote SQL on the `v2` files.

<!-- benchmarks: fastest tpch-100/epyc-7763/first-run 64 quixote-sql-open -->

**First run**, TPC-H SF 100, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Fastest engine | `v1` files | `v2` files |
| --- | --- | --- |
| Quixote SQL | 18, all others | 19, all others |
| Polars plans | 4: Q10, Q11, Q14, Q17 | 3: Q11, Q14, Q17 |

<!-- /benchmarks -->

<!-- benchmarks: threads tpch-100/epyc-7763/first-run -->

**First run**, TPC-H SF 100, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Engine | Files | 64 threads |
| --- | --- | ---: |
| Quixote SQL 0.6.0 | v1 | 11.48 s |
| Quixote SQL 0.6.0 | v2 | 7.66 s |
| Quixote plans 0.6.0 | v1 | 9.83 s |
| Quixote plans 0.6.0 | v2 | 6.31 s |
| DuckDB 2.0.1 | v1 | 25.78 s |
| DuckDB 2.0.1 | v2 | 20.73 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 24.51 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 19.27 s |
| ClickHouse local 26.12.9.19 | v1 | 41.89 s |
| ClickHouse local 26.12.9.19 | v2 | 38.02 s |
| DataFusion 56.0.0 | v1 | 29.62 s |
| DataFusion 56.0.0 | v2 | 25.32 s |
| Polars plans 2.2.0 | v1 | 18.34 s |
| Polars plans 2.2.0 | v2 | 15.30 s |

<!-- /benchmarks -->

<details markdown="1">
<summary>First run, time per query at 64 threads</summary>

<!-- benchmarks: queries tpch-100/epyc-7763/first-run/v1 64 -->

**First run**, TPC-H SF 100, `v1` files, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Query | Quixote SQL | Quixote plans | DuckDB | DuckDB development build | ClickHouse local | DataFusion | Polars plans |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 451 ms | 453 ms | 1.05 s | 960 ms | 1.81 s | 1.33 s | 2.04 s |
| Q02 | 178 ms | 183 ms | 329 ms | 316 ms | 842 ms | 388 ms | 206 ms |
| Q03 | 498 ms | 551 ms | 1.32 s | 1.11 s | 1.72 s | 1.09 s | 913 ms |
| Q04 | 295 ms | 288 ms | 931 ms | 829 ms | 874 ms | 734 ms | 655 ms |
| Q05 | 608 ms | 547 ms | 1.39 s | 1.24 s | 7.42 s | 1.20 s | 916 ms |
| Q06 | 229 ms | 239 ms | 756 ms | 693 ms | 523 ms | 879 ms | 436 ms |
| Q07 | 604 ms | 579 ms | 1.37 s | 1.24 s | 1.83 s | 1.21 s | 930 ms |
| Q08 | 714 ms | 745 ms | 1.60 s | 1.43 s | 1.49 s | 1.23 s | 1.04 s |
| Q09 | 1.10 s | 975 ms | 2.54 s | 1.91 s | 6.86 s | 4.63 s | 1.67 s |
| Q10 | 788 ms | 736 ms | 1.45 s | 1.29 s | 1.50 s | 1.62 s | 777 ms |
| Q11 | 181 ms | 123 ms | 272 ms | 241 ms | 797 ms | 311 ms | 148 ms |
| Q12 | 350 ms | 327 ms | 898 ms | 867 ms | 1.07 s | 1.04 s | 556 ms |
| Q13 | 636 ms | 483 ms | 1.33 s | 1.12 s | 1.71 s | 1.44 s | 873 ms |
| Q14 | 798 ms | 403 ms | 1.04 s | 986 ms | 685 ms | 825 ms | 657 ms |
| Q15 | 475 ms | 448 ms | 987 ms | 951 ms | 1.07 s | 1.79 s | 659 ms |
| Q16 | 181 ms | 170 ms | 338 ms | 324 ms | 348 ms | 363 ms | 283 ms |
| Q17 | 609 ms | 433 ms | 1.30 s | 2.83 s | 1.78 s | 1.07 s | 553 ms |
| Q18 | 392 ms | 312 ms | 2.01 s | 1.79 s | 1.78 s | 2.65 s | 1.96 s |
| Q19 | 441 ms | 409 ms | 1.04 s | 1.04 s | 927 ms | 1.07 s | 601 ms |
| Q20 | 568 ms | 488 ms | 1.12 s | 1.02 s | 959 ms | 895 ms | 724 ms |
| Q21 | 1.22 s | 773 ms | 2.34 s | 2.02 s | 5.52 s | 3.56 s | 1.51 s |
| Q22 | 167 ms | 165 ms | 374 ms | 310 ms | 384 ms | 305 ms | 239 ms |
| **Total** | 11.48 s | 9.83 s | 25.78 s | 24.51 s | 41.89 s | 29.62 s | 18.34 s |

<!-- /benchmarks -->

<!-- benchmarks: queries tpch-100/epyc-7763/first-run/v2 64 -->

**First run**, TPC-H SF 100, `v2` files, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Query | Quixote SQL | Quixote plans | DuckDB | DuckDB development build | ClickHouse local | DataFusion | Polars plans |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 359 ms | 361 ms | 945 ms | 834 ms | 1.72 s | 1.29 s | 2.01 s |
| Q02 | 135 ms | 154 ms | 254 ms | 229 ms | 786 ms | 312 ms | 177 ms |
| Q03 | 345 ms | 391 ms | 1.07 s | 855 ms | 1.53 s | 872 ms | 749 ms |
| Q04 | 215 ms | 226 ms | 834 ms | 746 ms | 788 ms | 655 ms | 684 ms |
| Q05 | 287 ms | 238 ms | 997 ms | 894 ms | 7.14 s | 963 ms | 646 ms |
| Q06 | 119 ms | 126 ms | 659 ms | 559 ms | 424 ms | 866 ms | 334 ms |
| Q07 | 320 ms | 290 ms | 1.01 s | 866 ms | 1.57 s | 893 ms | 697 ms |
| Q08 | 294 ms | 479 ms | 1.09 s | 919 ms | 1.11 s | 835 ms | 665 ms |
| Q09 | 651 ms | 577 ms | 2.12 s | 1.38 s | 6.56 s | 4.11 s | 1.38 s |
| Q10 | 589 ms | 534 ms | 1.15 s | 998 ms | 1.34 s | 1.42 s | 601 ms |
| Q11 | 138 ms | 110 ms | 192 ms | 172 ms | 772 ms | 237 ms | 130 ms |
| Q12 | 317 ms | 301 ms | 829 ms | 752 ms | 1.04 s | 999 ms | 502 ms |
| Q13 | 588 ms | 444 ms | 1.15 s | 1.02 s | 1.65 s | 1.39 s | 957 ms |
| Q14 | 659 ms | 169 ms | 850 ms | 744 ms | 505 ms | 620 ms | 442 ms |
| Q15 | 312 ms | 259 ms | 758 ms | 696 ms | 689 ms | 1.45 s | 456 ms |
| Q16 | 192 ms | 163 ms | 305 ms | 292 ms | 320 ms | 340 ms | 267 ms |
| Q17 | 370 ms | 211 ms | 922 ms | 2.55 s | 1.50 s | 678 ms | 336 ms |
| Q18 | 223 ms | 193 ms | 1.81 s | 1.59 s | 1.64 s | 2.43 s | 1.86 s |
| Q19 | 216 ms | 168 ms | 786 ms | 701 ms | 726 ms | 923 ms | 412 ms |
| Q20 | 316 ms | 243 ms | 870 ms | 748 ms | 728 ms | 680 ms | 492 ms |
| Q21 | 878 ms | 541 ms | 1.82 s | 1.45 s | 5.17 s | 3.08 s | 1.29 s |
| Q22 | 137 ms | 127 ms | 318 ms | 261 ms | 328 ms | 284 ms | 214 ms |
| **Total** | 7.66 s | 6.31 s | 20.73 s | 19.27 s | 38.02 s | 25.32 s | 15.30 s |

<!-- /benchmarks -->

</details>

## ClickBench on a server

One table with 100 million rows in 100 files. The queries group, count distinct values
and search text; none of them joins.

**These are not the official ClickBench files.** We rewrote them with PyArrow and Zstd, in row groups of
250,000 rows, and stored text, dates and times with their own types, which are plain bytes and numbers in
the original. Every engine reads the same files, so they can be compared with each other here, but not with
the public ClickBench table. An engine can also gain from the types: Quixote answers the first and the last
`EventDate` from the footers of these files, and has to read the column in the official ones.

### Warm session

![Warm session: total time of the 43 queries of ClickBench on three machines, for each engine and set of files](assets/clickbench-warm-session-totals-light.svg#only-light)
![Warm session: total time of the 43 queries of ClickBench on three machines, for each engine and set of files](assets/clickbench-warm-session-totals-dark.svg#only-dark)

On the server Quixote SQL has the lowest total at 64 threads, and ClickHouse is faster at many of the queries. With fewer threads the
order changes: at 8 threads `clickhouse-local` takes <!-- benchmarks: ratio clickbench/epyc-7763/warm-session/v1 8 clickhouse-local quixote-sql-open -->0.86 times as long as<!-- /benchmarks -->
Quixote SQL on the `v1` files.

<!-- benchmarks: fastest clickbench/epyc-7763/warm-session 64 quixote-sql-open -->

**Warm session**, ClickBench, AMD EPYC 7763. Each query has run once before we time it. These results are from an earlier set, with Quixote 0.6.0.

| Fastest engine | `v1` files | `v2` files |
| --- | --- | --- |
| Quixote SQL | 30, all others | 28, all others |
| ClickHouse local | 10: Q04, Q05, Q12, Q13, Q14, Q15, Q16, Q18, Q32, Q35 | 12: Q04, Q05, Q12, Q13, Q14, Q15, Q16, Q18, Q32, Q33, Q34, Q35 |
| DuckDB development build | 2: Q10, Q11 | 2: Q10, Q11 |
| DuckDB | 1: Q00 | 1: Q00 |

<!-- /benchmarks -->

<!-- benchmarks: threads clickbench/epyc-7763/warm-session -->

**Warm session**, ClickBench, AMD EPYC 7763. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it. These results are from an earlier set, with Quixote 0.6.0.

| Engine | Files | 64 threads | 32 threads | 16 threads | 8 threads |
| --- | --- | ---: | ---: | ---: | ---: |
| Quixote SQL 0.6.0 | v1 | 5.01 s | 6.30 s | 10.95 s | 20.71 s |
| Quixote SQL 0.6.0 | v2 | 5.75 s | 6.77 s | 11.27 s | 21.11 s |
| DuckDB 2.0.1 | v1 | 9.09 s | 12.19 s | 21.09 s | 39.96 s |
| DuckDB 2.0.1 | v2 | 9.66 s | 12.46 s | 20.80 s | 38.87 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 8.30 s | 11.15 s | 18.92 s | 35.38 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 8.60 s | 11.02 s | 18.31 s | 33.91 s |
| ClickHouse local 26.12.9.19 | v1 | 6.00 s | 6.68 s | 10.12 s | 17.88 s |
| ClickHouse local 26.12.9.19 | v2 | 6.61 s | 7.08 s | 10.33 s | 18.19 s |
| DataFusion 56.0.0 | v1 | 10.79 s | 13.33 s | 20.92 s | 37.85 s |
| DataFusion 56.0.0 | v2 | 10.84 s | 13.24 s | 20.36 s | 36.59 s |

<!-- /benchmarks -->

<details markdown="1">
<summary>Warm session, time per query at 64 threads</summary>

<!-- benchmarks: queries clickbench/epyc-7763/warm-session/v1 64 -->

**Warm session**, ClickBench, `v1` files, AMD EPYC 7763. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it. These results are from an earlier set, with Quixote 0.6.0.

| Query | Quixote SQL | DuckDB | DuckDB development build | ClickHouse local | DataFusion |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q00 | 6 ms | 2 ms | 10 ms | 18 ms | 3 ms |
| Q01 | 11 ms | 21 ms | 23 ms | 21 ms | 21 ms |
| Q02 | 14 ms | 26 ms | 22 ms | 32 ms | 27 ms |
| Q03 | 16 ms | 31 ms | 25 ms | 55 ms | 31 ms |
| Q04 | 62 ms | 91 ms | 105 ms | 55 ms | 143 ms |
| Q05 | 139 ms | 141 ms | 129 ms | 81 ms | 180 ms |
| Q06 | 1 ms | 18 ms | 7 ms | 8 ms | 2 ms |
| Q07 | 12 ms | 21 ms | 22 ms | 23 ms | 26 ms |
| Q08 | 98 ms | 122 ms | 142 ms | 111 ms | 179 ms |
| Q09 | 115 ms | 164 ms | 188 ms | 134 ms | 340 ms |
| Q10 | 52 ms | 50 ms | 45 ms | 46 ms | 90 ms |
| Q11 | 55 ms | 55 ms | 49 ms | 49 ms | 96 ms |
| Q12 | 123 ms | 144 ms | 131 ms | 117 ms | 219 ms |
| Q13 | 254 ms | 237 ms | 220 ms | 141 ms | 352 ms |
| Q14 | 140 ms | 154 ms | 140 ms | 122 ms | 235 ms |
| Q15 | 109 ms | 121 ms | 113 ms | 58 ms | 165 ms |
| Q16 | 238 ms | 270 ms | 256 ms | 201 ms | 361 ms |
| Q17 | 15 ms | 289 ms | 61 ms | 36 ms | 350 ms |
| Q18 | 430 ms | 502 ms | 451 ms | 304 ms | 763 ms |
| Q19 | 10 ms | 27 ms | 19 ms | 19 ms | 37 ms |
| Q20 | 160 ms | 322 ms | 329 ms | 232 ms | 350 ms |
| Q21 | 177 ms | 303 ms | 285 ms | 288 ms | 441 ms |
| Q22 | 184 ms | 444 ms | 418 ms | 351 ms | 614 ms |
| Q23 | 49 ms | 200 ms | 162 ms | 113 ms | 222 ms |
| Q24 | 17 ms | 60 ms | 54 ms | 41 ms | 79 ms |
| Q25 | 50 ms | 76 ms | 68 ms | 85 ms | 100 ms |
| Q26 | 16 ms | 59 ms | 54 ms | 41 ms | 86 ms |
| Q27 | 175 ms | 290 ms | 290 ms | 408 ms | 389 ms |
| Q28 | 390 ms | 1.89 s | 1.81 s | 674 ms | 995 ms |
| Q29 | 17 ms | 55 ms | 37 ms | 35 ms | 47 ms |
| Q30 | 103 ms | 153 ms | 155 ms | 116 ms | 195 ms |
| Q31 | 108 ms | 237 ms | 207 ms | 164 ms | 235 ms |
| Q32 | 377 ms | 581 ms | 517 ms | 275 ms | 811 ms |
| Q33 | 516 ms | 662 ms | 613 ms | 532 ms | 840 ms |
| Q34 | 512 ms | 674 ms | 632 ms | 531 ms | 889 ms |
| Q35 | 93 ms | 97 ms | 118 ms | 50 ms | 137 ms |
| Q36 | 22 ms | 83 ms | 64 ms | 96 ms | 154 ms |
| Q37 | 22 ms | 70 ms | 54 ms | 52 ms | 100 ms |
| Q38 | 23 ms | 72 ms | 59 ms | 65 ms | 108 ms |
| Q39 | 65 ms | 162 ms | 128 ms | 125 ms | 219 ms |
| Q40 | 11 ms | 42 ms | 27 ms | 38 ms | 57 ms |
| Q41 | 10 ms | 42 ms | 26 ms | 34 ms | 53 ms |
| Q42 | 10 ms | 33 ms | 27 ms | 27 ms | 46 ms |
| **Total** | 5.01 s | 9.09 s | 8.30 s | 6.00 s | 10.79 s |

<!-- /benchmarks -->

<!-- benchmarks: queries clickbench/epyc-7763/warm-session/v2 64 -->

**Warm session**, ClickBench, `v2` files, AMD EPYC 7763. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it. These results are from an earlier set, with Quixote 0.6.0.

| Query | Quixote SQL | DuckDB | DuckDB development build | ClickHouse local | DataFusion |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q00 | 7 ms | 3 ms | 9 ms | 16 ms | 4 ms |
| Q01 | 6 ms | 22 ms | 21 ms | 18 ms | 19 ms |
| Q02 | 9 ms | 22 ms | 18 ms | 27 ms | 25 ms |
| Q03 | 17 ms | 31 ms | 25 ms | 53 ms | 29 ms |
| Q04 | 68 ms | 91 ms | 103 ms | 57 ms | 141 ms |
| Q05 | 139 ms | 136 ms | 128 ms | 84 ms | 183 ms |
| Q06 | 1 ms | 16 ms | 7 ms | 8 ms | 2 ms |
| Q07 | 7 ms | 22 ms | 21 ms | 19 ms | 28 ms |
| Q08 | 101 ms | 118 ms | 135 ms | 111 ms | 178 ms |
| Q09 | 120 ms | 152 ms | 174 ms | 129 ms | 324 ms |
| Q10 | 51 ms | 50 ms | 42 ms | 48 ms | 92 ms |
| Q11 | 54 ms | 54 ms | 45 ms | 53 ms | 99 ms |
| Q12 | 125 ms | 140 ms | 129 ms | 116 ms | 217 ms |
| Q13 | 258 ms | 232 ms | 209 ms | 139 ms | 353 ms |
| Q14 | 141 ms | 150 ms | 131 ms | 112 ms | 231 ms |
| Q15 | 119 ms | 119 ms | 108 ms | 59 ms | 169 ms |
| Q16 | 237 ms | 266 ms | 239 ms | 150 ms | 353 ms |
| Q17 | 18 ms | 282 ms | 55 ms | 50 ms | 348 ms |
| Q18 | 428 ms | 481 ms | 434 ms | 243 ms | 721 ms |
| Q19 | 9 ms | 24 ms | 11 ms | 15 ms | 31 ms |
| Q20 | 264 ms | 359 ms | 374 ms | 278 ms | 366 ms |
| Q21 | 233 ms | 390 ms | 348 ms | 339 ms | 421 ms |
| Q22 | 251 ms | 572 ms | 459 ms | 396 ms | 579 ms |
| Q23 | 121 ms | 318 ms | 248 ms | 276 ms | 240 ms |
| Q24 | 27 ms | 53 ms | 48 ms | 41 ms | 80 ms |
| Q25 | 42 ms | 67 ms | 59 ms | 69 ms | 103 ms |
| Q26 | 18 ms | 56 ms | 48 ms | 45 ms | 82 ms |
| Q27 | 185 ms | 346 ms | 344 ms | 499 ms | 533 ms |
| Q28 | 420 ms | 2.00 s | 1.88 s | 723 ms | 980 ms |
| Q29 | 13 ms | 61 ms | 36 ms | 31 ms | 38 ms |
| Q30 | 96 ms | 139 ms | 140 ms | 122 ms | 200 ms |
| Q31 | 115 ms | 223 ms | 204 ms | 179 ms | 240 ms |
| Q32 | 390 ms | 589 ms | 521 ms | 252 ms | 814 ms |
| Q33 | 650 ms | 723 ms | 680 ms | 643 ms | 862 ms |
| Q34 | 650 ms | 734 ms | 695 ms | 649 ms | 891 ms |
| Q35 | 92 ms | 101 ms | 118 ms | 46 ms | 135 ms |
| Q36 | 46 ms | 92 ms | 61 ms | 113 ms | 148 ms |
| Q37 | 30 ms | 71 ms | 49 ms | 51 ms | 91 ms |
| Q38 | 54 ms | 79 ms | 59 ms | 81 ms | 109 ms |
| Q39 | 104 ms | 154 ms | 115 ms | 148 ms | 220 ms |
| Q40 | 15 ms | 46 ms | 24 ms | 48 ms | 59 ms |
| Q41 | 12 ms | 43 ms | 24 ms | 38 ms | 53 ms |
| Q42 | 12 ms | 34 ms | 24 ms | 34 ms | 47 ms |
| **Total** | 5.75 s | 9.66 s | 8.60 s | 6.61 s | 10.84 s |

<!-- /benchmarks -->

</details>

### First run

In first runs Quixote and ClickHouse are about even. `clickhouse-local` takes <!-- benchmarks: ratio clickbench/epyc-7763/first-run/v1 64 clickhouse-local quixote-sql-open -->about as long as<!-- /benchmarks -->
Quixote SQL on the `v1` files and <!-- benchmarks: ratio clickbench/epyc-7763/first-run/v2 64 clickhouse-local quixote-sql-open -->1.03 times as long as<!-- /benchmarks -->
Quixote SQL on the `v2` files. Starting threads, getting fresh memory and reading footers take a larger part of the time here.

**On the server, all engines ran this part in turns in one night,** one round after the other. On some days every new process starts more slowly on this
machine: the same version of ClickHouse took 7.8 s on 25 December and 8.2 s on the 28th, with the `v1` files. With rounds of different days, the day could
decide between engines that are so close.
[Both versions of ClickHouse, in turns](https://github.com/kenn-io/quixote/tree/benchmark-data/investigations/2026-12-28-clickbench-first-runs).

<!-- benchmarks: fastest clickbench/epyc-7763/first-run 64 quixote-sql-open -->

**First run**, ClickBench, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Fastest engine | `v1` files | `v2` files |
| --- | --- | --- |
| Quixote SQL | 26, all others | 26, all others |
| ClickHouse local | 17: Q04, Q05, Q08, Q09, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q18, Q30, Q32, Q33, Q34, Q35 | 17: Q04, Q05, Q08, Q09, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q18, Q32, Q33, Q34, Q35, Q39 |

<!-- /benchmarks -->

<!-- benchmarks: threads clickbench/epyc-7763/first-run -->

**First run**, ClickBench, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Engine | Files | 64 threads |
| --- | --- | ---: |
| Quixote SQL 0.6.0 | v1 | 7.98 s |
| Quixote SQL 0.6.0 | v2 | 8.83 s |
| DuckDB 2.0.1 | v1 | 12.54 s |
| DuckDB 2.0.1 | v2 | 13.26 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 12.12 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 12.57 s |
| ClickHouse local 26.12.9.19 | v1 | 8.31 s |
| DataFusion 56.0.0 | v1 | 13.12 s |
| DataFusion 56.0.0 | v2 | 12.92 s |

No row for `v2`, because it changes the total by no more than the rounds differ: ClickHouse local.

<!-- /benchmarks -->

<details markdown="1">
<summary>First run, time per query at 64 threads</summary>

<!-- benchmarks: queries clickbench/epyc-7763/first-run/v1 64 -->

**First run**, ClickBench, `v1` files, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Query | Quixote SQL | DuckDB | DuckDB development build | ClickHouse local | DataFusion |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q00 | 15 ms | 53 ms | 48 ms | 56 ms | 41 ms |
| Q01 | 28 ms | 72 ms | 58 ms | 58 ms | 57 ms |
| Q02 | 32 ms | 82 ms | 75 ms | 68 ms | 71 ms |
| Q03 | 32 ms | 96 ms | 94 ms | 92 ms | 77 ms |
| Q04 | 168 ms | 184 ms | 190 ms | 100 ms | 208 ms |
| Q05 | 263 ms | 230 ms | 217 ms | 138 ms | 250 ms |
| Q06 | 11 ms | 70 ms | 62 ms | 40 ms | 40 ms |
| Q07 | 30 ms | 72 ms | 84 ms | 60 ms | 64 ms |
| Q08 | 178 ms | 198 ms | 239 ms | 174 ms | 242 ms |
| Q09 | 207 ms | 243 ms | 279 ms | 196 ms | 443 ms |
| Q10 | 144 ms | 126 ms | 142 ms | 94 ms | 148 ms |
| Q11 | 155 ms | 139 ms | 137 ms | 98 ms | 154 ms |
| Q12 | 269 ms | 234 ms | 229 ms | 186 ms | 285 ms |
| Q13 | 423 ms | 351 ms | 331 ms | 216 ms | 410 ms |
| Q14 | 271 ms | 245 ms | 244 ms | 199 ms | 295 ms |
| Q15 | 218 ms | 203 ms | 219 ms | 115 ms | 224 ms |
| Q16 | 403 ms | 380 ms | 374 ms | 280 ms | 425 ms |
| Q17 | 34 ms | 381 ms | 145 ms | 84 ms | 419 ms |
| Q18 | 606 ms | 650 ms | 599 ms | 386 ms | 826 ms |
| Q19 | 30 ms | 85 ms | 82 ms | 60 ms | 76 ms |
| Q20 | 193 ms | 399 ms | 376 ms | 290 ms | 424 ms |
| Q21 | 213 ms | 407 ms | 374 ms | 336 ms | 509 ms |
| Q22 | 253 ms | 570 ms | 513 ms | 414 ms | 675 ms |
| Q23 | 90 ms | 293 ms | 259 ms | 166 ms | 267 ms |
| Q24 | 37 ms | 139 ms | 110 ms | 92 ms | 133 ms |
| Q25 | 69 ms | 152 ms | 136 ms | 142 ms | 155 ms |
| Q26 | 37 ms | 143 ms | 120 ms | 92 ms | 140 ms |
| Q27 | 221 ms | 376 ms | 366 ms | 456 ms | 466 ms |
| Q28 | 526 ms | 1.98 s | 1.96 s | 880 ms | 1.05 s |
| Q29 | 35 ms | 102 ms | 101 ms | 72 ms | 78 ms |
| Q30 | 199 ms | 252 ms | 250 ms | 188 ms | 250 ms |
| Q31 | 200 ms | 356 ms | 318 ms | 226 ms | 301 ms |
| Q32 | 508 ms | 747 ms | 712 ms | 342 ms | 861 ms |
| Q33 | 705 ms | 813 ms | 785 ms | 634 ms | 921 ms |
| Q34 | 721 ms | 833 ms | 816 ms | 631 ms | 933 ms |
| Q35 | 168 ms | 175 ms | 220 ms | 102 ms | 190 ms |
| Q36 | 51 ms | 133 ms | 148 ms | 106 ms | 189 ms |
| Q37 | 34 ms | 101 ms | 114 ms | 76 ms | 131 ms |
| Q38 | 33 ms | 90 ms | 116 ms | 78 ms | 140 ms |
| Q39 | 100 ms | 192 ms | 219 ms | 120 ms | 300 ms |
| Q40 | 27 ms | 67 ms | 84 ms | 63 ms | 90 ms |
| Q41 | 22 ms | 69 ms | 89 ms | 61 ms | 83 ms |
| Q42 | 20 ms | 68 ms | 83 ms | 56 ms | 78 ms |
| **Total** | 7.98 s | 12.54 s | 12.12 s | 8.31 s | 13.12 s |

<!-- /benchmarks -->

<!-- benchmarks: queries clickbench/epyc-7763/first-run/v2 64 -->

**First run**, ClickBench, `v2` files, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Query | Quixote SQL | DuckDB | DuckDB development build | ClickHouse local | DataFusion |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q00 | 14 ms | 57 ms | 44 ms | 52 ms | 33 ms |
| Q01 | 24 ms | 65 ms | 58 ms | 52 ms | 56 ms |
| Q02 | 31 ms | 85 ms | 88 ms | 62 ms | 60 ms |
| Q03 | 33 ms | 102 ms | 95 ms | 91 ms | 66 ms |
| Q04 | 174 ms | 169 ms | 190 ms | 97 ms | 196 ms |
| Q05 | 270 ms | 228 ms | 224 ms | 140 ms | 248 ms |
| Q06 | 10 ms | 62 ms | 57 ms | 38 ms | 33 ms |
| Q07 | 25 ms | 66 ms | 87 ms | 56 ms | 59 ms |
| Q08 | 179 ms | 190 ms | 231 ms | 169 ms | 231 ms |
| Q09 | 204 ms | 240 ms | 269 ms | 188 ms | 442 ms |
| Q10 | 142 ms | 141 ms | 127 ms | 98 ms | 140 ms |
| Q11 | 151 ms | 130 ms | 131 ms | 103 ms | 148 ms |
| Q12 | 266 ms | 231 ms | 228 ms | 180 ms | 282 ms |
| Q13 | 403 ms | 335 ms | 323 ms | 215 ms | 403 ms |
| Q14 | 289 ms | 247 ms | 239 ms | 186 ms | 288 ms |
| Q15 | 224 ms | 200 ms | 204 ms | 112 ms | 218 ms |
| Q16 | 408 ms | 380 ms | 367 ms | 222 ms | 413 ms |
| Q17 | 44 ms | 369 ms | 137 ms | 97 ms | 411 ms |
| Q18 | 604 ms | 628 ms | 569 ms | 318 ms | 778 ms |
| Q19 | 31 ms | 59 ms | 99 ms | 49 ms | 53 ms |
| Q20 | 303 ms | 501 ms | 465 ms | 413 ms | 427 ms |
| Q21 | 325 ms | 533 ms | 444 ms | 467 ms | 494 ms |
| Q22 | 324 ms | 713 ms | 592 ms | 527 ms | 670 ms |
| Q23 | 173 ms | 405 ms | 374 ms | 387 ms | 291 ms |
| Q24 | 38 ms | 132 ms | 100 ms | 91 ms | 129 ms |
| Q25 | 92 ms | 148 ms | 137 ms | 118 ms | 145 ms |
| Q26 | 40 ms | 131 ms | 108 ms | 92 ms | 135 ms |
| Q27 | 284 ms | 488 ms | 461 ms | 553 ms | 581 ms |
| Q28 | 547 ms | 2.05 s | 1.98 s | 888 ms | 1.02 s |
| Q29 | 32 ms | 86 ms | 97 ms | 70 ms | 70 ms |
| Q30 | 183 ms | 249 ms | 238 ms | 185 ms | 245 ms |
| Q31 | 190 ms | 346 ms | 303 ms | 241 ms | 281 ms |
| Q32 | 522 ms | 758 ms | 703 ms | 317 ms | 856 ms |
| Q33 | 839 ms | 899 ms | 862 ms | 757 ms | 919 ms |
| Q34 | 811 ms | 914 ms | 885 ms | 752 ms | 935 ms |
| Q35 | 171 ms | 167 ms | 214 ms | 98 ms | 182 ms |
| Q36 | 92 ms | 135 ms | 142 ms | 119 ms | 194 ms |
| Q37 | 42 ms | 96 ms | 97 ms | 70 ms | 109 ms |
| Q38 | 74 ms | 116 ms | 116 ms | 90 ms | 140 ms |
| Q39 | 150 ms | 210 ms | 214 ms | 145 ms | 306 ms |
| Q40 | 28 ms | 67 ms | 94 ms | 66 ms | 81 ms |
| Q41 | 22 ms | 69 ms | 94 ms | 60 ms | 76 ms |
| Q42 | 20 ms | 66 ms | 88 ms | 56 ms | 72 ms |
| **Total** | 8.83 s | 13.26 s | 12.57 s | 9.09 s | 12.92 s |

<!-- /benchmarks -->

</details>

## TPC-H on a mini-PC

An AMD Ryzen AI 9 HX 370 with 12 cores and 28 GB of memory.

**At SF 100 this machine compares more than the engines.** The files take 24 GB. We read them into
memory first, but an engine that needs much memory itself pushes them out and reads them from the
disk again. That favors engines that need little, and Quixote is one of them. To compare the
engines without this effect, look at [the server](#tpc-h-sf-100-on-a-server), or at SF 10 below.
The times at SF 100 are still those of Quixote 0.6.0. The machine had 8 GB of swap space then and has none now, so do not compare them with later ones.

<details markdown="1">
<summary>What each engine read from the disk at SF 100</summary>

<!-- benchmarks: disk tpch-100/ryzen-ai-9-hx-370/first-run 12 -->

**First run**, TPC-H SF 100, AMD Ryzen AI 9 HX 370. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Engine | Files | Total | Read from the disk by all queries once |
| --- | --- | ---: | ---: |
| Quixote SQL 0.6.0 | v1 | 32.16 s | 0 GB |
| Quixote SQL 0.6.0 | v2 | 16.00 s | 0 GB |
| Quixote plans 0.6.0 | v1 | 27.54 s | 0 GB |
| Quixote plans 0.6.0 | v2 | 12.70 s | 0 GB |
| DuckDB 2.0.1 | v1 | 65.58 s | 0 GB |
| DuckDB 2.0.1 | v2 | 44.95 s | 0 GB |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 67.59 s | 9 GB |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 47.40 s | 10 GB |
| ClickHouse local 26.12.9.19 | v1 | 460.71 s | 66 GB |
| ClickHouse local 26.12.9.19 | v2 | 431.25 s | 63 GB |
| DataFusion 56.0.0 | v1 | 129.87 s | 10 GB |
| DataFusion 56.0.0 | v2 | 112.22 s | 10 GB |
| Polars plans 2.2.0 | v1 | 55.36 s | 0 GB |
| Polars plans 2.2.0 | v2 | 49.58 s | 0 GB |

<!-- /benchmarks -->

</details>

### Warm session

<!-- benchmarks: threads tpch-100/ryzen-ai-9-hx-370/warm-session -->

**Warm session**, TPC-H SF 100, AMD Ryzen AI 9 HX 370. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it. These results are from an earlier set, with Quixote 0.6.0.

| Engine | Files | 12 threads |
| --- | --- | ---: |
| Quixote SQL 0.6.0 | v1 | 32.77 s |
| Quixote SQL 0.6.0 | v2 | 16.29 s |
| Quixote plans 0.6.0 | v1 | 27.97 s |
| Quixote plans 0.6.0 | v2 | 13.04 s |
| DuckDB 2.0.1 | v1 | 63.86 s |
| DuckDB 2.0.1 | v2 | 43.12 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 65.68 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 43.82 s |
| ClickHouse local 26.12.9.19 | v1 | 344.09 s |
| DataFusion 56.0.0 | v1 | 127.20 s |
| DataFusion 56.0.0 | v2 | 111.28 s |
| Polars plans 2.2.0 | v1 | 56.39 s |
| Polars plans 2.2.0 | v2 | 51.20 s |

No row for `v2`, because it changes the total by no more than the rounds differ: ClickHouse local.

<!-- /benchmarks -->

<!-- benchmarks: threads tpch-10/ryzen-ai-9-hx-370/warm-session -->

**Warm session**, TPC-H SF 10, AMD Ryzen AI 9 HX 370. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it.

| Engine | Files | 12 threads |
| --- | --- | ---: |
| Quixote SQL 0.8.0 | v1 | 3.21 s |
| Quixote SQL 0.8.0 | v2 | 1.46 s |
| Quixote plans 0.8.0 | v1 | 2.76 s |
| Quixote plans 0.8.0 | v2 | 1.21 s |
| DuckDB 2.0.1 | v1 | 6.22 s |
| DuckDB 2.0.1 | v2 | 4.03 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 5.95 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 3.72 s |
| ClickHouse local 26.12.11.7 | v1 | 10.43 s |
| ClickHouse local 26.12.11.7 | v2 | 8.27 s |
| DataFusion 56.0.0 | v1 | 11.63 s |
| DataFusion 56.0.0 | v2 | 9.71 s |
| Polars plans 2.2.0 | v1 | 4.82 s |
| Polars plans 2.2.0 | v2 | 4.36 s |

<!-- /benchmarks -->

<!-- benchmarks: threads tpch-1/ryzen-ai-9-hx-370/warm-session -->

**Warm session**, TPC-H SF 1, AMD Ryzen AI 9 HX 370. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it.

| Engine | Files | 12 threads |
| --- | --- | ---: |
| Quixote SQL 0.8.0 | v1 | 0.37 s |
| Quixote SQL 0.8.0 | v2 | 0.22 s |
| Quixote plans 0.8.0 | v1 | 0.34 s |
| Quixote plans 0.8.0 | v2 | 0.19 s |
| DuckDB 2.0.1 | v1 | 0.73 s |
| DuckDB 2.0.1 | v2 | 0.56 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 0.71 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 0.53 s |
| ClickHouse local 26.12.11.7 | v1 | 1.24 s |
| DataFusion 56.0.0 | v1 | 1.25 s |
| DataFusion 56.0.0 | v2 | 1.11 s |
| Polars plans 2.2.0 | v1 | 0.57 s |
| Polars plans 2.2.0 | v2 | 0.52 s |

No row for `v2`, because it changes the total by no more than the rounds differ: ClickHouse local.

<!-- /benchmarks -->

### First run

<!-- benchmarks: threads tpch-100/ryzen-ai-9-hx-370/first-run -->

**First run**, TPC-H SF 100, AMD Ryzen AI 9 HX 370. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Engine | Files | 12 threads |
| --- | --- | ---: |
| Quixote SQL 0.6.0 | v1 | 32.16 s |
| Quixote SQL 0.6.0 | v2 | 16.00 s |
| Quixote plans 0.6.0 | v1 | 27.54 s |
| Quixote plans 0.6.0 | v2 | 12.70 s |
| DuckDB 2.0.1 | v1 | 65.58 s |
| DuckDB 2.0.1 | v2 | 44.95 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 67.59 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 47.40 s |
| ClickHouse local 26.12.9.19 | v1 | 460.71 s |
| ClickHouse local 26.12.9.19 | v2 | 431.25 s |
| DataFusion 56.0.0 | v1 | 129.87 s |
| DataFusion 56.0.0 | v2 | 112.22 s |
| Polars plans 2.2.0 | v1 | 55.36 s |
| Polars plans 2.2.0 | v2 | 49.58 s |

<!-- /benchmarks -->

<!-- benchmarks: threads tpch-10/ryzen-ai-9-hx-370/first-run -->

**First run**, TPC-H SF 10, AMD Ryzen AI 9 HX 370. Each query runs in a new process. The time includes registering its tables.

| Engine | Files | 12 threads |
| --- | --- | ---: |
| Quixote SQL 0.8.0 | v1 | 3.41 s |
| Quixote SQL 0.8.0 | v2 | 1.57 s |
| Quixote plans 0.8.0 | v1 | 2.71 s |
| Quixote plans 0.8.0 | v2 | 1.29 s |
| DuckDB 2.0.1 | v1 | 5.98 s |
| DuckDB 2.0.1 | v2 | 4.23 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 5.86 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 4.03 s |
| ClickHouse local 26.12.11.7 | v1 | 12.63 s |
| ClickHouse local 26.12.11.7 | v2 | 10.62 s |
| DataFusion 56.0.0 | v1 | 11.68 s |
| DataFusion 56.0.0 | v2 | 10.01 s |
| Polars plans 2.2.0 | v1 | 5.35 s |
| Polars plans 2.2.0 | v2 | 4.34 s |

<!-- /benchmarks -->

<!-- benchmarks: threads tpch-1/ryzen-ai-9-hx-370/first-run -->

**First run**, TPC-H SF 1, AMD Ryzen AI 9 HX 370. Each query runs in a new process. The time includes registering its tables.

| Engine | Files | 12 threads |
| --- | --- | ---: |
| Quixote SQL 0.8.0 | v1 | 0.47 s |
| Quixote SQL 0.8.0 | v2 | 0.28 s |
| Quixote plans 0.8.0 | v1 | 0.42 s |
| Quixote plans 0.8.0 | v2 | 0.26 s |
| DuckDB 2.0.1 | v1 | 0.94 s |
| DuckDB 2.0.1 | v2 | 0.70 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 0.87 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 0.66 s |
| ClickHouse local 26.12.11.7 | v1 | 1.67 s |
| ClickHouse local 26.12.11.7 | v2 | 1.48 s |
| DataFusion 56.0.0 | v1 | 1.52 s |
| DataFusion 56.0.0 | v2 | 1.36 s |
| Polars plans 2.2.0 | v1 | 0.86 s |
| Polars plans 2.2.0 | v2 | 0.77 s |

<!-- /benchmarks -->

## ClickBench on a mini-PC

On the mini-PC, with 12 cores, Quixote SQL has the lowest total: <!-- benchmarks: time clickbench/ryzen-ai-9-hx-370/warm-session/v1 12 quixote-sql-open -->17.11 s<!-- /benchmarks --> on the `v1` files,
and `clickhouse-local` takes <!-- benchmarks: time clickbench/ryzen-ai-9-hx-370/warm-session/v1 12 clickhouse-local -->21.90 s<!-- /benchmarks -->.

The [files and their limits](#clickbench-on-a-server) are the same as on the server.

### Warm session

<!-- benchmarks: threads clickbench/ryzen-ai-9-hx-370/warm-session -->

**Warm session**, ClickBench, AMD Ryzen AI 9 HX 370. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it.

| Engine | Files | 12 threads |
| --- | --- | ---: |
| Quixote SQL 0.8.0 | v1 | 17.11 s |
| Quixote SQL 0.8.0 | v2 | 20.43 s |
| DuckDB 2.0.1 | v1 | 29.01 s |
| DuckDB 2.0.1 | v2 | 29.54 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 26.55 s |
| ClickHouse local 26.12.11.7 | v1 | 21.90 s |
| ClickHouse local 26.12.11.7 | v2 | 23.59 s |
| DataFusion 56.0.0 | v1 | 42.98 s |

No row for `v2`, because it changes the total by no more than the rounds differ: DuckDB development build, DataFusion.

<!-- /benchmarks -->

### First run

<!-- benchmarks: threads clickbench/ryzen-ai-9-hx-370/first-run -->

**First run**, ClickBench, AMD Ryzen AI 9 HX 370. Each query runs in a new process. The time includes registering its tables.

| Engine | Files | 12 threads |
| --- | --- | ---: |
| Quixote SQL 0.8.0 | v1 | 17.30 s |
| Quixote SQL 0.8.0 | v2 | 20.99 s |
| DuckDB 2.0.1 | v1 | 29.81 s |
| DuckDB 2.0.1 | v2 | 30.52 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 27.70 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 28.31 s |
| ClickHouse local 26.12.11.7 | v1 | 22.46 s |
| ClickHouse local 26.12.11.7 | v2 | 24.32 s |
| DataFusion 56.0.0 | v1 | 43.33 s |

No row for `v2`, because it changes the total by no more than the rounds differ: DataFusion.

<!-- /benchmarks -->

## TPC-H on a laptop

An Apple M5 Max with 18 cores, 6 of them fast, and 128 GB of memory. A laptop is less steady than
other machines: other programs may use up to two and a half cores, and its speed changes with its temperature
and from day to day. All times here are from one night, 30 to 31 December. Differences of a few percent between engines mean nothing here.

**ClickHouse takes longer over the `v2` files here than its version before.** We ran 26.12.9.19 and 26.12.11.7 in turns at SF 10, five rounds each: 3.4 to 3.7 s with the older one and 4.0 to
4.2 s with the newer one. So it is not a setting of ours, and we do not know the reason. On ClickBench, and on the other two machines, the versions take about the same time.
[Both versions, in turns](https://github.com/kenn-io/quixote/tree/benchmark-data/investigations/2026-12-31-clickhouse-26.12.9-and-26.12.11-on-a-laptop).

### Warm session

<!-- benchmarks: threads tpch-100/m5max/warm-session -->

**Warm session**, TPC-H SF 100, Apple M5 Max. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it. These results are from an earlier set, with Quixote 0.7.2.

| Engine | Files | 18 threads |
| --- | --- | ---: |
| Quixote SQL 0.7.2 | v1 | 16.27 s |
| Quixote SQL 0.7.2 | v2 | 10.82 s |
| Quixote plans 0.7.2 | v1 | 14.06 s |
| Quixote plans 0.7.2 | v2 | 8.97 s |
| DuckDB 2.0.1 | v1 | 23.58 s |
| DuckDB 2.0.1 | v2 | 14.16 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 22.84 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 13.12 s |
| ClickHouse local 26.12.11.7 | v1 | 52.44 s |
| DataFusion 56.0.0 | v1 | 30.88 s |
| DataFusion 56.0.0 | v2 | 22.71 s |
| Polars plans 2.2.0 | v1 | 21.17 s |
| Polars plans 2.2.0 | v2 | 15.14 s |

No row for `v2`, because it changes the total by no more than the rounds differ: ClickHouse local.

<!-- /benchmarks -->

<!-- benchmarks: threads tpch-10/m5max/warm-session -->

**Warm session**, TPC-H SF 10, Apple M5 Max. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it. These results are from an earlier set, with Quixote 0.7.2.

| Engine | Files | 18 threads |
| --- | --- | ---: |
| Quixote SQL 0.7.2 | v1 | 1.72 s |
| Quixote SQL 0.7.2 | v2 | 1.12 s |
| Quixote plans 0.7.2 | v1 | 1.51 s |
| Quixote plans 0.7.2 | v2 | 0.93 s |
| DuckDB 2.0.1 | v1 | 2.39 s |
| DuckDB 2.0.1 | v2 | 1.42 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 2.29 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 1.29 s |
| ClickHouse local 26.12.11.7 | v1 | 4.98 s |
| ClickHouse local 26.12.11.7 | v2 | 4.04 s |
| DataFusion 56.0.0 | v1 | 3.08 s |
| DataFusion 56.0.0 | v2 | 2.24 s |
| Polars plans 2.2.0 | v1 | 2.25 s |
| Polars plans 2.2.0 | v2 | 1.50 s |

<!-- /benchmarks -->

<!-- benchmarks: threads tpch-1/m5max/warm-session -->

**Warm session**, TPC-H SF 1, Apple M5 Max. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it. These results are from an earlier set, with Quixote 0.7.2.

| Engine | Files | 18 threads |
| --- | --- | ---: |
| Quixote SQL 0.7.2 | v1 | 0.23 s |
| Quixote SQL 0.7.2 | v2 | 0.18 s |
| Quixote plans 0.7.2 | v1 | 0.21 s |
| Quixote plans 0.7.2 | v2 | 0.16 s |
| DuckDB 2.0.1 | v1 | 0.33 s |
| DuckDB 2.0.1 | v2 | 0.25 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 0.31 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 0.23 s |
| ClickHouse local 26.12.11.7 | v1 | 0.72 s |
| ClickHouse local 26.12.11.7 | v2 | 0.65 s |
| DataFusion 56.0.0 | v1 | 0.37 s |
| DataFusion 56.0.0 | v2 | 0.30 s |
| Polars plans 2.2.0 | v1 | 0.29 s |
| Polars plans 2.2.0 | v2 | 0.24 s |

<!-- /benchmarks -->

### First run

<!-- benchmarks: threads tpch-100/m5max/first-run -->

**First run**, TPC-H SF 100, Apple M5 Max. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.7.2.

| Engine | Files | 18 threads |
| --- | --- | ---: |
| Quixote SQL 0.7.2 | v1 | 16.62 s |
| Quixote SQL 0.7.2 | v2 | 10.99 s |
| Quixote plans 0.7.2 | v1 | 14.25 s |
| Quixote plans 0.7.2 | v2 | 8.97 s |
| DuckDB 2.0.1 | v1 | 25.35 s |
| DuckDB 2.0.1 | v2 | 16.07 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 25.06 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 15.30 s |
| ClickHouse local 26.12.11.7 | v1 | 59.32 s |
| ClickHouse local 26.12.11.7 | v2 | 53.99 s |
| DataFusion 56.0.0 | v1 | 30.75 s |
| DataFusion 56.0.0 | v2 | 22.64 s |
| Polars plans 2.2.0 | v1 | 20.83 s |
| Polars plans 2.2.0 | v2 | 14.79 s |

<!-- /benchmarks -->

<!-- benchmarks: threads tpch-10/m5max/first-run -->

**First run**, TPC-H SF 10, Apple M5 Max. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.7.2.

| Engine | Files | 18 threads |
| --- | --- | ---: |
| Quixote SQL 0.7.2 | v1 | 1.71 s |
| Quixote SQL 0.7.2 | v2 | 1.19 s |
| Quixote plans 0.7.2 | v1 | 1.47 s |
| Quixote plans 0.7.2 | v2 | 0.98 s |
| DuckDB 2.0.1 | v1 | 2.68 s |
| DuckDB 2.0.1 | v2 | 1.77 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 2.63 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 1.72 s |
| ClickHouse local 26.12.11.7 | v1 | 5.78 s |
| ClickHouse local 26.12.11.7 | v2 | 5.03 s |
| DataFusion 56.0.0 | v1 | 3.08 s |
| DataFusion 56.0.0 | v2 | 2.36 s |
| Polars plans 2.2.0 | v1 | 2.13 s |
| Polars plans 2.2.0 | v2 | 1.56 s |

<!-- /benchmarks -->

<!-- benchmarks: threads tpch-1/m5max/first-run -->

**First run**, TPC-H SF 1, Apple M5 Max. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.7.2.

| Engine | Files | 18 threads |
| --- | --- | ---: |
| Quixote SQL 0.7.2 | v1 | 0.26 s |
| Quixote SQL 0.7.2 | v2 | 0.21 s |
| Quixote plans 0.7.2 | v1 | 0.23 s |
| Quixote plans 0.7.2 | v2 | 0.18 s |
| DuckDB 2.0.1 | v1 | 0.45 s |
| DuckDB 2.0.1 | v2 | 0.36 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 0.46 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 0.38 s |
| ClickHouse local 26.12.11.7 | v1 | 0.85 s |
| ClickHouse local 26.12.11.7 | v2 | 0.78 s |
| DataFusion 56.0.0 | v1 | 0.45 s |
| DataFusion 56.0.0 | v2 | 0.37 s |
| Polars plans 2.2.0 | v1 | 0.37 s |
| Polars plans 2.2.0 | v2 | 0.34 s |

<!-- /benchmarks -->

## ClickBench on a laptop

On the laptop `clickhouse-local` has the lowest total: <!-- benchmarks: time clickbench/m5max/warm-session/v1 18 clickhouse-local -->5.44 s<!-- /benchmarks --> on the `v1` files, and
Quixote SQL takes <!-- benchmarks: time clickbench/m5max/warm-session/v1 18 quixote-sql-open -->6.21 s<!-- /benchmarks -->.

The [files and their limits](#clickbench-on-a-server) are the same as on the server.

### Warm session

<!-- benchmarks: threads clickbench/m5max/warm-session -->

**Warm session**, ClickBench, Apple M5 Max. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it. These results are from an earlier set, with Quixote 0.7.2.

| Engine | Files | 18 threads |
| --- | --- | ---: |
| Quixote SQL 0.7.2 | v1 | 6.21 s |
| Quixote SQL 0.7.2 | v2 | 5.87 s |
| DuckDB 2.0.1 | v1 | 10.11 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 9.58 s |
| ClickHouse local 26.12.11.7 | v1 | 5.44 s |
| DataFusion 56.0.0 | v1 | 8.83 s |

No row for `v2`, because it changes the total by no more than the rounds differ: DuckDB, DuckDB development build, ClickHouse local, DataFusion.

<!-- /benchmarks -->

### First run

<!-- benchmarks: threads clickbench/m5max/first-run -->

**First run**, ClickBench, Apple M5 Max. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.7.2.

| Engine | Files | 18 threads |
| --- | --- | ---: |
| Quixote SQL 0.7.2 | v1 | 6.44 s |
| Quixote SQL 0.7.2 | v2 | 6.12 s |
| DuckDB 2.0.1 | v1 | 10.50 s |
| DuckDB 2.0.1 | v2 | 10.29 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 9.81 s |
| ClickHouse local 26.12.11.7 | v1 | 5.83 s |
| ClickHouse local 26.12.11.7 | v2 | 5.66 s |
| DataFusion 56.0.0 | v1 | 9.21 s |

No row for `v2`, because it changes the total by no more than the rounds differ: DuckDB development build, DataFusion.

<!-- /benchmarks -->

## What a first run adds

A first run is slower than a warm session, and not only because an engine reads the footers of
the files. It also pays for fresh memory, for starting threads and for loading code. Three
measurements help to tell the causes apart.

**Registering the tables.** Some engines read the footers when you register a file, and some when
you query it. So compare the totals, not the last column.

<details markdown="1">
<summary>Time to register the tables</summary>

<!-- benchmarks: registering tpch-100/epyc-7763/first-run 64 -->

**First run**, TPC-H SF 100, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Engine | Files | Total | Of which registering tables |
| --- | --- | ---: | ---: |
| Quixote SQL 0.6.0 | v1 | 11.48 s | 0.29 s |
| Quixote SQL 0.6.0 | v2 | 7.66 s | 0.29 s |
| Quixote plans 0.6.0 | v1 | 9.83 s | 0.00 s |
| Quixote plans 0.6.0 | v2 | 6.31 s | 0.00 s |
| DuckDB 2.0.1 | v1 | 25.78 s | 5.42 s |
| DuckDB 2.0.1 | v2 | 20.73 s | 5.50 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 24.51 s | 5.70 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 19.27 s | 5.76 s |
| ClickHouse local 26.12.9.19 | v1 | 41.89 s | 1.51 s |
| ClickHouse local 26.12.9.19 | v2 | 38.02 s | 1.53 s |
| DataFusion 56.0.0 | v1 | 29.62 s | 1.10 s |
| DataFusion 56.0.0 | v2 | 25.32 s | 1.11 s |
| Polars plans 2.2.0 | v1 | 18.34 s | 0.00 s |
| Polars plans 2.2.0 | v2 | 15.30 s | 0.00 s |

<!-- /benchmarks -->

</details>

**Keeping the footers.** DuckDB can keep the footers of Parquet files in memory, and Quixote keeps them
for an opened scan. Each has a row with footers kept and a row without, in both conditions, under
[Settings](#settings).

**Reading the footers.** We counted this in a separate run without a timer. Polars and
`clickhouse-local` read files in a way that this count does not show.

<details markdown="1">
<summary>How often each engine reads a footer</summary>

<!-- benchmarks: reads tpch-100 -->

TPC-H SF 100. The engine reads the footer of one file at most this often in one query.

| Engine | First run | Warm session |
| --- | ---: | ---: |
| DuckDB, parquet_metadata_cache = true |  | 0 |
| DuckDB development build, parquet_metadata_cache = true |  | 0 |
| DataFusion, pushdown_filters = true, metadata_cache_limit = '4G' |  | 0 |
| DuckDB, default settings |  | 3 (Q21) |
| DataFusion, default settings |  | 192 (Q21) |
| DuckDB development build, default settings |  | 3 (Q21) |
| Quixote SQL, opened scans |  | 0 |
| Quixote SQL, default settings |  | 1 |
| Quixote plans, hand-written plans |  | 2 (Q17) |
| Quixote SQL with declared keys, opened scans, declared primary keys |  | 0 |

<!-- /benchmarks -->

<!-- benchmarks: reads clickbench -->

ClickBench. The engine reads the footer of one file at most this often in one query.

| Engine | First run | Warm session |
| --- | ---: | ---: |
| DuckDB, parquet_metadata_cache = true | 1 | 0 |
| DuckDB development build, parquet_metadata_cache = true | 1 | 0 |
| DataFusion, pushdown_filters = true, metadata_cache_limit = '4G' | 1 | 0 |
| DuckDB, default settings | 2 (Q42) | 2 (Q23) |
| DataFusion, default settings |  | 0 |
| DuckDB development build, default settings |  | 2 (Q23) |

<!-- /benchmarks -->

</details>

## Settings

One rule holds for every engine, Quixote included. An engine runs with its default
settings. We change a setting only if that makes the engine faster over the whole suite,
and we show both totals. No engine may reuse the result of a query, whole or in part.
[How each engine is built](https://github.com/kenn-io/quixote/blob/main/docs/benchmarking.md#how-each-engine-is-built) says which
processors the packages are made for.

<details markdown="1">
<summary>Every setting that we compared, with its total</summary>

<!-- benchmarks: settings tpch-100/epyc-7763/warm-session/v1 64 -->

**Warm session**, TPC-H SF 100, `v1` files, AMD EPYC 7763. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it.

| Engine | Settings | Stays in memory between queries | Total |
| --- | --- | --- | ---: |
| Quixote plans 0.8.0 | hand-written plans | nothing | 8.08 s |
| Quixote SQL 0.8.0 | default settings | nothing | 9.56 s |
| Quixote SQL 0.8.0 | opened scans | footers | 9.29 s |
| Quixote SQL with declared keys 0.8.0 | opened scans, declared primary keys | footers | 8.60 s |
| Polars plans 2.2.0 | hand-written lazy queries | nothing | 16.08 s |
| DuckDB 2.0.1 | default settings | nothing | 24.33 s |
| DuckDB 2.0.1 | [parquet_metadata_cache = true](https://duckdb.org/docs/2.0/configuration/overview.html) | footers | 18.69 s |
| DuckDB development build 2.1.0.dev2612211253 | default settings | nothing | 21.84 s* |
| DuckDB development build 2.1.0.dev2612211253 | [parquet_metadata_cache = true](https://duckdb.org/docs/2.0/configuration/overview.html) | footers | 16.68 s |
| DataFusion 56.0.0 | default settings | up to 50 MB of footers, and statistics | 42.79 s* |
| DataFusion 56.0.0 | [pushdown_filters = true, metadata_cache_limit = '4G'](https://datafusion.apache.org/user-guide/configs.html#tuning-guide) | footers and statistics | 28.27 s |
| ClickHouse local 26.12.11.7 | [use_query_condition_cache = 0](https://clickhouse.com/docs/concepts/features/tools-and-utilities/clickhouse-local) | footers, schemas, row counts and the sizes of earlier joins | 30.20 s |

\* One round. All other times are medians over at least three.

<!-- /benchmarks -->

<!-- benchmarks: settings tpch-100/epyc-7763/first-run/v1 64 -->

**First run**, TPC-H SF 100, `v1` files, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Engine | Settings | Stays in memory between queries | Total |
| --- | --- | --- | ---: |
| Quixote plans 0.6.0 | hand-written plans | nothing | 9.83 s |
| Quixote SQL 0.6.0 | default settings | nothing | 11.49 s |
| Quixote SQL 0.6.0 | opened scans | footers | 11.48 s |
| Quixote SQL with declared keys 0.6.0 | opened scans, declared primary keys | footers | 10.87 s |
| Polars plans 2.2.0 | hand-written lazy queries | nothing | 18.34 s |
| DuckDB 2.0.1 | default settings | nothing | 32.31 s |
| DuckDB 2.0.1 | [parquet_metadata_cache = true](https://duckdb.org/docs/2.0/configuration/overview.html) | footers | 25.78 s |
| DuckDB development build 2.1.0.dev2612211253 | [parquet_metadata_cache = true](https://duckdb.org/docs/2.0/configuration/overview.html) | footers | 24.51 s |
| DataFusion 56.0.0 | [pushdown_filters = true, metadata_cache_limit = '4G'](https://datafusion.apache.org/user-guide/configs.html#tuning-guide) | footers and statistics | 29.62 s |
| ClickHouse local 26.12.9.19 | [use_query_condition_cache = 0](https://clickhouse.com/docs/concepts/features/tools-and-utilities/clickhouse-local) | footers, schemas, row counts and the sizes of earlier joins | 41.89 s |

<!-- /benchmarks -->

<!-- benchmarks: settings clickbench/epyc-7763/warm-session/v1 64 -->

**Warm session**, ClickBench, `v1` files, AMD EPYC 7763. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it. These results are from an earlier set, with Quixote 0.6.0.

| Engine | Settings | Stays in memory between queries | Total |
| --- | --- | --- | ---: |
| Quixote SQL 0.6.0 | default settings | nothing | 5.27 s |
| Quixote SQL 0.6.0 | opened scans | footers | 5.01 s |
| DuckDB 2.0.1 | default settings | nothing | 9.47 s |
| DuckDB 2.0.1 | [parquet_metadata_cache = true](https://duckdb.org/docs/2.0/configuration/overview.html) | footers | 9.09 s |
| DuckDB development build 2.1.0.dev2612211253 | default settings | nothing | 8.48 s* |
| DuckDB development build 2.1.0.dev2612211253 | [parquet_metadata_cache = true](https://duckdb.org/docs/2.0/configuration/overview.html) | footers | 8.30 s |
| DataFusion 56.0.0 | default settings | up to 50 MB of footers, and statistics | 12.46 s* |
| DataFusion 56.0.0 | [pushdown_filters = true, metadata_cache_limit = '4G'](https://datafusion.apache.org/user-guide/configs.html#tuning-guide) | footers and statistics | 10.79 s |
| ClickHouse local 26.12.9.19 | [use_query_condition_cache = 0](https://clickhouse.com/docs/concepts/features/tools-and-utilities/clickhouse-local) | footers, schemas, row counts and the sizes of earlier joins | 6.00 s |

\* One round. All other times are medians over at least three.

<!-- /benchmarks -->

<!-- benchmarks: settings clickbench/epyc-7763/first-run/v1 64 -->

**First run**, ClickBench, `v1` files, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables. These results are from an earlier set, with Quixote 0.6.0.

| Engine | Settings | Stays in memory between queries | Total |
| --- | --- | --- | ---: |
| Quixote SQL 0.6.0 | default settings | nothing | 7.97 s |
| Quixote SQL 0.6.0 | opened scans | footers | 7.98 s |
| DuckDB 2.0.1 | default settings | nothing | 12.66 s |
| DuckDB 2.0.1 | [parquet_metadata_cache = true](https://duckdb.org/docs/2.0/configuration/overview.html) | footers | 12.54 s |
| DuckDB development build 2.1.0.dev2612211253 | [parquet_metadata_cache = true](https://duckdb.org/docs/2.0/configuration/overview.html) | footers | 12.12 s |
| DataFusion 56.0.0 | [pushdown_filters = true, metadata_cache_limit = '4G'](https://datafusion.apache.org/user-guide/configs.html#tuning-guide) | footers and statistics | 13.12 s |
| ClickHouse local 26.12.9.19 | [use_query_condition_cache = 0](https://clickhouse.com/docs/concepts/features/tools-and-utilities/clickhouse-local) | footers, schemas, row counts and the sizes of earlier joins | 8.31 s |

<!-- /benchmarks -->

</details>

- **Versions.** Every engine runs in its newest stable release of 29 December 2026, or of the 27th beside Quixote 0.6.0.
  DataFusion 55.0.0 cannot read the `v2` files that DuckDB writes, and 56.0.0 can. Quixote
  could not read them either until [#368](https://github.com/kenn-io/quixote/pull/368).
- **DuckDB** can keep the footers of Parquet files in memory. That is off by default. We
  turn it on, and Quixote keeps its footers too.
- **DataFusion** evaluates filters while it reads, and gets a larger cache for footers.
- **ClickHouse** remembers how large the hash tables of a join became, and orders the joins
  of the next run with that. The whole suite is not faster without it, so we leave it on, as it is by default.
  `clickhouse-local` is a command-line program. Our script for such programs starts one process for each query, runs the query once
  untimed in it, and then times it. ClickHouse can also keep which parts of a file passed a filter. That is a part of a result, so it is off.
- **chDB** is almost the same engine as ClickHouse, in a Python package. We measured it like all others until 0.6.0. On the server and the
  mini-PC it was within 6% of ClickHouse in every table, so we no longer run it. [The results that we have](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12).

- **Memory.** Every engine uses its own default limit. For Quixote that is a fifth of the memory
  of the machine for one query, and it writes no temporary files. At 64 threads its largest query needs
  <!-- benchmarks: peak tpch-100/epyc-7763/warm-session/v1 64 quixote-sql-open -->2.5 GiB<!-- /benchmarks --> on
  TPC-H SF 100 and
  <!-- benchmarks: peak clickbench/epyc-7763/warm-session/v1 64 quixote-sql-open -->6.3 GiB<!-- /benchmarks --> on
  ClickBench.
  Quixote [keeps memory that a query has freed](python.md#memory-between-queries) for the next one, for a few
  seconds and up to 8 GiB. That saves the time to ask the system for it. It keeps no data and no results.

**Declared keys.** You can [tell Quixote the primary key](sql.md#declare-a-primary-key) of
a table. It then plans some queries better, and it does not check that the key is unique.
No other engine here gets such a hint, so the tables do not use it. In a warm session with the keys of
the TPC-H specification, Quixote SQL takes <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 quixote-sql-open-keys -->8.60 s<!-- /benchmarks --> on the
`v1` files and <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v2 64 quixote-sql-open-keys -->5.13 s<!-- /benchmarks --> on the
`v2` files at 64 threads.

**Our scripts and the engines' own clients.** We measure the Python packages, because that is what
most people install. For Quixote it is the package from PyPI. Until 0.6.0 the server and the
mini-PC had a build of our own, which was [within 3% of the package](https://github.com/kenn-io/quixote/tree/benchmark-data/investigations/2026-12-27-builds-and-commits).
A script of ours can slow an engine down, so we also run the queries through the
engine's own client, in warm sessions. If the two are more than 5% apart, we find out why before we
publish anything. PyArrow only holds the results.

<details markdown="1">
<summary>Our scripts beside the engines' own clients</summary>

<!-- benchmarks: clients -->

| Engine | Data | Machine | Our script | Its own client | Difference |
| --- | --- | --- | ---: | ---: | ---: |
| DuckDB 2.0.1 (parquet_metadata_cache = true) | ClickBench | AMD EPYC 7763 | 9.10 s | 8.88 s | +2.5% |
| DuckDB 2.0.1 (parquet_metadata_cache = true) | ClickBench | AMD Ryzen AI 9 HX 370 | 29.05 s | 28.66 s | +1.4% |
| DataFusion 56.0.0 (pushdown_filters = true, metadata_cache_limit = '4G') | ClickBench | AMD EPYC 7763 | 10.80 s | 10.26 s | +5.2% |
| DataFusion 56.0.0 (pushdown_filters = true, metadata_cache_limit = '4G') | ClickBench | AMD Ryzen AI 9 HX 370 | 43.50 s | 40.76 s | +6.7% |
| DuckDB 2.0.1 (default settings) | ClickBench | AMD EPYC 7763 | 9.43 s | 9.28 s | +1.7% |
| DuckDB 2.0.1 (default settings) | ClickBench | AMD Ryzen AI 9 HX 370 | 29.55 s | 29.23 s | +1.1% |
| DataFusion 56.0.0 (default settings) | ClickBench | AMD EPYC 7763 | 12.46 s | 12.11 s | +2.8% |
| DataFusion 56.0.0 (default settings) | ClickBench | AMD Ryzen AI 9 HX 370 | 53.39 s | 51.66 s | +3.3% |
| DuckDB 2.0.1 (parquet_metadata_cache = true) | TPC-H SF 1 | AMD Ryzen AI 9 HX 370 | 0.73 s | 0.72 s | +1.8% |
| DataFusion 56.0.0 (pushdown_filters = true, metadata_cache_limit = '4G') | TPC-H SF 1 | AMD Ryzen AI 9 HX 370 | 1.25 s | 1.31 s | -4.6% |
| DuckDB 2.0.1 (default settings) | TPC-H SF 1 | AMD Ryzen AI 9 HX 370 | 0.78 s | 0.74 s | +4.5% |
| DataFusion 56.0.0 (default settings) | TPC-H SF 1 | AMD Ryzen AI 9 HX 370 | 1.23 s | 1.36 s | -9.5% |
| DuckDB 2.0.1 (parquet_metadata_cache = true) | TPC-H SF 10 | AMD Ryzen AI 9 HX 370 | 6.27 s | 6.11 s | +2.7% |
| DataFusion 56.0.0 (pushdown_filters = true, metadata_cache_limit = '4G') | TPC-H SF 10 | AMD Ryzen AI 9 HX 370 | 11.69 s | 12.26 s | -4.6% |
| DuckDB 2.0.1 (default settings) | TPC-H SF 10 | AMD Ryzen AI 9 HX 370 | 6.58 s | 6.39 s | +3.0% |
| DataFusion 56.0.0 (default settings) | TPC-H SF 10 | AMD Ryzen AI 9 HX 370 | 13.38 s | 15.01 s | -10.9% |
| DuckDB 2.0.1 (parquet_metadata_cache = true) | TPC-H SF 100 | AMD EPYC 7763 | 18.73 s | 18.65 s | +0.4% |
| DuckDB 2.0.1 (parquet_metadata_cache = true) | TPC-H SF 100 | AMD Ryzen AI 9 HX 370 | 64.07 s | 63.57 s | +0.8% |
| DataFusion 56.0.0 (pushdown_filters = true, metadata_cache_limit = '4G') | TPC-H SF 100 | AMD EPYC 7763 | 27.53 s | 30.32 s | -9.2% |
| DataFusion 56.0.0 (pushdown_filters = true, metadata_cache_limit = '4G') | TPC-H SF 100 | AMD Ryzen AI 9 HX 370 | 128.15 s | 133.52 s | -4.0% |
| DuckDB 2.0.1 (default settings) | TPC-H SF 100 | AMD EPYC 7763 | 24.37 s | 24.34 s | +0.1% |
| DuckDB 2.0.1 (default settings) | TPC-H SF 100 | AMD Ryzen AI 9 HX 370 | 67.28 s | 66.66 s | +0.9% |
| DataFusion 56.0.0 (default settings) | TPC-H SF 100 | AMD EPYC 7763 | 42.79 s | 47.42 s | -9.8% |
| DataFusion 56.0.0 (default settings) | TPC-H SF 100 | AMD Ryzen AI 9 HX 370 | 180.31 s | 193.44 s | -6.8% |

DataFusion, ClickBench: the Python package takes as long without our script: script 10.82 s, plain package 10.81 s, client 10.30 s (with filter pushdown, 64 threads, EPYC 7763). The two contain different versions of the memory allocator.

DataFusion, TPC-H: the Python package takes as long without our script: script 26.94 s, plain package 26.88 s, client 31.32 s (SF 100 with filter pushdown, 64 threads, EPYC 7763). The two contain different versions of the memory allocator.

<!-- /benchmarks -->

</details>

## Rounds that differed

On the server the totals of an engine's rounds are usually within 1% of each other, and nearly always within 4%.
These are the largest exceptions, and we have not proved the reason for any of them. We say what we saw, on our machine and in
our runs, and claim nothing more about these engines. All rounds are in the medians. No table shows the longer times,
because most rounds of every row had the usual ones.

- **ClickHouse, Q9 and Q5 of TPC-H.** With the sizes of earlier joins, Q9 usually takes much less time in a warm session than in a
  first run: about 2 s and 7 s on the server at 64 threads with the `v1` files. In 8 of our 42 warm sessions there with versions 26.12.2.9 and 26.12.7.8
  it took three to four and a half times as long as usual, in all three timed runs.
  In 18 sessions with 26.12.9.19 that did not happen. With 26.12.11.7 it happened in 2 of 27: with 16 threads and the `v1` files the suite took
  88.8 and 88.9 s in them, and 77.4 to 77.7 s in the other three.
  On the laptop, one of 16 sessions with 26.12.7.8 or 26.12.9.19 had 82 to 87 s for Q9 instead of about 2.5 s. In five others, one of the three runs of Q5 took
  92 to 95 s instead of about 7 s. In one of 10 sessions with 26.12.11.7, one run of Q5 took 102 s. We recorded no plans in these sessions, so we do not know the reason.
  [Every session](https://github.com/kenn-io/quixote/tree/benchmark-data/investigations/2026-12-22-clickhouse-remembered-sizes).
- **DataFusion, Q18 and Q21 of TPC-H.** One of four warm sessions with the `v2` files at 64 threads took 27.2 s, and the others 23.5 to
  23.8 s. The files were in memory, enough memory was free, and no other program was busy. We suspect large memory pages. Since 25
  December we count how many of them the system hands out, and in later sessions DataFusion took longer when it had got fewer, most of
  all in these two queries: 104.8 s with 114,000 pages at 8 threads, and 98.9 s and 99.6 s with 172,000 or more. We have no count for the
  session of 27.2 s. On 29 and 30 December, two of four sessions with the `v1` files took 29.9 s and 30.7 s, and the others 27.5 and 27.6 s. Most of the
  difference was in the same two queries, and again we have no count.
  [What we recorded](https://github.com/kenn-io/quixote/tree/benchmark-data/investigations/2026-12-26-datafusion-one-longer-session).
- **ClickHouse on the laptop, at the beginning.** Its first two warm sessions on TPC-H SF 100 took 70.5 and 59.0 s over the `v1` files, and the next three 51.3 to 51.6 s.
  Over the `v2` files it was 50.7 and 50.3 s, and then 45.0 to 46.6 s. Nearly every query took longer. The other engines ran in turns with it, and their first rounds are at most 10% above
  the later ones.
- **DataFusion on the mini-PC.** One of four rounds of first runs on ClickBench with the `v2` files took 51.0 s, and the others 43 s. In that round it read
  159 GB from the disk, and nothing in the others. DuckDB and ClickHouse read from the disk in the same half hour as well, so the machine was short of memory then.

## What surprised us

- Our own script made DuckDB plan each query twice, and read the footers of its files
  twice. A trace of the file reads showed it.
- The program that writes a Parquet file can matter as much as its encodings.
- One session of an engine can differ from the next one, although nothing around it changed. We had written that
  something no longer happens after we had looked at one session on each of two machines. That was too few.
- An update can change more than a setting. On TPC-H SF 100
  chDB 4.5.1 took 56 s in a warm session, and 4.6.0 takes 32 s.
- A setting that did not help one version of DataFusion made the next one much faster. We
  now compare the settings again for every version.
- Our script started a new Quixote runtime for every run, where DuckDB kept one connection.
  That made Quixote look up to 8% slower than a program would see it.
- A Python package can contain a later version of an engine than its number says.
- In first runs on ClickBench, chDB seemed to need a second more for every query. The second was ours: Python
  loaded pandas while our clock ran. The number was the same in every round, so repeating it did not help. We
  noticed it because ClickHouse, with almost the same engine, was seven times as fast.

The measurements behind this are
[on the `benchmark-data` branch](https://github.com/kenn-io/quixote/tree/benchmark-data/investigations).

## Raw results

This is not an audited TPC-H result. Every number on this page is written by
[a script](https://github.com/kenn-io/quixote/blob/main/scripts/publish_benchmarks.py) from
these results, and <!-- benchmarks: summary_file -->[`benchmarks.json`](https://github.com/kenn-io/quixote/blob/73da34e61e4b98b13568e89a564e472c253e26d3/benchmarks.json)<!-- /benchmarks --> holds all of them:

<!-- benchmarks: sources -->

- [`sets/2026-12-31/epyc-7763/others`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12-31/epyc-7763/others)
- [`sets/2026-12-31/epyc-7763/quixote`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12-31/epyc-7763/quixote)
- [`sets/2026-12/epyc-7763/others/warm-session/tpch-100-v1/others-round-1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/others/warm-session/tpch-100-v1/others-round-1)
- [`sets/2026-12/epyc-7763/others/warm-session/tpch-100-v1/others-round-2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/others/warm-session/tpch-100-v1/others-round-2)
- [`sets/2026-12/epyc-7763/others/warm-session/tpch-100-v2/others-round-1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/others/warm-session/tpch-100-v2/others-round-1)
- [`sets/2026-12/epyc-7763/others/warm-session/tpch-100-v2/others-round-2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/others/warm-session/tpch-100-v2/others-round-2)
- [`sets/2026-12/epyc-7763/others/warm-session/tpch-100-v2/others-round-3`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/others/warm-session/tpch-100-v2/others-round-3)
- [`sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v1/others-round-1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v1/others-round-1)
- [`sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v1/others-round-2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v1/others-round-2)
- [`sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v2/others-round-1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v2/others-round-1)
- [`sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v2/others-round-2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v2/others-round-2)
- [`sets/2026-12/epyc-7763/others/warm-session/clickbench-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/others/warm-session/clickbench-v1)
- [`sets/2026-12/epyc-7763/others/warm-session/clickbench-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/others/warm-session/clickbench-v2)
- [`sets/2026-12/epyc-7763/chdb-and-clickhouse/warm-session/clickbench-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/chdb-and-clickhouse/warm-session/clickbench-v1)
- [`sets/2026-12/epyc-7763/chdb-and-clickhouse/warm-session/clickbench-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/chdb-and-clickhouse/warm-session/clickbench-v2)
- [`sets/2026-12/epyc-7763/main/warm-session/clickbench-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/main/warm-session/clickbench-v1)
- [`sets/2026-12/epyc-7763/main/warm-session/clickbench-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/main/warm-session/clickbench-v2)
- [`sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/clickbench-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/clickbench-v1)
- [`sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/clickbench-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/warm-session/clickbench-v2)
- [`sets/2026-12/epyc-7763/others/first-run`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/others/first-run)
- [`sets/2026-12/epyc-7763/chdb-and-clickhouse/first-run`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/chdb-and-clickhouse/first-run)
- [`sets/2026-12/epyc-7763/main/first-run`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/main/first-run)
- [`sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/first-run`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/clickhouse-26.12.9-and-duckdb-2.1/first-run)
- [`sets/2026-12/epyc-7763/clickbench-first-runs-of-one-night/first-run`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/epyc-7763/clickbench-first-runs-of-one-night/first-run)
- [`sets/2026-12-31/ryzen-ai-9-hx-370/others`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12-31/ryzen-ai-9-hx-370/others)
- [`sets/2026-12-31/ryzen-ai-9-hx-370/quixote`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12-31/ryzen-ai-9-hx-370/quixote)
- [`sets/2026-12/ryzen-ai-9-hx-370/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v1)
- [`sets/2026-12/ryzen-ai-9-hx-370/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/clickhouse-26.12.9-and-duckdb-2.1/warm-session/tpch-100-v2)
- [`sets/2026-12/ryzen-ai-9-hx-370/others/warm-session/tpch-100-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/others/warm-session/tpch-100-v1)
- [`sets/2026-12/ryzen-ai-9-hx-370/others/warm-session/tpch-100-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/others/warm-session/tpch-100-v2)
- [`sets/2026-12/ryzen-ai-9-hx-370/chdb-and-clickhouse/warm-session/tpch-100-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/chdb-and-clickhouse/warm-session/tpch-100-v1)
- [`sets/2026-12/ryzen-ai-9-hx-370/chdb-and-clickhouse/warm-session/tpch-100-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/chdb-and-clickhouse/warm-session/tpch-100-v2)
- [`sets/2026-12/ryzen-ai-9-hx-370/main/warm-session/tpch-100-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/main/warm-session/tpch-100-v1)
- [`sets/2026-12/ryzen-ai-9-hx-370/main/warm-session/tpch-100-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/main/warm-session/tpch-100-v2)
- [`sets/2026-12/ryzen-ai-9-hx-370/clickhouse-26.12.9-and-duckdb-2.1/first-run/tpch-100-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/clickhouse-26.12.9-and-duckdb-2.1/first-run/tpch-100-v1)
- [`sets/2026-12/ryzen-ai-9-hx-370/clickhouse-26.12.9-and-duckdb-2.1/first-run/tpch-100-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/clickhouse-26.12.9-and-duckdb-2.1/first-run/tpch-100-v2)
- [`sets/2026-12/ryzen-ai-9-hx-370/others/first-run/tpch-100-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/others/first-run/tpch-100-v1)
- [`sets/2026-12/ryzen-ai-9-hx-370/others/first-run/tpch-100-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/others/first-run/tpch-100-v2)
- [`sets/2026-12/ryzen-ai-9-hx-370/chdb-and-clickhouse/first-run/tpch-100-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/chdb-and-clickhouse/first-run/tpch-100-v1)
- [`sets/2026-12/ryzen-ai-9-hx-370/chdb-and-clickhouse/first-run/tpch-100-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/chdb-and-clickhouse/first-run/tpch-100-v2)
- [`sets/2026-12/ryzen-ai-9-hx-370/main/first-run/tpch-100-v1`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/main/first-run/tpch-100-v1)
- [`sets/2026-12/ryzen-ai-9-hx-370/main/first-run/tpch-100-v2`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12/ryzen-ai-9-hx-370/main/first-run/tpch-100-v2)
- [`sets/2026-12-31/m5max/others`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12-31/m5max/others)
- [`sets/2026-12-31/m5max/quixote`](https://github.com/kenn-io/quixote/tree/benchmark-data/sets/2026-12-31/m5max/quixote)
- [What the older of these results are](https://github.com/kenn-io/quixote/blob/benchmark-data/older-results.json)
- [Review of the settings](https://github.com/kenn-io/quixote/blob/benchmark-data/reviews/2026-12-22-engine-settings.md)

<!-- /benchmarks -->

The results of Quixote come from commit <!-- benchmarks: commit -->[`3f960bec`](https://github.com/kenn-io/quixote/commit/3f960bec1ccfea1fb50b2c54a4c717fd363bf164), and [`f403a6a8`](https://github.com/kenn-io/quixote/commit/f403a6a86ff168418675f6b49e0a6686153afda2) and [`4bed95e7`](https://github.com/kenn-io/quixote/commit/4bed95e738982226049b76664ff9f8ba8155d4ba) for warm sessions of ClickBench on AMD EPYC 7763, and [`f403a6a8`](https://github.com/kenn-io/quixote/commit/f403a6a86ff168418675f6b49e0a6686153afda2) and [`4bed95e7`](https://github.com/kenn-io/quixote/commit/4bed95e738982226049b76664ff9f8ba8155d4ba) for first runs of TPC-H SF 100 and ClickBench on AMD EPYC 7763, and [`f403a6a8`](https://github.com/kenn-io/quixote/commit/f403a6a86ff168418675f6b49e0a6686153afda2) and [`4bed95e7`](https://github.com/kenn-io/quixote/commit/4bed95e738982226049b76664ff9f8ba8155d4ba) for warm sessions of TPC-H SF 100 on AMD Ryzen AI 9 HX 370, and [`f403a6a8`](https://github.com/kenn-io/quixote/commit/f403a6a86ff168418675f6b49e0a6686153afda2) and [`4bed95e7`](https://github.com/kenn-io/quixote/commit/4bed95e738982226049b76664ff9f8ba8155d4ba) for first runs of TPC-H SF 100 on AMD Ryzen AI 9 HX 370, and [`0b897f46`](https://github.com/kenn-io/quixote/commit/0b897f46c169d8d841e408a82bb0483570dd1e6f) for Apple M5 Max<!-- /benchmarks -->.
Release 0.6.0 has a few changes after its two commits here, and the totals are [less than 1% apart](https://github.com/kenn-io/quixote/tree/benchmark-data/investigations/2026-12-27-builds-and-commits).
What changed in each release is in the
[changelog](changelog.md). The `benchmark-data` branch has the times of earlier releases as well.
