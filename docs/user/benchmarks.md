# Benchmarks

We run the 22 TPC-H queries in four engines on the same Parquet files: Quixote,
DuckDB, Apache Arrow's Acero and Apache DataFusion. Before timing a query, we
check each engine's answer against a reference result. All of the numbers below
come from one script that you can run on your own machine. See
[Run it yourself](#run-it-yourself).

These numbers are not an official, audited TPC-H result, and they are **not a
fair head-to-head comparison of SQL engines**. Read the caveats below before
drawing conclusions.

## Why hand-written plans are not a fair SQL benchmark

Quixote and Acero run physical plans we wrote by hand
([Quixote's plans](https://github.com/kenn-io/quixote/tree/main/benchmarks/tpch),
[Acero's plans](https://github.com/kenn-io/quixote/blob/main/benchmarks/tpch/bench_acero.py)).
DuckDB and DataFusion take unmodified SQL and plan every query themselves.

That gives Quixote and Acero a large advantage that does not show up in the
elapsed times:

- **No planning work or planning mistakes.** A hand-written plan fixes the join
  order, which side of each hash join is built, which columns are read, where
  filters run, and how correlated subqueries are decorrelated. Choosing those
  automatically from statistics is one of the hardest parts of building a query
  engine, and one poor join-order or build-side choice can slow a query down by
  an order of magnitude.
- **No SQL parsing or optimization time.** DuckDB and DataFusion pay parsing
  and optimization time inside every timed run. Quixote's hand-written plans
  already express the physical pipeline.
- **Quixote's own SQL frontend is much slower today.** Quixote has a
  [SQL frontend](sql.md) that gets the right answer on all 22 TPC-H queries,
  but at SF 100 it is still many times slower than the hand-written plans and
  runs out of memory on several queries. That gap shows how much work remains
  in Quixote's query planner ([help close it](contribute.md)).

Treat these numbers as an **execution-engine check**, not an end-to-end SQL
benchmark. They tell us whether Quixote's Parquet reader, filters, hash joins,
aggregates, sorts and thread scheduler are competitive once a good plan is
known. Including DuckDB and DataFusion alongside Acero keeps the execution
engine honest against strong real-world systems on the same files, and gives us
a target as we build out Quixote's SQL optimizer.

## Core scaling at SF 100 (1 to 64 cores)

<div class="qx-chart" markdown>
![TPC-H SF 100 total time from 1 to 64 cores for Quixote (hand-written plans), DuckDB 2.0.1 (SQL), Arrow Acero 26.0.0 (hand-written plans) and DataFusion 55.0.0 (SQL)](assets/tpch-sf100-scaling-light.svg#only-light)
![TPC-H SF 100 total time from 1 to 64 cores for Quixote (hand-written plans), DuckDB 2.0.1 (SQL), Arrow Acero 26.0.0 (hand-written plans) and DataFusion 55.0.0 (SQL)](assets/tpch-sf100-scaling-dark.svg#only-dark)
</div>

Total median time for all 22 TPC-H queries at SF 100 (23 GiB of Zstd Parquet),
pinned to 1 through 64 physical cores on one socket of a dual AMD EPYC 7763
server (`2026-12-05-755d70a`, other-process CPU at most 0.24% of benchmarked
cores).

| Cores | Quixote (plans) | DuckDB 2.0.1 (SQL) | Acero 26.0.0 (plans) | DataFusion 55.0.0 (SQL) | Quixote peak memory |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 12.88 s | 30.15 s | 100.32 s | 52.11 s | 2,599 MiB |
| 32 | 17.41 s | 37.69 s | 106.18 s | 57.26 s | 1,969 MiB |
| 16 | 28.33 s | 58.30 s | 131.85 s | 91.49 s | 1,333 MiB |
| 8 | 50.61 s | 98.98 s | 189.47 s | 160.86 s | 1,294 MiB |
| 4 | 97.82 s | 179.84 s | 300.14 s | 283.60 s | 1,283 MiB |
| 2 | 192.80 s | 343.63 s | 535.96 s | timed out (90 min) | 1,277 MiB |
| 1 | 383.29 s | 648.16 s | 1,015.55 s | not run | 1,774 MiB |

Quixote scales nearly linearly from 1 to 16 cores (13.5x on 16 cores) and
reaches 29.8x on 64 cores (383.29 s down to 12.88 s). Scaling tapers past 32
cores, with open bottlenecks tracked in
[#120](https://github.com/kenn-io/quixote/issues/120) (Q13) and
[#121](https://github.com/kenn-io/quixote/issues/121) (Q21). DataFusion timed
out at 2 cores after 90 minutes (its Q18 stalls at low thread counts), so its
1-core run was skipped.

Peak memory is the highest working memory that any single query used at that
core count (Q13's per-context count arrays dominate at 32 and 64 cores).

## 8 threads on a workstation and a laptop

<div class="qx-chart" markdown>
![TPC-H SF 100 total time at 8 threads: Quixote (hand-written plans), DuckDB 2.0.1 and DataFusion 55.0 on Linux x86-64 and Apple M4](assets/tpch-sf100-summary-light.svg#only-light)
![TPC-H SF 100 total time at 8 threads: Quixote (hand-written plans), DuckDB 2.0.1 and DataFusion 55.0 on Linux x86-64 and Apple M4](assets/tpch-sf100-summary-dark.svg#only-dark)
</div>

Total time for all 22 queries at three data sizes, using 8 threads. These runs
predate the Acero runner and the core-pinning suite.

| Scale | Machine | Quixote (hand-written) | DuckDB 2.0.1 (SQL) | DataFusion 55.0 (SQL) | Quixote peak memory |
| --- | --- | ---: | ---: | ---: | ---: |
| SF 1 | Linux workstation | 0.58 s | 0.95 s | 1.23 s | 57 MiB |
| SF 1 | Apple M4 laptop | 0.40 s | 0.61 s | 0.82 s | 55 MiB |
| SF 10 | Linux workstation | 4.63 s | 7.74 s | 12.51 s | 178 MiB |
| SF 10 | Apple M4 laptop | 3.97 s | 6.02 s | 9.58 s | 170 MiB |
| SF 100 | Linux workstation | 46.19 s | 77.80 s | 155.68 s | 1,294 MiB |
| SF 100 | Apple M4 laptop | 42.70 s | 63.56 s | 133.22 s | 1,294 MiB |

Peak memory is the most working memory that any one query used.

## How we measure

**The same data.** DuckDB's TPC-H extension generates the tables, and we write
them once as Zstd-compressed Parquet with 65,536 rows per row group. At SF 100
the files total 23 GiB, and `lineitem` has 600 million rows. Every engine reads
those same files from local disk, with the files already in the OS page cache.

**The same answers.** DuckDB also writes the reference answer for each query.
Before timing a query, each runner executes it once and compares the result to
that answer. Decimals must match exactly and floating-point values within a
relative error of 1e-5. A wrong answer stops the run.

**What the time covers.** Each timed run starts from the query plan or SQL text
and ends when the full result is an Arrow table in Python. For DuckDB and
DataFusion this includes parsing and optimizing the SQL. We report the median
of the timed runs: 3 runs at SF 100, 5 at SF 1 and SF 10.

**Plan details for Acero.** Acero's hand-written plans follow Quixote's join
order where Acero supports it. Acero has no cross join, so for Q11, Q15 and Q22
its runner executes one plan to get a single value and passes that value into
the next plan. Both steps are timed.

**Threads and cores.** In the scaling runs, "N cores" means each engine was
told to use N threads and the whole process was bound to N physical cores on
one CPU socket, using memory attached to that socket. The 8-thread runs set the
thread count without binding to cores.

| Engine | Thread settings |
| --- | --- |
| Quixote | `cpu_threads=N`, `io_threads=8` |
| DuckDB 2.0.1 | `threads=N` |
| Arrow Acero (PyArrow 26.0.0) | CPU pool of N threads; I/O pool left at 8 threads |
| DataFusion 55.0.0 | `target_partitions=N`, `TOKIO_WORKER_THREADS=N` |

**What we don't measure.** We do not measure cold-cache reads, concurrent
queries or workloads that spill to disk. Quixote ran with a 16 GiB memory limit
and an 8 GiB per-query budget at SF 100, and no query spilled.

### Hardware

| Machine | CPU | Memory | OS |
| --- | --- | --- | --- |
| Linux server (scaling runs) | 2 × AMD EPYC 7763, 64 cores each; runs used one socket | 512 GiB | Ubuntu Linux |
| Linux workstation | AMD Ryzen Threadripper PRO 5995WX, 64 cores | 512 GiB | Ubuntu Linux |
| Apple M4 laptop | Apple M4, 10 cores | 24 GiB | macOS |

Quixote was built with `-O2 -g0 -DNDEBUG` and picks AVX2 (x86-64) or NEON
(Apple Silicon) kernels at run time.

## Run it yourself

You need [uv](https://docs.astral.sh/uv/), CMake 3.28 or later, Ninja and a
C++20 compiler. Everything else, including Python and each engine at its pinned
version, comes from uv. From a clone of the repository:

```sh
git clone https://github.com/kenn-io/quixote.git
cd quixote
uv run benchmarks/tpch/run.py --scale 10
```

The command checks your tools and tells you how to fix anything missing. It
builds Quixote with the same flags as our runs, generates the data with
DuckDB, and runs all four engines at thread counts that halve from your number
of physical cores. At the end it prints a table like this one and saves it as
`summary.md`, with a scaling chart, in `build/tpch-results/sf10/`:

```text
| Threads | Quixote | DuckDB | Acero | DataFusion |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 4.63 | 7.74 | ... | 12.51 |
```

Run it again to pick up where it stopped. Finished data and runs are kept.
Start with `--scale 1`, which takes a few minutes. SF 10 needs about 3 GiB of
disk. SF 100 needs about 60 GiB while the data is generated, and a full sweep
of four engines down to one core takes several hours. Use `--threads 8` to run
a single thread count and `--engines quixote,quixote-sql,duckdb` to select
specific engines (including Quixote's SQL frontend).

On Linux the runs are bound to physical cores with `numactl` when it is
installed. macOS has no way to bind threads to cores, so there the thread
count is only a request to each engine.

Each result file holds the per-query times, and `suite.json` records the exact
command for every run, the source revision and the machine's load average
before and after. The results behind this page are on the
[`benchmark-data` branch](https://github.com/kenn-io/quixote/tree/benchmark-data),
and `scripts/render_benchmark_charts.py` redraws the charts from a checkout of
it.

## Per-query results at SF 100, 64 cores

Median milliseconds per query on one socket of the dual AMD EPYC 7763 server
(64 pinned physical cores, `2026-12-05-755d70a`). Quixote and Acero run
hand-written plans; DuckDB and DataFusion plan unmodified SQL.

| Query | Quixote (plans) | DuckDB 2.0.1 (SQL) | Acero 26.0.0 (plans) | DataFusion 55.0.0 (SQL) | Quixote peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q01 | 584.8 | 1,208.8 | 3,434.3 | 1,533.6 | 141.1 |
| Q02 | 200.8 | 308.4 | 200.1 | 598.4 | 204.9 |
| Q03 | 668.2 | 1,486.3 | 2,361.5 | 1,833.9 | 894.3 |
| Q04 | 529.9 | 1,096.4 | 1,387.9 | 963.1 | 627.7 |
| Q05 | 716.1 | 1,551.9 | 1,903.0 | 3,005.0 | 402.5 |
| Q06 | 264.2 | 885.3 | 2,549.9 | 806.6 | 85.3 |
| Q07 | 752.1 | 1,514.7 | 2,024.9 | 3,997.8 | 506.8 |
| Q08 | 803.7 | 1,814.1 | 1,952.3 | 3,322.9 | 358.1 |
| Q09 | 1,153.3 | 2,785.8 | 3,709.0 | 5,241.1 | 1,438.6 |
| Q10 | 885.4 | 1,652.8 | 5,449.1 | 2,830.5 | 1,092.1 |
| Q11 | 116.7 | 225.5 | 526.4 | 550.8 | 423.6 |
| Q12 | 359.2 | 1,068.9 | 2,949.6 | 1,229.8 | 163.4 |
| Q13 | 785.1 | 1,272.0 | 8,777.2 | 1,371.0 | 2,599.5 |
| Q14 | 710.3 | 1,157.1 | 2,524.0 | 1,241.0 | 752.9 |
| Q15 | 706.8 | 1,077.3 | 2,916.3 | 1,814.7 | 2,496.6 |
| Q16 | 162.4 | 270.9 | 1,866.6 | 363.9 | 428.5 |
| Q17 | 588.9 | 1,873.9 | 1,203.0 | 4,707.2 | 230.5 |
| Q18 | 335.7 | 2,552.0 | 21,054.0 | 6,418.1 | 174.5 |
| Q19 | 522.0 | 1,181.8 | 2,902.6 | 1,267.7 | 266.2 |
| Q20 | 549.2 | 1,287.3 | 1,850.7 | 1,910.4 | 314.4 |
| Q21 | 1,253.9 | 3,533.0 | 28,506.1 | 6,375.5 | 1,148.0 |
| Q22 | 235.2 | 344.7 | 276.3 | 724.1 | 457.1 |

## Per-query results at SF 100, 8 threads (workstation and M4 laptop)

<div class="qx-chart" markdown>
![Per-query TPC-H SF 100 time at 8 threads for Q01 through Q22 on Linux x86-64 and Apple M4](assets/tpch-sf100-queries-light.svg#only-light)
![Per-query TPC-H SF 100 time at 8 threads for Q01 through Q22 on Linux x86-64 and Apple M4](assets/tpch-sf100-queries-dark.svg#only-dark)
</div>

Median milliseconds per query.

| Query | Linux Quixote | Linux DuckDB | Linux DataFusion | M4 Quixote | M4 DuckDB | M4 DataFusion | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 2,205.4 | 3,293.0 | 5,723.1 | 2,592.1 | 2,830.0 | 4,922.1 | 20.0 |
| Q02 | 456.0 | 735.7 | 1,611.0 | 375.7 | 553.8 | 1,223.0 | 110.6 |
| Q03 | 2,469.8 | 4,076.7 | 4,654.3 | 2,143.2 | 2,971.0 | 3,478.0 | 786.1 |
| Q04 | 1,464.2 | 2,410.7 | 2,259.5 | 1,370.4 | 1,945.0 | 1,587.9 | 472.9 |
| Q05 | 2,833.8 | 4,333.4 | 6,882.7 | 2,581.4 | 3,535.7 | 5,192.0 | 254.0 |
| Q06 | 1,074.8 | 1,810.2 | 2,214.0 | 1,009.3 | 1,434.5 | 1,682.6 | 11.0 |
| Q07 | 2,994.7 | 4,009.0 | 13,157.0 | 2,454.5 | 3,272.4 | 8,867.4 | 349.9 |
| Q08 | 3,514.2 | 5,367.2 | 6,623.9 | 3,429.3 | 4,258.2 | 5,678.3 | 208.1 |
| Q09 | 5,291.0 | 7,319.9 | 11,912.1 | 4,505.0 | 6,365.1 | 10,520.0 | 1,294.3 |
| Q10 | 2,560.8 | 4,332.6 | 5,274.3 | 2,091.5 | 3,253.1 | 5,031.5 | 1,071.8 |
| Q11 | 384.0 | 636.7 | 1,707.2 | 304.3 | 543.7 | 1,240.2 | 410.5 |
| Q12 | 1,422.0 | 2,268.2 | 3,316.8 | 1,581.3 | 1,757.0 | 3,814.2 | 99.8 |
| Q13 | 2,586.1 | 5,117.1 | 6,110.5 | 2,588.6 | 4,844.0 | 4,880.2 | 326.5 |
| Q14 | 1,985.5 | 2,854.8 | 2,653.7 | 2,046.2 | 2,486.3 | 3,035.5 | 642.3 |
| Q15 | 2,125.3 | 2,715.6 | 5,250.8 | 1,956.5 | 2,270.6 | 4,993.9 | 701.3 |
| Q16 | 409.1 | 720.1 | 918.7 | 344.1 | 562.8 | 709.2 | 332.9 |
| Q17 | 1,903.8 | 4,435.3 | 13,610.9 | 1,951.4 | 3,494.2 | 11,555.0 | 135.3 |
| Q18 | 1,509.9 | 6,027.7 | 32,672.2 | 1,272.3 | 4,337.3 | 23,401.5 | 26.0 |
| Q19 | 1,992.2 | 3,066.4 | 4,596.8 | 2,176.6 | 2,701.9 | 3,359.7 | 37.0 |
| Q20 | 2,184.1 | 3,315.9 | 4,375.2 | 2,187.6 | 2,801.2 | 3,881.1 | 202.2 |
| Q21 | 4,252.9 | 7,960.9 | 19,099.4 | 3,307.7 | 6,604.4 | 23,467.7 | 1,084.6 |
| Q22 | 571.8 | 988.5 | 1,050.8 | 428.3 | 739.0 | 696.3 | 261.6 |
