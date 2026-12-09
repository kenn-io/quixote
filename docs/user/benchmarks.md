# Benchmarks

We time all 22 TPC-H queries on the same local Parquet files across five
engines: Quixote, Polars, DuckDB, Apache DataFusion, and chDB (embedded
ClickHouse). Before timing any query, the harness checks each engine's answer
against a DuckDB reference result.

Quixote has two rows in these results because it has two entry points, both
measured across 1 to 64 cores inside the same 8 GiB per-query budget at commit
`483c304`. Through unmodified SQL, Quixote finishes all 22 SF 100 queries on 64
cores in 16.15 s (2.7 GiB peak memory). That is 1.87x faster than DuckDB 2.0.1
(30.15 s), 3.23x faster than DataFusion 55.0 (52.11 s), and 3.35x faster than
chDB 4.5.1 (54.04 s), beating all three on every query. When you build the
physical plan directly, Quixote finishes the same 22 queries in 11.97 s
(2.5 GiB peak memory).

## At a glance (SF 100, 64 cores)

23 GiB of Zstd Parquet (`lineitem` has 600 million rows) on one 64-core AMD
EPYC 7763 socket (512 GiB server), warm page cache, median of 3 runs. Every row
passes all 22 queries verified against DuckDB reference answers.

<div class="qx-chart" markdown>
![TPC-H SF 100 total time at 64 cores comparing unmodified SQL engines (Quixote SQL 16.15 s, DuckDB 30.15 s, DataFusion 52.11 s, chDB 54.04 s) and hand-written plans (Quixote plans 11.97 s, Polars plans 15.92 s)](assets/tpch-sf100-64c-summary-light.svg#only-light)
![TPC-H SF 100 total time at 64 cores comparing unmodified SQL engines (Quixote SQL 16.15 s, DuckDB 30.15 s, DataFusion 52.11 s, chDB 54.04 s) and hand-written plans (Quixote plans 11.97 s, Polars plans 15.92 s)](assets/tpch-sf100-64c-summary-dark.svg#only-dark)
</div>

| Engine | Input | Total (22 queries) | Peak working mem |
| --- | --- | ---: | ---: |
| **Quixote** | SQL | **16.15 s** | 2.7 GiB |
| **DuckDB 2.0.1** | SQL | 30.15 s | — |
| **DataFusion 55.0** | SQL | 52.11 s | — |
| **chDB 4.5.1** | SQL | 54.04 s | — |
| **Quixote** | Plans | **11.97 s** | 2.5 GiB |
| **Polars 2.2.0** | Plans | 15.92 s | — |

All six rows come from quiet-machine `suite.py` runs with recorded CPU pinning
and report hashes (both Quixote plans and Quixote SQL ran with a 16 GiB runtime
limit and an 8 GiB per-query budget; Polars, DuckDB, DataFusion, and chDB used
default server memory).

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
from scratch. Closing the remaining 1.35x gap between Quixote's SQL planner and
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
commit `483c304` on the 64-core EPYC server with the default 16 GiB runtime /
8 GiB per-query budget (no query spills):

- **18 of 22 queries run within 1.5x of the hand-written plans.** Three
  queries (Q04, Q14, and Q22) run slightly faster through SQL than through the
  hand-written plans.
- **2 queries remain 2x or slower than the hand-written plans:** Q18 (2.5x,
  0.87 s vs. 0.35 s) and Q21 (2.0x, 2.12 s vs. 1.03 s), with Q17 and Q20 at
  1.6x.
- **Against SQL engines:** Quixote SQL beats DuckDB 2.0.1, DataFusion 55.0,
  and chDB 4.5.1 on all 22 queries.
- **Against Polars 2.2.0 plans:** Quixote plans lead on 15 of 22 queries
  (11.97 s vs. 15.92 s), while Polars plans lead on 7 (Q02, Q04, Q11, Q13,
  Q14, Q17, and Q22).

Median seconds per query (lower is better), with Quixote SQL's peak working
memory per query.

| Query | Qx plans | Polars plans | Qx SQL | SQL/plans | SQL peak | DuckDB | DataFusion | chDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 0.59 s | 1.92 s | 0.63 s | 1.1x | 145 MiB | 1.21 s | 1.53 s | 2.33 s |
| Q02 | 0.19 s | 0.14 s | 0.22 s | 1.2x | 248 MiB | 0.31 s | 0.60 s | 0.45 s |
| Q03 | 0.56 s | 0.78 s | 0.66 s | 1.2x | 791 MiB | 1.49 s | 1.83 s | 2.09 s |
| Q04 | 0.54 s | 0.50 s | 0.52 s | 1.0x | 382 MiB | 1.10 s | 0.96 s | 1.54 s |
| Q05 | 0.66 s | 0.82 s | 0.84 s | 1.3x | 490 MiB | 1.55 s | 3.01 s | 8.03 s |
| Q06 | 0.28 s | 0.35 s | 0.33 s | 1.2x | 85 MiB | 0.89 s | 0.81 s | 1.26 s |
| Q07 | 0.68 s | 0.82 s | 0.94 s | 1.4x | 626 MiB | 1.51 s | 4.00 s | 2.23 s |
| Q08 | 0.77 s | 0.94 s | 0.96 s | 1.2x | 549 MiB | 1.81 s | 3.32 s | 2.22 s |
| Q09 | 1.13 s | 1.53 s | 1.32 s | 1.2x | 1.8 GiB | 2.79 s | 5.24 s | 3.89 s |
| Q10 | 0.63 s | 0.67 s | 0.83 s | 1.3x | 1.5 GiB | 1.65 s | 2.83 s | 2.28 s |
| Q11 | 0.13 s | 0.10 s | 0.16 s | 1.3x | 700 MiB | 0.23 s | 0.55 s | 0.37 s |
| Q12 | 0.37 s | 0.46 s | 0.46 s | 1.2x | 164 MiB | 1.07 s | 1.23 s | 1.95 s |
| Q13 | 0.87 s | 0.75 s | 1.16 s | 1.3x | 2.7 GiB | 1.27 s | 1.37 s | 1.78 s |
| Q14 | 0.69 s | 0.55 s | 0.62 s | 0.9x | 494 MiB | 1.16 s | 1.24 s | 1.40 s |
| Q15 | 0.54 s | 0.55 s | 0.63 s | 1.2x | 2.2 GiB | 1.08 s | 1.81 s | 2.75 s |
| Q16 | 0.15 s | 0.19 s | 0.21 s | 1.4x | 471 MiB | 0.27 s | 0.36 s | 0.34 s |
| Q17 | 0.60 s | 0.48 s | 0.98 s | 1.6x | 150 MiB | 1.87 s | 4.71 s | 2.32 s |
| Q18 | 0.35 s | 1.72 s | 0.87 s | 2.5x | 589 MiB | 2.55 s | 6.42 s | 2.75 s |
| Q19 | 0.47 s | 0.51 s | 0.66 s | 1.4x | 259 MiB | 1.18 s | 1.27 s | 1.79 s |
| Q20 | 0.51 s | 0.62 s | 0.83 s | 1.6x | 336 MiB | 1.29 s | 1.91 s | 1.96 s |
| Q21 | 1.03 s | 1.33 s | 2.12 s | 2.0x | 1.3 GiB | 3.53 s | 6.38 s | 9.89 s |
| Q22 | 0.21 s | 0.17 s | 0.18 s | 0.9x | 318 MiB | 0.34 s | 0.72 s | 0.44 s |
| **Total** | **11.97 s** | **15.92 s** | **16.15 s** | **1.3x** | **2.7 GiB** | **30.15 s** | **52.11 s** | **54.04 s** |

## Core scaling from 1 to 64 cores (SF 100)

<div class="qx-chart" markdown>
![TPC-H SF 100 total time from 1 to 64 cores for Quixote plans and Polars plans vs Quixote SQL, DuckDB 2.0.1, DataFusion 55.0.0, and chDB 4.5.1](assets/tpch-sf100-scaling-light.svg#only-light)
![TPC-H SF 100 total time from 1 to 64 cores for Quixote plans and Polars plans vs Quixote SQL, DuckDB 2.0.1, DataFusion 55.0.0, and chDB 4.5.1](assets/tpch-sf100-scaling-dark.svg#only-dark)
</div>

Total median time for all 22 TPC-H queries at SF 100, pinned to 1 through 64
physical cores on one AMD EPYC 7763 socket.

| Cores | Qx plans | Qx SQL | Polars plans | DuckDB | DataFusion | chDB | Plans peak | SQL peak |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | **11.97 s** | **16.15 s** | 15.92 s | 30.15 s | 52.11 s | 54.04 s | 2.5 GiB | 2.7 GiB |
| 32 | **16.10 s** | **20.26 s** | 22.83 s | 37.69 s | 57.26 s | 68.97 s | 2.0 GiB | 1.9 GiB |
| 16 | **28.14 s** | **32.95 s** | 41.58 s | 58.30 s | 91.49 s | 109.00 s | 1.3 GiB | 1.7 GiB |
| 8 | **50.19 s** | **58.11 s** | 78.21 s | 98.98 s | 160.86 s | 192.93 s | 1.3 GiB | 1.7 GiB |
| 4 | **97.52 s** | **109.97 s** | 147.45 s | 179.84 s | 283.60 s | 366.17 s | 1.3 GiB | 1.6 GiB |
| 2 | **191.76 s** | **213.84 s** | 282.10 s | 343.63 s | timed out (90 min) | 700.87 s | 1.2 GiB | 1.6 GiB |
| 1 | **382.37 s** | **422.42 s** | 543.98 s | 648.16 s | not run | timed out (90 min) | 1.7 GiB | 2.1 GiB |

Quixote plans scale nearly linearly from 1 to 16 cores (13.6x) and reach 31.9x
on 64 cores (Polars plans reach 34.2x). Quixote SQL scales 12.8x to 16 cores
and 26.2x to 64 cores (DuckDB reaches 21.5x), beating DuckDB across every core
count and running faster than Polars plans from 1 through 32 cores (and within
0.23 s at 64 cores). Scaling flattens above 32 cores; open work is tracked in
[#120](https://github.com/kenn-io/quixote/issues/120) (Q13) and
[#121](https://github.com/kenn-io/quixote/issues/121) (Q21). DataFusion timed
out at 2 cores after 90 minutes (its Q18 stalls at low thread counts), so we
skipped its 1-core run; chDB timed out at 1 core after 90 minutes on Q21.

Peak memory is the highest working memory any single query used at that core
count: Q13's per-thread hash state drives the 64-core peak for both plans
(2.5 GiB) and SQL (2.7 GiB).

## Workstation and Apple M4 (8 threads)

Earlier 8-thread runs test smaller data sizes (SF 1 and SF 10) and Apple
Silicon's NEON kernels on a desktop workstation and an M4 laptop. These runs
predate core pinning, the Polars and chDB runners, and the SQL benchmark mode.

<div class="qx-chart" markdown>
![TPC-H SF 100 total time at 8 threads: Quixote (hand-written plans), DuckDB 2.0.1 and DataFusion 55.0 on Linux x86-64 and Apple M4](assets/tpch-sf100-summary-light.svg#only-light)
![TPC-H SF 100 total time at 8 threads: Quixote (hand-written plans), DuckDB 2.0.1 and DataFusion 55.0 on Linux x86-64 and Apple M4](assets/tpch-sf100-summary-dark.svg#only-dark)
</div>

| Scale | Machine | Quixote plans | DuckDB SQL | DataFusion SQL | Peak mem |
| --- | --- | ---: | ---: | ---: | ---: |
| SF 1 | Linux workstation | 0.58 s | 0.95 s | 1.23 s | 57 MiB |
| SF 1 | Apple M4 laptop | 0.40 s | 0.61 s | 0.82 s | 55 MiB |
| SF 10 | Linux workstation | 4.63 s | 7.74 s | 12.51 s | 178 MiB |
| SF 10 | Apple M4 laptop | 3.97 s | 6.02 s | 9.58 s | 170 MiB |
| SF 100 | Linux workstation | 46.19 s | 77.80 s | 155.68 s | 1,294 MiB |
| SF 100 | Apple M4 laptop | 42.70 s | 63.56 s | 133.22 s | 1,294 MiB |

<details markdown="1">
<summary>Per-query breakdown at SF 100, 8 threads (workstation and Apple M4)</summary>

<div class="qx-chart" markdown>
![Per-query TPC-H SF 100 time at 8 threads for Q01 through Q22 on Linux x86-64 and Apple M4](assets/tpch-sf100-queries-light.svg#only-light)
![Per-query TPC-H SF 100 time at 8 threads for Q01 through Q22 on Linux x86-64 and Apple M4](assets/tpch-sf100-queries-dark.svg#only-dark)
</div>

Median seconds per query.

| Query | Linux Qx | Linux DuckDB | Linux DF | M4 Qx | M4 DuckDB | M4 DF | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 2.21 s | 3.29 s | 5.72 s | 2.59 s | 2.83 s | 4.92 s | 20.0 |
| Q02 | 0.46 s | 0.74 s | 1.61 s | 0.38 s | 0.55 s | 1.22 s | 110.6 |
| Q03 | 2.47 s | 4.08 s | 4.65 s | 2.14 s | 2.97 s | 3.48 s | 786.1 |
| Q04 | 1.46 s | 2.41 s | 2.26 s | 1.37 s | 1.95 s | 1.59 s | 472.9 |
| Q05 | 2.83 s | 4.33 s | 6.88 s | 2.58 s | 3.54 s | 5.19 s | 254.0 |
| Q06 | 1.07 s | 1.81 s | 2.21 s | 1.01 s | 1.43 s | 1.68 s | 11.0 |
| Q07 | 2.99 s | 4.01 s | 13.16 s | 2.45 s | 3.27 s | 8.87 s | 349.9 |
| Q08 | 3.51 s | 5.37 s | 6.62 s | 3.43 s | 4.26 s | 5.68 s | 208.1 |
| Q09 | 5.29 s | 7.32 s | 11.91 s | 4.51 s | 6.37 s | 10.52 s | 1,294.3 |
| Q10 | 2.56 s | 4.33 s | 5.27 s | 2.09 s | 3.25 s | 5.03 s | 1,071.8 |
| Q11 | 0.38 s | 0.64 s | 1.71 s | 0.30 s | 0.54 s | 1.24 s | 410.5 |
| Q12 | 1.42 s | 2.27 s | 3.32 s | 1.58 s | 1.76 s | 3.81 s | 99.8 |
| Q13 | 2.59 s | 5.12 s | 6.11 s | 2.59 s | 4.84 s | 4.88 s | 326.5 |
| Q14 | 1.99 s | 2.85 s | 2.65 s | 2.05 s | 2.49 s | 3.04 s | 642.3 |
| Q15 | 2.13 s | 2.72 s | 5.25 s | 1.96 s | 2.27 s | 4.99 s | 701.3 |
| Q16 | 0.41 s | 0.72 s | 0.92 s | 0.34 s | 0.56 s | 0.71 s | 332.9 |
| Q17 | 1.90 s | 4.44 s | 13.61 s | 1.95 s | 3.49 s | 11.55 s | 135.3 |
| Q18 | 1.51 s | 6.03 s | 32.67 s | 1.27 s | 4.34 s | 23.40 s | 26.0 |
| Q19 | 1.99 s | 3.07 s | 4.60 s | 2.18 s | 2.70 s | 3.36 s | 37.0 |
| Q20 | 2.18 s | 3.32 s | 4.38 s | 2.19 s | 2.80 s | 3.88 s | 202.2 |
| Q21 | 4.25 s | 7.96 s | 19.10 s | 3.31 s | 6.60 s | 23.47 s | 1,084.6 |
| Q22 | 0.57 s | 0.99 s | 1.05 s | 0.43 s | 0.74 s | 0.70 s | 261.6 |
| **Total** | **46.19 s** | **77.80 s** | **155.68 s** | **42.70 s** | **63.56 s** | **133.22 s** | — |

</details>

## How we measure

**The same data.** DuckDB's TPC-H extension generates the tables once as
Zstd-compressed Parquet with 65,536 rows per row group. At SF 100 the files
total 23 GiB and `lineitem` has 600 million rows. Every engine reads those same
files from local disk with the OS page cache warm.

**The same answers.** DuckDB writes a reference answer for every query. Before
timing, each runner executes the query once and compares its result against that
reference (exact match for decimals, relative error within 1e-5 for floats). A
mismatch fails the run.

**What the timer covers.** Timing starts from the query plan, `LazyFrame`, or
SQL text and ends when the full result is an Arrow table in Python. For DuckDB,
DataFusion, chDB, and Quixote SQL, that includes SQL parsing and query planning;
for Polars, it includes lazy query optimization and execution in
`.collect(engine="auto")`. We report the median of 3 timed runs at SF 100
(5 at SF 1 and SF 10).

**Declared keys.** Quixote's SQL runner declares the primary keys the TPC-H
specification (clause 1.4.2) defines when it registers the Parquet tables
([how](sql.md#declare-a-primary-key)), enabling functional-dependency
`GROUP BY` reduction and group-below-join planning. Quixote trusts declared
keys without checking. DuckDB, DataFusion, and chDB read the same Parquet files
without declared keys.

**chDB SQL notes.** chDB runs embedded ClickHouse over the same local Parquet
files with stock analyzer and Parquet reader defaults. The runner enables
`join_use_nulls=1` so Q13's `LEFT OUTER JOIN` keeps SQL `NULL` semantics for
unmatched orders, and casts the final 2-row denominator in Q08
(`CAST(sum(volume) AS DOUBLE)`) so ClickHouse's `Decimal(38,4)` division does
not truncate `mkt_share` to 4 decimal places.

**Threads and pinning.** In the scaling runs, "N cores" means the engine is set
to N threads and pinned with `numactl` to N physical cores and local memory on
one CPU socket. Other processes used at most 0.25% of the benchmarked cores
during the scaling sweep. The earlier 8-thread runs set thread counts without
core pinning.

| Engine | Thread settings |
| --- | --- |
| Quixote (plans and SQL) | `cpu_threads=N`, `io_threads=8` |
| Polars 2.2.0 | `POLARS_MAX_THREADS=N`, `collect(engine="auto")` |
| DuckDB 2.0.1 | `threads=N` |
| DataFusion 55.0.0 | `target_partitions=N`, `TOKIO_WORKER_THREADS=N` |
| chDB 4.5.1 (embedded ClickHouse) | `max_threads=N`, `join_use_nulls=1` |

**Memory limits and scope.** We do not measure cold-cache reads, concurrent
queries, or disk spilling. At SF 100, both Quixote hand-written plans and
Quixote SQL ran with `suite.py`'s default 16 GiB runtime limit and 8 GiB
per-query budget (peaking at 2.5 GiB for plans and 2.7 GiB for SQL), and
Polars, DuckDB, DataFusion, and chDB ran with their default memory settings on
the 512 GiB server. No query spilled.

**Hardware and provenance.** Quixote was built with `-O2 -g0 -DNDEBUG` and picks
AVX2 (x86-64) or NEON (Apple Silicon) kernels at run time.

| Machine | CPU | Memory | OS |
| --- | --- | --- | --- |
| Linux server (scaling and SQL) | 2 × AMD EPYC 7763, 64 cores each (one socket used) | 512 GiB | Ubuntu Linux |
| Linux workstation (8 threads) | AMD Ryzen Threadripper PRO 5995WX, 64 cores | 512 GiB | Ubuntu Linux |
| Apple M4 laptop (8 threads) | Apple M4, 10 cores | 24 GiB | macOS |

The published scaling sweeps (with full `suite.json` manifests, source
revisions, dataset hashes, CPU placement, quiet-machine measurements, and
report hashes) are archived on the
[`benchmark-data` branch](https://github.com/kenn-io/quixote/tree/benchmark-data):

- SF 100 Quixote plans and Quixote SQL (`suite.py`, 1 to 64 cores): `tpch/sf100-scaling/2026-12-08-483c304` (commit `483c304`)
- SF 100 Polars 2.2.0 plans (`suite.py`, 1 to 64 cores, same host and dataset hash): `tpch/sf100-scaling/2026-12-06-polars-2.2.0`
- SF 100 chDB 4.5.1 SQL (`suite.py`, 2 to 64 cores, same host and dataset hash): `tpch/sf100-scaling/2026-12-08-chdb-4.5.1`
- SF 100 DuckDB and DataFusion baseline (`suite.py`, 1 to 64 cores, same host and dataset hash): `tpch/sf100-scaling/2026-12-05-755d70a` (also archives Arrow Acero 26.0.0 at 100.32 s on 64 cores, omitted from the headline charts)
- 8-thread workstation and M4 runs: `tpch/sf100-8t` (commit `8c70ca9`)

`scripts/render_benchmark_charts.py` regenerates the 64-core summary, per-query
grouped bar, and six-series scaling SVG charts from a checkout of
`benchmark-data` (with `--scaling-dir
build/benchmark-data/tpch/sf100-scaling/2026-12-08-483c304`, repeatable
`--baseline-dir` flags for `2026-12-06-polars-2.2.0`,
`2026-12-08-chdb-4.5.1`, and `2026-12-05-755d70a`, and
`--exclude-engine acero`).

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
`--engines quixote,quixote-sql,polars,duckdb` at any scale (including SF 100,
where both Quixote plans and Quixote SQL fit inside `run.py`'s default 8 GiB
per-query budget).

On Linux, `numactl` pins runs to physical cores when installed; macOS leaves
scheduling to the OS.
