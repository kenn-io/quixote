# Benchmarks

We time all 22 TPC-H queries on the same local Parquet files across five
engines: Quixote, Polars, DuckDB, Apache Arrow's Acero, and Apache DataFusion.
Before timing any query, the harness checks each engine's answer against a
DuckDB reference result.

Quixote has two rows in these results because it has two entry points. Its
execution engine finishes all 22 SF 100 queries in 12.52 s (2.5 GiB peak
memory) when you build the physical plan directly. In a 64-core diagnostic
snapshot at commit `6337f6b` (before the cost-based join ordering and subquery
passes in [#139](https://github.com/kenn-io/quixote/pull/139),
[#143](https://github.com/kenn-io/quixote/pull/143), and
[#144](https://github.com/kenn-io/quixote/pull/144) landed), its SQL frontend
passed all 22 queries in 201.41 s total with 52.4 GiB peak memory.

## At a glance (SF 100, 64 cores)

23 GiB of Zstd Parquet (`lineitem` has 600 million rows) on one 64-core AMD
EPYC 7763 socket (512 GiB server), warm page cache, median of 3 runs. Every row
passes all 22 queries verified against DuckDB reference answers.

| Engine | Input | Total (22 queries) | Peak working mem |
| --- | --- | ---: | ---: |
| **Quixote** | Plans | **12.52 s** | 2.5 GiB |
| **Polars 2.2.0** | Plans | 15.92 s | — |
| **Acero 26.0** | Plans | 100.32 s | — |
| **Quixote** | SQL (diagnostic) | 201.41 s | 52.4 GiB |
| **DuckDB 2.0.1** | SQL | 30.15 s | — |
| **DataFusion 55.0** | SQL | 52.11 s | — |

The five scaling-suite rows come from quiet-machine `suite.py` runs with
recorded CPU pinning and report hashes (Quixote plans used an 8 GiB per-query
budget; Polars, DuckDB, DataFusion, and Acero used default server memory). The
Quixote SQL row is a diagnostic `eval.py --frontend sql` snapshot run with a
128 GiB budget while SQL optimizer work is still in flight.

**Why hand-written plans and SQL are separate rows.**
[Quixote](https://github.com/kenn-io/quixote/tree/main/benchmarks/tpch) and
[Acero](https://github.com/kenn-io/quixote/blob/main/benchmarks/tpch/bench_acero.py)
run fixed hand-written physical plans that choose the join order, hash-join
build sides, filter placement, and subquery decorrelation ahead of time and pay
no SQL parse or optimization cost.
[Polars](https://github.com/kenn-io/quixote/blob/main/benchmarks/tpch/bench_polars.py)
runs hand-written `LazyFrame` queries that also specify the join order and
subquery structure in Python, while Polars' lazy optimizer (projection and
predicate pushdown, common subplan elimination, and engine selection) still
runs inside every timed `.collect(engine="auto")` call. DuckDB, DataFusion,
and Quixote's SQL frontend take unmodified SQL and plan every query themselves
from scratch. Choosing good join orders and build sides automatically from
table statistics is one of the hardest parts of a query engine, and closing the
gap between Quixote's two rows is our main open priority
([help close it](contribute.md)).

These numbers are an informal engineering benchmark, not an audited TPC-H
result.

## Hand-written plans vs. SQL (SF 100, 64 cores)

A diagnostic `eval.py --frontend sql` run at commit `6337f6b` on the 64-core
EPYC server with a 128 GiB budget passes all 22 queries and illustrates the
baseline before the cost-based join ordering and subquery passes in
[#139](https://github.com/kenn-io/quixote/pull/139),
[#143](https://github.com/kenn-io/quixote/pull/143), and
[#144](https://github.com/kenn-io/quixote/pull/144) landed (note: this SQL
snapshot was captured directly from `eval.py` without a `suite.json` manifest,
so treat the SQL column as a pre-optimizer diagnostic baseline; we will publish
a fresh `suite.py` SQL sweep once the remaining SQL optimizer PRs land):

- **6 queries already matched the execution engine (Q01, Q06, Q12, Q14, Q15, Q16).**
  Quixote SQL ran within 1.1x to 1.6x of the hand-written plans, used 84 MiB
  to 2.4 GiB of memory, and beat DuckDB on all six.
- **16 multi-join, subquery, and complex-`OR` queries were 5x to 45x slower at `6337f6b`.**
  Before cost-based join ordering landed, joins ran in `FROM` order and built
  hash tables on large inputs: Q08, Q09, Q17, and Q21 took 20 s to 35 s and
  30 GiB to 52.4 GiB peak working memory, while the hand-written plans finished
  each in 0.6 s to 1.2 s under 1.5 GiB.

- **Against Polars 2.2.0 on hand-written plans:** Quixote leads on 13 of 22
  queries (most notably Q01 at 0.57 s vs. 1.92 s and Q18 at 0.33 s vs. 1.72 s),
  while Polars leads on 9 (Q02, Q04, Q10, Q11, Q13, Q14, Q15, Q17, and Q22).

Median seconds per query (lower is better), with Quixote SQL's peak working
memory per query.

| Query | Qx plans | Polars | Qx SQL | SQL/plans | SQL peak | DuckDB | DataFusion | Acero |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 0.57 s | 1.92 s | 0.67 s | 1.2x | 133 MiB | 1.21 s | 1.53 s | 3.43 s |
| Q02 | 0.19 s | 0.14 s | 1.13 s | 6.0x | 3.6 GiB | 0.31 s | 0.60 s | 0.20 s |
| Q03 | 0.62 s | 0.78 s | 4.97 s | 8.0x | 14.7 GiB | 1.49 s | 1.83 s | 2.36 s |
| Q04 | 0.53 s | 0.50 s | 8.85 s | 16.6x | 7.7 GiB | 1.10 s | 0.96 s | 1.39 s |
| Q05 | 0.68 s | 0.82 s | 4.12 s | 6.0x | 25.6 GiB | 1.55 s | 3.01 s | 1.90 s |
| Q06 | 0.25 s | 0.35 s | 0.33 s | 1.3x | 84 MiB | 0.89 s | 0.81 s | 2.55 s |
| Q07 | 0.70 s | 0.82 s | 15.39 s | 22.1x | 16.7 GiB | 1.51 s | 4.00 s | 2.02 s |
| Q08 | 0.80 s | 0.94 s | 29.69 s | 37.1x | 29.8 GiB | 1.81 s | 3.32 s | 1.95 s |
| Q09 | 1.14 s | 1.53 s | 35.03 s | 30.8x | 43.2 GiB | 2.79 s | 5.24 s | 3.71 s |
| Q10 | 0.85 s | 0.67 s | 7.26 s | 8.5x | 9.8 GiB | 1.65 s | 2.83 s | 5.45 s |
| Q11 | 0.12 s | 0.10 s | 0.60 s | 4.8x | 684 MiB | 0.23 s | 0.55 s | 0.53 s |
| Q12 | 0.38 s | 0.46 s | 0.46 s | 1.2x | 164 MiB | 1.07 s | 1.23 s | 2.95 s |
| Q13 | 0.79 s | 0.75 s | 8.17 s | 10.3x | 4.9 GiB | 1.27 s | 1.37 s | 8.78 s |
| Q14 | 0.68 s | 0.55 s | 0.80 s | 1.2x | 755 MiB | 1.16 s | 1.24 s | 2.52 s |
| Q15 | 0.69 s | 0.55 s | 0.79 s | 1.1x | 2.4 GiB | 1.08 s | 1.81 s | 2.92 s |
| Q16 | 0.15 s | 0.19 s | 0.23 s | 1.6x | 564 MiB | 0.27 s | 0.36 s | 1.87 s |
| Q17 | 0.62 s | 0.48 s | 19.77 s | 31.9x | 52.4 GiB | 1.87 s | 4.71 s | 1.20 s |
| Q18 | 0.33 s | 1.72 s | 15.04 s | 45.1x | 21.7 GiB | 2.55 s | 6.42 s | 21.05 s |
| Q19 | 0.49 s | 0.51 s | 11.69 s | 23.6x | 1,005 MiB | 1.18 s | 1.27 s | 2.90 s |
| Q20 | 0.54 s | 0.62 s | 8.88 s | 16.6x | 16.6 GiB | 1.29 s | 1.91 s | 1.85 s |
| Q21 | 1.16 s | 1.33 s | 23.50 s | 20.2x | 46.7 GiB | 3.53 s | 6.38 s | 28.51 s |
| Q22 | 0.23 s | 0.17 s | 4.04 s | 17.7x | 3.1 GiB | 0.34 s | 0.72 s | 0.28 s |
| **Total** | **12.52 s** | **15.92 s** | **201.41 s** | **16.1x** | **52.4 GiB** | **30.15 s** | **52.11 s** | **100.32 s** |

## Core scaling from 1 to 64 cores (SF 100)

<div class="qx-chart" markdown>
![TPC-H SF 100 total time from 1 to 64 cores for Quixote, Polars 2.2.0 and Arrow Acero 26.0.0 (hand-written plans) vs DuckDB 2.0.1 and DataFusion 55.0.0 (SQL)](assets/tpch-sf100-scaling-light.svg#only-light)
![TPC-H SF 100 total time from 1 to 64 cores for Quixote, Polars 2.2.0 and Arrow Acero 26.0.0 (hand-written plans) vs DuckDB 2.0.1 and DataFusion 55.0.0 (SQL)](assets/tpch-sf100-scaling-dark.svg#only-dark)
</div>

Total median time for all 22 TPC-H queries at SF 100, pinned to 1 through 64
physical cores on one AMD EPYC 7763 socket.

| Cores | Quixote | Speedup | Polars | DuckDB | DataFusion | Acero | Qx peak |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | **12.52 s** | 30.6x | 15.92 s | 30.15 s | 52.11 s | 100.32 s | 2,587 MiB |
| 32 | **16.78 s** | 22.8x | 22.83 s | 37.69 s | 57.26 s | 106.18 s | 1,944 MiB |
| 16 | **28.57 s** | 13.4x | 41.58 s | 58.30 s | 91.49 s | 131.85 s | 1,321 MiB |
| 8 | **50.35 s** | 7.6x | 78.21 s | 98.98 s | 160.86 s | 189.47 s | 1,293 MiB |
| 4 | **97.80 s** | 3.9x | 147.45 s | 179.84 s | 283.60 s | 300.14 s | 1,283 MiB |
| 2 | **192.31 s** | 2.0x | 282.10 s | 343.63 s | timed out (90 min) | 535.96 s | 1,277 MiB |
| 1 | **382.69 s** | 1.0x | 543.98 s | 648.16 s | not run | 1,015.55 s | 1,774 MiB |

Quixote scales nearly linearly from 1 to 16 cores (13.4x) and reaches 30.6x on
64 cores (Polars reaches 34.2x). Scaling flattens above 32 cores; open work is
tracked in [#120](https://github.com/kenn-io/quixote/issues/120) (Q13) and
[#121](https://github.com/kenn-io/quixote/issues/121) (Q21). DataFusion timed
out at 2 cores after 90 minutes (its Q18 stalls at low thread counts), so we
skipped its 1-core run.

Peak memory is the highest working memory any single query used at that core
count. Q13's per-thread hash state accounts for the jump at 32 and 64 cores.

## Workstation and Apple M4 (8 threads)

Earlier 8-thread runs test smaller data sizes (SF 1 and SF 10) and Apple
Silicon's NEON kernels on a desktop workstation and an M4 laptop. These runs
predate core pinning, the Acero runner, and the SQL benchmark mode.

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
DataFusion, and Quixote SQL, that includes SQL parsing and query planning; for
Polars, it includes lazy query optimization and execution in
`.collect(engine="auto")`. We report the median of 3 timed runs at SF 100
(5 at SF 1 and SF 10).

**Declared keys.** Quixote's SQL runner declares the primary keys the TPC-H
specification defines when it registers the tables
([how](sql.md#declare-a-primary-key)). Quixote trusts them without checking.
DuckDB and DataFusion read the same Parquet files and are given no keys. The
SQL results on this page were measured before the runner declared keys.

**Acero plan notes.** Acero's hand-written plans follow Quixote's join order
where Acero supports it. Acero has no cross join, so for Q11, Q15, and Q22 its
runner executes one plan to compute a scalar value and passes that value into
the next plan, timing both steps.

**Threads and pinning.** In the scaling runs, "N cores" means the engine is set
to N threads and pinned with `numactl` to N physical cores and local memory on
one CPU socket. Other processes used at most 0.24% of the benchmarked cores
during the scaling sweep. The earlier 8-thread runs set thread counts without
core pinning.

| Engine | Thread settings |
| --- | --- |
| Quixote (plans and SQL) | `cpu_threads=N`, `io_threads=8` |
| Polars 2.2.0 | `POLARS_MAX_THREADS=N`, `collect(engine="auto")` |
| DuckDB 2.0.1 | `threads=N` |
| Arrow Acero (PyArrow 26.0.0) | CPU pool of N threads; I/O pool left at 8 threads |
| DataFusion 55.0.0 | `target_partitions=N`, `TOKIO_WORKER_THREADS=N` |

**Memory limits and scope.** We do not measure cold-cache reads, concurrent
queries, or disk spilling. At SF 100, Quixote hand-written plans ran with a
16 GiB runtime limit and 8 GiB per-query budget (peaking at 2.5 GiB), Quixote
SQL ran with a 128 GiB budget (peaking at 52.4 GiB), and Polars, DuckDB,
DataFusion, and Acero ran with their default memory settings on the 512 GiB
server. No query spilled.

**Hardware and provenance.** Quixote was built with `-O2 -g0 -DNDEBUG` and picks
AVX2 (x86-64) or NEON (Apple Silicon) kernels at run time.

| Machine | CPU | Memory | OS |
| --- | --- | --- | --- |
| Linux server (scaling and SQL) | 2 × AMD EPYC 7763, 64 cores each (one socket used) | 512 GiB | Ubuntu Linux |
| Linux workstation (8 threads) | AMD Ryzen Threadripper PRO 5995WX, 64 cores | 512 GiB | Ubuntu Linux |
| Apple M4 laptop (8 threads) | Apple M4, 10 cores | 24 GiB | macOS |

The published scaling sweeps (with full `suite.json` manifests, source
revisions, dataset hashes, CPU placement, quiet-machine measurements, and
report hashes) and the diagnostic SQL snapshot are archived on the
[`benchmark-data` branch](https://github.com/kenn-io/quixote/tree/benchmark-data):

- SF 100 Quixote plans (`suite.py`, 1–64 cores): `tpch/sf100-scaling/2026-12-06-6337f6b` (commit `6337f6b`)
- SF 100 Polars 2.2.0 plans (`suite.py`, 1–64 cores, same host and dataset hash): `tpch/sf100-scaling/2026-12-06-polars-2.2.0`
- SF 100 DuckDB, Acero, and DataFusion baseline (`suite.py`, 1–64 cores, same host and dataset hash): `tpch/sf100-scaling/2026-12-05-755d70a`
- SF 100 Quixote SQL diagnostic snapshot (`eval.py --frontend sql`, 64 cores, 128 GiB budget, raw report without a `suite.json` manifest): `tpch/sf100-scaling/2026-12-06-6337f6b-sql-128g`
- 8-thread workstation and M4 runs: `tpch/sf100-8t` (commit `8c70ca9`)

`scripts/render_benchmark_charts.py` regenerates the five-engine scaling SVG
charts from a checkout of `benchmark-data` (for example with `--scaling-dir
build/benchmark-data/tpch/sf100-scaling/2026-12-06-6337f6b` and repeatable
`--baseline-dir` flags for `2026-12-06-polars-2.2.0` and `2026-12-05-755d70a`).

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
`--engines quixote,quixote-sql,duckdb` at SF 1 or SF 10 to compare hand-written
plans, Quixote SQL, and DuckDB directly.

`run.py` keeps `suite.py`'s default 16 GiB runtime / 8 GiB per-query limits
used for hand-written plans. At SF 100, Quixote SQL currently peaks at 52.4 GiB
and needs a separate `suite.py` run with raised memory limits and a fresh
`--out-dir` (resuming an existing `suite.py` directory rejects changed memory
limits). After `run.py` has built the Quixote package, generate the SF 100
dataset if you do not already have it under `build/tpch-data/sf100`, then run
`suite.py`:

```sh
uv run --no-project benchmarks/tpch/generate.py build/tpch-data/sf100 \
  --scale 100 --threads 64 --timing-runs 1
uv run --no-sync python benchmarks/tpch/suite.py \
  --data-dir build/tpch-data/sf100 \
  --out-dir build/tpch-results/sf100-sql \
  --engines quixote-sql --threads 64 --runs 3 \
  --memory-limit "128 GiB" --query-memory-limit "128 GiB"
```

On Linux, `numactl` pins runs to physical cores when installed; macOS leaves
scheduling to the OS.
