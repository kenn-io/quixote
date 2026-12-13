# Quixote

<div class="qx-hero" markdown>

<p class="qx-lead">
Quixote is a C++20 query engine for Arrow data and Parquet files. Call it from
SQL, Python, ADBC, or C++. It includes a standalone Parquet reader and writer,
a cost-based SQL optimizer, and AVX2 and NEON kernels, with no Arrow C++
dependency. Coding agents wrote most of it under strict test and benchmark
rules, and we want more people pointing their agents at the C++ problems left.
</p>

<div class="qx-actions" markdown>
[Install](installation.md){ .md-button .md-button--primary }
[Benchmarks](benchmarks.md){ .md-button }
[Contribute with your agent](#work-on-a-c20-query-engine-with-your-agent){ .md-button }
[GitHub](https://github.com/kenn-io/quixote){ .md-button }
</div>

</div>

<div class="qx-stats">
<a class="qx-stat" href="benchmarks/#hand-written-plans-vs-sql-sf-100-64-cores">
  <span class="qx-stat__label">TPC-H SF 100 · 64 cores</span>
  <span class="qx-stat__value">13.69 s <em>SQL</em></span>
  <span class="qx-stat__detail">10.93 s plans · 2.20x faster than DuckDB · 2.4 GiB peak</span>
</a>
<a class="qx-stat" href="benchmarks/#clickbench-100m-rows-43-queries">
  <span class="qx-stat__label">ClickBench 100M · M5 Max</span>
  <span class="qx-stat__value">8.54 s <em>SQL</em></span>
  <span class="qx-stat__detail">18 cores · ahead of DataFusion (10.40 s) &amp; DuckDB (10.65 s)</span>
</a>
<a class="qx-stat" href="benchmarks/#apple-m5-max-and-linux-mini-pc-tpc-h">
  <span class="qx-stat__label">3 machines · 65 queries</span>
  <span class="qx-stat__value">22 + 43 <em>verified</em></span>
  <span class="qx-stat__detail">EPYC 64c · Apple M5 Max 18c · Ryzen AI 9 12c (28 GiB)</span>
</a>
</div>

## Benchmarks

Every query in both suites runs on local Parquet files and is verified against
DuckDB reference answers before timing across three quiet machines: a 64-core
AMD EPYC 7763 server, an 18-core Apple M5 Max laptop, and a 12-core AMD Ryzen
AI 9 HX 370 mini-PC with 28 GiB of RAM.

=== "TPC-H scaling"

    <div class="qx-chart" markdown>
    ![TPC-H SF 100 total time from 1 to 64 cores: Quixote plans and Polars plans vs Quixote SQL, DuckDB 2.0.1, DataFusion 55.0.0, and chDB 4.5.1](assets/tpch-sf100-scaling-light.svg#only-light)
    ![TPC-H SF 100 total time from 1 to 64 cores: Quixote plans and Polars plans vs Quixote SQL, DuckDB 2.0.1, DataFusion 55.0.0, and chDB 4.5.1](assets/tpch-sf100-scaling-dark.svg#only-dark)

    <p class="qx-chart-note">
    All 22 TPC-H queries on 23 GiB of Parquet across 1 to 64 pinned physical
    cores on one AMD EPYC 7763 socket. <strong>Quixote SQL</strong> (13.69 s at
    64 cores, 2.4 GiB peak inside an 8 GiB budget) beats DuckDB 2.0.1 (30.15 s),
    DataFusion 55.0 (52.11 s), chDB 4.5.1 (54.04 s), and Polars 2.2.0
    hand-written plans (15.92 s) at every core count from 1 through 64.
    </p>
    </div>

=== "EPYC 64c"

    <div class="qx-chart" markdown>
    ![TPC-H SF 100 total time at 64 cores on AMD EPYC 7763 comparing unmodified SQL engines and hand-written plans](assets/tpch-sf100-64c-summary-light.svg#only-light)
    ![TPC-H SF 100 total time at 64 cores on AMD EPYC 7763 comparing unmodified SQL engines and hand-written plans](assets/tpch-sf100-64c-summary-dark.svg#only-dark)

    <p class="qx-chart-note">
    Unmodified SQL engines (<strong>Quixote SQL 13.69 s</strong>, DuckDB 30.15 s,
    DataFusion 52.11 s, chDB 54.04 s) alongside hand-written plans
    (<strong>Quixote plans 10.93 s</strong>, Polars plans 15.92 s) on 64 pinned
    EPYC cores. Quixote SQL beats DuckDB, DataFusion, and chDB on all 22 queries.
    </p>
    </div>

=== "M5 Max 18c"

    <div class="qx-chart" markdown>
    ![TPC-H SF 100 total time at 18 cores on Apple M5 Max comparing unmodified SQL engines and hand-written plans](assets/tpch-sf100-m5max-18c-summary-light.svg#only-light)
    ![TPC-H SF 100 total time at 18 cores on Apple M5 Max comparing unmodified SQL engines and hand-written plans](assets/tpch-sf100-m5max-18c-summary-dark.svg#only-dark)

    <p class="qx-chart-note">
    Arm NEON kernels on an 18-core Apple M5 Max (128 GiB unified memory).
    <strong>Quixote SQL</strong> finishes all 22 SF 100 queries in 17.51 s
    (1.7 GiB peak), within 1.08x of hand-written plans (16.25 s) and ahead of
    Polars plans (21.85 s), DuckDB (27.15 s), DataFusion (41.49 s), and chDB
    (53.32 s).
    </p>
    </div>

=== "ClickBench"

    <div class="qx-chart" markdown>
    ![ClickBench total time across AMD EPYC 7763 (64 cores), Apple M5 Max (18 cores), and AMD Ryzen AI 9 HX 370 (12 cores) for Quixote SQL, DuckDB 2.0.1, and DataFusion 55.0](assets/clickbench-summary-light.svg#only-light)
    ![ClickBench total time across AMD EPYC 7763 (64 cores), Apple M5 Max (18 cores), and AMD Ryzen AI 9 HX 370 (12 cores) for Quixote SQL, DuckDB 2.0.1, and DataFusion 55.0](assets/clickbench-summary-dark.svg#only-dark)

    <p class="qx-chart-note">
    All 43 ClickBench queries on the 100M-row <code>hits</code> dataset
    (12 GiB of Zstd Parquet, unmodified SQL). Quixote SQL leads on Apple M5 Max
    (<strong>8.54 s</strong> vs. DataFusion 10.40 s and DuckDB 10.65 s), on the
    12-core Linux mini-PC (<strong>26.64 s</strong> vs. DuckDB 29.53 s), and on
    EPYC at 8 and 16 cores; at 64 EPYC cores DuckDB leads (9.65 s vs. 11.54 s).
    </p>
    </div>

=== "ClickBench scaling"

    <div class="qx-chart" markdown>
    ![ClickBench total time from 8 to 64 cores on AMD EPYC 7763 for Quixote SQL, DuckDB 2.0.1, and DataFusion 55.0](assets/clickbench-scaling-light.svg#only-light)
    ![ClickBench total time from 8 to 64 cores on AMD EPYC 7763 for Quixote SQL, DuckDB 2.0.1, and DataFusion 55.0](assets/clickbench-scaling-dark.svg#only-dark)

    <p class="qx-chart-note">
    ClickBench total time across 8 to 64 pinned physical cores on AMD EPYC 7763.
    Quixote SQL leads at 8 cores (31.20 s) and 16 cores (19.06 s) and nearly
    matches DuckDB at 32 cores (13.08 s vs. 12.57 s); high-cardinality string
    <code>GROUP BY</code> scaling past 32 cores is an active focus area.
    </p>
    </div>

| Workload | Machine | Qx plans | Qx SQL | Polars | DuckDB | DataFusion | chDB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H SF 100 | EPYC 7763 (64c) | **10.93 s** | **13.69 s** | 15.92 s | 30.15 s | 52.11 s | 54.04 s |
| TPC-H SF 100 | M5 Max (18c) | **16.25 s** | **17.51 s** | 21.85 s | 27.15 s | 41.49 s | 53.32 s |
| TPC-H SF 100 | Ryzen AI 9 (12c) | **30.00 s** | **32.18 s** | 56.30 s | 69.95 s | 190.53 s | 385.07 s |
| ClickBench | M5 Max (18c) | - | **8.54 s** | - | 10.65 s | 10.40 s | - |
| ClickBench | EPYC 7763 (64c) | - | 11.54 s | - | **9.65 s** | 12.74 s | - |
| ClickBench | Ryzen AI 9 (12c) | - | **26.64 s** | - | 29.53 s | 52.94 s | - |

<div class="qx-actions" markdown>
[Full benchmarks & per-query charts](benchmarks.md){ .md-button }
</div>

## Quickstart

=== "SQL"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine pyarrow
    ```

    ```python
    --8<-- "examples/sql.py"
    ```

=== "Python"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine pyarrow
    ```

    ```python
    --8<-- "examples/getting_started.py"
    ```

=== "ADBC"

    === "Install from PyPI"

        ```sh
        uv venv .venv --python 3.14
        uv pip install --python .venv/bin/python quixote-engine adbc-driver-manager pyarrow
        ```

        ```python
        --8<-- "examples/adbc_query.py"
        ```

    === "Install with dbc"

        ```sh
        dbc install quixote
        uv venv .venv --python 3.14
        uv pip install --python .venv/bin/python adbc-driver-manager pyarrow
        ```

        ```python
        --8<-- "examples/adbc_dbc.py"
        ```

        Once installed with [dbc](https://docs.columnar.tech/dbc/), any ADBC
        driver manager can load `quixote` directly. See
        [ADBC Quickstarts](https://github.com/columnar-tech/adbc-quickstarts)
        to use it in 9+ other languages (C++, C#, Go, Java, JavaScript/TypeScript,
        Kotlin, R, Ruby, Rust, and Scala).

=== "C++20"

    ```sh
    cmake -S examples/cpp -B build/quickstart -G Ninja -DCMAKE_PREFIX_PATH=/path/to/sdk
    cmake --build build/quickstart && ./build/quickstart/quixote_quickstart
    ```

    ```cpp
    --8<-- "examples/cpp/main.cc"
    ```

## Work on a C++20 query engine with your agent

Coding agents wrote the Parquet V1/V2 reader and writer, AVX2 and NEON
operators, DPccp join ordering, hash-join spilling, and ADBC driver. A
maintainer reviews and merges every change.

If you use Claude Code, Codex, or another coding agent and want to work on a
real C++20 query engine, point it at an open issue. The repo supplies the rules
and the verification harness:

- `AGENTS.md` (and `CLAUDE.md`) requires a failing test before each fix, a
  DuckDB reference check for every benchmark query, and a quiet-machine
  measurement for every speed claim.
- `cmake --preset dev` builds fast incremental C++20 binaries with `ccache` and
  `mold`, and `ctest` plus `pytest` verify native, sanitizer, and Python paths.
- `benchmarks/tpch/profile.py` exports Perfetto timelines and diffs operator
  CPU and memory between before and after.

Right now the main open work is closing the remaining 1.25x gap between SQL and
hand-written plans, speeding up multi-key and string `GROUP BY`, and scaling
past 32 cores. Open issues labeled
[`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
each give a baseline measurement and what counts as done.

1. Pick an [`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
   issue and comment on it so nobody else starts the same work.
2. Clone the repo and follow [Contribute with your agent](contribute.md) to set
   up the C++20 toolchain.
3. Start your agent in the checkout with a prompt like:

```text
Read AGENTS.md and GitHub issue #<N>. Reproduce the problem with a failing test
or benchmarks/tpch/profile.py, fix it, run ctest and pytest (including
ASan/UBSan on affected targets), and measure before and after on the same
machine before opening a PR.
```

## What it does

**Takes and returns Arrow data.** Quixote reads Arrow arrays and streams
through the Arrow C Data Interface and hands results back without copying. It
works with PyArrow and Polars across 19 scalar types plus Struct, List,
LargeList, and Map columns.

**Reads and writes Parquet on its own.** The Parquet V1/V2 reader and writer
need no `libarrow` or `libparquet`. Scans skip row groups and pages using
statistics, page indexes, dictionary filtering, and runtime join filters. The
writer supports Zstd, Snappy, LZ4, and Gzip.

**Plans SQL and speaks ADBC.** Write PostgreSQL-style queries, views, tables,
and `COPY ... TO` Parquet with the [SQL frontend](sql.md), or connect from
external tools through the bundled [ADBC 1.1 driver](adbc.md). The
[SQL optimizer](sql.md#query-optimizer) reorders joins from Parquet metadata,
prunes columns top-down, scopes correlated subqueries, and pushes `BETWEEN` and
`OR` predicates into Parquet scans.

**Runs the usual query operations.** Filters, projections, every join type,
grouped aggregates, window functions, set operations, sorting, and bounded
top-K. Inner loops dispatch to AVX2 on x86-64 and NEON on Arm.

**Stays inside a memory budget.** By default Python and ADBC use available CPU
cores and 80% of available memory, with a quarter of that per query, and you
can set explicit bounds on any runtime, session, or query. Sorts, Grace hash
joins, grouped aggregates, and set operations spill temporary runs to disk when
working memory fills up. Pass `profile=True` for per-operator time, rows, and
memory, or export timelines to Perfetto and OTLP.

## Status

Quixote is an alpha release (`0.4.0`) running on a single machine. The Python,
C++, and SQL APIs will change as development continues (see
[SQL optimizer and known limits](sql.md#query-optimizer)).

For coding agents, the full site is published as [llms.txt](llms.txt) and
[llms-full.txt](llms-full.txt).
