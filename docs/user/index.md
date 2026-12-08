# Quixote

<div class="qx-hero" markdown>

<p class="qx-lead">
Quixote is a C++20 query engine for Arrow data and Parquet files. Call it from
SQL, Python, ADBC, or C++. It ships a standalone Parquet reader and writer, a
cost-based SQL optimizer, and AVX2/NEON execution kernels with no Arrow C++
dependency.
</p>

<div class="qx-actions" markdown>
[Install](installation.md){ .md-button .md-button--primary }
[Benchmarks](benchmarks.md){ .md-button }
[SQL guide](sql.md){ .md-button }
[GitHub](https://github.com/kenn-io/quixote){ .md-button }
</div>

</div>

<div class="qx-stats">
  <div class="qx-stat">
    <div class="qx-stat-value qx-stat-value--sql">17.94 s</div>
    <div class="qx-stat-label">TPC-H SF 100 (SQL)</div>
    <div class="qx-stat-sub">22 queries, 64 cores. 1.68x faster than DuckDB.</div>
  </div>
  <div class="qx-stat">
    <div class="qx-stat-value qx-stat-value--plan">11.95 s</div>
    <div class="qx-stat-label">TPC-H SF 100 (plans)</div>
    <div class="qx-stat-sub">22 queries, 64 cores. 1.33x faster than Polars plans.</div>
  </div>
  <div class="qx-stat">
    <div class="qx-stat-value">5.5 GiB</div>
    <div class="qx-stat-label">Peak SQL memory</div>
    <div class="qx-stat-sub">All 22 SF 100 queries pass inside an 8 GiB budget.</div>
  </div>
  <div class="qx-stat">
    <div class="qx-stat-value">4 APIs</div>
    <div class="qx-stat-label">Arrow-native engine</div>
    <div class="qx-stat-sub">SQL, Python, ADBC, and C++20. Zero-copy interchange.</div>
  </div>
</div>

<div class="qx-chart" markdown>
![TPC-H SF 100 total time from 1 to 64 cores: Quixote, Polars 2.2.0 and Acero (hand-written plans) vs Quixote SQL, DuckDB 2.0.1 and DataFusion 55.0.0 (SQL)](assets/tpch-sf100-scaling-light.svg#only-light)
![TPC-H SF 100 total time from 1 to 64 cores: Quixote, Polars 2.2.0 and Acero (hand-written plans) vs Quixote SQL, DuckDB 2.0.1 and DataFusion 55.0.0 (SQL)](assets/tpch-sf100-scaling-dark.svg#only-dark)

<p class="qx-chart-note">
All 22 TPC-H queries on 23 GiB of Parquet across 1 to 64 pinned physical cores
on one AMD EPYC 7763 socket. <strong>Quixote SQL</strong> (17.94 s at 64 cores,
5.5 GiB peak), DuckDB (30.15 s), and DataFusion (52.11 s) plan unmodified SQL
from scratch. <strong>Quixote</strong> (11.95 s, 2.5 GiB peak) and Acero
(100.32 s) run hand-written physical plans, and Polars (15.92 s) runs
hand-written <code>LazyFrame</code> queries through its lazy optimizer.
<a href="benchmarks/#hand-written-plans-vs-sql-sf-100-64-cores">See the per-query grouped bar chart and full methodology</a>.
</p>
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

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine adbc-driver-manager pyarrow
    ```

    ```python
    --8<-- "examples/adbc_query.py"
    ```

=== "C++20"

    ```sh
    cmake -S examples/cpp -B build/quickstart -G Ninja -DCMAKE_PREFIX_PATH=/path/to/sdk
    cmake --build build/quickstart && ./build/quickstart/quixote_quickstart
    ```

    ```cpp
    --8<-- "examples/cpp/main.cc"
    ```

## What it does

**Takes and returns Arrow data.** Quixote reads Arrow arrays and streams through
the Arrow C Data Interface and hands results back the same way. PyArrow, Polars
and other Arrow libraries can pass data in and read results without copying.
It handles 19 scalar types plus struct, list and map columns.

**Reads and writes Parquet on its own.** The Parquet reader and writer are part
of Quixote and don't need Arrow C++. A scan skips row groups and pages that a
filter rules out. The writer supports Zstd, Snappy, LZ4 and Gzip.

**Plans SQL and speaks ADBC.** Write PostgreSQL-style queries, views, in-memory
tables and `COPY ... TO` Parquet with the [SQL frontend](sql.md), or connect
from external tools through the bundled [ADBC 1.1 driver](adbc.md). The
[SQL optimizer](sql.md#query-optimizer) reorders joins from Parquet metadata,
prunes columns top-down, scopes correlated subqueries, and pushes `BETWEEN` and
`OR` predicates into Parquet scans.

**Runs the usual query operations.** Filters, computed columns, every join type,
grouped aggregates, window functions, set operations, sorting and top-K. The
inner loops use AVX2 on x86-64 processors that have it and NEON on Arm.

**Stays inside a memory limit.** You give each query a memory budget. Sorts,
grouped aggregates, joins and set operations that outgrow it can write
temporary files to disk. A query profile shows time, rows and memory for each
operator, and exports a timeline you can open in Perfetto.

## Built by coding agents

Quixote is also a research project. AI coding agents wrote most of its code,
working from rules that require a failing test before each fix, a reference
answer for every benchmark query and a measurement for every speed claim. A
maintainer reviews and merges the work. You can join in by pointing your own
agent at an open problem. See [Contribute with your agent](contribute.md).

## Status

Quixote is an alpha release, `0.2.0`. The Python, C++ and SQL interfaces will
change as development continues (see [SQL optimizer and known limits](sql.md#query-optimizer)).
It runs on a single machine.

For coding agents, the whole site is available as [llms.txt](llms.txt) and
[llms-full.txt](llms-full.txt).
