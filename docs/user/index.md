# Quixote

<div class="qx-hero" markdown>

<p class="qx-lead">
Quixote is a query engine for Arrow data and Parquet files. It is written in
C++20, and you can call it from Python, SQL, C++ or ADBC. Build queries with
SQL or by chaining methods such as <code>filter</code>, <code>join</code> and
<code>group_by</code>, and Quixote runs them on as many threads as you give it.
</p>

<div class="qx-actions" markdown>
[Install](installation.md){ .md-button .md-button--primary }
[Benchmarks](benchmarks.md){ .md-button }
[Contribute with your agent](contribute.md){ .md-button }
[GitHub](https://github.com/kenn-io/quixote){ .md-button }
</div>

</div>

<div class="qx-chart" markdown>
![TPC-H SF 100 total time from 1 to 64 cores: Quixote, Polars 2.2.0 and Acero (hand-written plans) vs DuckDB 2.0.1 and DataFusion 55.0.0 (SQL)](assets/tpch-sf100-scaling-light.svg#only-light)
![TPC-H SF 100 total time from 1 to 64 cores: Quixote, Polars 2.2.0 and Acero (hand-written plans) vs DuckDB 2.0.1 and DataFusion 55.0.0 (SQL)](assets/tpch-sf100-scaling-dark.svg#only-dark)

<p class="qx-chart-note">
<strong>Not an apples-to-apples SQL benchmark.</strong> All 22 TPC-H queries on
23 GiB of Parquet across 1 to 64 pinned physical cores on one AMD EPYC 7763
socket. Quixote and Acero run hand-written physical plans and Polars runs
hand-written <code>LazyFrame</code> queries (fixing join order and subquery
structure while still running Polars' lazy optimizer), whereas DuckDB and
DataFusion plan unmodified SQL themselves. In a 64-core SF 100 diagnostic snapshot at <code>6337f6b</code>
(before recent SQL optimizer PRs), Quixote's SQL frontend passed all 22 queries
in 201.41 s (52.4 GiB peak) vs. 12.52 s (2.5 GiB peak) hand-written.
<a href="benchmarks/#hand-written-plans-vs-sql-sf-100-64-cores">Compare hand-written plans vs. SQL per query</a>.
</p>
</div>

## Quickstart

=== "Python"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine pyarrow
    ```

    ```python
    --8<-- "examples/getting_started.py"
    ```

=== "SQL"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine pyarrow
    ```

    ```python
    --8<-- "examples/sql.py"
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

**Runs SQL and speaks ADBC.** Write PostgreSQL-style queries, views, in-memory
tables and `COPY ... TO` Parquet with the [SQL frontend](sql.md), or connect
from external tools through the bundled [ADBC 1.1 driver](adbc.md). The SQL
optimizer is still actively being built out (see
[current planner limits](sql.md#current-planner-limits)).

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
change, and the SQL query optimizer is still maturing (see
[SQL planner limits](sql.md#current-planner-limits)). It runs on a single
machine.

For coding agents, the whole site is available as [llms.txt](llms.txt) and
[llms-full.txt](llms-full.txt).
