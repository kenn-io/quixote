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

<div class="qx-chart" markdown>
![TPC-H SF 100 total time from 1 to 64 cores: Quixote plans and Polars plans vs Quixote SQL, DuckDB 2.0.1, DataFusion 55.0.0, and chDB 4.5.1](assets/tpch-sf100-scaling-light.svg#only-light)
![TPC-H SF 100 total time from 1 to 64 cores: Quixote plans and Polars plans vs Quixote SQL, DuckDB 2.0.1, DataFusion 55.0.0, and chDB 4.5.1](assets/tpch-sf100-scaling-dark.svg#only-dark)

<p class="qx-chart-note">
All 22 TPC-H queries on 23 GiB of Parquet across 1 to 64 pinned physical cores
on one AMD EPYC 7763 socket. <strong>Quixote SQL</strong> (16.15 s at 64 cores,
2.7 GiB peak inside an 8 GiB budget), DuckDB (30.15 s), DataFusion (52.11 s),
and chDB (54.04 s) plan unmodified SQL from scratch.
<strong>Quixote plans</strong> (11.97 s, 2.5 GiB peak) run hand-written
physical plans, and <strong>Polars plans</strong> (15.92 s) run hand-written
<code>LazyFrame</code> queries through Polars' lazy optimizer.
<a href="benchmarks/#hand-written-plans-vs-sql-sf-100-64-cores">See the 64-core grouped bar charts and full methodology</a>.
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

Right now the main open work is closing the remaining 1.35x gap between SQL and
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

Quixote is an alpha release (`0.3.0`) running on a single machine. The Python,
C++, and SQL APIs will change as development continues (see
[SQL optimizer and known limits](sql.md#query-optimizer)).

For coding agents, the full site is published as [llms.txt](llms.txt) and
[llms-full.txt](llms-full.txt).
