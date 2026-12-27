# Quixote

<div class="qx-hero" markdown>

<p class="qx-lead">
Quixote is a C++20 query engine for Arrow data and Parquet files. Call it from
SQL, Python, ADBC, or C++. It includes a standalone Parquet reader and writer,
a cost-based SQL optimizer, and AVX2 and NEON kernels, with no Arrow C++
dependency. Coding agents wrote most of it under strict test and benchmark
rules, and a maintainer decides what is built and released.
</p>

<div class="qx-actions" markdown>
[Install](installation.md){ .md-button .md-button--primary }
[Benchmarks](benchmarks.md){ .md-button }
[How it is built](#built-by-coding-agents){ .md-button }
[GitHub](https://github.com/kenn-io/quixote){ .md-button }
</div>

</div>

!!! note "This guide describes the `main` branch"

    The latest release, 0.5.1, cannot do all of it: recursive queries, `MERGE`,
    window frames and `asof_join`, for example, need a
    [build from source](installation.md#python-from-source). See also the
    [guide of 0.5.1](https://github.com/kenn-io/quixote/tree/v0.5.1/docs/user).

## Benchmarks

Every query in both suites runs on local Parquet files and is verified against
DuckDB reference answers before timing across three quiet machines: a 64-core
AMD EPYC 7763 server, an 18-core Apple M5 Max laptop, and a 12-core AMD Ryzen
AI 9 HX 370 mini-PC with 28 GiB of RAM.

!!! warning "We withdrew our DuckDB times"

    Our script made DuckDB plan each query twice, which cost it a second read of
    the TPC-H files' footers. We also did not turn on or mention DuckDB's option
    to keep footers in memory. The published DuckDB times were too high, so we
    removed them. We are measuring all engines again. [What went wrong](benchmarks.md#benchmarks)

These times are from December 2026, for Quixote 0.5.0 (`faa130c`), with the files
already in the page cache. Each is the sum of the median times of all queries. We
are checking the scripts of the other engines too.

| Workload | Machine | Qx plans | Qx SQL | Polars | DataFusion | chDB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| TPC-H SF 100 | EPYC 7763 (64c) | **10.71 s** | **13.01 s** | 15.92 s | 52.11 s | 54.04 s |
| TPC-H SF 100 | M5 Max (18c) | **15.90 s** | **17.19 s** | 21.85 s | 41.49 s | 53.32 s |
| TPC-H SF 100 | Ryzen AI 9 (12c) | **29.93 s** | **32.08 s** | 56.30 s | 190.53 s | 385.07 s |
| ClickBench | M5 Max (18c) | - | **8.24 s** | - | 10.40 s | 17.83 s |
| ClickBench | EPYC 7763 (64c) | - | 9.64 s | - | 12.74 s | **8.10 s** |
| ClickBench | Ryzen AI 9 (12c) | - | **25.95 s** | - | 52.94 s | 30.72 s |

<div class="qx-actions" markdown>
[Full benchmarks](benchmarks.md){ .md-button }
</div>

## Quickstart

=== "SQL"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine pyarrow
    ```

    Save this as `orders.py`:

    ```python
    --8<-- "examples/sql.py"
    ```

    ```sh
    uv run --no-project --python .venv/bin/python orders.py
    ```

    It prints the three regions with their totals: north 200, east 120 and west 75.

=== "Python"

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine pyarrow
    ```

    Save this as `values.py`:

    ```python
    --8<-- "examples/getting_started.py"
    ```

    ```sh
    uv run --no-project --python .venv/bin/python values.py
    ```

    It prints the plan and a table with the total 36 and 3 rows.

=== "ADBC"

    === "Install from PyPI"

        ```sh
        uv venv .venv --python 3.14
        uv pip install --python .venv/bin/python quixote-engine adbc-driver-manager pyarrow
        ```

        Save this as `adbc_query.py`:

        ```python
        --8<-- "examples/adbc_query.py"
        ```

        ```sh
        uv run --no-project --python .venv/bin/python adbc_query.py
        ```

        It prints the totals of two regions: east 120 and west 75.

    === "Install with dbc"

        ```sh
        dbc install quixote
        uv venv .venv --python 3.14
        uv pip install --python .venv/bin/python adbc-driver-manager pyarrow
        ```

        Save this as `adbc_dbc.py`:

        ```python
        --8<-- "examples/adbc_dbc.py"
        ```

        ```sh
        uv run --no-project --python .venv/bin/python adbc_dbc.py
        ```

        It prints the totals of two regions: east 120 and west 75.

        Once installed with [dbc](https://docs.columnar.tech/dbc/), any ADBC
        driver manager can load `quixote` directly. See
        [ADBC Quickstarts](https://github.com/columnar-tech/adbc-quickstarts/tree/by-database/quixote)
        to use it in 9+ other languages (C++, C#, Go, Java, JavaScript/TypeScript,
        Kotlin, R, Ruby, Rust, and Scala).

=== "C++20"

    Build and install the [C++ SDK](installation.md#c20-sdk) first, then run this in
    the same checkout:

    ```sh
    cmake -S examples/cpp -B build/quickstart -G Ninja -DCMAKE_PREFIX_PATH=/path/to/sdk
    cmake --build build/quickstart --target quixote_quickstart && ./build/quickstart/quixote_quickstart
    ```

    ```cpp
    --8<-- "examples/cpp/main.cc"
    ```

    It prints `total=36 rows=3`.

On Windows, write `.venv\Scripts\python.exe` for `.venv/bin/python`.

## Built by coding agents

Coding agents wrote the Parquet V1/V2 reader and writer, AVX2 and NEON
operators, DPccp join ordering, hash-join spilling, and ADBC driver. A
maintainer decides what is built and released. An agent merges changes that
pass every check and an automated review.

The repository supplies the rules and the verification harness:

- `AGENTS.md` (and `CLAUDE.md`) requires a failing test before each fix, a
  DuckDB reference check for every benchmark query, and a quiet-machine
  measurement for every speed claim.
- `cmake --preset dev` builds fast incremental C++20 binaries with `ccache` and
  `mold`, and `ctest` plus `pytest` verify native, sanitizer, and Python paths.
- `benchmarks/tpch/profile.py` exports Perfetto timelines and diffs operator
  CPU and memory between before and after.

Right now the main open work is closing the remaining gap between SQL and
hand-written plans, speeding up multi-key and string `GROUP BY`, and scaling
past 32 cores. Open issues labeled
[`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
each give a baseline measurement and what counts as done.

Bug reports and feature requests are welcome from everyone. Only collaborators
can open pull requests. [Contribute to Quixote](contribute.md) explains both.

## What it does

**Takes and returns Arrow data.** Quixote reads Arrow arrays and streams
through the Arrow C Data Interface and hands results back the same way, so that
PyArrow and other Arrow libraries can share the memory. Polars converts a few types
and copies those. See [all types](semantics.md#values-and-reductions).

**Reads and writes Parquet on its own.** The Parquet V1/V2 reader and writer
need no `libarrow` or `libparquet`. Scans skip row groups and pages using
statistics, page indexes, dictionary filtering, and runtime join filters. The
writer supports Zstd, Snappy, LZ4, and Gzip. The reader also accepts Brotli.

**Reads and writes [Vortex files](vortex.md).** Build Quixote with the
optional Vortex component to use local files in Python, SQL or C++.

**Plans SQL and speaks ADBC.** Write PostgreSQL-style queries, views, tables,
and `COPY ... TO` Parquet with the [SQL frontend](sql.md), or connect from
other languages and tools through the [ADBC 1.1 driver](adbc.md), which installs
with `dbc install quixote`. The
[SQL optimizer](sql.md#query-optimizer) reorders joins from Parquet metadata,
prunes columns top-down, scopes correlated subqueries, and pushes `BETWEEN` and
`OR` predicates into Parquet scans.

**Runs the usual query operations.** Filters, projections, inner, left, right,
full, semi, anti and cross joins, grouped aggregates, window functions, set
operations, sorting, and bounded top-K. Python and C++ can also
[match rows by time](python.md#match-rows-by-time). SQL has no `ASOF JOIN` yet.
Inner loops dispatch to AVX2 on x86-64 and NEON on Arm.

**Gives each query a memory budget.** By default Python and ADBC use the CPU
cores of the process and 80% of the machine's or the container's memory, with a
quarter of that per query, and you can set explicit bounds on any runtime,
session, or query. If you set a [spill directory](python.md#disk-spilling),
sorts, Grace hash joins, grouped aggregates, and set operations write temporary
runs to disk when the budget is used up. Without one, such a query fails. The
budget does not limit the whole process: Arrow data that you pass in and results
that you hold [are outside of it](semantics.md#memory-budgets). Pass
`profile=True` for per-operator time, rows, and memory, or export timelines to
Perfetto and OTLP.

## Status

Quixote is alpha software and runs on a single machine. The latest release is
`0.5.1`. The Python, C++, and SQL APIs will change as development continues (see
[SQL optimizer and known limits](sql.md#query-optimizer)).

For coding agents, the full site is published as [llms.txt](llms.txt) and
[llms-full.txt](llms-full.txt).
