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

## Benchmarks

The total time of the 22 queries of TPC-H SF 100, and of the 43 queries of ClickBench, on 64 cores of an
AMD EPYC 7763. `v1` and `v2` are the same rows, with the encodings of Parquet V1 and V2. Every answer is checked.
In a warm session Quixote has the lowest totals here, and
other engines are faster [at some of the queries](benchmarks.md#clickbench).
On ClickBench, who is ahead depends on the machine and on the number of threads: ClickHouse on this server at 16 threads and fewer and on a laptop, and
Quixote on a mini-PC with 12 cores. In first runs on the server the two are about even.

![Warm session: total time of the 22 queries of TPC-H SF 100 on 64 cores, for each engine and set of files](assets/tpch-sf100-warm-session-totals-light.svg#only-light)
![Warm session: total time of the 22 queries of TPC-H SF 100 on 64 cores, for each engine and set of files](assets/tpch-sf100-warm-session-totals-dark.svg#only-dark)

![Warm session: total time of the 43 queries of ClickBench on 64 cores, for each engine and set of files](assets/clickbench-warm-session-totals-light.svg#only-light)
![Warm session: total time of the 43 queries of ClickBench on 64 cores, for each engine and set of files](assets/clickbench-warm-session-totals-dark.svg#only-dark)

In December 2026 we took our DuckDB times down, because our script had made DuckDB slower than it is. These are new ones, measured with a
corrected script: <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 duckdb-metadata-cache -->18.58 s<!-- /benchmarks --> on the `v1` files, where we had published 30.15 s.
[What went wrong](benchmarks.md#corrections).

<div class="qx-actions" markdown>
[Full benchmarks](benchmarks.md){ .md-button }
</div>

## Sancho, a query language for agents

**Experimental.** [Sancho](sancho/index.md) is a small language for relational queries and time series, made for agents
that write queries. It reads the same tables as SQL. Quixote checks a program before it reads a row, and says what to
repair. It also refuses a program in which a row uses something that was not known yet at its time.

This program asks how much more than the middle of the last quote each trade paid:

```sancho
--8<-- "examples/sancho/last_quote.sancho"
```

```text
--8<-- "examples/sancho/last_quote.txt"
```

Sancho does not replace SQL: unions, and joins that find several rows for one, are missing.

<div class="qx-actions" markdown>
[Learn Sancho](sancho/index.md){ .md-button }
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
`0.7.0`. The Python, C++, and SQL APIs will change as development continues (see
[SQL optimizer and known limits](sql.md#query-optimizer)).

For coding agents, the full site is published as [llms.txt](llms.txt) and
[llms-full.txt](llms-full.txt).
