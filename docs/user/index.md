---
type: Guide
title: "Quixote"
description: "Query Parquet files and Arrow data on one machine with SQL, or with Sancho, a query language for agents."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-29T16:35:00Z" }
---

<div class="qx-home" markdown>

<nav class="qx-subnav" aria-label="Site sections" markdown>
[Documentation](quickstart.md)
[SQL](sql.md)
[Sancho](sancho/index.md)
[Benchmarks](benchmarks.md)
[Changelog](changelog.md)
</nav>

<section class="qx-hero" markdown>

<div class="qx-opening" markdown>

<div markdown>

# A fast query engine for you and your agents

<p class="qx-lead">
Quixote runs SQL over Parquet files and Arrow data on one machine, from Python,
ADBC, or C++. Your agents can also use Sancho, a language for relational queries
and time series that catches many of their mistakes before it reads a row.
</p>

<div class="qx-hero-controls" markdown>

<div class="qx-install" markdown>

=== "uv"

    ```sh
    uv pip install quixote-engine
    ```

=== "pip"

    ```sh
    pip install quixote-engine
    ```

=== "ADBC (dbc)"

    ```sh
    dbc install quixote
    ```

</div>

<div class="qx-actions" markdown>
[Quickstart](quickstart.md){ .md-button .md-button--primary }
[Install](installation.md){ .md-button }
[GitHub](https://github.com/kenn-io/quixote){ .md-button }
</div>

</div>

<p class="qx-install-note" markdown>
uv and pip install the Python package, which also has the [command `quixote`](command.md) for a terminal. [dbc](https://docs.columnar.tech/dbc/) installs the [ADBC driver](adbc.md), for Go, Java, R, Rust, and other languages.
</p>

</div>

<div class="qx-opening-chart" markdown>

=== "TPC-H"

    ![TPC-H SF 100 on the server with 64 threads: total time of the 22 queries, for each engine and both sets of files](assets/tpch-on-the-server-light.svg#only-light)
    ![TPC-H SF 100 on the server with 64 threads: total time of the 22 queries, for each engine and both sets of files](assets/tpch-on-the-server-dark.svg#only-dark)

    Quixote has the lowest total on all three machines we measured: with 0.8.0 on this server and on a mini-PC, and with 0.7.2 on a laptop. V1 and V2 are the same rows in two Parquet formats. Most programs write V1. [How we measure](benchmarks.md)

=== "ClickBench"

    ![ClickBench on the server with 64 threads: total time of the 43 queries, for each engine and both sets of files](assets/clickbench-on-the-server-light.svg#only-light)
    ![ClickBench on the server with 64 threads: total time of the 43 queries, for each engine and both sets of files](assets/clickbench-on-the-server-dark.svg#only-dark)

    Who is ahead depends on the machine: ClickHouse is on a laptop, and on this server with 8 threads. V1 and V2 are the same rows in two Parquet formats. Most programs write V1. [All results](benchmarks.md#clickbench)

</div>

</div>

<div class="qx-grid" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

## SQL

</div>

```sql
--8<-- "examples/front_page/bars.sql"
```

<p class="qx-output-label">Result</p>

<div class="qx-output" markdown>

```text
--8<-- "examples/front_page/bars.txt"
```

</div>

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

## Sancho

</div>

```sancho
--8<-- "examples/sancho/bars.sancho"
```

<p class="qx-output-label">Result</p>

<div class="qx-output" markdown>

```text
--8<-- "examples/sancho/bars.txt"
```

</div>

</div>

</div>

<p class="qx-caption" markdown>
Both queries run on the same `trades` table and the same engine, and return the same four five-minute bars.
</p>

</section>

<section class="qx-section" markdown>

## Query Parquet and Arrow with SQL

Quixote follows PostgreSQL syntax with DuckDB's analytical conventions,
including window functions, CTEs, `MERGE`, and direct Parquet glob scans. The
optimizer reorders joins from Parquet metadata, prunes columns top-down, and
pushes predicates into row groups and pages.

<div class="qx-grid qx-grid--sql" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

### Parquet SQL

</div>

```sql
--8<-- "examples/front_page/parquet_orders.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

### Output

</div>

<div class="qx-output qx-output--standalone" markdown>

```text
--8<-- "examples/front_page/parquet_orders.txt"
```

</div>

</div>

</div>

<div class="qx-cols qx-cols--3" markdown>

<div class="qx-col" markdown>

### Python

Call `qe.sql(...)` or chain lazy DataFrame methods over Parquet files, PyArrow
tables, and Polars DataFrames. Quixote exchanges data through the Arrow C Data
Interface, sharing memory with PyArrow; Polars converts and copies a few types.
[Python guide](python.md) · [SQL guide](sql.md)

</div>

<div class="qx-col" markdown>

### ADBC

Install the standalone ADBC 1.1 driver with `dbc install quixote`, or use the
copy in the Python wheel, to query from C++, C#, Go, Java,
JavaScript/TypeScript, Kotlin, R, Ruby, Rust, and Scala.
[ADBC guide](adbc.md) · [9+ language quickstarts](https://github.com/columnar-tech/adbc-quickstarts/tree/by-database/quixote)

</div>

<div class="qx-col" markdown>

### C++20

Link static CMake targets from the C++20 SDK, call `session.Sql(...)`, and
exchange Arrow data through the C Data Interface with no `libarrow` dependency.
[C++ guide](cpp.md)

</div>

</div>

<p class="qx-inline-note" markdown>
See runnable examples for SQL, Python, ADBC, and C++ in the [Quickstart](quickstart.md).
</p>

</section>

<section class="qx-section" markdown>

## Sancho for agents

Sancho is a query language for agents that handles relational queries and time
series on the same sessions and tables as SQL. Before reading a row, Quixote
checks column names, types, missing values, and time rules. No row can use data
that was not known yet, unless the program marks the column with `hindsight`.

<div class="qx-loop" markdown>

<div class="qx-step qx-step--leak" markdown>

### 1. In SQL, the mistake runs and leaks future prices

A five-minute bar starts at `14:30`, but its high (`182.45`) happens at
`14:34:20`. Joining on `b.start <= t.ts` gives the `14:31:00` trade at
`180.25` a high from three minutes in the future, and gives the `14:35:15`
trade the `14:36:05` high (`183.15`). SQL gets the right answer if you check
the end of the bar (`b.start + INTERVAL 5 MINUTE <= t.ts`); it just does not
tell you when you forget.

<div class="qx-grid" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

#### SQL

</div>

```sql hl_lines="13"
--8<-- "examples/front_page/lookahead.sql"
```

</div>

<div class="qx-pane qx-pane--leak" markdown>

<div class="qx-pane-head" markdown>

#### Result (highlighted rows read future prices)

</div>

<div class="qx-output qx-output--standalone" markdown>

```text hl_lines="3 4 6"
--8<-- "examples/front_page/lookahead_sql.txt"
```

</div>

</div>

</div>

</div>

<div class="qx-step qx-step--error" markdown>

### 2. In Sancho, Quixote refuses it before reading a row

Writing the same lookup in Sancho fails at check time with the exact repair.
Calling [`session.check_sancho(program)`](sancho/errors.md#check-a-program-as-data) returns the mistake as data with its
line, columns, message, and hint, even against empty table schemas.

<div class="qx-grid" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

#### Sancho

</div>

```sancho hl_lines="12"
--8<-- "examples/front_page/lookahead_broken.sancho"
```

</div>

<div class="qx-diagnostic" markdown>

```text
--8<-- "examples/front_page/lookahead_broken.txt"
```

</div>

</div>

</div>

<div class="qx-step qx-step--repaired" markdown>

### 3. Change only `through ts` to `known by ts` and it runs

Every other line stays the same. Trades before `14:35` now get `missing`, and
trades from `14:35` on see only the finished `14:30` bar (`182.45`).

<div class="qx-grid" markdown>

<div class="qx-pane qx-pane--repaired" markdown>

<div class="qx-pane-head" markdown>

#### Repaired Sancho

</div>

```sancho hl_lines="12"
--8<-- "examples/front_page/lookahead_fixed.sancho"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

#### Result

</div>

<div class="qx-output qx-output--standalone" markdown>

```text
--8<-- "examples/front_page/lookahead_fixed.txt"
```

</div>

</div>

</div>

</div>

</div>

<div class="qx-cols qx-cols--2 qx-caps" markdown>

<div class="qx-col" markdown>

### Runs today

- Filters, projections, grouping, `having`, sorting, `first n rows`, and distinct as a group
- Lookups by key (a left join, or an inner join with `where c is present`), plus semi and anti joins with `exists`
- Last row up to a time, bars, rolling windows, and days across time zones
- Medians, quantiles, standard deviations, and correlations, also over rows around a time
- [User-defined functions, definitions, measures, and tables with parameters](sancho/reuse.md)

</div>

<div class="qx-col" markdown>

### Not yet

- Unions, and sessions
- Joins that return several matches for one row
- Full list of remaining gaps in [Not supported yet](sancho/reference.md#not-supported-yet)

</div>

</div>

In a small check of 32 programs ([PR #1205](https://github.com/kenn-io/quixote/pull/1205)),
three fresh agents running a small model received only the Sancho documentation
and produced the right answer on the first try for 31 of them. Read the
[Sancho introduction](sancho/index.md), [Coming from SQL](sancho/from-sql.md),
[Time series and windows](sancho/time.md), [Built-in functions](sancho/functions.md),
[User-defined functions and templates](sancho/reuse.md), [Sancho reference](sancho/reference.md),
and [Errors and diagnostics](sancho/errors.md).

</section>

<section class="qx-section" markdown>

## Engine and platforms

<div class="qx-cols qx-cols--2" markdown>

<div class="qx-col" markdown>

### Memory budgets and disk spilling

By default, Python and ADBC use 80% of the machine's or container's memory,
with nearly a quarter per query and up to half for one that is alone, and you can set explicit bounds per runtime, session,
or query. With a [spill directory](python.md#disk-spilling), sorts, Grace hash
joins, grouped aggregates, and set operations write temporary runs to disk when
the budget runs short. Without one, such a query fails. The budget does not
cover Arrow data that you pass in or results that you hold
([details](semantics.md#memory-budgets)).

</div>

<div class="qx-col" markdown>

### No Arrow C++ dependency

Quixote reads Arrow arrays and streams through the Arrow C Data Interface and
returns results the same way, sharing memory with PyArrow and other Arrow
libraries without linking `libarrow` or `libparquet`.

</div>

<div class="qx-col" markdown>

### Standalone Parquet reader and writer

Reads Parquet V1 and V2 files with row-group statistics, page indexes,
dictionary filtering, and runtime join filters. Writes Zstd, Snappy, LZ4, and
Gzip, and also reads Brotli. If you build Quixote from source with the Vortex
component, it also reads and writes [Vortex files](vortex.md).

</div>

<div class="qx-col" markdown>

### Platforms

Release `0.10.1` has Python wheels for CPython 3.11 through 3.15 on Linux (x86-64
and ARM), Apple Silicon with macOS 15 or later, and Windows x86-64. `dbc`
installs the ADBC driver on x86-64 Linux, macOS, and Windows, and can offer a new
release later than PyPI. The C++20 SDK for Linux and macOS is
[built from source](installation.md#c20-sdk).

</div>

</div>

</section>

<section class="qx-section qx-section--compact" markdown>

## How it is built

Coding agents wrote most of Quixote, including the Parquet reader and writer,
AVX2 and NEON operators, join optimizer, hash-join spilling, and ADBC driver,
under test and benchmark rules enforced in the repository. A maintainer decides
what is built and released. Read [Built by coding agents](built-by-agents.md) or
see how to [contribute](contribute.md).

</section>

<section class="qx-section qx-section--compact" markdown>

## Status

Quixote `0.10.1` is alpha software and runs on a single machine. The Python,
C++, and SQL APIs can change in every release. So can the language and the
calls of Sancho, which is experimental.

For agents, the full site is published as [llms.txt](llms.txt) and
[llms-full.txt](llms-full.txt).

</section>

</div>
