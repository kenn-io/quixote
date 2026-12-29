---
type: Guide
title: "Quixote"
description: "Query Parquet files and Arrow data on one machine with SQL, or let coding agents query tables and time series with Sancho."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-29T16:35:00Z" }
---

<div class="qx-home" markdown>

<section class="qx-hero" markdown>

# SQL for Parquet and Arrow. Sancho for coding agents.

<p class="qx-lead">
Quixote queries Parquet files and Arrow data on one machine from Python, ADBC,
or C++, with SQL and with Sancho, a query language built for coding agents.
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

</div>

<div class="qx-actions" markdown>
[Quickstart](quickstart.md){ .md-button .md-button--primary }
[Install](installation.md){ .md-button }
[SQL guide](sql.md){ .md-button }
[Sancho guide](sancho/index.md){ .md-button }
</div>

</div>

<div class="qx-compare" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

## SQL

<span class="qx-pane-file">examples/front_page/bars.sql</span>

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

<div class="qx-pane qx-pane--sancho" markdown>

<div class="qx-pane-head" markdown>

## Sancho

<span class="qx-pane-file">examples/sancho/bars.sancho</span>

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

<div class="qx-sql-showcase" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

### Parquet SQL

<span class="qx-pane-file">examples/front_page/parquet_orders.sql</span>

</div>

```sql
--8<-- "examples/front_page/parquet_orders.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

### Output

<span class="qx-pane-file">examples/front_page/parquet_orders.txt</span>

</div>

<div class="qx-output qx-output--standalone" markdown>

```text
--8<-- "examples/front_page/parquet_orders.txt"
```

</div>

</div>

</div>

<div class="qx-entry-grid" markdown>

<div class="qx-entry" markdown>

### Python

Call `qe.sql(...)` or chain lazy DataFrame methods over PyArrow tables, Polars
DataFrames, and Parquet files without copying Arrow buffers.
[Python guide](python.md) · [SQL guide](sql.md)

</div>

<div class="qx-entry" markdown>

### ADBC

Install the standalone ADBC 1.1 driver with `dbc install quixote`, or use the
copy in the Python wheel, to query from C++, C#, Go, Java,
JavaScript/TypeScript, Kotlin, R, Ruby, Rust, and Scala.
[ADBC guide](adbc.md) · [9+ language quickstarts](https://github.com/columnar-tech/adbc-quickstarts/tree/by-database/quixote)

</div>

<div class="qx-entry" markdown>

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

## Sancho for coding agents

Sancho is a query language for tables and time series that runs alongside SQL
on the same sessions and tables. Before reading a row, Quixote checks column
names, types, missing values, and time rules so no row can use data that was
not known yet.

<div class="qx-loop" markdown>

<div class="qx-step" markdown>

### 1. An agent writes a query that reads from the future

A five-minute bar starts at `14:30`, but its highest price is known only when
the bar ends at `14:35`. Looking up bars with `through ts` gives the trade at
`14:31:40` prices from the next three minutes. In SQL the same mistake runs,
and the result only looks too good.

<div class="qx-pane qx-pane--narrow" markdown>

<div class="qx-pane-head" markdown>

#### Program

<span class="qx-pane-file">examples/sancho/early_bar.sancho</span>

</div>

```sancho
--8<-- "examples/sancho/early_bar.sancho"
```

</div>

</div>

<div class="qx-step qx-step--error" markdown>

### 2. Quixote refuses it before reading a row

Quixote rejects the program at check time and states the repair. Calling
`session.check_sancho(program)` returns the mistake as data with its line,
columns, message, and hint, even against empty table schemas.

<div class="qx-diagnostic" markdown>

```text
--8<-- "examples/sancho/early_bar.txt"
```

</div>

</div>

<div class="qx-step qx-step--repaired" markdown>

### 3. The repaired program runs

Changing `through ts` to `known by ts` gives each trade the last bar that has
ended. Trades before `14:35` get `missing` and never read future prices.

<div class="qx-pair" markdown>

<div class="qx-pane qx-pane--sancho" markdown>

<div class="qx-pane-head" markdown>

#### Repaired program

<span class="qx-pane-file">examples/sancho/complete_bar.sancho</span>

</div>

```sancho
--8<-- "examples/sancho/complete_bar.sancho"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

#### Output

<span class="qx-pane-file">examples/sancho/complete_bar.txt</span>

</div>

<div class="qx-output qx-output--standalone" markdown>

```text
--8<-- "examples/sancho/complete_bar.txt"
```

</div>

</div>

</div>

</div>

</div>

Today Sancho runs filters, projections, lookups by key (a left join, and an
inner join with `where c is present`), semi and anti joins with `exists`,
grouping, `having`, sorting, `first n rows`, distinct as a group, last row up
to a time, bars, windows, and days across time zones. Unions, joins that return
several matches for one row, and user-defined functions are not supported yet.

In a small check of 32 programs ([PR #1205](https://github.com/kenn-io/quixote/pull/1205)),
three fresh agents running a small model received only the Sancho documentation
and produced the right answer on the first try for 31 of them. Read the
[Sancho introduction](sancho/index.md), [Time and look-ahead](sancho/time.md),
and [Sancho reference](sancho/reference.md).

</section>

<section class="qx-section" markdown>

## Speed

Warm-session totals for the 22 queries of TPC-H SF 100 and the 43 queries of
ClickBench on 64 threads of an AMD EPYC 7763, reading Parquet V1 and V2 files
from memory with every answer checked. On TPC-H, Quixote SQL has the lowest
total on all three machines we measured. On ClickBench, who is ahead depends on
the machine and the number of threads: ClickHouse leads on this server at 16
threads and fewer and on a laptop, and in first runs on the server the two are
about even.

<div class="qx-chart" markdown>
![Total time on the server with 64 threads, on TPC-H SF 100 and on ClickBench, for each engine and both sets of files](assets/totals-on-the-server-light.svg#only-light)
![Total time on the server with 64 threads, on TPC-H SF 100 and on ClickBench, for each engine and both sets of files](assets/totals-on-the-server-dark.svg#only-dark)
</div>

<div class="qx-actions" markdown>
[Full benchmarks](benchmarks.md){ .md-button }
</div>

</section>

<section class="qx-section" markdown>

## What else matters

<div class="qx-specs" markdown>

<div class="qx-spec" markdown>

### Memory budgets and disk spilling

By default, Python and ADBC use 80% of the machine's or container's memory,
with a quarter per query, and you can set explicit bounds per runtime, session,
or query. With a [spill directory](python.md#disk-spilling), sorts, Grace hash
joins, grouped aggregates, and set operations write temporary runs to disk when
the budget is used up.

</div>

<div class="qx-spec" markdown>

### No Arrow C++ dependency

Quixote reads Arrow arrays and streams through the Arrow C Data Interface and
returns results the same way, sharing memory with PyArrow and other Arrow
libraries without linking `libarrow` or `libparquet`.

</div>

<div class="qx-spec" markdown>

### Standalone Parquet reader and writer

Reads Parquet V1 and V2 files with row-group statistics, page indexes,
dictionary filtering, and runtime join filters. Writes Zstd, Snappy, LZ4, and
Gzip, and also reads Brotli. Optional [Vortex support](vortex.md) is available
in Python and C++.

</div>

<div class="qx-spec" markdown>

### Platforms

Release `0.7.0` ships Python wheels for CPython 3.11 through 3.15 on Linux
(x86-64 and ARM), Apple Silicon macOS 15+, and Windows x86-64, standalone C++20
SDKs for Linux and macOS, and a standalone ADBC driver through `dbc`.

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

Quixote `0.7.0` is alpha software and runs on a single machine. The Python,
C++, and SQL APIs will change as development continues. Sancho is experimental,
and its language and calls can change in every release.

For coding agents, the full site is published as [llms.txt](llms.txt) and
[llms-full.txt](llms-full.txt).

</section>

</div>
