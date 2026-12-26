---
title: Changelog
description: Release history for Quixote
---

# Changelog

All notable changes to Quixote, grouped by release. 0.2.0 is the first release
published to PyPI.

## Unreleased

## 0.5.1

<small>2026-12-16</small>

Adds the SQL `version()` built-in, documents installing the standalone ADBC
driver with `dbc`, publishes the `0.5.0` multi-host benchmark charts, and adds
the Quixote logo and favicon across 5 merged pull requests since 0.5.0.

- **SQL `version()` function.** Added a zero-argument, case-insensitive
  `version()` scalar function returning the Quixote release string as `VARCHAR`,
  matching `quixote.__version__` (#346).
- **ADBC `dbc` installation guide.** Documented installing the standalone ADBC
  driver with `dbc install quixote` and using it across languages via ADBC
  Quickstarts, alongside a runnable `examples/adbc_dbc.py` example (#349).
- **Published `0.5.0` benchmark charts and branding.** Refreshed the published
  TPC-H SF 100 and ClickBench charts and documentation across AMD EPYC 7763,
  Apple M5 Max, and AMD Ryzen AI 9 HX 370 for `0.5.0` (#347), and added the
  slatted-windmill logo and favicon to the documentation site (#350, #351).

!!! warning "Correction, 2026-12-26"

    On 2026-12-22 we withdrew the DuckDB times and every chart that showed one
    (#404). Our script made DuckDB plan each query twice, and we did not mention its
    option to keep footers in memory. [What went wrong](benchmarks.md#benchmarks)

## 0.5.0

<small>2026-12-14</small>

32–64 core Parquet and execution scaling improvements, Vortex scan and
aggregation optimizations across 8–64 cores, and public-repository PR benchmark
hardening across 17 merged pull requests since 0.4.1.

- **32–64 core Parquet & engine scaling.** Split large Parquet row groups across
  workers when row-group pruning leaves cores idle (#343), reduced 64-core
  contention in radix grouping, memory claims, and ordered pipelines (#339),
  coalesced shared join inputs to shorten multi-way join replay (#340), cut peak
  working memory for dense group counts across many worker contexts (#342), and
  kept narrow integer `AVG` totals inline in group accumulators (#344).
- **Vortex scan, filter & grouping performance.** Pushed selective filters
  before row export (#332), deferred payload reads until selective filters pass
  (#333), filtered Vortex string views before copying selected rows (#334),
  reduced copying on high-pass scans (#335), switched non-wrapped budget balance
  reads to lock-free checks (#336), sped up Vortex decimal scans, fixed-width
  aggregates, grouping, and distinct counts (#331, #337, #338), reduced Vortex
  memory use and fixed the customer join order in TPC-H Q18 (#330), and added
  Vortex user documentation and 8–64 core format comparison charts (#329, #341).
- **Benchmark poller hardening.** Updated `benchmarks/tpch/pr_smoke.py` to match
  both head and base repositories against the configured target repository and
  require live `admin`, `maintain`, or `write` collaborator permission for
  GitHub `User` accounts before tracking, fetching, or running PR benchmarks
  (#328).

## 0.4.1

<small>2026-12-14</small>

Packaging qualification fix and benchmark/documentation updates following the
unreleased `v0.4.0` tag.

- **Wheel qualification fix.** Synced the optional Vortex test skip allowlist
  in `scripts/wheel_manifest.py` with the three tests added in #319/#320 and
  added PR CI skip-parity validation (#323) so all 12 Linux, macOS, and Windows
  release wheels qualify for PyPI publication.
- **Benchmarks & docs.** Added verified 43/43 chDB 4.5.1 ClickBench results
  and charts across AMD EPYC 7763, Apple M5 Max, and AMD Ryzen AI 9 HX 370
  (#325), promoted the tabbed TPC-H and ClickBench results onto the
  documentation homepage (#324), and standardized the three-phase BenchDB
  benchmark runners (`benchmarks/{tpch,clickbench}/benchdb_runner.py`, #326).

## 0.4.0

<small>2026-12-13</small>

!!! note "Not published"

    0.4.0 is only a tag. Its packages were never on PyPI. Install 0.4.1 or later,
    which has all of these changes.

Broad SQL dialect expansion, opt-in direct querying of local Polars and Arrow
tables, ClickBench 43-query support, parallel radix sorting and window
partitioning, radix-partitioned SwissTable grouping, and Parquet/Vortex/Arrow
performance and memory improvements across 118 merged pull requests since 0.3.0.
The Python, C++, and SQL interfaces remain experimental and will change.

- **Direct Polars & Arrow SQL querying.** Added opt-in `python_tables=True` to
  `qe.sql()`, `qe.execute()`, `Session.sql()` and `Session.execute()` (when
  `tables=` is omitted) to resolve missing unqualified table names from the
  caller's Python locals and globals (catalog objects and `tables=` remain the
  default, and `CREATE VIEW` reads only catalog objects). Added
  `qe.from_polars()` / `Session.from_polars()`, an actionable error when a
  `polars.LazyFrame` is passed without `.collect()`, and recursive Arrow
  normalization for nested Polars columns (`list[str]`, structs with strings,
  `list[Categorical]`, and maps with string views or dictionary keys).
- **Broader SQL dialect & functions.** Added `ROLLUP`, `CUBE`, `GROUPING SETS`
  and `GROUPING()`, `QUALIFY`, `GROUP BY ALL`, `SELECT DISTINCT ON`, named
  `WINDOW` clauses, `percent_rank()`, `cume_dist()`, `ntile(n)`, `bool_and` and
  `bool_or` aggregates and windows, `sum(DISTINCT)` and `avg(DISTINCT)`,
  `TRY_CAST` (with C++ `Expr::TryCast` and Python `expr.try_cast`), `SIMILAR TO`
  and regex operators (`~`, `!~`, `~*`, `!~*`), non-literal `LIKE`/`ILIKE` with
  `ESCAPE`, quantified `ANY`/`SOME`/`ALL` and tuple `IN`/`NOT IN` subqueries,
  `IN`/`EXISTS` in `OR`/`NOT`/`CASE`/`SELECT`/`HAVING`, runtime interval
  arithmetic and multi-unit `date_diff`, `extract` (`dow`, `doy`, `week`,
  `quarter`, `epoch`), `date_trunc` (`week`, `quarter`), statement-consistent
  `current_date`, `current_timestamp`, `now()` and `today()`, date/time/string
  casts with DuckDB-aligned rounding, string functions (`left`, `right`, `lpad`,
  `rpad`, `repeat`, `reverse`, `initcap`, `ascii`, `chr`, `translate`, `strpos`,
  `instr`, `position`), `greatest`, `least`, `ifnull`, `nvl`, `iff`, `typeof`,
  scalar math functions and `//` integer division, and aggregates inside window
  `PARTITION BY` and `ORDER BY`.
- **Parallel sorting, windows & grouping.** Parallelized stable radix ordering
  for full sorts and windows, halved 64-bit sort index entries and skipped
  already-ordered radix passes, parallelized sort output materialization and
  independent window partitions, and added typed window accumulation with
  streaming partition retirement. Enabled radix-partitioned grouping on
  SwissTable with interned string IDs, lock-free query memory allocation,
  transparent huge page hints on Linux, lower peak memory on high-cardinality
  `GROUP BY` and `COUNT(DISTINCT)`, faster string/binary hash joins, and faster
  regex NFA execution, `REPLACE` and `SPLIT_PART`.
- **SQL planner improvements.** Added selective `HAVING` join sizing, reused
  joined rows for correlated aggregates, simplified non-nullable `NOT IN`,
  deferred wide lookup columns until after ranking grouped results, skipped
  redundant `GROUP BY` keys, and shrunk inner join builds with broader filter
  pushdown. On 64-core AMD EPYC 7763 TPC-H SF 100, unmodified SQL dropped from
  16.15 s (`2.7 GiB` peak) to 13.69 s (`2.4 GiB` peak), and hand-written plans
  dropped from 11.97 s to 10.93 s.
- **Parquet, Vortex, Arrow & Windows.** Reduced Parquet writer CPU time and
  peak working memory, added AVX2 unpacking for 1-to-24-bit Parquet dictionary
  indices, decoded narrow dictionary integers directly into output buffers,
  cut scratch memory on filtered Parquet string and dictionary reads, and reused
  matching Parquet schemas across files. Added compressed string filter pushdown
  and join-key pre-filtering on Vortex scans plus Vortex profile attribution,
  faster Arrow string/binary/list imports and Python profile exports, 64-bit
  word-at-a-time string hashing on Windows, and cancellation race fixes in ADBC
  scripts and SQL startup.

## 0.3.0

<small>2026-12-09</small>

Streamlined Python and ADBC ergonomics with host-sized defaults, a cost-based
SQL optimizer, faster sorting, string, `GROUP BY`, and join execution, Parquet
glob scans, and optional Vortex support. The Python, C++, and SQL interfaces
remain experimental and will change.
- Python queries no longer require setting up a `Runtime` and `Session` first.
  Top-level helpers (`qe.sql`, `qe.execute`, `qe.register`, `qe.unregister`,
  `qe.tables`, `qe.from_arrow`, `qe.scan_parquet`, `qe.scan_vortex`) use a
  lazily created default session on a shared default runtime, and `qe.Session()`
  without arguments creates an isolated catalog on that same default runtime.
  Importing `quixote` still starts no threads, and `atexit` and POSIX `fork`
  hooks clean up the default runtime automatically. Use `qe.default_runtime()`,
  `qe.default_session()`, `qe.set_default_session()` and
  `qe.close_default_session()` to inspect or replace the defaults, or set
  `QUIXOTE_CPU_THREADS`, `QUIXOTE_IO_THREADS`, `QUIXOTE_MEMORY_LIMIT` and
  `QUIXOTE_QUERY_MEMORY_LIMIT` before the first call.
- `qe.Runtime()` and the ADBC driver now default to host-sized capacities rather
  than 1 CPU thread and 512 MiB: all available process/cgroup CPUs,
  `clamp(cpu_threads, 1, 8)` I/O threads, and 80% of host/cgroup RAM, with
  `Session` and ADBC query budgets defaulting to one quarter of the runtime
  memory limit. Read the resolved settings from `Runtime.cpu_threads`,
  `Runtime.io_threads`, `Runtime.memory_limit`, `Session.runtime`,
  `Session.query_memory_limit`, and ADBC `AdbcDatabaseGetOption` /
  `AdbcDatabaseGetOptionInt`. In C++, `RuntimeOptions{}` keeps its explicit
  defaults, and `RuntimeOptions::HostDefaults()`, `DefaultIoThreads()` and
  `DefaultQueryMemoryLimit()` provide the same host sizing.
- Added zero-dependency `.to_arrow()` and `.to_polars()` helpers on `Query` and
  `Result`, `.to_arrow()` on `Batch`, `Schema.names`, readable `repr()` output
  on `Runtime`, `Session`, `Query`, `Result` and `Batch`, and clearer working
  memory limit errors that show the budget and suggest raising `memory_limit`
  or using `stream()`.
- One `COUNT(DISTINCT x)` beside `count`, `sum`, `min` or `max` no longer
  sorts the whole input on one thread. `SELECT count(*), count(DISTINCT
  o_custkey) FROM orders` over 15 million rows takes about 18 ms where it took
  about 1.3 seconds, and grouped forms are about 6 times faster. Where nearly
  every row has its own distinct value the query now uses 2 to 2.5 times
  the memory. An average, or a second distinct column, still sorts.
- `upper`, `lower`, `||`, `concat_ws` and `replace` no longer get slower as
  threads are added. Over 1.5 million rows on 16 threads they take 15 to
  50 ms where they took 0.8 to 2.8 seconds, and they are 1.4 to 1.9 times
  faster on one thread.
- `GROUP BY` on string columns with many distinct values is 1.5 to 1.8 times
  faster, up to 2.5 times with several string keys, and uses 25 to 40% less
  memory. Grouping 1.5 million customers by name takes about 50 ms where it
  took about 90 ms, and by five columns, four of them strings, about 210 ms
  where it took about 530 ms.
- An expression that fails on a row now names what failed. A filter on
  `a % b` with a zero divisor reports an invalid modulo, and a cast of a
  value that does not fit reports `cast overflow: a value does not fit
  int32`. Before, the message depended on where the expression was used: a
  filter reported "decimal arithmetic overflow" and an aggregate "aggregate
  operand overflow", whatever had gone wrong.
- SQL can subtract two dates and add days to a date: `l_receiptdate -
  l_shipdate` is a number of days, and `o_orderdate + 7` a date. Both raised
  a type error before.
- A correlated subquery whose aggregate reads a column of the outer query,
  such as `(SELECT sum(o2.amount * customer.rate) FROM orders o2 WHERE
  o2.cust = customer.id)`, now raises `NotImplementedError` with the
  position of the subquery. It failed before with `unknown field` and an
  internal column name. Multiply outside the aggregate where that means the
  same: `sum(o2.amount) * customer.rate`.
- `ORDER BY` without `LIMIT` is 4 to 7 times faster. One million rows by an
  integer key take about 90 ms where they took about 620 ms. A window
  function sorts its input the same way, and a query with one is about 3
  times faster. The order of the result, ties included, is unchanged.
- Filtered Vortex queries copy only the rows that pass: on one thread TPC-H
  Q1 over SF 10 Vortex files is about 3 times faster and Q6 about 5 times
  faster. Vortex's buffers count against the query's memory limit while a
  scan holds them.
- A subquery that compares a row with the other rows of its group no longer
  reads the table a second time, when the outer query joins that table to one
  with a declared primary key. `WHERE amount > (SELECT avg(o2.amount) FROM
  orders o2 WHERE o2.cust = customer.id)` over orders joined to a few
  customers is about 1.3 to 1.6 times faster, and so is TPC-H Q17 through
  SQL.
- A `GROUP BY` over a join that only looks up a table with a declared primary
  key now groups first and looks the table up once for each group. A query
  that sums orders for each customer and lists the customer's name and
  address is about 2 to 6 times faster and uses far less memory, and TPC-H
  Q10 through SQL is about 1.5 times faster. The aggregates must read only
  the grouped rows, and the looked-up table must not be filtered.
- A table can declare its primary key: `session.register(name, source,
  primary_key=[...])` in Python, `Session::DeclarePrimaryKey` in C++, and
  `ALTER TABLE name ADD PRIMARY KEY (...) NOT ENFORCED` in SQL and ADBC.
  Quixote trusts the key without checking it. A `GROUP BY` that lists the key
  and other columns of its table then compares the key alone, which makes
  grouping by a key plus long strings such as names and addresses about twice
  as fast. Writing to the table removes the key. See
  [Declare a primary key](sql.md#declare-a-primary-key).
- `DESCRIBE name` has a fourth column, `key`, that marks the columns of a
  declared primary key with `PRI`.
- `query.explain()` and `EXPLAIN` separate a group's keys from the values
  computed for each group with a semicolon: `group [k; total, n]`.
- `any_value()` in a `GROUP BY` returns a non-nullable column when its input
  is non-nullable. It was always nullable before.
- `ANY_VALUE` of a string column with few distinct values, such as a status or
  a category, uses about a third less memory in a `GROUP BY` with many groups
  and runs about 1.2 times faster. Groups that pick the same text now share
  one copy of it.
- `MIN`, `MAX` and `ANY_VALUE` of a string column in a `GROUP BY` with many
  groups are about 10 times faster on many threads. Each group's value was
  allocated under a lock that every thread shared.
- Comparing a decimal column with a literal that has fewer decimal places,
  such as `l_quantity <= 11`, is about twice as fast where the comparison
  sits inside an `OR` or another expression. The literal is now converted to
  the column's scale once, not for every row.
- A filter with `OR` between comparisons is faster when an earlier condition
  has already removed most rows: TPC-H Q19 through SQL runs about 1.2 times
  faster. Each side of the `OR` is now checked only for the rows the other
  side has not already accepted.
- Vortex queries with decimals or filters are faster: TPC-H Q1 over SF 10
  Vortex files on 8 threads went from 1.7 to 0.76 seconds. Decimals of at most
  18 digits are kept in eight bytes, filtered rows are packed before later
  steps, and string views from Vortex or any Arrow input convert to Quixote's
  layout faster.
- Reading a dictionary-encoded Parquet string column whose values all have
  the same length is about 20% faster. Such columns hold codes, padded
  identifiers, UUIDs and the like.
- `GROUP BY` on string keys is about 1.5 times faster when most rows start a
  new group. A worker thread no longer looks such strings up in its own table
  before the merge looks them up again. A string column with few values, and
  a query on one thread, work as before. A profile shows the affected batches
  as `GroupBy.Append`.
- Vortex scans now decode on all of a query's CPU threads. Before, they decoded
  only on the I/O threads, one by default, so adding threads barely helped. TPC-H
  Q1 over SF 10 Vortex files with 32 threads went from 4.0 to 0.48 seconds.
- `GROUP BY` on string keys is 5 to 10% faster with many groups. Each distinct
  key's hash is now computed once and kept; before, it was computed again
  whenever the key was looked up, compared or merged.
- `GROUP BY` on a decimal column of at most 18 digits is about three times
  faster and uses about half the memory. Such a key is now grouped by its
  value like an integer; before, it was handled like a string.
- Fixed a cancelled query that could leave an imported Arrow stream unreleased
  until its `Query` object was destroyed. It happened when the cancel arrived
  just after the stream's `get_next` callback returned.
- A semi join, or an inner join that only filters, with a large build side now
  prepares its scan filter on all worker threads. With 32 threads a join of
  `lineitem` to a 15M-key build runs about 1.7 times faster at SF 10.
- Right semi and anti joins, and the unmatched rows of right and full outer
  joins, are now emitted by all worker threads after the probe, in full
  batches. One thread emitted them before, one build batch at a time. TPC-H
  Q21 through SQL runs about 1.3 times faster at SF 10 with 32 threads.
- Right and full outer joins, and a SQL `LEFT JOIN` that the planner runs with
  the preserved table as the hash-build side, now probe on all worker threads.
  Before, each thread recorded its matched rows while holding the join's lock.
  At SF 10 with 32 threads such joins run 1.4 to 3 times faster, and TPC-H Q13
  through SQL about 1.4 times faster.
- `GROUP BY` with many groups now uses every worker thread to merge the
  threads' partial results, where it used at most eight, and to free them,
  where it used one. With 32 threads, queries with 50,000 to 15 million groups
  run 1.3 to 3 times faster, and TPC-H Q10 through SQL about 2 times faster.
- Fixed wrong results when one query reads the same relation twice and that
  relation has a `LIMIT`, a window function, `any_value` or a floating-point
  aggregate. A CTE with `LIMIT` that was joined to itself could return rows
  from two different samples. Such a relation is now evaluated once. A table
  registered from a one-shot Arrow stream can also be named twice in one
  statement; it failed before with `stream input has already been executed`.
- SQL `OR` conditions across joined tables now filter each table before the
  join when their arms use constant arithmetic or casts, such as
  `l_quantity <= 1 + 10`. TPC-H Q19 runs about 19 times faster at SF 10.
- Added metadata-only cardinality estimation (using Parquet row-group bounds
  and filter selectivity), DPccp cost-based join ordering with equality
  equivalence classes, per-leaf `OR` filter extraction, selective single-leaf
  `IN` subquery pushdown, and automatic build-side flipping for outer,
  semi/anti, and correlated scalar joins in the SQL planner.
- SQL correlated aggregate subqueries, such as
  `WHERE x < (SELECT avg(y) FROM t WHERE t.k = outer.k)`, aggregate only the
  keys the outer query has when the outer query is the smaller side. TPC-H Q17
  runs about 9 times faster at SF 10 and uses about 1% of the working memory;
  Q20 runs about 5 times faster.
- Added optional Vortex file read and write support (`QUIXOTE_BUILD_VORTEX=ON`),
  exposing C++ `ScanVortex`, `WriteVortex`, `EnableVortexSql`, and
  `RegisterVortex`, Python `Session.scan_vortex` and `Query.sink_vortex` /
  `write_vortex`, and SQL `read_vortex(...)` and `COPY ... (FORMAT VORTEX)`.
- `ORDER BY ... LIMIT` (`TopK`) now runs per-context local heaps in parallel
  across worker threads (merging local winners at EOF while preserving exact
  source-order tie breaking) and uses first-key scalar screening for multi-key
  sorts, lifting the 512-row parallel multi-key cap on late-materialized top-K.
- Eligible `ORDER BY ... LIMIT` queries over Parquet and Vortex files now use
  automatic late-materialized top-K (scanning sort keys and filter columns
  first, then fetching payload columns only for winning row positions while
  skipping untouched row groups and pages with or without Parquet page
  indexes).
- Parquet scans (`scan_parquet`, `register`, `read_parquet(...)`, and SQL
  `FROM 'path'` / `DESCRIBE 'path'` literals) expand `*`, `?`, `[...]`, and
  recursive `**` glob patterns, and `read_parquet(?)` accepts bound string
  parameters in ADBC prepared statements.
- Finished queries release their logical metadata charge, profiler reference,
  and session ownership before waking `Wait()` / `collect()` callers so
  `Runtime.stats()["metadata_logical_bytes"]` does not race with worker task
  teardown.
- Multi-threaded Parquet scans feeding `ORDER BY` and `ORDER BY ... LIMIT` now
  deliver batches out of order with source row ordinals instead of blocking
  behind the earliest row group, preserving exact tie order while scaling
  across worker threads.
- SQL queries with `ORDER BY ... LIMIT` where the sort key is not in the
  `SELECT` list now apply `LIMIT` before dropping the extra sort columns so
  sort-and-limit fuses into a top-K stage instead of sorting every row.
- SQL constant folding evaluates pure constant scalar expressions during
  binding so Parquet pruning and scan filters see literals directly, while
  deferring runtime errors until a row reaches the expression.
- Bare SQL integer literals in decimal arithmetic, comparisons, `CASE`, and
  `COALESCE` use their significant digit count (for example, `1 - l_discount`
  stays `DECIMAL(16, 2)` instead of widening to `DECIMAL(22, 2)`).
- `BETWEEN` and `BETWEEN SYMMETRIC` predicates participate in Parquet row-group
  and page-index pruning, contradictory-range short-circuiting, SIMD range
  selection, and fused decimal product reductions.
- Added physical `RightSemi` and `RightAnti` hash joins across the C++ API
  (`JoinType::RightSemi`, `JoinType::RightAnti`), Python API
  (`how="right_semi"`, `how="right_anti"`), and SQL (`RIGHT SEMI JOIN`,
  `RIGHT ANTI JOIN`), with runtime filter pushdown and Grace hash-join spill.
- Added whole-plan top-down column pruning across joins (all 9 join types,
  including residual filters and 0-column outputs), sorts, limits, windows,
  aggregates, `UNION ALL`, and shared subplans so unused columns are dropped
  before hash builds, sorts, and Parquet scans.

## 0.2.0

<small>2026-12-05</small>

The first release on PyPI. Install it with `pip install quixote-engine` and
import it as `quixote`. The Python, C++ and SQL interfaces are experimental and
will change.

- Wheels for CPython 3.11 through 3.14 on Linux x86-64 (`manylinux_2_28`),
  macOS 15 on Apple Silicon, and Windows x86-64. See [Install](installation.md).
- Run SQL with `session.sql()` and `session.execute()`: PostgreSQL-style
  queries, views, in-memory tables, `INSERT`, `UPDATE`, `DELETE` and
  `COPY ... TO` Parquet. DuckDB's TPC-H queries Q01 through Q22 run unchanged. See
  [SQL](sql.md).
- Query Quixote from ADBC tools with the ADBC 1.1 driver in the Python package.
  The driver passes the ADBC driver validation suite and does not load Python,
  Arrow C++ or Parquet libraries. See [ADBC](adbc.md).
- Build queries from Python or C++: filters, projections, all join types,
  grouped aggregates, window functions, set operations, sorting, top-K and
  linear-time UTF-8 regular expressions.
- Pass Arrow data in and out without copying through the Arrow C Data and C
  Stream interfaces: 19 scalar types plus struct, list, large list and map
  columns.
- Read and write Parquet without Arrow C++, with Zstd, Snappy, LZ4 and Gzip
  pages and row-group and page-index pruning. See [Parquet](parquet.md).
- Set a memory budget per query. Sorts, joins, grouped aggregates and set
  operations spill to disk when they outgrow it.
- Inspect per-operator time, rows and memory with `QueryProfile`, and export
  OTLP JSON or Perfetto traces. See [Profiling](profiling.md).
- Embed the engine in C++ with standalone SDKs for Linux and macOS. The Windows
  SDK is not yet qualified. See [C++](cpp.md).
