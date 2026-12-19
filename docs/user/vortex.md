---
type: Guide
title: "Vortex"
description: "Read and write Vortex files with a source build that enables Vortex."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-16T14:12:57Z" }
---

# Vortex

Quixote can read and write local [Vortex](https://github.com/vortex-data/vortex)
files in Python, SQL and C++. You need a source build with Vortex enabled.
The standard Python wheels and the [ADBC driver](adbc.md) omit Vortex.

## Build with Vortex

Follow the [Vortex build instructions](https://github.com/kenn-io/quixote/blob/main/docs/development.md#optional-vortex-scan-and-writer)
to install the local Rust 1.99.1 toolchain and check out Vortex 0.93.0.
Set `QUIXOTE_BUILD_VORTEX=ON` and point `QUIXOTE_VORTEX_SOURCE` at that
checkout. For Python, pass both settings when installing the package too.
If `scan_vortex` raises `NotImplementedError` with "Quixote was built without
Vortex support", use `print(qe.__file__)` to check which package Python loaded.

CMake accepts Linux x86-64 and macOS on Apple Silicon. Quixote has verified
the Vortex component on Linux x86-64. Apple Silicon testing is still open.
The component does not build on Windows.

## Read, query and write

Run `examples/vortex_roundtrip.py` with PyArrow installed. It writes sales to a
Vortex file, saves sales of 100 or more to a second file and reads that file
with SQL. The result has two rows, west with 200 and east with 120.

```python
--8<-- "examples/vortex_roundtrip.py"
```

In Python, call `qe.scan_vortex(path, columns=["region", "amount"])` or
`session.scan_vortex(...)` with a file or a nonempty list of files.
Pass strings or `pathlib.Path` objects. Include columns used by filters as
well as outputs. Omit `columns` to read every field, or pass `columns=[]`
to count rows from metadata without reading column data.

In [SQL](sql.md#query-vortex-files), use `read_vortex('sales.vortex')`,
`read_vortex(['a.vortex', 'b.vortex'])` or `read_vortex('folder/')`.
A bare `FROM 'sales.vortex'` invokes the Parquet reader.
Python's `session.register(name, path)` and `tables={"t": path}` choose
Vortex when every entry is a `.vortex` file or a directory containing
`.vortex` files and no `.parquet` files.

In [C++](cpp.md), request the `vortex` component of the [SDK](installation.md#optional-cmake-components),
link `Quixote::vortex` and include `<quixote/vortex.h>`. Use `ScanVortex`
and `WriteVortex` for files. Call `EnableVortexSql(session)` to enable SQL,
or `RegisterVortex` to register a file or directory as a table.

## File and type limits

- File lists keep their order. SQL expands directories in sorted path order.
  Use literal paths. Quixote rejects `*?[]{}` anywhere in the resolved path.
  Keep files unchanged while any query refers to them.
- Each selected column must have the same name and type in every file.
  Selecting all columns requires the same column set. If a file has an
  unsupported column such as a fixed-size list, select the other columns
  explicitly.
- `LargeUtf8`, `LargeBinary` and `LargeList` read back as `Utf8`, `Binary`
  and `List`. Numeric nested columns work. The writer rejects structs,
  lists and maps containing strings or binary values.
- Writes use a temporary file and publish it only after the write succeeds.
  To replace an existing file, pass `overwrite=True` to `sink_vortex` or
  its alias `write_vortex`. In SQL, use `COPY (SELECT * FROM sales) TO
  'out.vortex' (FORMAT VORTEX, OVERWRITE true)`. Vortex chooses its own
  encodings. `COPY` rejects a `COMPRESSION` option.

## What the scan can skip

Quixote splits files into ranges of 65,536 rows and decodes them in parallel.
Vortex can apply filters to encoded values before returning rows. For
example, given `phrase <> '' AND url LIKE '%term%'`, Vortex can discard
rows with empty phrases before Quixote searches the remaining URLs.
Quixote takes over filtering when too many rows pass. It keeps the whole
filter when it needs original row positions or can use a join filter first
on fixed-width columns.

For eligible joins on `Int32`, `Int64` or `Date32` keys, Quixote checks
decoded keys before copying the other columns. This saves copies for rows
that cannot match. Vortex still reads and decodes the selected columns.
For some `ORDER BY ... LIMIT` queries, Quixote can read the sort keys first
and fetch the remaining columns only for the winning rows.

## Reading a profile

Pass `profile=True` to `collect()`, `stream()` or `sink_vortex()`.
In a [query profile](profiling.md), `VortexScan` counts source rows and
`Filter` reports how many passed. Without a separate `Filter`,
`VortexScan.rows_out` counts survivors. In the trace, `VortexScan.PushedRead`
counts rows that passed Vortex's part of the filter. Quixote can still
reject some of these rows. `VortexScan.Read` means Vortex read the range
without filtering it. `VortexWrite` reports how many rows the writer accepted.

On the scan, `runtime_filter_rows_in` counts the rows that join filters
tested and `runtime_filter_rows_pruned` counts the rows they rejected.
A later join can test a surviving row again.

Vortex handles file reads internally. Zero physical reads and bytes in the
profile do not mean the query avoided disk access. CPU workers wait for
these reads, which can slow down queries on cold files. Quixote counts
copied batches and the Vortex buffers it holds against the query memory
limit. Vortex can use additional memory for decoding and reading ahead.
Vortex 0.93 also retains about 90 KB per session that has read a file.
Quixote shares a session across queries, but replacing a file can cause
the next scan to start a new session.

## What has been verified

Quixote reads [files written by Vortex](https://github.com/kenn-io/quixote/tree/main/tests/fixtures/vortex)
as well as its own output. All 22 TPC-H queries at scale factor 1 returned
matching results on [Parquet](parquet.md) and Vortex through both SQL and
Python query plans. The SQL answers also matched DuckDB 2.0.1.

## Parquet and Vortex

On an AMD EPYC 7763 server (Quixote `0.5.0`, commit `faa130c`), Vortex leads
TPC-H SF 100 at every tested core count from 8 to 64 cores and leads ClickBench
from 8 to 32 cores, while Parquet's row-group splitting and narrow-average
optimizations in `0.5.0` pull Parquet slightly ahead on ClickBench at 64 cores.

<div class="qx-chart" markdown>
![Quixote SQL on 64 cores. TPC-H SF 100 took 13.09 s on Parquet and 12.28 s on Vortex. ClickBench took 9.59 s on Parquet and 9.68 s on Vortex.](assets/parquet-vortex-light.svg#only-light)
![Quixote SQL on 64 cores. TPC-H SF 100 took 13.09 s on Parquet and 12.28 s on Vortex. ClickBench took 9.59 s on Parquet and 9.68 s on Vortex.](assets/parquet-vortex-dark.svg#only-dark)
</div>

<div class="qx-chart" markdown>
![Quixote SQL from 8 to 64 cores comparing Parquet and Vortex on TPC-H SF 100 and ClickBench.](assets/parquet-vortex-scaling-light.svg#only-light)
![Quixote SQL from 8 to 64 cores comparing Parquet and Vortex on TPC-H SF 100 and ClickBench.](assets/parquet-vortex-scaling-dark.svg#only-dark)
</div>

| Cores | TPC-H Parquet | TPC-H Vortex | ClickBench Parquet | ClickBench Vortex |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 52.73 s | **36.95 s** (−30%) | 30.88 s | **29.59 s** (−4%) |
| 16 | 29.17 s | **22.44 s** (−23%) | 18.35 s | **17.30 s** (−6%) |
| 32 | 17.29 s | **14.73 s** (−15%) | 11.98 s | **11.24 s** (−6%) |
| 64 | 13.09 s | **12.28 s** (−6%) | **9.59 s** | 9.68 s (+1%) |

- **[TPC-H SF 100](https://github.com/kenn-io/quixote/tree/benchmark-data/tpch/sf100-scaling/2026-12-14-faa130c-formats).**
  Vortex was faster on 18 of 22 queries at 16 cores and 13 of 22 at 64 cores,
  peaking at 2.6 GiB working memory across all 22 queries. The largest Vortex
  gain was Q17 (0.28 s vs. 0.69 s at 64 cores). Parquet stayed ahead on Q01
  (0.54 s vs. 0.77 s at 64 cores) and Q21 (1.66 s vs. 2.23 s at 64 cores).
- **[ClickBench](https://github.com/kenn-io/quixote/tree/benchmark-data/clickbench/epyc-7763/2026-12-14-faa130c-formats).**
  Vortex finished ahead overall from 8 to 32 cores and saved 0.27 s on Q32 at
  64 cores (0.55 s vs. 0.82 s). At 64 cores, Parquet pulled ahead overall
  (9.59 s vs. 9.68 s), winning 28 of 43 queries including selective string
  searches such as Q21 (0.20 s vs. 0.36 s) and split-row-group Q39 (0.10 s vs.
  0.17 s).

Both formats used the same Quixote build, SQL, pinned physical cores on one
socket, warm file cache and 16 GiB per-query limit with zero spilling. The
upstream Vortex 0.93.0 writer converted each Parquet file separately before
timing. All 65 queries matched DuckDB on both formats. The totals include SQL
planning and Arrow export, and exclude file conversion and table registration.

The [Vortex reference](https://github.com/kenn-io/quixote/blob/main/docs/vortex.md)
lists supported filters and shows [how to repeat the comparison](https://github.com/kenn-io/quixote/blob/main/docs/vortex.md#compare-sql-speed-on-parquet-and-vortex).
See the
[development results](https://github.com/kenn-io/quixote/blob/main/docs/development-progress.md#vortex-scan-and-writer)
for measurements and limitations.
