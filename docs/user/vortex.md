---
type: Guide
title: "Vortex"
description: "Read and write Vortex files with a source build that enables Vortex."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T09:42:53Z" }
---

# Vortex

Read and write local [Vortex](https://github.com/vortex-data/vortex) files in
Python, SQL, and C++ using a source build with Vortex enabled. Standard Python
wheels and the [ADBC driver](adbc.md) omit Vortex.

## Build with Vortex

Follow the [Vortex build instructions](https://github.com/kenn-io/quixote/blob/main/docs/development.md#optional-vortex-scan-and-writer)
to install the local Rust 1.99.1 toolchain and check out Vortex 0.93.0. Configure
CMake with `QUIXOTE_BUILD_VORTEX=ON` and set `QUIXOTE_VORTEX_SOURCE` to that
checkout. Pass both settings when installing the Python package too. If
`scan_vortex` raises `NotImplementedError` with "Quixote was built without
Vortex support", run `print(qe.__file__)` to check which package Python loaded.

CMake accepts Linux x86-64 and macOS on Apple Silicon. The Vortex component does
not build on Windows. Quixote has verified the Vortex component on Linux x86-64.
Apple Silicon testing is still open.

## Read, query and write

Run `examples/vortex_roundtrip.py` with PyArrow installed. It writes sales to a
Vortex file, saves sales of 100 or more to a second file, and queries that file
with SQL, returning two rows: west with 200 and east with 120.

```python
--8<-- "examples/vortex_roundtrip.py"
```

- **Python.** Call `qe.scan_vortex(path, columns=["region", "amount"])` or
  `session.scan_vortex(...)` with a file, directory, glob pattern or nonempty list
  of them as strings or `pathlib.Path` objects. Include columns used by filters as well as outputs.
  Omit `columns` to read every field, or pass `columns=[]` to count rows from
  metadata without reading column data.
- **[SQL](sql.md#query-vortex-files).** Use `read_vortex('sales.vortex')`,
  `read_vortex(['a.vortex', 'b.vortex'])`, `read_vortex('directory/')`, a glob pattern
  such as `read_vortex('sales/*.vortex')`, or a string parameter, `read_vortex(?)`. A bare
  `FROM 'sales.vortex'` is an error that names `read_vortex()`. Python's
  `session.register(name, path)` and `tables={"t": path}` choose Vortex when
  every entry is a `.vortex` file, a pattern for such files, or a directory containing
  `.vortex` files and no `.parquet` files.
- **[C++](cpp.md).** Request the `vortex` component of the
  [SDK](installation.md#optional-cmake-components), link `Quixote::vortex`, and
  include `<quixote/vortex.h>`. Use `ScanVortex` and `WriteVortex` for files.
  Call `EnableVortexSql(session)` for SQL, or `RegisterVortex` to register a
  file or directory as a table.

## File and type limits

- **Paths and order.** Lists keep their order. A directory stands for its `.vortex`
  files and a pattern such as `sales/*.vortex` for the files that match, both in
  sorted path order. Quixote rejects a file whose resolved path has one of
  `*?[]{}` in it. Keep files unchanged while any query refers to them.
- **Damaged files.** Damaged data in a file can end the whole process, because Vortex
  then stops it and does not report an error. Read a file that may be damaged in a process
  of its own.
- **Schemas.** Each selected column must have the same name and type in every
  file, and selecting all columns requires the same column set. If a file has an
  unsupported column such as a decimal of 256 bits, select the other columns
  explicitly.
- **Types.** `LargeUtf8`, `LargeBinary`, and `LargeList` read back as `Utf8`,
  `Binary`, and `List`. [Fixed-size lists](semantics.md#fixed-size-lists) read as `List`. Numeric nested columns work. The writer rejects lengths
  of time, and structs, lists, and maps containing strings or binary values.
- **Writes.** Quixote writes to a temporary file and publishes it only after the
  write succeeds. `sink_vortex` and its alias `write_vortex` refuse to replace an
  existing file unless you pass `overwrite=True`. In SQL,
  `COPY (SELECT * FROM sales) TO 'out.vortex' (FORMAT VORTEX)` replaces it, unless you add
  `OVERWRITE false`. The file has the permissions that a
  [Parquet file](parquet.md) would have: the usual ones if it is new, and those of the old
  file if it replaces one. Vortex chooses its own encodings. `COPY` rejects a `COMPRESSION` option.

## What the scan can skip

Quixote splits files into 65,536-row ranges and decodes them in parallel. Vortex
can filter encoded values before returning rows. For example, given
`phrase <> '' AND url LIKE '%term%'`, Vortex can discard rows with empty phrases
before Quixote searches remaining URLs. Quixote takes over filtering when too
many rows pass, and keeps the whole filter when it needs original row positions
or can use a join filter first on fixed-width columns.

For eligible joins on `Int32`, `Int64`, or `Date32` keys, Quixote checks decoded
keys before copying other columns. This avoids copies for non-matching rows,
though Vortex still reads and decodes selected columns. For some
`ORDER BY ... LIMIT` queries, Quixote can read sort keys first and fetch
remaining columns only for the winning rows.

## Reading a profile

Pass `profile=True` to `collect()`, `stream()`, or `sink_vortex()` to inspect
Vortex execution in a [query profile](profiling.md):

- **Row counts.** `VortexScan` counts source rows and `Filter` reports how many
  passed. Without a separate `Filter`, `VortexScan.rows_out` counts survivors.
- **Read spans.** In the trace, `VortexScan.PushedRead` counts rows that passed
  Vortex's part of the filter, though Quixote can still reject some of them.
  `VortexScan.Read` means Vortex read the range without filtering it.
- **Join filters.** On the scan, `runtime_filter_rows_in` counts rows tested by
  join filters and `runtime_filter_rows_pruned` counts rows rejected. A later
  join can test a surviving row again.
- **Writes.** `VortexWrite` reports how many rows the writer accepted.

Vortex handles file reads internally, so zero physical reads and bytes do not
mean the query avoided disk access. CPU workers wait on those reads, which can
slow queries on cold files. Quixote counts copied batches and held Vortex
buffers against the query memory limit. Vortex can use extra memory for decoding
and read-ahead. Vortex 0.93 also retains about 90 KB per session that has read a
file. Quixote shares one session across queries, but replacing a file can cause
the next scan to start a new session.

## What has been verified

Quixote reads [files written by Vortex](https://github.com/kenn-io/quixote/tree/main/tests/fixtures/vortex)
as well as its own output. All 22 TPC-H queries at scale factor 1 returned
matching results on [Parquet](parquet.md) and Vortex through both SQL and Python
query plans. The SQL answers also matched DuckDB 2.0.1.

## Parquet and Vortex

We have not compared the two formats with this release. We did in December 2026 with Quixote 0.5.0, and Vortex was ahead on TPC-H then:
[the results](https://github.com/kenn-io/quixote/tree/benchmark-data/tpch/sf100-scaling/2026-12-14-faa130c-formats).
Reading Parquet has become much faster since, above all with 64 threads and for files with the newer encodings, so those times no
longer say which format is the faster one. If it matters to you, time your own queries with both.

The [Vortex reference](https://github.com/kenn-io/quixote/blob/main/docs/vortex.md)
lists supported filters and shows
[how to repeat the comparison](https://github.com/kenn-io/quixote/blob/main/docs/vortex.md#compare-sql-speed-on-parquet-and-vortex).
It also lists the [known gaps](https://github.com/kenn-io/quixote/blob/main/docs/vortex.md#known-gaps).
