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
When a scan reads text or binary data, Vortex can apply some filters to
encoded values before returning rows. For example, it can check a string
once per distinct value in a dictionary. Quixote evaluates the filters
itself if Vortex cannot express every condition exactly, or if the scan
needs the original row positions. If more than half the rows pass during
the first few reads, Quixote can take over filtering for the rest of the scan.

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
means Vortex applied the filter. `VortexScan.Read` means it read the range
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

Which format runs faster depends on the query and the number of cores.
In two runs of the same 22 SQL queries at scale factor 10 on an AMD EPYC
7763 with a warm file cache, Vortex took less time overall at 8 and 32
cores. Parquet took less time at 64 cores. At all three settings, Vortex
was quicker on Q11, Q20 and Q22, and Parquet was quicker on Q1, Q12 and Q18.

See the [Vortex reference](https://github.com/kenn-io/quixote/blob/main/docs/vortex.md)
for supported filters and the comparison command, and the
[development results](https://github.com/kenn-io/quixote/blob/main/docs/development-progress.md#vortex-scan-and-writer)
for measurements and limitations.
