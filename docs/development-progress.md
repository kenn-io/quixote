# Development status

Quixote is an experimental C++20 query engine for Apache Arrow data and local
Parquet files with Python (`quixote-engine`) and C++20 APIs.

## Current baseline (`8c70ca9`)

- **Arrow interchange and types**: Arrow C Data and C Stream interchange for 19
  nullable scalar types and nested `Struct`, `List`, `LargeList`, and `Map`
  columns.
- **Physical operators**: filters, projections, linear-time UTF-8 regular
  expressions, inner/left/right/full/semi/anti/cross joins, scalar and grouped
  aggregates, union/intersection/difference, stable sort and top-K, and window
  functions.
- **Standalone Parquet I/O**: V1/V2 reader and V2 writer for flat and nested
  columns without linking `libarrow` or `libparquet`; supports uncompressed,
  Zstd, Snappy, LZ4_RAW, and Gzip compression, plus row-group and page-index
  pruning.
- **Runtime, memory, and spilling**: work-stealing CPU thread pool with bounded
  fairness, lock-free memory accounting, optional disk spilling for sorts,
  Grace hash joins, grouped aggregates, and set operations, and `QueryProfile`
  export (JSON, OTLP/HTTP JSON, and Perfetto trace JSON).
- **SIMD**: runtime-dispatched AVX2 (x86-64) and NEON (arm64) kernels verified
  against scalar implementations.
- **Verification**: 45 native CTest suites, 1,974 Python tests (Linux) / 1,964
  Python tests (macOS arm64), 16 relocated C++ SDK consumer checks, and TPC-H
  Q01–Q22 verified against DuckDB 2.0.1 at SF 1.0, SF 10, and SF 100 on both
  Linux x86-64 and Apple Silicon.

## SQL frontend (in progress on `feature/sql-and-adbc`)

- `Session::Sql`/`Execute` and Python `session.sql`/`execute`/`register` lower
  PostgreSQL-style SQL with DuckDB analytical conventions into `Query` plans.
  Design: [docs/design/sql-and-adbc.md](design/sql-and-adbc.md).
- DuckDB's unmodified TPC-H Q01–Q22 SQL matches DuckDB 2.0.1 names, Arrow types,
  decimal scales, rows and order at SF 0.01 (`tests/tools/test_tpch_sql.py`)
  and was checked once at SF 1 on Linux x86-64. The only type difference is
  `SUM(int)`: `int64` instead of `decimal(38, 0)` (Q12).
- Limitation: SQL plans are correct but slower than the hand-written TPC-H plans.
  Warm SF 1 medians on Linux x86-64 with 8 CPU threads: Q01 84 ms (hand-written
  29 ms), Q03 183 ms (37 ms), Q07 860 ms (39 ms), Q18 869 ms (21 ms), Q19 860 ms
  (32 ms). Likely causes: wider decimal arithmetic, no column pruning through
  joins and first-table join order. Published benchmarks still use the
  hand-written plans.
- ADBC 1.1 driver: `Quixote::adbc` (static) and `libquixote_adbc` (exports only
  `AdbcDriverInit` and `QuixoteAdbcDriverInit`; links no Arrow, Python or Parquet
  shared library), bundled in the Python package as `quixote.adbc`. Checked by C11
  tests (static and `dlopen`), `adbc_driver_manager` tests, and a manual build of a
  C consumer against a relocated installed SDK on Linux x86-64. Not yet part of
  `scripts/qualify_install.py` or verified on macOS.
- ADBC Driver Foundry validation suite (`validation/`, framework pinned to
  `e4c18a5`; `uv run --project validation pytest validation/tests`): on Linux
  x86-64 against `build/dev`, 326 tests pass and 12 skip (first run: 140
  passed). The skips are features declared unsupported: CHECK, foreign-key,
  primary-key and unique constraint metadata (4), statistics, a second catalog's
  table schema, changing the current catalog, changing the current schema,
  ingest into and replacement in a second catalog, transactions, and decimals
  with a negative scale. `validation/queries` records where Quixote keeps a time
  zone or large offsets that the suite normalizes, and marks `TIMESTAMP(p)`
  precision as partial (stored at an Arrow unit, not rounded to p digits). The
  wheel workflow runs the suite against a candidate wheel's driver on Linux and
  macOS; Windows does not build yet. Parquet does not yet read or write
  non-microsecond timestamps, zones other than UTC or time-of-day types.

See [docs/user/benchmarks.md](user/benchmarks.md) for current TPC-H reference
numbers and reproduction steps, [docs/design/engine.md](design/engine.md) for
architecture contracts, and [docs/releases/0.1.0a1.md](releases/0.1.0a1.md) for
the alpha release checklist.
