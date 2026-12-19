---
type: Reference
title: "Vortex reads and writes"
description: "Describe optional Vortex file integration through its Rust library."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-16T14:12:57Z" }
---

# Vortex reads and writes

The optional Vortex component reads and writes local
[Vortex](https://github.com/vortex-data/vortex) files through the same query API
as Parquet. It wraps Vortex's own Rust library through its C interface; Quixote
does not reimplement the format. The [design](design/vortex.md) explains the
approach and the research it supports. Build setup and the pinned release are in
[development](development.md#optional-vortex-scan-and-writer). The component is
not in the default wheel.

```python
query = session.scan_vortex("data.vortex", columns=["x", "y"])
query.filter(qe.col("x") < 512).sink_vortex("out.vortex")
```

C++ uses `ScanVortex`, `WriteVortex`, `EnableVortexSql` and `RegisterVortex` from
`<quixote/vortex.h>` and links `Quixote::vortex`. SQL sessions with Vortex enabled
accept `read_vortex('path' | ['a', 'b'] | 'directory')` and
`COPY ... TO 'path' (FORMAT VORTEX)`. Python sessions enable both automatically.
`session.register(name, path)` and SQL `tables=` mappings choose Vortex when every
path is a `.vortex` file or a directory holding `.vortex` files and no `.parquet`
files. ADBC connections do not support Vortex.

## Contracts

- Column selection, order and missing/duplicate-name errors follow `ScanParquet`.
  A multi-file scan requires the same type for each selected column in every
  file; selecting all columns also requires every file to have the same column
  set. An empty column list counts rows from metadata without reading data.
- `scan_vortex` and `ScanVortex` read files in the given order. SQL
  `read_vortex` and table registration also accept directories and expand
  them to their `.vortex` files sorted by name.
- Files must stay unchanged while a scan or a query derived from it exists.
  Queries share one Vortex session. When a path names a different file than
  before (device, inode, size, modification or change time), later plans use a
  fresh session, so a scan planned after an overwrite sees the new file.
- Paths are taken literally: they are resolved through the filesystem (so `..`
  after a symlink follows the link) before Vortex sees them, and a resolved path
  containing `*?[]{}`, including in the working directory, is rejected because
  Vortex would read it as a glob pattern.
- Every supported column type round-trips except the large forms: `LargeUtf8`,
  `LargeBinary` and `LargeList` read back as `Utf8`, `Binary` and `List`. Vortex
  does not distinguish them. Types the engine lacks, such as fixed-size lists,
  fail at planning and name the column; other columns of the file stay readable.
- The writer refuses nested columns (struct, list, map) that contain string or
  binary values. Vortex returns those values as Arrow views, which Quixote's
  Arrow import converts only at the top level. Numeric nested columns work.
- Writes go to a temporary file that replaces the target only after Vortex
  writes its footer. Without `overwrite`, an existing target fails and is left
  untouched. Failure or cancellation leaves no output. `COPY` rejects a
  compression option; Vortex chooses its own encodings.

## How the scan runs

Scan contexts claim 65,536-row ranges in order and can read consecutive ranges
together. Vortex decodes the selected columns on Quixote's CPU threads and
reads files on its own threads. Each Arrow batch counts against the query's
memory budget while the context holds it. If a filter keeps at least seven
of every eight rows in a slice, Quixote can pass the source columns and
row indices to the next operator. Decimal reductions keep their inputs
contiguous for vectorized arithmetic. When every row passes, a reduction
without distinct aggregates can read the slice directly. Output that can
outlive a scan batch gets its own budgeted storage.

Unfiltered aggregates, including `COUNT(DISTINCT id)` and grouped queries,
read fixed-width values and normalized strings directly from the batch.
Group and distinct tables copy the values they keep. Small decimals still
need narrowing. For fixed-width inputs without decimals, each scan can read
up to four adjacent ranges of one file when the budget allows it and there
are enough ranges to keep all contexts busy.

Vortex evaluates the parts of an `AND` filter it can translate exactly and
exports only the passing rows. With `phrase <> '' AND url LIKE '%term%'`,
Quixote tests `LIKE` only on rows with a nonempty phrase. An
`OR` or `NOT` must translate in full. Quixote keeps expressions together
when splitting or reordering them could hide an error. Vortex can evaluate
comparisons of integer, date and decimal columns with literals or with a column
of the same type, equality and `IN` on strings, `BETWEEN`, null tests, and
`AND`, `OR` and `NOT` of these. Literals must convert to the column's type
without rounding. Floats, string ordering, `LIKE` and computed expressions stay
in Quixote. For a literal substring search, repeated Arrow views with the
same buffer, offset and length can reuse a match within a slice. Short
strings stored inside the view are searched directly.

After at least four pushed scans, Quixote stops pushing if Vortex has
returned more than half the rows read so far, or more than one eighth for
fixed-width scans. This counts rows before Quixote evaluates the remaining
conditions. Fixed-width scans with a runtime join filter keep all predicates
in Quixote so the join can reject rows first. Scans that need source row
positions also keep all predicates in Quixote.

For a grouped reduction that reads both decimal and string or binary
columns, Quixote keeps the filter in Vortex when Vortex can evaluate it
in full and there are no runtime join filters or distinct aggregates.
This lets the reduction narrow consecutive decimals and reuse the
normalized strings. Each reader takes up to sixteen ranges, scaled to
the number of scan contexts.

A pushed scan usually reads up to four consecutive ranges of a file. It
reads up to two for a residual filter on a scan with string or binary
columns. A fixed-width scan also uses two when grouping four would leave
contexts idle. It can read up to sixteen when several large files supply
enough work for all contexts.

Vortex 0.93 exports every decimal of up to 38 digits as 16-byte `Decimal128`.
A decimal of at most 18 digits is kept in eight bytes. When all the selected
decimals are valid, Quixote omits the validity bitmap even for a nullable
column. This lets arithmetic and sums process batches without checking each
value for nulls.

For eligible joins, Quixote reads the `Int32`, `Int64` or `Date32` keys first
and tests the build side's bitmap or Bloom filter. Null keys fail the test.
The join still checks composite keys and preserves duplicate matches. When
the build supplies only minimum and maximum keys, the scan skips this step.
If Vortex can evaluate a predicate in full and doing so removes all
variable-width columns from the scan output, Quixote tests the join keys
on those filtered rows instead.

Key-first scans request the other columns only at the surviving file positions.
They skip that read entirely if no key passes. A filter with a pushed condition
and two literal searches on different columns can also defer the second
column. For example, after testing `phrase <> ''`, Quixote can test
`title LIKE '%term%'` before requesting `url` for `url NOT LIKE '%site%'`.
It gets the pushed condition as a Boolean column to preserve file positions.

These scans usually combine two ranges, or up to four for joins with enough
work and memory. Once four such reads finish, Quixote returns to a single
pass for subsequent reads if more than one fifth of source rows have needed
the other columns. Scans that need source positions or already fetch by
position skip this optimization.

## Compare TPC-H results and profiles

With both formats enabled, start from the Parquet tables written by
[`generate.py`](../benchmarks/tpch/generate.py). This example checks three
queries through both Python plans and SQL, then compares the SQL profiles for Q19.

```sh
uv run --no-sync python -m benchmarks.tpch.vortex_parity \
  --parquet-dir build/tpch-data/sf1.0/tables --out-dir build/vortex-tpch-sf1 \
  --frontend both --queries 6,12,19 --profile-dir build/vortex-profiles
uv run --no-sync python benchmarks/tpch/profile.py --compare \
  build/vortex-profiles/sql/Q19/parquet build/vortex-profiles/sql/Q19/vortex
```

Omit `--queries` to run all 22 queries. The command replaces the selected
tables in `--out-dir` unless you pass `--skip-convert`. Use a new directory for
each profile run or omit `--profile-dir` to run without profiling. The defaults
are eight CPU threads and four I/O threads (`--threads` and `--io-threads`).

The default `--frontend plans` compares Python plan results exactly.
`--frontend sql` runs DuckDB's TPC-H SQL in Quixote with the benchmark's
declared primary keys. It checks column names and types, allows ties in the
sort order and uses the benchmark's tolerance for floating-point results.
Both modes compare Vortex with Parquet and exit nonzero on differences or
query errors. To check both readers against DuckDB independently, run

```sh
QUIXOTE_TEST_VORTEX=1 QUIXOTE_TEST_PARQUET=1 uv run --no-sync pytest tests/tools/test_tpch_sql.py
```

In a filtered profile, `VortexScan` counts source rows and `Filter` reports
how many passed, including predicates evaluated by Vortex. The trace spans
`VortexScan.PushedRead` and `VortexScan.Read` count the rows Vortex returned
with and without filter pushdown, before Quixote applies any remaining
predicates. They include decoding and Arrow conversion. When the scan
defers columns, these spans cover the first columns and the selection.
`VortexScan.Predicate` counts rows evaluated for a Boolean column, and
`VortexScan.DeferredPayload` counts rows returned for the other columns.
These counts do not measure how many compressed blocks Vortex decoded.
On `VortexScan`, `runtime_filter_rows_in` counts rows tested by join filters
and `runtime_filter_rows_pruned` counts the rows they rejected. A later join
can test surviving rows again, so the first counter can exceed the source
row count. With no separate `Filter`, `VortexScan.rows_out` counts survivors.
Vortex handles file I/O internally, so Quixote cannot report physical requests
or bytes for those calls. `VortexWrite` reports how many batches and rows
arrived and how many the writer accepted. Late materialization still uses `Fetch`.

For an unfiltered scan grouped by one integer key with `HAVING` on a narrow
decimal sum, `VortexScan.CheckKeyOrder` reports an extra read of the key.
Quixote checks the order within each range and across ranges and files.
If keys are nondecreasing and have no validity bitmap, the engine can drop
failing groups inside each range. It keeps both endpoints because equal keys
can cross a boundary. An inversion or a key bitmap disables early pruning.

## Compare SQL speed on Parquet and Vortex

Start with a clean checkout and a [build with both readers](development.md#optional-vortex-scan-and-writer).
Use the same installed Quixote package for both formats. The TPC-H runner
also needs the matching CMake build directory for its SIMD check. Pass
`--build-dir` if the runner cannot find it under `build/wheel` or `build/dev`.

Generate the [benchmark datasets](user/benchmarks.md#run-it-yourself) once.
Skip the first two commands if you already have them. The converter uses
the upstream Vortex 0.93.0 writer in an isolated environment. It preserves
the rows and file boundaries, records hashes and writes to a new `vortex/`
directory beside each dataset's `tables/` directory.

```sh
uv run --no-project benchmarks/tpch/generate.py build/tpch-data/sf100 --scale 100 --threads 16
uv run --no-project benchmarks/clickbench/prepare.py build/clickbench-data/partitioned --download --threads 16
uv run --no-project benchmarks/prepare_vortex.py --data-dir build/tpch-data/sf100
uv run --no-project benchmarks/prepare_vortex.py --data-dir build/clickbench-data/partitioned
```

On Linux with `numactl`, run each suite on the same pinned physical cores.
The suites check the file hashes before timing and reject a changed
dataset when resuming. Each query gets one checked warmup and three
timed runs. The timer starts after table registration and covers SQL
planning through Arrow export. Both readers get the same 16 GiB query
budget so every query in both suites runs without spilling.

```sh
uv run --no-sync python benchmarks/tpch/suite.py \
  --data-dir build/tpch-data/sf100 --out-dir build/tpch-results/formats \
  --engines quixote-sql,quixote-sql-vortex --threads 64,32,16,8 --runs 3 \
  --memory-limit "96 GiB" --query-memory-limit "16 GiB" \
  --io-threads 8 --pin physical --numa-node 0 --max-background-cpus 0.1
uv run --no-sync python benchmarks/clickbench/suite.py \
  --data-dir build/clickbench-data/partitioned --out-dir build/clickbench-results/formats \
  --engines quixote-sql,quixote-sql-vortex --threads 64,32,16,8 --runs 3 \
  --memory-limit "96 GiB" --query-memory-limit "16 GiB" --max-spill-bytes 64GiB \
  --io-threads 8 --pin physical --numa-node 0 --max-background-cpus 0.1
```

To redraw the published charts, use a checkout of the `benchmark-data`
branch at `build/benchmark-data`. The renderer checks the report hashes,
query results, CPU placement and background CPU use.

```sh
uv run --no-sync python scripts/render_benchmark_charts.py --format-comparison \
  build/benchmark-data/tpch/sf100-scaling/2026-12-14-faa130c-formats \
  build/benchmark-data/clickbench/epyc-7763/2026-12-14-faa130c-formats
```

## Known gaps

- Vortex 0.93 never fully frees a session that has run a scan (about 90 KB).
  The shared session avoids this per query; each file replacement that forces a
  new session still retains one. Not yet reported upstream.
- Quixote charges copied batches and the Vortex buffers it holds to the
  query budget. Vortex's internal allocations for decoding, reading ahead
  and evaluating pushed filters fall outside that budget. Quixote caps
  temporary storage for converting string views and dictionaries at the
  budget's remaining bytes but does not charge it to the budget.
- Nested columns with string or binary values (see Contracts).
- Vortex performs its own file reads, so they bypass Quixote's I/O scheduling.
  A CPU thread waits while Vortex reads, so cold storage can leave it idle.
- No statistics pruning beyond what Vortex does for a pushed filter.
- The Vortex code is not covered by the sanitizer builds; only the C++ wrapper is.
