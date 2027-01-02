---
type: Explanation
title: "Vortex file support"
description: "Design, constraints, verification plan, and research program for optional Vortex file support."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-22T09:54:24Z" }
---

# Vortex file support

Status: the scan and the writer exist as [an optional component](../vortex.md) that
the packages do not have. The text below is the proposal of 5 December 2026.

## Why

Parquet works well for full columnar scans, while
[Vortex](https://github.com/vortex-data/vortex) targets workloads Parquet
handles poorly. Vortex can fetch individual rows by position cheaply and
evaluate predicates on compressed data, including FSST strings. Its column
layouts and zone statistics are finer-grained and independent per column.

Quixote should use those capabilities rather than reading Vortex files as a
slower Parquet. This project combines implementation and research: deliver a
correct, usable Vortex scan and writer, and measure which Vortex capabilities
produce whole-query gains in Quixote that its Parquet path cannot match.

## Goals

- Deliver a correct Vortex scan and writer reachable from C++, Python, and SQL,
  with the same query semantics as Parquet scans.
- Build a Quixote-owned C++20 wrapper over Vortex's C FFI so all Vortex use and
  every experiment run through one layer.
- Measure on Linux x86-64 and Apple Silicon whether two Vortex capabilities
  deliver through the C path: sparse row fetch (E1) and string predicates on
  FSST-compressed data (E2).
- Record a measurement-driven decision on which engine-seam changes and upstream
  FFI additions to pursue next.

## Non-goals

- Vortex through the ADBC driver. ADBC sessions stay Parquet-only, while
  `read_vortex` is available through C++ and Python sessions. *(Builder-check call.)*
- Reimplementing any part of the Vortex format, encodings, or layouts in C++.
- Object storage, remote files, or Vortex's own table and catalog formats.
- Shipping Vortex in the default wheel during this project. Wheel inclusion is
  decided after the wheel-size and loaded-library checks below.
- Windows. The optional component targets Linux x86-64 and macOS arm64 only.
- Nested types beyond what the Parquet scan supports at the time of work.
- Custom write layouts or compression strategies. The writer uses Vortex's
  default strategy.

## Anti-goals

The work fails, even if queries return correct results, if any of these happen:

- Vortex, Rust, or Arrow-Rust becomes a dependency of `Quixote::core`,
  `Quixote::parquet`, the interchange component, or the default wheel.
- Vortex starts its own worker pool. `vx_runtime_set_worker_threads` changes a
  process-wide setting and must never be called, because Vortex work runs on
  threads Quixote schedules.
- The Vortex scan weakens the scan contract. Results must keep source order,
  correct row ordinals, EOF signaling, first-error retention, cancellation, and
  drain behavior.
- A performance claim rests on Vortex's published benchmarks or on research
  builds instead of Quixote's own measured source and binaries.
- The Rust source tree is vendored into this repository, or Vortex is forked.
  Improvements go upstream.

## Constraints

- The Vortex C FFI changes between releases. For example, `vx_array_invalid_count`
  gained a session argument after 0.85.0. Quixote pins one exact Vortex release,
  recording the commit, `vortex.h` hash, and `Cargo.lock` hash together.
  Upgrading is an explicit change that reruns the full Vortex test set.
- Vortex reads files written by releases since 0.36.0. Quixote's writer produces
  files at the pinned release's default edition.
- Building requires a Rust toolchain (`cargo`, `rustc`). Rust build output
  counts against the workspace storage budget in `AGENTS.md`, so run
  `scripts/workspace.py check` before configuring.
- Vortex performs file I/O inside its own calls. Local range reads can run on
  Vortex's internal I/O executor even with zero runtime workers. Quixote does
  not control that I/O in this project, and records the limitation rather than
  hiding it.
- Rust-side allocations are invisible to Quixote's memory ledger. Imported Arrow
  buffers are charged at their logical sizes like any foreign Arrow input, while
  Vortex scratch, read-ahead, and retained backing capacity are not charged.
  This remains a known gap until Vortex exposes allocator ownership.
- All repository rules apply: C++20, CMake and Ninja, uv, ccache, PIC static
  archives, behavioral tests first, and the measurement methodology in
  `AGENTS.md`.

## Approaches considered

1. **Baseline first, then capabilities (chosen).** Build the wrapper, then a
   correct `ScanVortex` that pushes column projection into Vortex, keeps file
   order, and applies filters in Quixote, importing rows through Arrow C Stream.
   Add a writer so test and benchmark data come from Quixote, then run E1 and
   E2 through the same wrapper and change the engine seam or FFI only where
   measurements justify it. This gives early real data, a correctness reference,
   and experiments over shipping code, though the first scan has no advantage
   over Parquet.
2. **Experiments first.** Build a standalone C++ harness against the FFI and
   measure E1 and E2 before engine integration. That answers fastest whether the
   claimed gains survive the C path, but positive work must be redone in the
   engine and join-driven experiments cannot run outside it.
3. **Full integration first.** Design a pollable scan, Quixote-owned I/O, and
   row identity, then propose FFI additions upstream before building. That
   matches the eventual production design, but depends on upstream timing and
   commits to seam changes before measurements support them.

The user chose approach 1.

## Design

### Components

| Component | Target | Depends on | Responsibility |
| --- | --- | --- | --- |
| Vortex scan/writer | `Quixote::vortex` (PIC static) | `Quixote::core`, `Quixote::interchange`, `Vortex::ffi_static` | Wrapper layer, `ScanVortex`, `WriteVortex`, `RegisterVortex`, `EnableVortexSql` |
| Python | `quixote._native` | `Quixote::vortex` when built with it | `Session.scan_vortex`, `Query.sink_vortex` |

- CMake option `QUIXOTE_BUILD_VORTEX` is off by default. Developers turn it on
  once in the cached `build/dev` configuration, with `QUIXOTE_VORTEX_SOURCE`
  naming a local checkout of the pinned Vortex release under an ignored path
  (documented in `docs/development.md`). CMake adds its `vortex-ffi` directory
  and links `Vortex::ffi_static`, failing with a clear message if the source is
  missing or not at the pinned commit.
- Without the option, nothing about the build, tests, or wheel changes.
- The installed SDK exports `Quixote::vortex` when built with it, and an
  installed C++ consumer links and runs a scan on both hosts.

### Wrapper layer (`src/vortex/`, private)

The wrapper turns the C FFI into a small C++20 interface so Quixote code above
it never sees `vx_*` types:

- One RAII owner per handle type (session, data source, scan, partition, array,
  dtype, expression, and array sink) using `std::unique_ptr` with the matching
  `vx_*_free`. Clone operations are explicit.
- Every FFI call reporting `vx_error` converts it to Quixote's exported
  exception type with the Vortex message and code. No error is dropped.
- `std::string_view` and `std::span` replace `vx_view` and pointer/length pairs.
- Schema mapping converts a Vortex dtype to a Quixote `Schema`. Unsupported
  dtypes fail at planning and name the column, as Parquet does.
- An expression builder converts the subset of Quixote predicates with
  proven-equivalent Vortex semantics into Vortex expressions. Because the
  baseline scan does not push filters, the builder and its tests arrive with E2.
  *(Implementation ruling: the baseline milestone did not build it.)*
- Row-range and row-index scans open a scan over `[begin, end)` with a
  projection, or with a strictly increasing row-index selection, and pull either
  Arrow C Streams or `vx_array` chunks.
- One shared session (see Baseline scan). The worker-thread setting is never
  touched.

### Baseline scan

Public API, mirroring Parquet:

```cpp
// <quixote/vortex.h>
Query ScanVortex(const Session&, const std::string& path,
                 std::optional<std::vector<std::string>> columns = std::nullopt);
Query ScanVortex(const Session&, const std::vector<std::string>& paths,
                 std::optional<std::vector<std::string>> columns = std::nullopt);
void RegisterVortex(Session&, std::string name, const std::string& path);
void RegisterVortex(Session&, std::string name, const std::vector<std::string>& paths);
void EnableVortexSql(Session&);  // read_vortex(...), COPY ... (FORMAT VORTEX)
```

Python adds `Session.scan_vortex(path, *, columns=None)` and
`Query.sink_vortex(path, *, overwrite=False)` with the same rules as their
Parquet counterparts. SQL adds `read_vortex` through the session hook mechanism
used by `read_parquet` (see [sql-and-adbc.md](sql-and-adbc.md)).

Execution:

- Files must remain unchanged while a scan or a query derived from it exists,
  matching Parquet. Behavior after deletion or replacement under a live plan is
  undefined, but must not crash. Plans and writers share one `vx_session`.
  Because Vortex caches footers by path within a session, the shared session
  records each scanned file's identity (device, inode, size, and modification
  time). When a path names a different file than before, such as after
  `sink_vortex(..., overwrite=True)`, later plans get a fresh session.
  *(Implementation ruling: per-plan sessions leaked about 90 KB per query,
  because Vortex 0.93 never fully frees a session that has scanned.)*
- Vortex reads paths as glob patterns, so Quixote makes paths absolute and
  normalized and rejects paths containing glob characters.
- Vortex does not distinguish `LargeUtf8`, `LargeBinary`, or `LargeList` from
  their ordinary forms. The writer accepts the large types, while scans report
  the ordinary ones. Unlike Parquet, a Vortex round trip does not preserve that
  distinction. The user guide and type tests state this. *(Builder-check call.)*
- Planning opens each file's data source, reads its dtype and row count, and
  checks selected columns by name and type across files. Planning fails if a
  file reports only an estimated row count, because exact granule boundaries
  require exact counts.
- Each file is split into row-range *granules*. A scan context claims one
  granule at a time, in file and range order. Each granule runs as its own
  Vortex scan with `row_range`, the projection, and `ordered = true`.
- A granule's batches arrive through `vx_partition_scan_arrow` and pass through
  Quixote's Arrow C Stream import into `Column`s. Ordinals equal the file's base
  offset plus the granule start plus rows already delivered in that granule.
- Filters run in Quixote, just like a source without pushdown, and `ScanResult`
  never claims predicates were evaluated.
- The blocking Vortex pull runs in the context's `StartIO` body, handing decoded
  output to the context's CPU invocation. Decoding therefore runs on an I/O
  worker, and the development status records the measured cost of this choice.
- Cancellation stops claiming granules and starting pulls. An accepted pull runs
  to completion, and drain waits for it like any external callback.
- Empty selections (`columns=[]`) count rows from metadata without reading data.

### Writer

`WriteVortex(query, path, options)` and `sink_vortex` use Quixote's private sink
path, like the Parquet writer, rather than the public result stream. Batches
handed to Vortex stay charged to the writing query's working budget until Vortex
releases them. Because the Vortex sink can queue up to 32 arrays, the writer
bounds in-flight batches and applies backpressure. *(Builder-check call: the
public stream would move those bytes to held-result accounting.)*

Each batch becomes a `vx_array` through `vx_array_from_arrow` and goes to a file
sink. On success the sink closes. On any error, including cancellation, the sink
aborts and removes the partial file. `overwrite` follows Parquet's rule. The
writer lets tests and experiments produce Vortex data, including TPC-H at
benchmark scales, from the same logical data as Parquet controls.

### Verification

- Round-trip tests for every supported type, with nulls, empty files, multiple
  files, column subsets, and zero-column scans.
- Granule boundary tests, including ranges ending mid-batch and files smaller
  than one granule. Ordered output must match the Parquet scan row for row.
- At least one test fixture written by upstream Vortex code rather than
  Quixote's writer, so a shared mistake cannot validate itself.
- A write with `overwrite=True` followed by a scan of the same path in the same
  Quixote session reads the new file's schema and rows.
- Failure paths (corrupt files, unsupported dtypes, missing columns, a missing
  file at planning, write abort) surface Quixote errors through C++, Python, and
  SQL, with first-error retention and complete drain.
- Cancellation during a scan and a write, under a small memory budget, with a
  retained earlier batch showing that the next pull and EOF still occur.
- TPC-H at SF1 from Vortex files written by Quixote: every query the engine
  supports returns the same result digest as the Parquet scan.
- Sanitizers: the GCC-ASan sidecar covers the C++ side. Rust code under it is
  not sanitizer-qualified, and that limitation is stated. Rust ASan requires
  upstream LLVM Clang and nightly Rust and is out of scope.

## Research program

Each experiment uses identical logical data written by Quixote, records actual
on-disk Vortex encodings and Parquet page encodings, and includes Quixote's
strongest applicable Parquet path as the control. All experiments follow the
measurement rules in `AGENTS.md`: two independent seven-block series on Linux
x86-64 and Apple Silicon, recipes under `scripts/experiment.py`, frozen
evidence, and adverse results kept. Each result goes into the text of its pull
request.

### E1: sparse row fetch

Fetch 1, 32, and 1,024 rows by position from a wide table, clustered and
scattered, with a reused handle and a fresh open. The Parquet control stores a
sorted `row_id` column and fetches rows with a predicate through Quixote's
shipping page-index pruning. That is what a Parquet user can do today, since
Parquet has no positional fetch, and adding a positional read path to Parquet is
out of scope. *(Builder-check call.)*

Vortex's native Rust scan serves as a second reference, setting an upper bound
on what the C path loses. Every fetched value must be consumed. Metrics are
median and p95 latency, bytes read, and read requests. *Falsified if* the gain
over indexed Parquet disappears once output is consumed. A positive result opens
late-materialization work: Top-K by narrow keys, then fetching the wide payload
by row ID.

### E2: string predicates on compressed data

Run ClickBench Q20 (`URL LIKE '%google%'`) and URL equality, varying
cardinality, null rate, and whether the URL itself is projected. Compare Vortex
filter pushdown on and off against Quixote's Parquet dictionary and plain paths,
plus DuckDB+Vortex as an external reference. Metrics are query CPU, elapsed
time, and materialized string bytes. *Falsified if* the compressed-data kernel
runs without improving whole-query CPU or latency on high-cardinality data.

Equality pushdown works through today's FFI, while `LIKE` has no FFI
constructor. The user chose to measure `LIKE` with a small local patch adding a
constructor to the research checkout of Vortex. That patch stays a reviewed diff
with the experiment's evidence and applies only in research builds. The shipped
`Quixote::vortex` component builds against the unmodified pinned release and
pushes down equality only. If Q20 shows a whole-query gain, the patch becomes a
proposed upstream pull request opened only with the user's approval, and `LIKE`
pushdown reaches the shipped component after a Vortex release includes it.

Because E2 is the first pushdown, it needs a scan-seam decision. A filtered
Vortex batch does not say how many source rows it consumed, while `ScanResult`
must report source ordinals and row counts. The preferred fix delivers a
pushed-down granule's survivors only after the granule completes, as compacted
output accounting for the whole granule's row count. The alternative is an
upstream FFI addition projecting Vortex's row index next to the data.

*Decided (2026-12-09):* no `src/scan.h` change. A pushed granule delivers its
survivors as they arrive, as slices whose `ScanResult::selection` covers every
row, each survivor counting as one source row. When Vortex finishes the granule,
a `Skipped` result advances source order by the rows it removed. Source order
and row counts stay exact, while positions inside the granule do not, so a scan
that requires positions does not push. Pushdown shipped before E2's
measurements, for comparisons, string equality, and `IN`, not `LIKE`. See
[the reference](../vortex.md#how-the-scan-runs).

### After E1 and E2

Decide from the measurements which tracks to pursue next:

- E3: Top-K late materialization.
- E4: join-survivor payload fetch driven by runtime filters.
- E5: metadata and narrow-read cost on very wide tables.
- Production FFI work: a pollable scan, Quixote-owned range reads, cancellation,
  and allocator hooks.

Opening issues or pull requests on the upstream Vortex repository requires the
user's authorization first.

## Left to the builder

- The pinned Vortex release: the newest release at least two weeks old when work
  starts. The research survey read `develop` at `f5f3175`.
- Granule size: start from multiples of the 8,192-row zone default, then
  measure.
- Whether `read_vortex` mirrors `ParquetSqlHooks` with a separate struct or
  generalizes the hook into per-format table functions. Pick the smaller diff
  that keeps core free of the Vortex component.
- Arrow C Stream import versus direct `vx_array` access for primitive columns in
  the baseline. Arrow import is the default, and switching needs a measurement.
- How the upstream-written test fixture is produced (the FFI's `write_sample`
  example or Vortex's Python package in an isolated uv environment), and whether
  it is committed or generated during the test run.
- Benchmark harness layout under `benchmarks/` and the experiment recipes.
