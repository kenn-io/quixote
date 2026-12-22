---
type: Explanation
title: "Vortex file support"
description: "Propose Vortex file support for the query engine."
generated: { by: claude-code/claude-opus-5-5, at: "2026-12-09T23:24:00Z" }
---

# Vortex file support

Status: proposed 2026-12-05. Implementation and research project.

## Why

Parquet works well for full columnar scans. [Vortex](https://github.com/vortex-data/vortex)
is designed for workloads Parquet handles poorly. It can fetch individual rows
by position cheaply and evaluate predicates on compressed data, including FSST
strings. Its column layouts and zone statistics are finer-grained and independent
per column. Quixote should be able to use those capabilities, not just read
Vortex files as a slower Parquet. This is both an implementation project and a
research program. The implementation delivers a correct, usable Vortex scan and
writer. The research measures which Vortex capabilities produce whole-query gains
in Quixote that its Parquet path cannot match.

## Goals

- A correct Vortex scan and writer, reachable from C++, Python and SQL, with
  the same query semantics as Parquet scans.
- A Quixote-owned C++20 wrapper over Vortex's C FFI. All Vortex use in Quixote
  goes through this layer, and every experiment runs through it.
- Measured answers, on Linux x86-64 and Apple Silicon, to whether two Vortex
  capabilities deliver through the C path: sparse row fetch (E1) and string
  predicates on FSST-compressed data (E2).
- A recorded decision, driven by those measurements, about which engine-seam
  changes and upstream FFI additions to pursue next.

## Non-goals

- Vortex through the ADBC driver. ADBC sessions stay Parquet-only; `read_vortex`
  is available through C++ and Python sessions. *(Builder-check call.)*

- Reimplementing any part of the Vortex format, encodings or layouts in C++.
- Object storage, remote files or Vortex's own table/catalog formats.
- Shipping Vortex in the default wheel during this project. Wheel inclusion is
  decided after the wheel-size and loaded-library checks below.
- Windows. The optional component targets Linux x86-64 and macOS arm64 only.
- Nested types beyond what the Parquet scan supports at the time of work.
- Custom write layouts or compression strategies. The writer uses Vortex's
  default strategy.

## Anti-goals

The work fails, even if queries return correct results, if any of these happen:

- Vortex, Rust or Arrow-Rust becomes a dependency of `Quixote::core`,
  `Quixote::parquet`, the interchange component or the default wheel.
- Vortex starts its own worker pool. `vx_runtime_set_worker_threads` changes a
  process-wide setting and must never be called. Vortex work runs on threads
  Quixote schedules.
- The Vortex scan weakens the scan contract. Results must keep source order,
  correct row ordinals, EOF signaling, first-error retention, cancellation and
  drain behavior.
- A performance claim rests on Vortex's published benchmarks or on research
  builds, rather than on Quixote's own measured source and binaries.
- The Rust source tree is vendored into this repository, or Vortex is forked.
  Improvements go upstream.

## Constraints

- The Vortex C FFI changes between releases. For example, `vx_array_invalid_count`
  gained a session argument after 0.85.0. Quixote pins one exact Vortex release.
  It records the commit, the `vortex.h` hash and the `Cargo.lock` hash together.
  Upgrading is an explicit change that reruns the full Vortex test set.
- Vortex reads files written by releases since 0.36.0. Quixote's writer
  produces files at the pinned release's default edition.
- Building requires a Rust toolchain (`cargo`, `rustc`). Rust build output
  counts against the workspace storage budget in `AGENTS.md`. Run the
  `scripts/workspace.py check` before configuring.
- Vortex does file I/O inside its own calls. Local range reads can run on
  Vortex's internal I/O executor even with zero runtime workers. Quixote does
  not control that I/O in this project. The limitation is recorded, not hidden.
- Allocations on the Rust side are invisible to Quixote's memory ledger.
  Imported Arrow buffers are charged at their logical sizes, as for any foreign
  Arrow input. Vortex scratch, read-ahead and retained backing capacity are not
  charged. This is a known gap until Vortex exposes allocator ownership.
- All repository rules apply: C++20, CMake/Ninja, uv, ccache, PIC static
  archives, behavioral tests first, measurement methodology from `AGENTS.md`.

## Approaches considered

1. **Baseline first, then capabilities (chosen).** Build the wrapper, then a
   correct `ScanVortex` that pushes column projection into Vortex, keeps file
   order, and applies filters in Quixote. Rows cross into the engine through
   Arrow C Stream import. Add a writer so test and benchmark data come from
   Quixote. Then run E1 and E2 through the same wrapper. Change the engine seam
   or the FFI only where those measurements justify it.
   It gives early real data, a correctness reference to compare against, and
   experiments that exercise shipping code. The first scan has no advantage
   over Parquet.
2. **Experiments first.** Build a standalone C++ harness against the FFI and
   measure E1/E2 before any engine integration. It answers fastest whether the
   claimed gains survive the C path. If the results are positive, the work is
   redone in the engine. Join-driven experiments cannot run outside the engine.
3. **Full integration first.** Design a pollable scan, Quixote-owned I/O and
   row identity, then propose the FFI additions upstream before building.
   It matches the eventual production design, but depends on upstream timing.
   It also commits to seam changes before any measurement supports them.

The user chose approach 1.

## Design

### Components

| Component | Target | Depends on | Responsibility |
| --- | --- | --- | --- |
| Vortex scan/writer | `Quixote::vortex` (PIC static) | `Quixote::core`, `Quixote::interchange`, `Vortex::ffi_static` | Wrapper layer, `ScanVortex`, `WriteVortex`, `RegisterVortex`, `EnableVortexSql` |
| Python | `quixote._native` | `Quixote::vortex` when built with it | `Session.scan_vortex`, `Query.sink_vortex` |

- CMake option `QUIXOTE_BUILD_VORTEX`, off by default. Developers turn it on
  once in the cached `build/dev` configuration. `QUIXOTE_VORTEX_SOURCE` names a local
  checkout of the pinned Vortex release. CMake adds its `vortex-ffi` directory
  and links `Vortex::ffi_static`. Configuration fails with a clear message when
  the source is missing or not at the pinned commit. `docs/development.md`
  documents the checkout, and it lives under an ignored local path.
- Without the option, nothing about the build, the tests or the wheel changes.
- The installed SDK exports `Quixote::vortex` when built with it. An installed
  C++ consumer links and runs a scan on both hosts.

### Wrapper layer (`src/vortex/`, private)

The wrapper turns the C FFI into a small C++20 interface. Quixote code above it
never sees `vx_*` types.

- One RAII owner per handle type: session, data source, scan, partition, array,
  dtype, expression and array sink, using `std::unique_ptr` with the matching
  `vx_*_free`. Clone operations are explicit.
- Every FFI call that reports `vx_error` converts it to Quixote's exported
  exception type, with the Vortex message and code. No error is dropped.
- `std::string_view` and `std::span` replace `vx_view` and pointer/length pairs.
- Schema mapping converts a Vortex dtype to a Quixote `Schema`. Unsupported
  dtypes fail at planning, naming the column, as Parquet does.
- An expression builder converts the subset of Quixote predicates with
  proven-equivalent Vortex semantics into Vortex expressions. The baseline scan
  does not push filters, so the builder and its tests arrive with E2.
  *(Implementation ruling: the baseline milestone did not build it.)*
- Row-range and row-index scans: open a scan over `[begin, end)` with a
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
  the same contract as Parquet. Behavior after deletion or replacement under a
  live plan is undefined but must not crash. Plans and writers share one
  `vx_session`. Vortex caches footers by path within a session, so the shared
  session records each scanned file's identity (device, inode, size and
  modification time). When a path names a different file than before, for
  example after `sink_vortex(..., overwrite=True)`, later plans get a fresh
  session. *(Implementation ruling: per-plan sessions leaked about 90 KB per
  query, because Vortex 0.93 never fully frees a session that has scanned.)*
- Vortex reads paths as glob patterns. Paths are made absolute and normalized,
  and paths containing glob characters are rejected.
- Vortex does not distinguish `LargeUtf8`, `LargeBinary` or `LargeList` from
  their ordinary forms. The writer accepts the large types, and scans report
  the ordinary ones. Unlike Parquet, a Vortex round trip does not preserve that
  distinction. The user guide and the type tests state this.
  *(Builder-check call.)*
- Planning opens each file's data source, reads its dtype and row count, and
  checks the selected columns by name and type across files. Planning fails if
  a file reports only an estimated row count, because exact granule boundaries
  require exact counts.
- Each file is split into row-range *granules*. A scan context claims one
  granule at a time, in file and range order. Each granule is its own Vortex scan
  with `row_range`, the projection and `ordered = true`.
- A granule's batches arrive through `vx_partition_scan_arrow` and pass through
  Quixote's Arrow C Stream import into `Column`s. Ordinals are the file's base
  offset plus the granule start plus rows already delivered in that granule.
- Filters run in Quixote, exactly as for a source without pushdown. `ScanResult`
  never claims predicates were evaluated.
- The blocking Vortex pull runs in the context's `StartIO` body. Decoded output
  is handed to the context's CPU invocation. Decoding therefore runs on an I/O
  worker. The measured cost of this choice is recorded in the development status.
- Cancellation stops claiming granules and starting pulls. An accepted pull runs
  to completion, and drain waits for it, as for any external callback.
- Empty selections (`columns=[]`) count rows from metadata without reading data.

### Writer

`WriteVortex(query, path, options)` and `sink_vortex` use Quixote's private sink
path, like the Parquet writer, not the public result stream. Batches handed to
Vortex stay charged to the writing query's working budget until Vortex releases
them. The Vortex sink can queue up to 32 arrays, so the writer bounds the
batches it has in flight and applies backpressure. *(Builder-check call: the
public stream would move those bytes to held-result accounting.)* Each batch
becomes a `vx_array` through `vx_array_from_arrow` and goes to a file sink. On success the sink is closed.
On any error, including cancellation, it is aborted and the partial file is
removed. `overwrite` follows Parquet's rule. The writer exists so tests and
experiments can produce Vortex data, including TPC-H at the benchmark scales,
from the same logical data as the Parquet controls.

### Verification

- Round-trip tests for every supported type, with nulls, empty files, multiple
  files, column subsets and zero-column scans.
- Granule boundary tests, including ranges that end mid-batch and files smaller
  than one granule. Ordered output must match the Parquet scan row for row.
- At least one test fixture written by upstream Vortex code rather than by
  Quixote's writer, so a writer and reader that share a mistake can't
  validate each other.
- A write with `overwrite=True` followed by a scan of the same path in the same
  Quixote session reads the new file's schema and rows.
- Failure paths: corrupt files, unsupported dtypes, missing columns, a missing
  file at planning, write abort. All surface Quixote errors through C++,
  Python and SQL, with first-error retention and complete drain.
- Cancellation during a scan and during a write, under a small memory budget,
  with a retained earlier batch to show the next pull and EOF still occur.
- TPC-H at SF1 from Vortex files written by Quixote: every query the engine
  supports returns the same result digest as the Parquet scan.
- Sanitizers: the GCC-ASan sidecar covers the C++ side. Rust code under it is
  not sanitizer-qualified, and that limitation is stated. Rust ASan needs
  upstream LLVM Clang and nightly Rust; it is out of scope.

## Research program

Each experiment uses identical logical data written by Quixote. It records the
actual on-disk Vortex encodings and Parquet page encodings, and includes
Quixote's strongest applicable Parquet path as the control. It follows the
measurement rules in `AGENTS.md`: two independent seven-block series on Linux
x86-64 and Apple Silicon, recipes under `scripts/experiment.py`, frozen evidence
and adverse results kept. Each result goes into `docs/development-progress.md`.

**E1: sparse row fetch.** Fetch 1, 32 and 1,024 rows by position from a wide
table, clustered and scattered, with a reused handle and a fresh open. The
Parquet control stores a sorted `row_id` column and fetches rows with a
predicate on it through Quixote's shipping page-index pruning. That is what a
Parquet user can do today, since Parquet has no positional fetch. Adding a
positional read path to Parquet is out of scope. *(Builder-check call.)* Vortex's
native Rust scan is a second reference, an upper bound on what the C path loses. Every fetched value must be
consumed. The metrics are median and p95 latency, bytes read and read requests.
*Falsified if* the gain over indexed Parquet disappears once output is consumed.
A positive result opens the late-materialization work: Top-K by narrow keys,
then fetch the wide payload by row ID.

**E2: string predicates on compressed data.** ClickBench Q20
(`URL LIKE '%google%'`) and URL equality, varying cardinality, null rate, and
whether the URL itself is projected. Vortex filter pushdown on and off is
compared with Quixote's Parquet dictionary and plain paths, and with DuckDB+Vortex
as an external reference. The metrics are query CPU, elapsed time and
materialized string bytes. *Falsified if* the compressed-data kernel runs but
whole-query CPU or latency does not improve on high-cardinality data. Equality
pushdown works through today's FFI. `LIKE` has no FFI constructor. The user
chose to measure it with a small local patch that adds one to the research
checkout of Vortex. The patch is kept as a reviewed diff with the experiment's
evidence and is applied only in research builds. The shipped `Quixote::vortex`
component builds against the unmodified pinned release and pushes down
equality only. If Q20 shows a whole-query gain, the patch becomes a proposed
upstream pull request, opened only with the user's approval. Pushdown of `LIKE`
reaches the shipped component after a Vortex release includes it.

E2 is the first pushdown, so it needs a scan-seam decision. A filtered Vortex
batch does not say how many source rows it consumed, and `ScanResult` must report
source ordinals and row counts. The preferred fix is to deliver a pushed-down
granule's survivors only after the granule completes, as compacted output that
accounts for the whole granule's row count. The alternative is an upstream FFI
addition that projects Vortex's row index next to the data.

*Decided (2026-12-09):* no `src/scan.h` change. A pushed granule delivers its
survivors as they arrive, as slices whose `ScanResult::selection` covers every
row, each survivor counting as one source row. When Vortex finishes the granule,
a `Skipped` result advances source order by the rows it removed. Source order
and row counts stay exact; positions inside the granule do not, so a scan that
requires positions does not push. Pushdown shipped before E2's measurements, for
comparisons, string equality and `IN`, not `LIKE`; see
[the reference](../vortex.md#how-the-scan-runs).

**After E1/E2.** Decide from the measurements which to pursue:

- E3: Top-K late materialization.
- E4: join-survivor payload fetch driven by runtime filters.
- E5: metadata and narrow-read cost on very wide tables.
- Production FFI work: a pollable scan, Quixote-owned range reads, cancellation
  and allocator hooks.

Opening issues or pull requests on the upstream Vortex repository needs the
user's authorization first.

## Left to the builder

- The pinned Vortex release: the newest release at least two weeks old when work
  starts. The research survey read `develop` at `f5f3175`.
- Granule size. Start from multiples of the 8,192-row zone default, then measure.
- Whether `read_vortex` mirrors `ParquetSqlHooks` with a separate struct or
  generalizes the hook into per-format table functions. Pick the smaller diff
  that keeps core free of the Vortex component.
- Arrow C Stream import versus direct `vx_array` access for primitive columns
  in the baseline. Arrow import is the default. Switching needs a measurement.
- How the upstream-written test fixture is produced (the FFI's `write_sample`
  example or Vortex's Python package in an isolated uv environment), and
  whether it is committed or generated during the test run.
- Benchmark harness layout under `benchmarks/` and the experiment recipes.
