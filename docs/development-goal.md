---
type: Reference
title: "Quixote development goal"
description: "Describe the active development goal and delivery priorities for Quixote."
generated: { by: codex/gpt-6.1-terra, at: "2026-12-19T08:30:48Z" }
---

# Quixote development goal

Established 2026-10-22. Reoriented 2026-11-10; delivery queue refreshed
2026-11-13. Status: active.

Deliver Quixote as a usable, documented Python package and embeddable C++20 query
engine: complete the supported query workflows, produce portable wheel candidates
suitable for eventual PyPI publication, and provide minimal Zensical user docs.
Continue improving resource efficiency and throughput on Linux and Apple Silicon.

The user's November 10 direction makes product delivery the next priority.
The [work plan](roadmap.md) defines the implementation sequence. The approved
[engine design](design/engine.md) still owns existing semantics, lifetime and
resource contracts; extensions require explicit contract updates. The
[development ledger](development-progress.md) identifies qualified revisions.

## Starting point and next action

The supported numeric workflows have typed Python bindings, schema inspection,
nullable expressions, scalar/grouped aggregation, downstream filter/project/limit,
Arrow interchange and standalone Parquet read/write. C72 freezes eight corrected
local 0.1.0a1 wheels from source faaa8d72…bcc960cc, with per-cell JUnit, actual
build flags and verified failure-image recovery. C71's relocated C++ SDKs and
six-page Zensical guide remain qualified in their recorded source scope; all 236
native/SDK inputs and all eight wheel module payloads are unchanged. Both
installed quickstarts and the exact Q6 CLI pass in C71. C65 remains immutable
historical evidence; its wheels
retain the integer-coercion issue fixed in C70. The
[ledger](development-progress.md) owns qualification details and source scopes.

C73 assembles the self-contained local handoff at `build/release/alpha`: source,
eight wheels, both SDKs, guide, notices, release notes and checksums. Its Linux
rehearsal installs from that directory and executes both quickstarts and exact
Q6 without research paths in the entry commands. Artifact bytes retain their
C71/C72 qualification identities; this is no new engine or platform matrix.

The inline source/release review is recorded in C74. It found no new blocking
correctness issue in the reviewed paths and adds the unresolved C69 Apple p99
finding to the supplied release notes. It is not independent maintainer approval.
All 343 packaged source members remain unchanged from C72.

PR #2 is merged as `d971117`. Its reviewed `07c1e81` head passed hosted
Linux/Apple SDK, eight-wheel, source-bound guide and candidate assembly checks
in [run 43276561396](https://github.com/kenn-io/quixote/actions/runs/43276561396).
The retained candidate's 252 files verify, including both 31-file SDK inventories.
Its source archive SHA256 is
`b0be74fad6a5228e1d49545e7cd1161cd77bc2c2017884fcc7ea478adf2598ef`.
Publication and release approval remain separate. Continue with Q1's functional
increments while preserving this numeric baseline.

PR #1's `5dfa8ec` cohort passed hosted Linux/Apple SDK, eight-wheel
and source-bound guide qualification in run 43081524918. The next delivery step
was a single verified `quixote-alpha-candidate` artifact. The later PR #2 run
supplies it through `scripts/release_bundle.py`; the ledger records the cohort.
C72 resolves the Linux artifact-retention gap, including real runtime/repair
failures and container-owned
metadata cleanup; it does not retroactively supply C71's missing files. C68 already
adds native SDK/relocated-consumer gates to that workflow. C66's optional Arrow/TBB
and C64's sanitizer receipts keep their separate source scopes. This is local
qualification, not hosted execution, publication or new performance evidence.

C69 checks the current SDK against the preserved C39 parent with the unchanged
query frontend. Apple throughput/CPU remain near parity, but saturated-memory
actual short-query p99 loses 8.3%/5.9% in the two main series. Follow-up controls
do not establish a cause or clear that finding. Linux runs are shared-host
diagnostics, not clean performance qualification. Keep this regression visible
in final review without starting an unbounded optimization campaign; the
C69 record
owns the measurements and limits.

C75's bounded offline replay preserves every C69 comparison and adds joint
launch/call-latency diagnostics to the shared report tool. Large submission lag
also occurs in idle controls; it neither explains nor clears the engine finding.
Any later latency investigation must check actual arrivals before attributing a
tail to admission or dispatch. No new benchmark or engine variant was run.

C76's native clock-only control reproduces large pre-entry lag without linking
Quixote. Direct `mach_wait_until` does not remove it in either ordered series;
replacing the benchmark's wait primitive alone is not a remedy. No production
wait policy or original performance control changes, and the C69 loss stays open.

The next deliverable is an alpha a user can install, understand and embed without
a research workspace. Do not make another scheduler/codec experiment the default
next action. C39 and the original Acero/page/writer performance gates remain
separate, open commitments.

## Delivery milestones

| Order | Observable result | Current position |
| --- | --- | --- |
| 1 | Self-contained sdist, wheel and relocated C++ SDK execute a Parquet read/query/write round trip | Locally delivered |
| 2 | Inspectable schemas/types, typed Python bindings and ordinary nullable expressions through both APIs | Locally delivered |
| 3 | Filter/project/limit after aggregation within one bounded execution | Locally delivered |
| 4 | Qualified CPython 3.11–3.14 wheel candidates for Linux x86-64 and native Apple Silicon | Eight hosted cells pass; Linux/Apple SDKs pass |
| 5 | Minimal Zensical user site with executable Python and C++ quickstarts | Source-bound hosted guide passes |
| 6 | One immutable alpha candidate with artifact qualification and an explicit release checklist | Hosted automatic bundle retained and verified; release approval pending |

The work plan records which milestones are locally delivered and which checks
remain open; this table is not a claim of hosted execution or publication.
Platform floors, package naming and exact API scope are in the work plan.
The hosted numeric candidate is retained. The next functional increment adds
ordered results toward Q1, followed by UTF-8 grouping and required arithmetic/
averages. Remote changes remain subject to the existing authorization
boundary. Reuse the
passing local evidence unless source changes or a specific unresolved concern
requires new qualification.

The initial alpha covers int64, boolean, Date32 and decimal128; it does not claim
full Polars semantics, arbitrary Parquet schemas or all TPC-H plans. Follow the
alpha with Q1, then Q3 and workload-driven TPC-H physical-plan support. UTF-8,
float64, averages, sorting and joins enter with those explicit subsequent slices.

## Alpha acceptance

- A new user installs a wheel in a clean uv environment outside the checkout,
  constructs and inspects a query, executes filter/project and scalar/grouped
  sum/count, composes downstream operations, consumes Arrow results, streams and
  reads/writes supported Parquet. No compiler, manual library prefix, research
  binary or mandatory PyArrow/Polars install is needed for Python execution.
- A downstream C++ application uses installed CMake targets and PIC static
  archives for the same workflows and Arrow C interoperability. The standalone
  path needs no Arrow SDK or external Thrift/Zstd installation. Official Arrow
  adaptation and shared TBB remain optional, separately qualified components.
- Each declared wheel cell passes installed-artifact checks. Rebuild from one
  source distribution with complete source/license closure; audit actual binary
  dependencies, baseline instructions and OS symbol floors. Native Apple tests
  qualify Apple behavior; cross-compilation alone does not.
- Public methods have useful signatures, documentation and Python typing.
  A small Zensical site explains installation, Python, C++, Parquet and supported
  semantics/limits. Its examples execute from the final artifacts, including
  Q6's exact 19.0000 hand-fixture result. Research history is not user documentation.
- Preserve nullable/empty/overflow semantics, ordered paths, independent result
  owners, single-worker progress, real budget failures, interruptible Python
  waits, first-error drain, C callback exception boundaries and write cleanup.
  Retaining streamed results beyond Q/R must not stall the next pull.

An alpha milestone is complete when these usability/distribution gates pass;
it does not close the overall development goal or the existing performance gates.
Actual publication, hosting and repository visibility changes need separate
explicit authorization. Preparing wheels and documentation grants none of these.

## Existing research commitments

Keep the original controls, adverse results and open issues. Slice 3's standalone
numeric reader and slice 4's numeric grouping/writer are delivered in their
recorded qualification scope. Slice 2 performance and broader slice 5 portability
are not complete merely because the alpha becomes usable.

| Scope |
| --- |
| Overall goal |
| This planning revision |
| Scheduling and original Acero/page performance gates |
| Standalone numeric reader (delivered Linux scope) |
| Grouping/writer (delivered Linux scope) |
| Compressed writer and mixed-query latency |
| Apple and embedding qualification |

Restricted reader results meet the C42 targets in their recorded scope; wider
coverage, writer short-query tails and TBB excess CPU remain open. Two ordered
seven-block required/nullable Zstd writer ramp series confirm throughput gains
over the Arrow parallel PLAIN/delta controls on Linux and Apple, while Apple
actual short-query latency and Linux nullable scheduled latency still need work.
Do not extrapolate either result to general workloads.

Keep performance work tied to an installed user workload or a discriminating
measurement. Correctness and repeatable regressions from delivery changes take
priority. Do not require every historical control gap to close before improving
the APIs, and do not accept a new regression by declaring this a packaging phase.

## Performance acceptance

Follow the existing benchmark protocol.

- Demonstrate **at least 20% higher throughput**, or **at least 2x lower peak
  retained bytes with throughput within 5%**, on both agreed workload shapes:
  Parquet filter/project/sum and in-memory filter/project with materialized output.
- Compare Parquet against both tuned stock Acero and checkpoint20's page source
  inside Acero; compare memory against ordinary Acero source/filter/project/table.
  Preserve tuned and same-split worker comparisons. Match affinity, semantics,
  allocator, ownership, work and declared resources. Report any unavoidable
  differences. Never use an unmatched placement or a slower staged baseline
  to manufacture a win.
- Use two independently ordered seven-block series. The chosen metric must be
  favorable in at least six pairs in each series and meet the median target
  against each applicable control. Keep adverse results and ranges.
- Include isolated and concurrent/mixed work, scheduled and actual-submission
  short-query p99, saturated admission, ready-task delay and cancellation/drain
  latency. Match the completion boundary across engines. Resolve repeatable
  regressions above 5% in CPU/query or either short-query p99 before accepting
  a claimed improvement or changing the default executor.
- Compare real working allocations, held results and metadata consistently.
  Separate allocator/RSS observations from engine accounting. Moving bytes to
  held results is not a memory saving. Extend nullable, compressed, sparse/dense
  and skewed workloads without extrapolating the restricted baseline to all data.

## Correctness and overall completion

The overall goal remains open until its delivery milestones and retained
performance commitments are fulfilled with evidence. A successful alpha or a
report of missed targets is not overall completion. Do not relabel an existing
required performance gate as deferred or claim success from a restricted subset.

Run focused real C++, C Data/C Stream and Python checks for changed behavior,
plus relevant native/sanitizer, relocated-consumer and installed-package gates.
Preserve exact sources, artifacts, dependency identities, raw measurements,
failures and manifests; distinguish current qualification from historical
research. Keep the development status current. Do not build, profile or
transfer during unprofiled timings. Retire ordinary passing-test executables
under the approved storage exception, preserving their source, flags, results,
hashes and manifests. Retain measured/control images, failures, SDKs and wheels;
see [workspace upkeep](development.md#workspace-upkeep).

## Execution boundaries

Work inline under the repository instructions. Query/interchange APIs are public;
private scheduling, Parquet and data structures may change freely while preserving
the contracts. Core remains independent of Arrow, Python and TBB; the plain pool
stays default. Reuse uv, CMake/Ninja, bounded shared ccache, Linux mold and native
Apple linking. Keep the build/headroom budgets and original Arrow/frozen controls.

Follow [AGENTS.md](../AGENTS.md) for Git and review: authorized implementation
includes feature-branch commits, pushes and draft PRs against `main`. Do not
push directly to `main`, merge, publish, install global tools, start manual
manual reviews or delegation without an explicit request. The work plan prepares
reviewable artifacts; it does not authorize account changes or deployment.
SQL/catalogs, distributed execution, broad nested
types, spilling, Vortex and LLVM/MLIR/AOT are outside this alpha. Joins remain a
subsequent workload-driven design decision, not an alpha prerequisite.
