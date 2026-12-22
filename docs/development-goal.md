---
type: Reference
title: "Quixote development goal"
description: "Development goal, alpha delivery milestones, performance acceptance rules, and execution boundaries."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-22T09:46:10Z" }
---

# Quixote development goal

Established 2026-10-22. Reoriented 2026-11-10. Delivery queue refreshed
2026-11-13. Status: active.

Deliver Quixote as a usable, documented Python package and embeddable C++20
query engine. Complete the supported query workflows, produce portable wheel
candidates suitable for eventual PyPI publication, and provide minimal Zensical
user docs while continuing to improve resource efficiency and throughput on
Linux and Apple Silicon.

The user's November 10 direction makes product delivery the next priority. The
[work plan](roadmap.md) defines the implementation sequence. The approved
[engine design](design/engine.md) still owns existing semantics, lifetime, and
resource contracts, and extensions require explicit contract updates. The
[development ledger](development-progress.md) identifies qualified revisions.

## Starting point and next action

Supported numeric workflows include typed Python bindings, schema inspection,
nullable expressions, scalar and grouped aggregation, downstream filter,
project, and limit, Arrow interchange, and standalone Parquet read and write.
The [ledger](development-progress.md) owns qualification details and source
scopes.

Recent qualification and release-candidate checkpoints:

- **Local candidate.** C72 freezes eight corrected local 0.1.0a1
  wheels from source faaa8d72…bcc960cc, with per-cell JUnit, actual build flags,
  and verified failure-image recovery. It resolves the Linux artifact-retention
  gap, including real runtime and repair failures and container-owned metadata
  cleanup, without retroactively supplying C71's missing files. C71's relocated
  C++ SDKs and six-page Zensical guide remain qualified in their recorded source
  scope, with all 236 native and SDK inputs and all eight wheel module payloads
  unchanged, and both installed quickstarts and exact Q6 passing. C65 remains
  immutable historical evidence whose wheels retain the integer-coercion issue
  fixed in C70.
- **Local handoff and review.** C73 assembles the self-contained
  local handoff at `build/release/alpha` containing source, eight wheels, both
  SDKs, guide, notices, release notes, and checksums. Its Linux rehearsal
  installs from that directory and runs both quickstarts and exact Q6 without
  research paths. Artifact bytes retain their C71/C72 qualification identities
  and do not establish a new engine or platform matrix. C74 records the inline
  source and release review: no new blocking correctness issue appeared in the
  reviewed paths, all 343 packaged source members match C72, and the unresolved
  C69 Apple p99 finding is added to the release notes. This is not independent
  maintainer approval.
- **Hosted CI.** PR #1's `5dfa8ec` cohort passed hosted Linux
  and Apple SDK, eight-wheel, and source-bound guide qualification in run
  43081524918. PR #2 merged as `d971117`, and its reviewed `07c1e81` head passed
  hosted Linux and Apple SDK, eight-wheel, source-bound guide, and
  `scripts/release_bundle.py` `quixote-alpha-candidate` assembly checks in
  [run 43276561396](https://github.com/kenn-io/quixote/actions/runs/43276561396).
  All 252 candidate files verify, including both 31-file SDK inventories, with
  source archive SHA256
  `b0be74fad6a5228e1d49545e7cd1161cd77bc2c2017884fcc7ea478adf2598ef`. C68 adds
  native SDK and relocated-consumer gates to that workflow. C66's optional
  Arrow/TBB receipts and C64's sanitizer receipts keep their separate source
  scopes and remain local qualification, not hosted execution, publication, or
  new performance evidence.
- **Open Apple p99 finding.** C69 compares the current SDK
  against the preserved C39 parent with the unchanged query frontend. Apple
  throughput and CPU stay near parity, but saturated-memory actual short-query
  p99 loses 8.3%/5.9% in the two main series, and follow-up controls neither
  establish a cause nor clear the finding. Linux runs are shared-host
  diagnostics, not clean performance qualification. C75 replays C69 offline and
  adds joint launch and call-latency diagnostics to the shared report tool,
  showing large submission lag in idle controls as well. C76's native clock-only
  control reproduces large pre-entry lag without linking Quixote, and direct
  `mach_wait_until` does not remove it in either ordered series. Neither C75 nor
  C76 explains or clears the C69 loss, so any later latency study must check
  actual arrivals before attributing a tail to admission or dispatch. Keep C69
  visible in final review without starting an unbounded optimization campaign.

Publication and release approval remain separate. Continue with Q1's functional
increments while preserving this numeric baseline. The next deliverable is an
alpha a user can install, understand, and embed without a research workspace. Do
not make another scheduler or codec experiment the default next action. C39 and
the original Acero, page, and writer performance gates remain separate, open
commitments.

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
remain open. This table is not a claim of hosted execution or publication.
Platform floors, package naming, and exact API scope live in the work plan.

With the hosted numeric candidate retained, the next functional increment adds
ordered results toward Q1, followed by UTF-8 grouping and required arithmetic
and averages. Remote changes remain subject to the existing authorization
boundary. Reuse passing local evidence unless source changes or an unresolved
concern require new qualification.

The initial alpha covers int64, boolean, Date32, and decimal128. It does not
claim full Polars semantics, arbitrary Parquet schemas, or all TPC-H plans.
Follow the alpha with Q1, then Q3, and then workload-driven TPC-H physical-plan
support. UTF-8, float64, averages, sorting, and joins enter with those explicit
subsequent slices.

## Alpha acceptance

- A new user installs a wheel in a clean uv environment outside the checkout,
  constructs and inspects a query, runs filter, project, and scalar or grouped
  sum and count, composes downstream operations, consumes Arrow results,
  streams, and reads and writes supported Parquet. Python execution requires no
  compiler, manual library prefix, research binary, or mandatory PyArrow or
  Polars install.
- A downstream C++ application uses installed CMake targets and PIC static
  archives for the same workflows and Arrow C interoperability. The standalone
  path needs no Arrow SDK or external Thrift or Zstd installation. Official
  Arrow adaptation and shared TBB remain optional, separately qualified
  components.
- Each declared wheel cell passes installed-artifact checks. Rebuild from one
  source distribution with complete source and license closure, and audit actual
  binary dependencies, baseline instructions, and OS symbol floors. Native Apple
  tests qualify Apple behavior; cross-compilation alone does not.
- Public methods have useful signatures, documentation, and Python typing. A
  small Zensical site explains installation, Python, C++, Parquet, and supported
  semantics and limits. Its examples run from the final artifacts, including
  Q6's exact 19.0000 hand-fixture result. Research history is not user
  documentation.
- Preserve nullable, empty, and overflow semantics, ordered paths, independent
  result owners, single-worker progress, real budget failures, interruptible
  Python waits, first-error drain, C callback exception boundaries, and write
  cleanup. Retaining streamed results beyond Q/R must not stall the next pull.

An alpha milestone is complete when these usability and distribution gates pass.
It does not close the overall development goal or existing performance gates.
Actual publication, hosting, and repository visibility changes need separate
explicit authorization. Preparing wheels and documentation grants none of them.

## Existing research commitments

Keep the original controls, adverse results, and open issues. Slice 3's
standalone numeric reader and slice 4's numeric grouping and writer are
delivered in their recorded qualification scope. Slice 2 performance and broader
slice 5 portability do not finish merely because the alpha becomes usable.

| Scope |
| --- |
| Overall goal |
| This planning revision |
| Scheduling and original Acero/page performance gates |
| Standalone numeric reader (delivered Linux scope) |
| Grouping/writer (delivered Linux scope) |
| Compressed writer and mixed-query latency |
| Apple and embedding qualification |

Restricted reader results meet the C42 targets in their recorded scope. Wider
coverage, writer short-query tails, and TBB excess CPU remain open. Two ordered
seven-block required and nullable Zstd writer ramp series confirm throughput
gains over the Arrow parallel PLAIN and delta controls on Linux and Apple, while
Apple actual short-query latency and Linux nullable scheduled latency still need
work. Do not extrapolate either result to general workloads.

Keep performance work tied to an installed user workload or a discriminating
measurement. Correctness and repeatable regressions from delivery changes take
priority. Do not require every historical control gap to close before improving
the APIs, and do not accept a new regression by declaring this a packaging
phase.

## Performance acceptance

Follow the existing benchmark protocol:

- Demonstrate **at least 20% higher throughput**, or **at least 2x lower peak
  retained bytes with throughput within 5%**, on both agreed workload shapes:
  Parquet filter/project/sum and in-memory filter/project with materialized
  output.
- Compare Parquet against both tuned stock Acero and checkpoint20's page source
  inside Acero, and compare memory against ordinary Acero
  source/filter/project/table. Preserve tuned and same-split worker comparisons.
  Match affinity, semantics, allocator, ownership, work, and declared resources,
  and report any unavoidable differences. Never use an unmatched placement or a
  slower staged baseline to manufacture a win.
- Use two independently ordered seven-block series. The chosen metric must favor
  the candidate in at least six pairs in each series and meet the median target
  against each applicable control. Keep adverse results and ranges.
- Include isolated and concurrent mixed work, scheduled and actual-submission
  short-query p99, saturated admission, ready-task delay, and cancellation and
  drain latency. Match the completion boundary across engines. Resolve
  repeatable regressions above 5% in CPU per query or either short-query p99
  before accepting a claimed improvement or changing the default executor.
- Compare real working allocations, held results, and metadata consistently, and
  separate allocator or RSS observations from engine accounting. Moving bytes to
  held results is not a memory saving. Extend nullable, compressed, sparse and
  dense, and skewed workloads without extrapolating the restricted baseline to
  all data.

## Correctness and overall completion

The overall goal stays open until its delivery milestones and retained
performance commitments are met with evidence. A successful alpha or a report of
missed targets is not overall completion. Do not relabel a required performance
gate as deferred or claim success from a restricted subset.

Run focused real C++, C Data/C Stream, and Python checks for changed behavior,
plus relevant native, sanitizer, relocated-consumer, and installed-package
gates. Preserve exact sources, artifacts, dependency identities, raw
measurements, failures, and manifests, and distinguish current qualification
from historical research. Keep the development status current. Do not build,
profile, or transfer during unprofiled timings. Retire ordinary passing-test
executables under the approved storage exception while preserving source, flags,
results, hashes, and manifests. Retain measured and control images, failures,
SDKs, and wheels; see [workspace upkeep](development.md#workspace-upkeep).

## Execution boundaries

Work inline under the repository instructions. Query and interchange APIs are
public, while private scheduling, Parquet, and data structures may change freely
if they preserve contracts. Core remains independent of Arrow, Python, and TBB,
and the plain pool stays default. Reuse uv, CMake and Ninja, bounded shared
ccache, Linux mold, and native Apple linking. Keep build and headroom budgets
and original Arrow and frozen controls.

Follow [AGENTS.md](../AGENTS.md) for Git and review. Authorized implementation
includes feature-branch commits, pushes, and draft PRs against `main`. Do not
push directly to `main`, merge, publish, install global tools, or start manual
reviews or delegation without an explicit request. The work plan prepares
reviewable artifacts and does not authorize account changes or deployment. SQL,
catalogs, distributed execution, broad nested types, spilling, Vortex, and
LLVM/MLIR/AOT are outside this alpha. Joins remain a subsequent workload-driven
design decision, not an alpha prerequisite.
