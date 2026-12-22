---
type: Reference
title: "Installable alpha implementation plan"
description: "Milestones, delivery contract, and qualification gates for the installable numeric alpha."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-22T09:46:10Z" }
---

# Installable alpha implementation plan

Updated 2026-11-13. Status: PR #2's reviewed 0.1.0a1 source passes hosted
eight-wheel, both SDK, source-bound guide, and automatic candidate assembly
checks. The candidate is retained and verified. Release approval remains open,
while functional work proceeds toward Q1. Implements the
[active goal](development-goal.md). Work inline, milestone by milestone, under
the repository's existing restrictions.

**Goal:** Deliver a usable, documented Python package and embeddable C++ SDK
from one reproducible source distribution, with portable alpha wheel candidates.

**Architecture:** Keep the vector engine, shared CPU and I/O runtime, and Arrow
C interchange. Preserve the typed query surface and explicit pipeline stages
that allow composition after aggregation. Reuse CMake, scikit-build-core, and
nanobind installation along with the existing qualification tools. Keep codecs
private and static.

## Delivery contract and current position

The next milestone is a reviewable numeric alpha, with these three entry points:

- **Python:** install a wheel with uv outside the checkout; inspect schemas,
  build lazy queries, filter/project/group/aggregate/limit, collect or stream
  Arrow results, and read/write supported Parquet. Ship signatures and typing;
  PyArrow/Polars remain optional interoperability consumers.
- **C++:** consume relocated PIC static archives through installed CMake targets,
  execute the same supported plans, and exchange Arrow C Data/C Stream objects.
  Core and standalone Parquet need no Arrow, Python, TBB or external Thrift/Zstd
  prefix. The official Arrow adapter and shared TBB are optional components.
- **Documentation:** a strict-built Zensical site with overview, installation,
  Python, C++, Parquet, and semantics/limits. Both quickstarts execute against
  installed artifacts; research notes are not required to use the system.

C72 supplies the corrected local source and eight wheels, while C71 supplies the
unchanged standalone SDKs and guide in their explicit qualification scope. C73
assembles them as the self-contained `build/release/alpha` kit, and C74 records
the inline review.

This plan finishes repeatable delivery and does not require adding all TPC-H
operators before users can try Quixote. A package candidate, a successful hosted
workflow, a published package, and a deployed documentation site are four
distinct outcomes. See [Immediate execution order](#immediate-execution-order)
for the active queue. Completed steps below describe the foundation and do not
call for repeating those builds.

## Proposed decisions

- **Scope:** int64, boolean, Date32, decimal128, local Parquet, scalar/grouped
  sum/count, and the API additions below. Deliver a numeric alpha, then Q1, then
  Q3 and broader TPC-H plans. No SQL, spilling, broad nested types or Polars parity.
- **Name:** use `quixote-engine` for the next local alpha candidate, retaining
  `import quixote`, C++ namespace and CMake package. This is the default implementation
  choice after the optional naming question; a user preference can override it.
  Publication/ownership is not established by this choice. The [Quixote web
  framework](https://pypi.org/project/Quixote/) owns that distribution name.
  `quixote-engine` returned HTTP 404 on November 10; this neither reserves it nor
  proves publishing rights. If the import stays, document that the two
  distributions must not be coinstalled; use isolated environments.
- **Runtime matrix:** regular CPython 3.11–3.14 on Linux x86-64 and native macOS
  arm64: eight wheel cells. Supported floors: `manylinux_2_28_x86_64` and macOS
  15.0 (Sequoia), following the maintainer's support decision. Earlier cohorts
  targeted 14.0 after C60's PMR symbol audit rejected 11.0. Keep their recorded
  identities; qualify new Apple wheels and SDKs at the 15.0 target in milestone 4.
  No abi3, free-threaded, Windows, Linux ARM, Intel Mac or universal2 claim yet.
- **Tooling interpreter:** retain Python 3.14 for research/developer tools using
  `compression.zstd`. Qualify older package runtimes in separate uv environments;
  do not add compatibility branches to research scripts for this purpose.
- **Default package:** Parquet, private static Zstd/Thrift and the plain CPU pool.
  No required Arrow/Parquet/Thrift/Zstd/TBB runtime packages. PyArrow and Polars
  are optional consumers. Preserve optional shared TBB and official Arrow C++
  adaptation in native/development configurations; no second TBB wheel flavor.
- **New tooling pins:** `cibuildwheel==4.3.5` and `packaging==26.3` are locked in
  the release group, with `delocate==0.13.0` on Mac. `zensical==0.1.1` is locked in the docs group.
  Keep existing scikit-build-core/nanobind pins. Use uv for all Python work.
- **Authority:** follow `AGENTS.md`: implement on feature branches, commit and
  push verified work, and use draft PRs against `main`. Merging, direct pushes
  to `main`, publication, hosting, visibility changes and release tags require
  explicit authorization. Preserve automatic review hooks. No stable C++ ABI promise in alpha.

The alternatives are more research before packaging, or immediately expanding
to all TPC-H operators. Both postpone useful external feedback. The recommended
sequence delivers an installable numeric system first. The user set the delivery
direction; these particular version/platform/API choices are proposals rather
than claims of prior approval or current support.

## Evidence and review focus

The original planning audit found the following gaps. Milestones 1–3 and local
wheel/documentation qualification have since addressed them; this list describes
the starting point, not current missing features:

- `pyproject.toml` and CMake require Python 3.14; Parquet defaults off and needs an
  external exact Zstd prefix, including in the installed CMake dependency chain.
- Python has no schema/type descriptors, stubs or `py.typed`. Result inspection
  is largely row count and capsules. `select` does not treat strings as columns.
- `src/expression.cc::CheckOpen` rejects operators after reductions. `Expr`
  lacks subtraction, boolean combinations and null predicates.
- `scripts/qualify_install.py` always requires an Arrow SDK. Local wheel checks
  do not prove portable OS floors. There is no `.github` workflow directory or
  Zensical config. Existing docs mix user contracts and research/contributor work.

Review real installed behavior for editable-import contamination, retained streams
beyond Q/R, one-worker stage-transition deadlocks, codec binding to a host library,
and cancellation during partial writes. Milestones below own these checks.

## 1. Self-contained installed vertical slice

**Files:** `CMakeLists.txt`, `cmake/QuixoteConfig.cmake.in`, `pyproject.toml`,
`third_party/zstd/` (new), `third_party/provenance.json`, applicable notices,
`scripts/qualify_install.py`, its tool tests, `tests/python/test_package.py` and
`tests/consumer/CMakeLists.txt`.

- [x] Preserve the current dirty source/hash checkpoint and unfinished profiler
  evidence before engine edits. Identify actual candidate inputs; HEAD is not C39.
- [x] Add a fresh installed test: scan the numeric fixture, query/export the
  result, write and scan again in a bare uv environment. Add a relocated CMake
  consumer without Arrow/Zstd prefixes. Observe the existing build/dependency
  failures before fixing them.
- [x] Vendor the minimal required **Zstd 1.5.7** source with its existing pinned
  hash, provenance and license closure. Build private PIC static code; retain
  symbol hiding and Apple force-loading. Export the SDK's complete codec link
  closure without requiring users to supply an external Zstd archive/config.
- [x] Enable Parquet in normal Python builds; retain core-only C++ configurations.
  Review the sdist allowlist for source, licenses, runnable examples and needed
  qualification fixtures. Exclude campaigns, research ledgers, local paths,
  caches and generated outputs. Build a wheel from the extracted sdist.
- [x] Separate standalone qualification from optional Arrow reference controls;
  preserve host-first/load-order tests when explicitly enabled. Missing requested
  reference dependencies fail instead of silently skipping.
- [x] Run the bare wheel and relocated SDK on Linux and Apple outside the
  checkout. Record imported module/loaded libraries, literal results and hashes.

**Exit:** scan → filter/project → collect/stream and scan → sink → scan work from
ordinary installations without research helpers or manual dependency prefixes.

**Delivered:** C49 qualifies host-specific CPython 3.14 wheels and relocated SDKs
on Linux and native Apple Silicon. The portable matrix and API additions remain
open. See the delivery record.

## 2. Inspectable, typed APIs

**Files:** public `query.h`, `expression.h`, `batch.h`; private query/expression/
kernel implementation; `python/bindings/`, `python/quixote/__init__.py`;
new `__init__.pyi` and `py.typed`; native and Python query/interchange tests.

- [x] Add `Query::schema() const -> const Schema&`; expose read-only Python
  `query.schema`, `result.schema`, `batch.schema`, `stream.schema` through the
  existing native `TypeId`, `Type`, `Field`, `Schema` values. Preserve decimal
  parameters and ordered metadata pairs. Inspection needs no PyArrow import or
  source pull, and Python descriptors safely outlive their parent.
- [x] Add `Result.iter_batches() -> Iterator[Batch]` over immutable owners;
  independent repeated iterations/exports remain valid. Accept column strings
  in `query.select("x", expression)` and `os.PathLike[str]` Parquet paths.
  Retain explicit Runtime/Session ownership; no hidden global runtime.
- [x] Add C++ `Expr::{Subtract,NotEqual}` and Python `-`, `!=`. Subtraction follows
  existing int64 modular/decimal checked rules, with the same decimal precision/
  scale derivation as addition. Include reflected Python subtraction.
- [x] Add C++ `Expr::{And,Or,Not,IsNull,IsNotNull}` and Python
  `&`, `|`, `~`, `.is_null()`, `.is_not_null()`. Boolean operators use three-valued logic, including
  `false & null == false`, `true | null == true`; null tests never return null.
  Retain rejection of implicit casts/Python truth testing and batch-boundary errors.
- [x] Ship complete public stubs, useful signatures/docstrings and concise reprs.
  Resolve/pin the project's typing checker at implementation, then type-check
  actual quickstart and negative examples against the installed package.
- [x] Add behavioral C++/Python cases for null/empty/sliced/tail data, decimal
  overflow and int64 boundaries, schema inspection without pulls, descriptor
  lifetime after close, wrong inputs and independent result cursors. Run focused
  CTest/pytest and ownership-relevant sanitizer tests on both hosts.

**Exit:** users can inspect plans/results and express ordinary nullable predicates
with IDE/type-checker support, without implementing row operations in Python.

**Delivered (C52):** inspection, result cursors, paths, subtraction/inequality,
three-valued boolean/null expressions, stubs and public help are qualified through
installed SDKs/wheels on Linux and Apple. Each host passes 30 core and 37 Parquet
native checks, relocated consumers, and five focused ASan/UBSan suites (Linux
also enables leak detection). Installed Python reports 353 Linux passes / 352
Apple passes plus one platform skip. All nine typing checks pass against installed
packages, and the runnable in-memory/date/Q6 examples type-check. The Linux
developer suite has 362 passes. Host CPython 3.14 artifacts do not qualify the
portable matrix. Next implement ordered execution stages in milestone 3. See the
boolean/validity checkpoint.

## 3. Compose beyond aggregation

**Files:** `include/quixote/query.h`, private query/expression/pipeline/grouping
sources; runtime only where stage coordination needs it; native query/grouping/
lifecycle tests; Python query/grouping tests; design/API/memory contracts.

- [x] Revise the binding contract before coding: explicit ordered stages with
  stage-local schemas, one execution/reservation/first-error state, context-owned
  aggregates and downstream binding to aggregate output. Invalid plans fail
  before source pulls. Review this focused contract change before implementation.
- [x] Test C++/Python `group_by(...).agg(...).filter(...).select(...).stream()` and
  `.collect()`, plus projection after scalar reduction. Include null/empty keys,
  duplicate names, decimal sums, multiple contexts and streamed output exceeding Q.
- [x] Implement downstream Filter/Select over sealed aggregate output, without
  hidden Collect/FromTable, nested admissions or unbudgeted intermediate tables.
  Group tables still fit Q and grouped output remains unordered.
- [x] Add `Query::Limit(uint64_t rows) const` / Python `limit(n)` (nonnegative,
  reject bool). Ordered sources return their first N rows; grouped input selects
  an unspecified subset. N=0 binds/validates and preserves schema without pulling
  data. Early success drains accepted work; stream and collect share the path.
- [x] Test one CPU/one I/O worker, transition cancellation, early close, downstream
  failure and real PMR exhaustion. Check first error, eventual zero working
  reservations and retained-result validity. Run focused native/Python/sanitizer
  and installed-consumer qualification on Linux and Apple.

**Exit:** downstream operations finish a grouped query in one bounded execution;
users no longer need a collect/reimport workaround to finish the plan.

**Delivered (C56):** downstream filter/project/reductions and ordered limits
execute through bounded internal channels under one budget/admission. Limits
preserve stage order, skip upstream execution for zero, retain streaming progress
beyond Q/R, and drain a deliberately blocked accepted read without hiding real
I/O errors. Linux development checks pass 37 native tests, 379 Python/typing
checks and five focused fatal ASan/UBSan suites with leak detection. C56 renews
relocated SDKs and host CPython 3.14 wheels on Linux and native Apple: each passes
30 core/37 Parquet native tests and relocated consumers, with 369 Linux installed
Python passes / 368 Apple passes plus one platform skip. Ten installed typing
checks and runnable example type checks pass on both; Apple renews all five
focused sanitizer suites. These host wheels do not qualify the portable matrix.
See the installed limit record.

## 4. Portable wheel matrix

**Files:** `pyproject.toml`, `uv.lock`, CMake Python discovery;
new `.github/workflows/wheels.yml`; installed-package harness/tests and runbook.

- [x] Separate runtime and tooling interpreter selection. Lower package/CMake
  floors only with working 3.11 tests. Resolve real PyArrow/Polars test versions
  for each interpreter; skipped consumers are not qualified consumers.
- [x] Configure locked cibuildwheel with `build-frontend = "uv"`, a pinned
  manylinux image and the native uv/delocate arm64 Mac backend. Use Ninja/bounded ccache/concurrency.
  No global `-march=native`: baseline instructions plus runtime SIMD dispatch.
  Pin workflow actions by SHA and retain the existing hook owner.
- [x] Build all eight cells from one reviewed sdist. Audit/repair ELF and Mach-O,
  then install/test the **repaired** wheels outside the checkout without developer
  loader paths. Prove OS/GLIBC/GLIBCXX symbol floors; retagging cannot fix them.
- [x] Each cell runs a bare query/Parquet smoke and real optional PyArrow/Polars
  array/stream, offset/null and import-order tests, exact Q6 fixture revenue
  **19.0000**, early close and cancellation. Record actual dependency mappings.
- [x] Reject missing/extra cells, inconsistent Python/native/CMake versions,
  missing notices/stubs and wrong metadata in the local C65 collection. Standalone
  SDKs retain hidden-visibility typed exception checks. Optional native host-first
  codec/Arrow renewal has separate source-scoped receipts; finalize those below.
- [x] Enforce the supported macOS floor in ordinary sdist and standalone CMake
  builds as well as the release wrapper. Check a default source build and reject
  an explicitly unsupported target; a Mach-O deployment tag alone is insufficient.
- [ ] Execute the candidate workflow on GitHub after an authorized remote update;
  retain both host logs and the verified eight-cell manifest. Local lint/tool
  checks and imported historical receipts do not qualify hosted execution.
- [x] Retain local sdist/wheels/hashes/receipts; prune intermediates. Prepare an eventual
  trusted-publishing runbook without enabling uploads or changing accounts.

**Exit:** portable, independently tested candidates, not only host-local wheels.

**In progress (C61):** Eight C60 repaired development candidates share one sdist.
Linux passes 369 runtime and interoperability tests per cell, and Apple passes
368 with one expected skip per cell. Bare checks, metadata, stubs, notices,
dependency and private-export audits, and actual consumer mappings pass. Linux
runs on glibc 2.28, and Apple executes on 26.6.2 with a 14.0 deployment target.

PMR symbol and macro audits rejected the initial 11.0 target despite its
successful compile, delocate, and current-host tests. The native release command
now checks PMR availability and rejects unsupported targets before building,
using workspace-local uv interpreters and a single cache with no system Python
installation.

C61 adds ordinary source and CMake floor enforcement. Native lower-target
regressions pass, a default native object targets 14, a default source-built
Python 3.11 wheel passes 368 runtime tests plus one expected skip, and Linux's
379 API and typing checks pass. The new workflow and collection checker pass
local lint and tool checks and replay C59/C60 artifacts, while GitHub execution
remains unrun. These source snapshots are intermediate inputs, not a newly
qualified final eight-cell alpha source. Hosted CI, user docs, and final
qualification remain open. See the source-build/CI record.

## 5. Minimal user documentation

**Files:** new `zensical.toml`, docs dependency group/lock;
`docs/user/{index,installation,python,cpp,parquet,semantics}.md` (new);
`README.md`; runnable Python/C++ quickstarts; new `.github/workflows/docs.yml`.

- [x] Lock Zensical in a docs group. Set `docs_dir = "docs/user"` and
  `site_dir = "build/docs/site"`; use default styling and six-page navigation.
  Existing research/design/operational docs stay outside the built site inputs.
- [x] Cover installation/platforms, full Python quickstart, C++ installed CMake
  consumption, Parquet read/write/Q6 and semantics/limits. Include curated
  references for all exported Python names and public query/interchange C++
  entry points. Explain optional native Arrow/TBB components separately.
- [x] Document experimental APIs, null sums versus Polars, integer overflow,
  Q/R/held-result accounting, stream retention, unordered grouping, one-shot
  imports, session-wide cancellation, unsupported types and no spilling.
- [x] Run linked `examples/getting_started.py` from an installed wheel and new
  `examples/cpp/{CMakeLists.txt,main.cc}` against a relocated SDK; assert literal
  results. Run `uv run --no-sync zensical build --strict` after the locked docs sync. Inspect rendered
  quickstart/C++ pages, navigation and local serving at desktop/mobile sizes.
- [ ] Execute the prepared docs workflow and retain its CI site artifact; leave deployment disabled. Keep this minimal:
  no theme/plugins project, Doxygen stack or research performance dashboard.

**Exit:** both documented entry points work without source-checkout paths or
reading the research ledger. Begin docs against milestone 1; update with 2/3.

**Locally verified (C62):** six pages build strictly with Zensical 0.1.1;
source snippets include the actual runnable examples. Python and C++ quickstarts
pass against installed Linux and native Apple artifacts with literal total 36,
rows 3, and retained values 11/12/13. Additional documented grouping, Parquet
round trips and exact Q6 revenue 19.0000 pass on Linux. Chromium checks desktop
search, mobile drawer navigation and all page widths; four captures are inspected.
The docs workflow passes local actionlint but has not run on GitHub. No deployment
occurred. See the docs record.

## 6. Alpha candidate

The operational checklist is [alpha release preparation](releasing.md).

**Files:** release checklist/workflow, user installation page, development runbook,
status and qualification receipts.

- [x] Identify one immutable source candidate; align Python/native/CMake versions
  (`0.1.0a1` for the local candidate). Build final sdist, eight wheels and relocated SDK candidates
  from it. Tag creation/publication still requires authorization.
- [ ] Run changed native suites and required full fatal ASan/UBSan on Linux and
  native Apple with the bounded runner. Run installed Python, C callbacks,
  hidden-visibility typed catches, retained streams beyond Q/R, real Ctrl-C,
  failed-write cleanup and independent consumer processes.
- [x] Run both quickstarts and exact Q6 from the frozen C65 installed artifacts.
- [ ] Review changes against performance-control source identities. Replay focused
  controls if engine paths changed; investigate repeatable >5% parent-relative
  CPU/tail regressions. Report original Acero/page/writer gaps separately;
  installability is not proof those performance gates pass.
- [ ] Prepare notices, release notes, supported matrix, known limits, hashes and
  exact rebuild commands. Resolve name ownership and eventual trusted-publisher/
  hosting decisions before seeking publication approval. No mutable editable
  installation substitutes for the tested artifacts.

**Preparation (C63):** The release runbook is written. The current development
sdist builds the strict user site and standalone native SDK from extracted
files, and a relocated prefix passes all six C++ consumers and the source-linked
quickstart on Linux. Twenty-two release-tool checks pass. C64 then renews the
full 37-test standalone fatal ASan/UBSan registry on Linux and native Apple with
identical source and fixture pins, with leak detection also enabled on Linux.
Optional Arrow/TBB, Python packaging, one final alpha identity, and hosted CI
remain separate gates.

**Candidate C65:** `quixote-engine==0.1.0a1` (source SHA256 5a5bfe6e…3e6622a)
has eight validated repaired wheels and two relocated standalone SDKs from that
archive. Both quickstarts and the actual Q6 CLI pass on Linux and Apple, and 617
developer tests pass. C64 standalone sanitizer execution inputs are unchanged
apart from CMake version metadata. That scope is carried explicitly, with no
fresh sanitizer run claimed. Hosted CI, optional native coexistence renewal, and
final review remain open.

**Exit:** a reviewable alpha release candidate; full project gates stay open.

## Immediate execution order

The numeric alpha now has a retained hosted candidate. Continue with the Q1
increments below. Release approval/publication remain separate; keep the existing
delivery issues and performance findings rather than creating another alpha backlog.

| Deliverable | Local evidence | Remaining gate |
| --- | --- | --- |
| Python query API and Arrow workflows | Typed bindings, schema inspection, nullable expressions, aggregation, downstream composition, limit and retained streams | Maintainer review of the advertised scope |
| Embeddable C++ API | Relocated PIC static SDKs, installed CMake consumers, C interchange and typed exception checks | Hosted SDK/consumer execution on both platforms |
| Portable Python distribution | C72 source and eight repaired/tested wheels | Actual hosted build/test run and source-bound manifest |
| Minimal Zensical guide | Six strict-built pages and installed quickstarts | Actual hosted site artifact |
| Reviewable alpha kit | `build/release/alpha`, notices, checksums and known limits | Final review and complete delivery receipt |

### A. Review the prepared candidate

**Owners:** `docs/releasing.md`, `docs/user/changelog.md`, public headers,
Python exports/stubs, `docs/user/` and the current kit's qualification receipt.

- [x] Prepare the corrected cohort: C72 source SHA256
  `faaa8d72e1bdaf8d7f75ffd0ee3ea4fca16defeda166d50dccb60f41bcc960cc`
  and eight wheels. Each Linux cell passes 384 installed checks; each Apple
  cell passes 383 plus one expected skip. Preserve actual JUnit, flags,
  module identities and failure-image recovery, not only success summaries.
- [x] Assemble the C73 handoff with C71's unchanged SDKs/guide, explicit source
  scopes and checksums. Installed Python/C++ quickstarts return total **36**
  and rows **3**; exact Q6 returns **19.0000**. C74 records the inline review.
- [ ] Obtain maintainer review of the candidate, supported API and known limits.
  Keep C64 sanitizer and C66 optional Arrow/TBB evidence scoped to their actual
  inputs. Do not describe author review as independent approval.
- [ ] Address concrete review findings with behavioral checks. If packaged
  source changes, create a new source identity and renew affected qualification;
  do not overwrite this cohort or silently attach new receipts to it.

**Exit:** a reviewable source/artifact mapping and explicit decisions on findings.
The known C69 Apple actual short-query p99 loss (**8.3% / 5.9%**) stays visible.
C75/C76 arrival diagnostics neither explain nor clear it. Disclosure permits
review; it does not satisfy a required performance gate or approve a release.

### B. Execute hosted delivery

**Owners:** `.github/workflows/{wheels,docs}.yml`, `scripts/build_wheels.py`,
`scripts/macos_wheels.py`, `scripts/wheel_manifest.py`,
`scripts/qualify_install.py`, `tests/wheel/` and `zensical.toml`.

- [x] Execute the prepared workflows for the source under review. PR #1's
  `5dfa8ec` passes run 43081524918; the source-bound guide and both hosts pass.
  Continue through feature branches and PRs under `AGENTS.md`. Publication and
  merging remain separate actions.
- [x] Require all **eight** repaired wheel cells: CPython **3.11–3.14**, Linux
  **x86-64 manylinux 2.28** and macOS **arm64 target 15.0**. Retain actual
  execution OS versions; the Apple deployment target is not macOS 15 testing.
- [x] Require each host's standalone SDK/native/relocated-consumer gates and the
  complete source-bound wheel manifest. Confirm installed module and actual
  dependency identities. A skipped or unrun required cell remains incomplete.
- [x] Require the wheel workflow's strict Zensical build inside the common
  extracted sdist and its six-page `quixote-release-docs` artifact. The separate
  docs workflow checks the checkout preview. Keep deployment disabled. Reuse the installed quickstart checks;
  no additional theme, API generator or documentation framework is needed.
- [x] Inspect results once when available, retain artifacts before their
  seven-day expiry, and record run/source identities. Do not poll unless asked.
  Fix real failures through the existing tools and focused regressions.

**Exit:** observed hosted wheel, SDK and docs results for the reviewed source,
with recoverable artifacts. Local runs and workflow lint are not substitutes.
If a required run is pending, report it plainly and keep the issue open.

### C. Finish the usable alpha handoff

**Owners:** `docs/releasing.md`, `docs/user/{installation,python,cpp,parquet,semantics}.md`,
release notes and the source-bound handoff manifest.

- [x] Reconcile hosted outputs with the reviewed cohort. Different source or
  native payloads require explicit qualification; do not relabel local artifacts
  as products of hosted execution. Use the existing manifest/qualification tools.
- [x] Deliver one clearly indexed source, eight wheels, both SDKs, guide,
  notices, checksums, rebuild commands and execution receipts. Reuse canonical
  artifacts; do not retain another set of full build trees or environments.
  The shared `scripts/release_bundle.py` assembler is rehearsed locally against
  the successful hosted cohort; its new `quixote-alpha-candidate` CI output
  passes in PR #2's run 43276561396 and has been retained with verified checksums.
- [ ] Confirm the final artifact instructions cover wheel installation with uv,
  lazy query construction/inspection, collect/stream, Parquet round trip,
  relocated CMake consumption and exact Q6 **19.0000**. Renew installed checks
  for changed artifacts; unchanged passing checks need not be rerun by default.
- [ ] Close delivery issues only when their required gates pass. Record remaining
  performance and platform limits explicitly. Keep the overall development goal
  and original Acero/page/writer gates open.

**Exit:** someone can install, query, stream and embed the reviewed alpha without
research paths, developer prefixes or knowledge of the experiment ledger.

### D. Prepare eventual publication; do not upload

The candidate distribution is **`quixote-engine`**, imported as **`quixote`**.
The name is not reserved by local metadata. Before a later publication request,
verify ownership, choose the release destination, configure Trusted Publishing
under explicit authority, and publish the **reviewed artifacts** rather than
rebuilding during upload. Documentation hosting, release tags, account changes
and repository visibility changes also require separate authorization.

The retained numeric cohort covers int64, boolean, Date32 and decimal128,
with the documented narrower Parquet matrix. It predates ordering. There is no
SQL, joins, spilling, full Polars parity or all-TPC-H claim. Publication is a
separate outcome from this plan's tested, reviewable candidate.

## Dependencies and subsequent work

Q1 is the next functional milestone. Keep the numeric candidate immutable and
deliver these as focused PRs:

1. Add budgeted stable ordering through C++ `Query::Sort` and Python `sort()`.
   Cover nullable keys, exact decimals, stage boundaries, C Stream delivery,
   one-worker progress, cancellation and real allocator failures. Update typing,
   relocated consumers and the six-page guide together.
2. Add UTF-8 data/interchange, filtering and grouping, then standalone Parquet
   hydration for the lineitem flag/status columns. Preserve actual TPC-H schemas.
3. Define and implement Q1's arithmetic/average result types and rounding,
   including float64 contracts where used. Add an executable Q1 plan with
   independently checked fixture and generated-data results.

The sorting contract lives in `docs/design/engine.md`. Sorting uses one context
and bounds retained row indexes for an immediately following limit. Qualify
changed operators through native and installed APIs on both supported hosts,
because the earlier numeric wheel cohort does not qualify new source.

Milestones 1–3 supply the runnable baseline, typed APIs, and query composition.
Wheel automation and documentation build on that baseline and must rerun against
the final API and composition candidate. Milestone 6 requires all five
deliverables.

After the alpha, **Q1** adds UTF-8 grouping, required arithmetic and averages,
float64 semantics, and ordering, and **Q3** adds duplicate-preserving joins and
top-k. Subsequent work extends toward all 22 explicit TPC-H physical plans with
real schemas and independent reference results, designing missing operators when
each workload starts. DuckDB supplies reference data and results while Quixote
executes the query.

Keep current `examples/tpch/q6.py` and `generate_q6.py`. Ordinary 16-column
lineitem schemas and exact decimal results are acceptance, not
integer-normalized substitutes. Q6 is delivered correctness, not all-TPC-H
support or certification.

Existing `#n7jr` and `#c2vs` performance gates, controls, and adverse results
stay open. Prioritize correctness and delivery regressions, and resume a
targeted optimization when a real installed workload exposes a specific gap. Do
not automatically resume C48 codec variants, a new scheduler, LLVM/MLIR/AOT, or
Vortex simply because a research checkpoint listed a next experiment. AOT
follows useful interpreted operator contracts and reproducible public execution
rather than blocking them.

## References

- [Zensical configuration](https://zensical.org/docs/setup/basics/) and
  [strict builds](https://zensical.org/docs/usage/build/).
- [cibuildwheel uv frontend](https://cibuildwheel.pypa.io/en/stable/options/#build-frontend)
  and [native platform tests](https://cibuildwheel.pypa.io/en/stable/platforms/).
- [nanobind packaging](https://nanobind.readthedocs.io/en/latest/packaging.html)
  and [PyPI trusted publishing](https://docs.pypi.org/trusted-publishers/).

Version/naming observations were checked on November 10, 2026. Resolve/pin
image and action identities when adding workflows. Report unrun matrix cells and
pending CI plainly; this document is a plan, not release qualification.
