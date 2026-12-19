# Quixote

Independent Arrow-compatible C++20 query engine with a lean Python API.
The approved contracts are in [docs/design/engine.md](docs/design/engine.md).
The active goal is [docs/development-goal.md](docs/development-goal.md).
[Current status](docs/development-progress.md) summarizes integrated changes
and remaining acceptance gates.
Read the relevant experiment's notes before repeating it.

`0.5.1` ships wheels for Linux, macOS and Windows, standalone C++20 SDKs for
Linux and macOS, a SQL frontend and an ADBC 1.1 driver. Open priorities are
tracked as `agent-ready` GitHub issues and in `docs/development-progress.md`,
led by SQL query planning and scaling past 32 cores. Keep the Python, C++, SQL
and ADBC APIs, installed-artifact checks and the short user guide in
`docs/user/` current. Research checkpoints do not replace delivery.

## Git and review

- `main` is the shared integration branch. Start each coherent change from
  current `origin/main` on a descriptive `feature/`, `fix/` or `docs/` branch.
  Continue an existing task on its branch; do not mix unrelated work into its PR.
- Unless the user limits a task to local work, authorized implementation includes
  committing verified changes, pushing that branch to `origin`, and opening or
  updating a PR against `main` (ready for review by default; use a draft PR only
  when there is a strong reason to hold the PR back). Do not ask again for these
  routine steps. Keep the PR focused on the user-visible outcome, evidence and
  remaining risks.
- Do not push directly to `main` or merge a PR without an explicit user request.
  Publication, tags, deployment and visibility changes also need authorization.
- Do not amend commits, rewrite history or force-push unless explicitly asked.
  The November 11 single-commit baseline is a one-time authorized reset of the
  repository history, not standing permission for future rewrites.
- Preserve configured Git hooks; do not bypass them. Check CI once when useful,
  report pending or failed checks plainly, and do not monitor or poll unless asked.
- Historical qualification remains tied to its recorded source/artifact hashes.
  The old history is retained locally at `refs/archive/pre-baseline-20261111`;
  squashing it does not requalify code or alter frozen research evidence.

## Check documentation before committing

Follow [Kit's OKF profile](https://github.com/kenn-io/kit/blob/main/docs/adopting-docs.md).
Keep existing site metadata and navigation. Update `generated.by` and advance
`generated.at` in UTC for meaningful edits. Leave the release bundle README
source and the hashed numeric Parquet fixture unchanged.

Stage new and edited pages, then run `scripts/check-frontmatter.sh` from the
repository root with Bash and Go 1.27.5. It checks staged Markdown against
HEAD without building the engine. To run it as a local pre-commit hook, call
`scripts/check-frontmatter.sh || exit 1` from your existing shell hook.

## Working rules

- Work inline. No delegation or stacked PRs unless requested.
- Record measured results and limitations in the development status.
- Keep `docs/user` short, task-oriented and written in plain language. Include
  runnable files from `examples/` rather than maintaining duplicate code blocks.
  Zensical generates the agent index and expanded Markdown from those same pages;
  do not add a separate agent guide or documentation generator. Check the strict
  build, installed examples and served human/agent entry points when they change.
- Do not edit `docs/user/changelog.md` in a feature or fix PR. The changelog of
  a release is written from the merged changes when the release is prepared;
  entries added by PRs open at the same time conflict with one another. The
  release bundle refuses a version without a section.
- Do not add to the end of a file that other open PRs add to. Put new tests in
  the test file for their area, or in a new one such as
  `tests/python/test_sql_<area>.py`. Add an enumerator, a function or a line of
  documentation beside the related ones, not after the last. Twenty-four SQL
  PRs open at once all conflicted in one test file, one paragraph and one enum.
- Commit completed, verified work on its feature branch under the Git policy
  above. Preserve source hashes for earlier qualification and performance
  evidence; commits identify subsequent source changes.
- Preserve separate research checkouts, controls and existing work outside this
  repository.
- Treat the owning checkout and research snapshots as distinct engine versions.
  Research performance does not qualify the owning library. After integrating
  research changes, measure the exact owning source and installed artifacts.
- Use C++20, C11, CMake/Ninja, uv, nanobind, scikit-build-core, CTest and pytest.
  Respect `pyproject.toml` and `uv.lock`. Use uv for every Python command;
  `.venv` is uv's local environment, not an alternative toolchain.
- Keep builds, environments and installs under ignored local paths. Do not
  install system packages, hooks or shared tools. Follow `docs/development.md`.
- Before configuring or building, run `uv run --no-sync python
  scripts/workspace.py check` from the owning checkout. The build budget is
  80 GiB, with at least 50 GiB filesystem headroom; stop and reclaim storage
  when either check fails. Development presets enforce this at configure/build.
  Disposable GitHub Actions jobs use an 8 GiB build budget, 4 GiB minimum
  headroom and 2 GiB ccache, selected by `GITHUB_ACTIONS=true`; their disks are
  smaller than the development hosts. Do not use this mode for local research.
- Reuse `build/dev`, `build/asan-gcc` and one current experiment workspace.
  Do not create a new full build tree for each run or copy generated build/
  environment directories into source snapshots. Keep only active controls and
  candidate binaries unpacked; recover older artifacts from frozen archives.
- Use ccache for C/C++ compilation, including research builds. Keep one shared
  cache per host, capped at 8 GiB, and verify real cache hits after setup.
- Installation qualification uses explicit `-O2 -g0 -DNDEBUG` native SDK flags
  and strips unused debug sections from consumer/module links. Keep those flags
  explicit across fresh CMake configurations; full template debug information
  made a core archive about 15 times larger. Profiling configurations retain
  their separately selected symbols and flags; never strip frozen images.
- Linux development presets use the local mold linker. Select and record it
  explicitly in research configurations; preserve measured images before
  relinking. macOS uses its native linker. See `docs/development.md`.
- Check storage headroom before each sidecar link. Omit unused debug sections
  from qualification executables; retain the required flags and exact images
  for timing and profiling. Freeze and prune completed qualification images
  before adding another variant. Do not wait until the full matrix is linked.
- Run full sanitizer suites through `scripts/experiment.py ctest`, with explicit
  target/test mappings and reserved link headroom. It builds, tests, archives
  and prunes each executable before the next; an all-target sanitizer link can
  exceed the budget even when the initial workspace check passes.
  Capsules remain recoverable while the suite is incomplete. After every target
  passes, the runner retires ordinary test-image capsules, keeping hashes,
  manifests and all qualification records. Declare calibration or other required
  images in `ctest.retain_images`; always preserve measured/control binaries,
  failures, SDKs and wheels. Do not archive successful routine test images again.
  Choose retained targets for the current study; do not inherit another study's
  calibration list when those executables serve only as routine tests here.
  After reclaiming storage, use the same `ctest` command with `--resume`; it
  verifies completed evidence without repeating those tests. Changed inputs or
  failed tests need fresh qualification output.
- When restaging source in a reused build tree, advance its input timestamps.
  Historical archive/copy timestamps can leave incompatible objects in place.
  Verify the affected compiled interface after changing a private ABI.
- Relink saved benchmark frontends with private headers and build options matching
  the SDK. Set `QUIXOTE_ENGINE_SOURCE` separately from `QUIXOTE_SOURCE` when their
  trees differ; run the full CLI checks, including diagnostic paths, before timing.
- Use `cmake --fresh` when changing compilers in a reused build tree. CMake's
  automatic compiler-change reset can discard the requested options; inspect
  the resulting cache before building or qualifying installed components.
- Apple static archives can change member timestamps after a cached rebuild.
  Compare object payloads before treating an archive hash difference as changed
  code; recover exact qualified archives from frozen evidence for control identity.
- Keep PIC static archives; core has no Arrow, Python or TBB dependency. TBB is
  optional and shared; the plain pool remains the default.

## Internal design

- Reuse Acero's batched SwissTable lookup algorithms for the next grouping
  implementation. Do not build another custom hash table. The fingerprint
  experiment is test-only; keep the original production lookup until an
  Acero-derived replacement passes correctness and whole-query measurements
  on Linux and Apple Silicon. See `docs/design/group-index.md`.
- Only query/interchange APIs are public. Private Parquet, scheduling, Buffer,
  Column and Batch interfaces may change freely. Arrow C Data/C Stream lifetimes
  and query semantics are contracts; Arrow's object model and conventions are not.
- Mutable references, concrete values and in-place updates are allowed on
  exclusively owned state. Published, shared, foreign and caller-held storage
  stays immutable. Prefer direct layouts; inspect code generation and measure
  rather than assuming references eliminate indirection or aliasing.
- Use exported exceptions and budgeted PMR storage. Catch at task/C boundaries,
  preserve the first error and drain all accepted work. Keep exception virtuals
  inline for the qualified Apple RTTI behavior.
- Coordinate CPU and I/O through the shared runtime. Async dependencies are
  allowed when measurements justify them. Keep contexts independent of worker
  identity; no thread-indexed aggregate state or production affinity policy.
- Be suspicious of every mutex or lock. Prefer atomics and lock-free data
  structures wherever possible, and do no per-row work while holding a lock
  (#150). Avoid unnecessary thread context switches, as in morsel-driven
  parallelism: a worker should go on running morsels, not block or park. When
  a change touches a shared path, count voluntary context switches and
  blocking waits by call site before and after.
- Preserve accounting by allocation capacity, output order, buffer leases and
  stream progress. Delivered storage transfers to held bytes; retaining earlier
  batches must not block the next pull. Streaming EOF must still be signaled.
- Judge input-buffer reuse by read/copy cost and live working-set size, not
  allocation counts. Retaining consumed chunks regressed both hosts; preserve
  the fresh-allocation control when testing another retention policy.
- Treat CPU batch size and I/O read-ahead as separate policies. Measure total
  I/O tasks, live capacity and caller-held capacity; smaller reads can increase
  overhead and retain overlapping speculative input in published results.

## Verification and measurements

- Write behavioral tests before changing behavior. Qualify native, C and Python
  entry points, failures, cancellation and lifetimes with focused checks.
- Use `ctest --no-tests=error` for filtered runs; executable target names can
  differ from registered test names.
- Validate every receipt when a check consumes multiple JSON files. With jq,
  use `-s -e`, the expected record count and `all`; `-e` alone follows only the
  last output and can ignore an earlier failed result.
- `QUIXOTE_TEST_EXTENSION_DIR` selects test fixtures, not the engine package.
  Check `quixote._native.__file__`; use an isolated uv environment to qualify a
  freshly installed Python component without an older editable import hook.
- Apple Silicon is a first-class performance/SIMD target. Inspect native profiles
  and generated code for kernels and Parquet decode/encode. Require native
  scalar/SIMD agreement on nulls, offsets and tails plus whole-query measurements.
  Scheduler changes need Apple qualification too; scope every platform claim.
- Before optimizing a profiled function, verify which branch the measured input
  reaches. Full/empty mask words bypass sparse compaction; function-level sample
  weights alone do not identify an inner loop's cost.
- Qualify Linux CPU profiles with the `allocation_cost` recipes: matching ELF
  symbols, per-thread timers and real worker registration. The old process
  timer failed CPU/sample balance across equal workers. Do not use its weights
  as a reliable cost split; preserve unprofiled performance evidence separately.
- Follow the goal's two independent seven-block series and original Acero/page
  controls. Keep adverse results; reduced task/allocation counts alone are not
  gains. Separate observer perturbation, CPU samples and blocked wall time.
  Check actual arrival spacing as well as nominal deadlines. Launch lag can
  dominate scheduled tails; use joint query components instead of subtracting
  marginal percentiles. Clock-only controls do not clear engine latency losses.
- Inspect absolute block samples and inactive-path controls before inferring a
  performance cause from paired medians.
- Runtime CPU dispatch counters end before the executor epilogue. A spare
  dispatch slot does not prove physical CPU headroom; measure full task lifetime
  and caller runnable waiting before inferring a scheduling cause.
- Record TBB's detected default concurrency and active global limit when sizing
  workers. Arena capacity is an upper bound; measure actual enqueued-task
  concurrency. Do not change process-wide TBB controls to force a library's
  requested worker count.
- Draw benchmark charts only from complete `benchmarks/tpch/suite.py` output.
  Never render one from placeholder or invented numbers, even to check a
  layout: a picture of made-up results was once passed on as a measurement. Use
  a real results directory, or assert on the SVG text in a test. Published
  TPC-H sweeps run from a clean checkout with `--max-background-cpus`, so
  `suite.json` shows the machine was quiet.
- Keep benchmark result files off `main` and off code branches. Commit a
  sweep's whole output directory to the orphan `benchmark-data` branch, and
  draw charts from a checkout of it at `build/benchmark-data`.
- Prioritize measured throughput, CPU use, memory and latency. Code size is a
  diagnostic, not an independent acceptance gate.

## Maintainer research and release qualification notes

These rules apply to maintainer release qualification and long-running research
studies on dedicated hosts. Outside contributors opening feature or fix PRs
only need the sections above.

- Use fresh regular-file copies at a fixed launch path for timing. Preserve
  exact binaries and hashes. Preserve executable permissions when copying a
  control; a matching byte hash alone does not make it runnable.
  Never build, profile or transfer during unprofiled
  measurements. Native timings use -O2; -O3 package tests do not prove Python speed.
- Keep both original and matched Acero/page controls. Do not substitute a slower
  relinked control. Preserve original Q512/R1024 retained-result boundary cases;
  Q511 and varied arrivals are diagnostics, not replacement gates.
  Verify actual Parquet page encodings before labeling benchmark controls.
- Do not integrate staged scheduler, working-grant, input-view, selected-add,
  mask or completion changes merely because a later diagnostic reverses a loss.
  Consult the research index and requalify the complete candidate.
- Treat any intermittent Acero-control crash as unresolved unless root-caused;
  later passing probes do not establish a fix.
- Installed-package qualification must verify actual loaded TBB/Arrow libraries.
  Wheel runners must capture actual XML, build flags and failed images outside
  disposable containers before teardown. Retire duplicate passing images only
  after the complete host set passes and its canonical payloads verify. Update
  container-owned receipts by atomic replacement in the host-writable directory.
  On macOS pass DYLD variables through uv's env-file; retain private codec
  force-loading and the dynamically loaded exception catch checks.
  Keep loader diagnostics in check phases with explicit output contracts.
  Timing validation requires quiet stderr and rejects expected dyld logging.
- Keep RTTI enabled in optional LLVM C++ adapters and their LLVM dependency.
  On Apple, test a host's standard exception catch after real JIT compilation;
  engine-specific catches alone missed the no-RTTI adapter's exception failure.
- Sanitizer sidecars must use the qualified sanitizer compiler, runtime and
  instrumented archives together. Keep the native and sanitizer toolchains
  separate; a partially instrumented Apple sidecar failed in unchanged footer code.
- Give object-inspection commands an explicit disposable output: `objcopy
  --dump-section` can rewrite its input if no output object is named.
- Retain raw commands, source revisions, measured binaries, inputs, failures and
  manifests in one verified compressed evidence bundle. Do not archive rebuildable
  build intermediates or whole virtual environments. The shared runner rejects
  directory captures containing CMake/Ninja build markers or `pyvenv.cfg`;
  select required build flags and images explicitly. After freezing, remove
  duplicate unpacked build output and transport archives. Generated environments and compiler
  intermediates are disposable; preserve source, frozen evidence and active
  toolchains. Keeping evidence does not require keeping runnable historical builds.
- Frozen research artifacts may share hardlinks after byte-for-byte
  deduplication. Never edit or relink them in place; restore or copy them into
  the active workspace first. Content hashes and executable permissions remain
  authoritative; frozen-file modification times may have been consolidated.
- After installed-package evidence is frozen and verified, remove the experiment's
  temporary SDK build trees and environments. Keep its active native/sanitizer
  configurations and the shared ccache; SDKs and wheels recover from the capsule.
- Use `scripts/experiment.py` and readable TOML recipes for new research drivers;
  see `docs/experiments.md`. Keep host paths in ignored local configuration.
  Start caller/collection latency investigations with query-only traces. Capture
  full task events only when the unresolved question needs them: the writer
  study measured substantial observer overhead and much larger evidence files.
  Retain an unrecorded control and compare phases of the same slow caller.
  Use `qualify` when a recipe needs build followed by check; the runner waits
  for a successful build before starting checks. A yielded build handle is
  still live and cannot justify a separate qualification or timing claim.
  Use the same `--paths` build directory for measurement and archive commands;
  its workspace lock prevents runner-owned maintenance from overlapping timing.
  Confirm direct build, profiler and transfer handles have actually finished
  before measuring; a polling timeout does not establish completion.
  Write diagnostic C++ as source files, rather than generating it inside Python
  drivers. Extend the shared runner when an actual experiment needs more support.
  Reuse `scripts/cpu_profile.py` for exported macOS CPU samples and `pprof` for
  Linux profiles; keep reusable analysis out of local throwaway drivers.
- Sync remote research tools as a complete source bundle. Select managed files
  from scripts, tool/Python tests and experiment sources with `git ls-files`,
  then use the shared freeze/restore commands. Include imported case files and
  helper modules in the same bundle. Keep generated caches, environments and
  builds out. Run tool checks through a recipe with the host configuration so
  child commands inherit the qualified PATH.
  For a stdlib-only tools bundle, run
  `uv run --no-project --python <interpreter> python ...`
  with the qualified interpreter to avoid creating another bundle environment.
- Stage transferred capsules in an experiment-named directory. The shared
  workspace can contain unrelated capsules with the same basename; retire only
  exact task-owned paths after verifying their canonical copies.

Development entry points: `cmake --preset dev`, `cmake --build --preset dev`,
`ctest --preset dev`, and `QUIXOTE_TEST_PARQUET=1 uv run --no-sync pytest` for
the standard Parquet-enabled Python package. Full package
qualification and local dependency setup are in `docs/development.md`.
