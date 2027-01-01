# Quixote

Independent Arrow-compatible C++20 query engine with a lean Python API.
The approved contracts are in [docs/design/engine.md](docs/design/engine.md).
Read the relevant experiment's notes before repeating it. Those of the studies up to
December 2026, with their recipes and patches, are in
[the last commit that has them](https://github.com/kenn-io/quixote/tree/5de82e242744310161cf0e729e93358dddb3fadc/benchmarks/experiments).
Measurements and
rejected attempts up to December 25, 2026 are in
[an old log](https://github.com/kenn-io/quixote/blob/9a5c7db2a1eafee3c9163cd1e1d5934cab4c6dd5/docs/development-progress.md),
each for the commit it names. Later ones are in the text of their pull requests.

`0.8.0` ships wheels for Linux, macOS and Windows, standalone C++20 SDKs for
Linux and macOS, a SQL frontend, the experimental language Sancho and an ADBC
1.1 driver. What is left to do is in the GitHub issues, and there is no other plan.
Begin with those labeled
[`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready):
each says what is wrong, how it was measured and what counts as done. Keep the
Python, C++, SQL and ADBC APIs, installed-artifact checks and the short user guide
in `docs/user/` current. Research checkpoints do not replace delivery.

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
- When the work of an issue is on `main`, try what the issue asks for, with its own
  examples, on a build of `main`. If it works, close the issue with a comment that says
  what works, what was left out, and where the documentation explains it. If something
  is missing, the issue stays open.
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
Keep existing site metadata and navigation. In `generated.by`, name who wrote
the last meaningful change; leave the `generated` line alone if that is the
same. Do not advance `generated.at` on edits (set it only when adding a new
page, since `kennlint` still requires the field). Leave the release bundle
README source and the hashed numeric Parquet fixture unchanged.

Stage new and edited pages, then run `scripts/check-frontmatter.sh` from the
repository root with Bash and Go 1.27.5. It checks the frontmatter format of
staged Markdown without building the engine. To run it as a local pre-commit
hook, call `scripts/check-frontmatter.sh || exit 1` from your existing shell
hook.

## Working rules

- Work inline. No delegation or stacked PRs unless requested.
- Put measured results and limitations in the text of the pull request, and work
  that is left in a GitHub issue. Do not keep a running log in the repository: it
  goes out of date, and open PRs that add to it conflict with one another.
- Keep `docs/user` short, task-oriented and written in plain language. Include
  runnable files from `examples/` rather than maintaining duplicate code blocks.
  Zensical generates the agent index and expanded Markdown from those same pages;
  do not add a separate agent guide or documentation generator. Check the strict
  build, installed examples and served human/agent entry points when they change.
- Do not edit `docs/user/changelog.md` in a feature or fix PR. The changelog of
  a release is written from the merged changes when the release is prepared;
  entries added by PRs open at the same time conflict with one another. The
  release bundle refuses a version without a section.
- Test what a SQL statement answers in `tests/sql`, as [its page](tests/sql/README.md)
  says. `tests/python` is for what a Python program relies on, and `tests/native`
  for what the rows of an answer cannot show.
- Do not add to the end of a file that other open PRs add to. Put new tests in
  the test file for their area, or in a new one such as
  `tests/sql/<area>/<behavior>.test`. Add an enumerator, a function or a line of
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
  Disposable GitHub Actions jobs use a 16 GiB build budget, 4 GiB minimum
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

- Groupings have four hash tables, each for the case where it is the fastest.
  `docs/design/group-index.md` says which and why. Another one for a case of its
  own is welcome if whole queries on Linux and Apple Silicon gain from it. Do not
  replace the linear lookup of the contexts for every grouping: two attempts
  slowed common queries down.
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
- No query may overflow the stack. A function that calls itself as deep as an
  expression or a plan nests calls `CheckStack` first, trees behind shared pointers
  link their nodes with `TreePtr`, and long lists become balanced trees. Code that
  builds a syntax tree node calls `SetNesting` once its parts are in place. See
  `src/stack_guard.h`. Clang needs far larger frames than GCC, so test with both.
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
- Qualify Linux CPU profiles with the
  [`allocation_cost` recipes](https://github.com/kenn-io/quixote/tree/5de82e242744310161cf0e729e93358dddb3fadc/benchmarks/experiments/allocation_cost): matching ELF
  symbols, per-thread timers and real worker registration. The old process
  timer failed CPU/sample balance across equal workers. Do not use its weights
  as a reliable cost split; preserve unprofiled performance evidence separately.
- For a formal acceptance series, follow
  [the maintainer rules](docs/maintainer-qualification.md#formal-acceptance-series).
  Keep adverse results; reduced task/allocation counts alone are not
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
- Follow [How we benchmark](docs/benchmarking.md) for every comparison with
  another engine, and say with each time whether it is a first run or a warm
  session. Draw benchmark charts only from complete output of the suites.
  Never render one from placeholder or invented numbers, even to check a
  layout: a picture of made-up results was once passed on as a measurement.
  Use a real results directory, or assert on the SVG text in a test.
- Take the time of another engine for a PR, commit, note or page only from
  `suite.py`, or a script that takes its settings from `benchmarks/engines.py`,
  and name those settings beside it.
- Do not type benchmark numbers into `README.md` or `docs/user`. Run
  `scripts/publish_benchmarks.py`, which checks the sweeps and writes the numbers
  between markers. It cannot check two things. Before a sweep is published, have
  another model argue what each engine's authors would suggest, try that, and keep
  the review with the results. And look into a surprising number before you
  publish it, above all when it favors Quixote.
- Keep benchmark result files off `main` and off code branches. Commit a
  sweep's whole output directory to the orphan `benchmark-data` branch, and
  draw charts from a checkout of it at `build/benchmark-data`.
- Prioritize measured throughput, CPU use, memory and latency. Code size is a
  diagnostic, not an independent acceptance gate.
- Real work counts more than TPC-H. A change that makes ClickBench, the NYC taxi
  trips or other real data faster may cost TPC-H 1 to 2%. Give the loss and the
  gain in the pull request. If the PR smoke reports a regression (3% in total, or
  8% and 100 ms in one query), ask the maintainer.
- Never hack a benchmark. The engine does not recognize the queries, names or data
  of one, and an entry uses no setting that a user would not get by default or from
  the guide. If a change helps only one benchmark query, show the same gain on other
  data first.
- Look for slow and missing parts on real data sets of different kinds, and not
  only in the benchmarks.

## Maintainer research and release qualification

Read [the qualification notes](docs/maintainer-qualification.md) before you
qualify a release, time a build, or run a long research study on a dedicated
host. They cover controls, evidence, sanitizers and installed packages. Feature
and fix PRs do not need them.

Development entry points: `cmake --preset dev`, `cmake --build --preset dev`,
`ctest --preset dev`, and `QUIXOTE_TEST_PARQUET=1 uv run --no-sync pytest` for
the standard Parquet-enabled Python package. Full package
qualification and local dependency setup are in `docs/development.md`.
