---
type: Explanation
title: "Quixote Slice 1 Implementation Plan"
description: "Plan the first working query engine path and its single-context execution."
generated: { by: claude-code/claude-fable-5-2, at: "2026-12-04T19:01:17Z" }
---

# Quixote Slice 1 Implementation Plan

> **For agentic workers:** Use `superpowers:executing-plans` inline. The user has
> chosen inline work; do not delegate. Checkboxes record observed results, not
> intentions. Follow the repository commit policy; this plan does not authorize
> publication or upstream messages.

**Goal:** Deliver an installable C++ library and Python package that execute
nullable int64/boolean in-memory queries, preserve Arrow interchange, and satisfy
the reviewed memory, streaming, failure and cancellation contracts.

**Architecture:** Own the query plan, execution contexts and working buffers.
Use a plain CPU pool and bounded I/O facility, with exceptions caught at task
boundaries. Keep Arrow C interchange in a separate target using private nanoarrow;
the core does not link Arrow, Parquet, Python or TBB.

**Tech stack:** C++20, C11, CMake/Ninja, uv, nanobind, scikit-build-core, CTest and
pytest. Produce PIC static archives and a local CPython wheel.

**Spec:** [Engine design](engine.md).
Approved baseline: `cccf90e81af5afbf3d5153cb351e2480984594ecb3ba4de99851f402cebb28ab`.
The accompanying small amendment distinguishes Python budget errors from physical
allocation failure. The planning record
preserves both hashes and dependency evidence. Prepared 2026-10-16; tasks 1–4 are implemented and qualified on Linux.
Tasks 5–8 remain open; see the development status for evidence.


## Pinned decisions

| Decision | Slice 1 choice |
| --- | --- |
| New local repository | `<quixote-repository>`; this path was unused at planning time |
| Working names | Repository/distribution `quixote`, Python `quixote`, C++ namespace `quixote`, CMake package `Quixote` |
| Initial version | `0.1.0.dev0`; local development name, with no claim of registry availability |
| Initial branch | `feature/slice1`; create the local repository during task 1, without a remote |
| License | MIT; code taken from Apache projects stays Apache-2.0, with upstream licenses, notices and file provenance preserved |
| Toolchain | Existing host GCC 15.2.0/libstdc++, glibc 2.43, CMake 4.2.3, Ninja 1.13.2, uv 0.13.0; CPython 3.14.4, regular GIL build |
| Sanitizers | GCC 15.2 ASan/UBSan; installed Clang 21.1.8 lacks compiler-rt |
| Portability claim | Local Linux development artifacts only; no manylinux, abi3, free-threaded Python or cross-libstdc++ ABI claim |
| Failure API | One exported `EngineError` with seven codes; Python budget error is `ResourceLimitError(MemoryError)`, physical `std::bad_alloc` remains plain `MemoryError` |
| First scheduling policy | One resumable pipeline context per query; round-robin among admitted runnable queries; multiple queries can execute concurrently |

The one-context choice bounds ordering and scratch complexity in the first
working path. `cpu_threads=N` remains a maximum, not a promise that a single
query uses N cores. Parallel contexts within one query are slice 2 work, measured
against the existing Acero controls. Do not insert worker-indexed state now.

Dependency versions are fixed, not floating minimums:

| Dependency | Version | Use |
| --- | --- | --- |
| Apache Arrow nanoarrow | **0.9.0** | Private C schema/view/validation code; IPC/device/testing extensions excluded |
| nanobind | **3.1.0** | Python binding, linked mode with private static support |
| scikit-build-core | **1.1.1** | CMake wheel backend |
| pytest | **9.1.1** | Python behavior and integration tests |
| PyArrow | **26.0.0** | Optional interchange test consumer/producer |
| Polars | **2.0.0** | Optional interchange test consumer/producer |
| Arrow C++ adapter reference | **9b34c4a6a8856212b885f6a1e934795af04f3192** | Existing research prefix; separately report its preserved research patch |

The nanoarrow release archive SHA-256 is
`801200a0e95e869d5c4bdeb5b535dba58551482bb782b7dc8bd599c8b6e8cacf`;
nanobind sdist is `6661e3dc1434d78781ccf7913442d90361dab395c3424efadb63bbb6ddea7ea3`;
scikit-build-core sdist is `e347a59193c878ac56a363e57506938652a6dd8c965790cb1cbc6bc7e8d5abad`.
All three downloaded archives match those hashes. Sources and wheel hashes are
in dependencies.json.
These are selected versions, not a completed compatibility qualification.

Use scikit-build-core instead of a custom Hatch build hook: this project already
needs CMake for its public native artifacts, and nanobind documents this backend.
Exact build requirements also belong in the uv `dev` group. Generate `uv.lock`
in task 1 and use it for build dependencies and the optional `interop` group.
Python package runtime dependencies remain empty. Do not resolve packages during
CMake configure. Preserve archive hashes and the resolved lock alongside results.

## Global constraints

- Build outside Apache Arrow. Preserve the research worktree, pins, patched
  controls, raw results and probe binary. No new engine implementation in this
  research workspace; keep this plan and its evidence here.
- C++20 initially; no mandatory oneTBB or libarrow. Keep public C++ types separate
  from Arrow's object model. Do not vendor Status/Result or propagation macros.
- Private bit helpers come only from the clean Arrow pin, with source hashes,
  license and selected tests. Port only helpers required by implemented kernels.
- Runtime/Session defaults for examples: CPU=1, I/O=1, R=512 MiB, Q=128 MiB.
  Positive values are required; reject malformed sizes and zero capacities.
- R governs admission. A is active reservations; H is held engine allocations.
  Streaming transfers output charges to H; H+A may exceed R. Collect must fit Q.
  External imported buffers are reported separately, without inventing capacities.
- Per-execution Q overrides the Session default. Oldest-fitting admission permits
  smaller requests to bypass an infeasible head; no starvation guarantee for a
  large queued request under continuous small arrivals.
- Catch every task/C boundary; preserve first failure, drain accepted work, never
  resume a failed context. Deallocation/destructors/release callbacks never throw.
- Native code owns query execution. Python builds plans and consumes results;
  it does not dispatch vector work. Poll Python signals at most every 50 ms while
  waiting, subject to OS scheduling and uninterruptible external callbacks.
- Unsupported types/operators fail explicitly. No Parquet, TBB, group-by, writer,
  SQL, joins, spilling, JIT or new SIMD work in slice 1.
- Keep generated artifacts in the new repo's ignored `build/`, `prefix/`, `dist/`
  and `.venv/`. No system installation or per-repo hook installation.

## Review focus

1. A caller retains every streamed batch: the next pull completes, H accounts for
   complete allocations once, and all batches survive close (tasks 2, 5, 7).
2. Cancellation/error races with readiness: no duplicate resume, missed wakeup,
   replaced first error or premature free (tasks 3, 4, 7).
3. Imported arrays have offsets, nulls, aliases or short tails: values, ordering,
   supported metadata and release ownership remain correct (tasks 4, 5, 7).
4. A Python producer needs the GIL while the caller drains: it can finish, and
   Ctrl-C preserves the original Python exception (tasks 6, 7).
5. Consumers link installed static archives into another module: exception catches
   and C ownership work without build-tree dependencies (tasks 1, 8).

## Targets and files

All following paths are relative to the new repository. Public headers live in
`include/quixote/`; private headers stay under `src/`. Install only public
headers. `quixote_*` names are build targets; export stable aliases as below.

| Build target / exported alias | Contents and dependencies |
| --- | --- |
| `quixote_thread_pool` / `Quixote::thread_pool` | STATIC; private executor interface and fixed pool; Threads only |
| `quixote_core` / `Quixote::core` | STATIC; errors, allocation accounting, batch views, expressions, runtime, contexts; links thread_pool and Threads |
| `quixote_nanoarrow` | OBJECT; bundled C implementation, private `quixote_na_` symbol prefix; incorporated into interchange, not a separately required installed archive |
| `quixote_interchange` / `Quixote::interchange` | STATIC; C Data/C Stream ownership and schema mapping; links core and includes nanoarrow objects |
| `quixote_arrow` / `Quixote::arrow` | Optional STATIC adapter, `QUIXOTE_BUILD_ARROW_ADAPTER=ON`; links interchange and `Arrow::arrow_shared` |
| `_native` | Optional MODULE, `QUIXOTE_BUILD_PYTHON=ON`; links interchange/core and nanobind; installs under `quixote` |

All archives/objects are PIC. Use hidden default symbol visibility and explicitly
export the public C++ API, including EngineError RTTI/vtable. Do not give the
installed archives executable/build RPATHs. The wheel does not include quixote_arrow.
Declare eventual Parquet/TBB components in docs only; create no empty targets.

| Files | Responsibility |
| --- | --- |
| `CMakeLists.txt`, `CMakePresets.json`, `cmake/QuixoteConfig.cmake.in` | Targets, developer/sanitizer/adapter presets, relocatable installation |
| `pyproject.toml`, `uv.lock`, `.python-version` | Exact Python build/test environment and wheel |
| `include/quixote/{export,error,batch,expression,query,runtime,interchange,arrow,c_abi}.h` | Public API, ownership handles and canonical C ABI declarations |
| `src/{error,memory,batch,expression,query,runtime}.cc` and matching private headers | Core implementation and query state |
| `src/{executor.h,thread_pool.cc,pipeline.h,pipeline.cc,kernels.cc}` | Narrow executor boundary, runnable state and numeric work |
| `src/interchange/{schema,array,stream}.cc` | C interchange; no scheduling policy in format adapters |
| `src/arrow/adapter.cc` | Optional official Arrow bridge |
| `python/quixote/{__init__.py,_expressions.py}` | Public Python names and small expression conveniences |
| `python/bindings/{module,query,interop}.cc` | Native bindings, exceptions, waits and GIL-aware producers |
| `third_party/nanoarrow/`, `src/vendor/arrow/`, `third_party/provenance.json` | Minimal private source subsets with notices and reproducible generation commands |
| `tests/native/*_test.cc`, `tests/c/stream_consumer.c`, `tests/python/test_*.py` | Behavioral tests through native/C/Python entry points |
| `tests/consumer/`, `tests/support/`, `scripts/qualify_install.py` | Installed consumers, deterministic producers/failing allocators, package qualification |
| `docs/{development,api,memory,provenance}.md`, `examples/in_memory.py` | Commands, semantics, budget limitations and runnable entry point |

## Interfaces to carry between tasks

Public declarations use the `quixote` namespace. Impl pointers can hide
layout; do not expose nanoarrow or private allocator types in installed headers.

- `enum class ErrorCode { Invalid, Type, ResourceLimit, Cancelled, IO, NotImplemented, Internal };`
  `EngineError(ErrorCode, std::string)`; `code() const noexcept` and
  `what() const noexcept`. Actual allocation failure remains `std::bad_alloc`.
- `Type { Int64, Boolean }`; `Field { name, type, nullable, metadata }` and
  `Schema { fields, metadata }`, with ordered string key/value metadata.
  `Batch` is an immutable shared handle, with `num_rows()` and `schema()`;
  underlying allocations remain separately owned, with no per-cell objects.
  `Table::FromBatches(Schema, std::vector<Batch>)` holds a reusable immutable input.
- `Expr Col(std::string)`, `Lit(int64_t)`, `Lit(bool)`; Expr methods
  `Add(Expr)`, `Less(Expr)`, `Equal(Expr)`, `Sum()`, `Count()`, `Alias(std::string)`.
  `CountRows()` is distinct. Add/Less/Sum accept int64; Equal requires matching
  int64 or boolean inputs; Count accepts either. No implicit casts.
- `RuntimeOptions { cpu_threads, io_threads, memory_limit }`;
  `Runtime::Make(RuntimeOptions) -> std::shared_ptr<Runtime>`;
  `Runtime::Close()` drains; `Runtime::stats() -> MemoryStats` reports
  `active_reserved_bytes`, `working_live_bytes`, `held_bytes`, and separately
  imported logical bytes. These are accounting observations, not RSS.
- `Session(std::shared_ptr<Runtime>, uint64_t query_memory_limit)`;
  `FromTable(Table) -> Query`; `FromSource(std::shared_ptr<BatchSource>) -> Query`;
  `Cancel() noexcept` requests stop; `Close()` drains this session only.
  `BatchSource::schema() const -> const Schema&` is cached;
  `Next() -> std::optional<Batch>` is blocking and serialized on I/O workers;
  `RequestCancel() noexcept` is nonblocking. External cancellation can be advisory.
- Query methods `Filter(Expr)`, `Select(std::vector<Expr>)` return a new Query;
  `Explain() -> std::string`; `Collect(ExecutionOptions={}) -> Table`;
  `Stream(ExecutionOptions={}) -> ResultStream`.
  `ExecutionOptions { std::optional<uint64_t> memory_limit }` overrides Q.
- `ResultStream` is move-only with `Next() -> std::optional<Batch>` and `Close()`.
  Internal `WaitFor(std::chrono::milliseconds) -> bool` reports result/error/EOF
  readiness without consuming it, for the Python timed-wait adapter. A stream
  has one consuming cursor. Close is idempotent; destructors perform nonthrowing
  cancellation/drain. Runtime/Session Close is also idempotent.
- `ImportArray(ArrowSchema*, ArrowArray*) -> Batch`,
  `ImportStream(ArrowArrayStream*) -> std::shared_ptr<BatchSource>`;
  successful import moves ownership and marks the input released; failure before
  transfer leaves ownership with the caller. No partial transfer on exception.
  `ExportArray(const Batch&, ArrowSchema*, ArrowArray*)`,
  `ExportStream(ResultStream, ArrowArrayStream*)` and
  `ExportTable(const Table&, ArrowArrayStream*)` create independent release owners.
- Private `Executor::Submit(std::function<void()>) -> bool` rejects without running
  or accepts exactly once; `capacity() const noexcept`, `Drain()` from an external
  thread. Submission allocation failure throws before acceptance. Query wrappers,
  not the executor, own first-error recording and settled-task accounting.

Bind before scheduling; `Explain()` never pulls a data batch. Bind stream queries
against their cached schema. Reuse table queries; a stream input is one-shot and
rejects a second execution, including execution through a copied Query.

## Harness and commands

Native tests are small CTest executables using a shared throwing `CHECK` helper
and a main that returns nonzero on failure. Do not use `assert` that disappears
under NDEBUG; do not add a second test-framework dependency. Labels are `core`,
`interop`, `consumer`; timeout liveness cases rather than hanging the runner.
Pytest groups are directories/files, with test dependencies in uv groups `dev`
(build tools/pytest) and `interop` (PyArrow/Polars). Every task first runs its
specific failing behavioral test, implements the smallest path, then reruns it.

Task 1 establishes these commands; later tasks use them unchanged:

```sh
uv lock
uv sync --locked --no-install-project --group dev --group interop
cmake --preset dev
cmake --build --preset dev
ctest --preset dev --output-on-failure
uv pip install --no-build-isolation --no-deps -e .
uv run --no-sync pytest tests/python
```

`dev` uses Ninja, GCC, RelWithDebInfo, BUILD_TESTING=ON and Python enabled;
`asan` uses GCC, Debug, ASan+UBSan and Python disabled; `arrow` uses the local
Arrow prefix via a developer environment variable, never a committed host path.
`QUIXOTE_BUILD_ARROW_ADAPTER` defaults OFF. `QUIXOTE_BUILD_PYTHON` defaults OFF for standalone
CMake and ON for wheel builds. Build/test presets must share their binary directory.
In CMake use the venv interpreter and its `python -m nanobind --cmake_dir`;
scikit-build-core supplies the wheel build's interpreter. No auto-download of CMake.

## Task 1: Installable foundation and exported errors

**Files:** Create build/packaging files above, `include/quixote/{export,error}.h`,
`src/error.cc`, `python/bindings/module.cc`, `python/quixote/__init__.py`,
`tests/support/check.h`, `tests/native/error_test.cc`,
`tests/consumer/{CMakeLists.txt,thrower.cc,catcher.cc}`, `LICENSE`, `NOTICE`,
`.gitignore`, `AGENTS.md`, `README.md`, `docs/development.md`.

**Interfaces:** Produces EngineError/ErrorCode, exported `Quixote::core`,
and an importable local Python wheel. No dummy query or success-returning stubs.

- [x] Verify the destination still does not exist; create the local repository on
  `feature/slice1`. Copy the approved design/plan into `docs/` with provenance,
  omitting private host information from any future public copy. Carry no-commit/
  publication rules into its AGENTS.md.
  and retain the task references. Do not install hooks or create a remote.
- [x] Write `error_test` and the typed-catch consumer before implementing errors:
  a hidden-visibility shared library linked to quixote_core throws ResourceLimit;
  the executable catches `const EngineError&`, checks code/message, then continues.
  A standard allocation failure remains catchable as `std::bad_alloc`.
- [x] Implement exported exceptions and the build targets needed now. Resolve uv
  dependencies at the exact pins, save the lock, and build the initial `_native`.
  Keep later targets absent until their task supplies real code.
- [x] Run `ctest --preset dev -R 'error|typed_catch' --output-on-failure`.
  Require successful typed catch through the shared library, not a symbol-only check.
  Build `uv build --wheel --no-build-isolation` and import the installed wheel in
  a fresh venv as an initial packaging check; it need not execute queries yet.

## Task 2: Budgeted allocations and exported ownership

**Files:** Create `src/{memory.h,memory.cc,batch.h,batch.cc}`,
`include/quixote/batch.h`, `tests/native/memory_test.cc`,
`tests/support/failing_resource.h`.

**Interfaces:** Produces private `MemoryLedger`, `QueryBudget`, `Allocation`,
`BudgetResource : std::pmr::memory_resource`, Batch/Table and MemoryStats.
`Allocation::Export()` reclassifies exactly once; its final deleter updates the
ledger without accessing destroyed Session/Runtime workers. External owners use
a separate imported category. `QueryBudget` owns reservation and current usage.

- [x] Write tests using a real `std::pmr::vector<int64_t>` and owned output buffers:
  exceeding Q throws EngineError(ResourceLimit), returns provisional charges on
  upstream allocation failure, and leaves previously allocated values intact.
  A controlled upstream memory_resource failure must propagate `std::bad_alloc`.
- [x] Test a 4096-byte allocation exposed through two overlapping slices: export
  adds 4096 to H once; releasing either alias alone does not subtract it; the
  final release does, including after runtime-owner destruction. Mixed owned and
  external buffers must not count imported logical bytes as owned capacity.
- [x] Implement aligned allocation, overflow-checked sizes and exception-safe
  reservation rollback. Use independent shared allocation/ledger owners, move-only
  writable buffers and immutable Batch handles. Mutable scratch must be copied
  before export; independent immutable allocations may transfer directly.
- [x] Route execution containers through BudgetResource. Plan/schema metadata and
  imported producer allocations need explicit separate counters where they cannot
  be attributed to Q; document that boundary rather than hiding it in buffer peaks.
  Output data, execution scratch, queued batches and context containers are in Q.
- [x] Run `ctest --preset dev -R memory --output-on-failure`; repeat under the
  `asan` preset. Test byte accounting together with buffer contents/lifetime.

## Task 3: Admission, pool execution and cancellation

**Files:** Create `include/quixote/runtime.h`,
`src/{executor.h,thread_pool.cc,runtime.h,runtime.cc}`,
`tests/native/{executor,runtime}_test.cc`, `tests/support/controlled_source.h`.

**Interfaces:** Produces Runtime, Session lifetime state, the private Executor
contract and `QueryState` with first exception, cancellation, accepted-task count,
admission wait and reservation. Task completion is explicit even on cancellation.

- [x] Write admission tests with R=512 MiB: H=256 MiB plus Q=384 MiB fails promptly;
  active reservation 384 MiB plus waiting Q=256 MiB lets Q=64 MiB bypass it;
  handoff raising H makes an already queued request fail. Release H on another
  thread, retry and observe a real admitted task finish. No wall-clock sleeps
  for ordering: use barriers/latches and bounded subprocess timeouts for liveness.
- [x] Write pool tests with N=1 and N=2 using the actual executor: accepted tasks
  settle once, no more than N CPU bodies execute simultaneously, queued cancellation
  still settles completion, rejection never runs the task, and callers do not run work.
- [x] Implement saturated admission arithmetic, oldest-fitting selection, round-robin
  runnable queues and a separately bounded I/O queue. A blocked input/output
  context releases the CPU worker. A callback racing with suspension cannot lose
  its wakeup or enqueue a second invocation. Make task settlement RAII-based.
  Worker closures retain internal query/scheduler state, not a last public Runtime
  handle whose destructor would join the current worker; draining stays external.
- [x] Exercise first failure then another failure/cancellation while a callback is
  outstanding. Releasing that callback must allow drain; first exception survives.
  Session close cancels only its work; Runtime close drains all sessions and
  rejects new admission. Never hold admission locks while invoking foreign code.
- [x] Run `ctest --preset dev -R 'executor|runtime' --output-on-failure` and the
  same native tests under ASan/UBSan. Do not present sanitizer success as proof
  of cancellation ordering; the barrier-based behavior tests own that proof.

## Task 4: One complete native query path

**Files:** Create `include/quixote/{expression,query}.h`,
`src/{expression.cc,query.cc,pipeline.h,pipeline.cc,kernels.cc}`,
`tests/native/query_test.cc`, `tests/support/array_fixture.h`, `docs/api.md`.

**Interfaces:** Produces Expr, Query, BatchSource, ResultStream and Session query
entry points. Context state owns selection, partial reduction, current input and
scratch. One context is in at most one invocation; invoke up to 32K rows then yield.

- [x] Write literal C++ query oracles: x=[1,600,null,3], y=[10,20,30,null];
  filter x<512 then select x+y yields [11,null]; sum is 11, count(value)=1 and
  row count=2. Empty/all-null sum is null. INT64_MAX+1 yields INT64_MIN through
  unsigned arithmetic, without signed-overflow UB. Include zero/one/32767/32768/
  32769 rows, nullable booleans, unaligned exact-sized values and bitmap tails.
- [x] Implement binding and the selected kernels. A direct column projection keeps
  its field metadata; an alias keeps metadata and changes the name; a computed
  expression clears field metadata and derives nullability. Preserve table/schema
  metadata. Reject duplicate output names, unknown fields and mixed aggregate/
  nonaggregate selects; select of reductions returns a one-row table.
- [x] Copy only the required bit helpers from clean-pin
  `cpp/src/arrow/util/bit_util.h` into `src/vendor/arrow/bit_util.h`, with any
  required helper dependencies enumerated in `third_party/provenance.json`.
  Retain licenses and record edits; add no Status/Result dependency.
- [x] Implement one-slot output backpressure and blocking-source I/O completion.
  Plan/schema binding is cached before execution. No get_next during Explain.
  Full queue suspends; a pull exports the batch charge then resumes production.
  Collect uses the same kernels with a collecting sink that retains charges in Q.
  It cannot call the external export path to evade its output budget.
- [x] Test a paused source and a full sink with one CPU worker while a second
  query completes; repeated table executions agree, while a second one-shot
  source execution fails. A throwing invocation is not called again, even if a
  late readiness notification arrives; previously emitted batches remain valid.
  On failure discard undelivered output and surface the first error on the next
  pull. EOF/close releases the reservation after drain, with held owners intact.
- [x] Run `ctest --preset dev -R query --output-on-failure`, plus ASan/UBSan.
  Use small literal oracles and release counters from independent fixture owners,
  not an expected result computed by the engine's kernels.

## Task 5: C Data and C Stream interoperability

**Files:** Create `include/quixote/{c_abi,interchange}.h`,
`src/interchange/{schema,array,stream}.cc`, `third_party/nanoarrow/`,
`third_party/provenance.json`, `tests/native/interchange_test.cc`,
`tests/c/stream_consumer.c`, `tests/support/c_producer.{h,cc}`.

**Interfaces:** Produces ImportArray/ImportStream/ExportArray/ExportStream/ExportTable.
The core BatchSource abstraction knows no C structs. Exported release state holds
allocations independently of the stream/runtime. The C consumer itself compiles as C.

- [x] Write native/C tests for nonzero array offsets, unknown null count, boolean
  bit offsets, empty input, multi-batch streams, supported metadata, sliced aliased
  input, and unsupported nested/dictionary/extension types. Check invalid input
  ownership on rejected import and exactly-once release after a successful move.
- [x] Generate the minimal nanoarrow bundle from the verified release archive using
  its `ci/scripts/bundle.py --output-dir <vendor-dir> --symbol-namespace quixote_na_`.
  Omit every `--with-*` flag. Preserve the generator command, release hash and
  licenses. Include canonical C Data/C Stream guards in the public ABI header;
  keep nanoarrow implementation headers and symbols private.
- [x] Use ArrowSchemaViewInit/ArrowArrayViewInitFromSchema/SetArray/Validate to
  interpret the supported subset. Honor offsets and nullability without assuming
  padding. This validates structure, not arbitrary inaccessible producer pointers.
  Use native immutable owners, materializing incompatible/mutable buffers.
  Accept a record-batch root struct with flat int64/boolean children, or a single
  primitive array as a one-column batch (use its schema name, or `value` if empty).
- [x] Export through bounded stream state. Catch all errors, map errno, null the
  output release pointer on failure, and retain last-error text until the next
  callback. A fixed fallback message requires no allocation. get_last_error and
  release keep their pointer/void signatures; cleanup does not throw.
- [x] In the C consumer, request schema/data, verify literal values and EOF, retain
  an array past stream release, then release it. Exercise malformed producer input
  and failed diagnostic allocation; require errno/text and usable prior output.
- [x] Run `ctest --preset dev -R 'interchange|c_stream' --output-on-failure` and
  ASan/UBSan. Build the C consumer with no Arrow library on its link line.

## Task 6: Python plans, capsules and interruptible waits

**Files:** Extend `python/bindings/module.cc`; create
`python/bindings/{query,interop}.cc`, `python/quixote/_expressions.py`,
`tests/python/{test_query,test_capsules,test_errors}.py`,
`tests/support/python_test_bindings.cc`, `examples/in_memory.py`.

**Interfaces:** Produces Python Runtime/Session/col/lit/count_rows, Expr methods
and operators, Query.filter/select/explain/collect/stream, Result and Stream.
Mirror native names in snake_case. Parse integer bytes or integer `KiB`/`MiB`/`GiB`
strings with checked multiplication; no float or ambiguous decimal-unit coercion.

- [x] Write the Python version of task 4's literal query and error oracles using
  PyArrow arrays. For budget exhaustion assert both
  `isinstance(exc, qe.ResourceLimitError)` and `isinstance(exc, MemoryError)`;
  physical allocation failure must be plain MemoryError, not ResourceLimitError.
- [x] Bind the native plan; Python conveniences only construct Expr objects.
  `from_arrow` accepts `__arrow_c_array__` and `__arrow_c_stream__`. Own capsule
  transfer exactly once, reject unsupported requested schemas, and preserve the
  original owner until release. Stream export transfers its single cursor;
  collected results may export independent readers over the same allocations.
- [x] Make `collect()` and `Stream.__next__` release the GIL while waiting in
  intervals <=50 ms. Reacquire for PyErr_CheckSignals; on failure preserve the
  Python exception, request cancellation, drain without the GIL, restore it.
  Python-backed producer get_next/release and Python-owned destruction explicitly
  acquire the GIL on the I/O/adapter path. Native CPU kernels never acquire it.
- [x] Register the seven-code translator once. Use a ResourceLimitError subclass
  and CancelledError(RuntimeError). Preserve native bad_alloc and Python-origin
  errors instead of relabeling them Internal. Nonthrowing error fallbacks apply
  even when message allocation fails.
- [x] Build a separate test-only extension exposing the upstream failing allocator
  from task 2, so Python tests drive real budgeted allocation and boundary error
  conversion. Do not add test knobs to the shipped module or mock the translator.
- [x] Rebuild the editable extension, then run
  `uv run --no-sync pytest tests/python/test_query.py tests/python/test_capsules.py tests/python/test_errors.py`.
  Execute the example and compare its actual Arrow values, not printed plan text.

## Task 7: Retention, cancellation and concurrent lifecycle qualification

**Files:** Create `tests/python/{test_retention,test_cancellation,test_lifecycle}.py`,
`tests/support/python_producer.cc`, `tests/native/lifecycle_test.cc`, `docs/memory.md`;
extend `tests/support/python_test_bindings.cc`; modify production paths from
tasks 2–6 only where failing tests identify a missing contract.

**Interfaces:** No new production API. A separately built test extension exposes
controlled external C producers and an upstream failing allocator; it does not
replace the real executor, admission code, PMR containers, sinks or query kernels.

- [x] With N=1, I/O=1, Q=2 MiB and R=4 MiB, compute x+1 over 1,048,576 int64
  rows delivered in 32K batches. A Python list and a separate PyArrow
  `RecordBatchReader.from_stream(...).read_all()` run each retain 8 MiB of output.
  Check all values and order, working usage <=Q, H>R, completion under a subprocess
  timeout, and valid values after stream/Session/Runtime close. Repeat with
  `polars.from_arrow(stream)` using the pinned consumer version.
- [x] Contrast Collect on that input: it raises ResourceLimitError at Q. Exercise
  aliases, sliced outputs, staggered release, a slow consumer, early close and
  failure after several successful pulls. After final result release, H returns
  to its baseline; no retained allocation is counted twice.
- [x] For SIGINT, a subprocess signals readiness from a producer callback, then
  main-thread collect/next waits. Send real SIGINT from the parent, permit the
  pending producer operation to settle, and require KeyboardInterrupt plus owner
  release before exit. No timing-based guess that the query has started.
- [x] Separately cancel a background Python query through Session.cancel while
  its producer needs the GIL; require CancelledError and successful drain. Race
  cancellation with completion/failure using explicit barriers; retain the first
  failure. Show a second Session on the same Runtime can still execute.
- [x] Test H-blocked immediate failure and caller-controlled retry after another
  thread releases output. Record rejected Q/H/R. Exercise a queued request made
  infeasible at handoff and a smaller fitting request passing the queue head.
- [x] Run `ctest --preset dev -R lifecycle --output-on-failure` and
  `uv run --no-sync pytest tests/python/test_retention.py tests/python/test_cancellation.py tests/python/test_lifecycle.py`.
  Run native lifetime paths under ASan/UBSan; report any unsupported sanitizer
  configuration plainly instead of calling it passed.

## Task 8: Official Arrow adapter and installed consumer qualification

**Files:** Create `include/quixote/arrow.h`, `src/arrow/adapter.cc`,
`tests/native/arrow_adapter_test.cc`, `tests/consumer/{query.cc,arrow_query.cc}`,
`scripts/qualify_install.py`, `tests/python/test_installed.py`,
`docs/{provenance,development}.md`; complete CMake export/install configuration.

**Interfaces:** `FromArrow(const std::shared_ptr<arrow::RecordBatch>&) -> Batch`;
`FromArrow(std::shared_ptr<arrow::RecordBatchReader>) -> std::shared_ptr<BatchSource>`;
`ToArrow(const Batch&) -> std::shared_ptr<arrow::RecordBatch>`;
`ToArrow(ResultStream) -> std::shared_ptr<arrow::RecordBatchReader>`.
Use official bridge functions; these public adapter calls throw EngineError.
When official reader callbacks require Arrow Status, translate only there.

- [x] Write an Arrow adapter query round trip against the pinned research prefix:
  consume nullable input, execute filter/project, read output through an official
  RecordBatchReader, and retain an Arrow batch after engine teardown. Keep this
  C++ process separate from PyArrow's bundled libarrow version.
- [x] Implement the thin bridge and declared target dependencies. No new buffer
  copies solely to satisfy the optional adapter; do not carry Arrow types into core.
- [x] Run `cmake --preset arrow`, build and
  `ctest --preset arrow -R arrow_adapter --output-on-failure`.
  Install with `cmake --install build/dev --prefix prefix/slice1`, then copy the
  prefix to a fresh build-local directory. Configure tests/consumer with only
  that prefix and declared system dependencies; execute query and typed catch.
  Separately install `build/arrow` into `prefix/slice1-arrow`, relocate it, and
  build/run `arrow_query` with that prefix plus the explicitly supplied Arrow SDK.
  The installed adapter target must discover its declared Arrow dependency.
- [x] Build an sdist and wheel with the locked build environment. Rebuild a wheel
  from the sdist in a fresh directory to prove vendored sources are included.
  Install the wheel plus pinned test dependencies into an isolated uv venv; run
  pytest against the installed package outside the source tree with PYTHONPATH
  cleared. Qualify import, Runtime creation/close and invalid-budget errors in a
  no-PyArrow environment separately from query interop.
- [x] Inspect actual ELF dependencies and installed link interfaces, and execute
  fresh-process imports with engine/PyArrow/Polars in both load orders. Require
  correct query values and teardown, not just successful import. Core/wheel must
  not resolve libarrow/libparquet/libtbb; the optional adapter declares libarrow.
- [x] Record commands, compiler/runtime versions, source/lock/archive/binary hashes,
  raw test logs and limitations. No performance win is claimed in this slice.
  Native macOS typed-catch/query qualification remains required before an Apple
  artifact is advertised; Linux compilation is not that qualification.

## Completion and next work

Slice 1 is complete when the public example, all native/C/Python behavior tests,
retaining consumers, signal tests, optional official Arrow adapter and installed
consumers pass with recorded provenance. A pending or blocked check remains open.
Review the actual diff for accidental dependencies and keep test-only fault
controls out of installed artifacts. Preserve the complete CTest/pytest logs;
do not add assertions over spec text or source spelling.

The plan stops here. Slice 2 adds the scheduled Parquet path, parallel contexts
where evidence supports them, and the optional TBB backend. Benchmark against
tuned Acero and checkpoint20 inside Acero under the existing protocol. A miss
guides engine improvements; it does not change the chosen independent project.
