---
type: Explanation
title: "Optional TBB executor"
description: "Plan an optional TBB executor for the second engine slice."
generated: { by: codex/gpt-6.1-terra, at: "2026-12-19T08:30:48Z" }
---

# Optional TBB executor

Implementation scope 2026-10-18. This executes the approved
slice 2 design; parallel contexts and Parquet scheduling remain subsequent tasks.

## Decisions

- `Runtime::Make` continues to create the plain CPU pool and fixed I/O pool.
  `MakeTbbRuntime(RuntimeOptions)` in `<quixote/tbb.h>` replaces only the CPU
  executor. The private runtime factory validates options before constructing
  an owned `Executor` through a factory function; query
  admission, memory accounting, cancellation and I/O policies stay in core.
- `QUIXOTE_BUILD_TBB=OFF` by default. Enabling it builds the PIC static target
  `Quixote::tbb`, linking shared `TBB::tbb` and `Quixote::core`. Installed consumers
  request `find_package(Quixote CONFIG REQUIRED COMPONENTS tbb)`. The separate
  export must not make core consumers discover or load TBB.
- Python selects `Runtime(cpu_executor="thread_pool" | "tbb")`. Unknown names
  raise `ValueError`; selecting TBB in a build without it raises
  `NotImplementedError`. The default wheel has no TBB dependency. A TBB wheel
  initially requires the caller to provide the shared library; bundling is not
  part of this task.
- Build against oneTBB 2023.1 or newer. Qualification uses the existing clean
  pin `3046c8b0c29df995980003ea24f4d78c80ec0c8d` (interface 12190). Before creating
  an arena, require the loaded interface to be at least the build interface and
  have the same interface major. Report the loaded runtime version on failure.
  A different compatible binary is supported; no byte-identity restriction.
- Use stable `task_arena(N, 0)` and `enqueue` only: no caller execution, preview
  leave policy, process-wide TBB controls or scheduler-owned admission policy.
  Capacity is N executing bodies; at most 2N accepted bodies can be outstanding.
  This permits a finishing invocation to submit its successor before its own
  closure is destroyed, matching the pool's N workers plus N queued slots.
- Drain/close are external-thread operations. Close rejects new submissions and
  waits for all accepted bodies and their captures to settle. Query wrappers
  already catch errors and preserve the first exception. Escaping those wrappers
  remains a programming error, as with the plain executor.
- Metadata reports engine-owned storage only; TBB worker stacks, arena internals
  and process-wide scheduler allocations are not query-budget allocations.

## Focused DuckDB comparison

Read-only source study at clean pin
`87ef6e10b6f7b1325e9c66154feb54b06c2445ba` informs the next engine work:

- `src/parallel/pipeline.cpp`, `PipelineTask::ExecuteTask`: a suspended task keeps
  its `PipelineExecutor`. `pipeline_executor.cpp` constructs local operator state
  and reusable intermediate chunks with that executor. Quixote should keep
  scratch and continuation state with a context, not with an OS worker.
- `PipelineExecutor::Execute(max_chunks)` runs a local operator pipeline before
  returning. Partial task yielding is configurable and defaults off
  (`src/common/settings.json`, `scheduler_process_partial`); it is not evidence
  for choosing a universal morsel size. Quixote must measure throughput and
  concurrent-query latency together.
- `extension/parquet/parquet_reader.cpp`, `ProcessFilters` and `Process`, separates
  asynchronous payload acquisition from CPU decoding and processes selected
  columns within a task. This reinforces a scheduled source boundary for Parquet
  instead of nested, independently scheduled column work.
- `src/parallel/task_scheduler_queue.cpp` uses a shared concurrent queue and
  producer rotation. The useful lesson is task granularity, state reuse and
  bounded work; this source does not establish a TBB advantage.

These are architectural observations, not a measured speedup in Quixote. Keep
both executors so later profiles can distinguish scheduling cost from data-path
cost. The detailed earlier study remains in the research workspace's
`notes/duckdb-architecture.md`.

## Implementation and acceptance

1. Add behavioral tests first. Reuse executor/runtime/query/lifecycle tests with
   a test-only factory selecting the real backend. Verify N=1/N>1, bounded
   acceptance, worker identity, external drain, successor submission and capture
   destruction before drain returns.
2. Add the optional executor, private runtime factory and public component.
   Keep TBB headers out of core and public runtime headers.
3. Add explicit Python selection. Exercise real queries, retained output,
   resource-limit errors, concurrent cancellation and SIGINT with both backends.
4. Run ordinary and TBB CTest suites, pytest, and native ASan/UBSan. Install to a
   fresh local prefix and move it before building standalone CMake consumers.
   Verify core-only consumers without TBB discovery, and TBB consumers with it.
5. Build a wheel into a separate build directory, install outside the checkout,
   and exercise the public Python path. Record the actual loaded shared library,
   test a separately built compatible library preloaded by the host, and test
   Arrow/PyArrow coexistence in both load orders. Keep artifacts under ignored
   `build/`; preserve commands, results and source hashes in the research ledger.
6. Review the diff inline, update the development status. No speedup claim,
   commit, push or manual review is authorized by this plan.
