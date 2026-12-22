---
type: Reference
title: "Experiments"
description: "Run, trace, profile, archive, and replay benchmark experiments with TOML recipes."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-22T10:39:34Z" }
---

# Experiments

Run benchmark experiments with `uv run --no-sync python scripts/experiment.py`.
Recipes are tracked TOML files, while host paths and loader settings live in
ignored local TOML files. Start from
[paths.example.toml](../benchmarks/experiments/paths.example.toml). The runner
supports Linux and macOS and uses only Python's standard library. Frozen files
retain their bytes at each selected path, including hard-linked files from uv
environments, so restoration does not depend on original inodes.

| Tool | Purpose |
| --- | --- |
| `scripts/experiment.py` | Build, check, measure, report, freeze, restore and reclaim experiments |
| `scripts/cpu_profile.py` | Attribute native macOS CPU samples to functions, images and cores |
| `scripts/task_trace.py` | Replay lifetimes, thread CPU, context-worker transitions and read handoff blockers |
| `scripts/caller_trace.py` | Join native macOS caller states to deadlines and clock-calibrated query phases |
| `scripts/io_trace.py` | Count positional reads and unique file ranges from per-thread strace captures |
| `scripts/pidstat_report.py` | Summarize busy threads and sampled CPU/L3 placement from pidstat receipts |
| `scripts/workspace.py` | Report storage and enforce the build budget |

### Diagnostic helpers and workflows

For native CPU call-site attribution, pass `--caller-image UUID` to
`scripts/cpu_profile.py`. Each leaf sample is assigned once to its nearest
caller in that image, with absolute address, load-relative offset, and recorded
core. Distinct return addresses stay separate even within one function. The
report retains unattributed weight and unknown addresses. These are CPU samples,
not blocked time or proof that an outer wrapper owns a mutex.

The `leaf_sites` table preserves every sampled leaf instruction location, with
its binary UUID, raw address, load-relative offset, and core weights. Use those
locations to inspect inlined code in the matching binary. Unknown addresses stay
null, and recorded PCs are not rounded or rewritten. Function and caller
rankings remain bounded summaries, while the leaf table retains complete
coverage.

To replay observed positional reads, export their offsets and lengths with
`scripts/io_trace.py build/experiment/reads --requests build/experiment/requests.tsv`
through uv. Export preserves duplicates and order within each thread's file,
while order across threads is unknown. It rejects malformed captures, failed or
short reads, and existing output files. The
[bounded ring-read probe](../benchmarks/experiments/uring_reads/README.md) uses
this format to qualify actual Linux read completions before engine integration.

The [Linux CPU attribution workflow](../benchmarks/experiments/allocation_cost/README.md)
qualifies per-thread sampling and matching runtime symbols. Its busy/sleeping
calibration catches process-timer worker bias, and a profiling-only preload
registers workers without changing the engine image. Keep raw profiles and exact
library bytes, and separate sampled CPU from blocked wall time and performance
acceptance.

The [byte-transfer control](../benchmarks/experiments/read_copy/README.md) compares
ordinary reads with copies into the same query buffers. Both enabled modes hold
an unbudgeted fixture snapshot, so it measures a mechanism and cannot establish
a production memory improvement. Preserve its original and matched comparisons.

Use these tools for recurring work. Keep experiment commands in tracked TOML
recipes and host paths in ignored configuration. Extend the owning tool when an
analysis would otherwise require another local driver.

### Host paths and locking

All commands, including `freeze`, `verify`, `restore`, and `prune`, require the
host's `--paths` file. They coordinate through `.experiment.lock` in its
explicit `paths.build_directory`. Measurements hold an exclusive lock, while
builds, checks, replay, and archive operations hold shared locks. As a result, a
timing run waits for runner-owned maintenance, and maintenance waits for timing.

Use the same build directory for every command in a workspace. Commands outside
this runner, including direct builds, profilers, and transfers, still require
explicit coordination. Independent non-timing commands may overlap, while
operations on the same source or artifact must stay sequential. Keep one active
experiment workspace, normally `build/experiment`, and reuse qualified build
trees and the shared ccache.

If a check starts child tools by name, include their directories in the local
`[environment].PATH`. A `[paths]` entry substitutes explicit recipe arguments
and does not change how child processes find executables.

The installed owning probe separates `QUIXOTE_SOURCE` (benchmark frontend) from
`QUIXOTE_ENGINE_SOURCE` (private headers matching the SDK). Set both when
relinking an unchanged frontend against a newer engine. Its trace wrapper
creates private execution objects, and public header compatibility does not
qualify their layout. The
[alpha regression recipes](../benchmarks/experiments/alpha_regression/README.md)
pin the matching private pipeline header and run full CLI checks, including the
trace path, before timing. Preserve older source trees and control images.

The [stop-poll recipe](../benchmarks/experiments/stop-poll.toml) captures the
current Parquet cancellation diagnostic. It requires the original recorded
compile and link commands, source overlay, and qualified archives, recovered
from the experiment's evidence when needed. It is a sidecar experiment example,
not an independent build of the engine.

## Build and check

Write diagnostic C++ as a normal source file. A recipe's `[[build]]` or
`[[check]]` step specifies a name, `cwd`, and either an `argv` array or a `recipe`
JSON file containing a previously recorded `command` array. Optional `replace`
entries replace entire argv elements and must match; `append` adds arguments.
Arguments never pass through a shell unless the recipe explicitly invokes one.
Use ordinary CMake/Ninja commands for normal builds. Recorded recipes are useful
when a research control requires the exact qualified compiler and link order.

Every build step checks the existing workspace storage budget before launching.
Build or check steps can declare `reserve_bytes` to leave room for large output,
such as an allocation trace. The preflight subtracts that allowance from the
build budget and adds it to the minimum free space before launching the child.
This is a headroom check, not a filesystem quota or an archive-retention policy.
Recipes must retain ccache and the qualified compiler/flags; the runner does not
choose a toolchain or rebuild a private interface's dependent translation units.
Use separate recipes and records for native and sanitizer qualification.

```sh
uv run --no-sync python scripts/experiment.py build \
  benchmarks/experiments/stop-poll.toml --paths build/experiment/paths.toml \
  --output build/experiment/build-log
uv run --no-sync python scripts/experiment.py check \
  benchmarks/experiments/stop-poll.toml --paths build/experiment/paths.toml \
  --output build/experiment/check-log
```

Each step records argv, working directory, environment overrides, timestamps,
process PID, stdout, stderr and exit status. `$output` expands to this
invocation's absolute output directory, so a later check can read the preceding
step's receipt without naming an earlier run. Failures and timeouts retain their receipts.
Checks may require `expect_nonzero = true` plus a literal `stderr_contains` or
`stdout_contains` diagnostic for deliberate faults. This also supports pytest,
which reports test failures on stdout. Output directories must be new; existing
evidence is never overwritten.
Timeouts and interrupts first request termination, allowing up to five seconds
for tools such as Ninja to stop their separate job groups before forced exit.

For build followed by check, use one qualification command:

```sh
uv run --no-sync python scripts/experiment.py qualify \
  benchmarks/experiments/context_projection/qualify.toml \
  --paths build/experiment/paths.toml --output build/experiment/qualification
```

The runner waits for every build step to succeed before starting checks. It
holds the workspace maintenance lock across both phases, so measurements wait
for the complete qualification. Receipts live under `build/` and `check/` in
the new output directory; `$output` expands to the current phase's directory.
Failed builds retain their receipts and never start checks, even if older
executables remain available. Use separate recipes/configurations for native
and sanitizer qualification.

For a full sanitizer suite, use `ctest` instead of linking all targets at once:

```sh
uv run --no-sync python scripts/experiment.py ctest \
  benchmarks/experiments/read_continuation/all-sanitize.toml \
  --paths build/experiment/paths.toml --output build/experiment/sanitizers
```

`[ctest]` declares `directory`, a `build` argv prefix to which each target is
appended, and `reserve_bytes` for link headroom. `[ctest.targets]` maps each
target to its registered test names and must cover the real CTest registry
exactly once. A focused suite may set `ctest.include_regex`, in which case its
map must cover exactly the tests selected by CTest's `-R` filter. As with other
recipe strings, escape a literal dollar sign as `$$`. `[ctest.environment]`
applies to test launches.

Before each target, the runner checks source pins and storage, then builds,
checks, freezes, and prunes that executable before starting the next. The output
retains commands, storage observations, and image hashes and manifests for each
target. Reserve enough space for the largest link and its intermediates. Never
let the suite's aggregate binary size accumulate.

Verified image capsules stay available while the suite is incomplete. After all
targets pass, the runner retires ordinary test-image capsules, records their
hashes and sizes in `retired-images.json`, and writes `complete.json`. Set
`ctest.retain_images` to targets whose capsules must survive, such as
calibration executables. Keep measured binaries, controls, failures, SDKs, and
wheels in their evidence bundles. A failed build or test stops the sequence and
leaves its executable for diagnosis.

After reclaiming storage, repeat the same `ctest` command with `--resume` and
the same recipe, paths, and output. It rechecks input pins, registration, and
each completed build and test receipt and image capsule, then continues without
repeating completed tests. Completed evidence stays unchanged. Changed plans or
evidence, failed tests, and partially recorded targets require a fresh output
directory, and resume never overwrites them. Each attempt records its runner
revision separately so a runner update does not relabel earlier checks.
Successful suites cannot be resumed because their ordinary test-image capsules
are intentionally retired. Retained manifests identify those images without
making them recoverable.

The host's top-level `prefix` applies to measurement launches. Build/check
commands use their explicit argv, including any required placement arguments.

The [tool check recipe](../benchmarks/experiments/tool-check.toml) runs the full
tooling suite, including the incremental native wheel-build regression. Its
host configuration must put uv, ccache, CMake and Ninja on
`[environment].PATH`. Use a separate tooling paths file when these settings
differ from a recorded measurement's environment; replay requires the original
measurement settings.

## Measure and replay

For independent measurement orderings, pass `--seed INTEGER` to `run` and the
same value to `summarize`. The effective seed and exact order are recorded in
`plan.json`. The seed changes ordering only. To increase repetitions of an
existing screen, pass `--blocks INTEGER` to `run` and the same value to
`summarize` or `report`. The effective block count is recorded in the plan;
replay rejects a mismatched count. Work, images and validation stay in the
recipe. The [memory acceptance recipe](../benchmarks/experiments/memory-acceptance.toml)
uses seven blocks and retains Acero CPU counts five through eight alongside both
Quixote executors. Use two distinct seeds and retain both complete series.

### Recipe structure and inputs

`[measure]` defines blocks, random seed, fixed launch path, variants, and cases.
To reuse an established workload, set `cases_from = "../other/screen.toml"`.
The runner reads that recipe's explicit `measure.cases`, then appends local
cases. Paths are relative to the importing recipe, while shared case arguments
use the current host's paths. Controls, environment, and inputs stay explicit in
the importing recipe. Duplicate case names fail before launching work. The
shared file is hashed as a protected input, and replay rejects a changed source.

Variants select an executable, environment overrides, optional `replace` entries
for complete prefix arguments or case argv elements, and `append` arguments. The
executable remains the preserved launch copy. Variant `expect` fields supplement
the case's common literal checks and cannot override a conflicting check. Cases
provide argv, expected JSON fields, and, for mixed workloads, a short-query
arrival schedule. Add known input hashes under `[inputs]`. `$name` references a
key in the local file's `[paths]` table so paths stay explicit and independent
of directory depth. Use `$$` for a literal dollar sign.

`build`, `check`, and each `qualify` phase also verify `[inputs]` before running
commands. Declare immutable inputs rather than outputs the build will replace.
A changed or missing pinned file stops the phase before any command runs.

The [memory engine screen](../benchmarks/experiments/memory-engines.toml) compares
the preserved Acero memory image with committed and candidate Quixote images
under plain and TBB executors. Set `paths.memory_control` to the qualified
original and retain its image identity and dependency records. Replay checks the
actual command and environment as well as the output and image identity. The
[control-only recipe](../benchmarks/experiments/memory-controls.toml) checks
whether the current probe's Acero path differs from that preserved control. Keep
both results. A slower relink is not a replacement baseline.

### Held-byte and counter overrides

Held-byte equality remains required when both variants report that accounting. A
case can declare `expect_held_bytes = { control = 64, candidate = 48 }` when a
measured layout change alters retained capacity. Both compared variants must
declare their exact counters to permit unequal values. Run and replay check each
counter independently, and the summary still shows both values. This permits
differences in batch metadata without treating payload size or logical result
equality as proof of equal storage. Undeclared differences still fail.

A control without a ledger can declare `memory_accounting = "unavailable"`. Its
held counter must be absent or zero, and a nonzero counter fails validation. The
summary renders that side's held bytes as null and marks the memory comparison
unavailable. Timing results do not establish memory savings or replace the
original Acero and page acceptance series.

A variant can supply `argv = [...]` when its executable uses a different command
protocol. It replaces the case's argument list, while placement, fresh
executable copies, replacements, and appended arguments still apply. Keep shared
work checks in the case's `expect` and protocol-specific checks in each
variant's `expect`.

For probes reporting separate user and system CPU deltas, set
`cpu_fields = ["user_cpu_s", "system_cpu_s"]`. Every named counter must be a
finite, nonnegative number, and the total must be positive. Reports use that sum
while receipts keep the executable's original output. The default field is
`cpu_s`, and the runner never guesses a protocol from missing fields. For writer
probes, `wall_field = "wall_s"` selects their elapsed-time counter in seconds,
and mixed writers can select `long_wall_s`. The default is `long_elapsed_s`. The
selected value must be finite and positive. Raw receipts keep the original JSON,
and measurement and replay apply the same declared field selection.

Linux caller probes can declare `caller_waits = true` to validate per-call CPU
and run-queue observations. The result PID must match the launched process, and
thread IDs, monotonic counters, and outer timestamps are checked on measurement
and replay. Reports retain joint components for the three slowest calls per
block plus separate marginal p99 values. The outer observation window includes
read overhead, shown as padding. Unassigned time remains signed and does not
uniquely identify blocking. Qualify counters and observer cost using the
[writer caller diagnostic](../benchmarks/experiments/writer_compose/README.md)
before interpreting them. This observation does not replace pure timing gates.

Replay binds the measurement contract, including argument lists, expected work,
and wall and CPU counter selection, to its recorded plan. Changing control and
candidate roles is allowed, while changing how a recorded result is interpreted
is rejected.

### Running, replaying, and reporting

```sh
uv run --no-sync python scripts/experiment.py run \
  benchmarks/experiments/stop-poll.toml --paths build/experiment/paths.toml \
  --output build/experiment/runs
uv run --no-sync python scripts/experiment.py summarize \
  benchmarks/experiments/stop-poll.toml --paths build/experiment/paths.toml \
  --runs build/experiment/runs
```

The runner randomizes case and variant order within each block. Each process
uses a fresh byte copy at the same launch path. It hashes inputs and executable
images and preserves the distinct executable bytes in a verified
`images.tar.zst` capsule before timing starts. Reusing the build directory cannot
erase these images; the capsule's manifest records their hashes. The runner
rejects inherited profiler/preload/variant settings, validates results,
and stops on the first failed sample. No builds, profiling or transfers may run
alongside timing. Actual loaded-library identity checks remain a separate
qualification step; a loader search path alone does not establish identity.

For measurements on multiple hosts, run each matrix with `run --prepare-only`
while all hosts are idle. This preserves its images without launching queries.
Then use `run --prepared` with the same recipe, paths and output directory. It
checks that inputs, recipe and runner are unchanged and starts timing without
archiving again. A prepared matrix that has already started cannot be restarted;
retain the partial evidence and use a new output directory after a failure.

Replay checks matrix completeness, recorded image identity, results and arrival
samples again. It reports paired wall throughput, process CPU and actual and
scheduled p99 ratios. Throughput above 1 and cost/tail ratios below 1 favor the
candidate. These are implementation screens, not the goal's Acero acceptance
gates. Retain adverse samples and memory controls.
Use `summarize --baseline NAME --candidate NAME` to compare other variants in
the same recorded matrix without rerunning it.

For a matrix with several variants, use one report command:

```sh
uv run --no-sync python scripts/experiment.py report \
  benchmarks/experiments/stop-poll.toml --paths build/experiment/paths.toml \
  --runs build/experiment/runs --output build/experiment/report
```

`report` revalidates the entire recorded matrix once, then compares every other
variant with the recipe's control. It writes `summary.json` with all paired
ratios and `report.md` with throughput, CPU, actual/scheduled p99, held bytes and
the count of strictly faster pairs. The Markdown table also prints to stdout.
The `measurements` array retains absolute wall/CPU and available p99 seconds in
block order, their minimum/median/maximum and each variant's image hash. A second
table shows wall/CPU ranges. Inspect these alongside inactive-path controls when
assessing run variation.
For short-query cases, each measurement also has `short_latency` in block order.
It records median/p99 launch lag and the exact query at actual and scheduled
p99, keeping that query's service time, launch lag and total latency together.
The two p99 queries can differ; do not subtract marginal percentiles to infer
an engine delay. Launch lag ends before the engine call begins.
Actual latency is wall time around the query call, including timed construction
and waits; it is not CPU time.
Unavailable memory counters remain unavailable; an absent mixed workload has
no p99 values. These reports do not establish performance acceptance.

Use the measurement's `--seed` when one was supplied to `run`. Use `--baseline
NAME` and a different output directory for a matched or alternative control.
Reports leave the recorded measurements unchanged and refuse to overwrite an
existing output directory. Use this command instead of writing local scripts
to assemble comparisons or extract tables from JSON.

The [working-set study](../benchmarks/experiments/working-set-scaling.toml) compares
one and five workers within each engine at two input sizes, keeping total input
rows fixed. Set `paths.probe` to the selected mask image and `paths.memory_control`
to the preserved original Acero image. Default replay compares `mask_5` with
`mask_1`; use `--baseline acero_1 --candidate acero_5` for Acero. CPU counts differ
intentionally here: the output measures scaling, not performance at equal
resources. Smaller inputs also increase query construction/completion frequency;
this study alone does not isolate memory-bandwidth costs.

On another host, copy this runner, `scripts/workspace.py` and the recipe, supply
that host's paths, and invoke through its uv installation. SSH is transport;
the runner contains no hostnames, SSH setup or platform-specific path inference.

## Scheduler tracing

The staged [read-handoff experiment](../benchmarks/experiments/read_handoff/README.md)
adds `read_handoff` counts to replay, including query-only captures. It reports
simultaneous eligibility blockers and the first blocker in check order; those
counts must not be added together. Successful borrowing, fallback submission
attempts and errors are separate. Use the captured source identity to interpret
the policy being observed and retain the recorder-disabled controls.

The query probe accepts `--runtime-mib=1..1024` for Quixote's runtime admission
limit; the default remains 1024 MiB. `--query-mib` and `--short-query-mib` set
each caller's query budget. The JSON `runtime_mib` reports the applied limit,
or 0 for Acero, which rejects a nondefault runtime limit. A query budget larger
than the runtime limit fails admission. Leave room for retained scalar results:
caller-held storage can make a later query fail even after active work drains.

Use [pressure.toml](../benchmarks/experiments/admission_pressure/pressure.toml)
for the added Parquet resource-pressure diagnostic. It preserves the original
1 GiB case and compares a 129 MiB runtime with 128 MiB long-query budgets.
Verify pressure with actual queue/admit events rather than workload names.
[trace.toml](../benchmarks/experiments/admission_pressure/trace.toml) separately
compares normal images, instrumentation disabled, and full task recording at
both limits. Its observer costs are diagnostics, not unprofiled performance.

Configure an existing native build with `-DQUIXOTE_TASK_TRACE=ON` to instrument
the runtime and the real plain/TBB executors. Normal builds compile every hook
out. This is a benchmark facility; it changes no query interface. Do not combine
it with the older `--trace` executor wrapper.

For busy-query cancellation, use `query_probe --cancel-after-us=0..1000000`.
Plans are prepared once; `iterations` counts cohorts and `clients` counts
collections per cohort. Each caller follows the production collecting path and
announces query registration before immediately waiting for its result. The
request deadline follows the synchronized caller start. Completion races remain
in the output. Acero, scheduled shorts and the older trace wrapper are rejected
in this mode.

The probe records issue, scheduled request, cancel begin/return, observed
completion and output-release times. It validates completed results, checks a
different session after every cohort and reuses the cancelled session. The
[cancellation screen](../benchmarks/experiments/query_cancellation/screen.toml)
reports latency and outcome counts. Process wall/CPU include caller creation,
retries and validation; cancelled work varies between runs. Host configuration
supplies `cancel_normal_probe`, its SHA256 and `cancel_zstd_fixture`.

The [trace calibration](../benchmarks/experiments/query_cancellation/trace.toml)
compares normal images, compiled instrumentation disabled, and full task
recording. It also needs `cancel_traced_probe` and its SHA256. Replay joins each
request to its caller and query generation, distinguishing logical query drain,
the final owned worker marker and caller observation. Query-only captures leave
worker measurements unavailable. An active I/O invocation does not establish
that the thread was blocked in a storage syscall. The owned worker marker
excludes oneTBB's subsequent internal scheduler instructions.

Set `QUIXOTE_TASK_TRACE_DIR` to an existing absolute directory when running
`query_probe`. The probe preallocates and touches an eight-million-event buffer
(384 MiB) before warmup and enables recording at the timed start. Hooks append
fixed-size events without allocations or a trace mutex. After timing, the probe
closes its runtime, waits for observer scopes to settle and writes a new
`tasks-PID-START.csv`. Overflow invalidates the capture and fails the process.
The file contains clock anchors, native thread IDs, caller indices, query
lifetimes and task IDs. Reused query addresses do not merge query lifetimes.

Replay a trace with the process receipt from the experiment runner:

```sh
uv run --no-sync python scripts/task_trace.py build/experiment/task-traces \
  --receipt build/experiment/runs/0-mixed-file-tbb-tracing.json
```

The analyzer selects exactly one file matching the receipt's native PID. It
rejects incomplete tasks, changed ownership, incomplete waits, overflow and
missing events. Short-query indices link the task events to actual and scheduled
arrival measurements. Output publication and handoff are recorded separately
from query shutdown; repeated `Wait()` calls retain the first observation and
last return.

Reported boundaries cover admission, ready-to-submit, executor queueing,
invocation, completion locks, pumping, capture release, executor settlement and
caller return. Task spans include the executor code we own through settlement;
they exclude oneTBB's later internal scheduler code. Publication-to-observation
and completion-to-observation include notification, thread scheduling and mutex
reacquisition. They do not establish pure OS wakeup time or physical CPU headroom.
Per-query task durations are sums and can overlap; they are not a latency
partition.

`short_task_counts` reports CPU/I/O task-count distributions across short
queries. Each `short_queries` entry also includes `cpu_tasks` and `io_tasks`.
These counts describe dispatch transitions independently of elapsed durations.

### Initialization, codec, and query-only scopes

Trace-enabled builds mark shared initialization in the finite collector and
generic pipeline, including the generic pipeline's initialization mutex. The
historical context-projection snapshot also marks its real `call_once`. Its
[trace recipe](../benchmarks/experiments/context_projection/trace.toml) builds
the instrumented probe, measures observer cost, and replays both executors. Set
`trace_production` to the exact uninstrumented image of the same operator and
`runs` to the measurement directory. Run the recipe's `build`, `run`, then
`check` phases, and compare `disabled` and `tracing` with `production` using
`summarize`.

Replay reports `initialization` distributions and individual
`initialization_scopes`, linked to query and task IDs and short callers. `owner`
identifies the constructor, `overlap` identifies another context that entered
before construction ended, and `after_build` identifies a later entrant. Each
scope reports elapsed, thread CPU, and remaining non-CPU time. Overlap alone
does not prove a context blocked for its entire scope, and non-CPU time includes
preemption.

`construction_us` covers the owner's budget and resource setup plus allocation
and construction through `initialization_constructed`. `post_construction_us`
covers the remaining reservation update, source claim, and publication through
the built marker, so it is not pure reservation or mutex time. Absent phase
markers report null in individual scopes and contribute no invented zero to
short-query totals. Whole-worker costs include completion and pumping. Phase
attribution covers the hooks in the captured source revision. Absent markers in
an older image do not identify its execution stage.

The analyzer rejects partial scopes, conflicting owners, changed thread
ownership, and CPU samples outside their parent worker scope. Warm invocations
skip these initialization events and CPU clock reads. All hooks and their state
compile out when tracing is disabled. The current
[generic initialization recipe](../benchmarks/experiments/cancel_phases/generic-init-green.toml)
checks real scalar queries under plain and TBB executors, query-only capture,
overflow, and clock accounting. Keep observer comparisons separate from
performance acceptance.

The [codec trace recipe](../benchmarks/experiments/zstd_execution/block-trace.toml)
also checks two real decodes and an exception through the private Zstd reader.
New captures declare `zstd_scopes` coverage in their metadata. Replay reports
each scope with query, task, and thread IDs and absolute monotonic boundaries. A
scope covers one decoder advance, including workspace setup when needed,
decompression, and size and error validation. A suspended page has repeated
scopes, and zero-allowance probes can also produce a scope without codec
progress. Its elapsed time is not a separate CPU sample. Repeated scopes must be
balanced, nonoverlapping, and inside their task's invocation.

Cancellation reports the number of decodes active at request, the last codec
end, and codec wall time after request within the final invocation. That last
value concerns one task, so concurrent worker durations are not added to a
query's critical path. Older or query-only captures report unobserved codec
scopes rather than zeros. The request begins before `Cancel()` takes the runtime
mutex and marks terminal state, so a later codec start alone does not prove it
began after that state change.

Trace format v3 declares `detail` and retains `CLOCK_THREAD_CPUTIME_ID`
durations for caller scopes and worker scopes through capture release and
executor settlement. Replay reports `caller_cpu_us`, `caller_non_cpu_us`,
`worker_cpu_us`, and `worker_non_cpu_us`. The non-CPU remainder includes
blocking, preemption, and measurement overhead rather than pure OS ready
waiting. Worker sums may include overlapping work and cleanup after caller
return, so they cannot be added to the caller's latency.

Clock failures invalidate a capture. Replay requires matching native thread
ownership and complete CPU samples, and rejects CPU durations outside the wall
span beyond twice the reported clock resolution. Small rounding excesses are
clamped only in the non-CPU remainder. Older v1 and v2 captures keep their
matching frozen analyzers, while the current analyzer requires v3. Normal builds
still compile all instrumentation out. Compare the same instrumented controls
and measure the observer's effect before using CPU durations to explain
unprofiled results.

Set `QUIXOTE_TASK_TRACE_DETAIL=queries` for query-only recording. It omits task
events and worker or initialization CPU clock reads while retaining caller CPU,
admission, publication, handoff, and return. Unobserved task and initialization
measurements are null or absent. `query_phases` retains individual intervals,
and `query_us` groups them by long and short caller. The
[collection handoff workflow](../benchmarks/experiments/context_handoff/README.md)
also marks runtime-mutex acquisition during table export, with its end mark
inside the guard before unlock. Partial export scopes invalidate a capture.
Measure absent, disabled, and recording modes for the same operator before using
these intervals to explain an unrecorded result.

Use [task-trace.toml](../benchmarks/experiments/task-trace.toml) to measure the
production image against the instrumented image with collection disabled and
enabled. Supply `native_build` and the preserved production image
`$work/phase-before-trace-query_probe` in the host's current experiment workspace.
Keep these diagnostic runs separate from performance acceptance. Buffer memory,
recording atomics and extra task captures can change the workload; qualify their
effect before attributing an unprofiled regression.
Trace-mode process peak RSS includes recorder storage and export sorting;
use uninstrumented runs for engine memory comparisons.

After freezing the captures and instrumented image, run `build` then `check`
with [trace-restore.toml](../benchmarks/experiments/trace-restore.toml). It disables
task tracing, rebuilds only the probe and its dependency closure, and runs the
probe suite. This avoids relinking pruned qualification executables just to
return the shared configuration to normal instrumentation.

## Native caller scheduling on macOS

The [caller-state recipe](../benchmarks/experiments/caller-state.toml) records
an uninstrumented probe with Xcode's System Trace, exports native system calls
and thread states, and joins them to the benchmark's short callers. It preserves
the exact executable beside the recording. Set `iterations` in the host paths
file to the long-query count; keep the other resources and arrival schedule
fixed when comparing busy and quiescent runs.

```sh
uv run --no-sync python scripts/experiment.py check \
  benchmarks/experiments/caller-state.toml --paths build/experiment/paths.toml \
  --output build/experiment/caller-state
uv run --no-sync python scripts/caller_trace.py build/experiment/caller-state
```

On the recording host, provide `native_build`, `sdk`, `uv`, `python` and `work`
paths and stage `scripts/caller_trace.py` as `$work/tools/caller_trace.py`.
The recipe passes the loader path through xctrace explicitly. Keep profiling
separate from unprofiled acceptance measurements.

The probe records each caller's native thread ID before the start barrier and
its sleep-entry timestamp just before `sleep_until`. Replay selects the recorded
process and those thread IDs, resolves xctrace XML references, and clips state
intervals to native sleep calls. It reports blocked time beyond the requested
sleep, runnable/preempted time, arrival lag and uncovered time, both per caller
and as a summary. Require complete state coverage before attributing a delay.
Blocked time does not establish why the operating system delayed a wakeup.
The analyzer targets this benchmark's future-deadline callers and macOS
`BSC_semwait_signal` sleep path; it is not a general thread scheduler profiler.
Native IDs and timestamps add benchmark bookkeeping even with task tracing off.

For collection phases, use the [writer-state diagnostic](../benchmarks/experiments/writer_wait/README.md).
Its traced benchmark brackets one `getrusage` syscall per short caller before
sleep. `caller_trace.py DIRECTORY --queries QUERY_REPORT.json` joins the validated
query report to native state intervals using the intersection of those clock
bounds. It reports the midpoint attribution, an error bound and uncovered time;
missing anchors or inconsistent clocks fail rather than guessing an offset.
Keep its disabled-recording control and raw exports. Native blocked time alone
does not identify a mutex owner or establish an unprofiled latency cause.

## Native CPU profiles

Use the [CPU-profile recipe](../benchmarks/experiments/cpu-profile-apple.toml)
for macOS Time Profiler captures. Set `probe`, `fixture`, `sdk`, `uv`, `python`,
`work`, `engine`, `input`, `mode`, `rows` and `iterations` in the host paths file.
Stage `scripts/cpu_profile.py` and `scripts/caller_trace.py` in `$work/tools`.
The recipe preserves the executable, records its whole process, exports the
samples and writes the replay report into the runner's `replay.json` receipt.
The capture includes setup, warmup and final validation; it is not a timed-query
CPU total. Keep it separate from unprofiled measurements.

```sh
uv run --no-sync python scripts/experiment.py check \
  benchmarks/experiments/cpu-profile-apple.toml --paths build/experiment/paths.toml \
  --output build/experiment/cpu-profile
uv run --no-sync python scripts/cpu_profile.py \
  build/experiment/cpu-profile/toc.xml \
  build/experiment/cpu-profile/time-profile.xml
```

Replay selects the successfully completed target PID from the recording,
resolves XML references, and reports running-sample weights by function and core.
Function totals distinguish binary UUIDs; inclusive totals count recursive
frames once per sample. Missing stacks and unsymbolized leaf weights stay in
the denominator and are reported separately. Raw addresses remain raw when the
export has no symbol. Before using `atos` to resolve them, verify the exact
image's UUID and recorded load address. Do not assign an address to the nearest
exported function: hidden library routines can receive misleading names.

Each ranked function includes `core_sampled_ms`, using the core labels recorded
by xctrace. `missing_stack_core_ms` and `unsymbolized_leaf_core_ms` preserve
coverage by core too. Function percentages still use total running-sample weight;
the core breakdown does not identify worker ownership, blocked time or the cause
of a scaling loss. It describes where the sampled work ran, not an affinity policy.

Linux captures use the qualified gperftools library and `query_probe --profile`
with the existing `pprof` executable. Preserve the preload, sampling frequency,
exact probe and loaded libraries in the recipe and evidence. Compare sampled
time with measured process CPU before treating sample weights as CPU accounting.

## Compact predicate masks

The [experimental kernels](../benchmarks/experiments/masked_projection/masked_projection.h)
store one predicate bit per row and materialize required int64 addition into
exact-sized output, with one dense loop for adjacent full mask words.
The default build links this code into two test executables;
the engine continues to use its existing selection path. Native and portable
controls check mask bits, ordering, offsets, bounds and wrapping arithmetic.
The portable control disables vector comparisons/adds; library bit-count
lowering can still use processor instructions.

```sh
cmake --build --preset dev --target masked_projection_test masked_projection_portable_test
ctest --preset dev --no-tests=error -R '^masked_projection'
```

For whole-query investigation, stage a preserved source snapshot containing
the component, then use its [integration recipe](../benchmarks/experiments/masked_projection/integration.toml)
with the existing experiment paths and qualified SDK build. The recipe applies
`pipeline.patch` once and retains the 32K-row morsel. It adds one-worker plain/TBB
collect/retained-stream guards under a 200 KiB working limit. The source snapshot
must include the component and remain separate from the default checkout.
The [projection screen](../benchmarks/experiments/projection-screen.toml) then
compares its probe with the exact `$work/committed-root-query_probe` image.

Judge changes with matched whole-query measurements, including workloads where
the new path is inactive. A lower working-memory requirement does not establish
lower retained output or RSS. The source remains experimental; the development
ledger links current measurements and unresolved latency gates. The 8K-row
variant loses parallel throughput and increases retained metadata, so strict
replay rejects its unequal retained bytes. Keep its raw diagnostic evidence.

The [AVX2 selector probe](../benchmarks/experiments/masked_projection/select_probe.cc)
measures preallocated mask construction at 16 KiB, 512 KiB and 32 MiB input sizes.
The [control qualification](../benchmarks/experiments/masked_projection/select-control.toml)
uses the preserved original `$work/select-control-avx2.cc`; the
[candidate qualification](../benchmarks/experiments/masked_projection/select-candidate.toml)
applies its patch once to the SDK snapshot and checks native/portable guarded
kernels with fatal sanitizers. Both use the existing compiler and bounded ccache.
The [paired recipe](../benchmarks/experiments/masked_projection/select-screen.toml)
checks exact counts and mask words on clustered and periodic scattered input,
for equality and signed less-than. Its results cover a single worker's kernel;
query throughput, allocations and scheduling require whole-query qualification.
Run `select-query.toml` once with the unchanged parent probe still present to
preserve that matched control before relinking. Its isolated three-way screen
retains the original fixed image too. `select-restore.toml` checks restored source
and probe bytes as well as guarded kernels and public query behavior.

## Preserve and reclaim

Restore selected files with the same runner and manifest, including executable
permissions. Recovery uses Python's compression support on both hosts; it does
not need a separate zstd executable.

```sh
uv run --no-sync python scripts/experiment.py restore \
  --paths build/experiment/paths.toml --root build/experiment \
  --archive build/experiment/evidence.tar.zst --include native/query_probe
```

Restore verifies the archive and checks the entire destination selection before
writing. It rejects different existing bytes unless `--replace` is explicit;
freeze the current variant before replacing it. Each file is verified and moved
into place atomically. The workspace lock and paths outside the selected root
cannot be replaced. Build-budget checks and the measurement lock still apply.
After restoring older build artifacts, advance any restaged source/header input
timestamps before the next build so Ninja can replace stale objects.

Select source, recipes, commands, inputs, raw results and exact executable
images. Exclude rebuildable objects, environments and SDK build trees.

```sh
uv run --no-sync python scripts/experiment.py freeze \
  --paths build/experiment/paths.toml \
  --root build/experiment --archive build/experiment/evidence.tar.zst \
  --include source --include build-log --include check-log --include runs \
  --include query_probe
uv run --no-sync python scripts/experiment.py verify \
  --paths build/experiment/paths.toml \
  --archive build/experiment/evidence.tar.zst
uv run --no-sync python scripts/experiment.py prune \
  --paths build/experiment/paths.toml \
  --root build/experiment --archive build/experiment/evidence.tar.zst \
  --include query_probe
```

Freezing writes a Zstandard tar and an adjacent manifest, then independently
reads and hashes every archived member. Verification checks both archive and
member hashes. Pruning verifies the archive and every selected live file first,
blocking the entire selection on any changed or unarchived file, and removes
only the explicitly selected files. Recovery uses an ordinary Zstandard and tar
reader.

Directory selections containing `CMakeCache.txt`, `build.ninja`, or `pyvenv.cfg`
are rejected before archive creation. Capture needed flag files explicitly and
keep generated build trees and Python environments out of evidence bundles.
Selections containing the active workspace lock are rejected before any file is
removed, including when the lock enters through a directory. Move verified
evidence to the research results store before reusing the workspace.

`freeze --level N` selects a Zstandard compression level, defaulting to 3.
Choose a different level using a representative sample and keep its size and
time measurements. For large event streams, freeze and prune each completed
capture before producing the next, and restore one capture at a time for
analysis.
