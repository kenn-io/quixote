# Context-owned projection experiment

This physical operator tests whether independent context state can reduce
execution overhead for materialized, in-memory queries. It is outside the
default engine build. It uses the existing compact-mask kernels for a required
int64 literal comparison followed by one column-plus-column addition.
Parquet, nullable expressions, general operators and streaming use the
existing path.

Each context owns a fixed input range, reusable predicate masks and ordered
output batches. One invocation selects and materializes at most 65,536 input
rows. The last context assembles the result in input order under the completion
mutex. Contexts return Waiting after completion so admission remains reserved
until the caller transfers the result. There is no worker-indexed state.

The current context implementation and contract tests are restored from
`9c6b72d`. Dynamic windows remain at `0efd363` and in verified research capsules:
their progress guard distinguishes that policy, but Linux tail regressions rule
out promotion. The current fixed-range policy does not promise to complete a
parked context's unstarted range. Historical dynamic guards are not current
fixed-range contract tests.

Input descriptors, masks, chunk metadata and results use the query's budgeted
storage. Output has its own resource for the transfer to held results. Published
batches remain immutable. Existing task boundaries capture failures and cancel;
there is no second error model in this component.

Finite input keeps the original immutable Table and buffer owners in one lease.
The operator binds three column pointers per nonempty batch, including each
column's own offset, instead of cloning BatchData, schemas and Buffer wrappers.
The lease preserves logical-import accounting: aliases count once within a
batch, repeated batches count as separate logical imports, and same-ledger
owners are not imported again. Scratch and pointer arrays remain budgeted.
Accounting drops before foreign callbacks run, while its ledger is still alive.
This applies only to finite table collection; it does not retain streaming input.

Initialization uses one Pending/Building/Ready state. One context constructs the
operator; a follower returns Waiting. The owner publishes with release ordering,
wakes the query and processes its own window. Other contexts acquire Ready.
The runtime covers followers still returning Waiting with wake-pending; a
constructor exception fails and drains the query. The private factory accepts
the existing budget resource's upstream allocator without changing query APIs.
This policy remains experimental: the initial screen improves Linux short-query
latency but regresses M4 mixed CPU and throughput against finite-64K.

The current engine owns finite scalar publication, including releasing consumed
descriptors before allocating output. This integration leaves that path in place.
An older patch inserted completion a second time and placed factory dispatch in
the class body when applied to the current base. Anchored hunks keep context
selection in MakePipeline; the existing scalar budget/publication guards apply
to the complete candidate.

## Reproduce

Base: `e3d4392`. Use a clean source archive of the same revision as these recipes,
separate from the main checkout, with the existing qualified SDK wrapper.
Use `git archive HEAD` after committing the revision to export clean sources;
do not copy the development worktree's unaccepted edits. Core ownership helpers
and their memory tests are included from `5efc7f2` onward. Copying this directory
onto an older core is insufficient. Historical controls use their frozen source
archives and matching recipes.

1. On that clean archive, run the build phase of this directory's
   `integration.toml`. It applies the mask and context patches in that order
   without building an unused intermediate policy. Both patches come from
   `$source`; apply once before qualification, starting from the clean base.
2. Run the runner's `qualify` action with `qualify.toml` to rebuild and exercise
   native tests plus the real query probe. The registered tests cover both
   executors. One command waits for build completion before starting checks.
3. Use `qualify` with `sanitize.toml`, supplying the host's qualified
   `san_build`, `san_cc` and `san_cxx`. This instruments the owned dependency
   closure and runs memory ownership, context and small-budget integration
   tests with fatal ASan/UBSan failures.
4. Run `screen.toml`, then summarize against `control` and `window128` in the
   same matrix. Preserve both adverse and favorable samples.
5. Run `full-screen.toml` for one-worker, mixed/saturated admission and file
   controls, including actual and scheduled short-query p99. Finish all build,
   check, profiler and transfer processes before either timing matrix.

For the current-base recheck, set `$probe` to the preserved default-engine image,
not an older masked prototype. The full screen also measures an isolated scalar
query, whose execution remains on the general pipeline. Keep earlier controls
and their reports separate. Qualification of this rebase does not inherit the
old prototype's performance results.

The current rebase passes native, sanitizer, installed C++/Python and tracing
qualification on Linux/M4. All 724 screen/confirmation processes validate.
Materialized throughput improves substantially over the current default, but
both M4 series repeat mixed-query actual-p99 losses and both Linux series repeat
a saturated-TBB scheduled-p99 loss. Keep the operator experimental while those
costs are addressed; these results do not clear the original Acero/page gate.
The rebase study
records the exact controls, all adverse results and the next scheduling test.

The subsequent selection/materialization phase split is rejected. Its new
boundary passes native and sanitizer checks, but all materialized throughput
pairs lose to the unsplit parent in the three-block Linux/M4 screen. M4 mixed
throughput falls about 29% and CPU rises 38–40%. Keep the unsplit implementation
as this directory's current operator.

To reproduce the rejected trial, apply `phase-guards.patch` after normal context
integration, then use `qualify` with `phase-red.toml` on the unsplit parent.
Apply `phase-implementation.patch` and run the normal qualification recipes.
`phase-screen.toml` compares the exact unsplit parent, default engine and split
candidate with the original work, budgets and arrivals. `phase-profile-linux.toml`
replays saved mixed-work commands with CPU profiling. On macOS,
`cpu-profile.toml` uses the shared analyzer and an explicit image in the host
configuration; its samples include process setup. Profiles are separate from
the timing screen and do not establish a short-query blocking cause.
The phase study
retains the failure guards, exact images, complete adverse tables and samples.

`trace.toml` first measures production, instrumented-disabled and recorded runs,
then replays recorded task lifetimes. Set `trace_production` to the preserved
untraced image of the exact same operator policy; an older operator is not an
observer control. Capture checks use host placement; measurement launches also
apply the host's configured prefix. Replay distinguishes the initialization
owner, contexts entering during construction and later entrants, with elapsed
and thread CPU time for each. The trace recipe checks the native CPU clock with
real work and a sleeping thread. Overlap and non-CPU time do not establish pure
blocked time; qualify observer cost before attributing an untraced tail.
`finite-finish-red.toml` applies to the
preserved context-only parent: the first-invocation publication assertion must
fail there. `finite-finish.toml` checks the new behavior and captures/replays both
executors. `finite-screen.toml` compares the candidate with the exact context-only
and mask parents. The rejected 32K trial and its bound guard are retained in
the research evidence. Rebuild with `qualify.toml` before pure timing; it explicitly
disables task tracing. These recipes reuse the existing native configuration.

`initialization-red.toml` builds the blocking parent with a gated real allocator
and preserves its failing images before reuse. With two workers/two contexts,
an unrelated scalar result must become ready while construction is held. The
integration guard also checks allocation failure, cancellation, output values
and drained accounting. `initialization-screen.toml` keeps exact finite-64K and
mask parents, including saturated admission. Replay defaults to finite-64K;
use `--baseline control` for the mask comparison.

`input-red.toml` applies to the nonblocking parent: 512 one-row batches with
aliased buffers must fit a 64 KiB query budget while keeping the original owners
alive. Both executors fail this guard before the lease change. The candidate
also checks a real 32 KiB exhaustion and rollback. `input-lease-red.toml`
preserves the failed foreign-release ordering test before its correction.
`input-screen.toml` compares exact nonblocking, finite-64K and mask controls with
the borrowed-input candidate. `../memory-engines.toml` adds the preserved
ordinary Acero control and committed Quixote engine; do not substitute a slower
control or treat these three-block screens as final acceptance.

`cpu-profile.toml` records that mixed plain-pool shape on macOS. Set `probe` to
each preserved untraced image and use separate output directories. The maintained
CPU analyzer reports image/core identity and coverage. Captures include setup,
warmup and validation; they do not replace pure timing or identify mutex owners.

`cpu-profile-linux.toml` captures mixed and saturated plain/TBB work plus the
exact original eight-CPU Acero control through the existing gperftools/pprof
installation. Its recorded-command steps keep resources and arrivals aligned.
Run profiles separately from pure timing. `kernel-check.toml` exercises the
guarded native/portable masks before a kernel experiment. The wider sixteen-row
AVX2 body is rejected after `mask16-screen.toml`; recover that body from evidence
instead of applying it to the restored source. The new exhaustive sixteen-row
pattern guard and nine-test sanitizer recipe remain useful.

`windows-red.toml` preserves the fixed-range parent with a real two-worker,
two-context progress guard. Context zero pauses after its first data invocation;
context one must complete the remaining work or reach the real PMR limit before
it resumes. Cancellation drains both accepted invocations. A second guard holds
the first window's mask allocation while later windows finish, then verifies
ordered values and the absence of premature output. The dynamic candidate at
`0efd363` passes both
guards on plain/TBB and Linux/M4. `windows-screen.toml` compares dynamic windows
with the exact borrowed-input parent across one-worker, mixed, saturated and
file cases. It preserves the original resource limits and exact held capacities;
this three-block screen is not the original-Acero acceptance gate.
`windows-acceptance.toml` retains both fixed-range executors and ordinary Acero
at five through eight CPU workers. Run and replay two seven-block series with
different explicit seeds; compare each candidate with its matching parent and
every Acero control. A favorable progress test does not excuse CPU or tail
regressions.

`vector-baseline.toml` qualifies the restored fixed-range probe and expanded
mask guards before an AVX2 change. The rejected weighted-selector trial
accumulates comparison bits in vector registers, following the existing NEON
structure, and reduces once per 64-row mask. That trial preserves payload add;
its source and images remain in the vector-mask capsules, not the active kernel.
The guards exhaust every sixteen-row pattern in each quarter of a 64-row mask,
including high-bit placement, in native and portable builds.
`vector-inspect-linux.toml` records the object instructions;
`vector-screen.toml` compares with the exact fixed-range parent using the
original budgets, worker counts, arrivals and output capacities. The current M4
probe is byte-identical to its qualified fixed control; do not infer that from
source architecture guards alone. `restore-masked.toml` reverses a fully fused
snapshot. It is not needed for a clean masked/context integration.

The eight-row dense-add trial is also rejected: two seven-block Linux series
repeat a mixed-TBB actual-p99 regression against the fixed parent and still miss
original-Acero targets. The original selector and four-row add loop are restored.
Only the output's existing no-alias promise is carried into the implementation;
that annotation alone gives the original native executable and is not a speedup.
Reuse `vector-screen.toml` and `windows-acceptance.toml` for fixed-parent trials,
passing each experiment's explicit seed to both run and replay. The former
`dense8-*` recipe copies and transition-only reverse recipe recover from the
verified research capsules; they do not need parallel maintained copies.

`$probe` must be the exact pre-experiment compact-mask probe. The additional
`$work/context-window128/query_probe` control comes from the earlier 128K-row,
separate count/fill experiment and is recoverable from its evidence capsule.
Recipes use the shared experiment runner; machine paths belong in ignored TOML.
Changing output batch count changes retained metadata. The screen declares
each exact large-result capacity rather than disabling memory validation.

Tests exercise offsets, unaligned input, irregular/empty batches, sparse and
empty selections, wrapping arithmetic, multiple windows, budget failure,
cancellation/drain and the unchanged retained-stream path. This screen does
not qualify package installation, mixed-query fairness or Acero acceptance.

## Installed qualification

Prepare the patched snapshot's build environment with uv and its lockfile.
Set `installed_work`, `consumer_source` and `tbb_alternative` in the ignored host
paths, alongside the existing SDK, Zstandard and tool paths. `consumer_source`
is this directory's `consumer` subdirectory in the complete source tree.

Run `check installed.toml` through the shared runner. The full installation
harness stages its extra Python checks in qualification output, leaving the
snapshot unchanged. Follow with `qualify installed-consumer.toml`, then `check`
with the host's `installed-closure-linux.toml` or `installed-closure-apple.toml`.
The extra C++ consumer uses installed headers and exports retained collect/stream
results after runtime shutdown. Python checks required RecordBatch input at
200 KiB, a 512-batch finite Result at 64 KiB and real 4 KiB exhaustion.

`installed-red.toml` checks the preexisting Python installation and records its
module identities; it requires the actual capacity-error diagnostic, not any
pytest failure. `installed-consumer-control.toml` checks an older SDK supplied
as `installed_control`; that control passes this contract guard. These distinct
controls do not isolate a language or binding cost. Required RecordBatch and
Quixote Result inputs use the finite path; arbitrary C Streams retain streaming
semantics. Installation correctness does not establish a performance gain.
