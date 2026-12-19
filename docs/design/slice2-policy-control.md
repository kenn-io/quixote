---
type: Explanation
title: "Slice 2: page scheduler policy control"
description: "Plan policy controls for the Parquet page scheduler."
generated: { by: codex/gpt-6.1-terra, at: "2026-12-19T08:30:48Z" }
---

# Slice 2: page scheduler policy control

Use `superpowers:executing-plans` inline. Keep the development status;
repository instructions prohibit commits and delegation.

**Goal:** establish how much of checkpoint 20's excess TBB CPU survives the
existing fast-leave policy before changing Quixote's scheduling architecture.

**Architecture:** run the unchanged Acero page probe with Arrow, TBB automatic,
and TBB fast. Preserve both decoded and borrowed page modes. This control informs
the optional engine backend; it does not implement or qualify that backend.

**Stack:** pinned GCC-built probe, shared oneTBB 2023.1.0, mimalloc, Python standard
library drivers and the existing pprof installation.

**Spec:** `docs/design/engine.md`, “TBB integration in slice 2”; research plan
`docs/superpowers/plans/2026-10-12-arrow-execution.md`, checkpoint 20 follow-up.

## Constraints and comparison

- Preserve every checkpoint 20 source, binary, library, fixture and raw result.
  Verify its protected input hashes before and after execution.
- Required PLAIN int64 fixture: 4,194,304 rows, 32 row groups, x/y, x < 512,
  sum(x + y) = 1,609,564,160. CPU5/I/O3, eight contexts, 32,768-row morsels.
- All variants use the same executable, warm file, scratch and reduction loop.
  Two independently shuffled runs of seven paired blocks; seed and order recorded.
  Each isolated process runs 242 queries, each mixed process 248 long plus 128
  short queries at 2 ms intervals beginning at 100 ms. No profiling during timing.
- Report paired ranges, CPU/query, throughput, submission and scheduled p99,
  late arrivals, tracked pool bytes/allocations and RSS separately. A policy
  conclusion must reproduce in both runs; repeatable >5% regressions remain visible.
- Fast leave is a preview API tied to this pin, not the default or a portable ABI.
  No process-global TBB changes. No core dependency or backend-default change.
- Shared-host results qualify this workload only. Preserve contention evidence;
  do not infer blocked wall time or exact CPU cost from sampled stack percentages.

## Task: execute and explain the control

All paths below are in the research workspace unless noted otherwise.

- [x] Record the protected input hashes and current source/library identities in
  `results/checkpoint21-preflight/`. Run small required-int64 literal checks with
  both policies, both page modes and one/five workers; verify malformed pages fail
  normally. Keep commands, stdout and stderr even on failure.
- [x] Add `results/checkpoint21-run.py` using checkpoint 20's recorded commands.
  Execute two runs × seven blocks × two scenarios × two modes × three executors.
  Assert long/short literal sums, row groups, morsels and decoded-byte counters.
  Reject unexpected trace settings, partial work or a changed fixture/binary.
- [x] Add `results/checkpoint21-analyze.py`; require the full expected matrix.
  Emit paired policy and Arrow-reference comparisons for each independent run.
  Keep the decoded/borrowed comparison separate from the scheduler comparison.
- [x] Collect separate mixed-query profiles plus equal-work off controls for
  Arrow, automatic and fast in both page modes, using two diagnostic repetitions.
  Use the same calibrated work across cases, targeting 20 CPU seconds in the
  fastest case. Symbolize after timing. Report instrumentation overhead and the
  existing process-timer worker-selection limitation.
- [x] Write `notes/checkpoint21-results.md`, including reversals and the concrete
  implication for the optional Quixote executor. Freeze raw outputs, scripts,
  profiles, input hashes and an integrity manifest. Update the development status.

## Remaining slice 2 implementation

After this control, implement and qualify the optional stable-API executor behind
the existing private `Executor` contract. Keep I/O on its fixed pool, keep the
plain CPU pool as default, and test installed shared-runtime coexistence.
Then add multiple resumable contexts per query and a scheduled Parquet source
whose blocking reads and CPU decode occupy their respective runtime capacities.
An ordinary synchronous `BatchSource::Next()` cannot serve as that scheduler:
the current source path runs the entire callback on the I/O pool.

The source initially uses the official Parquet library in an optional component;
dependency extraction remains slice 3. Preserve ordered materialized output and
context-local reductions, first failure, cancellation/drain and Q/A/H accounting.
Finish the slice against tuned Acero and checkpoint 20 plus the materialized
in-memory control specified in the benchmark protocol. Missing a target directs
further Quixote work. This control alone does not close slice 2.

Completed 2026-10-18. Evidence and interpretation:
checkpoint 21.
The optional executor task is next; slice 2 remains open.
