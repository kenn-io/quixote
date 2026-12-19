---
type: Explanation
title: "Collection completion without a second worker handoff"
description: "Reduce runtime handoff delays by completing collections without a second worker handoff."
generated: { by: codex/gpt-6.1-terra, at: "2026-12-19T08:30:48Z" }
---

# Collection completion without a second worker handoff

This private runtime change (#ympc) follows the measured #c2vs/#n7jr handoff delays.
Execute inline under the existing engine contracts. No new public API, executor
policy, dependency or memory-accounting rule.

## Decision

A completed collection currently waits for the caller to export the table and
set `delivered`, then resumes producer contexts just to return Finished. A real
one-worker test demonstrates that Finish blocks behind an unrelated task even
after the complete table is ready. Both plain and TBB fail that test.

After transferring the complete table to held results, the collecting caller
will request successful query completion directly. A private FinishOutput method
sets the active query terminal and pumps finalization, preserving any first
error. Accepted CPU/I/O work still drains before the reservation is released or
Finish returns. An accepted callback that later throws or a cancellation before
finalization must still win over success. Pending, unaccepted work need not start
after the full result has been handed off.

Remove the delivered flag. Collected producers wait after publishing their
complete table, then the runtime drains them without another invocation. Stream
pulls retain their existing bounded-slot/backpressure/wake behavior. Output stays
in Q until the actual caller handoff; H and queued-admission checks do not change.

Alternatives tested separately: unconditional worker yield helps parallel-write
tails but hurts serial preparation. Yield only with queued work and another
active worker also loses the broader confirmation: Parquet short-query actual
and scheduled p99 increase about 17%, despite gains on writes and materialized
queries. Neither pool change is retained. Raw diagnostics and all rejected
candidates remain under `build/scheduling-trace`.

## Implementation and verification

- [x] Add the real one-worker collection test before implementation. Wait for
  the complete output, occupy the only worker with unrelated work, and finish
  the collection. Assert exact sum and Q/H/reservation transfer; always release
  the blocked worker on failure. Both executors fail the old handshake.
- [x] Add private FinishOutput and remove delivered/extra wake. Test accepted
  I/O lifetime, successful drain, late failure, cancellation and first-error
  preservation. Keep runtime/collection output accounting and retained ownership.
- [x] Run native, sanitizer, Python and installed consumer/wheel qualification.
  Compare uninstrumented matched writer and memory/Parquet query workloads with
  the frozen parallel-writer control, including short-query scheduled/actual p99.
  A functional completion improvement is not evidence that all latency is fixed.
- [x] Review the terminal-state transition, accepted-task drain, cancellation
  race and grouped/empty output paths. Preserve exact sources, binaries, commands
  and adverse results; update the development status. Keep the full goal active.

The selected implementation adds nine net source lines across five private files.
The new runtime test covers success, late accepted-I/O failure, cancellation and
cancel-then-late-error, retaining the payload and reservation until drain. Native
38/38, ASan/UBSan 33/33 and focused plain TSan 4/4 pass.

Two independent seven-block mixed screens compare the unchanged-pool control
with direct completion. Throughput and CPU paired medians remain within 2%.
Actual short-query p99 improves across all four shapes in series A, but writer4
and memory regress in series B. Scheduled memory p99 rises about 4% in both.
This is a verified removal of a worker dependency, not an accepted general
latency improvement; the broader performance gate remains open.

Installed qualification `build/qualify-install-1pb9dsms` passes all 125 Parquet
Python tests on plain, TBB and alternate-preloaded TBB, plus static consumers,
source-archive wheels and dependency/load-order checks. The local uv editable
installation also passes 125 tests. Isolated memory/Parquet screens at one/four
workers stay within 2% in paired median wall/CPU. External libraries are not
sanitized; Apple qualification is still outstanding.

Author review checked the terminal transition under the runtime mutex, late
errors before Finalizing, accepted-task counts, grouped/empty collections and
unchanged stream backpressure. Finalization still owns capture destruction
outside runtime locks; a success request never clears the first error. No new
pool policy or diagnostic hooks are present in production. Review was inline
under the no-delegation policy, not an independent review.
