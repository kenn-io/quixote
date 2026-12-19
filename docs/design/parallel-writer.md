---
type: Explanation
title: "Parallel Parquet preparation implementation plan"
description: "Plan parallel Parquet preparation within existing query and memory contracts."
generated: { by: codex/gpt-6.1-terra, at: "2026-12-19T08:30:48Z" }
---

# Parallel Parquet preparation implementation plan

Execute inline with the executing-plans skill under #c2vs and `engine.md`.
This is an implementation decision within the authorized performance goal;
the query API, working-budget and atomic-publication contracts remain binding.
Use C++20, PMR, the existing runtime/optional TBB and the pinned static Zstd.
No new pool, dependency, public facade, commits or delegation.

## Decision and ownership

The frozen writer encodes columns serially. Four-worker compressed throughput
is 0.451–0.551x Arrow WriteRecordBatch on the two-column screen. Use parallel
columns within one row group first. Parallel row groups would expose more work
for narrow schemas but multiply retained group inputs; defer that choice until
this smaller step is measured. Nested codec/Arrow pools would bypass admission
and are excluded by the engine contract.

Private `QuerySink::Prepare` gains a preparation-context index. `StartSink`
accepts the desired count and clamps it to CPU capacity and max_contexts.
SinkFactory receives the selected count. Producers retain their existing context
calculation. Thus max_contexts=1 stays a sequential preparation control; the
Parquet sink requests at most the number of columns. One extra context owns I/O.
Change all private callers directly, with no compatibility overloads.

One preparation context gathers row-group input. Each preparation context owns
a stable ColumnEncoder (page buffers, chunk, cursors, codec context). A PMR deque
constructs these immovable states once; Zstd callback addresses never move.
Available contexts claim successive column ordinals. Input slices and row count
are immutable during encoding. Encode outside the coordinator mutex. Publish a
ready flag under that mutex only after the context stops reading group storage.
After publishing, the invocation touches no column/group state before returning.

The I/O context consumes only the next column ordinal, moving its bytes into one
accepted I/O closure. That releases the preparation slot for another column.
It assigns offsets and appends footer summaries in physical/schema order.
At most P chunks exist in preparation slots (working or ready), plus one accepted
I/O chunk. There is no additional unbounded completion queue. The last column
handoff releases group inputs and permits gathering the next group while its
write runs. All old encoders have published before this barrier advances.

At EOF the gatherer serializes the footer only after all groups have handed off.
Other preparers wait during footer construction, then finish. The ordered I/O
context writes footer/trailer, closes and publishes; no later write can overtake
an accepted one. Cancellation stays atomic and nonblocking; the existing runtime
preserves the first error and drains all accepted tasks before RAII cleanup.
Never call QueryState::Wake while holding the output/coordinator mutexes.

The initial candidate keeps one page per invocation to isolate parallelism.
If measured scheduler/cache costs remain, separately test bounded multi-page
quanta, preserving cancellation/fairness and the single-worker control. Do not
attribute migration or TBB idle CPU solely from stripped libc profile symbols.

## Tasks and verification

- [x] Change `src/sink.h`, `src/query.{h,cc}` and native sink fixtures. Add a
  deterministic test with two preparation contexts meeting at a latch on two CPU
  workers, while the real source and ordered I/O complete. Check context identity,
  no concurrent entry of a context, progress, cancellation and released Q/H. Watch
  this test fail before implementing. Run plain/TBB sink tests.
- [x] Refactor `src/parquet/write.cc` into stable context-owned encoders and a
  row-group coordinator. Extend native writer tests before changing behavior:
  four CPU workers, more columns than preparers, odd page/group/batch boundaries,
  skewed required/nullable/all-null columns, bounded slow writes, short-query
  progress, failures and cancellation. Cross-read exact results with Arrow and
  Quixote. Keep the existing serial, codec/footer exhaustion and empty tests.
- [x] Measure the pure-parallel candidate against the frozen writer and both
  Arrow controls, with identical files/resources/placement. Preserve adverse
  results, and profile unresolved costs separately from primary timings. Apply
  a measured quantum/locality change only with a discriminating experiment.
- [x] Qualify native/Python, sanitizer, installed static consumers and wheels;
  run the reader/query regression screen. Update public docs for max_contexts,
  measured memory bounds and limitations. Freeze exact source/binaries/logs,
  update the development status. Native Apple remains a separate gate.

Review focus: a later ready column cannot overtake an earlier slow one; a writer
handoff cannot free inputs still read by an encoder; a slot cannot be reused by
two contexts; blocked I/O must not trigger a busy CPU loop; allocation/source/I/O
failure cannot publish a partial destination. Exercise these through real query
execution and external reader checks, not source-text assertions.

## Implementation decisions and evidence

The sink test first failed to compile against the old private interface. It now
verifies simultaneous preparation on two distinct CPU workers, exclusive context
entry, real source/I/O completion, cancellation and released charges on both pools.
Expanded writer tests use nine columns with three preparers and odd page/group/
batch boundaries; external Arrow and Quixote readers verify every value and null.
Blocked real writes drain CPU work, allow a short query to complete, and exercise
write/close failure and cancellation without publishing a partial destination.

Ruling: retain one page per preparation invocation. A separate 32K-row target
rounded up to whole pages did not improve the compressed throughput screen and
worsened scheduled short-query latency. Its source, binaries and adverse results
remain in `build/parallel-writer`; it is not part of the selected implementation.

Ruling: leave the executor policy unchanged. TBB yielding is visible in symbolized
worker-wait/stealing stacks. Diagnostic CPU-location sampling showed fewer CPU
changes for the plain pool, so migration frequency does not explain its slower
compressed writes. Those traces are instrumented diagnostics, not primary timings.
The plain-pool short-query tail under parallel writes needs further investigation;
isolated writer throughput does not close #c2vs or the broader #n7jr gate.

Review was performed inline against the frozen writer source and the runtime/file
boundaries, following the user's no-delegation instruction. In particular, ready
publication is the last access to group/encoder storage in that invocation, and
group inputs are released only after all columns have been handed off. The
existing runtime prevents concurrent re-entry of a context and drains accepted
I/O before destruction. This is an author review, not an independent review.

Final Linux checks: native 38/38, ASan/UBSan 33/33, focused plain-pool TSan 2/2,
local Python 125/125. Installed qualification `build/qualify-install-ha19k5q3`
passes standalone consumers, source-archive wheels and all 125 Parquet Python
tests with plain, TBB and alternate-preloaded TBB. External libraries are not
sanitized. The reader/query regression screen stays within 1.5% in paired median
wall/CPU versus the frozen writer. The development ledger and research checkpoint
retain exact measurements; Apple and performance acceptance remain open.
