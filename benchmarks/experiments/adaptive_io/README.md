# Latency-triggered read-ahead

The matched fresh-input study finds Apple plain scalar queries around 32 ms
versus the page control's 21 ms, with similar storage volume. Existing traces
show 512 reads: warm durations all under 34 us, cold almost all over 64 us.
Earlier unconditional larger windows hurt warm throughput and increase memory.

Prototype: two consecutive >=64 us blocking reads in a context enable a bounded
512 KiB read preference on Apple. Linux retains its original policy because
the first cross-platform screen regressed cold throughput. Each row group
resets the policy. Only scalar reductions whose complete bound fits the current
unused grant enable observation; materialization, unknown/compressed bounds and
tight budgets retain the original path. Ownership, ordering, cancellation, read
range checks and resource caps remain unchanged. No public option/dependency.
All observation fields, timing and virtual hooks compile out on Linux. Its final
installed SDK and public probe match the exact parent bytes.

Tests cover sustained slow I/O versus warm/jitter costs through actual read
ranges and decoded values, plus existing tight budgets, malformed framing,
retained output and cancellation. Qualify native and fatal sanitizers on both
hosts in existing slots before measurement. Preserve the parent source/SDK/probe.
Compare exact parent/candidate warm and fresh scalar queries, plain/TBB, then
mixed/wider and original controls if the screen warrants it. Reject repeated
CPU/latency losses; this prototype is not accepted from fewer reads alone.

The current staged Apple prototype also coalesces unparsed, exactly adjacent
selected column chunks after the slow initial probes, capped at 4 MiB. It uses
the same complete-grant certificate, allocates on the admitted I/O task and
shares immutable slices between page readers. Gaps, oversized ranges,
materialization and insufficient grants retain the existing reader. Native
fixtures cover physical/query order differences, fallbacks and cancellation
followed by a read failure. Keep the qualified 512 KiB image as the control.
Cold gains over that parent do not satisfy the original Acero/page gate.

The current prototype shares slow-read learning across contexts of one query.
Each group revalidates its range on CPU; an admitted I/O task can fill the
separate range buffer directly, and CPU later seals/adopts its column slices.
Parsing a cached header ends that group's eligibility. New queries start without
the hint, and the per-group 512 KiB fallback streak resets. This reduces repeated
probes but can increase live input buffers. It remains staged against the full
performance, memory and mixed-query latency gates.

Two independent seven-block confirmations validate 560 processes across both
hosts. Apple plain cold throughput improves 25.5/25.6% with 11% less CPU; warm
throughput stays within 1%. Its final probe is byte-identical to the measured
512 KiB candidate. Both hosts pass 59 native, 58 fatal-sanitizer, 1,159 installed
Python and 19 C++ consumer checks. The earlier cross-platform variants and their
adverse latency results remain preserved. This does not accept the underlying
experimental runtime or close the original Acero/page gates.

`trace-apple.toml` uses the exact parent and candidate programs without rebuilding.
The four traces show 512 warm reads for both, and 512/256 cold reads with identical
bytes. They explain the changed request pattern, not unprofiled timing. The full
record is `notes/quixote-adaptive-io-20261108.md` in the research workspace.
