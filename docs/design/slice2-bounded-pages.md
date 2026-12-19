---
type: Explanation
title: "Bounded Parquet input implementation plan"
description: "Plan bounded Parquet input for the second engine slice."
generated: { by: unknown/unknown, at: "2026-11-11T15:12:29Z", x-time-estimated: true }
---

# Bounded Parquet input implementation plan

Execute inline under the repository instructions, including the commit policy.
No delegation unless requested.
Spec: [engine.md](engine.md); goal: [../development-goal.md](../development-goal.md).

Replace whole-column input allocation with sealed, contiguous page/range windows.
Keep the same context count and query semantics. This brings forward the approved
generated Thrift types/runtime from slice 3, while retaining official metadata,
level/dictionary decoders and codecs. Core and public APIs do not change.

- [x] Add a real multi-page, single-row-group stream test with a query budget
  smaller than one encoded column. Retain every returned batch, destroy the
  runtime, and compare every value. Check reads run on I/O workers, bounded read
  size, aggregate correctness, and accounting after completion. Observe failure
  against the whole-chunk reader before implementation.
- [x] Vendor the clean pinned generated Parquet types under a private namespace;
  record hashes/edits. Vendor only pinned Thrift 0.24.0 compact-protocol and memory-transport sources
  under a private namespace, compiling them into the Parquet archive. Require
  neither external Thrift nor Boost; cover installed consumers and wheels.
- [x] Implement `src/parquet/page.h/.cc`: a range cursor using 16 KiB header
  lookahead and growing to
  fit the current page plus lookahead, rather than retaining large overlaps
  between borrowed pages. Cap headers at 16 MiB;
  bound every range by the column extent and charge allocations before reads.
  Return pending ranges explicitly. Catch Thrift end-of-input only at the
  incremental parser boundary; other malformed data fails immediately. Sealed
  windows may be shared by pages and output; never overwrite exported storage.
- [x] Refactor `Int64Column` to accept prepared pages, decompress on CPU, and
  keep dictionary/definition/value cursors per context. Remove synchronous
  `PageReader` usage and duplicate parsing. Preserve PLAIN/dictionary, V1/V2,
  required/nullable validation, including discarded rows. Fail oversized pages
  through the real query budget. All selected columns must have a current page
  before yielding rows; choose the earliest page boundary. Value hydration stays
  predicate-first; deferring output-only payload I/O is a later experiment.
- [x] Update `scan.cc` to schedule pending reads together on the I/O pool,
  resume CPU work after completion, and release consumed pages before refill.
  Preserve one-worker progress, cancellation/drain, row order and bounded output.
- [x] Run native and Python behavior, sanitizer and installed-package gates.
  Exercise mismatched column page boundaries, small compressed pages, large
  pages, truncation, invalid indices and retained results beyond the budget.
- [x] Compare the preserved whole-chunk probe with the new probe at fixed
  contexts and affinity. Record actual peak working/held memory, throughput,
  CPU/query and mixed tails. Keep regressions; no performance claim from plumbing.

Review focus: header/body crossing a range boundary; dictionary pages followed
by empty or differently encoded data; V2 level-prefix bounds; retained aliased
windows during refill; cancellation while multiple selected reads are pending.
Read-ahead may retain unused bytes from a window, so report physical ownership
and not just logical value bytes. Large single pages remain budget-limited.

Checkpoint: implementation and Linux qualification complete on 2026-10-22;
performance acceptance remains open. Peak owned bytes fall about threefold,
but the mixed screen loses spread-core throughput. No default executor or
scheduling policy changed. Smaller lookahead, aggregate wake suppression,
next-page prefetch and a minimum 256 KiB window were not retained. Evidence and
limits are in [the development ledger](../development-progress.md) and research
`notes/quixote-bounded-pages-20261022.md`. This plan's comparison task does not
close the overall goal.
