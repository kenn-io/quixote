---
type: Explanation
title: "Standalone numeric Parquet decoding"
description: "Plan standalone decoding for numeric Parquet data."
generated: { by: unknown/unknown, at: "2026-11-11T15:12:29Z", x-time-estimated: true }
---

# Standalone numeric Parquet decoding

Execute inline under #ynrq. Keep the private-metadata snapshot as the control;
leave scheduling and page-window policy unchanged.

- [x] Test hybrid RLE across split reads, all dictionary widths, zero-width runs,
  literal padding, truncated and invalid runs, and invalid discarded indices.
  Use literal wire examples and bit-at-a-time fixtures, plus Arrow-written
  files through the query API.
- [x] Implement a private flat-level/index decoder. Retain dictionary page bytes
  as immutable budgeted storage; remove the Arrow allocator adapter. Keep PLAIN
  borrowed output and sparse hydration. No Arrow object model or new public API.
- [x] Replace the codec wrapper with Zstandard 1.5.7's C API and PIC static
  archive. Keep compression workspace accounting unchanged (outside the query
  ledger); decoded pages remain budgeted. No external Thrift runtime.
- [x] Separate fixture/reference SDK dependencies from the reader's CMake link
  closure. Build installed native and Python readers with Arrow/Parquet discovery
  disabled, and run real scans without their shared libraries. Retain explicit
  host-first SDK coexistence coverage.
- [x] Run native, uv Python, sanitizer and installed-package checks. Measure
  decoding against the preserved implementation before claiming performance;
  record any regression and keep the existing performance gate open.

Wire contract: https://parquet.apache.org/docs/file-format/data-pages/encodings/.
Supported data remain flat signed int64, PLAIN/dictionary, V1/V2, uncompressed
and ZSTD. Bit unpacking specializes on width for blocks; partial reads retain
their position without allocating. Failures throw at decode/batch boundaries.


Qualified on Linux with the decoder-only static Zstandard build at `-O2`.
Native 27/27, ASan/UBSan 24/24, installed Parquet Python 97/97 each for plain,
TBB and alternate preloaded TBB. Standalone native and wheel builds disable
Arrow/Parquet discovery; a bare Python environment executes collect and stream.
The static codec and supplied SDK/TBB libraries are not sanitizer-instrumented.

Evidence: `build/standalone-decoding`, `build/qualify-install-_hjtw4p1`, and
research `results/quixote-standalone-decoding-20261023`. Three randomized paired
blocks with one caller/CPU worker/I/O worker show throughput ratios 0.981–1.097
across four warm-file shapes and two executors. This is a decoder extraction
screen, not the mixed-workload Acero gate. Slice 3 stays open for the broader
cross-writer/bad-data corpus; Apple qualification and #n7jr remain open.
