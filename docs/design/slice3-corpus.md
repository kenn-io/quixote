---
type: Explanation
title: "Numeric Parquet corpus qualification"
description: "Qualify a numeric Parquet corpus against the standalone decoder scope."
generated: { by: codex/gpt-6.1-terra, at: "2026-12-19T08:30:48Z" }
---

# Numeric Parquet corpus qualification

Continue #ynrq inline, using the standalone-decoder checkpoint as the control.
The approved flat signed-int64, PLAIN/dictionary, V1/V2, uncompressed/ZSTD scope
stays fixed. Unsupported types/encodings are explicit errors.

- [x] Preserve small Arrow, DuckDB 1.4.4 and Polars 2.0.0 writer fixtures, with
  exact values and provenance. Use uv for the Python generators. Include nulls,
  multiple groups/pages, both codecs and dictionary/plain paths.
- [x] Use Apache parquet-testing at Arrow's pinned
  `56653c437c8092f704a092d0d1d4e600124cd49f`. Isolate supported flat-int64 columns
  from parquet-mr and malformed files by rewriting only footer metadata; preserve
  page bytes and verify their hashes. Record which original bad-data cases are
  inapplicable because their corruption lies in unsupported types/nesting.
- [x] Exercise the same files through the public native and Python scan APIs,
  checking ordered values, nulls, sparse filters, streaming ownership, errors
  and released reservations. Do not count schema rejection as decoder coverage.
- [x] Reproduce any reader defect before changing production code. Run native,
  sanitizer and installed Python/consumer checks; preserve evidence and update
  development status. Timing is required if a change affects the decoder's hot path.

Keep the corpus small and offline for normal tests. Generator dependencies are
test tooling only; no new engine dependency or public storage API is needed.

Qualified on Linux: native 29/29, ASan/UBSan 26/26, installed Parquet Python
109/109 on plain, TBB and alternate-preloaded TBB. The corpus caught an invalid
physical-type error being classified as unsupported; the two-line footer check
now returns Invalid. No scheduling or decoder hot-path change. Evidence is in
`build/parquet-corpus`, `build/qualify-install-ic1h81ak`, and research
`results/quixote-parquet-corpus-20261023`. The earlier performance checkpoint,
open spread-core regression and outstanding Apple qualification are unchanged.
