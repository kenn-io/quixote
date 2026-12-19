---
type: Explanation
title: "Private numeric Parquet metadata"
description: "Plan private metadata handling for numeric Parquet files."
generated: { by: unknown/unknown, at: "2026-11-11T15:12:29Z", x-time-estimated: true }
---

# Private numeric Parquet metadata

Execute inline under #ynrq. Preserve the bounded-reader checkpoint and its
performance misses; do not change page buffering or scheduling in this increment.
Only the query/interchange API is public.

- [x] Add footer interpretation tests through MakeScan and real queries: required
  int64, signed logical/converted annotations, required field presence, flat
  schema shape, column paths/types, row/column counts and unsupported annotations.
  Keep existing multi-page, nullable, dictionary and cross-reader tests.
- [x] Parse the existing footer with the private generated Thrift types, then
  discard the generated object after building a small private schema/group/range
  representation. Preserve serialized-footer metadata accounting. This does not
  claim precise accounting of parser/plan allocations.
- [x] Remove FileMetaData, RowGroupMetaData, ColumnChunkMetaData and
  SchemaDescriptor use from planning/execution. Int64 decoders need only a
  nullable flag, row count and codec; the pinned numeric decoder factories accept
  a null ColumnDescriptor. Keep the official level/dictionary/codec dependency
  for its subsequent extraction.
- [x] Preserve selection pruning and selected-column codec/range validation.
  Reject inconsistent schema/path/type/count framing, missing required schema
  attributes, and unsupported logical annotations explicitly. Accept format
  versions 1 and 2; metadata statistics/indexes are not interpreted or retained.
- [x] Qualify native/plain/TBB, Python, ASan/UBSan and relocated installed
  consumers. Inspect the remaining link closure. Record exact source and test
  evidence; do not infer a speedup from removing facade objects.

Review focus: generated optional-field flags, logical/converted annotation
agreement, root/leaf distinctions, signed counts and range overflow, zero-row
groups, pruned columns, external/encrypted columns and cleanup on parse failure.

Completed on Linux. Native 26/26, ASan/UBSan 23/23, installed Parquet Python
97/97 each on plain/TBB/alternate-preloaded TBB, and relocated consumers pass.
The metadata-only executable links without Arrow/Parquet/Thrift shared libraries.
Evidence: build/private-metadata and build/qualify-install-jn1c1zgr; research
results/quixote-private-metadata-20261022. This completes the metadata increment,
not the standalone reader or the performance gate.
