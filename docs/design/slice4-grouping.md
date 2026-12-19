---
type: Explanation
title: "Numeric grouped aggregation"
description: "Plan numeric grouped aggregation within existing execution contracts."
generated: { by: codex/gpt-6-astra, at: "2026-11-16T22:55:19Z", x-model-estimated: true }
---

# Numeric grouped aggregation

Execute inline under #fax2, using the existing C++20/PMR/exception contracts in
`engine.md`. This increment implements grouping; the streaming Parquet writer
remains a separate part of the same milestone. No new dependency or executor.

The initial lookup decision below is superseded by the
[Acero batch lookup decision](group-index.md#acero-batch-lookup). Production
still uses this original lookup while that port is developed and qualified.

## Decisions and port size

Support one or more int64/boolean key expressions, including aliases and nulls.
Nulls compare equal for grouping, separately from zero/false. Output columns are
keys followed by aggregates; names must be unique. Aggregates are int64 sum,
valid-value count, and row count. Sum ignores nulls, yields null for an all-null
group, and wraps modulo 2^64. Empty input yields no groups. Empty aggregate lists
return distinct keys. Group order is unspecified. Operators after aggregation
remain explicitly unsupported, as for the current global reduction.

C++ adds `Query::GroupBy(vector<Expr> keys, vector<Expr> aggregates)`. Python adds
`query.group_by(*keys).agg(*aggregates)`; strings denote key columns, and existing
expressions supply computed keys/values. The group-by builder owns the query and
session through the same GIL-safe lifetime wrapper as other Python queries.

Ruling: use a private flat map from fixed numeric tuples to dense uint32 group
IDs, with contiguous key/validity/aggregate arrays and context-owned PMR storage.
Port Arrow's integer hash and combination primitives; reuse Quixote's expression
loops and Accumulator semantics. The exact clean-pin fragments, hashes and
original includes are in `slice4-grouping-provenance.json` (154 physical lines
to inspect, of which 21 are hash primitives). The count/sum code is a behavioral
reference; builders, Datum, ExecSpan, registry, generic row encoding and SwissTable
are not imported. All replacement includes are standard C++ plus existing
Quixote batch/expression/memory/error headers. Estimate 400–600 production lines
across state, kernels, orchestration and bindings, rather than the 14,639-line
generic surface. Tests target observable grouping, not hash values or layout.

Alternatives: std::unordered_map is smaller to implement but adds per-group node
allocation and variable-key ownership. Porting generic SwissTable/row encoding
adds machinery for unsupported types and complicates budget/error ownership.
The selected fixed-key map has a bounded scope and can be replaced privately if
measurements show poor probing or merge cost. This is an implementation decision,
not a claim that it outperforms the other algorithms.

Each context ingests at most 32,768 rows per invocation. After all input is done,
context zero drives finalization, using the largest local table as the merge
destination. Merge at most 32,768 source groups per invocation, free each consumed
local table, then drop index/scratch storage before output. Emit at most 32,768
groups per output batch with the existing one-batch streaming queue. Every
returned batch owns its storage. No waiting for previously delivered results.
Collect retains output within its budget. Failure leaves state destructible and
preserves the first query error. No spilling; budget exhaustion is ResourceLimit.

## Implementation and evidence

- [x] Add `tests/native/grouping_test.cc` and `tests/python/test_grouping.py`.
  Literal tuples cover null keys versus zero, boolean/multiple/computed keys,
  all-null sums, empty input, duplicate names and modular overflow. Include
  sliced/unaligned input, multiple contexts, high cardinality, skew, source
  failures/cancellation, PMR exhaustion and retained multi-batch output.
  First native build must fail because GroupBy is absent.
- [x] Implement binding in `expression.{h,cc}` and `query.{h,cc}`, preserving
  filter/project fusion and pruning key/aggregate dependencies for Parquet.
  Add private `grouping.{h,cc}` for dense state and hash lookup; extend existing
  expression loops in `kernels.cc` for group IDs and per-group accumulation.
- [x] Add bounded merge/output phases in `pipeline.cc`; extend Python bindings
  and public API documentation. Exercise both in-memory and Parquet query paths,
  native plain/TBB and the Python Arrow C Stream consumer.
- [x] Run native, sanitizer and installed-wheel/consumer gates. Measure grouped
  ingestion, merging and end-to-end execution independently on low/high/skewed
  cardinality before making a speed claim. Preserve source/binaries/raw results,
  update #fax2 and the development ledger. Leave #fax2 open for the writer.

Review focus: dirty values behind null bits must not split a null group; filters
and renamed keys must prune the correct Parquet columns; rehash/merge allocation
failures must release reservations; cancellation must drain during finalization;
slow consumers must not stop unrelated queries on the one-worker runtime.
