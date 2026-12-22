---
type: Guide
title: "Profile a query"
description: "Capture query operator timings, memory peaks, and execution traces, and compare saved profiles."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-22T09:36:27Z" }
---

# Profile a query

Run `profile = query.collect(profile=True).profile` and print `profile.summary()`
to inspect each operator's input and output rows, worker time, I/O, and
spilling. For structured output:

- `profile.to_dict()` returns counters and phase spans.
- `profile.to_chrome_trace_json()` writes a Perfetto timeline.
- `profile.to_otel_json()` formats traces for an OTLP/HTTP endpoint as
  `application/json`.

For streamed results, read `stream.profile` after EOF or `close()`.
`query.sink_parquet(path, profile=True)` returns the writer and query profile.

## Reading the counters

- **Wall time.** Sums across worker threads and can exceed elapsed query time.
- **Memory peak.** Records query working bytes while that operator allocates.
- **Parquet scans.** Record reads during execution; footer reads used to
  construct the query happen before profiling starts.
- **[Vortex](vortex.md) scans.** Vortex handles file I/O internally, so its scan
  reports zero physical reads and bytes.
- **`FilterAggregate`.** Measures a fused predicate and partial sum; its output
  row count is the rows that passed the predicate.
- **Trace limits.** Trace storage grows within the query memory budget. The
  timeline retains up to 65,536 phase spans and may retain fewer under memory
  pressure; `spans_dropped` counts the rest while operator counters continue. A
  retained profile counts toward the runtime's caller-held memory until you
  release it.

## Save and compare profiles

Save a profile bundle for a TPC-H query from the source checkout:

```sh
uv run --no-sync python benchmarks/tpch/profile.py --scale 10 --query Q09 \
  --data-dir build/tpch-data/sf10 --out build/q09-before
```

Pass `--query Q09,Q21` or `--query all` to write one subdirectory per query;
each TPC-H result must match its DuckDB reference answer. To profile your own
query, pass `--script query.py` defining `query(session)` returning a Quixote
query. Set `--threads`, `--io-threads`, `--memory-limit-gib`, and `--spill-dir`
to reproduce runtime settings, and `--cpu-profile` with the `profile` CMake
preset to collect native CPU samples.

Each bundle writes the top five operators by query CPU share in `summary.txt`,
counters in `profile.json`, OTLP traces in `otel.json`, a Perfetto timeline in
`trace.json`, and run settings in `metadata.json`. Capture a second run in
another directory to compare counters:

```sh
uv run --no-sync python benchmarks/tpch/profile.py \
  --compare build/q09-before build/q09-after --format markdown
```

The table reports after minus before and matches physical operators by ID, name,
detail, and parent. Added and removed operators appear on separate rows. Omit
`--format markdown` for plain text.
