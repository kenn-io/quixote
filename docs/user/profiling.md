---
type: Guide
title: "Profile a query"
description: "Capture query operator timings, memory peaks, and execution traces, and compare saved profiles."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T09:42:53Z" }
---

# Profile a query

Run `profile = query.collect(profile=True).profile` and print `profile.summary()`
to inspect each operator's input and output rows, worker time, I/O, and
spilling. For structured output:

- `profile.to_dict()` returns counters and phase spans. `profile.to_json()` returns
  the same as a string.
- `profile.to_chrome_trace_json()` returns a timeline as JSON. Save it to a file
  to open in Perfetto.
- `profile.to_otel_json()` returns OTLP JSON that you can send to an OTLP/HTTP
  trace endpoint as `application/json`.

For streamed results, read `stream.profile` after EOF or `close()`.
`query.sink_parquet(path, profile=True)` returns the writer and query profile.

The unit is in the name. The attributes `profile.total_wall_ms` and
`profile.total_cpu_ms` are milliseconds. All times in `to_dict()` and `to_json()`
are nanoseconds: `total_wall_ns` and `total_cpu_ns`, and `wall_ns`, `cpu_ns` and
others for each operator.

## Reading the counters

- Operator wall times sum across worker threads and can exceed elapsed query
  time.
- `query_threads` is how many of the `cpu_threads` the query took at most. If it took fewer than one
  for each core because it is small, `estimated_cpu_ns` is
  [the estimate behind it](python.md#how-many-threads-a-query-takes), and otherwise 0.
- An operator's memory peak records query working bytes while that operator
  allocates.
- A Parquet scan records reads during execution. Footer reads used to construct
  the query happen before profiling starts.
- [Vortex](vortex.md) handles file I/O internally, so its scan reports zero
  physical reads and bytes.
- `FilterAggregate` measures a fused predicate and partial sum. Its output row
  count is the number of rows that passed the predicate.
- A table with 0 rows was not read, because a `LIMIT` had enough rows or the other
  side of a join had none. Its row groups do not count as skipped.
- Trace storage grows within the query memory budget. The timeline retains up to
  65,536 phase spans and may retain fewer under memory pressure.
  `spans_dropped` counts the rest, while operator counters continue throughout.
  A retained profile counts toward the runtime's caller-held memory until you
  release it.

## Save and compare profiles

Save a profile bundle for a TPC-H query from the source checkout:

```sh
uv run --no-sync python benchmarks/tpch/profile.py --scale 10 --query Q09 \
  --data-dir build/tpch-data/sf10 --out build/q09-before
```

Pass `--query Q09,Q21` or `--query all` to write one subdirectory per query.
Each TPC-H result must match its DuckDB reference answer. For your own query,
pass `--script query.py` and define a function named `query(session)` that
returns a Quixote query. Set `--threads`, `--io-threads`, `--memory-limit-gib`,
and `--spill-dir` to reproduce runtime settings. Use `--cpu-profile` with the
`profile` CMake preset to collect native CPU samples.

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
