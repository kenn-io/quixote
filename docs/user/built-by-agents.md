---
type: Guide
title: "Built by coding agents"
description: "How coding agents write, test, and benchmark Quixote under maintainer direction."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-29T16:35:00Z" }
---

# Built by coding agents

Coding agents wrote the Parquet V1/V2 reader and writer, AVX2 and NEON
operators, DPccp join ordering, hash-join spilling, and ADBC driver. A
maintainer decides what is built and released. An agent merges changes that
pass every check and an automated review.

The repository supplies the rules and the verification harness:

- `AGENTS.md` (and `CLAUDE.md`) requires a failing test before each fix, a
  DuckDB reference check for every benchmark query, and a quiet
  machine for every comparison with other engines.
- `cmake --preset dev` builds fast incremental C++20 binaries with `ccache` and
  `mold`, and `ctest` plus `pytest` verify native, sanitizer, and Python paths.
- `benchmarks/tpch/profile.py` exports Perfetto timelines and diffs operator
  CPU and memory between before and after.

Right now the main open work is closing the remaining gap between SQL and
hand-written plans, speeding up multi-key and string `GROUP BY`, and scaling
past 32 cores. Open issues labeled
[`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
each give a baseline measurement and what counts as done.

Bug reports and feature requests are welcome from everyone. Only collaborators
can open pull requests. [Contribute to Quixote](contribute.md) explains both.
