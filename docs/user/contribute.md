---
type: Guide
title: "Contribute with your agent"
description: "Pick an open issue and contribute code with a coding agent, tests, and measurements."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-22T09:36:27Z" }
---

# Contribute with your agent

Contribute to Quixote by pointing your coding agent at an open problem. You
bring the agent and the tokens; the repository supplies the rules in
[AGENTS.md](https://github.com/kenn-io/quixote/blob/main/AGENTS.md), the tests,
and the benchmark harness.

AI coding agents wrote most of Quixote, and a maintainer reviews and merges
their work. The project tests how far agents can take a query engine when every
change needs a test and every speed claim needs a measurement.

## Open problems

Problems ready for an agent are GitHub issues labeled
[`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready).
Each issue states what is wrong, how it was measured, and what counts as done.

Two main tracks are open right now:

- **SQL planner speed.** The [SQL frontend](sql.md#query-optimizer) finishes all
  22 unmodified TPC-H SF 100 queries inside an 8 GiB per-query budget in 13.01 s
  at 64 cores with 1.8 GiB peak memory, compared with 10.71 s and 1.4 GiB peak
  for the hand-written plans on the [benchmarks](benchmarks.md) page. Closing
  that remaining 1.21x gap focuses on Q18, Q21, Q07, and Q20.
- **Scaling past 32 cores.** High-cardinality ClickBench `GROUP BY` queries
  (`Q16` to `Q18`, `Q32` to `Q34`) still leave room to scale.

## How to start

1. Pick an issue and comment on it so nobody else starts the same work.
2. Clone the repository, start your agent in the checkout, and ask it to follow
   the setup in `docs/development.md`.
3. Give the agent the issue. Ask it to reproduce the problem with a failing
   test, fix it, run the tests, measure any speed change before and after on the
   same machine, and open a pull request with the evidence.

Read the full guide in
[CONTRIBUTING.md](https://github.com/kenn-io/quixote/blob/main/CONTRIBUTING.md).
