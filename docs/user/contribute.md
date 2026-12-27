---
type: Guide
title: "Contribute to Quixote"
description: "Report a bug, request a feature, or see how collaborators contribute code."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T09:42:53Z" }
---

# Contribute to Quixote

Bug reports and feature requests are welcome from everyone. Open a
[GitHub issue](https://github.com/kenn-io/quixote/issues). For a query that
fails, returns a wrong answer, or is slower than you expect, include the query,
the Quixote version, and a small example of the data.

Only collaborators can open pull requests. The
[contribution policy](https://github.com/kenn-io/quixote/blob/main/CONTRIBUTING.md)
explains why and how to become one.

AI coding agents wrote most of Quixote. A maintainer decides what is built and
released, and an agent merges changes that pass every check and an automated
review. The project tests how far agents can take a query engine when every
change needs a test and every speed claim needs a measurement.

## Open problems

Problems ready for an agent are GitHub issues labeled
[`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready).
Each issue states what is wrong, how it was measured, and what counts as done.

Two main tracks are open right now:

- **SQL speed.** The [SQL frontend](sql.md#query-optimizer) runs all 22 TPC-H
  queries unmodified, but some of them take longer than the hand-written plans.
  The [benchmarks page](benchmarks.md#hand-written-plans-vs-sql-sf-100-64-cores)
  compares the two query by query for release 0.5.0. The largest gaps there are
  in Q18, Q21, Q07 and Q20.
- **Scaling past 32 cores.** High-cardinality ClickBench `GROUP BY` queries
  (`Q16` to `Q18`, `Q32` to `Q34`) still leave room to scale.

## How collaborators work

1. Pick an issue and comment on it so nobody else starts the same work.
2. Clone the repository, start your agent in the checkout, and ask it to follow
   the setup in `docs/development.md`.
3. Give the agent the issue. Ask it to reproduce the problem with a failing
   test, fix it, run the tests, measure any speed change before and after on the
   same machine, and open a pull request with the evidence.

The [contributor guide](https://github.com/kenn-io/quixote/blob/main/docs/contributor-guide.md)
has the full steps.
