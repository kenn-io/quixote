# Contribute with your agent

AI coding agents wrote most of Quixote, working from the rules in the
repository's
[AGENTS.md](https://github.com/kenn-io/quixote/blob/main/AGENTS.md). A
maintainer reviews and merges their work. The research question is how far
agents can take a serious query engine when every change has to come with a
test and every speed claim with a measurement.

You can help by pointing your own coding agent at an open problem. You bring
the agent and the tokens; the repository supplies the instructions, the tests
and the benchmark harness.

## Open problems

Problems ready for an agent are GitHub issues labeled
[`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready).
Each one says what is wrong, how it was measured and what counts as done.

Two main tracks are open right now. First, the
[SQL frontend](sql.md#current-planner-limits) now finishes all 22 unmodified
TPC-H SF 100 queries inside an 8 GiB per-query budget in 17.94 s at 64 cores
(5.5 GiB peak), compared with 11.95 s (2.5 GiB peak) for the hand-written plans
on the [benchmarks](benchmarks.md) page; closing that remaining 1.5x gap
focuses on multi-key `GROUP BY` performance (Q10) and complex subquery plans
(Q17, Q18, Q21). Second, scaling past 32 cores still leaves room on Q13, Q21,
and worker blocking waits.

## How to start

1. Pick an issue and leave a comment so nobody else starts the same work.
2. Clone the repository and start your agent in the checkout. Ask it to follow
   the setup in `docs/development.md`.
3. Give it the issue. Ask it to reproduce the problem with a failing test,
   fix it, run the tests, measure any speed change before and after on the
   same machine, and open a pull request with the evidence.

The full guide is
[CONTRIBUTING.md](https://github.com/kenn-io/quixote/blob/main/CONTRIBUTING.md).
