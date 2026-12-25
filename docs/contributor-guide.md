---
type: Guide
title: "Contributor guide"
description: "Set up Quixote and make changes with coding agents, tests, and measurements."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-24T16:10:20Z" }
---

# Contributor guide

This guide is for collaborators. Only collaborators can open pull requests. The
[contribution policy](../CONTRIBUTING.md) explains why and how to become one.

Point a coding agent at an open problem. This repository supplies the
instructions, tests, and benchmark harness that keep the work honest.

Quixote is a research project as much as a query engine. It tests how far AI
coding agents can take systems software when held to strict rules for testing
and measurement. Coding agents wrote most of the code under
[AGENTS.md](../AGENTS.md), and a maintainer reviews and merges their work.

## Pick a problem

Open problems are GitHub issues labeled
[`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready).
Each issue states what is wrong, how it was measured, and what counts as done.

Two areas need the most work right now:

- **Closing the remaining SQL gap to hand-written plans.** Quixote runs
  DuckDB's unmodified TPC-H SQL with correct answers. It finishes all 22 SF 100
  queries inside the 8 GiB per-query budget in 13.01 s at 64 cores with 1.8 GiB
  peak memory, compared with 10.71 s and 1.4 GiB peak for the hand-written plans
  in `benchmarks/tpch/` (#119). The largest remaining gaps are Q18, Q21, Q07,
  and Q20, along with multi-key `GROUP BY` performance (#148).
- **Scaling past 32 cores.**
  [development-progress.md](development-progress.md) and open issue
  #151 list the queries and waits that still leave cores idle.

Comment on an issue before you start so two agents do not spend tokens on the
same work.

## Set up

You need [uv](https://docs.astral.sh/uv/), CMake 3.28 or later, Ninja, and a
C++20 compiler. The development build also uses `ccache` and, on Linux, the
`mold` linker. Put them on `PATH` or install them into `prefix/` inside the
checkout by following [development.md](development.md).

On Linux and macOS, once those tools are in place:

```sh
uv sync --managed-python --locked --no-install-project --group dev --group interop
cmake --preset dev && cmake --build --preset dev && ctest --preset dev
uv pip install --no-build-isolation --no-deps -e .
QUIXOTE_TEST_PARQUET=1 uv run --no-sync pytest
```

On Windows, follow the PowerShell and `clang-cl` setup in
[development.md#windows](development.md#windows). Your agent can also
run setup if you ask it to follow [development.md](development.md).

## Point your agent at it

Start your agent in the checkout. Codex and most other agents read
[AGENTS.md](../AGENTS.md); Claude Code reads it through [CLAUDE.md](../CLAUDE.md).
Give the agent the issue with a prompt like this:

> Read AGENTS.md and issue #N. Reproduce the problem first and write a test
> that fails because of it. Fix it, run the native and Python test suites, and
> if the change is about speed, measure it before and after on the same
> machine. Record the result in docs/development-progress.md and open a pull
> request that shows the evidence.

Let your agent read all of AGENTS.md. Most rules exist because an earlier agent
made that mistake.

## What a good pull request has

- **One problem.** Put unrelated fixes in their own pull request.
- **A test that failed before the change.** Speed changes must also keep
  answers right. The TPC-H runners check every result against a reference.
- **Measurements you can repeat.** Name the machine, core count, command, and
  commit for both sides of a comparison. Numbers from a quick script are fine as
  a diagnostic if you label them as one. Published charts come only from
  `benchmarks/tpch/suite.py`. Never estimate or invent a number.
- **The limits.** Say what you did not check and what got slower. Keep adverse
  results; they are research findings too.
- **Who wrote it.** Add a `Co-authored-by` trailer naming the agent and model so
  the history records which agents did what.

A maintainer reviews every pull request. Expect questions about evidence before
questions about style.

## Run the benchmark yourself

```sh
uv run benchmarks/tpch/run.py --scale 10
```

This command builds Quixote with release flags, generates the data, checks every
answer, and times five engines by default: Quixote, Polars, DuckDB, Acero, and
DataFusion. The [benchmarks page](https://quixote.sh/benchmarks/) explains how
the published numbers were measured.

## License

Contributions are accepted under the [MIT License](../LICENSE).
