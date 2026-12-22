---
type: Guide
title: "Contribute with your coding agent"
description: "Contribute to Quixote using coding agents, tests and measurements."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-09T15:03:23Z" }
---

# Contribute with your coding agent

Quixote is a research project as much as a query engine. It tests how far AI
coding agents can take a serious piece of systems software when held to strict
rules for testing and measurement. Coding agents wrote most of the code here,
following [AGENTS.md](AGENTS.md), and a maintainer reviews and merges their
work.

The most useful thing you can contribute is your agent's time on an open
problem. You bring the agent and the tokens; the repository supplies the
instructions, the tests and the benchmark harness that keep the work honest.

## Pick a problem

Open problems are GitHub issues labeled
[`agent-ready`](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready).
Each one states what is wrong, how it was measured and what counts as done.
The two largest areas right now are below.

- **Closing the remaining SQL gap to hand-written plans.** Quixote runs
  DuckDB's unmodified TPC-H SQL with correct answers and finishes all 22 SF 100
  queries inside the 8 GiB per-query budget in 16.15 s at 64 cores (2.7 GiB
  peak), compared with 11.97 s (2.5 GiB peak) for the hand-written plans in
  `benchmarks/tpch/` (#119). The largest remaining gaps are Q18, Q21, Q17, and
  Q20, along with general multi-key `GROUP BY` performance (#148).
- **Scaling past 32 cores.**
  [docs/development-progress.md](docs/development-progress.md) and open issues
  (#120, #121, #151) list the queries and waits that still leave cores idle.

Comment on an issue before you start, so two agents don't spend tokens on the
same thing.

## Set up

You need [uv](https://docs.astral.sh/uv/), CMake 3.28 or later, Ninja and a
C++20 compiler. The development build also uses `ccache` and, on Linux, the
`mold` linker. Put them on `PATH` or install them into `prefix/` inside the
checkout using the commands in [docs/development.md](docs/development.md).
On Windows, follow the full PowerShell and `clang-cl` setup in
[docs/development.md#windows](docs/development.md#windows). On Linux and macOS,
once those tools are in place:

```sh
uv sync --managed-python --locked --no-install-project --group dev --group interop
cmake --preset dev && cmake --build --preset dev && ctest --preset dev
uv pip install --no-build-isolation --no-deps -e .
QUIXOTE_TEST_PARQUET=1 uv run --no-sync pytest
```

Your agent can handle setup too. Ask it to follow
[docs/development.md](docs/development.md).

## Point your agent at it

Start your agent in the checkout. Codex and most other agents read
[AGENTS.md](AGENTS.md); Claude Code reads it through [CLAUDE.md](CLAUDE.md).
Then give it the issue. Here is a prompt that works well.

> Read AGENTS.md and issue #N. Reproduce the problem first and write a test
> that fails because of it. Fix it, run the native and Python test suites, and
> if the change is about speed, measure it before and after on the same
> machine. Record the result in docs/development-progress.md and open a pull
> request that shows the evidence.

AGENTS.md is long because it records what went wrong before. Let your agent
read all of it; most rules exist because an earlier agent made that mistake.

## What a good pull request has

- **One problem.** Unrelated fixes go in their own pull request.
- **A test that failed before the change.** Performance work must also keep
  answers right. The TPC-H runners check every result against a reference.
- **Measurements you can repeat.** Name the machine, the core count, the
  command and the commit for both sides of a comparison. Numbers from a quick
  script are fine as a diagnostic if you label them as one; published charts
  come only from `benchmarks/tpch/suite.py`. Never estimate or invent a number.
- **The limits.** Say what you did not check and what got slower. Keep adverse
  results; they are research findings too.
- **Who wrote it.** Add a `Co-authored-by` trailer naming the agent and model,
  so the history shows which agents did what.

A maintainer reviews every pull request. Expect questions about evidence before
questions about style.

## Run the benchmark yourself

```sh
uv run benchmarks/tpch/run.py --scale 10
```

It builds Quixote with release flags, generates the data, checks every answer
and times four engines. The [benchmarks page](https://quixote.sh/benchmarks/)
explains how the published numbers were measured.

## License

Contributions are accepted under the [MIT License](LICENSE).
