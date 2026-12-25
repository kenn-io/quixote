<p align="center">
  <img src="docs/user/assets/logo.svg" width="160" height="160" alt="Quixote logo">
</p>

<h1 align="center">Quixote</h1>

<p align="center">
  <a href="https://quixote.sh/cpp/"><img src="https://img.shields.io/badge/C%2B%2B-20-00599C?logo=cplusplus" alt="C++20"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-yellow.svg" alt="License: MIT"></a>
  <a href="https://quixote.sh/"><img src="https://img.shields.io/badge/Docs-quixote.sh-blue" alt="Docs"></a>
  <a href="https://discord.gg/fDnmxB8Wkq"><img src="https://img.shields.io/badge/Discord-Join-5865F2?logo=discord&amp;logoColor=white" alt="Discord"></a>
</p>

<p align="center">
  <a href="https://quixote.sh/">Documentation</a> ·
  <a href="https://quixote.sh/installation/">Setup Guide</a> ·
  <a href="https://quixote.sh/sql/">SQL Guide</a>
</p>

**A query engine for Arrow data and Parquet files.**

Quixote is written in C++20, and you can call it from Python or C++. Build a
query by chaining methods such as `filter`, `join` and `group_by`, or by writing
SQL. Quixote runs it on as many threads as you give it, and also ships an ADBC
driver.

<p align="center">
  <img src=".github/assets/query-profile.png" width="728" alt="A Python script joins two Parquet files with Quixote SQL, then prints the top three shops and a profile with the time and rows of each operator.">
</p>

> **Alpha software.** Quixote is an alpha release (`0.5.1`), and its APIs will
> change.

## What you can do

- **Pass Arrow data in and out.** Quixote reads Arrow arrays and streams
  through the Arrow C Data Interface and hands results back the same way, so
  PyArrow, Polars and other Arrow libraries can exchange data with it without
  copying. It handles 19 scalar types plus struct, list and map columns.
- **Read and write Parquet directly.** The reader and writer don't need
  Arrow C++. Scans skip row groups and pages that a filter rules out.
- **Query with SQL or ADBC.** Call `qe.sql()` or `qe.execute()` for
  PostgreSQL-style queries, views, in-memory tables and `COPY ... TO` Parquet,
  or connect from external tools through the bundled ADBC 1.1 driver. The SQL
  planner runs cost-based join ordering, column pruning, and subquery scoping;
  see [SQL optimizer and known limits](https://quixote.sh/sql/#query-optimizer).
- **Run the usual query operations.** Filters, computed columns, every join
  type, grouped aggregates, window functions, set operations, sorting and
  top-K, with AVX2 and NEON versions of the inner loops.
- **Stay inside a memory limit.** Each query gets a memory budget. Sorts, hash
  joins, grouped aggregates and set operations that outgrow it can spill to
  disk. A query profile reports time, rows and memory per operator.

## Built by coding agents

Quixote is also a research project. AI coding agents wrote most of its code
under the rules in [AGENTS.md](AGENTS.md). Every change starts with a failing
test, every benchmark answer is checked against a reference, every timing run
happens on a quiet machine, and results that go badly stay in the record. A
maintainer reviews and merges the work.

The open question is how far that process can go. The
[open problems](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
show what is left. Current priorities are closing the remaining 1.25x gap
between the SQL planner and hand-written TPC-H plans
([#119](https://github.com/kenn-io/quixote/issues/119),
[#148](https://github.com/kenn-io/quixote/issues/148)) and improving scaling
above 32 cores ([#120](https://github.com/kenn-io/quixote/issues/120),
[#121](https://github.com/kenn-io/quixote/issues/121)).

## Benchmarks

**We withdrew our DuckDB times.** This page compared Quixote with DuckDB on
TPC-H SF 100. Our script made DuckDB read the footer of every Parquet file twice
per query. We also did not turn on or mention DuckDB's option to keep footers in
memory. The DuckDB times were too high, so we removed them with their charts. We
are measuring all engines again and checking the other scripts. The
[benchmarks page](https://quixote.sh/benchmarks/) has the details.

**Plan vs. SQL note.** Quixote has two columns below. **Quixote (SQL)**,
DataFusion, and chDB (embedded ClickHouse) take unmodified SQL and plan every
query themselves from scratch. **Quixote (plans)** runs hand-written physical
plans, and Polars runs hand-written `LazyFrame` queries through its lazy
optimizer. Both Quixote columns pass all 22 queries inside the same 8 GiB
per-query memory budget (peaking at 1.8 GiB for SQL and 1.4 GiB for plans).

Total median time for all 22 TPC-H queries at SF 100 (23 GiB of Zstd Parquet),
pinned to 1 through 64 physical cores on one AMD EPYC 7763 socket, with every
answer checked against reference results (`other_cpu <= 0.25%`).

| Cores | Quixote (plans) | Quixote (SQL) | Polars 2.2.0 (plans) | DataFusion 55.0 (SQL) | chDB 4.5.1 (SQL) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 10.71 s | 13.01 s | 15.92 s | 52.11 s | 54.04 s |
| 32 | 14.99 s | 17.40 s | 22.83 s | 57.26 s | 68.97 s |
| 16 | 26.48 s | 29.12 s | 41.58 s | 91.49 s | 109.00 s |
| 8 | 48.45 s | 52.83 s | 78.21 s | 160.86 s | 192.93 s |
| 4 | 94.47 s | 101.62 s | 147.45 s | 283.60 s | 366.17 s |
| 2 | 186.16 s | 198.79 s | 282.10 s | timed out (90 min) | 700.87 s |
| 1 | 367.96 s | 393.61 s | 543.98 s | not run | timed out (90 min) |

The [benchmarks page](https://quixote.sh/benchmarks/) includes the per-query
[hand-written plans vs. SQL comparison](https://quixote.sh/benchmarks/#hand-written-plans-vs-sql-sf-100-64-cores),
ClickBench (100M rows, 43 queries) and Apple M5 Max / Linux mini-PC results,
and how to run the same comparison on your own machine.

## Quickstart

Install `quixote-engine` in a fresh virtual environment and import it as
`quixote`. An unrelated web framework uses the same import name. The wheel has
no Python dependencies. Add `pyarrow` to pass Arrow data in and out.

```sh
uv venv .venv --python 3.14
uv pip install --python .venv/bin/python quixote-engine pyarrow
```

```python
import pyarrow as pa
import quixote as qe

sales = pa.record_batch({"shop": ["east", "west", "east"], "units": [4, 2, 7]})
query = qe.from_arrow(sales).filter(qe.col("shop") == "east")
table = query.select(qe.col("units").sum().alias("sold")).to_arrow()
assert table.to_pydict() == {"sold": [11]}
```

Prebuilt wheels cover CPython 3.11 through 3.15 on Linux x86-64
(`manylinux_2_28`), Apple Silicon (macOS 15 or later), and Windows x86-64. See
the [installation guide](https://quixote.sh/installation/) for source builds
and the C++20 SDK.

## Links

- Documentation: [quixote.sh](https://quixote.sh/)
- Benchmarks: [quixote.sh/benchmarks/](https://quixote.sh/benchmarks/)
- For collaborators: [contributor guide](docs/contributor-guide.md) · [open `agent-ready` issues](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
- Status notes: [docs/development-progress.md](docs/development-progress.md)
- Agent exports: [llms.txt](https://quixote.sh/llms.txt) · [llms-full.txt](https://quixote.sh/llms-full.txt)
- Examples: `examples/` and `benchmarks/tpch/`

## Contributing

We welcome bug reports and feature requests from everyone. To protect our users'
security, we accept pull requests only from trusted collaborators, so please do
not send unsolicited ones. See [CONTRIBUTING.md](CONTRIBUTING.md) for how to
report a problem, request a feature, or become a collaborator.

## License

Quixote is released under the [MIT License](LICENSE). A few files adapted from
Apache Arrow keep the Apache License 2.0, and the bundled libraries keep their
own licenses. [NOTICE](NOTICE) lists them. Contributions are accepted under the
MIT License.
