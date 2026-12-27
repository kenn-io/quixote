<p align="center">
  <img src="https://quixote.sh/assets/logo.svg" width="160" height="160" alt="Quixote logo">
</p>

<h1 align="center">Quixote</h1>

<p align="center">
  <a href="https://quixote.sh/cpp/"><img src="https://img.shields.io/badge/C%2B%2B-20-00599C?logo=cplusplus" alt="C++20"></a>
  <a href="https://github.com/kenn-io/quixote/blob/main/LICENSE"><img src="https://img.shields.io/badge/License-MIT-yellow.svg" alt="License: MIT"></a>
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
  <img src="https://raw.githubusercontent.com/kenn-io/quixote/d5df65f4c9c06d11002dbc2451b9e091a14032dd/.github/assets/query-profile.png" width="728" alt="A Python script joins two Parquet files with Quixote SQL, then prints the top three shops and a profile with the time and rows of each operator.">
</p>

> **Alpha software.** Quixote is an alpha release (`0.5.1`), and its APIs will
> change.

## What you can do

- **Pass Arrow data in and out.** Quixote reads Arrow arrays and streams
  through the Arrow C Data Interface and hands results back the same way, so
  PyArrow, Polars and other Arrow libraries can exchange data with it without
  copying. It handles numbers, decimals, text, bytes, dates, times, timestamps
  and booleans, and struct, list and map columns of them
  ([all types](https://quixote.sh/semantics/#values-and-reductions)).
- **Read and write Parquet directly.** The reader and writer don't need
  Arrow C++. Scans skip row groups and pages that a filter rules out.
- **Query with SQL or ADBC.** Call `qe.sql()` or `qe.execute()` for
  PostgreSQL-style queries, views, in-memory tables and `COPY ... TO` Parquet,
  or connect from external tools through the bundled ADBC 1.1 driver. The SQL
  planner runs cost-based join ordering, column pruning, and subquery scoping;
  see [SQL optimizer and known limits](https://quixote.sh/sql/#query-optimizer).
- **Run the usual query operations.** Filters, computed columns, inner, outer,
  semi, anti and cross joins, grouped aggregates, window functions, set
  operations, sorting and top-K, with AVX2 and NEON versions of the inner loops.
- **Give each query a memory budget.** If you set a spill directory, sorts, hash
  joins, grouped aggregates and set operations that outgrow the budget go to
  disk. It does not limit the whole process:
  [some memory is not counted](https://quixote.sh/semantics/#memory-budgets). A
  query profile reports time, rows and memory per operator.

## Built by coding agents

Quixote is also a research project. AI coding agents wrote most of its code
under the rules in [AGENTS.md](https://github.com/kenn-io/quixote/blob/main/AGENTS.md). They ask for a failing test
before each fix, a reference check of every benchmark answer, and a quiet
machine for every timing run. Results that go badly stay in the record. A
maintainer decides what is built and released. An agent merges changes that
pass every check and an automated review.

The open question is how far that process can go. The
[open problems](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
show what is left. Current priorities are closing the remaining gap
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

The times below are from December 2026, for Quixote 0.5.0 (`faa130c`). They stay
here until the new ones are ready.

**Plan vs. SQL note.** Quixote has two columns below. **Quixote (SQL)**,
DataFusion, and chDB (embedded ClickHouse) take SQL and plan every query
themselves from scratch. The SQL is the same for all of them, except that chDB
needs [one cast in Q08](https://quixote.sh/benchmarks/#how-we-measure).
**Quixote (plans)** runs hand-written physical plans, and Polars runs
hand-written `LazyFrame` queries through its lazy optimizer. Both Quixote
columns pass all 22 queries inside the same 8 GiB per-query memory budget
(peaking at 1.8 GiB for SQL and 1.4 GiB for plans).

Sum of the median times of all 22 TPC-H queries at SF 100 (23 GiB of Zstd
Parquet, already in the page cache), pinned to 1 through 64 physical cores on
one AMD EPYC 7763 socket, with every answer checked against reference results
(`other_cpu <= 0.25%`).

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

Save this as `sales.py`:

```python
import pyarrow as pa
import quixote as qe

sales = pa.record_batch({"shop": ["east", "west", "east"], "units": [4, 2, 7]})
query = qe.from_arrow(sales).filter(qe.col("shop") == "east")
table = query.select(qe.col("units").sum().alias("sold")).to_arrow()
print(table.to_pydict())
```

Run it. It prints `{'sold': [11]}`:

```sh
uv run --no-project --python .venv/bin/python sales.py
```

On Windows, write `.venv\Scripts\python.exe` for `.venv/bin/python`.

Release 0.5.1 has wheels for CPython 3.11 through 3.14 on Linux x86-64
(`manylinux_2_28`), Apple Silicon (macOS 15 or later), and Windows x86-64. The
next release adds CPython 3.15. See the
[installation guide](https://quixote.sh/installation/) for source builds and the
C++20 SDK. The documentation describes the `main` branch, which can do more than
the release. The release has
[its own guide](https://github.com/kenn-io/quixote/tree/v0.5.1/docs/user).

## Links

- Documentation: [quixote.sh](https://quixote.sh/)
- Benchmarks: [quixote.sh/benchmarks/](https://quixote.sh/benchmarks/)
- For collaborators: [contributor guide](https://github.com/kenn-io/quixote/blob/main/docs/contributor-guide.md) · [open `agent-ready` issues](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
- Agent exports: [llms.txt](https://quixote.sh/llms.txt) · [llms-full.txt](https://quixote.sh/llms-full.txt)
- Examples: `examples/` and `benchmarks/tpch/`

## Contributing

We welcome bug reports and feature requests from everyone. To protect our users'
security, we accept pull requests only from trusted collaborators, so please do
not send unsolicited ones. See [CONTRIBUTING.md](https://github.com/kenn-io/quixote/blob/main/CONTRIBUTING.md) for how to
report a problem, request a feature, or become a collaborator.

## License

Quixote is released under the [MIT License](https://github.com/kenn-io/quixote/blob/main/LICENSE). A few files adapted from
Apache Arrow keep the Apache License 2.0, and the bundled libraries keep their
own licenses. [NOTICE](https://github.com/kenn-io/quixote/blob/main/NOTICE) lists them. Contributions are accepted under the
MIT License.
