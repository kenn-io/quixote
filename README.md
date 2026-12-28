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

All 22 queries of TPC-H SF 100 on 64 cores of an AMD EPYC 7763. Every engine reads the same Parquet files, and
every answer is checked. `v1` and `v2` are the same rows, with the encodings of Parquet V1 and V2. Quixote
plans and Polars plans are written by hand, and the other engines get the SQL of TPC-H.

<!-- benchmarks: threads tpch-100/epyc-7763/warm-session -->

**Warm session**, TPC-H SF 100, AMD EPYC 7763. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it.

| Engine | Files | 64 threads | 32 threads | 16 threads | 8 threads |
| --- | --- | ---: | ---: | ---: | ---: |
| Quixote SQL 0.6.0 | v1 | 9.64 s | 14.54 s | 27.48 s | 53.40 s |
| Quixote SQL 0.6.0 | v2 | 5.63 s | 6.76 s | 11.32 s | 20.84 s |
| Quixote plans 0.6.0 | v1 | 8.36 s | 12.75 s | 24.17 s | 47.13 s |
| Quixote plans 0.6.0 | v2 | 4.87 s | 5.69 s | 9.44 s | 17.23 s |
| DuckDB 2.0.1 | v1 | 18.58 s | 26.29 s | 46.77 s | 87.20 s |
| DuckDB 2.0.1 | v2 | 13.65 s | 17.15 s | 28.26 s | 49.99 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 16.53 s | not measured | not measured | not measured |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 11.06 s | not measured | not measured | not measured |
| ClickHouse local 26.12.9.19 | v1 | 30.00 s | 43.14 s* | 76.37 s* | 143.84 s* |
| ClickHouse local 26.12.9.19 | v2 | 26.05 s | 35.99 s* | 61.74 s* | 113.87 s* |
| DataFusion 56.0.0 | v1 | 28.04 s | 38.89 s | 69.92 s | 132.95 s |
| DataFusion 56.0.0 | v2 | 23.62 s | 31.37 s | 53.27 s | 99.53 s |
| Polars plans 2.2.0 | v1 | 16.00 s | 22.79 s | 41.52 s | 78.09 s |
| Polars plans 2.2.0 | v2 | 12.97 s | 17.99 s | 31.79 s | 58.25 s |

Measured only at 64 threads: DuckDB development build.

\* ClickHouse local 26.12.7.8. The newer version has not been measured with fewer than 64 threads.

<!-- /benchmarks -->

On ClickBench, who is ahead depends on the machine and on the number of threads. On the same server, in a warm session with the `v1` files,
`clickhouse-local` takes <!-- benchmarks: time clickbench/epyc-7763/warm-session/v1 64 clickhouse-local -->6.00 s<!-- /benchmarks --> and Quixote SQL <!-- benchmarks: time clickbench/epyc-7763/warm-session/v1 64 quixote-sql-open -->5.01 s<!-- /benchmarks -->
at 64 threads. At 8 threads ClickHouse is ahead, in version 26.12.7.8, with <!-- benchmarks: time clickbench/epyc-7763/warm-session/v1 8 clickhouse-local -->17.79 s<!-- /benchmarks -->
against <!-- benchmarks: time clickbench/epyc-7763/warm-session/v1 8 quixote-sql-open -->20.71 s<!-- /benchmarks -->. In first runs at 64 threads the two are about even,
with <!-- benchmarks: time clickbench/epyc-7763/first-run/v1 64 clickhouse-local -->8.31 s<!-- /benchmarks --> and <!-- benchmarks: time clickbench/epyc-7763/first-run/v1 64 quixote-sql-open -->7.98 s<!-- /benchmarks -->. A total hides a lot, so this is which engine is the fastest at which of the 43 queries, in a warm session at 64 threads:

<!-- benchmarks: fastest clickbench/epyc-7763/warm-session 64 quixote-sql-open -->

**Warm session**, ClickBench, AMD EPYC 7763. Each query has run once before we time it.

| Fastest engine | `v1` files | `v2` files |
| --- | --- | --- |
| Quixote SQL | 30, all others | 28, all others |
| ClickHouse local | 10: Q04, Q05, Q12, Q13, Q14, Q15, Q16, Q18, Q32, Q35 | 12: Q04, Q05, Q12, Q13, Q14, Q15, Q16, Q18, Q32, Q33, Q34, Q35 |
| DuckDB development build | 2: Q10, Q11 | 2: Q10, Q11 |
| DuckDB | 1: Q00 | 1: Q00 |

<!-- /benchmarks -->

On a laptop with an Apple M5 Max, `clickhouse-local` has the lowest total on ClickBench in a warm session: <!-- benchmarks: time clickbench/m5max/warm-session/v1 18 clickhouse-local -->5.35 s<!-- /benchmarks -->, and Quixote SQL takes <!-- benchmarks: time clickbench/m5max/warm-session/v1 18 quixote-sql-open -->6.46 s<!-- /benchmarks -->.

On a mini-PC with 12 cores, an AMD Ryzen AI 9 HX 370, Quixote SQL has the lowest total: <!-- benchmarks: time clickbench/ryzen-ai-9-hx-370/warm-session/v1 12 quixote-sql-open -->17.55 s<!-- /benchmarks -->, and `clickhouse-local` takes <!-- benchmarks: time clickbench/ryzen-ai-9-hx-370/warm-session/v1 12 clickhouse-local -->21.80 s<!-- /benchmarks -->.

**Our DuckDB times are back.** In December 2026 we took them down, because our script made DuckDB plan every query twice, and
because we had not turned on its cache for the footers of Parquet files. We had published 30.15 s for TPC-H SF 100. DuckDB 2.0.1
takes <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 duckdb -->24.20 s<!-- /benchmarks --> with its default settings and <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 duckdb-metadata-cache -->18.58 s<!-- /benchmarks --> with that cache, and <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v2 64 duckdb-metadata-cache -->13.65 s<!-- /benchmarks --> on the `v2` files. We now run the same queries through DuckDB's own client as well, and publish
nothing if our script is slower. [What went wrong](https://quixote.sh/benchmarks/#corrections).

The [benchmarks page](https://quixote.sh/benchmarks/) has the time of every query, the queries at which other engines are faster, first
runs in a new process, the settings of each engine, and how to repeat it.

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
