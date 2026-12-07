# Quixote

[![Docs](https://img.shields.io/badge/docs-quixote.sh-0f766e)](https://quixote.sh/)
[![Python](https://img.shields.io/badge/python-3.11%E2%80%933.14-3776ab)](https://quixote.sh/installation/)
[![C++20](https://img.shields.io/badge/C%2B%2B-20-00599c)](https://quixote.sh/cpp/)
[![License](https://img.shields.io/badge/license-MIT-475569)](LICENSE)

Quixote is a query engine for Arrow data and Parquet files. It is written in
C++20, and you can call it from Python or C++. Build a query by chaining
methods such as `filter`, `join` and `group_by`, or by writing SQL. Quixote
runs it on as many threads as you give it, and also ships an ADBC driver.

Quixote is an alpha release (`0.2.0`), and its APIs will change.
Documentation is at [quixote.sh](https://quixote.sh/).

## Built by coding agents, and open to yours

Quixote is also a research project. AI coding agents wrote most of its code
under the rules in [AGENTS.md](AGENTS.md). Every change starts with a failing
test, every benchmark answer is checked against a reference, every timing run
happens on a quiet machine, and results that go badly stay in the record. A
maintainer reviews and merges the work.

The open question is how far that process can go. You can help answer it by
pointing your own coding agent at one of the
[open problems](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
and spending your tokens on it. The largest gap right now is the SQL planner.
The SQL frontend gets every TPC-H answer right and now has whole-plan column
pruning, cost-based join ordering, and `OR`/subquery pushdown passes landing,
though broader optimizer tuning is still underway (a pre-optimizer 64-core
SF 100 diagnostic snapshot at `6337f6b` took 201.41 s / 52.4 GiB peak vs.
12.52 s / 2.5 GiB peak for the 22 hand-written plans).
[CONTRIBUTING.md](CONTRIBUTING.md) explains how to get started.

## Execution benchmarks (hand-written plans)

**Read this caveat first.** These numbers measure Quixote's execution engine on
physical plans we wrote by hand, not end-to-end SQL performance. DuckDB and
DataFusion take unmodified SQL and must parse it, estimate cardinalities, choose
join orders and build sides, and place filters themselves. Hand-coding the plan
bypasses one of the hardest parts of a query engine and gives Quixote a large
advantage. Quixote's own SQL frontend passes all 22 SF 100 queries on 64 cores,
and in a pre-optimizer diagnostic snapshot at `6337f6b` took 201.41 s
(52.4 GiB peak) vs. 12.52 s (2.5 GiB peak) for these hand-written plans. Treat
this as a test of the execution operators and Parquet reader once a good plan
is known, not a head-to-head comparison of SQL engines.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://quixote.sh/assets/tpch-sf100-scaling-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="https://quixote.sh/assets/tpch-sf100-scaling-light.svg">
  <img alt="TPC-H SF 100 total time from 1 to 64 cores: Quixote, Polars 2.2.0 and Arrow Acero (hand-written plans) vs DuckDB 2.0.1 and DataFusion 55.0.0 (SQL) on AMD EPYC 7763" src="https://quixote.sh/assets/tpch-sf100-scaling-light.svg" width="760">
</picture>

Total median time for all 22 TPC-H queries at SF 100 (23 GiB of Zstd Parquet),
pinned to 1 through 64 physical cores on one AMD EPYC 7763 socket, with every
answer checked against reference results (`other_cpu <= 0.24%`).

| Cores | Quixote (plans) | Polars 2.2.0 (plans) | DuckDB 2.0.1 (SQL) | DataFusion 55.0 (SQL) | Acero 26.0 (plans) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 12.52 s | 15.92 s | 30.15 s | 52.11 s | 100.32 s |
| 32 | 16.78 s | 22.83 s | 37.69 s | 57.26 s | 106.18 s |
| 16 | 28.57 s | 41.58 s | 58.30 s | 91.49 s | 131.85 s |
| 8 | 50.35 s | 78.21 s | 98.98 s | 160.86 s | 189.47 s |
| 4 | 97.80 s | 147.45 s | 179.84 s | 283.60 s | 300.14 s |
| 2 | 192.31 s | 282.10 s | 343.63 s | timed out (90 min) | 535.96 s |
| 1 | 382.69 s | 543.98 s | 648.16 s | not run | 1,015.55 s |

The [benchmarks page](https://quixote.sh/benchmarks/) includes the per-query
[hand-written plans vs. SQL comparison](https://quixote.sh/benchmarks/#hand-written-plans-vs-sql-sf-100-64-cores),
8-thread Linux workstation and Apple M4 laptop numbers (SF 1 through SF 100),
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
with qe.Runtime() as runtime, qe.Session(runtime) as session:
    query = session.from_arrow(sales).filter(qe.col("shop") == "east")
    result = query.select(qe.col("units").sum().alias("sold")).collect()
    assert pa.table(result).to_pydict() == {"sold": [11]}
```

Prebuilt wheels cover CPython 3.11 through 3.14 on Linux x86-64
(`manylinux_2_28`), Apple Silicon (macOS 15 or later), and Windows x86-64. See
the [installation guide](https://quixote.sh/installation/) for source builds
and the C++20 SDK.

## What it does

- **Takes and returns Arrow data.** Quixote reads Arrow arrays and streams
  through the Arrow C Data Interface and hands results back the same way, so
  PyArrow, Polars and other Arrow libraries can exchange data with it without
  copying. It handles 19 scalar types plus struct, list and map columns.
- **Reads and writes Parquet on its own.** The reader and writer don't need
  Arrow C++. Scans skip row groups and pages that a filter rules out.
- **Runs SQL and speaks ADBC.** Call `session.sql()` or `session.execute()` for
  PostgreSQL-style queries, views, in-memory tables and `COPY ... TO` Parquet,
  or connect from external tools through the bundled ADBC 1.1 driver. The SQL
  optimizer is under active development; see
  [SQL planner limits](https://quixote.sh/sql/#current-planner-limits).
- **Runs the usual query operations.** Filters, computed columns, every join
  type, grouped aggregates, window functions, set operations, sorting and
  top-K, with AVX2 and NEON versions of the inner loops.
- **Stays inside a memory limit.** Each query gets a memory budget. Sorts, hash
  joins, grouped aggregates and set operations that outgrow it can spill to
  disk. A query profile reports time, rows and memory per operator.

## Links

- Documentation: [quixote.sh](https://quixote.sh/)
- Benchmarks: [quixote.sh/benchmarks/](https://quixote.sh/benchmarks/)
- Contributing: [CONTRIBUTING.md](CONTRIBUTING.md) · [open `agent-ready` issues](https://github.com/kenn-io/quixote/issues?q=is%3Aopen+label%3Aagent-ready)
- Status notes: [docs/development-progress.md](docs/development-progress.md)
- Agent exports: [llms.txt](https://quixote.sh/llms.txt) · [llms-full.txt](https://quixote.sh/llms-full.txt)
- Examples: `examples/` and `benchmarks/tpch/`

## License

Quixote is released under the [MIT License](LICENSE). A few files adapted from
Apache Arrow keep the Apache License 2.0, and the bundled libraries keep their
own licenses. [NOTICE](NOTICE) lists them.
