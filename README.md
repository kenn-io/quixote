<p align="center">
  <img src="https://quixote.sh/assets/logo.svg" width="128" height="128" alt="Quixote logo">
</p>

<h1 align="center">Quixote</h1>

<p align="center">
  <a href="https://quixote.sh/cpp/"><img src="https://img.shields.io/badge/C%2B%2B-20-00599C?logo=cplusplus" alt="C++20"></a>
  <a href="https://github.com/kenn-io/quixote/blob/main/LICENSE"><img src="https://img.shields.io/badge/License-MIT-yellow.svg" alt="License: MIT"></a>
  <a href="https://quixote.sh/"><img src="https://img.shields.io/badge/Docs-quixote.sh-blue" alt="Docs"></a>
  <a href="https://discord.gg/fDnmxB8Wkq"><img src="https://img.shields.io/badge/Discord-Join-5865F2?logo=discord&amp;logoColor=white" alt="Discord"></a>
</p>

<p align="center">
  <a href="https://quixote.sh/">Docs</a> ·
  <a href="https://quixote.sh/quickstart/">Quickstart</a> ·
  <a href="https://quixote.sh/sql/">SQL</a> ·
  <a href="https://quixote.sh/sancho/">Sancho</a> ·
  <a href="https://quixote.sh/benchmarks/">Benchmarks</a>
</p>

**A fast query engine for you and your agents.**

Quixote runs SQL over Parquet files and Arrow data on one machine, from Python,
ADBC, or C++. Your agents can also query the same tables in
[Sancho](https://quixote.sh/sancho/), a language for relational queries and time
series that catches many mistakes before it reads a row.

<p align="center">
  <img src="https://raw.githubusercontent.com/kenn-io/quixote/820147d480ba1bf6b8636fe02a610c02ea6fb0a4/.github/assets/sql-and-sancho.png" width="728" alt="SQL and Sancho queries side by side computing five-minute open, high, low, close, volume, and VWAP bars over the same trades table, with their identical four-row result underneath.">
</p>

> **Alpha software.** Quixote `0.10.1` can change its Python, C++, SQL, and
> experimental Sancho APIs in every release.

## SQL over Parquet and Arrow

Quixote reads and writes Parquet V1 and V2 directly and exchanges Arrow arrays
through the C Data Interface without `libarrow`. With a spill directory, sorts,
joins, aggregates, and set operations spill to disk when memory runs short.

```sql
SELECT
  region,
  count(*) AS orders,
  sum(amount) AS revenue,
  round(avg(amount), 2) AS avg_order,
  round(100.0 * sum(amount)
    / sum(sum(amount)) OVER (), 1) AS pct_revenue
FROM 'orders/*.parquet'
WHERE status = 'paid'
GROUP BY region
ORDER BY revenue DESC;
```

```text
region  orders  revenue  avg_order  pct_revenue
------  ------  -------  ---------  -----------
north        3     1460     486.67         45.6
east         3      810      270.0         25.3
west         2      600      300.0         18.8
south        2      330      165.0         10.3
```

See the [SQL](https://quixote.sh/sql/), [Python](https://quixote.sh/python/),
[ADBC](https://quixote.sh/adbc/), and [C++](https://quixote.sh/cpp/) guides.

## Sancho for agents

Sancho queries the same sessions and tables as SQL. Quixote checks names, types,
missing values, and time rules before it reads a row. No row can use data that
was not known yet, unless you mark the column with `hindsight`.

Here a trade at `14:31` asks for the latest five-minute bar `through ts`. That
bar finishes at `14:35`, so Quixote refuses the program at check time:

```sancho
input trades
  series sym : text
  time   ts : instant
  price : float

table bars: each group of trades
    by sym, start = floor(ts, 5 min)
  high = max(price)

table result: each row of trades
  keep price
  high = last(bars of sym through ts).high
```

```text
Sancho error at line 12, column 10: 'high' is not known yet when its row is (at ts): it uses rows of 'bars' that can become known up to 5 min after this row
    a row of 'bars' is known 5 min after its time: write `known by ts` at the end of the cut, or write `hindsight high = …` if that is meant
```

Change `through ts` to `known by ts` and it runs. `session.check_sancho(program)`
returns the mistake as data (line, columns, message, hint), even against empty
schemas. Read the [Sancho guide](https://quixote.sh/sancho/).

## Benchmarks

<p align="center">
  <img src="https://raw.githubusercontent.com/kenn-io/quixote/f3af7308809cc387c67029c92334e24b2fdb388c/docs/user/assets/totals-on-the-server-light.svg" width="728" alt="Total time on the 64-core server in warm sessions for TPC-H SF 100 and ClickBench, across Quixote SQL 0.8.0, DuckDB, ClickHouse local, DataFusion, and Polars plans on Parquet V1 and V2 files.">
</p>

Quixote times in the chart are from `0.8.0`. V1 and V2 are the same rows in two
Parquet formats; most programs write V1. On TPC-H, Quixote SQL has the lowest
total on all three machines we measured, with a smaller gap on a laptop. On
ClickBench, ClickHouse is ahead on a laptop and on the server at 8 threads,
the two are about even there at 16, and Quixote leads at 32 and 64 threads and
on the mini-PC.

See [benchmarks](https://quixote.sh/benchmarks/),
[per-query tables and settings](https://quixote.sh/benchmarks-details/), and
[corrections](https://quixote.sh/benchmarks/#corrections): until 22 December
2026 the DuckDB times that we showed were too high.

## Quickstart

Install `quixote-engine` in a fresh virtual environment and import it as
`quixote`. An unrelated web framework uses the same import name. The wheel has
no Python dependencies; add `pyarrow` to pass Arrow data in and out.

```sh
uv venv .venv --python 3.14
uv pip install --python .venv/bin/python quixote-engine pyarrow
```

Save this as `sales.py` and run it with
`uv run --no-project --python .venv/bin/python sales.py` (on Windows, use
`.venv\Scripts\python.exe`):

```python
import pyarrow as pa
import quixote as qe

sales = pa.table({"shop": ["east", "west", "east"], "units": [4, 2, 7]})
table = qe.sql(
    "SELECT shop, sum(units) AS sold FROM sales GROUP BY shop ORDER BY sold DESC",
    tables={"sales": sales},
).to_arrow()
print(table.to_pydict())
```

It prints `{'shop': ['east', 'west'], 'sold': [11, 2]}`.

To run SQL in a terminal, take the program `quixote` from the
[latest release](https://github.com/kenn-io/quixote/releases/latest). It is one file
and needs no Python. With `uv`, the same program runs without an installation:

```sh
uvx quixote-engine "SELECT 42 AS answer"
```

See [Command line](https://quixote.sh/command/) for what it can do.

Wheels for `0.10.1` cover CPython 3.11 through 3.15 on Linux x86-64 and ARM
(`manylinux_2_28`), Apple Silicon (macOS 15+), and Windows x86-64. For Go, Java,
R, Rust, and other languages, run `dbc install quixote` for the
[ADBC 1.1 driver](https://quixote.sh/adbc/). See
[Installation](https://quixote.sh/installation/) for source builds and the C++20
SDK on Linux and macOS, or read the full docs as
[llms.txt](https://quixote.sh/llms.txt) and
[llms-full.txt](https://quixote.sh/llms-full.txt).

## How it is built

Coding agents write most of Quixote under
[AGENTS.md](https://github.com/kenn-io/quixote/blob/main/AGENTS.md), which
asks for a failing test before each fix and for benchmarks on a quiet machine. A
maintainer decides what is built and released. An agent merges changes that pass
every check and an automated review. Read
[Built by coding agents](https://quixote.sh/built-by-agents/) or browse the
[open issues](https://github.com/kenn-io/quixote/issues).

## Contributing and license

Bug reports and feature requests are open to everyone. Pull requests are
accepted only from trusted collaborators; see
[CONTRIBUTING.md](https://github.com/kenn-io/quixote/blob/main/CONTRIBUTING.md).

Quixote uses the [MIT License](https://github.com/kenn-io/quixote/blob/main/LICENSE).
A few files adapted from Apache Arrow keep the Apache License 2.0, and bundled
libraries keep their own licenses; [NOTICE](https://github.com/kenn-io/quixote/blob/main/NOTICE)
lists them. Contributions are accepted under the MIT License.
