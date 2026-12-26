---
type: Guide
title: "ADBC"
description: "Install and use the ADBC driver to run SQL and receive Arrow results."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-22T09:42:53Z" }
---

# ADBC

Use Quixote's [ADBC](https://arrow.apache.org/adbc/) 1.1 driver to run
[SQL](sql.md) and receive Arrow results from many languages and ADBC tools.
Install the standalone driver from the ADBC driver registry with
`dbc install quixote`, or use the copy in the Python package. The driver does
not load Python, Arrow C++, or Parquet libraries.

## Python

=== "Install from PyPI"

    Install `quixote-engine`, `adbc-driver-manager`, and `pyarrow`, then run
    `examples/adbc_query.py`:

    ```sh
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python quixote-engine adbc-driver-manager pyarrow
    ```

    ```python
    --8<-- "examples/adbc_query.py"
    ```

=== "Install with dbc"

    Install the standalone Quixote driver with [dbc](https://docs.columnar.tech/dbc/),
    then connect through `adbc_driver_manager` (`examples/adbc_dbc.py`):

    ```sh
    dbc install quixote
    uv venv .venv --python 3.14
    uv pip install --python .venv/bin/python adbc-driver-manager pyarrow
    ```

    ```python
    --8<-- "examples/adbc_dbc.py"
    ```

`quixote.adbc.connect()` opens a DB-API connection to a new in-memory database.
`quixote.adbc.driver_path()` returns the driver library for other driver
managers. Its entry point is `AdbcDriverInit`.

By default, an ADBC database sizes its runtime to the host and Linux container
cgroup limits. Pass overrides as strings with `connect(db_kwargs={...})`, and
read resolved values with `AdbcDatabaseGetOption` or
`AdbcDatabaseGetOptionInt`.

| Option | Default |
| --- | --- |
| `quixote.cpu_threads` | Available CPU cores |
| `quixote.io_threads` | `min(cpu_threads, 8)` |
| `quixote.memory_limit` | 80% of available RAM |
| `quixote.query_memory_limit` | A quarter of `quixote.memory_limit` |
| `quixote.kept_memory_limit` | See [memory between queries](python.md#memory-between-queries). `0` keeps none |

## Other languages

Install the driver with [dbc](https://docs.columnar.tech/dbc/):

```sh
dbc install quixote
```

Your language's ADBC driver manager can then load `quixote` without Python.
[ADBC Quickstarts](https://github.com/columnar-tech/adbc-quickstarts/tree/by-database/quixote)
has short examples for C++, C#, Go, Java, JavaScript, Kotlin, R, Ruby, Rust, and
Scala.

## Other ADBC tools

Tools such as [databow](https://github.com/columnar-tech/databow) find drivers
by name through a manifest written by `dbc install quixote`. Refer to the driver
as `quixote` or with a `quixote://` URI:

```sh
databow --driver quixote --query "SELECT count(*) FROM read_parquet('data.parquet')"
databow --uri quixote://
```

If you installed the Python package instead of using `dbc`, run
`python -m quixote.adbc install` so ADBC tools find its driver. This writes
`quixote.toml` to your user ADBC driver directory, replacing any manifest `dbc`
wrote there:

- Linux: `~/.config/adbc/drivers`
- macOS: `~/Library/Application Support/ADBC/Drivers`
- Windows: `%LOCALAPPDATA%\ADBC\Drivers`

Pass `--dir` to pick another directory in `ADBC_DRIVER_PATH`. Re-run after
moving or recreating that Python environment, because the manifest points to it.
Run `python -m quixote.adbc path` to print the library path for direct loading.

Each connection starts with an empty in-memory database. Query files,
directories, or globs directly with `FROM 'data/*.parquet'` or
`read_parquet(...)`, including bound `read_parquet(?)` parameters, or create
tables with `CREATE TABLE ... AS`. A statement with no result rows reports a
`Count` column with its affected row count.

## Behavior

- Connections to one database share tables and views. Temporary objects belong
  to one connection.
- Quixote runs in autocommit mode only. Each statement takes effect when it
  finishes.
- Bulk ingest (`adbc_ingest`) supports `create`, `append`, `replace`, and
  `create_append` modes. Quixote holds data bound as a stream in memory and
  counts it against `quixote.query_memory_limit`. If the data of an ingest cannot
  be bound, the statement goes back to the query it had before. Set the target
  table again to repeat the ingest.
- Appended data must have the names and types of the table's columns, in the
  same order. The table keeps its own metadata and its own rules on nulls: an
  append fails only if there is a null in a column that allows none.
- After loading a table, run
  `ALTER TABLE name ADD PRIMARY KEY (...) NOT ENFORCED` to
  [declare a table's primary key](sql.md#declare-a-primary-key). A later ingest
  or write removes the key.
- Parameters are positional and use `?` or `$1`. Bind one value per placeholder.
  `None` is a typed null. Binding multiple rows runs the statement once per row:
  queries return results in row order, and other statements return the total
  affected row count. Zero rows run nothing. Multi-statement scripts and view
  definitions cannot use parameters.
- `executemany` with an `INSERT ... VALUES` of one row, such as
  `INSERT INTO t VALUES (?, ?)`, adds up to 128 rows at a time. Other
  connections see these rows together. If a row fails, the rows before it stay
  in the table and the ones after it are not added. If you cancel, the rows
  that are already in the table stay. For large amounts of data, bulk ingest is
  faster.
- Running a statement again, cancelling it, or closing it ends the stream from
  its previous run. Batches you already received stay valid. Cancelling stops
  only that statement's query, except during DDL such as `CREATE TABLE AS`,
  which cancels the connection's running queries.
- When you ingest or bind top-level string views, binary views, fixed-size
  binary, float16, or dictionary columns, Quixote stores them as strings,
  binary, float32, or the dictionary's value type. Those layouts are not
  supported inside a struct or list, and dictionaries of nested values are not
  supported.
- Partitioned results, Substrait plans, and statistics are not supported.

## C and C++

C and C++ programs can load the driver three ways:

- **By name with `dbc`.** Run `dbc install quixote` and load it by name, like
  [other languages](#other-languages).
- **Statically linked.** Link the static `Quixote::adbc` target from the
  [C++ SDK](installation.md#c20-sdk) and include `<quixote/adbc.h>`, which
  includes `<arrow-adbc/adbc.h>`. Pass `QuixoteAdbcDriverInit` to the driver
  manager with `AdbcDriverManagerDatabaseSetInitFunc`.
- **By shared library path.** Load `libquixote_adbc` from the SDK's library
  directory.
