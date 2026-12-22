---
type: Guide
title: "ADBC"
description: "Install and use the ADBC driver to run SQL and receive Arrow results."
generated: { by: claude-code/claude-opus-5-5, at: "2026-12-16T14:10:56Z" }
---

# ADBC

Quixote ships an [ADBC](https://arrow.apache.org/adbc/) 1.1 driver, so programs and
tools in many languages can run [SQL](sql.md) on Quixote and receive Arrow results.
Install it from the ADBC driver registry with `dbc install quixote`, or use the copy
that comes with the Python package. The driver is a standalone library; it does not load
Python, Arrow C++ or Parquet libraries.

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
`quixote.adbc.driver_path()` returns the driver library for other driver managers;
its entry point is `AdbcDriverInit`.

By default an ADBC database sizes its runtime to the host (and container cgroup
limits on Linux): available CPU cores for `quixote.cpu_threads`,
`min(cpu_threads, 8)` for `quixote.io_threads`, 80% of available RAM for
`quixote.memory_limit`, and a quarter of that for `quixote.query_memory_limit`.
Pass overrides with `connect(db_kwargs={...})` as strings, and read the resolved
values back with `AdbcDatabaseGetOption` or `AdbcDatabaseGetOptionInt`.

## Other languages

Install the driver with [dbc](https://docs.columnar.tech/dbc/):

```sh
dbc install quixote
```

The ADBC driver manager for your language can then load it by the name
`quixote`, without Python.
[ADBC Quickstarts](https://github.com/columnar-tech/adbc-quickstarts/tree/by-database/quixote)
has short examples for C++, C#, Go, Java, JavaScript, Kotlin, R, Ruby, Rust and
Scala.

## Other ADBC tools

Tools such as [databow](https://github.com/columnar-tech/databow) find drivers by
name through a driver manifest, which `dbc install quixote` writes. Refer to the
driver as `quixote` or with a `quixote://` URI:

```sh
databow --driver quixote --query "SELECT count(*) FROM read_parquet('data.parquet')"
databow --uri quixote://
```

If you installed the Python package rather than using dbc, run
`python -m quixote.adbc install` so these tools can find the driver that comes
with it. It writes `quixote.toml` to your user ADBC
driver directory (`~/.config/adbc/drivers` on Linux,
`~/Library/Application Support/ADBC/Drivers` on macOS, and
`%LOCALAPPDATA%\ADBC\Drivers` on Windows), replacing the manifest that `dbc`
writes there. Pass `--dir` to choose another directory listed in
`ADBC_DRIVER_PATH`. The manifest points at this Python environment, so run it
again after moving or recreating the environment. `python -m quixote.adbc path`
prints the driver library, which any tool can also load directly.

Each connection starts with an empty in-memory database. Query files,
directories or globs directly with `FROM 'data/*.parquet'` or
`read_parquet(...)` (including bound `read_parquet(?)` parameters), or create
tables with `CREATE TABLE ... AS`. A statement that returns no rows reports a
`Count` column with its affected row count.

## Behavior

- Connections to one database share its tables and views. Temporary objects
  belong to one connection.
- Quixote runs in autocommit mode only; each statement takes effect when it
  finishes.
- Bulk ingest (`adbc_ingest`) supports the `create`, `append`, `replace` and
  `create_append` modes. Data bound as a stream is held in memory and counts
  against `quixote.query_memory_limit`.
- To [declare a table's primary key](sql.md#declare-a-primary-key), run
  `ALTER TABLE name ADD PRIMARY KEY (...) NOT ENFORCED` after you load it.
  A later ingest or write removes the key.
- Parameters use `?` or `$1` and are positional. Bind one value per placeholder
  (`None` is a typed null). Passing multiple bound rows runs the statement once
  per row: queries return their results in row order, and other statements
  report the total affected row count. Zero rows run nothing. Multi-statement
  scripts and view definitions cannot use parameters.
- Running a statement again, or cancelling or closing it, ends the stream from
  its previous run. Batches you already received stay valid. Cancelling a
  statement stops only its own query, except during DDL such as
  `CREATE TABLE AS`, which cancels the connection's running queries.
- Top-level string views, binary views, fixed-size binary, float16 and
  dictionary columns (ingested or bound) are stored as strings, binary, float32
  and the dictionary's value type. Those layouts are not supported inside a
  struct or list, and dictionaries of nested values are not supported.
- Partitioned results, Substrait plans and statistics are not supported.

## C and C++

C and C++ programs can load the driver from `dbc install quixote` by name, like
[other languages](#other-languages). To build the driver into your program
instead of loading a shared library at run time, link the static
`Quixote::adbc` target from the [C++ SDK](installation.md#c20-sdk) and pass
`QuixoteAdbcDriverInit` to the driver manager with
`AdbcDriverManagerDatabaseSetInitFunc`. Include `<quixote/adbc.h>`; it includes
the standard `<arrow-adbc/adbc.h>`. The SDK also installs the shared library
`libquixote_adbc` in its library directory, which you can load by path.
