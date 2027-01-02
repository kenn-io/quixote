---
type: Guide
title: "ADBC"
description: "Install and use the ADBC driver to run SQL and receive Arrow results."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-22T09:42:53Z" }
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

    ```sh
    uv run --no-project --python .venv/bin/python examples/adbc_query.py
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

    ```sh
    uv run --no-project --python .venv/bin/python examples/adbc_dbc.py
    ```

    Pass `autocommit=True`, because Quixote has no other mode. The registry can
    offer a new release later than PyPI, and then lacks some of what this guide
    describes. `SELECT version()` tells which release you have. Without `dbc`, the
    driver of the Python package can be [found by name](#other-adbc-tools) too.

`quixote.adbc.connect()` opens a DB-API connection to a new in-memory database.
`quixote.adbc.driver_path()` returns the driver library for other driver
managers. Its entry point is `AdbcDriverInit`.

By default, an ADBC database sizes its runtime to the host and Linux container
cgroup limits. Pass overrides as strings with `connect(db_kwargs={...})`. A limit
on memory is a number of bytes: `"64 MiB"`, as in Python, is an error here.

```python
quixote.adbc.connect(db_kwargs={"quixote.memory_limit": str(64 * 1024 * 1024)})
```

This gives each query 15 MiB, nearly a quarter, and up to 32 MiB to a statement such as `INSERT` or
`CREATE TABLE ... AS` that is [alone](python.md#runtimes-sessions-and-limits). Read resolved values with
`AdbcDatabaseGetOption` or `AdbcDatabaseGetOptionInt`.

| Option | Unit | Default |
| --- | --- | --- |
| `quixote.cpu_threads` | threads | The hardware threads that the process may use, often two for each core. A query [can take fewer](python.md#how-many-threads-a-query-takes) |
| `quixote.io_threads` | threads | `min(cpu_threads, 8)` |
| `quixote.memory_limit` | bytes | 80% of the memory of the machine or the container, however much of it is free. [Less in a small container](python.md#runtimes-sessions-and-limits) |
| `quixote.query_memory_limit` | bytes | 15/64 of `quixote.memory_limit`, nearly a quarter. A limit that you set stays exact |
| `quixote.kept_memory_limit` | bytes | See [memory between queries](python.md#memory-between-queries). `0` keeps none |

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

After an upgrade of the Python package, a tool may say that it cannot find the
file `libquixote_adbc.so`, `libquixote_adbc.dylib` on a Mac, or
`quixote_adbc.dll` on Windows:

```text
Could not load `.../quixote/libquixote_adbc.so`: dlopen() failed:
.../quixote/libquixote_adbc.so: cannot open shared object file: No such file or directory
```

Older releases had the driver in that file. Now it is part of the package's Python
module. Run `python -m quixote.adbc install` once more. If you
wrote the path down yourself, replace it with what `python -m quixote.adbc path` prints.

Query files, directories, or globs directly with `FROM 'data/*.parquet'` or
`read_parquet(...)`, including bound `read_parquet(?)` parameters, or create
tables with `CREATE TABLE ... AS`. A statement that is not a query, such as
`INSERT` or `CREATE TABLE`, reports a `Count` column with its affected row count.
A `SELECT` that finds nothing keeps its own columns and has no rows.

## Several open cursors

You can keep many cursors open and read them in any order, also in a program with one thread:

```python
import quixote.adbc

connection = quixote.adbc.connect()
cursors = []
for number in range(12):
    cursor = connection.cursor()
    cursor.execute("SELECT * FROM range(1000000)")
    cursor.fetchone()  # the other rows stay unread
    cursors.append(cursor)
```

Each query may use nearly a quarter of the database's memory by default. While you do not read a
cursor, it keeps only the memory that it uses. Other queries can have the rest, and the
cursor gets it back before it makes more rows. This has four effects:

- **Reading on can wait** for queries that run at the moment. It comes before all queries that
  have not begun.
- **Reading on can fail, but only rarely.** A cursor can get back less memory than it had at
  first, if the other open cursors keep theirs. That happens if one thread reads several
  cursors that begin with few rows and keep many later, such as a `UNION ALL` with a large sort
  in its second part. The message says so. Read the other cursors to their end or close them
  first, or give each query less memory.
- **A new query can wait, and then fail.** A large sort or `GROUP BY` can hold much memory until
  you have read its rows. If the open cursors leave no room for a new query, it waits. If
  nobody reads any of them for 30 seconds, it fails with a message that says how much they hold.
  Read one of them to its end, or close it as soon as you have enough rows, as
  `with connection.cursor() as cursor:` does.
- **A cursor that another thread reads** gives its memory back only after 30 seconds without a
  read. So if each of your threads reads a cursor of its own, a new query waits until one of them
  is done.

The same is true for `stream()` in Python and `Stream()` in C++. One case can still wait for
ever: a query reads rows that another library takes from an open result of the same database,
and the two may use more memory together than the database has. Use `collect()` for the inner
query there.

If many queries run at once, give each of them less memory:

```python
quixote.adbc.connect(db_kwargs={"quixote.query_memory_limit": str(256 * 1024 * 1024)})
```

## Behavior

- Each new database starts empty and lives in memory. `quixote.adbc.connect()`
  opens a new one every time.
- Connections to one database share its tables and views. Temporary objects
  belong to one connection. In Python, `connection.adbc_clone()` opens a second
  connection to the same database. The driver manager warns there that it cannot disable
  autocommit, which does no harm.
- Quixote runs in autocommit mode only. Each statement takes effect when it
  finishes.
- Bulk ingest (`adbc_ingest`) supports `create`, `append`, `replace`, and
  `create_append` modes. Quixote holds data bound as a stream in memory and
  counts it against `quixote.query_memory_limit`. If the data of an ingest cannot
  be bound, the statement goes back to the query it had before. Set the target
  table again to repeat the ingest.
- `catalog_name` and `db_schema_name` of an ingest stay set for the later ingests
  on that cursor. Name them each time, or use a new cursor.
- Appended data must have the names and types of the table's columns, in the
  same order. Large strings, binaries and lists, such as those of Polars, count
  as the same type as the ones with 32-bit offsets, and the names inside a list
  or map do not matter. The table keeps its own types, its metadata and its rules
  on nulls: an append fails only if there is a null in a column that allows none.
- After loading a table, run
  `ALTER TABLE name ADD PRIMARY KEY (...) NOT ENFORCED` to
  [declare a table's primary key](sql.md#declare-a-primary-key). A later ingest
  or write removes the key.
- Parameters are positional and use `?` or `$1`, not both in one statement. Each
  `?` takes a value of its own, and every `$1` the same one: `SELECT $1 + $1`
  needs one value, and `SELECT ? + ?` two. `None` is a typed null. Binding
  multiple rows runs the statement once per row: queries return results in row
  order, and other statements return the total affected row count. If a query gives
  its columns in another order for another row, as `SELECT * FROM read_parquet(?)`
  can, their names tell where they belong. Other columns are an error. Zero rows run
  nothing. Multi-statement scripts and view definitions cannot use parameters.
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
- When you ingest or bind string views, binary views, fixed-size binary,
  float16, or dictionaries, Quixote stores them as strings, binary, float32, or
  the dictionary's value type, also inside lists, structs and maps. Lists of a
  [fixed size](semantics.md#fixed-size-lists) become lists. Dictionaries of nested
  values and list views are not supported.
- Partitioned results, Substrait plans, and statistics are not supported.

## C and C++

C and C++ programs can load the driver three ways:

- **By name with `dbc`.** Run `dbc install quixote` and load it by name, like
  [other languages](#other-languages).
- **Statically linked.** Request the component with `find_package(Quixote CONFIG
  REQUIRED COMPONENTS adbc)`, link the static `Quixote::adbc` target from the
  [C++ SDK](installation.md#c20-sdk) and include `<quixote/adbc.h>`, which
  includes `<arrow-adbc/adbc.h>`. Pass `QuixoteAdbcDriverInit` to the driver
  manager with `AdbcDriverManagerDatabaseSetInitFunc`.
- **By shared library path.** Load `libquixote_adbc` from the SDK's library
  directory. From the Python package, load the file that `quixote.adbc.driver_path()` names. It is
  the package's own module, which also works in a program without Python.
