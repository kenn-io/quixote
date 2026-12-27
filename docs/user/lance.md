---
type: Guide
title: "Lance"
description: "Read Lance tables with a source build that enables Lance."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-27T18:00:00Z" }
---

# Lance

Read local [Lance](https://github.com/lance-format/lance) tables in Python, SQL
and C++. Lance is a format for tables with vectors, long texts and other wide
rows. Standard Python wheels and the [ADBC driver](adbc.md) omit it, so you need
a source build. Quixote does not write Lance tables.

## Build with Lance

Follow the [Lance build instructions](https://github.com/kenn-io/quixote/blob/main/docs/development.md#optional-lance-scan).
You need Rust, and the CMake option `QUIXOTE_BUILD_LANCE=ON`, also when you
install the Python package. The build works on Linux and on macOS with Apple
Silicon. So far it is tested only on Linux x86-64.

If `scan_lance` raises `NotImplementedError` with "Quixote was built without
Lance support", run `print(qe.__file__)` to check which package Python loaded.

Lance itself is in a shared library, `libquixote_lance`. Quixote loads it when you
open the first table. It looks beside its own files, and then where the system
looks for libraries. Set the environment variable `QUIXOTE_LANCE_LIBRARY` to use
one from another place.

## Read a table

```python
import quixote as qe

docs = qe.scan_lance("docs.lance", columns=["id", "title", "embedding"])
print(docs.filter(qe.col("id") < 100).collect())
```

- **Python.** `qe.scan_lance(path)` or `session.scan_lance(path)` takes the
  directory of one table. Omit `columns` to read every field.
  `session.register(name, path)` and `tables={"t": path}` take a directory whose
  name ends in `.lance`.
- **SQL.** Use `FROM read_lance('docs.lance')`, or a string parameter,
  `read_lance(?)`. It reads one table. Combine several with `UNION ALL`.
- **[C++](cpp.md).** Request the `lance` component of the
  [SDK](installation.md#optional-cmake-components), link `Quixote::lance`, and
  include `<quixote/lance.h>`. Use `ScanLance`, and `EnableLanceSql(session)` or
  `RegisterLance` for SQL.

Quixote reads the columns of a filter first, and the other columns only for the
rows that pass. So a filter that leaves few rows is quick also in a table with
many wide columns, and so is `ORDER BY ... LIMIT`.

## Versions

A Lance table keeps its earlier versions. Quixote reads the latest one, or the one
that you ask for with `scan_lance(path, version=3)`. A query stays with its
version if somebody changes the table meanwhile. It fails if the files of that
version are removed. A table that you have registered by its path shows the latest
version at each statement. To register one version, register its query:
`session.register("docs_v3", session.scan_lance(path, version=3))`.

Quixote reads tables with deleted rows and with columns that were added or changed
later.

## Limits

- **Formats.** Quixote reads the file formats 2.2 and 2.3. Versions of Lance
  before 16 could write a preview of 2.3 that differs from the final format. Most
  such files cannot be read, and the error says so.
- **Vectors** read as lists. See [fixed-size lists](semantics.md#fixed-size-lists)
  for how to get the size back.
- **Types.** Decimals of 256 bits, durations and blobs are not supported. Select
  the other columns explicitly if a table has one of them.
- **Places.** Tables have to be on this machine. Tags, branches and the indexes of
  Lance are not used.
- **Threads.** Lance decodes on the threads of Quixote. It has up to eight threads
  of its own for large dictionaries, and some that wait for files.
- **Memory.** Lance keeps metadata and dictionaries of an open table in a cache of
  up to 64 MB, or a sixteenth of the query memory limit if that is less.
