---
type: Guide
title: "Command line"
description: "Run SQL and Sancho from a terminal or a script with the program quixote, without Python."
generated: { by: claude-code/claude-opus-5-6, at: "2027-01-01T21:00:00Z" }
---

# Command line

The program `quixote` runs SQL over Parquet files, and programs in
[Sancho](sancho/index.md), from a terminal or a script. It is one file, and it does
not need Python.

## Get it

=== "Linux and macOS"

    Take the file for your machine from the
    [latest release](https://github.com/kenn-io/quixote/releases/latest):
    `quixote-linux-x86_64`, `quixote-linux-aarch64` or `quixote-macos-arm64`.

    ```sh
    name=quixote-linux-x86_64
    release=https://github.com/kenn-io/quixote/releases/latest/download
    curl -fLO "$release/$name.tar.gz"
    curl -fLO "$release/SHA256SUMS"
    sha256sum --check --ignore-missing SHA256SUMS
    ```

    The last line says `OK` if the file is complete and the right one. Then unpack it:

    ```sh
    tar -xzf $name.tar.gz
    ./$name/quixote --version
    ```

    Then put `quixote` into a folder of your `PATH`, for example `~/.local/bin`.

=== "Windows"

    Take `quixote-windows-x86_64.zip` from the
    [latest release](https://github.com/kenn-io/quixote/releases/latest). In PowerShell, this
    shows its checksum. It has to be the one in `SHA256SUMS` of the same release:

    ```powershell
    (Get-FileHash quixote-windows-x86_64.zip).Hash.ToLower()
    ```

    Then unpack it. `quixote.exe` is inside.

=== "With uv"

    The Python package has the same program as a command. Run it without an installation:

    ```sh
    uvx quixote-engine "SELECT 42 AS answer"
    ```

    The package named `quixote` on PyPI is another project, so do not run `uvx quixote`.

    Or install the command `quixote` for your user:

    ```sh
    uv tool install quixote-engine
    ```

=== "With pip"

    After `pip install quixote-engine`, the virtual environment has the command `quixote`.

The programs need Linux with glibc 2.28 or later, macOS 15 or later on Apple Silicon, or
Windows on x86-64. They are not signed, so macOS and Windows can warn you when you start a
program that a browser has downloaded. On macOS, this removes the mark of the download:

```sh
xattr -d com.apple.quarantine quixote
```

With the [GitHub CLI](https://cli.github.com/) you can also check that a file you downloaded
was built from this repository:

```sh
gh attestation verify quixote-linux-x86_64.tar.gz --repo kenn-io/quixote
```

## Run a query

Each argument is SQL. This one writes a small Parquet file:

```sh
--8<-- "examples/command/write.sh"
```

A name in quotes reads files, as [everywhere in SQL](sql.md#query-parquet-files). It can have `*` in it:

```sh
--8<-- "examples/command/read.sh"
```

```text
--8<-- "examples/command/read.txt"
```

## Run files

An argument that ends in `.sql` or `.sancho` is a file. `-` is the standard input, and so is
a call without an argument, such as `quixote < report.sql`. All of them run one after the
other in one session, so a later one sees the tables and views of an earlier one. The first
error ends the program.

Save this as `views.sql`:

```sql
--8<-- "examples/command/views.sql"
```

And this as `largest.sancho`:

```sancho
--8<-- "examples/command/largest.sancho"
```

```sh
--8<-- "examples/command/session.sh"
```

```text
--8<-- "examples/command/session.txt"
```

A program in Sancho finds the files that it [uses](sancho/reuse.md) beside itself.

## Use the rows in another program

The default, `--format table`, is for people. For a program or an agent, use `jsonl`. It
writes one JSON object for each row:

```sh
--8<-- "examples/command/jsonl.sh"
```

```json
--8<-- "examples/command/jsonl.txt"
```

- Whole numbers and decimals have all their digits. Some readers of JSON, such as
  JavaScript, round whole numbers above 2^53.
- JSON has no number for NaN and infinity, so these are the texts `"nan"`, `"inf"` and
  `"-inf"`.
- Dates, times and intervals are texts.

`--format csv` writes a line with the names and then the rows. `NULL` is empty, and an empty
text is `""`:

```sh
--8<-- "examples/command/csv.sh"
```

To write a Parquet file, use [`COPY`](sql.md#scripts-views-and-tables) as above.

## Errors

Rows go to the standard output, and errors to the error stream. The exit code says how the
program ended:

| Exit code | Meaning |
| --- | --- |
| 0 | All went well. |
| 1 | A statement failed. The error says where. |
| 2 | The call was wrong: an option or a file that does not exist. |

Rows that were written before an error stay written, so look at the exit code before you use
them. Ctrl-C ends a query.

## Time each statement

With `--time`, `quixote` writes to the error stream how many seconds each statement took, as
a line with only the number, such as `0.123`. The time goes from the SQL of a statement to
its last row. It includes the writing of the rows, but not the start of the program:

```sh
quixote --time views.sql "SELECT count(*) AS n FROM orders" > /dev/null
```

This writes two lines, one for the view and one for the query. A statement that fails has an
error and no time. `quixote` reads all statements of a file or argument before it runs the
first one, whose time includes that.

## Limit threads and memory

By default, `quixote` uses a thread for each processor and at most 80 % of the memory of the
machine. A query that needs more than that fails, unless you name a folder for what does
not fit:

```sh
quixote --threads 8 --memory-limit 4GiB --temp-directory /tmp report.sql
```

What it writes there is gone when the program ends. `quixote --help` lists all options.
