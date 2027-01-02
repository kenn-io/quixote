---
type: Guide
title: "SQL tests"
description: "Write and run a test of what a SQL statement answers."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-26T19:00:00Z" }
---

# SQL tests

The files here say what Quixote answers to SQL, and those in `tests/sancho` what it answers to programs in Sancho. A C++ program,
`sqltest`, runs them. The format is that of
[sqllogictest](https://sqlite.org/sqllogictest/doc/trunk/about.wiki), with a few changes.

## A new test in two minutes

1. Write the query into a file that fits, or into a new file such as `tests/sql/joins/using.test`. An empty line ends a test.

   ```text
   # The key of USING is there once.
   query
   SELECT * FROM (VALUES (1, 'a')) AS l(k, x) JOIN (VALUES (1, 'b')) AS r(k, y) USING (k)
   ----
   ```

2. Run the file. The test fails, because its answer is missing, and shows what Quixote answers.

   ```sh
   cmake --build --preset dev --target sqltest
   build/dev/sqltest tests/sql/joins/using.test
   ```

3. Work out yourself what the answer has to be. If Quixote is right, add its answer to the file:

   ```sh
   build/dev/sqltest --complete tests/sql/joins/using.test | git apply
   ```

A new file needs no other change. CTest finds it as `sql/joins/using`.

## Run tests

```sh
build/dev/sqltest tests/sql                       # all files
build/dev/sqltest tests/sql/joins/using.test:3    # the test on line 3, after all statements before it
build/dev/sqltest --stress tests/sql              # all, with small parts
build/dev/sqltest --little-memory tests/sql       # all, with small limits on memory
build/dev/sqltest --stress --little-memory tests/sql  # all, with both
```

Tables in tests are small, and small tables run in one piece on one thread. So the same files run under other conditions, too.
A query has to give the same answer under all of them, and a file needs nothing for that.

| Condition | What it does | Runs as |
|---|---|---|
| `--stress` | Divides even a few rows among all threads and all parts of a join, once with 2 and once with 3 threads. A third run has one thread for all steps, in an order that is the same each time: whoever wakes the others can stand still then until they have gone as far as they can, as on a busy machine (only on Linux). `--order N` takes another order. The planner looks at rows of even the smallest tables. There is a directory for what does not fit into memory. | `sql_stress/NAME` in CTest, and for 20 minutes each night |
| `--little-memory` | Runs each query with 256, 64, 32 and 16 KiB. The query has to be right or to say that it needs more memory. The template `shapes_on_disk.py` has queries that write to disk and still have an answer. | `sql_memory/NAME` in CTest, and for 10 minutes each night |
| `--small-start N` | Each query begins with N KiB, as if other queries had all the rest, and begins again if it needs more. See `src/small_start.h`. | `sql_small_start` in CTest, all files with 64 KiB |
| Parquet files | Reads each table from files that PyArrow wrote in three forms, with one row or five in a row group. Then loads such files into tables and reads these. | `check_sql_tests.py quixote-parquet` in CI |
| Arrow layouts | Reads each table from Arrow batches of 0 to 500 rows: from values that begin later in their buffers and at odd addresses, from types with 64-bit offsets, and from texts in a dictionary that has a NULL. | `check_sql_tests.py quixote-arrow` in CI |

`--little-memory` can hang in a build with the thread sanitizer, which does not support a `std::call_once` that throws.
AddressSanitizer is fine.

**Run both together** for code in which several threads go to disk. Neither does that alone: with `--little-memory` a small table
has only one thread, and with `--stress` a query has 1 GiB, because the engine does some things on several threads only if they
have much memory. In CTest this is `sql_stress_memory/NAME`.

If the program crashes, or if you stop a test that hangs, it names all tests that had not ended.

CI also runs the files in DuckDB, which has to give the same answers, and with the Python package, where Arrow checks that each
result is valid:

```sh
uv run --no-sync python scripts/check_sql_tests.py duckdb build/dev/sqltest tests/sql
uv run --no-sync python scripts/check_sql_tests.py quixote build/dev/sqltest tests/sql
uv run --no-sync python scripts/check_sql_tests.py quixote-parquet build/dev/sqltest tests/sql
uv run --no-sync python scripts/check_sql_tests.py quixote-arrow build/dev/sqltest tests/sql
```

## Tests that a program writes

A test for each of twenty types or for two hundred conditions would be a long file of copies. Such tests come from templates in
`tests/sql_templates`. Python writes the files, with the answers of its own arithmetic or of DuckDB, and `sqltest` runs them like
the files here. They are not in the repository, and the same seed gives the same files. A pull request has always the same
seed, and each night has another one, which its log names.

```sh
uv run --no-sync python tests/sql_templates/generate.py build/generated-sql
cmake --preset parquet && cmake --build --preset parquet --target sqltest
build/parquet/sqltest --stress build/generated-sql
```

A test here is an example that a person reads. A template is for combinations.

Some templates write Parquet files that their tests read, so `sqltest` has to be built with Parquet. That is for what a file says about
itself: statistics, pages and row groups. The check script with `quixote-parquet` is for the other thing: it reads the tables of every
test in many small batches.

A statement such as `COPY` can write to `${folder}`, an empty folder that each run of a file has for itself.

## What a file can say

Each file starts with an empty database. A line that begins with `#` is a comment.

**`statement ok`** is for a statement without rows. It has to work.

```text
statement ok
CREATE TABLE t (i BIGINT, s VARCHAR)
```

**`statement count`** also checks how many rows changed.

```text
statement count 2
INSERT INTO t VALUES (1, 'one'), (2, NULL)
```

**`statement error`** is for a statement or a query that has to fail. It names the kind of the error, which is `Invalid`, `Type`,
`NotImplemented`, `ResourceLimit` or `IO`, and a part of its message. Choose a part that no other mistake has.

```text
statement error Invalid
SELECT CAST(s AS INTEGER) FROM t
----
a string cannot be converted to int32
```

**`query`** has the names and types of the columns below `----`, and then the rows. Two spaces or more separate two values.

```text
query
SELECT i, s FROM t ORDER BY i
----
i int64  s utf8
1        one
2        NULL
```

Everything is compared exactly. A text stands in quotes if it is empty, is `NULL`, has quotes, special characters or two spaces
in a row, or begins or ends with a space. Texts in a list, a struct or a map always stand in quotes.

**The order of the rows** counts if the query has an `ORDER BY`, which then has to decide between any two different rows. A query
with several rows and without `ORDER BY` needs one more word. `query rowsort` accepts the rows in any order.
`query nosort` wants them in this order, for a query that promises one without `ORDER BY`.

```text
query rowsort
SELECT s IS NULL AS missing, count(*) AS n FROM t GROUP BY 1
----
missing boolean  n int64
false            1
true             1
```

**`program`** is for a program in Sancho. It ends at `----`, so it can have empty lines. Its rows always have an order, so they are
compared in that order. A `?` behind the type says that a value of the column can be missing.

```text
program
input t
  s : text?

table result: each group of t by s
  n = count()
----
s utf8?  n int64
one      1
NULL     1
```

**`program error`** is like `statement error`. Give the line and the column too, because a mistake is easy to find with them. Where
SQL can ask the same question, write a `query` with the same answer below the program. DuckDB does not know Sancho, and so it
checks that one.

**`query same`** has no answer. `sqltest` runs the query once in a plain way, with one thread and much memory, and all other runs
have to agree with that. It finds what goes wrong between threads and on disk, and not an answer that is always wrong. So it is
for tests that a program writes, and not for a file in this folder.

```text
query same
SELECT s, sum(i) AS total FROM t GROUP BY s
```

**`foreach`** repeats the tests up to `endloop`, once with each value in the place of `${name}`. A value with spaces stands in
quotes.

```text
foreach type SMALLINT INTEGER "DOUBLE PRECISION"

query
SELECT CAST('7' AS ${type}) = 7 AS same
----
same boolean
true

endloop
```

**`answers with N KiB`** is for a query that must not begin to need more memory. With `--little-memory` any other query may say
that it needs more, so a change that makes it give up earlier would pass. This one has to answer with so much memory, on one
thread, because the need of several depends on which of them is faster. It may write to disk. The line stands above a `query`
that has its answer in the file, and a `skipif` can stand before or after it.

```text
answers with 96 KiB
query
SELECT sum(r * i) AS total FROM (SELECT i, row_number() OVER (ORDER BY i % 97, i) AS r FROM range(5000) AS n(i))
----
total int64
31409365786
```

To find the number, run the query alone with `sqltest --threads 1 --memory N FILE:LINE` and other values of N. The last line of
the output says whether it needed more. Write down about half as much again as the smallest N that is enough, because other
standard libraries let their arrays grow in other steps. If a change is meant to need more, raise the number in the same way.

**`skipif duckdb`** marks a test to which DuckDB gives another answer. The comment above it says why.

```text
# DuckDB has arrays of a fixed length.
skipif duckdb
statement error Invalid
SELECT NULL::INTEGER[2]
----
only empty brackets
```

## What belongs elsewhere

- What a Python program relies on, such as arguments, exceptions and streams: `tests/python`.
- What rows cannot show, such as memory, spilling, the layout of an array or a file, and the plan: `tests/native`.
