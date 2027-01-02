---
type: Guide
title: "SQL"
description: "Run lazy SQL queries through the Python API."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-25T17:01:05Z" }
---

# SQL

`qe.sql(statement)` (or `session.sql(statement)` on an explicit `Session`) turns
one SQL query into the same lazy `Query` the Python API builds. Planning it can read
what it must know about the sources, such as the footers of Parquet files. So an unknown
column or a missing file is an error here already. The rows are read when you call
`collect()`, `to_arrow()`, `to_polars()` or `stream()`, or write them with
`sink_parquet()`.

To write queries in Sancho alongside SQL on the same tables, see
[Sancho for SQL users](sancho/from-sql.md).

## Register tables and run a query

Run `examples/sql.py` to register an Arrow table, create a view and group it.

```python
--8<-- "examples/sql.py"
```

`qe.register(name, source)` and `session.register(name, source)` accept a
`Query`, a `Result`, a `Batch`, an Arrow table or stream (anything with
`__arrow_c_stream__` or `__arrow_c_array__`), or a Parquet file, directory,
glob pattern or list of them. A [Vortex build](vortex.md) also accepts
`.vortex` files and directories. Arrow streams are read once when you register
them, so the name can be queried many times. Registering a name again replaces
it. `unregister(name)` removes it and `tables()` lists the names. Use
`with qe.Session() as session:` when you want an isolated catalog without
creating a separate runtime. Pass `primary_key=[...]` to
[declare the table's key](#declare-a-primary-key). If registering raises an error, also for a
key that names no column, the name keeps what it had.

To use a source for one statement only, pass `tables={"name": source}`, or any other
mapping, to `sql()` or `execute()`. From an Arrow table or stream, the statement then takes
only the columns that it needs.

## Pass values to a statement

Write `?` where a value belongs, and give the values in `params`:

```python
qe.sql("SELECT * FROM orders WHERE region = ? AND amount > ?", params=("east", 50))
qe.execute("INSERT INTO orders VALUES ($1, $2)", params=("west", 75))
```

Do not put values into the text yourself. A value in `params` is never read as SQL, so quotes
in it do no harm.

- Each `?` takes the next value. `$1`, `$2` and so on take a value by its number, as often as
  you like. One statement can use `?` or `$1`, not both. The number of values has to fit.
- A value has a type, like a column, and nothing converts it as a quoted literal: for a
  `DATE` column pass a `datetime.date`, or write `CAST(? AS DATE)`.
- Python values get the types that `qe.lit()` gives them. An integer above the range of
  `BIGINT` is a `UBIGINT`. For another type, pass a literal, such as `qe.lit_float32(1.5)`.
- `None` is a NULL of the type that the statement expects, and an `INTEGER` if it does not
  say, as in `SELECT ?`.
- Values can stand where an expression can, also after `LIMIT`, and in `read_parquet(?)`. They
  cannot stand for the name of a table or a column. A script of several statements and a view
  cannot have any.

In C++, pass a `Value` for each parameter:
`session.Sql("SELECT * FROM orders WHERE amount > ?", {Value::Int64(50)})`. `Execute` takes them
too. The tables of the call and the options come after them. For
[ADBC](adbc.md), use the parameters of its cursor.

## Query Polars and Arrow variables directly

By default, `sql()` and `execute()` (both top-level `qe.*` helpers and explicit
`Session` methods) read only registered catalog objects and any explicit
`tables=` mapping. Pass `python_tables=True` (when `tables=` is omitted) to
resolve missing unqualified table names against that exact variable name in the
caller's Python locals and globals for any Polars `DataFrame`/`Series`, Arrow
PyCapsule producer, or Quixote `Query`/`Result`/`Batch`. CTEs and registered
catalog objects always take precedence, and `CREATE VIEW` never captures caller
variables.

Run `examples/polars_sql.py` to query a local Polars `DataFrame` directly:

```python
--8<-- "examples/polars_sql.py"
```

Catalog names match without regard to ASCII case and keep the spelling you gave them;
Python variable lookup matches the exact Python variable name.

## Query Parquet files

You can query Parquet files directly in `FROM` without registering them first.
Run `examples/sql_parquet.py` to query two files with a glob pattern:

```python
--8<-- "examples/sql_parquet.py"
```

`FROM 'path'` and `FROM read_parquet('path')` do the same. The path can be:

- a single file: `FROM 'sales.parquet'`
- a directory of `.parquet` files: `FROM 'sales/'`
- a glob pattern with `*`, `?`, `[...]` or recursive `**`: `FROM 'sales/**/*.parquet'`

Only `read_parquet` also takes:

- a list of files, directories or globs: `FROM read_parquet(['a.parquet', 'more/*.parquet'])`
- a string parameter: `FROM read_parquet(?)`
- `binary_as_string => true` after the path, for files that
  [do not say which columns are text](parquet.md#read-query-and-write). DuckDB's
  `binary_as_string = true` means the same.
- `filename => true` after the path, for a last column `filename` with the path of the file that
  each row comes from. A filter on it skips the other files. `filename => 'source'` gives the
  column another name, which it needs if the files have a column `filename`.
- `hive_partitioning => true` after the path, for
  [a column from each folder such as `year=2024`](parquet.md#folders-such-as-year2024).
- `union_by_name => true` after the path, for
  [files whose columns differ](parquet.md#files-whose-columns-differ). A column is `NULL`
  where a file does not have it, and gets a common type.

`DESCRIBE 'sales/*.parquet'` inspects the schema of a Parquet file, directory or
glob. Glob matches are read in sorted path order. Without `union_by_name`, a query fails if it
reads a column that the files do not all have with one type.

## Take a first look at a table

`SUMMARIZE 'sales/*.parquet'` has one row for each column, with the smallest and largest value,
the number of different values, the average, the standard deviation, the number of rows and the
percentage of `NULL`. It also takes the name of a table or a query:

```sql
SUMMARIZE SELECT price, region FROM 'sales/*.parquet' WHERE year = 2026;
SELECT column_name, null_percentage FROM (SUMMARIZE sales) WHERE null_percentage > 0;
```

- The columns have the names that DuckDB gives them: `column_name`, `column_type`, `min`, `max`,
  `approx_unique`, `avg`, `std`, `count` and `null_percentage`. The values are texts, except for
  the two counts and the percentage. Lists, structs and maps have no smallest and largest value here.
- `approx_unique` is the exact number of different values, where DuckDB estimates it. That takes
  memory for each of them, as `count(DISTINCT x)` does. For a large table with many columns of
  different values, name the columns that you want to see, as in the first example.
- There is no `q25`, `q50` and `q75`. An exact quantile has to keep all values of a column in
  memory. Write `SELECT median(price) FROM sales` for the columns where you need it.

## Query Vortex files

Use `FROM read_vortex('sales.vortex')` to read a file, a directory, a glob pattern, a list of
them or a string parameter, and
`COPY (SELECT * FROM sales) TO 'sales.vortex' (FORMAT VORTEX)` to write one.
Both require [Vortex support](vortex.md) in Python or C++. The ADBC driver
cannot read or write Vortex files.

## Generate numbers and dates

`FROM range(stop)` counts from 0 up to, but not including, `stop`.
`FROM range(start, stop, step)` starts and steps where you say, and the step may be
negative. `generate_series` takes the same arguments and includes `stop`:

```sql
SELECT i FROM range(3) t(i);                    -- 0, 1, 2
SELECT * FROM generate_series(10, 1, -4) AS n;  -- 10, 6, 2
```

The column is a `BIGINT` with the name of the function, or of the alias if you give
one. The arguments are constants, parameters or expressions of them, such as
`current_date - 7`.

With dates or timestamps, the step is an interval and the column is a `TIMESTAMP`:

```sql
SELECT CAST(d AS DATE) AS day
FROM generate_series(DATE '2024-01-01', DATE '2024-12-31', INTERVAL 1 DAY) t(d);
```

A step of months is added to the value before it, as in DuckDB and PostgreSQL. After
31 January and 29 February comes 29 March.

Both functions also make a list where an expression can stand. The start, the stop and an
integer step can then be columns. The second query gives a row for each of the three days:

```sql
SELECT range(3), generate_series(10, 1, -4);    -- [0, 1, 2], [10, 6, 2]

CREATE TABLE trips AS
  SELECT 1 AS id, DATE '2024-01-30' AS first_day, DATE '2024-02-01' AS last_day;
SELECT id, unnest(generate_series(first_day, last_day, INTERVAL 1 DAY)) AS day FROM trips;
```

If an argument is NULL, so is the list. A step of zero gives an empty list, as in DuckDB, while it
is an error in `FROM`.

In `FROM` the arguments can also be columns of the tables to the left:
`FROM trips t, generate_series(t.first_day, t.last_day, INTERVAL 1 DAY) AS d(day)`. This and
`unnest(range(...))` count without a list, so that a long series needs no memory. Only with steps of months
is there a list for each row.

`fill_gaps`, which adds the [missing rows of a series](semantics.md#missing-rows-of-a-series) and
fills their columns, exists only in Python and C++.

A name with parentheses in `FROM` is always a function: `range(3)` or `main.range(3)`.
To give the columns of a table other names, write them after an alias:
`FROM main.sales AS s(day, amount)`.

Use `SELECT * FROM quixote_functions()` to inspect the signatures of all built-in SQL
functions and any host functions registered on the session.

## Inspect settings, memory, spill and queries

Read-only diagnostic table functions take a fresh snapshot on each execution (not
during planning), so prepared queries and views observe current counters and
executions. Runtime-wide diagnostics are off by default; so far only C++ can
enable them with `Session::SetRuntimeDiagnostics(true)`.

- `quixote_settings()` returns `(name, value, scope, unit)` for the session's
  effective settings (`query_memory_limit`, `runtime_diagnostics`). When the host
  enables runtime diagnostics with `Session::SetRuntimeDiagnostics(true)`, it also
  lists runtime settings (`cpu_threads`, `io_threads`, `memory_limit`,
  `kept_memory_limit`, `spill_enabled`, `max_spill_bytes`), omitting the spill
  folder path.
- `quixote_memory()` returns one row with the twelve `BIGINT` counters of
  `MemoryStats` (requires `Session::SetRuntimeDiagnostics(true)`).
- `quixote_spill()` returns one row with `spilled_bytes`, `peak_spilled_bytes`,
  `total_spilled_bytes`, and `max_spill_bytes` (requires
  `Session::SetRuntimeDiagnostics(true)`).
- `quixote_queries()` returns one row per in-flight execution with
  `(execution_id, session_id, state, elapsed_ms, admission_wait_ms, memory_limit, reserved_bytes, tag)`,
  where `state` is `queued`, `admitted`, or `stopping` and no SQL text is included
  (non-UTF-8 bytes in a C++ tag are replaced with U+FFFD).
  By default, a session sees only its own in-flight executions (including the query
  reading `quixote_queries()` itself); with `Session::SetRuntimeDiagnostics(true)`,
  it sees all visible executions across the runtime. Entries in one snapshot are
  read while walking active queries rather than at a single simultaneous instant.

## Scripts, views and tables

`session.execute(script)` runs one or more statements separated by semicolons
and returns the last statement's `Result`, or `None` if that statement is not a query,
such as `CREATE TABLE` or `INSERT`. A query that finds nothing gives a `Result` with its
columns and no rows. The whole script is parsed first, so a syntax error runs none of it. After that,
each statement takes effect when it finishes; a later failure does not undo it.
`execute()` responds to Ctrl+C only after the running statement finishes; use
`sql(...).collect()` for long queries you may need to interrupt.

- `CREATE [OR REPLACE] [TEMP] VIEW [IF NOT EXISTS] name [(column, ...)] AS query` and
  `DROP VIEW [IF EXISTS] name`
- `CREATE [OR REPLACE] [TEMP] TABLE [IF NOT EXISTS] name AS query` and
  `DROP TABLE [IF EXISTS] name`
- `CREATE [OR REPLACE] [TEMP] TABLE [IF NOT EXISTS] name (column type [NOT NULL], ...)` and
  `INSERT INTO name [(columns)] VALUES (...), ... | query`
- `UPDATE name SET column = value, ... [WHERE condition]` and
  `DELETE FROM name [WHERE condition]`
- `MERGE INTO name USING source ON condition WHEN ... THEN ...`
  (see [Change and add rows with MERGE](#change-and-add-rows-with-merge))
- `COPY name TO 'file.parquet'` and `COPY (query) TO 'file.parquet' (FORMAT PARQUET)`, with
  the options `COMPRESSION`, `COMPRESSION_LEVEL`, `OVERWRITE`, `BLOOM_FILTER_COLUMNS`,
  `BLOOM_FILTER_FALSE_POSITIVE_RATIO` and `BLOOM_FILTER_MAX_BYTES`
- `ALTER TABLE name ADD PRIMARY KEY (column, ...) NOT ENFORCED`
  (see [Declare a primary key](#declare-a-primary-key))
- `SUMMARIZE name`, `SUMMARIZE query` and `SUMMARIZE 'file.parquet'`
  (see [Take a first look at a table](#take-a-first-look-at-a-table))
- `SHOW TABLES`, `DESCRIBE name`, `DESCRIBE query`, `DESCRIBE 'file.parquet'`,
  `EXPLAIN query` and `EXPLAIN ANALYZE query`
- `information_schema` views over the session's local catalog: `schemata`, `tables`,
  `columns`, `views`, `table_constraints` and `key_column_usage` (declared keys report
  `enforced = 'NO'`)

`TEMPORARY` and `DESC` are other spellings of `TEMP` and `DESCRIBE`. `OR REPLACE` puts the
new table or view in place of an old one, and `IF NOT EXISTS` keeps the old one as it is.
Write only one of the two.

`COPY` replaces a file that is there already. With `(OVERWRITE FALSE)` that is an error, as
it is by default for `sink_parquet()` in Python.

`COPY` writes Parquet, or Vortex with `(FORMAT VORTEX)`. It does not go by the ending of the name as DuckDB
does: a name such as `result.csv` or `result.json` is an error, unless you write `(FORMAT PARQUET)` behind it.
For a CSV file, write the result with PyArrow or Polars.

`INSERT`, `UPDATE` and `MERGE` convert each value to its column's type as `CAST` would,
and `INSERT` fills unlisted columns with NULL. As in PostgreSQL, the arms of a
`UNION`, `INTERSECT` or `EXCEPT` combine before that conversion. Through
[ADBC](adbc.md) and in C++ (`rows_affected`), each statement reports how many rows
it added, changed or removed. In Python, `execute()` returns `None` for it.

`EXPLAIN` shows a part of the plan at each place that reads it. A join or set
operation that would appear more than eight times gets a number, as in
`inner join #1`, and shows its inputs only the first time.

Every column of `CREATE TABLE name AS query` can hold NULL, also one that comes
from a `NOT NULL` column.

If the values of a text column repeat, a new table also keeps the numbers that the texts have in the
dictionary of their source: a Parquet file, an Arrow table with dictionaries, such as categories of
pandas, or another table that has them. `GROUP BY`, `max` and joins on such a column are faster for it.
The numbers take 1 to 3 bytes for each row of the column. The table keeps them if all of them together are
about a tenth of it at most. Beyond that, a text column keeps its numbers if they take at most two sevenths of
its texts. A text takes 4 bytes besides its letters, so codes of three letters, such as those of airports, are
just within that. Most tables get larger by less than a tenth, and one that has little else than short texts by
a tenth to a third. Rows from `INSERT … VALUES`, from `ORDER BY` and with texts that the query computes have
none, and neither have those of small `INSERT`s, which the table puts together.

An option of `COPY` that is unknown, repeated or has a wrong value counts as a syntax
error: nothing in the script runs, and a file that is there already stays as it is.

`UPDATE` expressions cannot use aggregate or window functions or `unnest`
directly; use a scalar subquery instead. `UPDATE`, `DELETE` and `MERGE` make a new
version of the table, which shares what does not change with the old one. They
fail if another statement modified the table meanwhile.

`TIMESTAMP(p)` and `TIME(p)` store seconds, milliseconds, microseconds or
nanoseconds for precision 0, 1 to 3, 4 to 6 or 7 to 9. They keep that unit's
full precision, so `TIMESTAMP(1)` stores milliseconds rather than rounding to
one digit. `TIMESTAMP_S`, `TIMESTAMP_MS`, `TIMESTAMP_US`, `TIMESTAMP_NS` and
`TIME_NS` name the same types, also before a literal:
`TIMESTAMP_S '2024-01-01'`. `TIMESTAMP WITHOUT TIME ZONE '...'` ignores a written UTC offset,
while an unqualified `TIMESTAMP '...+01:00'` converts to UTC. `X'00ff'` writes
a byte string, and `from_hex(...)` takes a constant string such as a literal or
bound parameter.

Write a list as `[1, 2]` or `ARRAY[1, 2]` and a struct as `{'name': 'a', 'size': 1}`, with
any expressions in them. `list_value(...)` and `struct_pack(name := ...)` do the same.

- The elements of a list get one common type, as the arms of a `CASE` do. Structs in a
  list can have different fields, and a missing one is null.
- `[]` and a `NULL` in a list or struct take the type of what they meet: another
  value, a cast, or the column in `INSERT ... VALUES`. Otherwise they are `INTEGER`. A
  subquery hands them on as `INTEGER`, so write `[]::DATE[]` in one.
- `l[2]` is an element and `l[2:4]` the list of these elements, both ends included.
  Positions count from 1, as in strings, and can be computed: `l[i]`, `l[i:]`. Where there is
  no element, as in `l[0]`, `l[i]` is NULL and a slice is empty.
- `[x * 2 FOR x IN l IF x > 1]` is a new list with a value for each element that meets the
  condition. Without `IF` it has one for every element. `list_transform(l, lambda x: x * 2)` and
  `list_filter(l, lambda x: x > 1)` do the same as functions. A second name is the place of the
  element, from 1: `[x * i FOR x, i IN l]`, `lambda x, i: x * i`. To get one field of the structs
  in a list, write `[t.name FOR t IN tags]`.
- The value and the condition can use columns of the row and further functions over lists. The
  name of an element goes before a column or table with the same name. An aggregate, a window
  function or a subquery in there cannot use the element: take the list apart with `unnest` for that.
- `x IN l` is true if the list has a value equal to `x`, as `list_contains(l, x)` and `array_has(l, x)`
  are, and `list_position(l, x)` says where: from 1, or NULL if it is not there.
- `x = ANY(l)` and `x < ALL(l)` compare with the elements as with the rows of a subquery, so
  the result is NULL if a NULL among them could change it. Without elements `ANY` is false and
  `ALL` is true.
- `len(l)` and `cardinality(l)` count the elements.
- `list_max(l)`, `list_sum(l)` and the like make one value of the elements, as the aggregate of that name does of rows.
  They pass over NULLs and are NULL if no other element is there, except that `list_count(l)` is 0. `list_first(l)` and
  `list_last(l)` can be NULL though others are not. `list_aggregate(l, 'max')` takes the name as text. For any other
  aggregate write `(SELECT median(x) FROM unnest(l) AS u(x))`.
- `list_sum` and `list_avg` add `DOUBLE`s from the first element to the last, so a list always has the same sum. The last
  digits of `sum` can change with the order of the rows.
- `array_to_string(l, ', ')` joins the elements, also numbers, and leaves out NULLs.
- `list_sort(l)` puts the elements in order, with NULLs last. `list_sort(l, 'desc', 'nulls first')` turns that around, and
  `list_reverse_sort(l)` sorts down. `list_reverse(l)` begins with the last element. `flatten(l)` joins the lists in a list.
- `list_distinct(l)` has each value once, in the place where it comes first, and no NULL. In DuckDB the order can be any.
  `list_unique(l)` counts these values.
- `list_has_any(l, m)`, or `l && m`, says whether two lists share a value. `list_has_all(l, m)`, or `l @> m` and `m <@ l`, says
  whether `l` has all values of `m`. `list_intersect(l, m)` gives the values that both have, in the order of `l`. A NULL
  in a list counts for nothing here.
- To find the closest rows to a vector, order numeric lists by `list_cosine_distance(a, b)`,
  for example `SELECT id, list_cosine_distance(embedding, [0.6, 0.8, 0.0]) AS dist FROM docs ORDER BY dist LIMIT 4`.
  A zero vector has `NaN` cosine similarity and `NaN` cosine distance; because `NaN` sorts above every number,
  ascending distance puts zero vectors and NULL lists last rather than first.
  The vector functions are `list_cosine_distance`, `list_cosine_similarity`, `list_distance` (Euclidean),
  `list_inner_product` (also `list_dot_product`), `list_negative_inner_product` (also `list_negative_dot_product`)
  and `list_norm` (L2 norm, a Quixote addition). Each also has an `array_*` alias that accepts ordinary lists.
  `FLOAT[]` inputs return `FLOAT` (unless paired with `DOUBLE[]`); other numeric lists return `DOUBLE`.
  A NULL list returns NULL, while unequal lengths or a NULL element raise an error.
  Empty lists give `0` (`-0` for negative inner product), except the cosine functions, which return NULL for empty lists.
- `list_zip(l, m)` makes structs of the first elements, the second ones and so on, with the fields `element1` and `element2`.
  Where a list is too short there is NULL. `list_zip(l, m, true)` stops at the end of the shortest list.
- `l || m` joins two lists and is NULL if one of them is. `list_concat(l, m, ...)` takes any number, and a
  NULL among them has no elements. `list_append(l, x)` and `list_prepend(x, l)` add one element.
  `l || NULL` is a NULL of the type of `l`. DuckDB forgets the type there, so its
  `list_concat(l || NULL)` is NULL and not an empty list.
- `MAP {'a': 1, k: 2}` is a map. Unlike the names in a struct, its keys are expressions, so `k` is a column
  here. `MAP(keys, values)` makes one of two lists. A key that is NULL or there twice is an error, also
  `1` beside `1.0`. The entries keep their order, and two maps are equal only if it is the same.
- `m[k]` is the value of a key, or NULL. `map_keys(m)`, `map_values(m)` and `cardinality(m)` read the whole map.
  `map_contains(m, k)` says whether the key is there, also if its value is NULL.
  `map_extract(m, k)` and `element_at(m, k)` give the value too, where DuckDB gives a list of it.
- `map_entries(m)` is a list of structs with the fields `key` and `value`, and `map_from_entries(l)` makes a map of such a list.
- Two structs that you compare need the same fields. DuckDB gives null to a field that
  only one of them has.

`INTEGER[]` is a list, `STRUCT(name VARCHAR, size INTEGER)` a struct and
`MAP(VARCHAR, INTEGER)` a map. They can contain each other, name the type of a
column in `CREATE TABLE`, and work in casts:

- A cast converts every element, key, value or field, so
  `prices::DECIMAL(9,2)[]` works on a list of text.
- The fields of a struct go by name. A field that the value does not have becomes
  null, and one that the type does not have is left out. If the two have no field in
  common, the cast is an error, also with `TRY_CAST`.
- `TRY_CAST` makes only the element or field null that it cannot convert. A map
  becomes null if one of its keys cannot be converted.
- `CAST(tags AS VARCHAR)` writes a list, a struct or a map as text, such as `[cafe, bar]`,
  `{'x': 1, 'y': 2}` and `{key=value}`, for a program that has no nested values. As in DuckDB,
  a value has quotes only where it could be taken for something else, as in `['a,b', '']`. There
  is no way back from such a text, and no JSON yet.
- There is no array of a fixed size.
  `x::INTEGER[2]` is an error; `(x::INTEGER[])[2]` reads the second element.

`unnest(list)` gives a row for each element of a list, and the rest of the row repeats:

```sql
CREATE TABLE posts AS
  SELECT * FROM (VALUES (1, ['a', 'b']), (2, []), (3, NULL)) AS t(id, tags);

SELECT id, unnest(tags) AS tag FROM posts;                                -- (1, a), (1, b)
SELECT unnest(tags) AS tag, count(*) FROM posts GROUP BY tag;             -- (a, 1), (b, 1)
SELECT id, tag, n FROM posts, unnest(tags) WITH ORDINALITY AS u(tag, n);  -- (1, a, 1), (1, b, 2)
```

- A row whose list is empty or NULL gives no rows. In `FROM`,
  `LEFT JOIN unnest(tags) AS u(tag) ON true` keeps it.
- Several calls in one `SELECT` list go side by side, and the shorter lists end with
  NULL. In `FROM` every element meets every other one.
- In a `SELECT` list it runs after window functions, and before `DISTINCT`, `ORDER BY`
  and `LIMIT`. As a key of `GROUP BY` it runs before the groups.
- It cannot stand in `WHERE`, in an aggregate, in a window function or before `IN` and
  `ANY` with a subquery. Call it in a subquery in `FROM` and use the column there.
- A subquery can take apart a list of the outer query, as in
  `(SELECT max(x) FROM unnest(t.scores) AS u(x))`. Its list cannot read a table before it
  as well. Take what it reads of the outer query into a table then:
  `FROM (SELECT t.scores AS l) s, other, unnest(s.l[other.n:])`.
- Not supported yet: `unnest` of a struct, and more than one level at a time.

A view stores its SQL and reads the current tables each time you query it.
A view that uses a `Query` registered from Python must be a `TEMP` view.
`sql()` accepts queries, `SHOW TABLES`, `DESCRIBE` and `EXPLAIN`. Use `execute()` for the
others, also for `EXPLAIN ANALYZE`, because that runs the query.

## Change and add rows with MERGE

`MERGE` compares a table with a source of new rows and changes, removes and adds
rows in one step. Readers see all of it or nothing. Run `examples/sql_merge.py`:

```python
--8<-- "examples/sql_merge.py"
```

The source can be anything that `FROM` takes, such as a table, a Parquet file, a
subquery in parentheses or a join. It is read once. Each kind of row has its own
clauses:

| Clause | Its rows | What it can do | Columns it can use |
|---|---|---|---|
| `WHEN MATCHED` | a row of the table with a row of the source | `UPDATE SET column = value, ...`, `DELETE` | both |
| `WHEN NOT MATCHED [BY TARGET]` | rows of the source without a match | `INSERT [(columns)] VALUES (...)` | the source's |
| `WHEN NOT MATCHED BY SOURCE` | rows of the table without a match | `UPDATE SET ...`, `DELETE` | the table's |

- After `AND`, a clause can have a condition. The first clause that fits takes the
  row, and `DO NOTHING` leaves it as it is.
- If two rows of the source would change the same row of the table, the statement
  fails and changes nothing, as in PostgreSQL. DuckDB changes the row once.
- A NULL key matches nothing under `=`, so `WHEN NOT MATCHED` takes its row. Use
  `ON t.id IS NOT DISTINCT FROM s.id` if NULL should match NULL.
- Conditions and values are only computed for the rows that reach their clause, so
  a failed cast in another row does not matter. Subqueries are an exception: one in a
  condition is computed for all rows, and one that uses no column of the row always
  runs, as in `UPDATE`.
- All expressions see the table as it was before the statement, also if the source
  reads the same table.

Rows that stay keep their order, and new rows come after them. A `MERGE` that only
inserts does not copy the table. One that changes a few rows copies only the parts of
the table around them. `RETURNING`, `UPDATE SET *` and `INSERT *` are not
supported yet, nor is a subquery in `ON` together with a `NOT MATCHED` clause.

## Declare a primary key

If one or more columns identify each row of a table, tell Quixote. Run
`examples/sql_primary_key.py` to declare a key and group by it:

```python
--8<-- "examples/sql_primary_key.py"
```

From SQL or an ADBC connection, write
`ALTER TABLE customer ADD PRIMARY KEY (id) NOT ENFORCED` after the table is
loaded. From C++, call `session.DeclarePrimaryKey("customer", {"id"})`.

Quixote does not check the key. It trusts it, so a query over a table that
breaks it can return wrong results. Declare a key only when no two rows share
its values and none of them is null, and not while another thread is writing
to the same table.

If you write a registered file again, the key stays with the columns that have
its names, wherever they are in the new file. If one of them is gone, queries
fail until you register the file again.

The planner uses the key in `GROUP BY`. When the keys of a `GROUP BY` include a
table's primary key, the other columns of that table cannot split a group, so
Quixote compares the key alone and keeps one value of each other column per
group. This also works through an inner join: a column equal to the key stands
in for it. The largest gain is for long strings such as names, addresses and
comments. `query.explain()` lists a group's compared keys before a semicolon
and the values kept for each group after it.

When the grouped rows only look such a table up, as orders look up their
customer, Quixote groups the rows first and looks the table up once for each
group. The aggregates must not read the looked-up table, and the query must
not filter it; a filtered table is joined before the grouping as written.
Rows whose lookup finds nothing are grouped too, and then dropped. If one of
them fails, for example with a modulo by zero, a failed cast or an overflow,
the query reports that error. A `WHERE` clause on one table of a
join has always behaved this way.

A subquery that compares a row with the other rows of its group uses the key
as well. Take orders joined to a few customers, kept where `amount > (SELECT
avg(o2.amount) FROM orders o2 WHERE o2.cust = customer.id)`. The outer query
already has every order of each customer it keeps, so Quixote averages those
rows and does not read `orders` a second time. The subquery must read the
same table as the outer query, matched on the join's columns alone with no
filter of its own, and the outer query must not filter that table either.

Any `INSERT`, `UPDATE`, `DELETE` or `MERGE` on the table removes the key, and so does
registering the name again, because the new rows were not checked either.
Declare it again after you load data. `DESCRIBE name` marks the key's columns
with `PRI` in its `key` column. A view cannot have a key.

## Dialect

Quixote follows PostgreSQL syntax with DuckDB's analytical conventions. It runs
DuckDB's TPC-H queries Q01 through Q22 unchanged. The sections below say where
Quixote differs from one of them, and which forms each area does not support
yet. An unsupported form raises `NotImplementedError` or `ValueError`, and types that do
not go together raise `TypeError`, as in `[1, 2]::VARCHAR`.

### Short forms

- `SELECT * EXCLUDE (a, b)` leaves columns out, and `SELECT * REPLACE (upper(name)
  AS name)` changes one in place. Both work after `t.*` too, and `EXCLUDE` comes
  first. `EXCLUDE (t.id)` removes the column of one table only.
- `s.*` gives each field of the struct column `s` as a column, with `EXCLUDE` and
  `REPLACE` as after a table. In `REPLACE`, write the field with its struct:
  `s.* REPLACE (s.a * 10 AS a)`. If a table is called `s` too, `s.*` means the table.
- `FROM t` selects every column, and `FROM t SELECT a WHERE b > 1` puts the
  tables first. `TABLE t` is the PostgreSQL spelling of `FROM t`.
- `UNION BY NAME` and `UNION ALL BY NAME` match columns by name. A column that
  one side lacks is NULL there. Without `BY NAME`, columns match by position.
- `REPLACE` is an error when its name fits several columns, such as the `id` of two
  joined tables. DuckDB replaces the first and drops the others.

Not supported yet: `* RENAME`, `* EXCEPT (a)`, `* LIKE` and `COLUMNS(...)`.

### Function names

Names in parentheses do the same as the one before them. Letter case does not matter. The
sections below and [Behavior and limits](semantics.md#values-and-reductions) say what
is special about some of them.

| For | Functions |
| --- | --- |
| Text | `length` (`len`, `char_length`, `character_length`), `octet_length` (`byte_length`, `strlen`), `bit_length`, `lower` (`lcase`), `upper` (`ucase`), `initcap`, `concat`, `concat_ws`, `trim` (`btrim`), `ltrim`, `rtrim`, `substr` (`substring`), `left`, `right`, `lpad`, `rpad`, `repeat`, `replace`, `translate`, `reverse`, `strpos` (`instr`), `position(x IN s)`, `contains`, `starts_with` (`prefix`), `ends_with` (`suffix`), `split_part`, `string_split` (`str_split`, `split`, `string_to_array`), `regexp_matches` (`regexp_like`), `regexp_extract`, `regexp_replace`, `ascii`, `chr`, `hex` (`to_hex`), `from_hex`, `md5`, `encode`, `decode` |
| Numbers | `abs`, `ceil` (`ceiling`), `floor`, `round`, `round_even` (`roundbankers`), `trunc`, `sign`, `mod`, `power` (`pow`), `sqrt`, `cbrt`, `exp`, `ln`, `log`, `log10`, `log2`, `pi`, `degrees`, `radians`, `sin`, `cos`, `tan`, `cot`, `asin`, `acos`, `atan`, `atan2`, `sinh`, `cosh`, `tanh`, `asinh`, `acosh`, `atanh`, `gcd` (`greatest_common_divisor`), `lcm` (`least_common_multiple`), `xor`, `isnan`, `isinf`, `isfinite` |
| Dates and times | `current_date` (`today`), `current_timestamp` (`now`, `get_current_timestamp`, `transaction_timestamp`), `localtimestamp` (`current_localtimestamp`), `extract(part FROM d)`, `date_part` (`datepart`), `year`, `quarter`, `month`, `week` (`weekofyear`), `isoyear`, `yearweek`, `day`, `dayofweek` (`weekday`, `dow`), `isodow`, `dayofyear` (`doy`), `hour`, `minute`, `second`, `millisecond`, `microsecond`, `epoch`, `epoch_ms`, `epoch_us`, `epoch_ns`, `dayname`, `monthname`, `last_day`, `date_trunc`, `time_bucket`, `date_diff(unit, start, end)` (`datediff`), `date_diff_days(end, start)`, `date_add`, `date_add_days`, `make_date`, `make_time`, `make_timestamp`, `make_timestamp_ms`, `make_timestamp_ns`, `to_timestamp`, `strftime`, `strptime`, `try_strptime`, `ts AT TIME ZONE z` (`timezone(z, ts)`) |
| Lists | `list_value` (`list_pack`), `list_transform` (`list_apply`, `array_transform`, `array_apply`, `apply`), `list_filter` (`array_filter`, `filter`), `len` (`list_length`, `array_length`, `cardinality`), `list_element` (`list_extract`, `array_extract`), `list_slice` (`array_slice`), `list_contains` (`list_has`, `array_contains`, `array_has`), `list_position` (`list_indexof`, `array_position`, `array_indexof`), `list_max`, `list_min`, `list_sum`, `list_avg`, `list_count`, `list_first`, `list_last`, `list_any_value`, `list_bool_and`, `list_bool_or`, `list_string_agg`, `list_aggregate` (`list_aggr`, `array_aggregate`, `array_aggr`, `aggregate`), `array_to_string`, `list_concat` (`list_cat`, `array_concat`, `array_cat`), `list_append` (`array_append`, `array_push_back`), `list_prepend(x, l)` (`array_prepend`), `array_push_front(l, x)`, `list_sort` (`array_sort`), `list_reverse_sort` (`array_reverse_sort`), `list_reverse` (`array_reverse`), `list_distinct` (`array_distinct`), `list_unique` (`array_unique`), `list_has_any` (`array_has_any`, `&&`), `list_has_all` (`array_has_all`, `@>`, `<@`), `list_intersect` (`array_intersect`), `list_inner_product` (`list_dot_product`, `array_inner_product`, `array_dot_product`), `list_negative_inner_product` (`list_negative_dot_product`, `array_negative_inner_product`, `array_negative_dot_product`), `list_cosine_similarity` (`array_cosine_similarity`), `list_cosine_distance` (`array_cosine_distance`), `list_distance` (`array_distance`), `list_norm` (`array_norm`), `list_zip` (`array_zip`), `flatten`, `range`, `generate_series`, `unnest` (`unlist`) |
| Structs and maps | `struct_pack`, `struct_extract` (`struct_field`), `map`, `map_extract` (`element_at`), `map_contains`, `map_keys`, `map_values`, `map_entries`, `map_from_entries`, `cardinality` |
| Any type | `coalesce`, `ifnull` (`nvl`), `nullif`, `if` (`iff`), `greatest`, `least`, `typeof`, `version` |
| Aggregates | `count`, `sum`, `avg`, `min`, `max`, `count_if` (`countif`), `bool_and`, `bool_or`, `bit_and`, `bit_or`, `bit_xor`, `stddev` (`stddev_samp`), `stddev_pop`, `variance` (`var_samp`), `var_pop`, `corr`, `covar_pop`, `covar_samp`, `regr_slope`, `regr_count`, `median`, `quantile_cont`, `quantile_disc` (`quantile`), `percentile_cont`, `percentile_disc`, `string_agg` (`group_concat`, `listagg`), `list` (`array_agg`), `arg_max` (`argmax`, `max_by`), `arg_min` (`argmin`, `min_by`), `first`, `last`, `any_value`, `grouping` |
| Windows, with `OVER` | `row_number`, `rank`, `dense_rank`, `percent_rank`, `cume_dist`, `ntile`, `lag`, `lead`, `first_value`, `last_value`, `nth_value`, and [most aggregates](#grouping-and-aggregates) |

### Numbers and casts

- An underscore may separate two digits of a number: `1_000_000`. A name that
  touches a number, as in `0x10` or `1abc`, is an error. DuckDB reads it as an
  alias, so `SELECT 0x10` returns 0 there. Hexadecimal, octal and binary
  integers are not supported.
- `/` returns a floating-point result. `//` performs truncating integer division
  on integers (raising on zero or signed-minimum overflow) and floating-point
  division with a zero check on floats and decimals, matching DuckDB. `//` and `%`
  of a `UBIGINT` and a signed number, such as `id // 10`, return a `DECIMAL(20, 0)`.
- A whole number that needs more than 64 bits is a `DECIMAL` without a scale, where
  DuckDB has a `HUGEINT`. `//` divides it as a whole number too:
  `18446744073709551616 // 10` is 1844674407370955161. A column of a table cannot
  tell such numbers from other decimals, so `//` returns a `DOUBLE` for it, as for
  such a number in a struct or map with a `DECIMAL` beside it. A sum that is divided
  has up to 38 digits and no room for a fraction: where it meets one, as in
  `coalesce(sum(u - b) // 7, 2.5)`, the query fails. A cast helps, as in
  `(sum(u - b) // 7)::DOUBLE`.
- `round`, `floor`, `ceil` and `trunc` of an integer return its own type. `round(x, -2)`
  gives hundreds, and is an error if the result does not fit. DuckDB returns `DOUBLE` for
  `floor` and `ceil`, and a wider type for `round` of an unsigned integer.
- `round_even(x, n)` rounds like `round(x, n)`, but a number exactly in the middle goes
  to the even digit and not away from zero: `round_even(2.5, 0)` is 2 and
  `round_even(3.5, 0)` is 4. The number that is stored counts. So `2.675` is in the
  middle as a `DECIMAL`, and `2.675::DOUBLE` is not, because it is a little less.
- One-argument `log(x)` is base 10; `log(base, x)` takes the base first.
  `sqrt`, `ln`, `log`, `log10`, `log2`, `exp`, `power`/`pow`, and `pi()` return
  `DOUBLE` with IEEE 754 `NaN`/`inf` at domain edges. `sign` returns `TINYINT`.
  `cbrt`, `degrees`, `radians`, `sin`, `cos`, `tan`, `cot`, `atan2(y, x)` and the
  inverse and hyperbolic functions `asin` to `atanh` also return `DOUBLE`.
  `isnan`, `isinf` and `isfinite` test a number.
- `gcd(a, b)` and `lcm(a, b)` return `BIGINT`. `&`, `|`, `<<`, `>>`, `~` and
  `xor(a, b)` work on integers. `<<` raises an error when it would lose a bit or
  when the value or the count is negative; PostgreSQL drops the bits.
- `x ^ y` and `x ** y` are powers and return `DOUBLE`. As in DuckDB and
  PostgreSQL, `-3 ^ 2` is 9, `2 ^ 3 ^ 2` is 64, the operators `&`, `|`, `<<` and
  `>>` have one precedence below `+`, so `1 | 2 & 3` is 3, and `~1 + 1` is
  `~(1 + 1)`.
- `+`, `-`, `*` and a minus sign on integers are an error if the result does not fit into its
  type. Two `INTEGER` columns give an `INTEGER`, so write `CAST(a AS BIGINT) + b` if a sum can
  be larger. A plain number such as `1` is a `BIGINT`, and so is `a + 1`.
- An error in one condition does not count for a row that another one drops, wherever they
  stand: `WHERE s::INTEGER > 3 AND g = 0` works if only rows with another `g` have a bad text.
  The same holds for `OR`, `CASE` and `FILTER`. The
  [exceptions](semantics.md#types-and-overflow) are mostly about joins and subqueries.
- `sum` of signed integers returns `BIGINT` and that of unsigned ones `UBIGINT`, also with
  `OVER`. DuckDB returns `HUGEINT`. A total that does not fit is an error. To get it, add up
  decimals: `sum(CAST(x AS DECIMAL(38, 0)))`. `sum` of a `BOOLEAN` counts the rows where it is true.
- `CAST` and `::` round as in DuckDB: floating-point to integer rounds ties
  to even, while decimal, string, and floating-point-to-decimal casts round
  ties away from zero. `cast()` in Python and `Cast()` in C++ do the same.
- `INT8` is an error, because it means one byte in some systems and eight in DuckDB and
  PostgreSQL. Use `TINYINT` for one byte and `BIGINT` for eight.
- A cast from `DOUBLE` or `REAL` to a decimal gives the decimal nearest to the
  exact value of the number, up to all 38 digits. This differs from DuckDB:
  `0.75::DOUBLE::DECIMAL(38, 26)` is exactly 0.75 here and 0.75000000000000007868514304
  there. A number that is written with up to 15 digits also counts as a tie if its product
  with the power of ten is one, as in DuckDB: `0.015 * 100` is 1.5, so 0.015 becomes 0.02 in
  `DECIMAL(9, 2)`, but `1.005 * 100` is 100.49999999999999, so 1.005 becomes 1.00.
- `greatest(...)` and `least(...)` ignore nulls unless every argument is null,
  matching DuckDB and PostgreSQL. `ifnull(a, b)` and `nvl(a, b)` alias
  `coalesce(a, b)`, and `iff(c, a, b)` aliases `if(c, a, b)`. `nullif(a, b)` returns the
  type of `a`, as in DuckDB, also if `b` has a wider one. `typeof(x)`
  returns the expression's SQL type name. `version()` returns the Quixote
  release as a `VARCHAR`, the same string as Python's `quixote.__version__`.
- `TRY_CAST(x AS type)` supports the same source/target pairs as `CAST` and
  returns `NULL` wherever Quixote's `CAST` raises a conversion, overflow, or
  parse error, while keeping errors from `x` itself. Text that DuckDB's looser
  parsers accept and Quixote's `CAST` rejects, such as `'0x10'` or `'1_000'` for
  an integer, returns `NULL` under `TRY_CAST`.
- A whole number beyond the range of `BIGINT`, from 9223372036854775808 on, is an exact
  `DECIMAL` with up to 38 digits. If you compare it with a `UBIGINT` column, it is a `UBIGINT`
  if it fits. In `coalesce`, `CASE` and arithmetic it stays a `DECIMAL`, and operators on bits
  such as `&` need `18446744073709551615::UBIGINT`.
- A quoted literal takes the type of the value beside it: `id = '5'` compares numbers,
  and `coalesce(day, '2024-05-05')` is a date. The same holds in `IN`, `BETWEEN`,
  `CASE`, `VALUES` and arithmetic, but in a division it is a `DOUBLE`, or a `FLOAT` beside a
  `FLOAT`: `1 / '2.5'` is 0.4. If it cannot be converted, the statement fails before it runs.
  A quoted time keeps its digits. Beside a column in seconds, `'2024-05-05 10:00:00.5'` is one in
  milliseconds, so no value of that column is equal to it, and `coalesce` gives milliseconds.
  Other text needs a `CAST`, such as a `VARCHAR` column beside a number.
- Text casts to `BOOLEAN` from `true`, `t`, `yes`, `y`, `1` and their opposites in
  any case, as in DuckDB. PostgreSQL also takes `on` and `off`.
- Every number and `BOOLEAN` casts to `VARCHAR`, so `price || ' EUR'` works. A
  `FLOAT` or `DOUBLE` prints the shortest digits that read back as the same
  number, such as `0.1`, `100000.0` or `1e+16`. A `DECIMAL` prints all its
  decimal places and always a digit before the point; DuckDB prints
  `DECIMAL(3,3)` as `.125`.
- A cast between `VARCHAR` and `BLOB` uses DuckDB's notation: `\xAA` is one byte
  and every other ASCII character stands for itself. `'a\x41'::BLOB` has the
  bytes of `aA`, and `X'00ff41'::VARCHAR` is `\x00\xFFA`. The text also writes
  quotes and backslashes as `\x27`, `\x22` and `\x5C`.
- `encode(text)` returns the UTF-8 bytes of a text. `decode(blob)` returns the
  text of such bytes and raises an error for others. PostgreSQL's functions of
  these names take a format and work the other way round.
- A quoted literal beside a `BLOB` is a `BLOB`, as in `b = 'abc'`. Any other
  text needs a `CAST`, and so does a `BLOB` where text is expected: `upper(b)`
  is an error.

### Dates and times

- `date - date` returns the number of days as `int64`. `date + n` and
  `date - n` return the date `n` days away, for any integer `n`.
- Comparing or unifying a `DATE` with a `TIMESTAMP` promotes `DATE32` to
  midnight UTC in that timestamp's unit and timezone (`DATE64` keeps its
  milliseconds at millisecond precision or finer). A `TIMESTAMP` column can be
  compared with a constant that its unit does not reach: every `TIMESTAMP_NS`
  is before `DATE '9999-12-31'`, or just `'9999-12-31'`. Two columns are compared in
  the finer unit, and a value that does not fit it is an error. Casting a `TIMESTAMP` to
  `DATE` or `TIME` always floors to the target unit (including nanosecond values
  within 500 ns of a boundary, where DuckDB rounds through microsecond
  timestamps). So does a cast to `DATE64`, which gives whole days.
  Casting a zoned timestamp to `VARCHAR` formats in UTC with `+00`.
  Comparing a `DATE` or `TIMESTAMP` column with a `VARCHAR` column requires an
  explicit `CAST` (quoted string literals still coerce directly).
- `current_date` (`today()`, `current_date()`) returns the UTC `DATE` and
  `current_timestamp` (`now()`) returns the UTC `TIMESTAMPTZ` (microseconds).
  The instant is captured once when a statement is planned, so every call in
  one statement returns the same value and collecting the same `Query` object
  again repeats it (querying a `VIEW` or calling `sql()` again captures a fresh
  instant). `localtimestamp` (`current_localtimestamp()`) is the same time as a `TIMESTAMP`
  without a zone. The time zone of a session is always UTC, also if the computer has
  another one; write `now() AT TIME ZONE 'Europe/Berlin'` for the time of a place.
  Unquoted `current_date`, `current_timestamp` and `localtimestamp` resolve to a column
  or alias of that name when one is in scope, matching DuckDB.
- `extract(...)`, `date_part(...)`, and the scalar functions `dayofweek`
  (`weekday`), `isodow`, `dayofyear`, `week` (`weekofyear`, ISO 8601),
  `quarter`, and `epoch` work on dates and timestamps. So do `isoyear`, the year that the
  week belongs to, and `yearweek`, which has both: 1 January 2021 is in week 202053. `hour`, `minute`, `second`
  and `epoch` also work on `TIME`. `date_trunc` supports `'week'` (Monday) and
  `'quarter'` in addition to `'year'`, `'month'`, `'day'`, `'hour'`, `'minute'`,
  and `'second'`; SQL `extract`, `date_part`, and `date_trunc` accept plural unit
  names, and `date_trunc` on a `DATE` input returns a `DATE` (DuckDB returns a
  `TIMESTAMP`). Calendar parts and truncation are computed in UTC. A `DATE` is midnight, so its
  `hour`, `minute` and `second` are 0.
- `millisecond` and `microsecond` of a `TIMESTAMP` or `TIME`, also in `extract`
  and `date_part`, count the seconds too, as in DuckDB: for 12.345 seconds,
  `millisecond` is 12345.
- `ts AT TIME ZONE 'Europe/Berlin'`, or `timezone('Europe/Berlin', ts)`, turns a
  `TIMESTAMPTZ` into the local time there, as a `TIMESTAMP`, and a `TIMESTAMP` or
  `DATE` that means local time into a `TIMESTAMPTZ`. So
  `extract(hour FROM ts AT TIME ZONE 'Europe/Berlin')` is the hour in Berlin, and
  `(ts AT TIME ZONE 'Europe/Berlin')::DATE` the day there.
  - A local time that comes twice because clocks go back is the later one. One that is
    skipped because they go forward counts with the offset before: 02:30 is then
    03:30. DuckDB and PostgreSQL do the same.
  - The zone is a constant with a name of the IANA database, in any case. An offset such
    as `'+02:00'` is an error, and so is a zone from a column. `'Etc/GMT-2'` is always
    two hours *ahead* of UTC.
  - The rules are those of the IANA database 2026f. They are part of Quixote, so the
    answer is the same on each computer, and a new rule comes with a new release. For
    times before 1970 each city has its own history, while DuckDB gives many the one of
    a larger city nearby.
- `strftime(ts, format)`, `strptime(text, format)` and `try_strptime` take a
  constant [format](semantics.md#date-formats) with DuckDB's specifiers.
  `dayname`, `monthname`, `last_day`, `make_date`, `make_time`,
  `make_timestamp`, `date_add` and `datepart` (`date_part`) are also supported.
- `to_timestamp(seconds)` returns a UTC `TIMESTAMPTZ`. `epoch_ms(n)` turns
  milliseconds into a `TIMESTAMP`, and `epoch_ms(ts)` turns a timestamp into
  milliseconds. It rounds down, as other conversions do; DuckDB rounds a
  timestamp to the nearest millisecond. `epoch_us(ts)` and `epoch_ns(ts)` give
  microseconds and nanoseconds, and all three also take a `TIME` or an `INTERVAL`.
  `make_timestamp_ms(n)` is another name for `epoch_ms(n)`, and `make_timestamp_ns(n)`
  gives a `TIMESTAMP_NS`.
- A `DATE` plus a `TIME`, in either order, is a `TIMESTAMP`.
- `time_bucket(INTERVAL '15 minutes', ts)` returns the start of the bucket. As in
  DuckDB, buckets of months count from January 2000 and all others from Monday,
  3 January 2000. `time_bucket(INTERVAL 1 DAY, ts, 'Europe/Berlin')` counts them in the
  local time of a zone: buckets of days, weeks, months and years begin at midnight there,
  so a day can have 23 or 25 hours, while `INTERVAL 24 HOURS` stays 24. `ts` is a
  `TIMESTAMPTZ`. Where midnight comes twice, as in Havana on 3 November 2024, a day begins
  with the first one, so each time is in the bucket of its local date; DuckDB can count that
  hour to the day before.
  The third argument can also be a constant date or timestamp where one of the buckets
  begins, as in `time_bucket(INTERVAL 7 DAY, d, DATE '2024-01-02')` for weeks from a
  Tuesday, or an interval to shift them by. For months only the month of an origin
  counts.
- `INTERVAL` can be added to and subtracted from `DATE` and `TIMESTAMP` columns
  and constants. The text form takes several parts and the usual abbreviations:
  `INTERVAL '1 year 2 months'`, `'1 day 02:03:04'`, `'1h30m'`, `'2 weeks ago'`.
  Months are added first, then days, then time, with month-end clamping in UTC.
  `DATE +/- INTERVAL` with day, week, month, quarter, or year units returns a
  `DATE` (DuckDB returns a `TIMESTAMP`); sub-day units on a `DATE` return a
  microsecond `TIMESTAMP`. `TIMESTAMP(s/ms/ns) +/- INTERVAL` keeps or widens
  its unit rather than converting `s`/`ms` to `us`. A fraction of a week or a
  smaller unit is supported in the text form, and one of a month or longer is
  not.
- The number of units can come from a column: `ts + n * INTERVAL 1 DAY`,
  `ts + INTERVAL (n) DAY` and `ts + to_days(n)` are the same, for all ten units
  (`to_months`, `to_hours`, ...). `n` is a whole number; DuckDB also takes fractions.
- `date_diff(unit, start, end)` (and `datediff`) supports the same ten units
  across dates, timestamps (including mixed date/timestamp inputs), and times
  (for sub-day units). It counts UTC unit boundary crossings (with `week`
  dividing elapsed days by 7 toward zero, matching DuckDB); nanosecond inputs
  floor to the target unit rather than rounding through microseconds.
- **The difference of two times.** `dropoff - pickup` is an `INTERVAL`: a length of time, such
  as `33 days 01:30:00.5`. Dates and timestamps can be mixed, and two `TIME` values work, too.
  Two dates give the number of days between them, a `BIGINT`, as in DuckDB and PostgreSQL.
  You can compare lengths, sort, group and join by them, store them in a table, and use
  `min`, `max`, `sum`, `avg`, `median` and window functions. DuckDB has no `sum` for them.

    ```sql
    SELECT zone, avg(dropoff - pickup) AS typical, epoch(sum(dropoff - pickup)) / 3600 AS hours
    FROM trips
    WHERE dropoff - pickup BETWEEN INTERVAL 1 MINUTE AND INTERVAL 5 HOUR
    GROUP BY zone;
    ```

    `epoch(x)` gives the seconds as a `DOUBLE`, and `x / INTERVAL 1 MINUTE` the minutes.
    `x // INTERVAL 1 MINUTE` counts whole minutes, and `x % INTERVAL 1 MINUTE` is the rest.
    `x * 2`, `x / 2`, `-x` and `abs(x)` are lengths again. `EXTRACT(day FROM x)` counts whole
    days, and `hour`, `minute` and `second` are those beside the days.

- **An `INTERVAL` as a value has no months.** It is a number of seconds, milliseconds,
  microseconds or nanoseconds, the finer unit of the two times, and a day is 24 hours. So
  `SELECT INTERVAL 1 MONTH` is an error, while `ts + INTERVAL 1 MONTH` works. Only in a
  comparison a month counts as 30 days, as in DuckDB and PostgreSQL. A text column cannot be
  cast to `INTERVAL`, and a text constant can. Beside a length, such a constant is one, too, as
  in `x > '1.5 seconds'`, with all digits up to nanoseconds. `INTERVAL '...'` has microseconds.

Not supported yet: unquoted columns named `current_date`, `current_timestamp` or
`localtimestamp` in compound `ORDER BY` expressions or post-aggregation scopes (quote
them, as in `"current_date"`, so they never fall back to the clock); dates outside the microsecond timestamp
range in string-literal `date_diff` or sub-day `INTERVAL` folding.

### Strings and patterns

- `concat(...)` skips nulls; `a || b` returns null when either side is null. Both join lists too.
- `s[2]` is a character and `s[2:4]` a range of characters, both ends included.
  Negative positions count from the end and either end can be left out: `s[-3:]`.
  A `BLOB` cannot be sliced.
- `substr(s, start, length)` counts from the end when `start` is negative, as in
  DuckDB, MySQL and SQLite; PostgreSQL counts the positions before the first
  character instead. A negative length returns the characters before `start`.
- `string_split(s, ',')` is the list of the parts between the separators, and with
  `''` of the characters. `str_split`, `split` and `string_to_array` do the same.
  `split_part(s, ',', 2)` is faster if you need one part.
- `trim(BOTH 'x' FROM s)`, `trim(s, 'xy')`, `ltrim` and `rtrim` remove any of the
  given characters.
- `hex(x)` and `to_hex(x)` accept a string, `BLOB` or integer and return
  upper-case digits; a negative integer has the 16 digits of its 64-bit form.
  PostgreSQL's `to_hex` returns lower-case digits, eight for an `INTEGER`.
  `md5(x)` returns lower-case digits. `from_hex` requires a constant.
- `reverse(s)` reverses Unicode code points as in PostgreSQL rather than
  grapheme clusters as in DuckDB.
- `regexp_matches`, `regexp_extract` and `regexp_replace` take options as a constant at the
  end, as in DuckDB: `i` ignores case, `s` lets `.` match a newline too, `l` looks for the
  pattern as plain text, and `g` in `regexp_replace` changes every match, as in
  `regexp_replace(s, 'colou?r', 'color', 'gi')`. `c`, `m`, `n` and `p` ask for what holds
  without them. Any other letter is an error.
- `SIMILAR TO` and `~`, `!~`, `~*`, `!~*` follow DuckDB: `SIMILAR TO` runs a
  full-string regular expression match (without PostgreSQL's `%`/`_` wildcards
  or `ESCAPE`), and `~` searches anywhere in the string. All five require a
  constant pattern and share the [regular expression limits](semantics.md#regular-expressions).

### Aliases

- A `SELECT` item can use the alias of an earlier one, and `WHERE`, `HAVING`,
  `QUALIFY` and expressions in `ORDER BY` or `DISTINCT ON` can use any of them:
  `SELECT price * qty AS total, total * 0.2 AS tax FROM sales WHERE total > 10`.
- A list of column names after an alias can be shorter than the columns. In
  `FROM sales AS s(day)` the other columns keep their names. The same holds for
  `WITH s(day) AS (...)` and `CREATE VIEW s(day) AS ...`.
- As in DuckDB, an input column wins over an alias of the same name. Two places
  differ. `ORDER BY name` or `DISTINCT ON (name)` alone means the output column,
  and `HAVING` reads `name` as an alias unless it is one of the grouped columns.
- In a subquery, an alias wins over a column of the outer query. `QUALIFY` and
  the aggregates in `HAVING` differ: DuckDB reads the outer column or alias
  there, unless `QUALIFY` names a `GROUP BY` alias. Quixote refuses such a name,
  except where a [correlated subquery](#subqueries) has it in an aggregate in
  `HAVING`. Give the output another alias.
- An alias that two different outputs share is an error in all of these clauses
  and in `GROUP BY`. `ORDER BY name` and `DISTINCT ON (name)` alone also refuse a
  name that outputs have without an alias. Both `SELECT a AS x, b AS x FROM t
  ORDER BY x` and `SELECT * FROM t JOIN u ON t.k = u.k ORDER BY k` fail, as in
  PostgreSQL; DuckDB runs the first and sorts by the last `x`. Use a position,
  `ORDER BY 1`, or give the outputs different names. Outputs that repeat one
  expression can share a name, except in an `ORDER BY` after a set operation or a
  query in parentheses.
- An alias stands for its expression, so using it repeats the work. The same holds
  for a view. A statement in which nested subqueries or views give more than 20,000
  `SELECT`s this way is an error. Store the result of an inner one in a temporary
  table.

- For a struct column `s`, `s.f` reads its field `f`. It is an error if two joined
  tables have a column `s`, even if only one of the two has fields. Write `t.s.f`.
- Any other struct value goes in brackets: `(coalesce(s, r)).f`. A list element needs
  none, as in `items[1].f`. `s['f']` reads the field too. In a map with text keys,
  `(m).k` is `m['k']`.

Not supported yet: an outer query's alias inside a subquery, as in
`SELECT k AS a, (SELECT max(w) FROM u WHERE u.k = a) FROM t`, and the name of a
table as a value that means its whole row, as in `SELECT t FROM t`.

### Sorting and windows

- `ORDER BY ALL` sorts by every output column from left to right. `DESC` and
  `NULLS FIRST` after it apply to each.
- `ORDER BY` puts nulls last for both `ASC` and `DESC` unless you write
  `NULLS FIRST`.
- `LIMIT`, `OFFSET` and `FETCH FIRST` take a constant expression, such as `LIMIT 2 * 10` or
  `LIMIT coalesce(?, 100)`. It gives a whole number from 0 on, and NULL means no limit. It cannot
  read a column or have a subquery. DuckDB also takes `2.0` and `'2'`, and rounds.
- `QUALIFY` takes a boolean or a number, which is true unless it is zero, as
  `WHERE` does. It rejects ambiguous `SELECT` aliases, where DuckDB picks the last
  of them.
- Named `WINDOW` definitions follow DuckDB's left-to-right resolution and
  non-override extension rules, and are also visible in `ORDER BY` of the same
  `SELECT` as in PostgreSQL.
- `percent_rank()`, `cume_dist()`, and `ntile(n)` are supported in SQL. Constant
  non-positive `ntile` counts fail at plan time even on empty input; dynamic
  non-positive counts fail at evaluation time on surviving rows.
- `ROWS`, `RANGE` and `GROUPS` frames take any bounds and `EXCLUDE`. A `RANGE`
  distance is a number, or an `INTERVAL` for dates, timestamps, times and intervals. Integer
  and decimal keys take only integer and decimal distances, so write `0.5` and
  not `5e-1`. DuckDB compares those keys in floating point instead. As in
  PostgreSQL, a distance may be larger than the key's type can hold, where DuckDB
  raises an error, and `REAL` keys measure distances in `DOUBLE`.
- Window aggregates accept `FILTER (WHERE ...)`, and `count`, `sum` and `avg`
  accept `DISTINCT`. Write `IGNORE NULLS` inside the parentheses, as in
  `last_value(price IGNORE NULLS)`.

Run `examples/sql_window_frames.py` for a moving average, a weekly total and a
value carried forward over nulls:

```python
--8<-- "examples/sql_window_frames.py"
```

Not supported yet: frame offsets that vary by row, correlated subqueries that
use `QUALIFY` or `WINDOW`, and subqueries inside a window function or its
specification under `QUALIFY`.

### Grouping and aggregates

- `GROUP BY ALL` groups by every non-aggregate expression in the `SELECT` list
  that references an input column, also from inside a subquery. If you list the
  keys yourself, give a subquery by its position or alias, as in `GROUP BY 1`. A
  repeated subquery does not count as the same key. Unlike DuckDB, an
  expression that combines a grouped key with an aggregate (such as
  `region || CAST(count(*) AS VARCHAR)`) is allowed when `region` is also
  selected.
- `bool_and(x)` and `bool_or(x)` are supported without PostgreSQL's `every(x)`
  alias, following DuckDB 2.0.1.
- `median(x)`, `quantile_cont(x, p)`, `quantile_disc(x, p)` (alias `quantile`)
  and `percentile_cont(p)` or `percentile_disc(p) WITHIN GROUP (ORDER BY x)`
  return DuckDB's types. The discrete forms keep the type of `x`. The others give
  `DOUBLE` for integers, `DECIMAL` for decimals and `TIMESTAMP` for dates. In
  `quantile_cont` and `quantile_disc` a negative `p` counts from the largest
  value. `p` must be one constant; lists of quantiles are not supported.
  Decimals and times interpolate exactly, so `quantile_cont` of 1.0 to 7.0 at
  0.3 is 2.8, where DuckDB's rounding gives 2.7.
- `string_agg(x, separator ORDER BY ...)` (aliases `group_concat` and `listagg`)
  joins the non-null values of a group, and `list(x ORDER BY ...)` (alias
  `array_agg`) keeps all of them, nulls included. The separator is a constant
  text and defaults to a comma, also for binary values, which give a binary value. Without
  `ORDER BY` the values can come in any order. With `DISTINCT` you can order by
  any expression, and the first of equal values stays; DuckDB allows only the
  value itself.
- `arg_max(x, y)` and `arg_min(x, y)` (aliases `max_by` and `min_by`) return `x`
  from the row with the greatest or least `y`, ignoring rows where either is
  null. Where rows tie, `arg_max(x, y ORDER BY z)` takes the first of them in that
  order.
- `first(x ORDER BY y)` and `last(x ORDER BY y)` can return a null, and
  `any_value(x ORDER BY y)` skips nulls. `first(x)` alone takes any row, and
  `last` requires an `ORDER BY`.
- Where rows still tie, their order in the source decides, by
  [the same rules as in Python](semantics.md#aggregates).
- `corr(y, x)`, `covar_pop`, `covar_samp` and `regr_slope` use the rows where both
  numbers are present. An infinity or a `NaN` among them gives `NaN`. `corr` of a
  number that never changes is `NaN`, and so is `regr_slope` where `x` never
  does, as in DuckDB; PostgreSQL returns null. `regr_count(y, x)` is the number of
  those rows.
- `ORDER BY` inside other aggregates has no effect where the order cannot matter.
  It is an error in a floating-point `sum` or `avg`, in the variance functions and
  in those of two numbers such as `corr`, where it can change the result.
- `bit_and(x)`, `bit_or(x)` and `bit_xor(x)` take integers and return their type.
- `count_if(condition)` (alias `countif`) counts the rows where a boolean
  condition is true. It is zero when there are none; DuckDB returns null if every
  condition is null.
- `SELECT DISTINCT ON (keys) ...` follows DuckDB: `ORDER BY` need not start with
  the `DISTINCT ON` keys, and omitting `ORDER BY` keeps one arbitrary row per
  key.
- `GROUP BY ROLLUP(...)`, `CUBE(...)`, `GROUPING SETS(...)`, `GROUP BY ()`, and
  `GROUPING(...)` follow DuckDB (`GROUPING(...)` returns an `int64` bitmask).
  Grouping sets expand up to 1,024 sets, read their input once per set, and are
  not supported inside correlated subqueries.

Not supported yet: `arg_max(x, y, n)`; `string_agg`, `list` and quantiles of
`DISTINCT` values with `OVER`; and subqueries in grouping-set keys.

### Subqueries

- Tuple equality (`(a, b) = (c, d)`) and tuple `IN` lists follow PostgreSQL
  three-valued logic, matching `(a, b) IN (SELECT ...)`, rather than DuckDB's
  struct comparison on null fields.

- A scalar subquery that finds no row is NULL, and one that finds two is an
  error. As in DuckDB, that error does not depend on `CASE` or `OR`: it is raised
  even if no row needs the value. PostgreSQL raises it only for a row that does.
  Another `AND` condition in `WHERE`, `HAVING` or `QUALIFY` removes rows before a
  correlated subquery is checked for them. Add `LIMIT 1` or use an aggregate to
  read one row.
- A subquery can compare its rows with the outer query in any way, not only with
  `=`. It can also use outer columns in its `SELECT` list, in `HAVING`,
  in `ORDER BY` and inside an aggregate, as in
  `(SELECT sum(o.amount * c.rate) FROM orders o WHERE o.day < c.day)`. A subquery
  inside another one can read every query around it.
- For the latest row of each key, write
  `(SELECT o.amount FROM orders o WHERE o.cust = c.id ORDER BY o.day DESC LIMIT 1)`.
  Use `LATERAL` for several columns or rows.
- Quixote does not run such a subquery once for each outer row. It joins on the
  equalities, or it answers each distinct combination of the outer values with one
  join. Without an equality or a [range](#joins-and-common-table-expressions) between
  the two queries that join tests every pair of rows.

- An aggregate that reads only outer columns belongs to the outer query, also in a
  subquery: `HAVING EXISTS (SELECT 1 FROM budgets b WHERE b.amount < sum(o.amount))`.
  A subquery can read a computed group key in the same way, if it is written as in
  `GROUP BY`.
- A subquery in its `FROM`, and each part of a `UNION`, `INTERSECT` or `EXCEPT`, can
  read the outer query too:
  `(SELECT sum(n) FROM (SELECT o.amount AS n FROM orders o WHERE o.cust = c.id UNION ALL SELECT 1) q)`.
  It does not see the tables beside it in the same `FROM`. DuckDB takes a name from
  there first if it is in both places.

Not supported yet, each with an error that names the form: reading the outer query
from `GROUP BY`, `VALUES`, a common table expression or the `ON` of a join in `FROM`.
A correlated subquery that is not a plain `EXISTS` on an equality also cannot use
window functions, `QUALIFY`, `DISTINCT ON` or `GROUPING SETS`.

### Joins and common table expressions

- `ON` takes any comparison for every kind of join. An equality looks its rows up,
  and so does `a.x IS NOT DISTINCT FROM b.x`, which also finds a `NULL` for a `NULL`,
  except for `BLOB` and `TIME` columns, lists, structs and maps. A range of a number,
  date or time is looked up as well, among the rows with equal keys or among all rows:
  `q.ts <= t.ts AND q.ts > t.ts - INTERVAL 5 MINUTE`, `x BETWEEN r.low AND r.high`, or
  only one end. The value to look for can be calculated, but from the columns of one
  table. Or write the distance: `t.ts - q.ts < INTERVAL 5 MINUTE` and
  `abs(a.day - b.day) <= 7` are ranges as well. With a distance of decimals, or with two
  ranges and an `OR`, the join tests all rows with equal keys. Without an equality and
  a range between the two tables, it tests every
  pair of rows, so its time grows with the product of their row counts. Comparisons of
  numbers, dates and times are much faster there than functions and texts. Without an
  equality, the join keeps one of the tables in memory. If that does not fit, it goes to
  disk if there is a range, and else the query fails. An outer join keeps the table that it
  estimates to be smaller.
  A `SEMI`, `ANTI` or `FULL JOIN` without an equality tests every pair even for a
  condition that reads only one table, such as `c.id < 3`. `WHERE EXISTS` gives the
  same rows as a `SEMI JOIN` and is much faster, and so is `WHERE NOT EXISTS` in
  place of an `ANTI JOIN`.
- In `a JOIN b ON a.x + 1 = b.y`, a row whose `a.x + 1` does not fit into its integer type
  has no partner in `b`, because no value of `b.y` is equal to it. The same holds for such an
  equality in `WHERE` and in `EXISTS`. In all other places it is an
  [error](semantics.md#types-and-overflow): if both sides calculate, as two such numbers could
  be equal, and in an equality that not all parts of an `OR` have.
- A name in `ON` belongs to the two sides of its join, and never to a table that is
  joined later. Among inner joins it can also belong to a table before them, as in
  `FROM t, a JOIN b ON a.k = t.k`. A subquery in `ON` cannot name such a table, as
  in PostgreSQL. Move the condition to the `ON` of the join with that table, or to
  `WHERE` if no outer join is around it.
- An alias after a join in parentheses makes one table of it:
  `SELECT q.day FROM (sales JOIN shops USING (shop)) AS q`. The names `sales` and
  `shops` do not reach outside. If both have a column `id`, the second is `q.id_1`.
- `NATURAL JOIN` joins on every column name the two tables share. When they share
  none it is an error, as in DuckDB, where PostgreSQL returns every pair. `*` shows
  the shared columns first, as `USING` does and as PostgreSQL does. DuckDB leaves
  them in their place in the left table.
- `FROM t, LATERAL (SELECT ...) l` evaluates the subquery for each row of the
  tables to its left. `LEFT JOIN LATERAL (...) l ON true` also keeps a row for
  which it finds nothing. The subquery can do what a correlated subquery can.
  Write `LATERAL`, as PostgreSQL requires. DuckDB also accepts such a subquery
  without the word. If the subquery compares with the outer row by `<`, `>` or `<>`,
  a condition outside, such as `l.b = t.b` or one on a computed column, is tested
  only after every pair is made. Inside of the subquery it is tested before. That can
  give other rows if the subquery has a `LIMIT`, an aggregate or a window function, or
  if it is behind a `LEFT JOIN`, which keeps the rows without a match.
- Without `LATERAL`, a subquery in `FROM` reads only its own names. With two of
  them joined, each with its own `rn`, `QUALIFY rn = 1` always filters on the `rn`
  beside it. DuckDB 2.0.1 reads the first `rn` in the second subquery.

Not supported yet: `POSITIONAL JOIN`, a subquery in the `ON` of an outer join, and an
equality between two lists or structs in `ON`.
`LATERAL` cannot have `USING` or `NATURAL`, or a `RIGHT` or `FULL JOIN` behind it
after a comma.

### The nearest row in time

`ASOF JOIN` gives each row at most one of the other table: the last one at or before its
time. Run `examples/sql_asof_join.py` to find the quote that was valid at each trade:

```python
--8<-- "examples/sql_asof_join.py"
```

- `ON` takes any number of equalities and one comparison of a time of each table. `t.ts >= q.ts`
  finds the last quote at or before the trade, and `t.ts > q.ts` the last one before it. `<=` and
  `<` find the next one. The time can be a timestamp, a date, a time of day or a whole number.
- `ASOF JOIN` keeps the rows with a match, and `ASOF LEFT JOIN` keeps all. `ASOF SEMI JOIN` and
  `ASOF ANTI JOIN` keep those with and without a match.
- `USING (sym, ts)` joins on equal `sym` and on the last `ts` at or before that of the row. The
  result has the `ts` of the first table. The other one is `quotes.ts`.
- Say how old the match can be with `t.ts - q.ts <= INTERVAL 5 MINUTE`, or with
  `q.ts >= t.ts - INTERVAL 5 MINUTE`.
- A condition in `ON` that reads only the second table, such as `q.bid > 0`, holds before the
  nearest row is chosen, so an older row can match. In `WHERE` it is tested on the row that was chosen.
- Of several rows with the nearest time, the last one of the table counts, or the first one with
  `<=` or `<`. DuckDB can take any of them.
- DuckDB refuses a second comparison such as `q.ts >= t.ts - INTERVAL 5 MINUTE`, and takes only
  the distance.

These work in DuckDB and are errors here:

- a time that is a floating-point number, a decimal, a text or a boolean. Write
  `to_timestamp(t.seconds) >= to_timestamp(q.seconds)` for seconds since 1970
- a key that is a floating-point number or a decimal, and `IS NOT DISTINCT FROM` between two keys
- any other condition that reads both tables, such as `q.venue <> t.venue`, and a subquery in `ON`
- `ASOF RIGHT JOIN` and `ASOF FULL JOIN`, and a second table that is `LATERAL`

[`asof_join`](semantics.md#the-latest-row-at-a-time) does the same in Python and C++, and its
rules for memory and nulls hold here too.

### Recursive queries

`WITH RECURSIVE` follows a hierarchy or a graph. The part before the last `UNION`
runs once. The part after it runs in rounds. In each round the name of the
expression stands for the rows that the round before added, and the query ends
when a round adds none.

Run `examples/sql_recursive.py` to list everyone below a manager and to follow
links that go round in a circle:

```python
--8<-- "examples/sql_recursive.py"
```

- `UNION` drops a row if one with the same values in all columns is there already. So it
  ends on data with circles, as long as the rows repeat. A column that changes in every
  round, such as a depth or a path, makes each row a new one. Then give the recursion an
  end, such as `WHERE depth < 10` in its last part.
- `UNION ALL` keeps every row. It ends when the last part finds no more, for example
  because of its `WHERE`. On data with circles it goes on until a `LIMIT` or until you
  cancel it, unless the query fails at its memory limit before.
- A `LIMIT` after the last part, as in `... UNION ALL SELECT n + 1 FROM r LIMIT 100`,
  counts all rows, with those of the first part, and ends the recursion. SQLite
  does the same. DuckDB and PostgreSQL refuse it. `LIMIT` on the query that reads
  the expression ends it too. Put the last part in parentheses to limit each round.
- The first part decides on the names and types of the columns, and the values of
  the last part are cast to them, as in DuckDB. After `SELECT 1`, a column takes
  `2.5` as 3. Write `SELECT 1::DOUBLE` to keep the fraction. PostgreSQL raises an
  error instead. A `NULL` in the first part, as in `SELECT id, NULL AS parent`,
  takes the type of the last part.
- A part of the query that does not read the expression, such as a filtered or
  grouped table, runs once, and its rows stay in memory until the end. The rows
  of a round are still joined to all of them, and a Parquet file without a filter
  is read again, so each round costs at least one pass over the tables it reads.
- `UNION` keeps every distinct row in memory. This does not spill to disk.
- A round takes 10 to 25 microseconds, even for one row. On many cores it can be up to
  a millisecond if the query computes a text from each row. Use `range()` for a series
  of numbers, and not a recursion that counts one by one.
- Anywhere but after the last `UNION`, the name means a table or an expression
  defined before, as in DuckDB.

Not supported yet: `ORDER BY` for all rows of the expression itself, `UNION` with a
list, struct or map column, `USING KEY`, two expressions that read each other, and a
recursive query that reads the query around it.

## Query optimizer

The SQL frontend rewrites a query before it runs. These are its main optimizations. The
order of the list says nothing about the order in which they happen:

- **Cost-based join ordering and build-side selection.** Estimates input sizes
  from Parquet row-group metadata, and from a few rows of large tables in memory
  and of files with at least ten million rows. If the keys of a join have large gaps
  between them, it also counts the different ones among some rows of smaller files.
  Then runs DPccp join enumeration to pick the join tree and hash-join build sides.
- **Whole-plan column pruning.** Drops unused columns top-down across scans,
  joins, aggregates, and subqueries. What nobody reads is not computed, so it
  cannot fail: `SELECT id FROM (SELECT id, CAST(s AS INTEGER) AS v FROM t)` works
  for a text that is no number. `DISTINCT`, and `UNION` without `ALL`, read all
  columns of their input.
- **Predicate pushdown and constant folding.** Folds constant scalar expressions
  during binding (sizing bare integer literals by their significant digits in
  decimal arithmetic) and pushes `BETWEEN` and per-leaf `OR` predicates into
  Parquet pruning and SIMD range selection. A condition on the first table of a
  `LEFT JOIN` filters that table before the join. If `WHERE` drops every row that
  found no match, a `LEFT JOIN` is planned as a `JOIN`.
- **Conditions of `ON` on one table.** In `ON a.k = b.k AND a.x > 5`, the second
  condition is tested once for each row of `a`, and not for each pair of rows with equal
  keys. If rows that fail it still come out, as in a `LEFT JOIN`, `EXPLAIN` says
  `partners only for left rows that pass a filter`. That takes some memory in each
  thread. If the memory limit is below 4 MiB for each thread and each table with such a
  condition, the pairs are tested, which can take several times as long. They are also
  tested for a condition that can stop the query with an error, such as `a.x + 1 > 5`
  if the sum is too large.
- **Correlated subquery scoping and self-group rewrites.** Scopes correlated
  aggregate subqueries to matching outer keys when the outer side is smaller,
  and answers a subquery about a row's own group from the outer rows.
- **Primary-key `GROUP BY` reduction and group-below-join.** Drops functionally
  determined `GROUP BY` keys when a table declares a primary key, and pushes
  grouping below key-lookup joins.
- **Top-K fusion.** Fuses `ORDER BY ... LIMIT` into a bounded top-K operator
  even when sort keys are not selected. A scan of Parquet files leaves out rows that
  cannot be among the first, also if the key is a conversion of a column, such as
  `epoch_ms(t * 1000)` or `date_trunc('day', t)`.
- **Limit before the select list.** Computes `SELECT f(x) FROM t LIMIT 10` for ten
  rows. A limit also reaches a sort below a select list, as in
  `SELECT f(x) FROM (SELECT * FROM t ORDER BY y) LIMIT 10`.
- **Early choice of groups.** For `GROUP BY ... LIMIT n` without `ORDER BY`,
  picks `n` groups from the first rows and skips the rows of all others.
  `SELECT DISTINCT ... LIMIT n` stops reading once it has `n` rows.

The [benchmark details](benchmarks-details.md#tpc-h-sf-100-on-a-server) compare SQL with Quixote's hand-written plans for
all 22 TPC-H queries. With Quixote 0.8.0 on 64 cores, SQL takes <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 quixote-sql-open -->9.29 s<!-- /benchmarks --> for all of them, and the plans take <!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 quixote -->8.08 s<!-- /benchmarks -->.

## Known limits

- **Rough cardinality estimates.** Cost-based join ordering uses the row-group
  metadata of Parquet files, without column histograms or distinct-value sketches.
  The size of the dictionaries there tells whether a column has few different values,
  such as a country. Of a table in memory it looks at 1,024 rows from all parts of it.
  It does so if the tables of a join have a million rows or more together, or if there
  are three or more and two of them make 10 million pairs of rows. All of this can be
  far off, and a query then joins its tables in a slower order.
- **Some plans are slower than hand-written ones.** The
  [times per query](benchmarks-details.md#tpc-h-sf-100-on-a-server) show which.
  [#119](https://github.com/kenn-io/quixote/issues/119) tracks this.
- **Large constants.** An argument of `range` or `generate_series` and a
  constant default of `lag` or `lead` are computed while SQL plans the statement. That can
  take up to 16 MiB for each of them, enough for a text of about 3 million
  characters. A text that is written out has no such limit.
- **Nesting depth.** A statement that nests too deeply raises an error. The
  limits are 1,000 levels for a chain of one operator, such as `a + b + c`, just
  under 1,000 `WHEN` branches in a `CASE`, about 125 levels for parentheses and
  function calls, and 2,000 levels for everything in a statement together.
  A subquery counts twice. `AND`, `OR` and `IN` lists may be as long as you like.
  A thread with a small stack reaches the limit sooner. With 512 KiB, which macOS
  gives to threads that a C or C++ program starts, expect about 300 additions, 30
  nested parentheses or 15 nested subqueries. Windows gives a thread 1 MiB. To
  run deeper statements there, start the thread with a larger stack. Python's own
  threads on macOS already have one.
- **Columns computed from each other.** If each of some 15 nested subqueries or
  common table expressions uses a computed column of the one before it twice, the
  query raises an error. With more uses it takes fewer levels. This holds only
  for a column that can fail on a row, such as `a % b`, decimal arithmetic with
  38 digits or a cast that can overflow, and for text and structs. `a % 10`,
  `a // 10` and `a % nullif(b, 0)` are fine. With structs, the query is slow
  already after about four levels. Store the result of an inner query in a table
  first, and go on from there.

SQL handles large multi-join workloads inside tight memory budgets. Drop down
to the [Python](python.md) or [C++](cpp.md) plan API when you want manual
control over join order or operator layout.

## C++

Include `<quixote/sql.h>` and call `session.Sql(statement)` or
`session.Execute(script)`. Use `RegisterTable` and `RegisterQuery` to add
names, and `DeclarePrimaryKey` to
[declare a table's key](#declare-a-primary-key). With `Quixote::parquet`, call `EnableParquetSql(session)` to allow
`read_parquet(...)` and `COPY`, and `RegisterParquet(session, name, path)`
to register files.
