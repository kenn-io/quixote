# SQL

`session.sql(statement)` turns one SQL query into the same lazy `Query` the
Python API builds. Nothing is read until you call `collect()` or `stream()`.

## Register tables and run a query

Run `examples/sql.py` to register an Arrow table, create a view and group it.

```python
--8<-- "examples/sql.py"
```

`session.register(name, source)` accepts a `Query`, a `Result`, a `Batch`, an
Arrow table or stream (anything with `__arrow_c_stream__` or `__arrow_c_array__`),
or a Parquet file, directory, glob pattern or list of them. Arrow streams are read once when
you register them, so the name can be queried many times. Registering a name
again replaces it. `session.unregister(name)` removes it and `session.tables()`
lists the names. Pass `primary_key=[...]` to
[declare the table's key](#declare-a-primary-key).

To use a source for one statement only, pass `tables={"name": source}` to
`sql()` or `execute()`.

Names match without regard to ASCII case and keep the spelling you gave them.

## Query Parquet files

You can query Parquet files directly in `FROM` without registering them first.
Run `examples/sql_parquet.py` to query two files with a glob pattern:

```python
--8<-- "examples/sql_parquet.py"
```

Both `FROM 'path'` and `read_parquet(...)` accept:

- a single file: `FROM 'sales.parquet'`
- a directory of `.parquet` files: `FROM 'sales/'`
- a glob pattern with `*`, `?`, `[...]` or recursive `**`: `FROM 'sales/**/*.parquet'`
- a list of files, directories or globs: `FROM read_parquet(['a.parquet', 'more/*.parquet'])`
- bound string parameters in ADBC prepared statements: `FROM read_parquet(?)`

`DESCRIBE 'sales/*.parquet'` inspects the schema of a Parquet file, directory or
glob. Glob matches are read in sorted path order, and all matched files must
have the same schema.

## Scripts, views and tables

`session.execute(script)` runs one or more statements separated by semicolons
and returns the last statement's `Result`, or `None` when it returns no rows.
The whole script is parsed first, so a syntax error runs none of it. After that,
each statement takes effect when it finishes; a later failure does not undo it.
`execute()` responds to Ctrl+C only after the running statement finishes; use
`sql(...).collect()` for long queries you may need to interrupt.

- `CREATE [OR REPLACE] [TEMP] VIEW name AS query` and `DROP VIEW [IF EXISTS] name`
- `CREATE [OR REPLACE] [TEMP] TABLE name AS query` and `DROP TABLE [IF EXISTS] name`
- `CREATE [TEMP] TABLE name (column type [NOT NULL], ...)` and
  `INSERT INTO name [(columns)] VALUES (...), ... | query`
- `UPDATE name SET column = value, ... [WHERE condition]` and
  `DELETE FROM name [WHERE condition]`
- `COPY (query) TO 'file.parquet' (FORMAT PARQUET)`
- `ALTER TABLE name ADD PRIMARY KEY (column, ...) NOT ENFORCED`
  (see [Declare a primary key](#declare-a-primary-key))
- `SHOW TABLES`, `DESCRIBE name`, `EXPLAIN query` and `EXPLAIN ANALYZE query`

`INSERT` and `UPDATE` convert each value to its column's type as `CAST` would,
and `INSERT` fills unlisted columns with NULL. As in PostgreSQL, the arms of a
`UNION`, `INTERSECT` or `EXCEPT` combine before that conversion. Each statement
reports how many rows it added, changed or removed.

`UPDATE` expressions cannot use aggregate or window functions directly; use a
scalar subquery instead. `UPDATE` and `DELETE` rewrite the table and fail if
another statement modified it meanwhile.

`TIMESTAMP(p)` and `TIME(p)` store seconds, milliseconds, microseconds or
nanoseconds for precision 0, 1 to 3, 4 to 6 or 7 to 9. They keep that unit's
full precision, so `TIMESTAMP(1)` stores milliseconds rather than rounding to
one digit. `TIMESTAMP WITHOUT TIME ZONE '...'` ignores a written UTC offset,
while an unqualified `TIMESTAMP '...+01:00'` converts to UTC. `X'00ff'` writes
a byte string, and `from_hex(...)` takes a constant string such as a literal or
bound parameter.

A view stores its SQL and reads the current tables each time you query it.
A view that uses a `Query` registered from Python must be a `TEMP` view.
`sql()` accepts only read-only statements; use `execute()` for the others.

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
them fails, for example with a modulo by zero, a failed cast or a decimal
overflow, the query reports that error. A `WHERE` clause on one table of a
join has always behaved this way.

A subquery that compares a row with the other rows of its group uses the key
as well. Take orders joined to a few customers, kept where `amount > (SELECT
avg(o2.amount) FROM orders o2 WHERE o2.cust = customer.id)`. The outer query
already has every order of each customer it keeps, so Quixote averages those
rows and does not read `orders` a second time. The subquery must read the
same table as the outer query, matched on the join's columns alone with no
filter of its own, and the outer query must not filter that table either.

Any `INSERT`, `UPDATE` or `DELETE` on the table removes the key, and so does
registering the name again, because the new rows were not checked either.
Declare it again after you load data. `DESCRIBE name` marks the key's columns
with `PRI` in its `key` column. A view cannot have a key.

## Dialect

Quixote follows PostgreSQL syntax with DuckDB's analytical conventions. It runs
DuckDB's TPC-H queries Q01 through Q22 unchanged. Where the two differ, Quixote
uses:

- `ORDER BY` puts nulls last for both `ASC` and `DESC` unless you write
  `NULLS FIRST`.
- `/` returns a floating-point result.
- `SUM` of signed integers returns `int64`, not a decimal.
- `concat(...)` skips nulls; `a || b` returns null when either side is null.

These forms are not supported yet: `WITH RECURSIVE`, `NATURAL JOIN`, outer joins
without an equality condition, custom window frames, window functions over
aggregates such as `rank() OVER (ORDER BY sum(x))`, `first()` (use `any_value()`),
non-literal `LIKE` patterns, subqueries inside `OR`, `NOT` or `CASE`, a
correlated `IN` over an aggregate that uses `HAVING` or a non-equality
correlation, and an aggregate in a correlated subquery that reads a column of
the outer query, such as `sum(o2.amount * customer.rate)`.
They raise `NotImplementedError` or `ValueError`.

## Current planner limits

The SQL frontend focuses on correctness first, and its optimizer is under
active development. It passes DuckDB's unmodified TPC-H Q01 through Q22 for
correctness, folds constant scalar expressions during binding (with bare
integer literals sized by their significant digits in decimal arithmetic),
prunes unused columns top-down across joins and stages, pushes `BETWEEN` and
per-leaf `OR` predicates into Parquet pruning and SIMD range selection, runs
metadata-only cardinality estimation with DPccp cost-based join ordering and
build-side flipping, scopes correlated aggregate subqueries to outer keys when
the outer side is smaller, and fuses `ORDER BY ... LIMIT` into top-K even when
sort keys are not selected. Remaining limits include:

- **Early cardinality estimates and optimizer coverage.** Cost-based join
  ordering currently relies on Parquet row-group metadata without column
  histograms or distinct-value sketches, and complex multi-subquery plans can
  still lag hand-written physical plans.
- **Large-scale SQL performance and memory.** In a 64-core SF 100 diagnostic
  snapshot at commit `6337f6b` (`eval.py --frontend sql`, 128 GiB budget,
  measured before [#139](https://github.com/kenn-io/quixote/pull/139),
  [#143](https://github.com/kenn-io/quixote/pull/143), and
  [#144](https://github.com/kenn-io/quixote/pull/144) landed), all 22 queries
  passed in 201.41 s total with 52.4 GiB peak working memory (Q17), compared
  with 12.52 s and 2.5 GiB peak for the 22 hand-written plans. See the
  [hand-written plans vs. SQL table](benchmarks.md#hand-written-plans-vs-sql-sf-100-64-cores);
  we will publish an updated SF 100 SQL sweep once the remaining SQL optimizer
  PRs land. Tracked in issues
  [#118](https://github.com/kenn-io/quixote/issues/118) and
  [#119](https://github.com/kenn-io/quixote/issues/119) (see
  [Contribute with your agent](contribute.md)).
- **Thread stack depth.** Deeply nested SQL queries need about 1.5 MiB of
  stack, which exceeds the default stack size of secondary threads on macOS
  (512 KiB) and default threads on Windows (1 MiB).

If you need predictable speed or tight memory bounds on large joins today,
build the plan with the [Python](python.md) or [C++](cpp.md) API directly.

## C++

Include `<quixote/sql.h>` and call `session.Sql(statement)` or
`session.Execute(script)`. Use `RegisterTable` and `RegisterQuery` to add
names, and `DeclarePrimaryKey` to
[declare a table's key](#declare-a-primary-key). With `Quixote::parquet`, call `EnableParquetSql(session)` to allow
`read_parquet(...)` and `COPY`, and `RegisterParquet(session, name, path)`
to register files.
