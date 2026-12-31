---
type: Guide
title: "Sancho"
description: "A query language for agents and people, for relational queries and time series, with check-time guarantees before reading a row."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-29T08:00:00Z" }
---

# Sancho

**Experimental.** The language and its calls can still change in every release. If you are reading this file in the repository on GitHub, `--8<--` lines stand in place of included examples; for the complete pages with every example and result expanded, read [quixote.sh/sancho/](https://quixote.sh/sancho/) or the Markdown copies listed in [quixote.sh/llms.txt](https://quixote.sh/llms.txt).

Sancho is a query language for agents and people, built for relational queries
and time series on the same tables and engine as [SQL](../sql.md). A program is
a list of tables: each table states what one row is and defines its columns
from top to bottom. Before reading a row, Quixote checks column names, types,
missing values, and time rules, and says where a mistake is and how to repair it.

- **Coming from SQL?** Read [Coming from SQL](from-sql.md) for side-by-side queries.
- **Time series and rolling windows?** Read [Time series and windows](time.md).
- **Looking up a function?** Read [Built-in functions](functions.md).
- **Sharing formulas or tables?** Read [User-defined functions, measures, and templates](reuse.md).
- **Full grammar or fixing an error?** Read [Sancho reference](reference.md) and [Errors and diagnostics](errors.md).

## Start with orders and customers

The examples below read two small tables:

<div class="qx-sample-tables" markdown>

<div markdown>

**`customers`**

| id | name | country |
| ---: | --- | --- |
| 1 | Ann | DE |
| 2 | Bo | US |
| 3 | Cy | US |
| 4 | Di | NULL |

</div>

<div markdown>

**`orders`**

| id | customer | day | amount | status |
| ---: | ---: | --- | ---: | --- |
| 10 | 1 | 2026-01-05 | 50.0 | paid |
| 11 | 1 | 2026-01-20 | 70.0 | open |
| 12 | 2 | 2026-02-03 | 20.0 | paid |
| 13 | 3 | 2026-02-10 | 90.0 | paid |
| 14 | 9 | 2026-02-11 | 5.0 | paid |

</div>

</div>

### Filter and compute a column

```sancho
--8<-- "examples/sancho/from_sql/01_filter.sancho"
```

```text
--8<-- "examples/sancho/from_sql/01_filter.txt"
```

Read the program from top to bottom:

- **`input orders`** declares the columns the program reads and their types.
  `key id` says `id` identifies each row, so it stays in the result
  automatically.
- **`table result: each row of orders`** creates one row per surviving order.
- **`where`** keeps rows matching the condition (`from 10 through 60` is
  inclusive).
- **`keep day`** carries `day` into the output; **`gross = ...`** computes a
  new column.

The second line of the output shows the type of each column, inferred before
reading any data. A `?` (such as `text?`) marks a column that can hold
`missing`.

### Group rows

```sancho
--8<-- "examples/sancho/from_sql/03_group_by.sancho"
```

```text
--8<-- "examples/sancho/from_sql/03_group_by.txt"
```

`each group of orders by customer` produces one row per customer. `having`,
`sort by`, and `first 2 rows` run after the columns, in that order.

### Look up another table

```sancho
--8<-- "examples/sancho/from_sql/04_left_join.sancho"
```

```text
--8<-- "examples/sancho/from_sql/04_left_join.txt"
```

`customers[customer].name` looks up the customer by its `key`. Order `14` has
no matching customer, so `name` is `missing` and its column type is `text?`.
Add `let c = customers[customer]` and `where c is present` for an inner join;
below that line, `c.name` is `text` with no `?`.

### Build a table on a table

A table can read any table above it, and the last table is the result:

```sancho
--8<-- "examples/sancho/from_sql/06_cte_join_group.sancho"
```

```text
--8<-- "examples/sancho/from_sql/06_cte_join_group.txt"
```

## Why not just SQL

Sancho refuses some mistakes that SQL runs without a word:

- **Missing values in conditions.** Customer `4` (`Di`) has a missing
  `country`, so `country` is declared `text?`. In SQL,
  `CASE WHEN country = 'US' THEN 'US' ELSE 'other' END` silently labels this
  customer `'other'`. Sancho refuses the program and tells you how to fix it:

```sancho
--8<-- "examples/sancho/from_sql/mistake_missing_if.sancho"
```

<div class="qx-diagnostic" markdown>

```text
--8<-- "examples/sancho/from_sql/mistake_missing_if.txt"
```

</div>

- **No silent row multiplication.** A lookup (`customers[customer]`) finds at
  most one row. If the data have two rows for the key that it looks for, the
  program ends with an error when it runs. It can never double an order's amount
  by joining it to a table with several items per order.
- **Nothing from the future.** In a table with a `time`, a row cannot use what was
  not known yet. [More below](#time-series-and-look-ahead).

SQL refuses misspelled names and types that do not go together as well. Sancho
also gives such a mistake [as data](#find-mistakes-before-there-are-data), with its
place and the repair, so an agent does not have to read it out of a message.

## Time series and look-ahead

When an input declares a `time`, and a `series` such as the symbol of a trade,
Sancho adds point-in-time lookups (`last(quotes of sym through ts)`), time bars (`floor(ts, 5 min)`), rolling
windows (`prior`, `last 20 rows of`, `last 5 min of`), and calendar days across
time zones. It also tracks when each derived row becomes known and refuses any
query that reads future data unless you mark the column `hindsight`.

See [Time series and windows](time.md) for trades, quotes, bars, moving averages, late data, and
time zones.

## Run a program

`session.sancho(program)` returns the same lazy `Query` as `session.sql`.
Register tables under the names behind `input`, or pass them for one call with
`tables={"orders": orders}`. In C++, call `session.Sancho(program)`. In ADBC,
set the statement option `quixote.statement.language` to `sancho`. A program
only reads: it never modifies a table or opens a file.

```python
--8<-- "examples/sancho/connect.py"
```

### Find mistakes before there are data

`session.check_sancho(program)` returns a mistake as data, with its line, columns,
message, and repair hint, or an empty list (all fields and error repairs are in
[Errors and diagnostics](errors.md#check-a-program-as-data)). It gives only the first mistake.
Empty tables are enough, so an editor or an agent can check a query before touching data:

```python
--8<-- "examples/sancho/check.py"
```

```text
--8<-- "examples/sancho/check.txt"
```

## What is missing

Sancho does not replace SQL. Today it has no unions, no joins that return several
matches for one row, and no sessions (full list in
[Not supported yet](reference.md#not-supported-yet)). Both languages read the same tables in the same
session, so you can use SQL wherever you need those.

Next: [Coming from SQL](from-sql.md), [Time series and windows](time.md),
[Built-in functions](functions.md), [User-defined functions, measures, and templates](reuse.md),
[Sancho reference](reference.md), and [Errors and diagnostics](errors.md).
