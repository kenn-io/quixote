---
type: Guide
title: "Sancho"
description: "A query language for agents and people, for relational queries and time series, with check-time guarantees before reading a row."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-29T08:00:00Z" }
---

# Sancho

**Experimental.** The language and its calls can still change in every release.

Sancho is a query language for agents and people, built for relational queries
and time series on the same tables and engine as [SQL](../sql.md). A program is
a list of tables: each table states what one row is and defines its columns
from top to bottom. Before reading a row, Quixote checks column names, types,
missing values, and time rules, and returns mistakes with their location and
repair. If you already know SQL, start with
[Sancho for SQL users](from-sql.md).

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

Quixote checks a Sancho program before it reads a single row and rejects
mistakes that SQL either runs silently or catches late:

- **Missing values in conditions.** Customer `4` (`Di`) has a missing
  `country`, so `country` is declared `text?`. In SQL,
  `CASE WHEN country = 'US' THEN 'US' ELSE 'other' END` silently labels her
  `'other'`. Sancho refuses the program and tells you how to fix it:

```sancho
--8<-- "examples/sancho/from_sql/mistake_missing_if.sancho"
```

<div class="qx-diagnostic" markdown>

```text
--8<-- "examples/sancho/from_sql/mistake_missing_if.txt"
```

</div>

- **Misspelled names and wrong types.** Writing `amont` instead of `amount`
  fails at check time and lists the available columns (`orders has id, amount`).
- **No silent row multiplication.** A lookup (`customers[customer]`) finds at
  most one row and fails if a key appears twice. It can never double an order's
  amount by joining it to a table with multiple line items per order.

## Time series and look-ahead

When an input declares `series` and `time`, Sancho adds point-in-time lookups
(`last(quotes of sym through ts)`), time bars (`floor(ts, 5 min)`), rolling
windows (`prior`, `last 20 rows of`, `last 5 min of`), and calendar days across
time zones. It also tracks when each derived row becomes known and refuses any
query that reads future data unless you mark the column `hindsight`.

See [Time and look-ahead](time.md) for trades, quotes, bars, late data, and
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

`session.check_sancho(program)` returns mistakes as structured data with their
line, columns, message, and repair hint, or an empty list. Empty table schemas
are enough, so an editor or an agent can check a query before touching data:

```python
--8<-- "examples/sancho/check.py"
```

```text
--8<-- "examples/sancho/check.txt"
```

## What is missing

Sancho does not replace SQL. Today it does not support unions, joins that
return several matches for one row, `median`, quantiles, `rank`, sessions, or
user-defined functions. Both languages read the same tables in the same
session, so you can use SQL wherever you need those.

Next: [Sancho for SQL users](from-sql.md), [Time and look-ahead](time.md),
[Reference](reference.md), and [Functions](functions.md).
