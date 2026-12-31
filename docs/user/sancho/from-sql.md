---
type: Guide
title: "Sancho for SQL users"
description: "Write relational and time-series queries in Sancho, side by side with the SQL that returns the same rows."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-29T18:10:00Z" }
---

# Sancho for SQL users

**Experimental.** The language and its calls can still change in every release.

If you already know SQL, this page maps common SQL patterns to Sancho. SQL is
on the left and Sancho is on the right. Every pair below runs in the test suite
against the same three tables and returns the exact same rows.

## Sample tables

Every example on this page reads these three tables:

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

<div markdown>

**`items`**

| order_id | product | qty |
| ---: | --- | ---: |
| 10 | pen | 2 |
| 10 | ink | 1 |
| 12 | pen | 5 |
| 13 | cup | 1 |

</div>

</div>

Notice three details in the data: customer `4` (`Di`) has a missing `country`
and no orders, order `14` points to customer `9` who is not in `customers`, and
order `10` has two rows in `items`.

## Choose columns and rows

Declare the columns you read under `input`. In `each row of`, the table's `key`,
`series`, and `time` stay automatically; list other source columns with `keep`, filter with
`where`, and compute new columns with `=`. Use `from ... through ...` for an
inclusive `BETWEEN` (and `after` or `before` to exclude an endpoint).

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/01_filter.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/01_filter.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/01_filter.txt"
```

## CASE, COALESCE, IN, and LIKE

`a if condition else b` replaces `CASE`, `otherwise` replaces `COALESCE`, and
`in (...)` and `like` work like SQL. Compare with `==`, and quote strings with
double quotes.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/02_expressions.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/02_expressions.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/02_expressions.txt"
```

## GROUP BY, HAVING, ORDER BY, LIMIT

`each group of orders by customer` creates one row per group. `having`, `sort
by`, and `first n rows` come after the columns, in that order. `having` can use
column names defined above it, such as `total`.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/03_group_by.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/03_group_by.sancho"
```

</div>

</div>

## LEFT JOIN

Looking up a row by its `key` (`customers[customer]`) is a left join. Every
order stays once. Order `14` has no matching customer, so `name` has type
`text?` and holds `missing`.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/04_left_join.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/04_left_join.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/04_left_join.txt"
```

## INNER JOIN

Bind the lookup with `let` and keep matching rows with `where c is present`.
Order `14` is dropped, and below that line Sancho knows `c.name` cannot be
missing, so its output type is `text` instead of `text?`.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/05_inner_join.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/05_inner_join.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/05_inner_join.txt"
```

## Join, then group (CTEs)

Every CTE in SQL is a `table` above in Sancho. The last table is the result.
You can also skip the intermediate table and group directly by a lookup:
`each group of orders by country = customers[customer].country`.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/06_cte_join_group.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/06_cte_join_group.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/06_cte_join_group.txt"
```

## EXISTS and NOT EXISTS

`orders as o where o.customer == id` names the matching rows of `orders` for
each customer. Use `exists(...)` for a semi join and `not exists(...)` for an
anti join.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/07_exists.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/07_exists.sancho"
```

</div>

</div>

## Correlated subqueries

Bind the matching rows of the other table once with `let`, then aggregate over
them. In SQL, `sum` over zero rows is `NULL`, so customer `4` (`Di`) needs
`coalesce(..., 0)`. In Sancho, `sum` and `count` over zero rows are `0`, while
`max` is `missing`.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/08_correlated.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/08_correlated.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/08_correlated.txt"
```

## Subqueries in WHERE

There are no subqueries inside of an expression. A single value such as an average
comes from a `one group of` table above, and `paid.average` reads its only row. For
values that depend on the row, see [Correlated subqueries](#correlated-subqueries).

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/19_scalar_subquery.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/19_scalar_subquery.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/19_scalar_subquery.txt"
```

## DISTINCT and COUNT(DISTINCT)

`SELECT DISTINCT` is a group table with no extra lines, because the group keys
are kept automatically:

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/09_distinct.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/09_distinct.sancho"
```

</div>

</div>

`COUNT(DISTINCT customer)` takes two tables in Sancho: deduplicate the pairs
first, then count per group. `count(customer)` leaves out a missing customer, as
SQL does; `count()` would count it.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/10_count_distinct.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/10_count_distinct.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/10_count_distinct.txt"
```

## FILTER

`where` inside an aggregate function chooses which rows enter that aggregate (see [Where in four places](reference.md#where-in-four-places) for how this differs from table and lookup `where`).
`one group of orders` makes a single-row summary of the whole table. If no row
is left, `sum` is `0` in Sancho and `NULL` in SQL.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/11_filter_agg.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/11_filter_agg.sancho"
```

</div>

</div>

## Share of a total and within a group

`within all` aggregates over the whole table without a `GROUP BY`. You can also
put the total in a `one group of orders` table above and divide by
`whole.total`. If the table has a `time`, a total over all rows uses later data,
and the column needs the mark [`hindsight`](time.md#look-at-what-came-later).

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/12_share_total.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/12_share_total.sancho"
```

</div>

</div>

Replace `all` with a column name to partition the sum like `OVER (PARTITION BY
status)`:

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/13_share_group.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/13_share_group.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/13_share_group.txt"
```

To compute each group's share of the total across all groups, aggregate the groups in one table and divide by `sum(total within all)` in a second table:

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/20_share_of_groups.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/20_share_of_groups.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/20_share_of_groups.txt"
```

## Top n for each group

`sort by ...` followed by `first n rows for each ...` replaces `QUALIFY
row_number() OVER (PARTITION BY ... ORDER BY ...) <= n`. In a table with a `time`, `first n rows` needs `hindsight table` (unless `for each` includes the `time` column).

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/14_top_per_group.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/14_top_per_group.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/14_top_per_group.txt"
```

## By month

`floor(day, 1 month)` returns the first day of the month, just like
`date_trunc('month', day)::DATE`. `1 week` (Monday), `1 quarter`, and `1 year`
work the same way.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/15_by_month.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/15_by_month.sancho"
```

</div>

</div>

## Window functions along a time

Ordered windows in Sancho (`history of`, `prior`, `last n rows of`, `last 5 min
of`) follow the table's `time` column. A date used as `time` needs a time zone
(such as `date in "UTC"`), because Sancho tracks when each day ends.

`history of` goes row by row, like `ROWS UNBOUNDED PRECEDING`. SQL's default frame
is another one: `sum(x) OVER (ORDER BY day)` gives all rows of one day the same
sum, with the later rows of that day in it.

Write `last up to 2 rows of amount` to match SQL's partial window on the first
row. Plain `last 20 rows of amount` returns `missing` until 20 rows exist, so a
short window never looks like a full one. See [Time and look-ahead](time.md)
for time series with multiple series, bars, and look-ahead checks.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/16_time_windows.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/16_time_windows.sancho"
```

</div>

</div>

```text
--8<-- "examples/sancho/from_sql/16_time_windows.txt"
```

## Parameters

SQL parameters are positional (`?` or `$1`, passed as `params=("paid", 50.0)`).
Sancho parameters are named, typed, and can carry defaults; pass overrides as
`session.sancho(program, params={"wanted": "paid", "least": 50.0})`.

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/17_parameters.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/17_parameters.sancho"
```

</div>

</div>

## What works differently, and why

- **No NULL logic by accident.** Every type says whether values can be missing
  (`text?` vs `text`). An `if` refuses a condition that can be missing, because
  falling into `else` for an unknown value hides mistakes. Ask `x is present`
  or `x is missing`, or fill the value with `x otherwise "unknown"`.
- **A lookup never multiplies rows.** `customers[customer]` expects one row per
  key. If the key that it looks for has two rows, the program ends with an error
  when it runs. The check before cannot see that, because it reads no data. So a
  lookup cannot silently duplicate orders or inflate a `sum`, as a SQL join can.
- **Each table states what one row is.** `each row of`, `each group of ... by`,
  or `one group of` fixes the grain in the first line of the table.
- **The last table is the result.** Programs read top to bottom instead of
  wrapping `WITH` clauses around a final `SELECT`.
- **Names from above can be used below.** A column defined on line 3 can be
  used on line 4 and in `having`, without repeating the expression.
- **`/` divides to a float, and `/ 0` is `missing`.** `7 / 2` is `3.5`.
  Dividing by zero gives `missing`, where SQL here gives infinity. So the type of
  the result has a `?`, unless the divisor is a number in the program.
- **The sum of nothing is `0`.** In SQL it is `NULL`. `mean`, `min`, and `max` of
  nothing are `missing`, as in SQL.
- **Missing equals missing in a key.** Just as `GROUP BY` puts missing values
  in one group, a lookup by key or series matches `missing` to `missing`, so
  you can look up that group again.

## What has no counterpart yet

Use SQL for these today. Both languages read the same tables in the same
session, and you can register a SQL view for Sancho or register a Sancho result
for SQL.

### Joins that give several rows for one

A lookup by key finds at most one row, so you cannot join `orders` to `items`
starting from `orders` when one order has several items. Instead, **start from
the table with the many rows** (`each row of items`) and look the order up. Orders
without items then do not appear:

<div class="qx-grid qx-rosetta" markdown>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**SQL**

</div>

```sql
--8<-- "examples/sancho/from_sql/18_many_to_one.sql"
```

</div>

<div class="qx-pane" markdown>

<div class="qx-pane-head" markdown>

**Sancho**

</div>

```sancho
--8<-- "examples/sancho/from_sql/18_many_to_one.sancho"
```

</div>

</div>

If you only need a summary of the many rows per order (such as total quantity),
aggregate them with `let own = items as i where i.order_id == id` as in
[Correlated subqueries](#correlated-subqueries). For a true many-to-many join,
keep SQL:

```sql
SELECT a.id, b.id FROM a JOIN b ON a.tag = b.tag;
```

### UNION and UNION ALL

Sancho cannot combine rows from two tables yet. Keep SQL, or expose the union
as a SQL view and read it from Sancho:

```sql
SELECT id, amount FROM orders_2025
UNION ALL
SELECT id, amount FROM orders_2026;
```

### Ranking (`rank`, `dense_rank`, `row_number`)

For top-n filtering, use `first n rows for each ...` as shown above. Along a
`time` column, `count(history of this)` numbers rows from 1. For a small table,
`place = 1 + count(orders as o where o.amount > amount)` gives the rank by amount.
It compares every row with every other, so keep SQL for a large one:

```sql
SELECT id, rank() OVER (ORDER BY amount DESC) AS place
FROM orders;
```

### Running total in an order that is not a time

Window frames (`history of`, `prior`, `last n rows of`) require a `time`
column. For a small table, `so_far = sum((orders as o where o.id <= id).amount)`
gives the sum up to this `id`, again by comparing every row with every other. For a
large one, keep SQL:

```sql
SELECT id, sum(amount) OVER (ORDER BY id) AS so_far
FROM orders;
```

## SQL to Sancho quick reference

| SQL | Sancho |
| --- | --- |
| `SELECT a, b FROM t` | `table r: each row of t` with `keep a, b` |
| `WHERE cond` | `where cond` |
| `a BETWEEN x AND y` | `a from x through y` |
| `a IN (1, 2)` | `a in (1, 2)` |
| `a LIKE '%x%'` | `a like "%x%"` |
| `CASE WHEN c THEN a ELSE b END` | `a if c else b` |
| `COALESCE(a, b)` | `a otherwise b` |
| `a IS NULL` / `a IS NOT NULL` | `a is missing` / `a is present` |
| `GROUP BY k` | `table r: each group of t by k` |
| `HAVING cond` | `having cond` |
| `ORDER BY a DESC, b` | `sort by a down, b` |
| `LIMIT 10` | `first 10 rows` |
| `SELECT DISTINCT k FROM t` | `table r: each group of t by k` |
| `COUNT(DISTINCT x)` | group by `k, x` in one table, then `count(x)` in the next |
| `median(x)`, `quantile_cont(x, 0.9)` | `median(x)`, `quantile(x, 0.9)` |
| `stddev(x)`, `corr(x, y)` | `std(x)`, `corr(x, y)`, which is missing and not `NaN` where a value never changes |
| `sum(x) FILTER (WHERE c)` | `sum(x where c)`, which is `0` for no rows |
| `LEFT JOIN u ON u.id = t.u_id` | `u[u_id].col`, with `key id` in `u` |
| `INNER JOIN u ON u.id = t.u_id` | `let r = u[u_id]` then `where r is present` |
| `WITH cte AS (...)` | `table cte: ...` above |
| `EXISTS (SELECT 1 FROM u WHERE ...)` | `exists(u as x where ...)` |
| `x > (SELECT avg(x) FROM t)` | `table all_rows: one group of t` with `average = mean(x)`, then `x > all_rows.average` |
| `sum(x) OVER ()` | `sum(x within all)` or `one group of` table |
| `sum(x) OVER (PARTITION BY k)` | `sum(x within k)` |
| `QUALIFY row_number() OVER (PARTITION BY k ORDER BY x DESC) <= n` | `sort by x down` then `first n rows for each k` |
| `date_trunc('month', day)::DATE` | `floor(day, 1 month)` |
| `sum(x) OVER (ORDER BY t ROWS UNBOUNDED PRECEDING)` | `sum(history of x)` (with `time t`) |
| `lag(x) OVER (ORDER BY t)` | `prior(x)` (with `time t`) |
| `avg(x) OVER (ORDER BY t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)` | `mean(last up to 2 rows of x)` (with `time t`) |
| `?` / `$1` parameters | `parameter name : type = default` |
