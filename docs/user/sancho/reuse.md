---
type: Guide
title: "User-defined functions, measures, and templates"
description: "Reuse values, calculations, measures, and table patterns in a Sancho program with let, parameter, function, define, measure, and parameterized tables."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-31T08:45:00Z" }
---

# User-defined functions, measures, and templates

**Experimental.** When a program repeats a threshold, a formula, or a table shape, give it a name once and reuse it below.

- Use **`let`** and **`parameter`** for values shared across the whole program.
- Use **`function`** to define a function that works on any table's columns.
- Use **`define`** and **`measure`** for row values and aggregates that belong to one specific table.
- Use a **table with parameters** when several tables share the same rows and lines.

## Program values and parameters

`let name = value` in the first column names a value for all tables below it. `parameter name : type = value` is one that the caller can replace. Both can use only values above them, and no columns.

```sancho
--8<-- "examples/sancho/conditions.sancho"
```

```text
--8<-- "examples/sancho/conditions.txt"
```

Pass values by name from Python: `session.sancho(program, params={"least": 200})`. A parameter without a default in the program must be supplied. A value fits by the same rule as column types: `3` fits `float`, and `0.1` does not fit `int`. In Python, an `instant` is a `datetime` with a time zone, and `date` and `time_of_day` are those of `datetime`. A parameter value is never parsed as program text, so it cannot inject code.

- **For a length of time,** `parameter back : duration` takes a `timedelta`. A number works as well, as in `parameter minutes : int` ([example](time.md#let-the-caller-set-how-far-to-look-back)).
- **The program is checked with the given values.** A cut such as `through ts + minutes * 1 min` is accepted for `-5` and refused for `5`.
- ADBC cannot pass parameter values yet.

## User-defined functions

To define a function, write `function name(a, b) = value` in the first column. A call expands to the body with each argument substituted for its parameter, as if in parentheses:

```sancho
--8<-- "examples/sancho/own_functions.sancho"
```

```text
--8<-- "examples/sancho/own_functions.txt"
```

- **It works wherever its body would.** `vwap` above runs over rows of another table in `fills`, and over the rows of a group in `result`.
- **A function takes at least one parameter.** For a value with no parameters, use `let`.
- **The body names only its parameters,** whole-program values above it, and functions above it. A column must be passed in from the call site, and rows of a table under a name from `let`, so `price` inside a body never picks up a table column by accident.
- **An argument is a value, or named rows.** With `function vwap(r) = sum(r.price * r.size) / sum(r.size)` and `let near = quotes of sym through ts`, write `vwap(near)`. Put a window in the body or around one argument: `vwap(last 20 rows of price, size)` is refused.
- **A parameter can be a window size,** as in `function smooth(x, n) = mean(last n rows of x)`. Its argument must be the same for all rows.
- **Types and look-ahead are checked at each call.** `function change(x) = x - prior(x)` works for both prices and times. A function that looks ahead needs `hindsight` in each table that calls it.
- A function cannot call itself.

When a mistake happens inside a body, the diagnostic names both places: first the body, then the call.

```sancho
--8<-- "examples/sancho/two_places.sancho"
```

```text
--8<-- "examples/sancho/two_places.txt"
```

## Definitions and measures

A calculation can also belong to one table. `define` names a value of each row, and `measure` names a value over many rows. Both stand at the end of an `input` or a `table`, and every table below can use them:

```sancho
--8<-- "examples/sancho/definitions.sancho"
```

```text
--8<-- "examples/sancho/definitions.txt"
```

| Where | A definition | A measure |
| --- | --- | --- |
| in `each row of trades` | `paid`, like a column | |
| in a table of groups of `trades` | `max(paid)`, or a definition behind `by` | `vwap` |
| for many rows of `trades`, `let near = trades of …` | `max(near.paid)` | `near.vwap` |
| for one row of `trades`, `let t = last(trades of …)` | `t.paid`, missing if there is no such row | |

- **They are not columns.** Nothing is calculated for one that nobody uses. `keep over` turns a definition into a column, and `keep vwap` turns a measure into a column in a group table.
- **A definition can be a row,** as `quote` above. Then `quote.bid` is a value.
- **The body names only columns of its own table,** definitions above it there, and values, functions, and tables above. A name keeps the same meaning at every use, whatever has that name there.
- **It must be valid for every row of its table.** It is checked where it stands, so a `where fee is present` in a later table does not narrow it. Write `fee otherwise 0` in the body.
- **A measure stays right for every group,** because it aggregates the rows of that group directly. Do not take the mean of a `vwap` column: that gives a small group the same weight as a large one.
- **Filter a measure with `where`:** write `vwap(where size >= 200)` or `near.vwap(where near.size >= 200)`. The condition applies to every aggregate inside the measure.
- **`keep all` passes them on** to the new table whenever every column they need is still there with the same meaning. `keep only` drops those that lose a column. Other tables have only their own.
- **A definition that looks ahead** needs `hindsight` in each table that uses it.
- A definition cannot look along rows: `prior(price)` or `mean(last 20 rows of price)` belongs in a table column.
- `max(near.over)` is not supported yet when `over` looks into a third table for each row. Keep it as a column first.

**Which one to pick:** use a definition or measure when the meaning belongs to one table, such as `vwap` of `trades`. Use a [user-defined function](#user-defined-functions) when other tables with other column names need the same calculation. A measure can call a function.

## Tables with parameters

`table bars(T, width, value = price): …` defines a reusable table template. `table hours = bars(trades, 1 h)` instantiates one:

```sancho
--8<-- "examples/sancho/tables_with_parameters.sancho"
```

```text
--8<-- "examples/sancho/tables_with_parameters.txt"
```

- **A parameter stands for a table or a value.** Its use in the body decides which: `T` above is a table and `value` is a value. A row count works too, as in `mean(last n rows of price)`. To read a column of `T`, write its name or `T.price`.
- **A value argument is evaluated on the given table,** here `ask` and `bid` of `quotes`. A line inside `bars` with the same name does not shadow it. It can look along rows, as in `price - prior(price)`, or be an aggregate in a group table.
- **Pass arguments by position or by name:** `bars(quotes, 1 h, value: ask - bid)`. Parameters with defaults come last and may be omitted. A default can name a column of the given table.
- **The template sees only what stands above it.** If a name in the template is both a whole-program value or table above and a column of the given table, the program is refused, because a reader cannot tell which one is meant. Write `T.limit` for the column.
- **Each instantiated table is checked on its own.** If `price` is used in the template, the given table must have a `price` column. Diagnostics name both the template line and the instantiation line. An unused template checks only its grammar and parameters.
- **An `otherwise` or `hindsight` may be needed by only one instantiation.** It is refused only if no instantiation needs it.
- **Every instantiated table needs a name of its own.** `each row of bars(trades, 1 h)` is not supported yet. To add columns, write `table more: each row of hours` with `keep all`.
- Any [definitions and measures](#definitions-and-measures) at the end belong to each instantiated table. They cannot use a parameter that was given columns.

**Which one to pick:** use a function for a single value, and a table with parameters when several tables share the same grain and columns.
