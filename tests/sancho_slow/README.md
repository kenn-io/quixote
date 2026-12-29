---
type: Reference
title: "The slow interpreter of Sancho"
description: "What the checker of Sancho writes out for a program, and the second implementation that computes answers from it."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-29T08:30:00Z" }
---

# The slow interpreter of Sancho

An answer of the engine is right if somebody else finds the same. Here that is an interpreter in Python, written from the
specification of the language and without a look at the planner. It computes row by row and uses no engine.

    text → checker in C++ → core ─┬→ planner → engine ─→ rows
                                  └→ this interpreter ─→ rows, which have to be the same

So it finds faults of the planner and the engine. A fault of the checker is in the core, and both sides follow it. For those there are
the files in `tests/sancho`, whose answers and messages people have read.

## Run it

```console
$ uv run --no-sync python scripts/check_sql_tests.py sancho build/dev/sqltest tests/sancho
$ uv run --no-sync python tests/sancho_slow/random_programs.py --seed 7 build/dev/sqltest build/generated-sancho
$ build/dev/sqltest --stress build/generated-sancho
```

The first one computes the answers in `tests/sancho` again. The second one writes random programs with the answers of the interpreter, and
the third one gives them to the engine. DuckDB makes the tables for both. The nightly job does that with a new seed.

**No program looks ahead.** A table with a time uses only rows up to its own time. The second command tries that, too: it changes all data
that become known after a random moment, computes the answers again, and stops with `programs look ahead` if a row that was known by then is
another one. The programs stand in the files twice, for both sets of data, so the engine has to give both answers.
In a quarter of the files, `lookups_*.test`, each program shows what it finds in other tables. The other programs do that seldom.

## What is where

`answers.py` reads the printed core and Arrow tables. `core.py` has the forms that it makes of them, and `tables.py` computes these. They are
those of the whole language, which are more than the checker prints today: a new form of the core needs a few lines in `answers.py`, and
the table below. `lines.py` finds the rows that an aggregate looks at, and `aggregates.py`, `functions.py`, `zones.py` and `values.py`
compute with single values. `later_data.py` changes the data after a moment, and compares. Numbers are exact fractions until the end, so a sum of floats is rounded once.

## The core

`sqltest --list FILE` prints each test of a file as one line of JSON. A program that the checker accepts has a field `core` with the list of its
tables. Each stands below all that it reads, and the last one is the result. Names of the program are gone, but for those of tables and
columns: everything else is a place in a list, counted from 0.

A table has

| Field | |
|---|---|
| `kind` | `input`; `rows`, with a row for each row of the source; `groups`, with a row for each group; `one`, with a single row for all rows of the source, also if there are none |
| `columns` | each with `name`, `type`, `optional` (whether a value can be missing) and, but for an input, `value` |
| `series`, `time`, `ties` | places in `columns`, which give the order of the rows: by the series, then the time, then the ties, a missing value last. Rows that are the same in all of them stand in the order of the source, which for an input is that of the data. `time` can be absent |
| `keys` | no two rows have the same values in them. In a table of groups they are what the rows are grouped by |
| `clock` | whether `time` is a moment at which the row is known, and not only an order |
| `source` | the place of a table above |
| `where` | conditions, or absent. A row of the source, or a member of a group, for which one of them is not true plays no part. They can read steps |
| `steps` | what is computed for each row or group before its columns. Each step reads only those above it |

A step is `{"value": EXPRESSION}` or `{"lookup": …}`. A lookup finds one row or none: the last one of the input `table`, in the order of that
table, whose series are the same as `keys` and whose time is before `upper`, or at most `upper` if `through` is true.

An expression has `op`, `type` and `optional`, and most have `parts`, which are expressions:

| `op` | Also | Value |
|---|---|---|
| `literal` | `text` | of a text without its quotes, of a number as the program writes it |
| `missing` | | none |
| `source` | `column` | a column of the source row; inside of an aggregate, of a member of the group |
| `step` | `step` | what this step has computed |
| `found` | `step`, `column` | a column of the row that the lookup has found, and missing without one |
| `float`, `convert` | `parts` | the number as a float, and an int or a decimal as a decimal with more digits |
| `minus`, `+`, `-`, `*`, `/`, `^` | `parts` | arithmetic on floats, or on ints and decimals. `/` is missing if the divisor is 0 |
| `==`, `!=`, `<`, `<=`, `>`, `>=`, `like` | `parts` | of two values of one type |
| `in` | `parts` | whether the first one equals one of the others |
| `same`, `is_missing` | `parts` | `x same as y` and `x is missing`, which are never missing themselves |
| `not`, `and`, `or` | `parts` | with three values, as in SQL |
| `if`, `otherwise` | `parts` | the condition and both values, and a value with the one that takes its place |
| `count`, `sum`, `mean`, `min`, `max` | `parts` | over the members of the group. A `count` without a part counts them all. A `sum` of nothing is 0 |
| `abs`, `ceil`, `concat`, `contains`, `decimal`, `ends_with`, `exp`, `float`, `floor`, `greatest`, `int`, `least`, `left`, `length`, `ln`, `log10`, `lower`, `mod`, `replace`, `right`, `round`, `sign`, `sqrt`, `starts_with`, `substring`, `text`, `trim`, `upper` | `parts` | the functions of these names. `round` can have the number of digits as a second part. The digits of a `decimal` are those of its type |

A type is `bool`, `int`, `decimal(9, 2)` with other numbers, `float`, `text` or `instant`. If the table does not say otherwise, an operation is missing if a part is. An aggregate leaves out what is missing.
A whole number that does not fit its type is an error, but only if the result needs the value.

`tests/sqltest/core.cc` writes this, and `src/sancho/core.h` is where it comes from. Whoever adds a form there adds it here, in the
table above and in the interpreter.
