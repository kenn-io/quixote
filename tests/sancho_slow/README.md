---
type: Reference
title: "The slow interpreter of Sancho"
description: "What the checker of Sancho writes out for a program, and the second implementation that computes answers from it."
generated: { by: antigravity/gemini-4-neon-high, at: "2026-12-29T08:30:00Z" }
---

# The slow interpreter of Sancho

An answer of the engine is right if somebody else finds the same. Here that is an interpreter in Python, written from the
specification of the language and without a look at the planner. It computes row by row and uses no engine.

    text → checker in C++ → core ─┬→ planner → engine ─→ rows
                                  └→ this interpreter ─→ rows, which have to be the same

So it finds faults of the planner and the engine. A fault of the checker is in the core, and both sides follow it. Against that there are
two modules that read the text of the program itself. `roles.py` works out the columns, the key, the series, the time, the delay and the order of
each table, and stops if the core has something else. `names.py` works out every expression and what each name means (lines above, source columns,
`let` and `parameter` values, single-row and many-row lookups, condition row aliases, and single-row tables), and stops if the core resolves any name
differently.

## Run it

```console
$ uv run --no-sync python scripts/check_sql_tests.py sancho build/dev/sqltest tests/sancho
$ uv run --no-sync python tests/sancho_slow/random_programs.py --seed 7 build/dev/sqltest build/generated-sancho
$ build/dev/sqltest --stress build/generated-sancho
```

The first one computes the answers in `tests/sancho` again. The second one writes random programs with the answers of the interpreter, and
the third one gives them to the engine. DuckDB makes the tables for both. The nightly job does that with a new seed.

In about a third of the random programs, some calculations stand in functions: values of columns, keys of groups and the delay of an input.
`roles.py` writes them out itself, so a key that a function makes from a time has to give both sides the same time and series. In about as many,
some calculations stand in a `define` or a `measure` of the table that they read. The checker has to make the same core of the program with functions and
definitions and of the one without. Some programs lack a pair of brackets, most often beside an `otherwise`.

A name in a body has one meaning, whatever has the same name where the body is used. `definitions_*.test` try that (`random_definitions.py`). Columns, rows,
values, definitions, functions and parameters get their names from one small pool there. Each program is written a second time without definitions and with
names that cannot meet, and the checker has to make the same core of both.
`tables_*.test` do the same for tables with parameters (`random_tables.py`): the second text has each table written out by hand. They also have programs that must be
refused, because a name in the text means nothing there or could mean two things. A mistake that makes the checker accept too much shows only in these.

**Every kind of name can meet every other one** in `random_names.py`, which has a list of the kinds. The second command makes a thousand such programs for each
file `tables_*.test`. A program is made of things without names first. Then all get one from the same small pool, also tables, parameters, and tables with parameters. That
file has the rules of the reference by itself: what a name means to whoever reads the text, and when nobody can know that. **Whoever adds something that has a name
adds it there,** puts a mistake into the checker that mixes it up with something else, and sees that it is found.

More than half of these programs are in two files. The one with the table of parameters has values, functions and tables that the other does not take, and those get names of
the other's on purpose: of the table that is being made, of what is given to it, of a row or a column. `random_files.py` cuts the other random programs into files that use
each other, and does the same with what a file keeps to itself. In both, the second text is one file in which no two things have one name.

**A condition about rows of another table needs their name** if both tables have the column. `random_rows.py` has this rule a second time, over the trees of its programs.
It nests conditions in all forms of the language, takes the name of the rows away from one column, and the checker has to say the same as that rule about both texts. The
same command runs it. **Whoever adds a form that can hold a condition adds it there.**

`std` and `corr` are rounded in the random programs, because the engine rounds on its way and the interpreter does not. What has to be exact is asked by itself:
where a number does not change, `std` is 0 and `corr` is missing, whatever stood in the window before. `steady_*.test` have numbers that stay the
same for up to a hundred rows, in groups, windows, and around a time (`random_statistics.py`).

## No program looks ahead

The checker refuses a program unless it can prove that no row uses later data ([the rule and its proof](../../docs/design/sancho.md#what-a-row-may-know)).
The second command tries that: it changes all data that become known after a random moment, computes the answers again, and stops with
`programs look ahead` if a row that was known by then is another one. The programs stand in the files twice, for both sets of data, so the
engine has to give both answers too.

Its last line counts how often the mark `hindsight` or the delay of a table hides a difference. If one of these numbers is 0 in a large run,
the programs no longer reach the rule.

A right rule and a wrong one look the same as long as nobody writes a program between them. So some of the files, `early_or_late_*.test`, have
values that are known in time, just in time, or not at all, and the checker refuses about two of three. Others, `days_*.test`, have days in
some place as the time of a table, on data around the nights in which clocks change, a date comes back or never comes (`random_days.py`). **Whoever adds a rule breaks it once in a
local build,** runs these programs in the size of the nightly job (`--files 300`), and adds the form that is missing if they do not notice.

**No value is missing that never can be.** The checker says of each value whether it can be missing. The interpreter does not take its word: if
a value is missing at any step although its type has no `?`, the second command stops, too.

## No program ends the process

Most mistakes in a program are values in a place where they mean nothing, and the checker has to know all of them. `anywhere_*.test` has such
programs (`random_anywhere.py`): right but for one to four values, which can be anything. A refusal is fine, and so is an answer that is the same on
both sides. The second command stops if the test program ends or something in it goes wrong, and says for which program. It asks that of twenty times
as many programs as stand in the files. It does not look for signs of a fault, because then it would miss those that nobody has thought of: each accepted
program has to have an answer or an error that names one of its lines, and everything else is reported at once.

`every_place.py` has a list of all places where a value can stand, and one of all that a value can read. `places_*.test` puts some of them together. The
script itself tries each value in each place that stands inside of each other place, which are 6.6 million programs. **Whoever adds a place or something new to read adds
a line there,** and runs it once, in several processes: `--part 0/8` is the first of eight parts.

```console
$ uv run --no-sync python tests/sancho_slow/every_place.py --lines 2 build/dev/sqltest build/every-place
```

`valid_*.test` have cuts with the row that was still valid when they begin (`random_valid.py`). Many rows have the same time there or stand exactly at a beginning.

`errors_*.test` have one or two rows with a number that is too large to be squared (`random_errors.py`). The interpreter says whether a program has an answer or has to end
with an error, and both stand in the file. Where it is open whether an error counts, the program is left out.

`chains_*.test` has tables that are made of one another below a `sort by`, with all that lets somebody see the order of their rows (`random_chains.py`).

## What is where

`answers.py` reads the printed core and Arrow tables. `core.py` has the forms that it makes of them, and `tables.py` computes these. They are
those of the whole language, which are more than the checker prints today: a new form of the core needs a few lines in `answers.py`, and
the table below. `later_data.py` changes the data after a moment and compares. `lines.py` finds the rows that an aggregate looks at, and `aggregates.py`, `functions.py`, `zones.py` and `values.py`
compute with single values. Numbers are exact fractions until the end, so a sum of floats is rounded once.

## The core

`sqltest --list FILE` prints each test of a file as one line of JSON. A program that the checker accepts has a field `core` with the list of its
tables. Each stands below all that it reads, and the last one is the result. Names of the program are gone, but for those of tables and
columns: everything else is a place in a list, counted from 0.

A table has

| Field | |
|---|---|
| `kind` | `input`; `rows`, with a row for each row of the source; `groups`, with a row for each group; `one`, with a single row for all rows of the source, also if there are none |
| `columns` | each with `name`, `type`, `optional` (whether a value can be missing) and, but for an input, `value`. `hindsight` says that a value can depend on later data |
| `series`, `time`, `ties` | places in `columns`, which give the order of the rows: by the series, then the time, then the ties, a missing value last. Rows that are the same in all of them stand in the order of the source, which for an input is that of the data. `time` can be absent |
| `keys` | no two rows have the same values in them. In a table of groups they are what the rows are grouped by |
| `clock` | whether the rows are known at a moment that depends on `time`, and it is not only an order |
| `delay` | how many nanoseconds after its `time` a row is known, or absent if that is at once |
| `status` | `constant` if nothing in the table changes with time, `timed` if each row uses only what is known when it is, and `open` if the table is complete only at the end of the data. The interpreter does not need it |
| `source` | the place of a table above |
| `where` | conditions, or absent. A row of the source, or a member of a group, for which one of them is not true plays no part. They can read steps |
| `steps` | what is computed for each row or group before its columns. Each step reads only those above it |
| `having` | conditions for the finished rows, or absent. A row stays if all are true |
| `sort` | what sorts the rows that stay, or absent: expressions, each with whether it goes down. A missing value comes last in both cases, and rows that are the same keep their order |
| `first`, `for_each` | how many rows are left, or absent: of all rows, or of those that are the same in the columns in these places |

A table with `keep only` stands there twice under the same name. The second one has the rows of the first one with fewer columns, in the same order.

A step is `{"value": EXPRESSION}` or `{"lookup": …}`. A lookup finds one row or none: the last one of `table`, in the order of that table, whose series are the same as `keys` and which every bound in `cut` lets
through. With `"by": "key"` it is the row whose keys are the same, and none if the cut does not let it through. Two rows with that key are an error. A table
with one row needs no keys. A bound is a word and a moment: `from`, `after`, `before` and `through` are about the time of the row, and `known` about when it is known. A bound that is missing lets nothing through.

With `"many": true` it stands for all such rows, for aggregates: without `keys` those of all series, and with a `where` only those for which it is true. There
`found` is a column of such a row. With `valid`, the last row up to the beginning of the cut belongs to them, too, unless the cut ends before that. `valid` is `true`, or
how many nanoseconds before the beginning it can be at most. The `where` chooses before that row is looked for.

An expression has `op`, `type` and `optional`, and most have `parts`, which are expressions:

| `op` | Also | Value |
|---|---|---|
| `literal` | `text` | of a text without its quotes, of a number as the program writes it |
| `missing` | | none |
| `source` | `column` | a column of the source row; inside of an aggregate, of a member of the group |
| `step` | `step` | what this step has computed |
| `key` | `key` | a column that the rows of the group have in common, counted among the first columns of the table |
| `found` | `step`, `column` | a column of the row that the lookup has found, and missing without one |
| `float`, `convert` | `parts` | the number as a float, and an int or a decimal as a decimal with more digits |
| `minus`, `+`, `-`, `*`, `/`, `^` | `parts` | arithmetic on floats, on ints and decimals, or on moments and lengths of time. `/` is missing if the divisor is 0 |
| `==`, `!=`, `<`, `<=`, `>`, `>=`, `like` | `parts` | of two values of one type |
| `in` | `parts` | whether the first one equals one of the others |
| `same`, `is_missing` | `parts` | `x same as y` and `x is missing`, which are never missing themselves |
| `not`, `and`, `or` | `parts` | with three values, as in SQL |
| `if`, `otherwise` | `parts` | the condition and both values, and a value with the one that takes its place |
| `count`, `sum`, `mean`, `min`, `max` | `parts` | over the members of the group, or along rows of the table. A `count` without a part counts them all, and one with `"distinct": true` each value once. A `sum` of nothing is 0 |
| `any`, `every` | `parts` | whether the part is true for one of them, and whether it is false for none. False and true for nothing |
| `quantile` | `q`, `parts` | also a `median`, with 0.5. Between two values in proportion. This one and the next two take floats |
| `std`, `corr` | `parts` | the deviation of a sample, and the correlation of two parts. Both are missing for one row, and `corr` also if a part never changes |
| `first`, `last` | `parts` | the value of the first or last member that has one, in the order of the source |
| `arg_min`, `arg_max` | `parts` | the first part, of the member where the second is least or greatest, the first such member in the order of the source. Members without the second play no part |
| `prior`, `next` | `distance`, `parts` | the part, for the row that stands so many places before or behind this one in its series |
| `abs`, `ceil`, `concat`, `contains`, `decimal`, `ends_with`, `exp`, `float`, `floor`, `greatest`, `int`, `least`, `left`, `length`, `ln`, `log10`, `lower`, `mod`, `replace`, `right`, `round`, `sign`, `sqrt`, `starts_with`, `substring`, `text`, `trim`, `upper` | `parts` | the functions of these names. `floor` of a moment takes a length as well, and counts from 1970. `round` can have the number of digits as a second part. The digits of a `decimal` are those of its type |

An aggregate can have a condition, `where`: a row or member for which it is not true does not count, and its parts are not computed. And it can go along rows of the
table itself, which are then no members of a group. Each of them takes the place of the current row in the parts and the condition. `along` says which ones:

| `along` | Also | Rows |
|---|---|---|
| `last rows`, `last up to rows` | `length` | the current row and those before it in its series, so many in all. Without that many, `last rows` gives no value |
| `last time` | `length` | the current row and those before it that are less than so many nanoseconds older |
| `history` | | the current row and all before it |
| `next rows`, `next time` | `length` | the rows behind it: so many, or those at most so many nanoseconds later |
| `within` | `within` | all rows for which these expressions have the same values |
| `rows of step` | `step` | the rows of another table that this step stands for. The current row stays as it is, and the parts read the others with `found` |

An aggregate is computed for every row or group, and what a window looks along for every row. So an error in it counts, also if no row looks at it, if a full window
is still too short, or in the branch of an `if` that is not taken.

A type is `bool`, `int`, `decimal(9, 2)` with other numbers, `float`, `text`, `instant` or `duration`, whose text is a number of nanoseconds. If the table does not say otherwise, an operation is missing if a part is. An aggregate leaves out what is missing.
A whole number that does not fit its type is an error, but only if the result needs the value.

`tests/sqltest/core.cc` writes this, and `src/sancho/core.h` is where it comes from. Whoever adds a form there adds it here, in the
table above and in the interpreter.
