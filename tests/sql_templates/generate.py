#!/usr/bin/env python3
"""Writes SQL tests for the test program `sqltest` from the templates in this folder. Nothing here runs Quixote.

    uv run --no-sync python tests/sql_templates/generate.py build/generated-sql
    build/dev/sqltest build/generated-sql
    build/dev/sqltest --stress build/generated-sql

The same seed gives the same files. A template is a function that writes one file. Its module has a table FILES with the names,
and every module in this folder counts.
The right answer of a query is one that the template computes, or that of DuckDB, or with `--no-duckdb` that of a plain run.
"""
import argparse
import collections
import importlib
import itertools
import math
from pathlib import Path
import random
import re
import sys

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parents[1] / "scripts")]
from check_sql_tests import quote, rows_of  # noqa: E402

# Every module in this folder, so that a new one changes no line here. A helper that is no template has a name with an underscore in front.
TEMPLATES = sorted(path.stem for path in HERE.glob("[!_]*.py") if path.stem != "generate")
MARK = "# Written by tests/sql_templates/generate.py from the template "


def text(value):
    """As the test program writes a value."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value).lower()
    return quote(value, False) if isinstance(value, str) else repr(value)


def literal(value):
    if isinstance(value, float) and not math.isfinite(value):
        return f"'{value}'"
    return "'" + value.replace("'", "''") + "'" if isinstance(value, str) else text(value)


def differ(names):
    """Quixote gives the second column with a name another one, and DuckDB does not."""
    seen, out = collections.Counter(), []
    for name, kind in names:
        out.append(f"{name}{f'_{seen[name]}' if seen[name] else ''} {kind}")
        seen[name] += 1
    return out


class File:
    def __init__(self, name, seed, duckdb, path):
        self.path = path
        # Its own numbers, so that a new template changes no other file.
        self.random = random.Random(f"{name} {seed}")
        self.parts = [f"{MARK}{name}, seed {seed}.\n"]
        self.duckdb = duckdb and duckdb.connect(config={"threads": 1})
        if self.duckdb:
            self.duckdb.execute("SET TimeZone = 'UTC'")  # The files are the same on every machine.
        self.whole = "int32"  # For the queries that do not say it, see there.

    def statement(self, sql, duckdb=None):
        """`duckdb` is the same statement in its words, if it needs others."""
        self.parts.append(f"statement ok\n{sql}\n")
        if self.duckdb:
            self.duckdb.execute(duckdb or sql)

    def error(self, sql, message):
        self.parts.append(f"statement error Invalid\n{sql}\n----\n{message}\n")

    def table(self, name, columns, rows):
        """`columns` has the type of each name."""
        self.statement(f"CREATE TABLE {name} ({', '.join(f'{column} {kind}' for column, kind in columns.items())})")
        self.statement(f"INSERT INTO {name} VALUES\n  " + ",\n  ".join(f"({', '.join(map(literal, row))})" for row in rows))

    def key(self, table, *columns):
        """Declares a primary key, with which the planner can do more. The rows have to be there: a change of the table takes the key away."""
        sql = f"ALTER TABLE {table} ADD PRIMARY KEY ({', '.join(columns)})"
        self.statement(sql + " NOT ENFORCED", duckdb=sql)

    def parquet(self, name, table, files=1, **options):
        """A view of Parquet files with the rows of an Arrow table. The options are those of PyArrow's write_table."""
        size = -(-len(table) // files)
        for number in range(files):
            pq.write_table(table.slice(number * size, size), f"{self.path}.{name}.{number}.parquet", **options)
        self.statement(f"CREATE VIEW {name} AS SELECT * FROM read_parquet({literal(f'{self.path.as_posix()}.{name}.*.parquet')})")

    def answer(self, sql, names, rows):
        """A query with this answer, in the form of rows_of()."""
        self.parts.append("\n".join(["query", sql, "----", "  ".join(map(" ".join, names)), *map("  ".join, rows)]) + "\n")

    def query(self, sql, names=None, rows=None, whole=None, duckdb=None):
        """Without rows, the answer is that of DuckDB. `names` are the names and types of the columns, if DuckDB has others. A number such as 1
        is an INTEGER there and a BIGINT here, so a query with such numbers and no INTEGER of its own has `whole` = "int64". `duckdb` is the
        same query in its words, if it needs others."""
        outside = re.sub(r"'[^']*'", "''", sql)
        while outside != (outside := re.sub(r"\([^()]*\)", "", outside)):
            pass
        ordered = "ORDER BY" in outside
        if rows is None and self.duckdb:
            answer = self.duckdb.sql(duckdb or sql)
            wide = [kind == "HUGEINT" for kind in answer.types]
            theirs, rows = rows_of(answer.to_arrow_table())
            # DuckDB adds up whole numbers in 128 bits.
            names = names or differ((name, "int64" if sums else re.sub(r"\bint32\b", whole or self.whole, kind)) for (name, kind), sums in zip(theirs, wide))
            rows = ["  ".join(row) for row in rows]
        elif rows is not None:
            rows = ["  ".join(map(text, row)) for row in rows]
        if rows is None:
            self.parts.append(f"query same\n{sql}\n")
        else:
            self.parts.append("\n".join([f"query{'' if ordered else ' rowsort'}", sql, "----", "  ".join(names), *rows]) + "\n")

    def refused(self, kind, message, *statements, form="{}"):
        """Statements that all have to fail in this way, or the parts of them that stand in the {} of `form`."""
        for one in statements:
            self.parts.append(f"statement error {kind}\n{form.replace('{}', one)}\n----\n{message}\n")

    def all(self, **dimensions):
        """Every combination of the values."""
        return [dict(zip(dimensions, values)) for values in itertools.product(*dimensions.values())]

    def some(self, count, **dimensions):
        """So many combinations of the values, or all if there are no more. Each value is in at least one of them."""
        whole = list(itertools.product(*dimensions.values()))
        if len(whole) > count:
            most = max(map(len, dimensions.values()))
            columns = [list(itertools.islice(itertools.chain.from_iterable(self.random.sample(values, len(values)) for _ in range(most)), most))
                       for values in map(list, dimensions.values())]
            whole = list(dict.fromkeys([*zip(*columns), *self.random.sample(whole, max(count - most, 0))]))
        return [dict(zip(dimensions, values)) for values in whole]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--seed", default="1", help="another one draws other combinations")
    parser.add_argument("--no-duckdb", action="store_true", help="for a machine without it")
    arguments = parser.parse_args()
    duckdb = None if arguments.no_duckdb else importlib.import_module("duckdb")
    for old in arguments.folder.rglob("*.test"):
        if not old.read_text(encoding="utf-8").startswith(MARK):
            sys.exit(f"{old} is not from a template, so this folder is for something else")
    for old in [*arguments.folder.rglob("*.test")]:
        for file in [*old.parent.glob(f"{old.stem}.*.parquet"), old]:
            file.unlink()
    queries = files = 0
    for module in TEMPLATES:
        for name, write in importlib.import_module(module).FILES.items():
            path = arguments.folder.resolve() / module / name
            path.parent.mkdir(parents=True, exist_ok=True)
            file = File(f"{module}/{name}", arguments.seed, duckdb, path)
            write(file)
            path.with_suffix(".test").write_text("\n".join(file.parts), encoding="utf-8")
            queries, files = queries + sum(part.startswith("query") for part in file.parts), files + 1
    print(f"{queries} queries in {files} files")


if __name__ == "__main__":
    main()
