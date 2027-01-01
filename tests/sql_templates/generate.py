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
from concurrent.futures import ProcessPoolExecutor
import importlib
import itertools
import math
import multiprocessing
import os
from pathlib import Path
import random
import re
import sys
import traceback

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parents[1] / "scripts")]
from check_sql_tests import quote, rows_of, type_name, value_text  # noqa: E402

# Every module in this folder, so that a new one changes no line here. A helper that is no template has a name with an underscore in front.
TEMPLATES = sorted(path.stem for path in HERE.glob("[!_]*.py") if path.stem != "generate")
MARK = "# Written by tests/sql_templates/generate.py from the template "


SQL_NAMES = {"int8": "TINYINT", "int16": "SMALLINT", "int32": "INTEGER", "int64": "BIGINT", "uint8": "UTINYINT", "uint16": "USMALLINT", "uint32": "UINTEGER", "uint64": "UBIGINT",
             "float32": "FLOAT", "float64": "DOUBLE", "boolean": "BOOLEAN", "utf8": "VARCHAR", "binary": "BLOB", "date32": "DATE", "timestamp(s)": "TIMESTAMP_S",
             "timestamp(ms)": "TIMESTAMP_MS", "timestamp(us)": "TIMESTAMP", "timestamp(ns)": "TIMESTAMP_NS", "timestamp(us, UTC)": "TIMESTAMPTZ", "time64(us)": "TIME", "duration(us)": "INTERVAL"}


def sql_name(kind):
    """The type of an Arrow column in a CREATE TABLE."""
    return SQL_NAMES.get(type_name(kind)) or type_name(kind).replace("decimal128", "DECIMAL")


def text(value):
    """As the test program writes a value."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value).lower()
    return quote(value, False) if isinstance(value, str) else repr(value)


def literal(value):
    # A plain -0.0 is a decimal number, which has no negative zero.
    if isinstance(value, float) and (not math.isfinite(value) or value == 0 and math.copysign(1, value) < 0):
        return f"'{value}'"
    return "'" + value.replace("'", "''") + "'" if isinstance(value, str) else text(value)


def insert(name, rows):
    return f"INSERT INTO {name} VALUES\n  " + ",\n  ".join(f"({', '.join(map(literal, row))})" for row in rows)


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

    def statement(self, sql, count=None, duckdb=None):
        """A statement that works, and changes `count` rows. `duckdb` is the same statement in its words, if it needs others, or False if it
        does not run it, which is for a template that knows all answers."""
        self.parts.append(f"statement {'ok' if count is None else f'count {count}'}\n{sql}\n")
        if self.duckdb and duckdb is not False:
            self.duckdb.execute(duckdb or sql)

    def table(self, name, columns, rows):
        """`columns` has the type of each name."""
        self.statement(f"CREATE TABLE {name} ({', '.join(f'{column} {kind}' for column, kind in columns.items())})")
        self.insert(name, rows)

    def insert(self, name, rows):
        self.statement(insert(name, rows))

    def key(self, table, *columns):
        """Declares a primary key, with which the planner can do more. The rows have to be there: a change of the table takes the key away."""
        sql = f"ALTER TABLE {table} ADD PRIMARY KEY ({', '.join(columns)})"
        self.statement(sql + " NOT ENFORCED", duckdb=sql)

    def arrow(self, name, table):
        """A table with the rows of an Arrow table and their numbers, `nr`."""
        def cell(value):
            kind = value.type
            if not value.is_valid or pa.types.is_boolean(kind) or pa.types.is_integer(kind):
                return text(value.as_py())
            if pa.types.is_binary(kind):
                return f"X'{value.as_py().hex()}'"
            return literal(value.as_py() if pa.types.is_string(kind) or pa.types.is_floating(kind) else value_text(value))
        self.statement(f"CREATE TABLE {name} (nr BIGINT, {', '.join(f'{field.name} {sql_name(field.type)}' for field in table.schema)})")
        self.statement(f"INSERT INTO {name} VALUES\n  " + ",\n  ".join(f"({nr}, {', '.join(map(cell, row))})" for nr, row in enumerate(zip(*table.columns))))

    def parquet(self, name, table, files=1, **options):
        """A view of Parquet files with the rows of an Arrow table. The options are those of PyArrow's write_table."""
        size = -(-len(table) // files)
        for number in range(files):
            pq.write_table(table.slice(number * size, size), f"{self.path}.{name}.{number}.parquet", **options)
        self.statement(f"CREATE VIEW {name} AS SELECT * FROM read_parquet({literal(f'{self.path.as_posix()}.{name}.*.parquet')})")

    def answer(self, sql, names, rows):
        """A query with this answer, in the form of rows_of()."""
        self.parts.append("\n".join(["query", sql, "----", "  ".join(map(" ".join, names)), *map("  ".join, rows)]) + "\n")

    def compare(self, source, expressions, rows=" WHERE nr % 3 <> 1"):
        """The values of many expressions, over all rows of a source and over some of them, as DuckDB has them. An expression in a pair
        has a type of its own there, because DuckDB has another one."""
        for part in itertools.batched(expressions, 12):
            pairs = [one if isinstance(one, tuple) else (one, None) for one in part]
            for where in dict.fromkeys(("", rows)):
                sql = f"SELECT nr, {', '.join(f'{one} AS x{k}' for k, (one, _) in enumerate(pairs))} FROM {source}{where} ORDER BY nr"
                if not self.duckdb:
                    self.query(sql)
                    continue
                names, found = rows_of(self.duckdb.sql(sql).to_arrow_table())
                self.answer(sql, [names[0], *((name, own or kind) for (name, kind), (_, own) in zip(names[1:], pairs))], found)

    def table_of(self, sql, table):
        """A query whose answer is an Arrow table."""
        self.answer(sql, *rows_of(table))

    def query(self, sql, names=None, rows=None, whole=None, nosort=False, duckdb=None):
        """Without rows, the answer is that of DuckDB. `names` are the names and types of the columns, if DuckDB has others, or a function that
        makes them of those. A number such as 1 is an INTEGER there and a BIGINT here, so a query with such numbers and no INTEGER of its own
        has `whole` = "int64". With `nosort` the rows have an order without ORDER BY. `duckdb` is the same query in its words, if it needs
        others."""
        outside = re.sub(r"'[^']*'", "''", sql)
        while outside != (outside := re.sub(r"\([^()]*\)", "", outside)):
            pass
        ordered = "ORDER BY" in outside
        if rows is None and self.duckdb:
            answer = self.duckdb.sql(duckdb or sql)
            wide = [kind == "HUGEINT" for kind in answer.types]
            theirs, rows = rows_of(answer.to_arrow_table())
            # DuckDB adds up whole numbers in 128 bits, and a column of NULLs has no type there and INTEGER here.
            theirs = [(name, "int64" if sums else "int32" if kind == "null" else re.sub(r"\bint32\b", whole or self.whole, kind)) for (name, kind), sums in zip(theirs, wide)]
            names = differ(names(theirs) if callable(names) else theirs) if names is None or callable(names) else names
            rows = ["  ".join(row) for row in rows]
        elif rows is not None:
            rows = ["  ".join(map(text, row)) for row in rows]
        if rows is None:
            self.parts.append(f"query same\n{sql}\n")
        else:
            self.parts.append("\n".join([f"query{'' if ordered else ' nosort' if nosort else ' rowsort'}", sql, "----", "  ".join(names), *rows]) + "\n")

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


def write_file(module, name, seed, with_duckdb, folder):
    """Writes one file, in any process: nothing in it depends on the files before it. Gives the number of its queries, and what went wrong.
    Then there is no file, and the others are written all the same."""
    path = folder / module / name
    try:
        file = File(f"{module}/{name}", seed, importlib.import_module("duckdb") if with_duckdb else None, path)
        importlib.import_module(module).FILES[name](file)
    except Exception:
        for table in path.parent.glob(f"{name}.*.parquet"):
            table.unlink()
        return 0, f"{module}/{name}, seed {seed}:\n{traceback.format_exc()}"
    path.with_suffix(".test").write_text("\n".join(file.parts), encoding="utf-8")
    return sum(part.startswith("query") for part in file.parts), None


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--seed", default="1", help="another one draws other combinations")
    parser.add_argument("--no-duckdb", action="store_true", help="for a machine without it")
    parser.add_argument("--processes", type=int, default=min(8, os.cpu_count() or 1), help="how many write files at the same time (default: %(default)s)")
    arguments = parser.parse_args()
    if not arguments.no_duckdb:
        importlib.import_module("duckdb")  # Without it no file can be written, which one error says.
    for old in arguments.folder.rglob("*.test"):
        if not old.read_text(encoding="utf-8").startswith(MARK):
            sys.exit(f"{old} is not from a template, so this folder is for something else")
    for old in [*arguments.folder.rglob("*.test")]:
        for file in [*old.parent.glob(f"{old.stem}.*.parquet"), old]:
            file.unlink()
    folder, files = arguments.folder.resolve(), [(module, name) for module in TEMPLATES for name in importlib.import_module(module).FILES]
    for module in TEMPLATES:
        (folder / module).mkdir(parents=True, exist_ok=True)
    tasks = zip(*((module, name, arguments.seed, not arguments.no_duckdb, folder) for module, name in files))
    if arguments.processes == 1:
        written = [*map(write_file, *tasks)]
    else:
        # Not by a fork, as DuckDB and PyArrow have threads.
        with ProcessPoolExecutor(arguments.processes, multiprocessing.get_context("spawn")) as processes:
            written = [*processes.map(write_file, *tasks)]
    failures = [failure for _, failure in written if failure]
    print(f"{sum(queries for queries, _ in written)} queries in {len(files) - len(failures)} files")
    if failures:
        sys.exit("\n".join([*failures, f"{len(failures)} files are missing, and the others are complete."]))


if __name__ == "__main__":
    main()
