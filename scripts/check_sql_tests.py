#!/usr/bin/env -S uv run --no-sync python
"""Run the tests in tests/sql and tests/sancho with DuckDB, or with the installed quixote package, and compare the answers with
those in the files.

    uv run --no-sync python scripts/check_sql_tests.py duckdb build/dev/sqltest tests/sql
    uv run --no-sync python scripts/check_sql_tests.py quixote build/dev/sqltest tests/sql
    uv run --no-sync python scripts/check_sql_tests.py quixote-parquet build/dev/sqltest tests/sql
    uv run --no-sync python scripts/check_sql_tests.py quixote-arrow build/dev/sqltest tests/sql
    uv run --no-sync python scripts/check_sql_tests.py sancho build/dev/sqltest tests/sancho

The second argument is the test program, which reads the files. The names, types and values of a result have to be the same,
and a statement that fails in the file has to fail. Where DuckDB has another answer, a comment above `skipif duckdb` says why.
Such a mark that is not needed is an error. One difference needs no mark: a number such as 1 is a BIGINT in Quixote and an
INTEGER in DuckDB. DuckDB leaves out the programs in Sancho. With `sancho` it makes only the tables, and the slow interpreter in
tests/sancho_slow answers the programs.
"""
import argparse
from decimal import Decimal
import functools
import itertools
import json
import math
from pathlib import Path
import re
import struct
import subprocess
import sys
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

UNITS = {"s": 0, "ms": 3, "us": 6, "ns": 9}


def type_name(t):
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return f"{'large_' if pa.types.is_large_list(t) else ''}list<item: {type_name(t.value_type)}>"
    if pa.types.is_struct(t):
        return "struct<" + ", ".join(f"{field.name}: {type_name(field.type)}" for field in t) + ">"
    if pa.types.is_map(t):
        return f"map<{type_name(t.key_type)}, {type_name(t.item_type)}{', keys_sorted' if t.keys_sorted else ''}>"
    names = {pa.string(): "utf8", pa.large_string(): "large_utf8", pa.bool_(): "boolean", pa.float32(): "float32", pa.float64(): "float64",
             pa.date32(): "date32", pa.date64(): "date64", pa.binary(): "binary", pa.large_binary(): "large_binary",
             pa.month_day_nano_interval(): "duration(us)"}  # The intervals of DuckDB.
    return names.get(t) or re.sub(r"(\w+)\[(\w+)(?:, tz=(.*))?\]", lambda m: f"{m[1]}({m[2]}{', ' + m[3] if m[3] else ''})", str(t))


def quote(text, always):
    plain = not always and text not in ("", "NULL") and text == text.strip(" ") and "  " not in text and '"' not in text
    if plain and all(ord(c) >= 32 and ord(c) != 127 for c in text):
        return text
    known = {'"': '\\"', "\\": "\\\\", "\n": "\\n", "\t": "\\t"}
    return '"' + "".join(known.get(c) or (f"\\x{ord(c):02x}" if ord(c) < 32 or ord(c) == 127 else c) for c in text) + '"'


def float_text(value, single):
    """The fewest digits that read as this very number."""
    def reads_as_value(text):
        try:
            return struct.pack("f", float(text)) == struct.pack("f", value)
        except OverflowError:  # The largest numbers, rounded up.
            return False
    if single and math.isfinite(value):
        value = float(next(text for digits in range(1, 10) if reads_as_value(text := f"{value:.{digits}g}")))
    return repr(value)


def date_text(days):
    """Python's own dates begin with the year 1 and end with 9999."""
    era, day = divmod(days + 719468, 146097)
    year = (day - day // 1460 + day // 36524 - day // 146096) // 365
    day -= 365 * year + year // 4 - year // 100
    month = (5 * day + 2) // 153
    day -= (153 * month + 2) // 5 - 1
    year += era * 400 + (month >= 10)
    month += 3 if month < 10 else -9
    return f"{year:04d}-{month:02d}-{day:02d}" if year > 0 else f"{1 - year:04d}-{month:02d}-{day:02d} (BC)"


def time_text(ticks, unit):
    seconds, fraction = divmod(ticks, 10 ** UNITS[unit])
    text = f"{seconds // 3600:02d}:{seconds // 60 % 60:02d}:{seconds % 60:02d}"
    return f"{text}.{fraction:0{UNITS[unit]}d}".rstrip("0") if fraction else text


def length_text(ticks, unit):
    """The days, and the time beside them, both with the sign of the length."""
    days, rest = divmod(abs(ticks), 86400 * 10 ** UNITS[unit])
    parts = [f"{days} day{'s' if days > 1 else ''}"] if days else []
    if rest or not days:
        parts.append(time_text(rest, unit))
    return " ".join("-" + part if ticks < 0 else part for part in parts)


def value_text(value, nested=False):
    """A value as the test program writes it. This does not share code with it, so each checks the other."""
    t = value.type
    if not value.is_valid:
        return "NULL"
    if pa.types.is_map(t):
        entries = value.values
        pairs = zip(*(entries.field(i) for i in (0, 1))) if len(entries) else ()
        return "{" + ", ".join(f"{value_text(key, True)} = {value_text(item, True)}" for key, item in pairs) + "}"
    if pa.types.is_struct(t):
        return "{" + ", ".join(f"{quote(field.name, False)}: {value_text(value[i], True)}" for i, field in enumerate(t)) + "}"
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return "[" + ", ".join(value_text(item, True) for item in value.values) + "]"
    if pa.types.is_boolean(t):
        return "true" if value.as_py() else "false"
    if pa.types.is_floating(t):
        return float_text(value.as_py(), pa.types.is_float32(t))
    if pa.types.is_decimal(t):
        return format(Decimal(value.as_py()), "f")
    if pa.types.is_date(t):
        return date_text(value.value if t == pa.date32() else value.value // 86_400_000)
    if pa.types.is_timestamp(t):
        days, rest = divmod(value.value, 86400 * 10 ** UNITS[t.unit])
        return f"{date_text(days)} {time_text(rest, t.unit)}" + ("+00" if t.tz else "")
    if pa.types.is_time(t):
        return time_text(value.value, t.unit)
    if pa.types.is_duration(t):
        return length_text(value.value, t.unit)
    if t == pa.month_day_nano_interval():
        months, days, nanos = value.as_py()
        return f"{months} months and " * bool(months) + length_text(days * 86_400_000_000 + nanos // 1000, "us")
    if pa.types.is_binary(t) or pa.types.is_large_binary(t):
        return "0x" + value.as_py().hex()
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return quote(value.as_py(), nested)
    return str(value.as_py())


def rows_of(table):
    """The name and the type of each column, and the rows."""
    columns = [[value_text(value) for value in column] for column in table.columns]
    names = [(quote(field.name, False), quote(type_name(field.type), False)) for field in table.schema]
    return names, [list(row) for row in zip(*columns)]


class DuckDB:
    name = "DuckDB"

    def __init__(self):
        import duckdb
        self.errors, self.fault = duckdb.Error, duckdb.InternalException
        self.connection = duckdb.connect()
        self.connection.execute("SET TimeZone = 'UTC'")

    def query(self, sql):
        return self.connection.sql(sql).to_arrow_table()

    def execute(self, sql):
        """How many rows changed, or nothing if the statement has no such number."""
        rows = self.connection.execute(sql).fetchall()
        return rows[0][0] if len(rows) == 1 and len(rows[0]) == 1 else None

    def leaves_out(self, test):
        return "program" in test

    def differs(self, test, error):
        return ""

    def same_names(self, ours, theirs):
        """It has no types with 64-bit offsets. And a number such as 1 is an INTEGER. The names of columns and fields have to be the same."""
        def words(kind):
            return re.findall(r"\w+(?:: )?|\W", short(kind))
        def same(ours, name, kind):
            a, b = words(ours.removeprefix(name + " ")), words(kind)
            return ours.startswith(name + " ") and len(a) == len(b) and all(x == y or (x, y) == ("int64", "int32") for x, y in zip(a, b))
        return len(ours) == len(theirs) and all(same(a, *b) for a, b in zip(ours, theirs))


class SlowSancho(DuckDB):
    """The slow interpreter, for the programs that the checker accepts. The tables are those that DuckDB makes."""
    name = "The slow interpreter"

    def __init__(self):
        super().__init__()
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
        from sancho_slow import names, roles
        from sancho_slow.answers import ProgramFails, answer
        self.answer, self.compare_roles, self.compare_names, self.errors = answer, roles.compare, names.compare, (ProgramFails, self.errors)

    def leaves_out(self, test):
        return "core" not in test if "program" in test else "answer" in test

    def program(self, test):
        engine = self

        class Tables(dict):
            """Reads a table when it is asked for. An input that the result does not need can be missing."""
            def __missing__(self, name):
                return engine.query(f'SELECT * FROM "{name}"')

        if not any(line.startswith("use ") for line in test["sql"].splitlines()):  # That reads one text. The random programs that are cut into files have the same core as in one text.
            self.compare_roles(test["sql"], test["core"])
            self.compare_names(test["sql"], test["core"])
        return self.answer(test["core"], Tables())

    def same_names(self, ours, theirs):
        return ours == [" ".join(column) for column in theirs]


class Quixote:
    """The package that Python finds, such as that of an installed wheel."""
    name = "The package"

    def __init__(self):
        import quixote
        self.errors, self.fault = Exception, ()
        self.kinds = {"Invalid": ValueError, "Type": TypeError, "NotImplemented": NotImplementedError,
                      "ResourceLimit": quixote.ResourceLimitError, "IO": OSError}
        self.make_session = lambda: quixote.Session(quixote.Runtime(cpu_threads=4))
        self.session = self.make_session()

    def query(self, sql):
        return self.collect(self.session, sql)

    def leaves_out(self, test):
        return False

    def program(self, test):
        return self.valid(self.session.sancho(test["sql"], files=test["files"]))

    def collect(self, session, sql):
        return self.valid(session.sql(sql))

    def valid(self, query):
        table = pa.table(query.collect())
        table.validate(full=True)  # The offsets, the counts of NULLs and the texts, which no row shows.
        return table

    def execute(self, sql):
        """Python does not say how many rows changed."""
        self.session.execute(sql)

    def differs(self, test, error):
        """Whether this is another error than the one in the file."""
        kind = self.kinds[test["kind"]]
        return "" if isinstance(error, kind) and test["error"] in str(error) else f"another error: {error!r}"

    def same_names(self, ours, theirs):
        return ours == [" ".join(column) for column in theirs]


class QuixoteCopies(Quixote):
    """The package again, but each query reads copies of the tables."""
    def __init__(self, form):
        super().__init__()
        self.form, self.copies = form, None

    def copy(self):
        """A session that has a copy in the place of each table and view."""
        if self.copies is None:
            self.copies = self.make_session()
            for name in sorted(set(self.session.tables())):
                for schema in ("main", "temp"):
                    quoted = '"' + name.replace('"', '""') + '"'
                    try:
                        table = super().query(f"SELECT * FROM {schema}.{quoted}")
                    except ValueError:
                        continue  # Only the other schema has it.
                    self.add(schema, quoted, table)
        return self.copies

    def query(self, sql):
        # Catalog metadata inspects the session's own tables, views and keys, not their copies.
        if re.search(r"\binformation_schema\b", sql, re.I) or re.match(r"\s*DESCRIBE\b", sql, re.I):
            return super().query(sql)
        return self.collect(self.copy(), sql)

    def program(self, test):
        return self.valid(self.copy().sancho(test["sql"], files=test["files"]))

    def execute(self, sql):
        if re.match(r"\s*(SELECT|WITH)\b", sql, re.I):  # A query that has to fail.
            self.query(sql)
            return
        self.copies = None
        super().execute(sql)


class QuixoteFiles(QuixoteCopies):
    """Copies in Parquet files that PyArrow wrote. A row group has one row or a few, so the rows come in many batches, and in
    forms that Quixote reads but does not write. In the last form the files are loaded into tables, because such a table keeps
    more about its texts than one from other rows."""
    FORMS = {
        "one row in a group": {"row_group_size": 1},
        "decimals as integers": {"row_group_size": 1, "store_decimal_as_integer": True, "data_page_version": "2.0"},
        "dictionaries that end early": {"row_group_size": 5, "store_decimal_as_integer": True, "dictionary_pagesize_limit": 8, "write_batch_size": 1},
        "loaded into tables": {},
    }

    def __init__(self, form):
        super().__init__(self.FORMS[form])
        self.name = f"The package with Parquet files, {form},"
        self.kind = "TABLE" if form == "loaded into tables" else "VIEW"
        self.folder, self.files = tempfile.TemporaryDirectory(), 0

    def add(self, schema, name, table):
        self.files += 1
        path = f"{self.folder.name}/{self.files}.parquet"
        pq.write_table(table, path, **self.form)
        path = path.replace("'", "''")
        self.copies.execute(f"CREATE {'TEMP ' if schema == 'temp' else ''}{self.kind} {name} AS SELECT * FROM read_parquet('{path}')")


def short(text):
    """Without the difference between types with 32-bit and with 64-bit offsets."""
    return re.sub(r"\blarge_(utf8|binary|list)\b(?!: )", r"\1", text)


def later(array):
    """The same values from the fourth place on, in buffers that begin at odd addresses. Their elements and fields are such arrays too."""
    if not len(array):
        return array
    kind, array = array.type, pa.concat_arrays([array[:1], array[:1], array[:1], array])
    if pa.types.is_map(kind):
        parts = [pa.StructArray.from_arrays([later(array.keys), later(array.items)], fields=[kind.key_field, kind.item_field])]
    else:
        parts = [later(array.field(i)) for i in range(kind.num_fields)] if pa.types.is_struct(kind) else [later(array.values)] if pa.types.is_nested(kind) else None
    buffers = [b and pa.py_buffer(b"\xff" + b.to_pybytes()).slice(1) for b in array.buffers()[:kind.num_buffers]]
    return pa.Array.from_buffers(kind, len(array), buffers, children=parts)[3:]


def wide(t):
    """The type with 64-bit offsets."""
    if pa.types.is_list(t):
        return pa.large_list(t.value_field.with_type(wide(t.value_type)))
    if pa.types.is_struct(t):
        return pa.struct([field.with_type(wide(field.type)) for field in t])
    return {pa.string(): pa.large_string(), pa.binary(): pa.large_binary()}.get(t, t)


def coded(array):
    """Texts as places in a dictionary, which has a NULL inside, a value twice and one that no row has."""
    if not pa.types.is_string(array.type):
        return array
    known = array.dictionary_encode()
    values = pa.concat_arrays([pa.array(["no row has this", None], array.type), known.dictionary, known.dictionary])
    size = len(known.dictionary)
    places = [1 if place is None and i % 2 else place if place is None else place + 2 + size * (i % 2) for i, place in enumerate(known.indices.to_pylist())]
    return pa.DictionaryArray.from_arrays(pa.array(places, pa.int32()), values)


class QuixoteArrow(QuixoteCopies):
    """Copies in Arrow tables with batches of 1, 0, 2, 7 and 500 rows, in layouts that Quixote reads but does not make."""
    FORMS = {"which begin later in their buffers": later, "with 64-bit offsets": lambda array: array.cast(wide(array.type)),
             "with texts in dictionaries": coded}

    def __init__(self, form):
        super().__init__(self.FORMS[form])
        self.name, self.tables = f"The package with Arrow tables {form}", 0

    def add(self, schema, name, table):
        batches, at = [], 0
        for size in itertools.cycle((1, 0, 2, 7, 500)):
            columns = [self.form(column.combine_chunks() if column.num_chunks else pa.array([], column.type)) for column in table.slice(at, size).columns]
            batches.append(pa.record_batch(columns, schema=pa.schema([field.with_type(column.type) for field, column in zip(table.schema, columns)])))
            at += size
            if at >= len(table):
                break
        self.tables += 1
        self.copies.register(f"copy {self.tables}", pa.Table.from_batches(batches))
        self.copies.execute(f"CREATE {'TEMP ' if schema == 'temp' else ''}VIEW {name} AS SELECT * FROM \"copy {self.tables}\"")

    def same_names(self, ours, theirs):
        return [short(name) for name in ours] == [short(" ".join(column)) for column in theirs]

    def differs(self, test, error):
        return super().differs(test | {"error": short(test["error"])}, type(error)(short(str(error))))


def difference(engine, test):
    """What the engine does otherwise, or nothing."""
    if "same" in test:
        return "`query same` is for generated tests, which only the test program runs. Give this query an answer"
    try:
        if "program" in test:
            table = engine.program(test)
            names, rows = rows_of(table)
            names = [(name, type_ + "?" * field.nullable) for (name, type_), field in zip(names, table.schema)]
        elif "answer" in test:
            names, rows = rows_of(engine.query(test["sql"]))
        else:
            count = engine.execute(test["sql"])
    except engine.fault:
        raise
    except engine.errors as error:
        return engine.differs(test, error) if "error" in test else f"{engine.name} fails: {str(error).splitlines()[0]}"
    if "error" in test:
        return f"{engine.name} does not fail"
    if "answer" not in test:
        return "" if count is None or test.get("count", count) == count else f"{engine.name} changes {count} rows and not {test['count']}"
    expected_names, *expected = test["answer"] or [[]]
    if not engine.same_names(expected_names, names):
        return f"other names or types\n    file:   {'  '.join(expected_names)}\n    engine: {'  '.join(map(' '.join, names))}"
    if test["rowsort"]:
        expected, rows = sorted(expected), sorted(rows)
    if expected == rows:
        return ""
    at = next((i for i, (a, b) in enumerate(zip(expected, rows)) if a != b), min(len(expected), len(rows)))
    show = [("  ".join(some[at]) if at < len(some) else "no such row") for some in (expected, rows)]
    return f"{len(rows)} rows, and {len(expected)} in the file. Row {at + 1} is the first other one\n    file:   {show[0]}\n    engine: {show[1]}"


# What makes a new engine for each file. All files run with one after the other.
ENGINES = {"duckdb": [DuckDB], "sancho": [SlowSancho], "quixote": [Quixote], "quixote-parquet": [functools.partial(QuixoteFiles, form) for form in QuixoteFiles.FORMS],
           "quixote-arrow": [functools.partial(QuixoteArrow, form) for form in QuixoteArrow.FORMS]}


def compare(make, files):
    """Runs all files and says what differs. Returns in how many tests."""
    same = explained = wrong = 0
    for path, tests in files.items():
        engine = make()
        for test in tests:
            if engine.leaves_out(test):
                continue
            found, reason = difference(engine, test), test["duckdb_differs"] if make is DuckDB else ""
            if bool(found) == bool(reason):
                same, explained = same + (not found), explained + bool(found)
                continue
            wrong += 1
            where = f" with {test['loop']}" if test["loop"] else ""
            print(f"{path}:{test['line']}{where}: {found or 'DuckDB agrees, so leave out `skipif duckdb`'}\n    {test['sql'][:500]}\n")
    if files:
        print(f"{engine.name} agrees with {same} tests in {len(files)} files" + (f", differs in {explained} that say why" if explained else "") +
              (f", and differs in {wrong}" if wrong else ""))
    return wrong


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("engine", choices=ENGINES)
    parser.add_argument("sqltest", help="the test program")
    parser.add_argument("paths", nargs="+", help="files or folders")
    arguments = parser.parse_args()
    listed = subprocess.run([arguments.sqltest, "--list", *arguments.paths], stdout=subprocess.PIPE, check=True, text=True, encoding="utf-8")
    files = {}
    for line in listed.stdout.splitlines():
        test = json.loads(line)
        files.setdefault(test["file"], []).append(test)
    return 1 if sum([compare(make, files) for make in ENGINES[arguments.engine]]) or not files else 0


if __name__ == "__main__":
    sys.exit(main())
