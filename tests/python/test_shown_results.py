"""print(result) and repr(result): the first rows as a table."""
from datetime import date, timedelta
from decimal import Decimal

import pyarrow as pa

import quixote as qe


def shown(table):
    with qe.Session() as session:
        return repr(session.from_arrow(table).collect())


def test_a_few_rows_with_names_and_types():
    table = pa.table({
        "zone": ["Øst", None, "a\nb"], "fare": pa.array([Decimal("7.50"), Decimal("-120.25"), None]), "day": [date(2026, 12, 31), None, date(1969, 7, 20)],
        "took": pa.array([timedelta(minutes=5), None, timedelta(days=1)], pa.duration("us")), "tags": [["x", 'say "hi"'], [], None], "share": [0.5, 1e300, float("nan")]})
    assert shown(table) == """\
zone              fare  day         took          tags                   share
utf8  decimal128(5, 2)  date32      duration(us)  list<item: utf8>     float64
----  ----------------  ----------  ------------  -------------------  -------
Øst               7.50  2026-12-31  00:05:00      ["x", "say \\"hi\\""]      0.5
NULL           -120.25  NULL        NULL          []                    1e+300
a\\nb              NULL  1969-07-20  1 day         NULL                     nan
3 rows"""


def test_ten_rows_of_many_over_several_batches():
    numbers = pa.chunked_array([pa.array([1, 2, 3]), pa.array([], pa.int64()), pa.array(range(4, 1235))])
    lines = shown(pa.table({"n": numbers})).split("\n")
    assert lines == ["    n", "int64", "-----", *(f"{n:>5}" for n in range(1, 11)), "10 of 1,234 rows"]


def test_no_rows_and_one_row():
    assert shown(pa.table({"n": pa.array([], pa.int64()), "text": pa.array([], pa.string())})) == "    n  text\nint64  utf8\n-----  ----\n0 rows"
    assert shown(pa.table({"n": [7]})).endswith("\n    7\n1 row")


def test_long_values_are_cut_by_characters():
    long = "漢" * 41
    lines = shown(pa.table({"a": [long, "漢" * 40], "l": [list(range(100_000)), None], "s": [{"k": "x" * 1_000_000}, None], "b": [b"\xff" * 1000, b""], "b\x1b[2Jad": [1, 2]})).split("\n")
    assert lines[3].startswith("漢" * 37 + "...  [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11...")
    assert lines[4].startswith("漢" * 40 + "  NULL")
    assert lines[-1] == "2 rows, 2 of 5 columns" and "\x1b" not in "".join(lines)


def test_no_more_columns_than_fit():
    table = pa.table({f"column_{i}": [i] for i in range(200)})
    lines = shown(table).split("\n")
    assert max(map(len, lines)) <= 120 and lines[-1] == "1 row, 12 of 200 columns"
    # The first one is always there, and so is the name of a control character.
    wide = shown(pa.table({"\x1b" + "n" * 300: [1]})).split("\n")
    assert wide[0] == r"\x1b" + "n" * 33 + "..."


def test_names_cannot_move_the_cursor_or_make_it_fail():
    nested = shown(pa.table({"s": [{"a\nb\x1b[2J": 1}]}))
    assert nested.split("\n")[:2] == ["s", r"struct<a\nb\x1b[2J: int64>"] and "\x1b" not in nested
    with qe.Session() as session:
        assert repr(session.sql("SELECT 1 AS a").select(qe.col("a").alias("x\0\x1b[2Jy")).collect()) == r"Result(num_rows=1, schema=[x\x00\x1b[2Jy: int64])"


def test_a_result_outlives_its_session():
    with qe.Runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        result = session.sql("SELECT 'a' || range AS s, range FROM range(3)").collect()
    assert str(result) == "s     range\nutf8  int64\n----  -----\na0        0\na1        1\na2        2\n3 rows"
