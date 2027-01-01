"""Sancho from Python and through ADBC. What a program answers is tested in tests/sancho."""
import datetime
import decimal
import math
import os
import zoneinfo

import pyarrow as pa
import pytest

import quixote

PROGRAM = """
input trades
  series sym : text
  time ts : instant
  price : float

input quotes
  series sym : text
  time ts : instant
  mid : float

table fills: each row of trades
  let quote = last(quotes of sym through ts)
  keep sym
  above = price - quote.mid

table result: each group of fills by sym
  trades = count()
  most   = max(above)
"""


def moments(*seconds):
    start = datetime.datetime(2026, 1, 5, 14, 30, tzinfo=datetime.timezone.utc)
    return pa.array([start + datetime.timedelta(seconds=s) for s in seconds], pa.timestamp("us", "America/New_York"))


TRADES = pa.table({"sym": ["b", "a", "a"], "ts": moments(1, 0, 2), "price": [20.0, 10.5, 11.0]})
QUOTES = pa.table({"sym": ["a", "a"], "ts": moments(-1, 2), "mid": [10.0, 10.75]})
ANSWER = pa.table({"sym": ["a", "b"], "trades": [2, 1], "most": [0.5, None]},
                  schema=pa.schema([pa.field("sym", pa.string(), False), pa.field("trades", pa.int64(), False), pa.field("most", pa.float64())]))


@pytest.fixture
def session():
    with quixote.Session(quixote.Runtime(cpu_threads=2)) as session:
        yield session


def test_inputs_are_tables_of_the_session_or_of_the_call(session):
    session.register("trades", TRADES)
    with pytest.raises(ValueError, match="there is no table 'quotes'"):
        session.sancho(PROGRAM)
    assert pa.table(session.sancho(PROGRAM, tables={"quotes": QUOTES}).collect()).equals(ANSWER)
    assert session.tables() == ["trades"]  # What a call brings does not stay.


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_inputs_can_be_files(session, tmp_path):
    pq = pytest.importorskip("pyarrow.parquet")
    for name, table in (("trades", TRADES), ("quotes", QUOTES)):
        # What the program does not name is not read, also if its type means nothing to it.
        pq.write_table(table.append_column("other", pa.array([b"x"] * len(table))), tmp_path / f"{name}.parquet", row_group_size=1)
    session.register("trades", tmp_path / "trades.parquet")
    result = session.sancho(PROGRAM, tables={"quotes": session.scan_parquet(tmp_path / "quotes.parquet")})
    assert pa.table(result.collect()).equals(ANSWER)


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
@pytest.mark.parametrize("statistics", [True, False])
def test_the_metadata_of_a_file_can_tell_that_nothing_is_missing(session, tmp_path, statistics):
    import pyarrow.parquet as pq
    program = "input t\n  sym : text\n  price : float\n\ntable result: one group of t where sym == \"b\"\n  total = sum(price)\n"
    pq.write_table(pa.table({"sym": ["a", "b", "c"], "price": [1.0, 2.0, 3.0]}), tmp_path / "whole.parquet", row_group_size=1, write_statistics=statistics)
    result = session.sancho(program, tables={"t": session.scan_parquet(tmp_path / "whole.parquet")}).collect(profile=True)
    assert pa.table(result).to_pydict() == {"total": [2.0]}
    # Then there is nothing to check, and the condition alone decides what is read.
    scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
    assert scan["row_groups_pruned"] == (2 if statistics else 0)
    pq.write_table(pa.table({"sym": ["a", "b", "c"], "price": [1.0, None, 3.0]}), tmp_path / "gap.parquet", row_group_size=1, write_statistics=statistics)
    with pytest.raises(ValueError, match="a value of t.price is missing"):
        session.sancho(program, tables={"t": session.scan_parquet(tmp_path / "gap.parquet")}).collect()


NOTES = "input days\n  i : int\n  note : {}\n\ntable result: each row of days\n  keep i\n  keep note\n"


def sources(session, table, tmp_path):
    """The same rows in all ways in which a program gets them, as what it is called with."""
    yield {"tables": {"days": table}}
    session.register("days", table)
    yield {}
    session.unregister("days")
    if os.environ.get("QUIXOTE_TEST_PARQUET"):
        import pyarrow.parquet as pq
        pq.write_table(table, tmp_path / "days.parquet", row_group_size=1)
        yield {"tables": {"days": session.scan_parquet(tmp_path / "days.parquet")}}


# What the writers make of a column with no value. PyArrow and Polars have a type for it, and pandas reads one from a CSV file as
# numbers, or has times without a zone. A text beside it is there because tables with dictionaries are read in another way.
@pytest.mark.parametrize("note", [pa.nulls(3), pa.array([None] * 3, pa.float64()), pa.array([None] * 3, pa.timestamp("s")), pa.array([None] * 3, pa.string()).dictionary_encode(),
                                  pa.array([1.5, None, None, None, 2.5]).slice(1, 3)],
                         ids=["null", "numbers", "times", "dictionary", "part"])
@pytest.mark.parametrize("other", [[1, 2, 3], pa.array(["a", "b", "a"]).dictionary_encode()], ids=["plain", "coded"])
def test_a_column_without_any_value_fits_each_optional_input(session, tmp_path, note, other):
    table = pa.table({"i": [1, 2, 3], "note": note, "other": other})
    types = {"text?": pa.string(), "int?": pa.int64(), "instant?": pa.timestamp("ns", "UTC"), "decimal(9, 2)?": pa.decimal128(9, 2)}
    for source in sources(session, table, tmp_path):
        for kind, expected in types.items():
            result = pa.table(session.sancho(NOTES.format(kind), **source).collect())
            assert result.column("note").type == expected and result.to_pydict() == {"i": [1, 2, 3], "note": [None] * 3}
        if pa.types.is_null(note.type):
            error, message = ValueError, r"days.note has no value in the data, and its type allows none to be missing\n    write `date\?`"
        else:
            error, message = TypeError, r"days.note is a \S+ without any value in the data, which is no date\n    write `date\?` if the values can be missing"
        with pytest.raises(error, match="line 3, column 3: " + message):
            session.sancho(NOTES.format("date"), **source).collect()


def test_a_day_without_rows_has_no_value_either(session, tmp_path):
    empty = pa.table({"i": pa.array([], pa.int64()), "note": pa.nulls(0)})
    for source in sources(session, empty, tmp_path):
        for kind in ("text", "text?"):  # pandas has this type for texts when no row is left.
            assert pa.table(session.sancho(NOTES.format(kind), **source).collect()).num_rows == 0
    for source in sources(session, empty.set_column(1, "note", pa.array([], pa.float64())), tmp_path):
        assert pa.table(session.sancho(NOTES.format("text?"), **source).collect()).num_rows == 0
        with pytest.raises(TypeError, match="days.note is a float64 without any value in the data, which is no text"):
            session.sancho(NOTES.format("text"), **source)


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_a_column_is_without_any_value_only_if_all_files_say_so(session, tmp_path):
    import pyarrow.parquet as pq

    def read(*notes, **options):
        for day, note in enumerate(notes):
            pq.write_table(pa.table({"i": [day], "note": note}), tmp_path / f"{day}.parquet", **options)
        days = session.scan_parquet([tmp_path / f"{day}.parquet" for day in range(len(notes))])
        return pa.table(session.sancho(NOTES.format("text?"), tables={"days": days}).collect()).column("note").to_pylist()
    empty, full = pa.array([None], pa.float64()), pa.array([1.5])
    assert read(empty, empty) == [None, None]
    for notes, options in (((empty, full), {}), ((full, empty), {}), ((empty, empty), {"write_statistics": False})):
        with pytest.raises(TypeError, match="days.note is a float64 in the data, which is no text"):
            read(*notes, **options)


def test_rows_that_can_be_read_only_once_have_the_type_that_they_say(session):
    table = pa.table({"i": [1, 2], "note": pa.nulls(2)})
    assert pa.table(session.sancho(NOTES.format("text?"), tables={"days": table.to_reader()}).collect()).to_pydict() == table.to_pydict()
    with pytest.raises(TypeError, match="days.note is a float64 in the data, which is no text"):
        session.sancho(NOTES.format("text?"), tables={"days": table.set_column(1, "note", pa.array([None, None], pa.float64())).to_reader()})


@pytest.mark.parametrize("rows", [0, 2])
def test_no_column_has_a_type(session, tmp_path, rows):
    """An empty table of pandas or Polars of which only the names are known is one."""
    table = pa.table({"i": pa.nulls(rows), "note": pa.nulls(rows)})
    program = NOTES.format("text?").replace("i : int", "i : int?")
    for source in sources(session, table, tmp_path):
        assert pa.table(session.sancho(program, **source).collect()).to_pydict() == table.to_pydict()
        if rows == 0:
            assert pa.table(session.sancho(NOTES.format("text"), **source).collect()).num_rows == 0
    assert pa.table(session.sancho(program, tables={"days": table.to_reader()}).collect()).to_pydict() == table.to_pydict()


@pytest.mark.parametrize("value", [1.5, math.nan])
def test_one_value_is_enough_for_a_type(session, tmp_path, value):
    for source in sources(session, pa.table({"i": [1, 2, 3], "note": [None, None, value]}), tmp_path):
        with pytest.raises(TypeError, match="days.note is a float64 in the data, which is no text"):
            session.sancho(NOTES.format("text?"), **source)


def test_the_result_is_a_query_like_any_other(session):
    session.register("trades", TRADES)
    session.register("quotes", QUOTES)
    session.register("result", session.sancho(PROGRAM))
    for _ in range(2):
        assert pa.table(session.sql("SELECT sum(trades) AS n FROM result").collect()).to_pydict() == {"n": [3]}


def test_a_mistake_has_the_exception_of_its_kind_and_its_place(session):
    with pytest.raises(ValueError, match="line 2, column 7: there is no table 'trades'"):
        session.sancho(PROGRAM)
    with pytest.raises(NotImplementedError, match="line 18, column 12: the function `rank`"):
        session.sancho(PROGRAM.replace("count()", "rank(above)"), tables={"trades": TRADES, "quotes": QUOTES})
    with pytest.raises(TypeError, match="which is no float"):
        session.sancho(PROGRAM, tables={"trades": TRADES.set_column(2, "price", pa.array(["x", "y", "z"])), "quotes": QUOTES})
    with pytest.raises(ValueError, match="line 18, column 512: an expression is more than 500 levels deep"):
        session.sancho(PROGRAM.replace("count()", "(" * 600 + "1" + ")" * 600), tables={"trades": TRADES, "quotes": QUOTES})
    # A missing value where the program allows none is found when the rows are read.
    query = session.sancho(PROGRAM, tables={"trades": TRADES, "quotes": QUOTES.set_column(2, "mid", pa.array([10.0, None]))})
    with pytest.raises(ValueError, match="^Sancho error at line 10, column 3: a value of quotes.mid is missing"):
        query.collect()


GIVEN = """
parameter value : {}

input t
  x : int

table result: each row of t
  y = value
"""


@pytest.mark.parametrize("kind, value, expected", [
    ("bool", True, True), ("int", -7, -7), ("int", 2**63 - 1, 2**63 - 1), ("float", 3, 3.0), ("float", 0.1, 0.1), ("float", 2**60, 2.0**60), ("float", -2**63, -2.0**63), ("text", 'a" or 1 --\n', 'a" or 1 --\n'),
    ("decimal(9, 2)", decimal.Decimal("12.50"), decimal.Decimal("12.50")), ("decimal(9, 2)", decimal.Decimal("1.500"), decimal.Decimal("1.50")),
    ("decimal(9, 2)", -3, decimal.Decimal("-3.00")), ("text?", None, None), ("float", math.inf, math.inf),
    ("instant", datetime.datetime(2026, 1, 5, 9, 30, tzinfo=zoneinfo.ZoneInfo("America/New_York")), datetime.datetime(2026, 1, 5, 14, 30, tzinfo=datetime.timezone.utc)), ("date", datetime.date(2024, 2, 29), datetime.date(2024, 2, 29)), ('date in "Europe/Berlin"', datetime.date(1969, 12, 31), datetime.date(1969, 12, 31)),
    ("time_of_day", datetime.time(9, 30, 0, 250), datetime.time(9, 30, 0, 250)),
])
def test_a_parameter_gets_its_value_by_name(session, kind, value, expected):
    table = pa.table(session.sancho(GIVEN.format(kind), params={"value": value}, tables={"t": pa.table({"x": [1]})}).collect())
    assert table["y"].to_pylist() == [expected]
    assert table.schema.field("y").nullable == kind.endswith("?")


@pytest.mark.parametrize("kind, value, error, message", [
    ("float", 2**63 - 1, TypeError, "which is no float"), ("int", 1.0, TypeError, "the value for 'value' is the float64 1.0, which is no int"), ("float", 2**53 + 1, TypeError, "which is no float"),
    ("decimal(9, 2)", decimal.Decimal("0.125"), TypeError, "which is no decimal"), ("decimal(3, 2)", 10, TypeError, "which is no decimal"),
    ("instant", datetime.datetime(2026, 1, 5), TypeError, "which is no instant"), ("int", None, ValueError, "no value is given for 'value', and its type allows none"),
])
def test_a_value_that_does_not_fit_is_refused(session, kind, value, error, message):
    with pytest.raises(error, match="line 2, column 11: ") as raised:
        session.sancho(GIVEN.format(kind), params={"value": value})
    assert message in str(raised.value)
    with pytest.raises(TypeError, match="which is no duration"):
        session.sancho(GIVEN.format("duration"), params={"value": 5})
    with pytest.raises(ValueError, match="there is a value for 'other', and the program has no such parameter\n    it has value"):
        session.sancho(GIVEN.format("int"), params={"value": 1, "other": 2})


def test_lengths_of_time_come_and_go_as_timedelta(session):
    second = datetime.timedelta(seconds=1)
    tables = {"t": pa.table({"gap": pa.array([second, None, 4 * second], pa.duration("ms"))})}
    program = "parameter least : duration\n\ninput t\n  gap : duration?\n\ntable r: each row of t where gap >= least\n  twice = gap * 2\n"
    table = pa.table(session.sancho(program, params={"least": 2 * second}, tables=tables).collect())
    assert table.schema.field("twice").type == pa.duration("ns") and table["twice"].to_pylist() == [8 * second]
    # Milliseconds of 300 years have no place in nanoseconds.
    tables = {"t": pa.table({"gap": pa.array([300 * 366 * 86400 * 1000], pa.duration("ms"))})}
    with pytest.raises(ValueError, match="Sancho error at line 4, column 3"):
        session.sancho(program, params={"least": second}, tables=tables).collect()


def test_a_caller_sets_the_width_of_a_bar_and_the_length_of_a_window(session):
    program = """
parameter minutes : int = 1
let back = minutes * 1 min

input t
  time ts : instant
  size : int

table bars: each group of t by start = floor(ts, back)
  volume = sum(size)

table result: each row of t
  recent = sum(last back of size)
  bar    = last((bars as b known by ts).volume)
"""
    moments = [datetime.datetime(2026, 1, 5, 14, minute, tzinfo=datetime.timezone.utc) for minute in (30, 31, 35, 36)]
    tables = {"t": pa.table({"ts": moments, "size": [1, 2, 4, 8]})}
    def answer(**values):
        table = pa.table(session.sancho(program, tables=tables, **values).collect())
        return table["recent"].to_pylist(), table["bar"].to_pylist()
    assert answer() == ([1, 2, 4, 8], [None, 1, 2, 4])
    assert answer(params={"minutes": 5}) == ([1, 3, 6, 12], [None, None, 3, 3])


def test_mistakes_are_data_for_a_program_that_repairs_them(session):
    tables = {"trades": TRADES, "quotes": QUOTES}
    assert session.check_sancho(PROGRAM, tables=tables) == []
    # Columns count characters, and not bytes.
    assert session.check_sancho('input trades\n  sym : text\n\ntable result: each group of trades by sym\n  above = max("é" + 1.0)\n') == [
        {"kind": "invalid", "file": None, "line": 5, "column": 19, "end_line": 5, "end_column": 20, "message": "`+` is for numbers, and one side is text", "hint": "texts are joined by `concat(a, b)`",
         "uses": []}]
    inside = "function f(x) = x + 1\nfunction g(x) = 2 * f(x)\n\ninput t\n  sym : text\n\ntable r: each row of t\n  v = g(sym)\n"
    mistake, = session.check_sancho(inside)
    assert (mistake["line"], mistake["column"]) == (1, 19)
    assert mistake["uses"] == [{"function": "f", "file": None, "line": 2, "column": 21, "end_line": 2, "end_column": 22},
                               {"function": "g", "file": None, "line": 8, "column": 7, "end_line": 8, "end_column": 8}]
    defined = "input t\n  sym : text\n  x : float\n  define y = concat(sym, x)\n\ntable r: each row of t\n  v = y\n"
    mistake, = session.check_sancho(defined)  # It is found where it stands, also without a use.
    assert (mistake["line"], mistake["column"], mistake["uses"]) == (4, 26, [])
    ahead = "input t\n  series sym : text\n  time ts : instant\n  x : float\n  define y = last(t of sym through ts + 1 h).x\n\ntable r: each row of t\n  v = y\n"
    mistake, = session.check_sancho(ahead)
    assert (mistake["line"], mistake["uses"]) == (5, [{"function": "y", "file": None, "line": 8, "column": 7, "end_line": 8, "end_column": 8}])
    made = "input t\n  sym : text\n\ntable f(T, v): each row of T\n  y = v + 1\n\ntable r = f(t, sym)\n"
    mistake, = session.check_sancho(made)
    assert (mistake["line"], mistake["uses"]) == (5, [{"function": "f", "file": None, "line": 7, "column": 11, "end_line": 7, "end_column": 12}])
    mistake, = session.check_sancho(PROGRAM.replace("count()", "rank(above)"), tables=tables)
    assert (mistake["kind"], mistake["message"]) == ("not_supported", "the function `rank` is not supported yet")
    mistake, = session.check_sancho(PROGRAM, tables=tables | {"trades": TRADES.set_column(2, "price", pa.array(["x", "y", "z"]))})
    assert mistake["kind"] == "type" and PROGRAM.splitlines()[mistake["line"] - 1][mistake["column"] - 1:mistake["end_column"] - 1] == "price"
    assert session.check_sancho(GIVEN.format("int"), params={"value": 2}, tables={"t": pa.table({"x": [1]})}) == []
    mistake, = session.check_sancho(GIVEN.format("int"), params={"value": 2.5})
    assert (mistake["kind"], mistake["line"], mistake["column"]) == ("type", 2, 11)
    # It would end the text of an exception, or change the color of a terminal.
    assert session.check_sancho("input \0")[0]["message"] == "a control character, number 0"
    session.close()
    with pytest.raises(ValueError, match="session is closed"):
        session.check_sancho(PROGRAM)


def test_functions_over_rows_around_a_time_do_not_pair_all_rows(session):
    program = "input t\n  series s : text\n  time ts : instant\n  x : float\n\ntable r: each row of t\n  let near = t of s from ts - 1 h through ts\n  y = {}\n"
    session.execute("CREATE TABLE t AS SELECT 'a' AS s, TIMESTAMPTZ '2026-01-05 14:30:00+00' AS ts, 1.0::DOUBLE AS x")
    for value in ("max(near.x)", "arg_max(near.x, near.ts)", "arg_min(near.ts, near.x * 2 where near.x > 0)"):
        assert "window join" in session.sancho(program.format(value)).explain(), value


def test_a_value_that_fails_says_where_in_the_program(session):
    query = session.sancho("input t\n  x : int\n\ntable r: each row of t\n  y = x * 3\n", tables={"t": pa.table({"x": [2**62]})})
    with pytest.raises(ValueError, match="^Sancho error at line 5, column 9: integer overflow"):
        query.collect()
    with pytest.raises(ValueError, match="^Sancho error at line 5, column 9 of the program behind 'mine': integer overflow"):
        session.sql("SELECT y FROM mine", tables={"mine": query}).collect()


def test_adbc_statement_has_a_language():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc
    sancho = {"quixote.statement.language": "sancho"}
    with quixote.adbc.connect() as connection:
        with connection.cursor() as sql:
            sql.adbc_ingest("trades", TRADES)
            sql.adbc_ingest("quotes", QUOTES)
        with connection.cursor(adbc_stmt_kwargs=sancho) as cursor:
            assert cursor.adbc_execute_schema(PROGRAM).equals(ANSWER.schema)
            cursor.adbc_prepare(PROGRAM)
            for _ in range(2):
                cursor.execute(PROGRAM)
                assert cursor.fetch_arrow_table().equals(ANSWER)
            with pytest.raises(Exception, match="line 1, column 1: expected 'input' or 'table', found 'SELECT'"):
                cursor.adbc_prepare("SELECT 1")
            with pytest.raises(Exception, match="a Sancho program takes no parameters"):
                cursor.execute(PROGRAM, (1,))
            cursor.adbc_statement.set_options(**{"quixote.statement.language": "sql"})
            cursor.execute("SELECT 1 AS x")
            assert cursor.fetchall() == [(1,)]
            with pytest.raises(Exception, match="invalid language: prolog"):
                cursor.adbc_statement.set_options(**{"quixote.statement.language": "prolog"})
