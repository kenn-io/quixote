"""Sancho from Python and through ADBC. What a program answers is tested in tests/sancho."""
import datetime
import os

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


def test_the_result_is_a_query_like_any_other(session):
    session.register("trades", TRADES)
    session.register("quotes", QUOTES)
    session.register("result", session.sancho(PROGRAM))
    for _ in range(2):
        assert pa.table(session.sql("SELECT sum(trades) AS n FROM result").collect()).to_pydict() == {"n": [3]}


def test_a_mistake_has_the_exception_of_its_kind_and_its_place(session):
    with pytest.raises(ValueError, match="line 2, column 7: there is no table 'trades'"):
        session.sancho(PROGRAM)
    with pytest.raises(NotImplementedError, match="line 18, column 12: the function `mean`"):
        session.sancho(PROGRAM.replace("count()", "mean(above)"), tables={"trades": TRADES, "quotes": QUOTES})
    with pytest.raises(TypeError, match="which is no float"):
        session.sancho(PROGRAM, tables={"trades": TRADES.set_column(2, "price", pa.array(["x", "y", "z"])), "quotes": QUOTES})
    with pytest.raises(ValueError, match="line 18, column 512: more than 500 brackets inside of one another"):
        session.sancho(PROGRAM.replace("count()", "(" * 600 + "1" + ")" * 600), tables={"trades": TRADES, "quotes": QUOTES})
    # A missing value where the program allows none is found when the rows are read.
    query = session.sancho(PROGRAM, tables={"trades": TRADES, "quotes": QUOTES.set_column(2, "mid", pa.array([10.0, None]))})
    with pytest.raises(ValueError, match="line 10, column 3: a value of quotes.mid is missing"):
        query.collect()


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
