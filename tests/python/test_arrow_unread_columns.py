# SPDX-License-Identifier: MIT
"""Arrow data can have columns of a type that Quixote cannot read. Only a query that needs one fails, and says which.
How SQL treats such a column everywhere is tested with Parquet files, in tests/native/parquet_unread_columns_test.cc."""

import pytest

import quixote as qe

pa = pytest.importorskip("pyarrow")

# Calendar intervals, whose months have no fixed length.
GAP = pa.month_day_nano_interval()
DAY = pa.MonthDayNano([0, 1, 0])
UNREAD = {
    "interval": (pa.array([DAY, DAY, None], GAP), "interval_month_day_nano"),
    "null": (pa.nulls(3), "null"),
    "decimal256": (pa.array([1, 2, 3], pa.decimal256(50, 0)), "decimal256(50, 0)"),
    "json": (pa.array(["1", "2", "3"], pa.json_()), "arrow.json"),
    "uuid": (pa.array([b"0" * 16] * 3, pa.uuid()), "arrow.uuid"),
    "struct": (pa.array([{"a": 1, "b": DAY}] * 3, pa.struct([("a", pa.int64()), ("b", GAP)])), "interval_month_day_nano"),
    "list": (pa.array([[DAY], [], None], pa.list_(GAP)), "interval_month_day_nano"),
    "deep": (pa.array([[{"a": [DAY]}], [], None], pa.list_(pa.struct([("a", pa.list_(GAP))]))), "interval_month_day_nano"),
    "list of a fixed size": (pa.array([[DAY], [DAY], None], pa.list_(GAP, 1)), "interval_month_day_nano"),
    "dictionary": (pa.DictionaryArray.from_arrays([0, 0, 0], pa.array([DAY], GAP)), "interval_month_day_nano"),
}


@pytest.fixture
def session():
    with qe.Session(qe.Runtime(cpu_threads=2)) as session:
        yield session


def table(x):
    # The strings are dictionaries, which the import converts, on both sides of the column.
    texts = pa.array(["a", "b", None]).dictionary_encode()
    return pa.table({"i": [1, 2, 3], "s": texts, "x": x, "t": texts, "n": [1.5, None, 2.5]})


# SQL finds `local` as a variable of its caller.
def rows(session, sql, local=None, **options):
    return pa.table(session.sql(sql, **options).collect()).to_pylist()


# All ways in which SQL gets Arrow data: with a name of the session, with the call, and as such a variable.
def sources(session, data):
    session.register("registered", data)
    yield "registered", {}
    yield "given", {"tables": {"given": data}}
    yield "local", {"local": data, "python_tables": True}


@pytest.mark.parametrize("name", UNREAD)
def test_only_a_query_that_needs_the_column_fails(session, name):
    x, shown = UNREAD[name]
    for source, options in sources(session, table(x)):
        assert rows(session, f"SELECT t, i, n FROM {source} WHERE s = 'b'", **options) == [{"t": "b", "i": 2, "n": None}]
        assert rows(session, f"SELECT count(*) AS c, sum(n) AS n FROM {source}", **options) == [{"c": 3, "n": 4.0}]
        assert rows(session, f"SELECT * EXCLUDE (x, s, n) FROM {source} ORDER BY i DESC LIMIT 1", **options) == [{"i": 3, "t": None}]
        for query in (f"SELECT x FROM {source}", f"SELECT * FROM {source}", f"SELECT i FROM {source} WHERE X IS NULL"):
            with pytest.raises(NotImplementedError) as error:
                rows(session, query, **options)
            assert "cannot read the Arrow column 'x'" in str(error.value) and shown in str(error.value)


def test_nested_types_are_named_as_a_whole(session):
    session.register("t", table(UNREAD["struct"][0]))
    with pytest.raises(NotImplementedError, match=r"column 'x' of type struct<a: int64, b: interval_month_day_nano>: the type interval_month_day_nano is not supported"):
        session.sql("SELECT x.a FROM t")


@pytest.mark.parametrize("make", [lambda t: t, lambda t: t.to_batches()[0], lambda t: t.to_reader(), lambda t: t.slice(1)],
                         ids=["table", "batch", "stream", "slice"])
def test_every_producer_of_arrow_data(session, make):
    session.register("t", make(table(UNREAD["interval"][0])))
    for _ in range(2):
        assert rows(session, "SELECT t, i FROM t WHERE i = 2") == [{"t": "b", "i": 2}]
    with pytest.raises(NotImplementedError, match="cannot read the Arrow column 'x'"):
        session.sql("SELECT max(x) FROM t")


def test_a_polars_frame(session):
    pl = pytest.importorskip("polars")
    frame = pl.DataFrame({"i": [1, 2], "x": [None, None], "s": ["a", "b"]})
    session.register("t", frame)
    for source in ("t", "local"):
        assert rows(session, f"SELECT s FROM {source} WHERE i = 2", frame, python_tables=True) == [{"s": "b"}]
        with pytest.raises(NotImplementedError, match="cannot read the Arrow column 'x'"):
            rows(session, f"SELECT * FROM {source}", frame, python_tables=True)


def test_the_table_keeps_the_column(session):
    session.register("t", table(UNREAD["interval"][0]), primary_key=["i"])
    described = {row["column_name"]: row["column_type"] for row in rows(session, "DESCRIBE t")}
    assert list(described) == ["i", "s", "x", "t", "n"] and described["x"] == "interval_month_day_nano (cannot be read)"
    # A first look at the table says so, too, and has the others.
    summary = {row[0]: row[1:] for row in session.sql("SELECT column_name, column_type, count, min, null_percentage FROM (SUMMARIZE t)").collect().rows()}
    assert list(summary) == list(described) and summary["x"][0] == described["x"] and summary["x"][2:] == (None, None) and summary["i"][2] is not None
    session.execute("CREATE VIEW v AS SELECT i, n FROM t")
    assert rows(session, "SELECT * FROM v WHERE i = 3") == [{"i": 3, "n": 2.5}]
    # With new rows, the table would lose the column.
    for change in ("INSERT INTO t (i) VALUES (4)", "DELETE FROM t WHERE i = 1", "UPDATE t SET n = 0", "CREATE VIEW w AS SELECT * FROM t"):
        with pytest.raises(NotImplementedError, match="cannot read the Arrow column 'x'"):
            session.execute(change)
    assert rows(session, "SELECT count(*) AS c FROM t") == [{"c": 3}]


def test_a_summary_of_no_columns_has_the_types_of_every_summary(session):
    session.register("nothing", pa.table({}))
    session.register("one", pa.table({"a": [1]}))
    empty = session.sql("SUMMARIZE nothing").collect()
    assert empty.num_rows == 0 and [f.type for f in empty.schema.fields] == [f.type for f in session.sql("SUMMARIZE one").schema.fields]


# An empty table of pandas or Polars of which only the names are known has such columns, and so has one without any value.
@pytest.mark.parametrize("make", [lambda t: t, lambda t: pa.concat_tables([t, t.slice(1)]), lambda t: t.slice(1), lambda t: t.slice(0, 0), lambda t: t.to_batches()[0]],
                         ids=["table", "parts", "slice", "no rows", "batch"])
@pytest.mark.parametrize("name", ["interval", "null"])
def test_a_table_with_no_other_column_has_rows(session, name, make):
    x, shown = UNREAD[name]
    data = make(pa.table({"x": x, "y": x}))
    for source, options in sources(session, data):
        assert rows(session, f"SELECT count(*) AS c FROM {source}", **options) == [{"c": data.num_rows}]
        assert rows(session, f"SELECT 7 AS a FROM {source}", **options) == [{"a": 7}] * data.num_rows
        assert rows(session, f"SELECT k, count(*) AS c FROM (VALUES (1), (2)) AS v(k), {source} GROUP BY k ORDER BY k", **options) == [{"k": k, "c": data.num_rows} for k in (1, 2) if data.num_rows]
        for query in (f"SELECT x FROM {source}", f"SELECT * FROM {source}", f"SELECT count(y) FROM {source}"):
            with pytest.raises(NotImplementedError) as error:
                rows(session, query, **options)
            assert "cannot read the Arrow column" in str(error.value) and shown in str(error.value)


def test_a_stream_and_a_changed_table_with_no_other_column(session):
    data = pa.table({"x": pa.nulls(3)})
    session.register("t", data.to_reader())
    assert rows(session, "SELECT count(*) AS c FROM t") == rows(session, "SELECT count(*) AS c FROM given", tables={"given": data.to_reader()}) == [{"c": 3}]
    for change in ("DELETE FROM t", "UPDATE t SET x = 0", "INSERT INTO t VALUES (1)", "CREATE TABLE w AS SELECT * FROM t"):
        with pytest.raises(NotImplementedError, match="cannot read the Arrow column 'x'"):
            session.execute(change)
    assert rows(session, "SELECT count(*) AS c FROM t") == [{"c": 3}]


def test_a_query_over_the_table_has_its_own_columns(session):
    given = {"tables": {"t": table(UNREAD["interval"][0])}}
    session.register("part", session.sql("SELECT i, s FROM t WHERE i < 3", **given))
    assert rows(session, "SELECT * FROM part ORDER BY i") == [{"i": 1, "s": "a"}, {"i": 2, "s": "b"}]
    with pytest.raises(ValueError, match="unknown column: x"):
        session.sql("SELECT x FROM part")


def test_a_sancho_program_names_the_columns_that_it_reads(session):
    program = "input t\n  i : int\n  n : float?\n\ntable result: each row of t\n  keep all\n"
    session.register("t", table(UNREAD["interval"][0]))
    assert pa.table(session.sancho(program).collect()).to_pydict() == {"i": [1, 2, 3], "n": [1.5, None, 2.5]}
    with pytest.raises(NotImplementedError, match=r"line 4, column 3: cannot read the Arrow column 'x'"):
        session.sancho(program.replace("float?\n", "float?\n  x : int\n"))


def test_adbc_names_the_column():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc
    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        with pytest.raises(Exception, match=r"cannot read the Arrow column 'x': the type interval_month_day_nano is not supported"):
            cursor.adbc_ingest("t", table(UNREAD["interval"][0]))


# Here is no name to wait for, and the column must not be left out without a word.
def test_a_query_of_the_whole_table_fails_at_once(session):
    with pytest.raises(NotImplementedError, match=r"cannot read the Arrow column 'x': the type interval_month_day_nano is not supported. Leave it out"):
        session.from_arrow(table(UNREAD["interval"][0]))
    assert session.tables() == []
