# SPDX-License-Identifier: MIT
"""x IN l, x = ANY(l), x < ALL(l), list_position and other searches in lists, compared with DuckDB."""

import datetime

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

LONG = 2**64 - 1
T = pa.table(
    {
        "id": pa.array(range(7), pa.int32()),
        "i": pa.array([0, 1, 2, 5, None, 3, 9], pa.int32()),
        "l": pa.array([[0], [3, 1, 2], [None, 2], [None], [1, None], [], None], pa.list_(pa.int32())),
        "large": pa.array([["x"], ["a", "b", ""], [None, "b"], [None], ["a"], [], None], pa.large_list(pa.string())),
        "s": pa.array(["x", "b", "a", "", None, "b", "b"]),
        "u": pa.array([[0], [LONG, 1], [None, LONG], [None], [2**63], [], None], pa.list_(pa.uint64())),
        "f": pa.array([[0.0], [1.5, float("nan")], [None, -1.0], [None], [2.0], [], None], pa.list_(pa.float64())),
        "d": pa.array([[datetime.date(2024, 1, k + 1), None][: k % 3] for k in range(7)], pa.list_(pa.date32())),
        "ll": pa.array([[[1]], [[1, 2], [3]], [None, [2]], [[]], [[1, None]], [], None], pa.list_(pa.list_(pa.int32()))),
        "m": pa.array([[("k", 1), ("j", 2)], [], None, [("z", 3)], [], [], []], pa.map_(pa.string(), pa.int32())),
    }
).slice(1)  # so that nothing starts at the front of its buffer


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("t", T)
        yield con


def expect_duckdb(session, duck, query):
    ours, theirs = pa.table(session.sql(query).collect()), duck.sql(query).to_arrow_table()
    ours.validate(full=True)
    assert ours.to_pylist() == theirs.to_pylist(), query


@pytest.mark.parametrize("op", ["=", "<>", "<", "<=", ">", ">="])
@pytest.mark.parametrize(
    ("value", "lists"),
    [
        # Stored lists, others that a query makes, constants, and none.
        ("i", ["l", "l[2:]", "[i, 2, NULL]", "coalesce(l, [i])", "[1, 5]", "[]", "NULL", "CASE WHEN id > 2 THEN l END"]),
        ("2", ["l", "u", "f", "[1, 2]", "[NULL]"]),
        ("1.5", ["l", "f", "u"]),
        ("NULL", ["l", "[]", "[1]"]),
        ("18446744073709551615", ["u", "l"]),
        ("'nan'::DOUBLE", ["f"]),
        ("s", ["large", "large[1:1]", "['a', 'b']", "string_split(s || ',b', ',')"]),
        ("'b'", ["large"]),
        ("'2024-01-02'", ["d"]),
        ("TIMESTAMP '2024-01-02 00:00:00'", ["d"]),
        ("[1, 2]", ["ll"]),
        ("l", ["ll", "[l, [0]]"]),
    ],
)
def test_any_and_all(session, duck, value, lists, op):
    items = ", ".join(f"{value} {op} {which}({one}) AS x{k}_{which}" for k, one in enumerate(lists) for which in ("ANY", "ALL"))
    expect_duckdb(session, duck, f"SELECT id, {items} FROM t ORDER BY id")
    expect_duckdb(session, duck, f"SELECT id FROM t WHERE {value} {op} SOME({lists[0]}) ORDER BY id")


@pytest.mark.parametrize(
    "value",
    [
        "i IN l", "i NOT IN l", "i IN [1, 2]", "i NOT IN [1, 2]", "i IN [1, NULL]", "i NOT IN [1, NULL]", "NULL IN l", "i IN l[1:2]", "s IN large", "1.5 IN f", "2.5 IN l", "'2024-01-03' IN d",
        "i IN [i, 2]", "NOT i IN l", "i IN l AND id > 2", "s || '' IN string_split('a,b', ',')", "[1, 2] IN ll", "[2.0] IN ll", "i IN NULL",
        "array_has(l, i)", "list_has(large, 'b')", "list_contains(ll, [3])", "list_contains(ll, [1.5])", "list_contains([{'a': 1, 'b': NULL}], {'a': 1.0, 'b': NULL})", "list_contains(NULL, 1)",
        "list_position(l, i)", "list_indexof(l, 2)", "array_position(large, 'b')", "array_indexof(l, NULL)", "list_position(l, NULL)", "list_position([1, 2, 2], 2)", "list_position([], 1)",
        "list_position([NULL], 'a')", "list_position(l[2:], 2)", "list_position(l, 2.0)", "list_position(l, 2.5)", "list_position(l, i + 0.0)", "list_position(ll, [3])", "list_position(NULL, 1)",
        "list_position(u, 18446744073709551615)", "list_position(CASE WHEN id < 4 THEN l END, CASE WHEN id <> 1 THEN i END)",
        "cardinality(l)", "cardinality(m)", "cardinality([1, NULL])", "cardinality([])", "cardinality(NULL)", "len(l)",
    ],
)
def test_searches(session, duck, value):
    expect_duckdb(session, duck, f"SELECT id, {value} AS x FROM t ORDER BY id")


@pytest.mark.parametrize(
    "items",
    ["[1, '1.5']", "[1, 2.5]", "[1, NULL, '2.4']", "[2, '2']", "[1e0, 9007199254740993]", "[-1, 18446744073709551615]", "[1.50, 2]", "[1 + 1, 5]"],
)
def test_constants_become_elements_first(session, duck, items):
    """[1, '1.5'] is a list of the integers 1 and 2."""
    for value in ("1", "2", "1.5", "2.5", "i", "i + 0.5", "i::DOUBLE", "9007199254740992", "i::DECIMAL(9, 2)"):
        found = f"{value} IN {items} AS a, {value} = ANY({items}) AS b, {value} <> ALL({items}) AS c, list_position({items}, {value}) AS d"
        expect_duckdb(session, duck, f"SELECT id, {found} FROM t ORDER BY id")


@pytest.mark.parametrize(
    ("value", "constant", "column"),
    [
        ("1", "['01', '2024-01-02']", "t"),
        ("1.5", "[1, '1.5']", "n"),
        ("DATE '2024-01-02'", "['01', '2024-01-02']", "t"),
        ("'2024-01-02'", "[DATE '2024-01-02']", "d"),
        ("TIMESTAMP '2024-01-02 00:00:01'", "[DATE '2024-01-02']", "d"),
    ],
)
def test_a_constant_list_answers_like_a_stored_one(value, constant, column):
    days = pa.array([[datetime.date(2024, 1, 2)]], pa.list_(pa.date32()))
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("c", pa.table({"n": [[1, 2]], "t": [["01", "2024-01-02"]], "d": days}))
        query = f"SELECT {value} IN {constant} AS a, {value} IN {column} AS b, list_contains({constant}, {value}) AS c FROM c"
        row = pa.table(session.sql(query).collect()).to_pylist()[0]
    assert row["a"] == row["b"] == row["c"]


@pytest.mark.parametrize(
    ("kind", "values", "items"),
    [
        # Each of these has a value that is equal to a constant only after one of them is rounded.
        ("DOUBLE", "9007199254740992, 9007199254740994, 1", "[9007199254740993]"),
        ("DOUBLE", "9007199254740992, 9007199254740994, 2", "[9007199254740994, 2]"),
        ("DOUBLE", "18446744073709551616, 3", "[18446744073709551615, 3]"),
        ("DOUBLE", "0.1, 0.5, 123456789012345680", "[0.1, 0.5, 123456789012345678.5]"),
        ("FLOAT", "16777216, 16777218, 0.3", "[16777217, 16777218]"),
        ("FLOAT", "0.1, 0.3, 0.5", "[0.3, 0.5]"),
        ("BIGINT", "9007199254740992, 9007199254740993, 1", "[9007199254740992e0]"),
        ("DECIMAL(38,2)", "9007199254740993, 0.3", "[9007199254740992e0, 0.3e0]"),
    ],
)
def test_numbers_that_are_only_nearly_equal(kind, values, items):
    """A list of constants, the same list in a column and a slice of it give the same answers."""
    with make_runtime(cpu_threads=1, io_threads=1) as runtime, qe.Session(runtime) as session:
        rows = " UNION ALL ".join(f"SELECT {value}::{kind} AS v" for value in values.split(", "))
        session.register("v", pa.table(session.sql(f"SELECT v, {items} AS l FROM ({rows}) r").collect()))
        for form in ("v IN {}", "list_contains({}, v)", "v = ANY({})", "v <> ALL({})", "list_position({}, v)"):
            answers = [pa.table(session.sql(f"SELECT {form.format(l)} AS x FROM v ORDER BY v").collect()).to_pylist() for l in (items, "l", f"{items}[1:]")]
            assert answers[0] == answers[1] == answers[2], form


def test_decimals_of_any_scale(session, duck):
    big = "99999999999999999999999999999999999999"
    for items, value in [
        ("[1::DECIMAL(38,0)]", "1::DECIMAL(38,1)"),
        ("[(i + 0.5)::DECIMAL(38,20), NULL]", "(i + 0.50)::DECIMAL(12,2)"),
        ("[i::DECIMAL(9,2), 2]", "i::DECIMAL(38,0)"),
        ("[[1.5]]", "[1.50::DECIMAL(5,2)]"),
    ]:
        found = f"list_position({items}, {value}) AS a, list_contains({items}, {value}) AS b, {value} IN {items} AS c, {value} = ANY({items}) AS d"
        expect_duckdb(session, duck, f"SELECT id, {found}, {value} < ANY({items}) AS e, {value} >= ALL({items}) AS f FROM t ORDER BY id")
    # These have no common type in 38 digits. DuckDB rounds 1.5 to 2 and finds it at place 1, and cannot compare the others.
    query = f"""SELECT list_position([1.5::DECIMAL(38,1), 2], 2::DECIMAL(38,0)) AS a, list_position([{big}::DECIMAL(38,0)], 0.1::DECIMAL(38,30)) AS b,
      0.1::DECIMAL(38,30) < ALL([{big}::DECIMAL(38,0)]) AS c, 2::DECIMAL(38,0) = ANY([1.5::DECIMAL(38,1)]) AS d, list_contains([1.5::DECIMAL(38,1)], 2::DECIMAL(38,0)) AS e"""
    assert pa.table(session.sql(query).collect()).to_pylist() == [{"a": 2, "b": None, "c": True, "d": False, "e": False}]


def test_types(session):
    result = pa.table(session.sql("SELECT list_position(l, i) AS a, i = ANY(l) AS b, len(l) AS c FROM t").collect())
    assert result.schema.types == [pa.int64(), pa.bool_(), pa.int64()]


def test_in_other_clauses(session, duck):
    for query in (
        "SELECT a.id, b.id AS o FROM t a JOIN t b ON a.i = ANY(b.l) ORDER BY 1, 2",
        "SELECT i = ANY(l) AS x, count(*) AS n FROM t GROUP BY x ORDER BY x",
        "SELECT id FROM t WHERE i IN [1, 2, 3] AND i <> ALL([2]) ORDER BY id",
        "SELECT id, (SELECT max(u.i) FROM t u WHERE u.i = ANY([t.i, 1])) AS x FROM t ORDER BY id",
        "SELECT sum(CASE WHEN 2 = ANY(l) THEN 1 END) AS n FROM t",
        "SELECT id, i = ANY(SELECT unnest_free.i FROM t unnest_free) AS x FROM t ORDER BY id",
    ):
        expect_duckdb(session, duck, query)


def test_a_list_of_constants_takes_the_way_of_in(session):
    # So a filter can use it, for example to leave out row groups of a file.
    plan = lambda condition: session.sql(f"SELECT id FROM t WHERE {condition}").explain()
    assert plan("i = ANY([1, 2])") == plan("i IN [1, 2]") == plan("i IN (1, 2)")
    assert plan("i <> ALL([1, 2])") == plan("i NOT IN (1, 2)")


@pytest.mark.parametrize("function", ["len", "list_length", "array_length", "cardinality"])
def test_the_length_of_a_null_without_a_type(session, function):
    query = f"SELECT {function}(NULL) AS a, {function}(CASE WHEN id > 2 THEN NULL END) AS b, {function}(CASE WHEN 1 // (id - 3) = 1 THEN NULL END) AS c FROM t WHERE id "
    result = pa.table(session.sql(query + "= 4").collect())
    assert result.schema.types == [pa.int64()] * 3 and result.to_pylist() == [{"a": None, "b": None, "c": None}]
    # The condition is computed, although the result is NULL anyway.
    with pytest.raises(ValueError, match="division"):
        session.sql(query + "< 5").collect()


def test_errors_hide_behind_what_decides(session):
    """An error in the value counts only where a list has elements."""
    query = "SELECT id, (10 // (id - id)) = ANY(l) AS a, list_position(l, 10 // (id - id)) AS p FROM t WHERE id IN (5, 6) ORDER BY id"
    assert pa.table(session.sql(query).collect()).to_pylist() == [{"id": 5, "a": False, "p": None}, {"id": 6, "a": False, "p": None}]
    for value in ("(1 // (id - id)) = ANY(l)", "list_position(l, 1 // (id - id))", "1 < ALL([1 // (id - id)])", "i IN [1 // (id - id)]"):
        with pytest.raises(ValueError, match="division"):
            session.sql(f"SELECT {value} FROM t WHERE id = 1").collect()


@pytest.mark.parametrize(
    ("value", "error", "message"),
    [
        ("i IN id", TypeError, "IN requires values in parentheses, a subquery or a list, got int32"), ("i = ANY(id)", TypeError, "require a subquery or a list, got int32"),
        ("i = ANY(large)", TypeError, "incompatible SQL types"), ("i < ALL(['a', s])", TypeError, "incompatible SQL types"), ("list_position(i, 1)", TypeError, "list_position requires a list"),
        ("cardinality(s)", TypeError, "cardinality requires a list or map"), ("list_position(l)", ValueError, "requires 2 arguments"), ("i = ANY()", ValueError, "unexpected"),
        ("i = ANY(l, l)", ValueError, "take a subquery or one list"),
    ],
)
def test_errors(session, value, error, message):
    with pytest.raises(error, match=message):
        session.sql(f"SELECT {value} FROM t").collect()


def test_parameters():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE p (a INTEGER, l SMALLINT[])")
        assert cur.adbc_prepare("SELECT ? = ANY(l) FROM p").types == [pa.int16()]
        assert cur.adbc_prepare("SELECT a = ANY([?, ?]) FROM p").types == [pa.int32(), pa.int32()]
        # The type that a parameter is said to have is one that the function takes.
        for call in ("cardinality(?)", "len(?)", "array_length(?)", "list_position(?, 1)", "list_contains(?, 1)", "1 IN ?"):
            cur.execute(f"SELECT {call}", (None,))
            assert cur.fetchall() == [(None,)], call
        cur.execute("SELECT len(?)", ("abc",))
        assert cur.fetchall() == [(3,)]
        cur.execute("INSERT INTO p VALUES (1, [1, 2]), (2, [])")
        cur.execute("SELECT a FROM p WHERE a = ANY([?, ?]) AND ? = ANY(l)", (1, 7, 2))
        assert cur.fetchall() == [(1,)]
