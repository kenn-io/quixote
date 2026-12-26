# SPDX-License-Identifier: MIT
"""l || m, list_concat, list_append and list_prepend, compared with DuckDB."""

import datetime

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

DAY = datetime.date(2024, 1, 2)
T = pa.table(
    {
        "id": pa.array(range(7), pa.int32()),
        "i": pa.array([0, 1, 2, 5, None, 3, 9], pa.int32()),
        "l": pa.array([[0], [3, 1, 2], [None, 2], [], [1, None], None, None], pa.list_(pa.int32())),
        "m": pa.array([[9], [4], None, [], [5, 6, 7], [8], None], pa.list_(pa.int32())),
        "tiny": pa.array([[1], [-5, None], None, [7], [], [0], [2]], pa.list_(pa.int8())),
        "s": pa.array(["x", "b", "a", "", None, "b", "b"]),
        "texts": pa.array([["x"], ["a", "b", ""], [None, "b"], [None], ["a"], [], None], pa.list_(pa.string())),
        "large": pa.array([["x"], [], [None, "a text of some length"], None, ["a"], ["ä"], None], pa.large_list(pa.string())),
        "f": pa.array([[0.0], [1.5, None], None, [None], [2.0], [], None], pa.list_(pa.float64())),
        "b": pa.array([[True], [False, None], None, [None], [True, True], [], None], pa.list_(pa.bool_())),
        "u": pa.array([[0], [2**64 - 1, 1], None, [None], [2**63], [], None], pa.list_(pa.uint64())),
        "d": pa.array([[DAY, None][: k % 3] for k in range(7)], pa.list_(pa.date32())),
        "ll": pa.array([[[1]], [[1, 2], [3]], [None, [2]], [[]], [[1, None]], [], None], pa.list_(pa.list_(pa.int32()))),
        "st": pa.array([[{"a": k, "t": "q" * k}] if k % 3 else None for k in range(7)], pa.list_(pa.struct({"a": pa.int32(), "t": pa.string()}))),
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


@pytest.mark.parametrize(
    ("a", "b"),
    [
        # Stored lists, others that a query makes, constants, and none.
        ("l", "m"),
        ("l", "l"),
        ("l", "[i]"),
        ("[i, 7, NULL]", "m"),
        ("[i]", "[i + 1, i]"),
        ("l[2:]", "coalesce(m, [i])"),
        ("CASE WHEN id > 2 THEN l END", "m"),
        ("l", "[]"),
        ("[]", "texts"),
        ("l", "NULL"),
        ("NULL", "l"),
        ("[NULL]", "d"),
        ("l", "tiny"),
        ("l", "f"),
        ("f", "[2.5]"),
        ("texts", "large"),
        ("texts", "[s, s || '!']"),
        ("string_split(s || ',b', ',')", "texts"),
        ("b", "b"),
        ("u", "u"),
        ("d", "[DATE '2024-05-06']"),
        ("d", "[TIMESTAMP '2024-05-06 07:08:09']"),
        ("ll", "[l]"),
        ("ll", "ll"),
        ("st", "[{'a': i, 't': s}]"),
        ("[l]", "[m, NULL]"),
        ("[1, 2]", "[3]"),
        ("[1]", "[2.5]"),
    ],
)
def test_two_lists(session, duck, a, b):
    joined = f"({a}) || ({b}) AS x, list_concat({a}, {b}) AS y, len(({a}) || ({b})) AS n, (list_cat({b}, {a}))[1] AS z"
    expect_duckdb(session, duck, f"SELECT id, {joined} FROM t ORDER BY id")
    expect_duckdb(session, duck, f"SELECT id, {joined} FROM t WHERE id % 3 = 1 ORDER BY id")


@pytest.mark.parametrize(
    ("lists", "value"),
    [("l", "i"), ("l", "NULL"), ("l", "2.5"), ("[]", "s"), ("NULL", "i"), ("texts", "s"), ("ll", "l"), ("ll", "[]"), ("l[2:]", "i + 1"), ("d", "DATE '2024-05-06'")],
)
def test_one_more_element(session, duck, lists, value):
    after = [f"{fn}({lists}, {value})" for fn in ("list_append", "array_append", "array_push_back")]
    before = [f"list_prepend({value}, {lists})", f"array_prepend({value}, {lists})", f"array_push_front({lists}, {value})"]
    expect_duckdb(session, duck, f"SELECT id, {', '.join(f'{x} AS x{k}' for k, x in enumerate(after + before))} FROM t ORDER BY id")


def test_many_lists(session, duck):
    expect_duckdb(session, duck, "SELECT id, l || m || l || [i] || m AS x, (l || m) || (m || l) AS y, l || (m || (l || m)) AS z FROM t ORDER BY id")
    expect_duckdb(session, duck, "SELECT id, list_concat(l, m, NULL, l) AS x, array_cat(l) AS y, array_concat(l || m, m) AS z, concat(m, NULL, l) AS w FROM t ORDER BY id")
    expect_duckdb(session, duck, "SELECT id, concat(s, NULL, 'x') AS x, concat(NULL, NULL) AS y, s || NULL AS z FROM t ORDER BY id")
    many = " || ".join(["l", "[i]"] * 100)
    expect_duckdb(session, duck, f"SELECT id, {many} AS x FROM t ORDER BY id")


@pytest.mark.parametrize("kind", [pa.int16(), pa.string(), pa.list_(pa.int8())])
def test_long_lists(kind):
    """The elements of one list are copied in blocks of 65,536."""
    block = 1 << 16
    sizes = [0, 5, block - 1, block, block + 1, 2 * block + 3]
    value = {pa.int16(): lambda i: i % 30011, pa.string(): str, pa.list_(pa.int8()): lambda i: [i % 100]}[kind]
    lists = [[None if i % 7 == 3 else value(i + row) for i in range(size)] for row, size in enumerate(sizes)]
    data = pa.table({"id": range(len(sizes)), "l": pa.array(lists, pa.list_(kind))}).slice(1)
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("long", data)
        # A stored list, a slice of it, and one that a CASE makes.
        query = "SELECT l || l[3:] AS a, list_append(CASE WHEN id > 1 THEN l END, l[2]) AS b FROM long ORDER BY id"
        result = pa.table(opened.sql(query).collect())
    result.validate(full=True)
    rows = list(enumerate(lists))[1:]
    assert result.column("a").to_pylist() == [items + items[2:] for _, items in rows]
    assert result.column("b").to_pylist() == [(items if row > 1 else []) + [items[1]] for row, items in rows]


def test_in_other_clauses(session, duck):
    expect_duckdb(session, duck, "SELECT id FROM t WHERE 2 IN l || m OR l || m = [4] ORDER BY l || m, id")
    expect_duckdb(session, duck, "SELECT l || m AS x, count(*) AS n FROM t GROUP BY l || m ORDER BY n DESC, x")
    expect_duckdb(session, duck, "SELECT min(list_append(l, i)) AS a, max(l || m) AS b FROM t")
    expect_duckdb(session, duck, "SELECT id, unnest(l || m) AS x FROM t ORDER BY id, x")
    expect_duckdb(session, duck, "SELECT id, i IN [1] || [2, 3] AS x FROM t ORDER BY id")


def test_lists_without_a_type_take_that_of_what_they_meet(session, duck):
    expect_duckdb(session, duck, "SELECT id, coalesce(d, [] || [NULL]) AS x, CASE WHEN id > 3 THEN list_append([], NULL) ELSE texts END AS y FROM t ORDER BY id")
    expect_duckdb(session, duck, "SELECT ([NULL] || [])::DATE[] AS x, list_concat([], [{'a': NULL}])::STRUCT(a DATE)[] AS y")


def test_types(session):
    # DuckDB forgets the type of `l || NULL`.
    query = "SELECT l || NULL AS a, tiny || l AS b, list_concat(l, f) AS c, list_append(NULL, s) AS d, texts || large AS e, NULL || NULL AS f FROM t"
    result = pa.table(session.sql(query).collect())
    lists = [pa.int32(), pa.int32(), pa.float64(), pa.string(), pa.string()]
    assert [kind.value_type for kind in result.schema.types[:5]] == lists
    assert result.schema.types[5] == pa.string()


INTS, TEXTS = pa.list_(pa.int32()), pa.list_(pa.string())
PARAMETERS = [(f"{name}(?)", [INTS]) for name in ("list_concat", "list_cat", "array_concat", "array_cat")]
PARAMETERS += [("list_concat(?, ?)", [INTS, INTS]), ("list_concat(?, l)", [INTS]), ("list_concat(l, ?)", [INTS]), ("list_concat(?, ?, l)", [INTS, INTS])]
PARAMETERS += [("list_concat(?, ['a'])", [TEXTS]), ("list_concat(?) || ['a']", [TEXTS]), ("list_concat([?], ?)", [pa.int32(), INTS])]
PARAMETERS += [(f"{name}(?, ?)", [INTS, pa.int32()]) for name in ("list_append", "array_append", "array_push_back", "array_push_front")]
PARAMETERS += [(f"{name}(?, ?)", [pa.int32(), INTS]) for name in ("list_prepend", "array_prepend")]
PARAMETERS += [("list_append(l, ?)", [pa.int32()]), ("list_append(?, 'a')", [TEXTS]), ("list_prepend(?, l)", [pa.int32()]), ("list_append([], ?)", [pa.int32()])]
PARAMETERS += [("? || l", [INTS]), ("l || ?", [INTS]), ("? || ['a']", [TEXTS]), ("l || [?]", [pa.int32()]), ("[?] || [?]", [pa.int32()] * 2)]
PARAMETERS += [("concat(?, l)", [INTS]), ("concat(l, ?)", [INTS]), ("concat(?)", [pa.string()]), ("? || ?", [pa.string()] * 2)]


@pytest.mark.parametrize(("call", "types"), PARAMETERS, ids=[call for call, _ in PARAMETERS])
def test_parameters(call, types):
    """Each parameter is said to have a type that the function takes, a NULL can be bound to it, and a wrong type fails."""
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE p (l INTEGER[])")
        cursor.execute("INSERT INTO p VALUES ([1, 2])")
        query = f"SELECT {call} AS x FROM p"
        assert cursor.adbc_prepare(query).types == types
        cursor.execute(query, (None,) * len(types))
        assert len(cursor.fetchall()) == 1
        # Lists cannot be bound yet, which says so itself. Anything else in the place of one is a wrong type.
        values = [7 if kind == pa.int32() else "a" for kind in types]
        if any(pa.types.is_list(kind) for kind in types):
            with pytest.raises(connection.ProgrammingError, match="joins lists only with lists"):
                cursor.execute(query, values)
            with pytest.raises(connection.NotSupportedError, match="unsupported parameter type: list"):
                cursor.execute(query, ([1],) * len(types))
        else:
            cursor.execute(query, values)
            assert len(cursor.fetchall()) == 1
        if types == [pa.int32()] and "l" in call.replace("list_", ""):
            with pytest.raises(connection.ProgrammingError, match="incompatible SQL types"):
                cursor.execute(query, ("a",))


def test_an_error_in_a_null_without_a_type(session):
    """The result is NULL anyway, but the condition is computed."""
    failing = "CASE WHEN 1 // (id - 2) = 1 THEN NULL END"
    for call in ("list_concat(NULL, {})", "list_concat({}, NULL)", "list_concat({})", "l || {}", "{} || l", "concat(NULL, {}, l)", "list_append(NULL, {})", "list_append(l, {})"):
        query = f"SELECT {call.format(failing)} AS x FROM t WHERE id "
        assert pa.table(session.sql(query + "= 4").collect()).num_rows == 1, call
        with pytest.raises(ValueError, match="division"):
            session.sql(query + "< 4").collect()


def test_an_error_in_an_element(session):
    query = "SELECT id, l || [10 // (i - 1)] AS x FROM t WHERE {}"
    with pytest.raises(ValueError, match="division"):
        session.sql(query.format("true")).collect()
    assert pa.table(session.sql(query.format("i = 2")).collect()).to_pylist() == [{"id": 2, "x": [None, 2, 10]}]


@pytest.mark.parametrize(
    ("value", "error", "message"),
    [
        ("l || 2", TypeError, "joins lists only with lists, got int64"),
        ("'a' || l", TypeError, "joins lists only with lists, got utf8"),
        ("concat(l, 'a')", TypeError, "concat joins lists only with lists"),
        ("list_concat(l, 2)", TypeError, "list_concat joins lists only with lists"),
        ("l || texts", TypeError, "incompatible"),
        ("l || ['a']", TypeError, "incompatible"),
        ("list_append(l, 'a')", TypeError, "incompatible"),
        ("list_append(l, [1])", TypeError, "incompatible"),
        ("list_append(l)", ValueError, "requires 2 arguments"),
        ("list_concat()", ValueError, "at least 1 argument"),
    ],
)
def test_errors(session, value, error, message):
    with pytest.raises(error, match=message):
        session.sql(f"SELECT {value} FROM t").collect()
