# SPDX-License-Identifier: MIT
"""Slices of lists, l[2:4], and elements at a computed position, l[i], compared with DuckDB."""

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

PAIR = pa.struct([("a", pa.int32()), ("b", pa.string())])
T = pa.table(
    {
        "id": pa.array(range(6), pa.int32()),
        "i": pa.array([0, 1, 2, -1, None, 9], pa.int32()),
        "l": pa.array([[0], [1, 2, 3, 4], [5, None, 7], [], None, [8, 9]], pa.list_(pa.int32())),
        "large": pa.array([["x"], ["a", "b", "c"], [None], [], None, ["", "z"]], pa.large_list(pa.string())),
        "ll": pa.array([[[1, 2], [3], []], [[4]], None, [], [None, [5, 6]], [[7, 8, 9]]], pa.list_(pa.list_(pa.int32()))),
        "p": pa.array([[{"a": 1, "b": "q"}, None], [], None, [{"a": 2, "b": None}], [], []], pa.list_(PAIR)),
        "m": pa.array([[("k", 1), ("j", 2)], [], None, [("z", 3)], [], []], pa.map_(pa.string(), pa.int32())),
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


def column(result):
    result = pa.table(result)
    result.validate(full=True)
    return result.column(0).to_pylist()


BOUNDS = ["1:2", "2:", ":2", ":", "-2:", ":-2", "0:1", "-9:2", "2:99", "3:2", "5:6", "0:0", "-4:-4", "NULL:2", "1:NULL",
          "i:", ":i", "i:i + 1", "-i:3"]


@pytest.mark.parametrize("bounds", BOUNDS)
@pytest.mark.parametrize("value", ["l", "large", "ll", "p", "[id, i, 7]", "coalesce(l, [1, 2, 3])", "(CASE WHEN id > 1 THEN l END)"])
def test_slices(session, duck, value, bounds):
    query = f"SELECT {value}[{bounds}] FROM t"
    assert column(session.sql(query).collect()) == column(duck.sql(query).to_arrow_table())


@pytest.mark.parametrize(
    "value",
    [
        # A computed position.
        "l[i]", "l[i + 1]", "l[-i]", "large[id]", "ll[1][i]", "list_extract(l, i)", "list_element(l, id)", "[10, 20, 30][i]",
        # What is left of a slice is a list like any other.
        "l[2:][1]", "l[2:3][-1]", "l[2:][2:]", "l[2:][:i][1]", "len(l[2:])", "list_contains(l[2:], 1)", "l[1:2] = [5, NULL]",
        "map_keys(m)[1:1]", "map_values(m)[2:][1]", "ll[1:2][1][2:]", "[l[1:1], l[2:2]]", "l[1:1][1]",
        "l[2:]::VARCHAR[]", "coalesce(l[1:i], l)",
        # A slice of a list without a type, and an element of it, take theirs from outside.
        "[NULL, NULL][1:i]::DATE[]", "coalesce([NULL, NULL][2:], ['x'])", "coalesce([NULL][i], 'x')", "coalesce([[], ['x']][i], [])", "[NULL][0:]::DATE[]",
        "([{'a': 'bad', 'b': NULL}, {'a': '1', 'b': NULL}])[2:]::STRUCT(a INTEGER, b DATE)[]", "([{'a': 'bad', 'b': NULL}, {'a': '1', 'b': NULL}])[id + 1 - id + 1]::STRUCT(a INTEGER, b DATE)",
        # The other fields still decide which struct is the greatest.
        "(greatest({'k': 2, 'v': []}, {'k': 1, 'v': [NULL]})).v::DATE[]", "coalesce((least({'k': 2, 'v': NULL}, {'k': id, 'v': NULL, 'w': []})).v, 'x')",
        "coalesce(greatest({'a': 9007199254740993, 'k': 1, 'b': NULL}, {'a': 9007199254740992, 'k': 2, 'b': NULL}), {'a': 0.5::DOUBLE, 'k': 0, 'b': NULL})::STRUCT(a DOUBLE, k INTEGER, b DATE)",
        "coalesce(least({'a': 9007199254740993, 'k': 1, 'b': []}, {'a': 9007199254740992, 'k': 2, 'b': []}, NULL), {'a': 0.5::DOUBLE, 'k': 0, 'b': []})::STRUCT(a DOUBLE, k INTEGER, b DATE[])",
        "(nullif({'k': 1, 'v': [NULL]}, {'k': 2, 'v': [NULL]})).v[1:1]::DATE[]", "([{'k': 1, 'v': []}, {'k': 2, 'v': [NULL]}])[i].v::VARCHAR[]",
        "list_slice(l, 1, 2)", "array_slice(l, -2, -1)", "array_slice('hello', 2, 3)",
    ],
)
def test_beside_other_operations(session, duck, value):
    query = f"SELECT {value} FROM t"
    assert column(session.sql(query).collect()) == column(duck.sql(query).to_arrow_table())


def test_in_other_clauses(session, duck):
    for query in (
        "SELECT id FROM t WHERE l[i] = 5 OR len(l[2:]) = 1 ORDER BY id",
        "SELECT l[2:] FROM t WHERE id IN (1, 5) ORDER BY id DESC",
        "SELECT list(l[1:1] ORDER BY id) FROM t",
        "SELECT l[id - 1], count(*) FROM t GROUP BY 1 ORDER BY 1",
    ):
        assert column(session.sql(query).collect()) == column(duck.sql(query).to_arrow_table())


def test_a_null_position_hides_an_error_in_the_other(session):
    query = "SELECT l[NULL:10 // (id - 1)] AS a, l[10 // (id - 1):NULL] AS b, 'abc'[NULL:10 // (id - 1)] AS c FROM t WHERE id = 1"
    assert pa.table(session.sql(query).collect()).to_pylist() == [{"a": None, "b": None, "c": None}]


def test_positions_in_positions(session):
    # Each position is computed once. This would not end if the work doubled with every level.
    query = f"SELECT {'list_element([1, 2, 3], ' * 40}i{')' * 40} AS a, {'length(repeat(s[' * 25}i{'], 2)) - 1' * 25} AS b FROM (SELECT 1 AS i, 'xyz' AS s)"
    assert pa.table(session.sql(query).collect()).to_pylist() == [{"a": 1, "b": 1}]


def test_from_python(session):
    query = session.sql("SELECT i, l FROM t").select(
        qe.col("l").slice(2, -1).alias("rest"), qe.col("l").slice(qe.col("i"), qe.col("i")).list_element(0).alias("at")
    )
    result = pa.table(query.collect())
    assert result.column("rest").to_pylist() == [[2, 3, 4], [None, 7], [], None, [9]]
    assert result.column("at").to_pylist() == [1, None, None, None, None]
    assert result.schema.field("rest").type == pa.list_(pa.int32())


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("l['a':2]", "a position must be an integer|convert"),
        ("l[1.5]", "a position must be an integer"),
        ("id[1:2]", "a slice requires a string or a list, got int32"),
        ("m[1:2]", "a slice requires a string or a list"),
        ("[10 // (id - 1)][id + 1]", "division"),
    ],
)
def test_errors(session, value, message):
    with pytest.raises((ValueError, TypeError), match=message):
        session.sql(f"SELECT {value} FROM t").collect()
