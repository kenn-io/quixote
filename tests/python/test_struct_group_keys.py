"""A grouping by a struct that the query makes groups by its fields and puts the struct together above."""

import math

import pyarrow as pa
import pytest
import quixote as qe

TABLE = pa.table(
    {
        "x": pa.array([1, 1, 2, None, None, 2], pa.int64()),
        "y": ["a", "a", "b", None, None, None],
        "d": [0.0, -0.0, math.nan, math.nan, None, 1.5],
        "v": pa.array([1, 2, 3, 4, 5, 6], pa.int64()),
    }
)


@pytest.fixture(scope="module")
def session():
    with qe.Session() as session:
        session.register("t", TABLE)
        session.register("empty", TABLE.slice(0, 0))
        yield session


def rows(session, sql):
    return sorted((tuple(row.values()) for row in pa.table(session.sql(sql).collect()).to_pylist()), key=repr)


@pytest.mark.parametrize(
    "fields",
    [
        {"a": "x"},
        {"a": "x", "b": "y"},
        {"a": "x", "b": "x"},
        {"a": "x + 1", "b": "upper(y)"},
        {"a": "7", "b": "y", "c": "NULL"},
        {"a": "d > 1", "b": "CAST(v AS DECIMAL(9, 2)) / 2", "c": "DATE '2024-01-01' + CAST(v % 2 AS INTEGER)"},
    ],
)
@pytest.mark.parametrize(
    "values",
    [
        "sum(v), count(*)",
        "count(DISTINCT v), count(DISTINCT y), sum(v)",
        "count(DISTINCT v)",
        "string_agg(y, ',' ORDER BY v), median(v), first(v ORDER BY v)",
        "max({'c': v})",
    ],
)
def test_the_same_groups_as_by_the_fields(session, fields, values):
    pack = ", ".join(f"'{name}': {value}" for name, value in fields.items())
    got = rows(session, f"SELECT {{{pack}}} AS k, {values} FROM t GROUP BY 1")
    count = len(fields)
    plain = rows(session, f"SELECT {', '.join(fields.values())}, {values} FROM t GROUP BY {', '.join(map(str, range(1, count + 1)))}")
    assert got == sorted(((dict(zip(fields, row[:count])), *row[count:]) for row in plain), key=repr)


def test_the_result_has_the_type_of_the_struct(session):
    schema = pa.table(session.sql("SELECT {'a': x, 'b': y} AS k, count(*) AS n FROM t GROUP BY 1").collect()).schema
    assert schema.field("k").type == pa.struct({"a": pa.int64(), "b": pa.string()})
    assert not schema.field("k").nullable


def test_a_grouping_set_without_the_struct_has_null_and_no_struct_of_nulls(session):
    assert rows(session, "SELECT {'a': x, 'b': y} AS k, sum(v) FROM t GROUP BY ROLLUP ({'a': x, 'b': y})") == [
        (None, 21),
        ({"a": 1, "b": "a"}, 3),
        ({"a": 2, "b": "b"}, 3),
        ({"a": 2, "b": None}, 6),
        ({"a": None, "b": None}, 9),
    ]


def test_zeros_are_one_group_and_nans_another(session):
    got = rows(session, "SELECT {'a': d} AS k, sum(v) FROM t GROUP BY 1")
    assert [(repr(key["a"]), total) for key, total in got] == [("0.0", 3), ("1.5", 6), ("None", 5), ("nan", 7)]


def test_no_rows_make_no_group(session):
    assert rows(session, "SELECT {'a': 7} AS k, count(*) FROM empty GROUP BY 1") == []


def test_a_field_that_fails_fails_the_query(session):
    with pytest.raises(ValueError, match="invalid integer division"):
        rows(session, "SELECT {'a': 10 // (v - 3)} AS k, count(*) FROM t GROUP BY 1")


# A list or a struct inside keeps the key whole. Beside it another struct can be taken apart.
def test_other_nested_keys(session):
    assert rows(session, "SELECT {'a': x, 'l': [x, 1]} AS k, {'b': y} AS s, [x] AS l, x, max(v) FROM t GROUP BY 1, 2, 3, 4") == [
        ({"a": 1, "l": [1, 1]}, {"b": "a"}, [1], 1, 2),
        ({"a": 2, "l": [2, 1]}, {"b": "b"}, [2], 2, 3),
        ({"a": 2, "l": [2, 1]}, {"b": None}, [2], 2, 6),
        ({"a": None, "l": [None, 1]}, {"b": None}, [None], None, 5),
    ]


def test_names_that_the_plan_uses_itself(session):
    source = "(SELECT {'a': x, 'b': y} AS k, v AS _field_0 FROM t)"
    sql = f"SELECT k, _field_0 % 2 AS _field_1, max(_field_0) AS _field_0_, k.a FROM {source} GROUP BY k, 2"
    assert [row[1:] for row in rows(session, sql)] == [(0, 2, 1), (1, 1, 1), (1, 3, 2), (0, 6, 2), (0, 4, None), (1, 5, None)]


def test_python_groups_the_same_way(session):
    table = session.from_arrow(TABLE)
    key = qe.struct_(a=qe.col("x"), b=qe.col("y")).alias("k")
    result = pa.table(table.group_by(key).agg(qe.col("v").sum().alias("total")).collect())
    assert sorted(map(repr, result.to_pylist())) == [
        "{'k': {'a': 1, 'b': 'a'}, 'total': 3}",
        "{'k': {'a': 2, 'b': 'b'}, 'total': 3}",
        "{'k': {'a': 2, 'b': None}, 'total': 6}",
        "{'k': {'a': None, 'b': None}, 'total': 9}",
    ]
