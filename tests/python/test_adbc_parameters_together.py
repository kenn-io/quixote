"""The types that the ADBC driver announces for parameters that have to fit each other, or that several places know in part."""

import datetime

import pyarrow as pa
import pytest

adbc = pytest.importorskip("adbc_driver_manager.dbapi")


@pytest.fixture
def cursor():
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        yield cursor


def struct(**fields):
    return pa.struct(list(fields.items()))


@pytest.mark.parametrize("sql, kind", [
    ("SELECT coalesce($1, $2) AS a, $1 = 'x' AS b", pa.string()),
    ("SELECT $2 = 'x' AS b, coalesce($1, $2) AS a", pa.string()),
    ("SELECT $1 = $2 AS a, $2 = 'x' AS b", pa.string()),
    ("SELECT $1 + $2 AS a, $1 = 2.5::DOUBLE AS b", pa.float64()),
    ("SELECT [$1, $2] AS a, $2 > DATE '2024-01-01' AS b", pa.date32()),
    ("SELECT CASE WHEN true THEN $1 ELSE $2 END AS a, upper($2) AS b", pa.string()),
    ("SELECT {'k': $1} = {'k': $2} AS a, upper($1) AS b", pa.string()),
    ("SELECT array_to_string(nullif([$1], [$2]), ',') AS a", pa.string()),
    ("SELECT $1 IN (SELECT $2) AS a, upper($2) AS b", pa.string()),
    ("SELECT x, upper($2) AS b FROM (SELECT $1 AS x UNION ALL SELECT $2) q", pa.string()),
    ("SELECT x, upper($2) AS b FROM (SELECT $1 AS x) l JOIN (SELECT $2 AS x) r USING (x)", pa.string()),
])
def test_what_is_known_of_one_parameter_decides_the_other(cursor, sql, kind):
    assert cursor.adbc_prepare(sql).types == [kind, kind]
    cursor.execute(sql, (None, None))
    cursor.fetchall()


def test_a_value_and_the_list_it_is_looked_up_in(cursor):
    for first in ("$1 = ANY($2)", "$1 = ANY(coalesce($2, []))", "list_contains($2, $1)"):
        types = cursor.adbc_prepare(f"SELECT {first} AS a, $2 = ['x'] AS b").types
        assert types == [pa.string(), pa.list_(pa.field("item", pa.string()))], first


def test_a_chain_of_parameters(cursor):
    sql = "SELECT coalesce($1, $2) AS a, nullif($2, $3) AS b, $3 = $4 AS c, upper($4) AS d"
    assert cursor.adbc_prepare(sql).types == [pa.string()] * 4
    cursor.execute(sql, (None, "b", "c", "c"))
    assert cursor.fetchall() == [("b", "b", True, "C")]


def test_parameters_that_do_not_meet_keep_their_own_types(cursor):
    sql = "SELECT $1 AS a, upper($2) AS b WHERE $3 = 1 AND $2 = 'x'"
    assert cursor.adbc_prepare(sql).types == [pa.int32(), pa.string(), pa.int64()]


@pytest.mark.parametrize("first, second, kind, rows", [
    # A BIGINT also fits a DOUBLE.
    ("coalesce($1, {'a': 2.5::DOUBLE, 'b': 'x'})", "coalesce($1, {'a': 1, 'b': NULL})", struct(a=pa.float64(), b=pa.string()),
     [{"a": 2.5, "b": "x"}, {"a": 1.0, "b": None}]),
    # coalesce adds the field that is missing, and the comparison does not.
    ("$1 = {'b': 'x'}", "coalesce($1, {'a': NULL})", struct(b=pa.string()), [None, {"b": None, "a": None}]),
    # Each place knows one of the fields.
    ("coalesce($1, {'a': DATE '2024-01-01', 'b': NULL})", "coalesce($1, {'a': NULL, 'b': 'x'})", struct(a=pa.date32(), b=pa.string()),
     [{"a": datetime.date(2024, 1, 1), "b": None}, {"a": None, "b": "x"}]),
])
def test_two_places_of_one_parameter_in_both_orders(cursor, first, second, kind, rows):
    for sql, want in ((f"SELECT {first} AS a, {second} AS b", rows), (f"SELECT {second} AS a, {first} AS b", rows[::-1])):
        assert cursor.adbc_prepare(sql).types == [kind], sql
        cursor.execute(sql, (None,))
        assert cursor.fetchall() == [tuple(want)], sql


def test_places_that_take_no_common_type_are_refused(cursor):
    with pytest.raises(adbc.Error, match="incompatible SQL types"):
        cursor.execute("SELECT coalesce($1, $2) AS a, upper($1) AS b, $2 > DATE '2024-01-01' AS c", (None, None))
