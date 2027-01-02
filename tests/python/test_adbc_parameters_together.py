"""The types that the ADBC driver announces for parameters that have to fit each other, or that several places know in part."""

import datetime
import os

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
    ("SELECT x FROM (SELECT $1 AS x) l SEMI JOIN (SELECT $2 AS x) r USING (x) WHERE upper($2) IS NULL", pa.string()),
    ("SELECT x FROM (SELECT $1 AS x) l ANTI JOIN (SELECT $2 AS x) r USING (x) WHERE upper($2) IS NULL", pa.string()),
    ("VALUES ($1, upper($1)), ($2, 'x')", pa.string()),
    ("SELECT coalesce($1, $2) AS a, coalesce($1, [NULL]) AS b", pa.list_(pa.field("item", pa.int32()))),
    ("SELECT coalesce($1, $2) AS a, coalesce($1, {'a': 'x', 'b': NULL}) AS b", struct(a=pa.string(), b=pa.int32())),
    # hex takes more than texts. They are only its first choice.
    ("SELECT coalesce($1, $2) AS a, hex($1) AS b", pa.string()),
])
def test_what_is_known_of_one_parameter_decides_the_other(cursor, sql, kind):
    assert cursor.adbc_prepare(sql).types == [kind, kind]
    cursor.execute(sql, (None, None))
    cursor.fetchall()


def test_a_value_and_the_list_it_is_looked_up_in(cursor):
    for first in ("$1 = ANY($2)", "$1 = ANY(coalesce($2, []))", "list_contains($2, $1)"):
        types = cursor.adbc_prepare(f"SELECT {first} AS a, $2 = ['x'] AS b").types
        assert types == [pa.string(), pa.list_(pa.field("item", pa.string()))], first
    sql = "SELECT $1 = ANY($2) AS a, hex($1) AS b"
    assert cursor.adbc_prepare(sql).types == [pa.string(), pa.list_(pa.field("item", pa.string()))]
    cursor.execute(sql, ("x", None))
    assert cursor.fetchall() == [(False, "78")]


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component not selected")
def test_a_path_that_is_not_known_yet(cursor):
    """The statement cannot be planned without the file, but the other two parameters have their types."""
    assert cursor.adbc_prepare("SELECT coalesce($1, $2) AS a, upper($1) AS b FROM read_parquet($3)").types == [pa.string()] * 3
    # Nobody can try whether a text is right here, and the minus does not take one.
    assert cursor.adbc_prepare("SELECT list_position(NULL, $1), hex($1), -$1 FROM read_parquet($2)").types == [pa.int32(), pa.string()]


def test_the_columns_of_a_statement_without_parameters(cursor):
    """NULL in NULL has no type either, but there is no parameter that could get one."""
    cursor.adbc_statement.set_sql_query("CREATE TABLE t AS SELECT list_position(NULL, NULL) AS x")
    schema = cursor.adbc_statement.execute_schema()
    assert pa.Schema._import_from_c(schema.address).names == ["Count"]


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


def test_two_parameters_that_each_have_two_places(cursor):
    """Neither works without the other."""
    places = "coalesce({0}, {{'a': 1, 'b': NULL}}) AS a{1}, coalesce({0}, {{'a': 2.5::DOUBLE, 'b': 'x'}}) AS b{1}"
    kind = struct(a=pa.float64(), b=pa.string())
    for more, kinds in ((places.format("$2", 2), [kind, kind]), ("coalesce($2, $3) AS a2, upper($2) AS b2", [kind, pa.string(), pa.string()])):
        sql = f"SELECT {places.format('$1', 1)}, {more}"
        assert cursor.adbc_prepare(sql).types == kinds, sql
        cursor.execute(sql, (None,) * len(kinds))
        assert cursor.fetchall()[0][:2] == ({"a": 1.0, "b": None}, {"a": 2.5, "b": "x"}), sql


@pytest.mark.parametrize("more, rest", [("coalesce($2, [CAST(1 AS INTEGER)])", [1]), ("-$1", -10), ("CAST($1 AS VARCHAR) || round($1)", "1010")])
def test_an_integer_if_the_guess_does_not_fit(cursor, more, rest):
    """The guess for hex() is a text, but it takes numbers too."""
    sql = f"SELECT $1 = ANY($2) AS a, hex($1) AS b, {more} AS c"
    assert cursor.adbc_prepare(sql).types == [pa.int32(), pa.list_(pa.field("item", pa.int32()))]
    cursor.execute(sql, (10, None))
    assert cursor.fetchall() == [(False, "A", rest)]


@pytest.mark.parametrize("first, others", [
    ("list_position(NULL, $1)", []), ("$1 = ANY([NULL])", []), ("$1 = ANY($2)", [pa.list_(pa.field("item", pa.int32()))]),
    ("$1 = ANY($2), md5($3)", [pa.list_(pa.field("item", pa.int32())), pa.string()])])
def test_an_integer_beside_other_parameters_and_without(cursor, first, others):
    sql = f"SELECT {first}, hex($1), -$1"
    assert cursor.adbc_prepare(sql).types == [pa.int32(), *others]
    cursor.execute(sql, (10,) + (None,) * len(others))
    assert cursor.fetchall()[0][-2:] == ("A", -10)


def test_guesses_for_parameters_that_have_nothing_to_do_with_the_others(cursor):
    sql = "SELECT hex($1), hex($2), hex($3), hex($4), $5 = ANY($6), hex($5)"
    assert cursor.adbc_prepare(sql).types == [pa.string()] * 5 + [pa.list_(pa.field("item", pa.string()))]
    cursor.execute(sql, (None,) * 6)
    assert cursor.fetchall() == [(None,) * 4 + (False, None)]


def test_places_that_take_no_common_type_are_refused(cursor):
    with pytest.raises(adbc.Error, match="incompatible SQL types"):
        cursor.execute("SELECT coalesce($1, $2) AS a, upper($1) AS b, $2 > DATE '2024-01-01' AS c", (None, None))
