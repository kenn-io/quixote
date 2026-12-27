"""Values of lists and structs in SQL, [1, 2] and {'a': 1}, against DuckDB."""
import datetime

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({
    "i": [1, 2, 3], "s": ["x", None, "z"], "f": [1.5, None, 2.0], "l": pa.array([[1, 2], None, []], pa.list_(pa.int32())),
    "st": pa.array([{"a": 1, "b": "x"}, None, {"a": None, "b": "y"}], pa.struct([("a", pa.int32()), ("b", pa.string())])),
})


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


def shape(kind):
    """A type without the width of integers and decimals, and without a type for what has none."""
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        return [shape(kind.value_type)]
    if pa.types.is_struct(kind):
        return tuple((kind.field(i).name, shape(kind.field(i).type)) for i in range(kind.num_fields))
    return "integer" if pa.types.is_integer(kind) or pa.types.is_null(kind) else "decimal" if pa.types.is_decimal(kind) else kind


def expect_duckdb(session, duck, sql):
    ours, theirs = pa.table(session.sql(sql).collect()), duck.sql(sql).to_arrow_table()
    ours.validate(full=True)
    assert ours.to_pylist() == theirs.to_pylist()
    assert [shape(kind) for kind in ours.schema.types] == [shape(kind) for kind in theirs.schema.types]


@pytest.mark.parametrize("value", [
    "[]", "[NULL]", "[1, NULL]", "[1, 2.5]", "[1.5, 1.25]", "[1.5::DOUBLE, 1.25]", "[1::TINYINT, 200]", "['x', NULL]", "[1, '2']", "['2', 1]", "[true, NULL]", "[X'00', 'a'::BLOB]",
    "[DATE '2024-01-01', '2024-01-02']", "[DATE '2024-01-01', TIMESTAMP '2024-01-02 03:00:00']", "ARRAY[1, 2]", "array[1]", "ARRAY[]", "list_value(1, 2)", "list_value()", "list_pack('a')",
    "[[1], []]", "[[], [1]]", "[[1], NULL, []]", "[[], []]", "[[NULL], ['a']]", "[[[[1]]], []]", "[[1], [2.5]]", "[[], [[DATE '2024-01-01']]]",
    "{'a': 1, 'b': 'x'}", "{a: 1, \"b c\": 2, 'd': NULL}", "{'a': {'b': [1]}}", "[{'a': 1}, {'a': 2.5}]", "[{'a': 1}, {'b': 2}]", "[{'a': 1, 'b': 1}, {'B': 2, 'A': 3}]",
    "[{'a': NULL}, {'a': 'x'}]", "[{'a': []}, {'a': ['x']}, NULL]", "[{'a': NULL}, {'b': 1}, {'a': DATE '2024-01-01'}]",
    "[1, 2][1]", "[1, 2][-1]", "[1, 2][3]", "len([1, 2])", "len([])", "list_contains([1, 2], 2)", "list_contains([], 2)", "list_contains(['a', 'b'], 'b')", "struct_extract({'a': 1}, 'a')",
    "[1, 2] = [1, 2]", "[1, 2] = [1, 2.0]", "[] = []", "[] = [1]", "[NULL] = [1]", "[NULL] = [NULL]", "[1] <> [2]", "{'a': 1} = {'a': 2.5}", "{'a': 1, 'b': 'x'} = {'b': 'x', 'a': 1}", "[] IN (['a'])", "['a'] IN ([], ['a'])",
    "CASE [] WHEN ['a'] THEN 1 ELSE 0 END", "[1, 2] IS NULL", "[current_date] = [current_date]",
    "coalesce([], [1])", "coalesce(NULL, [])", "coalesce([NULL], ['a'])", "coalesce([NULL::INTEGER], [1::TINYINT])", "coalesce([{'a': NULL}, {'b': 1}], [{'a': 'x'}])", "if(true, [], ['x'])", "nullif([1], [1])",
    "[1, 2]::VARCHAR[]", "['2024-01-01']::DATE[]", "[]::DATE[]", "[NULL]::STRUCT(a DATE)[]", "[[], [NULL]]::DATE[][]", "{'a': []}::STRUCT(a BLOB[])", "{'a': NULL, 'b': [NULL]}::STRUCT(b DATE[], a INTEGER[])",
    "[{'a': NULL}, {'b': 1}]::STRUCT(a DATE, b VARCHAR)[]", "TRY_CAST(['1', 'x'] AS INTEGER[])", "TRY_CAST([{'a': NULL, 'b': 'x'}] AS STRUCT(a DATE, b INTEGER)[])", "coalesce([NULL], [])::DATE[]",
    "(CASE WHEN true THEN [NULL] ELSE [] END)::DATE[]",
    "[1, NULL]::VARCHAR[]", "[NULL, 1.5, 2]::VARCHAR[]", "list_value(true, NULL)::VARCHAR[]", "[[1, NULL], []]::VARCHAR[][]", "{'a': [1, NULL]}::STRUCT(a VARCHAR[])", "TRY_CAST(['x', NULL, '1'] AS INTEGER[])",
    "[[1::DECIMAL(38,0)], [0::DECIMAL(38,38)], [1::DOUBLE]]", "[{'a': 1::DECIMAL(38,0)}, {'a': 0::DECIMAL(38,38)}, {'a': 1::DOUBLE}]",
    # Only the element that is wanted is converted.
    "([{'a': '1', 'b': NULL}, {'a': 'bad', 'b': NULL}])[1]::STRUCT(a INTEGER, b DATE)", "([{'a': 'bad', 'b': []}, {'a': '1', 'b': [NULL]}])[-1]::STRUCT(a INTEGER, b DATE[])",
    "[NULL][1]::DATE", "coalesce([NULL][1], 'x')", "coalesce([[], [NULL]][2][1], 'x')", "[[NULL][1], 'x']", "[NULL][1] = DATE '2024-01-01'", "coalesce([NULL][0], 'x')", "[1, 2][0]", "list_element([1, 2], 0)",
    # So does the field of a struct.
    "CAST(({'a': []}).a AS DATE[])", "coalesce(({'a': NULL}).a, DATE '2024-01-01')", "coalesce(({'a': {'b': [NULL]}}).a.b, ['x'])", "[({'a': NULL}).a, 'x']", "({'a': 'bad', 'b': NULL}).b::DATE", "({'a': 1, 'b': [NULL]}).b[1]::DATE",
    "coalesce(({'a': []}).a[1:2], ['x'])", "coalesce(struct_extract({'a': NULL}, 'A'), 'x')", "({'a': {'b': NULL, 'c': 1}}).a::STRUCT(b DATE, c DOUBLE)", "coalesce([{'a': NULL}, {'a': []}][2].a, ['x'])", "({'a': NULL}).a IS NULL", "nullif(({'a': [1, NULL]}).a, [1.0, 2.5])",
    # What has no type yet gets one from outside, also through these. They compare 10 and 9 as numbers before that.
    "greatest([], [])::DATE[]", "least([NULL], [])::DATE[]", "coalesce(greatest([], []), ['x'])",
    "greatest({'a': 10, 'b': NULL}, {'a': 9, 'b': NULL})::STRUCT(a VARCHAR, b DATE)", "nullif({'a': 10, 'b': NULL}, {'a': 9, 'b': NULL})::STRUCT(a VARCHAR, b DATE)",
    "if(true, [], [])::DATE[]", "coalesce(if(true, [], []), ['x'])", "coalesce(if(false, [1], []), [2.5])",
    "nullif([NULL], [])::DATE[]", "coalesce(nullif([], []), ['x'])", "coalesce(nullif([], [NULL]), ['x'])", "coalesce([[]][1], ['x'])", "coalesce(list_element([[NULL]], -1), ['x'])", "coalesce([NULL, NULL][2], ['x'])", "coalesce([][1], 'x')",
    # The result has the first type. A part without a type can get one later, and the comparison stays the same.
    "nullif({'a': 1}, {'a': 1.0})", "nullif({'a': 1}, {'a': 1.5})", "nullif([1, 2], [1.0, 2.5])", "nullif([1.5], [1])", "nullif([], [1])", "nullif([NULL], ['a'])", "nullif({'a': NULL}, {'a': 1})",
    "coalesce(nullif([NULL], [1]), [DATE '2024-01-01'])", "coalesce(nullif({'a': 1, 'b': NULL}, {'a': 1.5, 'b': 7}), {'a': 2, 'b': 'x'})", "coalesce(nullif([[NULL], []], [[1.5], []]), [[X'00']])", "nullif([[], [1]], [[NULL], [1.0]])",
    "coalesce(nullif({'a': 9007199254740993, 'b': NULL}, {'a': 9007199254740992, 'b': NULL}), {'a': 0::DOUBLE, 'b': NULL})::STRUCT(a DOUBLE, b INTEGER)",
    # The numbers meet in one type before the cast, as they do in a subquery: 1 beside 0.5 is '1.0'.
    "coalesce(nullif({'a': 1, 'b': NULL}, {'a': 2, 'b': 2}), {'a': 0.5, 'b': NULL})::STRUCT(a VARCHAR, b DATE)", "coalesce(nullif({'a': 9007199254740993, 'b': NULL}, {'a': 1, 'b': 2}), {'a': 0.5::DOUBLE, 'b': NULL})::STRUCT(a BIGINT, b DATE)",
    "coalesce([{'a': 1, 'b': NULL}][1], {'a': 0.5, 'b': NULL})::STRUCT(a VARCHAR, b DATE)", "if(true, greatest({'a': 1, 'b': []}, {'a': 0, 'b': []}), {'a': 0.5, 'b': []})::STRUCT(a VARCHAR, b DATE[])",
    "list_contains([1, 2], 2.5)", "list_contains([1.5, 2], 2)", "list_contains([1], 99999999999)", "[1, 2, 2.5][3]",
    "list_contains([], 'x')", "list_contains([NULL], 'x')", "list_contains([], DATE '2024-01-01')", "list_contains([1], 1.0)", "list_contains([], NULL)",
    "[] BETWEEN ['a'] AND ['z']", "['b'] BETWEEN [] AND ['z']", "['b'] BETWEEN ['a'] AND [NULL]", "[1] BETWEEN [0.5] AND [2]", "[2] NOT BETWEEN [] AND [1]", "NULL BETWEEN [1] AND [2]",
    "[] IN (['', NULL], ['b'])", "[NULL] IN (['b'], [NULL])", "{'x': '', 'y': NULL} IN ({'x': NULL, 'y': NULL}, {'x': '', 'y': [1]})", "([], 1) IN ((['a'], 1), ([], 1))", "CASE [NULL] WHEN ['a'] THEN 1 WHEN [NULL] THEN 2 END",
    "[NULL] BETWEEN [] AND []", "{'a': 1} BETWEEN {'a': 0} AND {'a': 5}",
])
def test_sql_list_and_struct_values(session, duck, value):
    expect_duckdb(session, duck, f"SELECT {value} AS v")


@pytest.mark.parametrize("rows", ["", "WHERE i <> 2"])
@pytest.mark.parametrize("value", [
    "[i, 5]", "[s, 'q']", "[i, f]", "[l, []]", "[l, [i]]", "[l[1], len(l)]", "{'k': i, 'v': [s]}", "{'st': st, 'l': l}", "[st, NULL]", "[st, {'a': 5}]", "[i, i][2]", "[s, s || '!']",
    "coalesce(l, [])", "coalesce(l, [1.5])", "coalesce(l, [NULL])", "coalesce(st, {'a': 0, 'b': 'none'})", "coalesce(st, {'b': NULL, 'a': NULL})", "l::VARCHAR[] = ['1', '2']",
    "CASE WHEN i = 1 THEN l ELSE [] END", "CASE i WHEN 1 THEN [] WHEN 2 THEN ['x'] END", "l = [1, 2]", "l = []", "l IN ([1, 2], [])", "l IN ([], [3])", "[i] IN ([1], [3])", "st = {'a': 1, 'b': 'x'}",
    "CASE WHEN i > 1 THEN [10 // (i - 1)] END",
    "nullif([i], [2.0])", "nullif(l, [1, 2])", "nullif(l, [1.0, 2.0])", "nullif(st, {'a': 1, 'b': 'x'})", "nullif(st, {'a': 1.0, 'b': NULL})", "list_contains(l, i + 0.5)", "list_contains([i, 5], f)", "list_contains(l, i)",
])
def test_sql_list_and_struct_values_of_rows(session, duck, value, rows):
    expect_duckdb(session, duck, f"SELECT i, {value} AS v FROM t {rows} ORDER BY i")


@pytest.mark.parametrize("sql", [
    "SELECT * FROM (VALUES ([1]), ([]), (NULL), ([2.5])) v(x)", "SELECT * FROM (VALUES ([]), (['a'])) v(x)", "SELECT * FROM (VALUES ({'a': 1}), ({'a': NULL}), (NULL)) v(x)",
    "SELECT * FROM (VALUES ({'a': 1}), ({'a': NULL::BIGINT})) v(x)", "SELECT {'a': 1} AS x UNION ALL SELECT {'a': NULL::INTEGER}", "SELECT l FROM t UNION ALL SELECT [7]", "SELECT [1] AS x UNION ALL SELECT [2.5]",
    "SELECT min([i, 5]) AS a, max([-i]) AS b FROM (SELECT i FROM t) q", "SELECT i % 2 AS k, min([i, 5]) AS a FROM (SELECT i FROM t) q GROUP BY k ORDER BY k",
    "SELECT ({'a': NULL}).a AS x UNION ALL SELECT 'x'", "SELECT * FROM (VALUES (({'a': []}).a), (['x'])) v(x)", "SELECT coalesce(({'a': i, 'b': [NULL]}).b, [s]) AS x FROM t",
    "SELECT list([i, i] ORDER BY i) AS x FROM t", "SELECT list({'a': i} ORDER BY i) AS x FROM t", "SELECT any_value([1]) AS x, count([NULL]) AS n FROM t", "SELECT arg_min([i, 0], f) AS x FROM t",
    "SELECT [i, count(*)] AS x FROM t GROUP BY i ORDER BY i", "SELECT [max(i) OVER ()] AS x FROM t", "SELECT first_value([i]) OVER (ORDER BY i DESC) AS x FROM t",
    "SELECT count(*) AS n FROM t WHERE l = [1, 2] OR [s] = ['z']", "SELECT x[1] AS y FROM (SELECT [i, 2] AS x FROM t) q ORDER BY y", "SELECT (SELECT [max(i)] FROM t) AS x", "WITH c AS (SELECT [1, 2] AS x) SELECT x FROM c",
    "SELECT a.i, b.x FROM t a JOIN (SELECT i, [i] AS x FROM t) b ON a.i = b.i ORDER BY a.i", "SELECT i FROM t WHERE len([i, NULL]) = 2 ORDER BY i",
])
def test_sql_list_and_struct_values_in_statements(session, duck, sql):
    expect_duckdb(session, duck, sql)


def test_deep_values_do_not_double_the_work_with_every_level(session):
    # These would not end otherwise. In DuckDB it is so for the first.
    sql = f"SELECT {'nullif(' * 40}[i]{', [2.0])' * 40} AS x FROM t ORDER BY i"
    assert pa.table(session.sql(sql).collect())["x"].to_pylist() == [[1], None, [3]]
    value, kind, expected = "i", "INTEGER", 1
    for level in range(31):  # Every list is cast to other numbers than the one in it.
        before, kind = kind, ("DOUBLE", "BIGINT")[level % 2] + "[]" * (level + 1)
        value, expected = f"[{value}, NULL::{before}]::{kind}", [expected, None]
    assert pa.table(session.sql(f"SELECT {value} AS x FROM t WHERE i = 1").collect())["x"].to_pylist() == [expected]
    for name, leaf in (("deep", "INTEGER"), ("other", "DOUBLE")):
        session.execute(f"CREATE TABLE {name} (s {'STRUCT(a ' * 31}{leaf}{')' * 31})")
    for right in ("x.s", "y.s"):
        assert pa.table(session.sql(f"SELECT x.s = {right} AS same FROM deep x, other y").collect()).num_rows == 0
    session.execute("DROP TABLE deep")
    session.execute("DROP TABLE other")


def test_sql_insert_list_and_struct_values(session, duck):
    for run in (session.execute, duck.execute):
        run("CREATE TABLE dst (i INTEGER, tags VARCHAR[], p STRUCT(x DOUBLE, y DATE), days DATE[], n STRUCT(a INTEGER[])[])")
        run("INSERT INTO dst VALUES (1, ['a', 'b'], {'x': 1, 'y': '2024-01-02'}, ['2024-01-01', NULL], [{'a': [1]}, {'a': []}]), (2, [], {'y': NULL, 'x': 2.5}, [], []), "
            "(3, NULL, NULL, NULL, NULL), (4, [NULL], {'x': NULL, 'y': DATE '2024-01-01'}, [NULL], [NULL, {'a': NULL}])")
        run("INSERT INTO dst (tags, i) VALUES ([1, 2.5], 5)")
        run("INSERT INTO dst SELECT 6, ['c'], {'x': 1, 'y': '2024-01-02'}, ['2024-01-01'], [{'a': [7]}]")
        run("INSERT INTO dst (i, p) VALUES (7, {'x': 1.5, 'y': NULL})")
        run("UPDATE dst SET tags = ['n', 'm'], days = [], p = {'x': 5, 'y': '2024-03-03'} WHERE i = 3")
        run("DELETE FROM dst WHERE tags = ['a', 'b'] AND i = 1")
    expect_duckdb(session, duck, "SELECT * FROM dst ORDER BY i")
    for run in (session.execute, duck.execute):
        run("DROP TABLE dst")


@pytest.mark.parametrize(("sql", "error", "message"), [
    ("SELECT [1, 'a']", ValueError, "'a' cannot be converted to int64"), ("SELECT [i, s] FROM t", TypeError, "incompatible SQL types"), ("SELECT [1, DATE '2024-01-01']", TypeError, "incompatible SQL types"),
    ("SELECT coalesce(l, ['a']) FROM t", TypeError, "incompatible SQL types"), ("SELECT coalesce(CAST([] AS INTEGER[]), ['a'])", TypeError, "incompatible SQL types"), ("SELECT [{'a': NULL::INTEGER}, {'a': 'x'}]", TypeError, "incompatible SQL types"),
    ("SELECT * FROM (VALUES (1), ([1])) v(x)", TypeError, "incompatible SQL types"), ("SELECT * FROM (VALUES ([1]), ('a')) v(x)", TypeError, "incompatible SQL types"),
    ("SELECT {'a': 1, 'A': 2}", ValueError, "two fields of the struct have the name 'A'"), ("SELECT {'': 1}", ValueError, "needs a name"), ("SELECT {}", ValueError, "at least one field"),
    ("SELECT {1: 2}", ValueError, "expected the name of a field"), ("SELECT {'a' 1}", ValueError, "expected ':'"), ("SELECT {'a': }", ValueError, "unexpected token"), ("SELECT [1", ValueError, "expected"), ("SELECT [1,,2]", ValueError, "unexpected token"),
    ("SELECT [i / 0, 10 // (i - 1)] FROM t", ValueError, "division"), ("SELECT CASE WHEN false THEN [1 // 0] ELSE [CAST(s AS INTEGER)] END FROM t", ValueError, "cannot be converted to int32"),
    ("SELECT [CASE WHEN 10 // (i - 1) > 0 THEN NULL END][1] FROM t", ValueError, "division"), ("SELECT [10 // (i - 1)][0] FROM t", ValueError, "division"), ("SELECT (CASE WHEN 1 % (i - 1) = 0 THEN [NULL] ELSE [] END)[1] FROM t", ValueError, "division"),
    ("SELECT list_contains([1], [CASE WHEN 10 // (i - 1) > 0 THEN NULL END][1]) FROM t", ValueError, "division"), ("SELECT list_contains([1], CASE WHEN 10 // (i - 1) > 0 THEN NULL END) FROM t", ValueError, "division"),
    ("SELECT ({'a': 10 // (i - 1), 'b': NULL}).b FROM t", ValueError, "division"),
    ("SELECT [[1::DECIMAL(38,0)], [0::DECIMAL(38,38)]]", TypeError, "38 decimal digits"),
    # A comparison asks for the same fields on both sides. DuckDB gives NULL to the others.
    ("SELECT {'a': 1} = {'b': 1}", TypeError, "only one of the compared structs has a field"), ("SELECT st = {'a': 1} FROM t", TypeError, "has a field 'b'"), ("SELECT [{'a': 1}] IN ([{'a': 1, 'c': 2}])", TypeError, "has a field 'c'"),
    ("SELECT nullif({'a': NULL}, {'b': NULL})", TypeError, "has a field 'b'"), ("SELECT {'a': NULL} = ALL (SELECT {'b': NULL})", TypeError, "has a field 'b'"), ("SELECT {'a': 1} IN (SELECT {'b': 1})", TypeError, "has a field 'b'"),
    ("SELECT {'a': i} IN (SELECT {'b': u.i} FROM t u WHERE u.s = t.s) FROM t", TypeError, "has a field 'b'"), ("SELECT * FROM (SELECT {'a': 1} AS x) p JOIN (SELECT {'b': 1} AS y) q ON p.x = q.y", TypeError, "has a field 'b'"),
    ("SELECT i FROM t WHERE EXISTS (SELECT 1 FROM t u WHERE {'a': u.i} = {'b': t.i})", TypeError, "has a field"), ("SELECT {'a': 1} BETWEEN {'b': 0} AND {'a': 5}", TypeError, "has a field 'b'"),
])
def test_sql_list_and_struct_value_errors(session, sql, error, message):
    with pytest.raises(error, match=message):
        session.sql(sql).collect()


def test_a_struct_with_two_names_that_differ_in_case(session):
    session.register("twice", pa.table({"s": pa.StructArray.from_arrays([pa.array([1]), pa.array([2])], ["a", "A"])}))
    assert pa.table(session.sql("SELECT [s, s] AS v FROM twice").collect())["v"].chunk(0).values.field(1).to_pylist() == [2, 2]
    for sql in ("SELECT [s, {'b': 3}] FROM twice", "SELECT coalesce(s, {'a': 3}) FROM twice", "SELECT s FROM twice UNION ALL SELECT {'b': 3}"):
        with pytest.raises(TypeError, match="two fields of the struct have the name 'A'"):
            session.sql(sql)


def test_maps_find_a_common_type_in_any_order(session):
    kinds = {"a": pa.decimal128(38, 0), "b": pa.decimal128(38, 38), "c": pa.float64()}
    session.register("numbers", pa.table({name: pa.array([None if name != "c" else [("k", 1.5)]], pa.map_(pa.string(), kind)) for name, kind in kinds.items()}))
    for order in ("a, b, c", "c, b, a", "b, c, a"):
        assert pa.table(session.sql(f"SELECT coalesce({order}) AS v FROM numbers").collect())["v"].to_pylist() == [[("k", 1.5)]]
    with pytest.raises(TypeError, match="38 decimal digits"):
        session.sql("SELECT coalesce(a, b) FROM numbers")


def test_a_date64_with_a_time_of_day_is_found_in_lists_and_maps(session):
    """Arrow does not allow one, but data from outside can have it, and = finds it too."""
    odd = pa.Array.from_buffers(pa.date64(), 3, [None, pa.array([1, 86_400_001, 86_400_000]).buffers()[1]])
    late = pa.array([1000, 86_400_001_000, 86_400_001_000], pa.timestamp("us"))
    session.register("odd", pa.table({"d": odd, "t": late, "of_d": pa.ListArray.from_arrays([0, 1, 2, 3], odd), "of_t": pa.ListArray.from_arrays([0, 1, 2, 3], late)}))
    first = "TIMESTAMP '1970-01-01 00:00:00.001'"
    for of_rows, of_first in (("d = t", f"d = {first}"), ("list_contains(of_d, t)", f"list_contains(of_d, {first})"), ("list_contains(of_t, d)", f"list_contains([{first}], d)"),
                              ("map([d], [1])[t] IS NOT NULL", f"map([d], [1])[{first}] IS NOT NULL"), ("map([t], [1])[d] IS NOT NULL", f"map([{first}], [1])[d] IS NOT NULL")):
        got = pa.table(session.sql(f"SELECT {of_rows} AS a, {of_first} AS b FROM odd").collect())
        assert got["a"].to_pylist() == [True, True, False], of_rows
        assert got["b"].to_pylist() == [True, False, False], of_first
    found = pa.table(session.sql("SELECT list_contains(of_d, DATE '1970-01-02') AS a, list_contains([DATE '1970-01-02'], d) AS b FROM odd").collect())
    assert found["a"].to_pylist() == found["b"].to_pylist() == [False, False, True]


def test_maps_of_structs_are_compared_by_the_same_fields(session):
    kind = lambda name: pa.map_(pa.string(), pa.struct([(name, pa.int32())]))
    session.register("maps", pa.table({"m": pa.array([[("k", {"a": None})]], kind("a")), "n": pa.array([[("k", {"b": None})]], kind("b"))}))
    assert pa.table(session.sql("SELECT m = m AS x FROM maps").collect())["x"].to_pylist() == [True]
    for sql in ("SELECT m = n FROM maps", "SELECT nullif(m, n) FROM maps", "SELECT m < n FROM maps"):
        with pytest.raises(TypeError, match="only one of the compared structs has a field"):
            session.sql(sql).collect()


@pytest.mark.parametrize("text", ["[" * 60 + "1" + "]" * 60, "[" * 5000, "{'a': " * 60 + "1" + "}" * 60, "{'a': " * 5000])
def test_sql_deep_values_are_an_error(session, text):
    with pytest.raises(ValueError, match="depth|exceeds|expected|unexpected"):
        session.sql(f"SELECT {text}")


def test_sql_parameters_in_lists_and_structs(session):
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE p (tags VARCHAR[], s STRUCT(a DATE, b DOUBLE))")
        assert cur.adbc_prepare("INSERT INTO p VALUES ([?, 'x'], {'a': ?, 'b': ?})").types == [pa.string(), pa.date32(), pa.float64()]
        assert cur.adbc_prepare("INSERT INTO p (tags) VALUES ([?])").types == [pa.string()]
        assert cur.adbc_prepare("SELECT [?, 1.5::DOUBLE]").types == [pa.float64()]
        assert cur.adbc_prepare("SELECT coalesce([?], ['a'])").types == [pa.string()]
        assert cur.adbc_prepare("SELECT [[?], ['a']]").types == [pa.string()]
        assert cur.adbc_prepare("SELECT ([?])[1]::DATE, coalesce([?][1], 'x'), [?, NULL]::DATE[]").types == [pa.date32(), pa.string(), pa.date32()]
        assert cur.adbc_prepare("SELECT ({'a': ?}).a::DATE, coalesce(({'a': [?]}).a, ['x'])").types == [pa.date32(), pa.string()]
        cur.execute("INSERT INTO p VALUES ([?, 'x'], {'a': ?, 'b': ?})", ("y", datetime.date(2024, 1, 1), 2.5))
        cur.execute("SELECT tags, s, [?, 2] AS l FROM p", (7,))
        assert cur.fetch_arrow_table().to_pylist() == [{"tags": ["y", "x"], "s": {"a": datetime.date(2024, 1, 1), "b": 2.5}, "l": [7, 2]}]


def test_python_list_values(session):
    query, t = session.sql("SELECT * FROM t ORDER BY i"), qe.Type
    got = pa.table(query.select(
        qe.list_(qe.col("i"), 5).alias("a"), qe.list_(qe.col("i"), qe.col("f")).alias("b"), qe.list_().cast(t.list_(t.date32)).alias("c"), qe.list_(qe.list_(qe.col("s")), qe.list_().cast(t.list_(t.utf8))).list_element(0).alias("d"),
        qe.list_(qe.struct_(k=qe.col("i"))).list_length().alias("e"),
    ).collect())
    got.validate(full=True)
    assert got.to_pydict() == {"a": [[1, 5], [2, 5], [3, 5]], "b": [[1.0, 1.5], [2.0, None], [3.0, 2.0]], "c": [[], [], []], "d": [["x"], [None], ["z"]], "e": [1, 1, 1]}
    assert got.schema.field("c").type.value_type == pa.date32()
    # A cast gives the same with and without a projection before it.
    for value, to in ((qe.list_(9007199254740993, 0.0), t.int64), (qe.list_(1, 2.5), t.utf8), (qe.list_(9007199254740993, qe.lit_null(t.float64)), t.int64), (qe.list_(qe.lit_null(t.float64), 1), t.utf8)):
        both = [query.select(value.cast(t.list_(to)).alias("v")), query.select(value.alias("v")).select(qe.col("v").cast(t.list_(to)).alias("v"))]
        assert pa.table(both[0].collect()).to_pydict() == pa.table(both[1].collect()).to_pydict()
    # An aggregate of them does not need a list among the columns.
    plain = query.select(qe.col("i"))
    assert pa.table(plain.select(qe.list_(qe.col("i"), 5).min().alias("a"), qe.list_(qe.col("i"), 5).max().alias("b")).collect()).to_pylist() == [{"a": [1, 5], "b": [3, 5]}]
    days = qe.list_(datetime.date(1970, 1, 2), qe.lit_null(t.date64())).cast(t.list_(t.int64))
    assert pa.table(query.limit(1).select(days.alias("v")).collect())["v"].to_pylist() == [[86_400_000, None]]
    lists = qe.list_(qe.list_(1), qe.list_(2.5), qe.list_()).cast(t.list_(t.list_(t.utf8)))
    assert pa.table(query.limit(1).select(lists.alias("v")).collect())["v"].to_pylist() == [[["1"], ["2.5"], []]]
    with pytest.raises(TypeError, match="a list requires compatible argument types"):
        query.select(qe.list_(qe.col("i"), qe.col("s")))
