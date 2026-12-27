"""Lists and structs that Python makes, slices and reads, and parameters inside them in SQL. The answers of SQL are in tests/sql_templates/lists.py."""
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


def test_a_struct_with_two_names_that_differ_in_case(session):
    session.register("twice", pa.table({"s": pa.StructArray.from_arrays([pa.array([1]), pa.array([2])], ["a", "A"])}))
    assert pa.table(session.sql("SELECT [s, s] AS v FROM twice").collect())["v"].chunk(0).values.field(1).to_pylist() == [2, 2]
    for sql in ("SELECT [s, {'b': 3}] FROM twice", "SELECT coalesce(s, {'a': 3}) FROM twice", "SELECT s FROM twice UNION ALL SELECT {'b': 3}"):
        with pytest.raises(TypeError, match="two fields of the struct have the name 'A'"):
            session.sql(sql)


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


def test_slices_from_python(session):
    # Nothing starts at the front of its buffer.
    table = pa.table({"i": [0, 1, 2, -1, None, 9], "l": pa.array([[0], [1, 2, 3, 4], [5, None, 7], [], None, [8, 9]], pa.list_(pa.int32()))}).slice(1)
    result = pa.table(session.from_arrow(table).select(
        qe.col("l").slice(2, -1).alias("rest"), qe.col("l").slice(qe.col("i"), qe.col("i")).list_element(0).alias("at")).collect())
    assert result["rest"].to_pylist() == [[2, 3, 4], [None, 7], [], None, [9]]
    assert result["at"].to_pylist() == [1, None, None, None, None]
    assert result.schema.field("rest").type == pa.list_(pa.int32())


@pytest.mark.parametrize("spellings", [
    ("l[1].a", "(l[1])['a']", "struct_extract(l[1], 'a')"), ("r['k'].a", "(r['k'])['a']", "struct_extract(r['k'], 'a')"),
    ("coalesce(s, l[1]).a", "(coalesce(s, l[1]))['a']", "struct_extract(coalesce(s, l[1]), 'a')")], ids=lambda s: s[0])
def test_a_field_in_two_spellings_is_one_key(session, spellings):
    pair = pa.struct([("a", pa.int32())])
    table = pa.table({"s": pa.array([{"a": 7}, None], pair), "l": pa.array([[{"a": 5}], []], pa.list_(pair)), "r": pa.array([[("k", {"a": 9})], []], pa.map_(pa.string(), pair))})
    for key in spellings:
        for item in spellings:
            sql = f"SELECT count(*) OVER (PARTITION BY {item}), sum(1) OVER (PARTITION BY {key}) FROM fields"
            assert session.sql(sql, tables={"fields": table}).explain().count("-> window") == 1


def test_a_parameter_beside_a_field():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", pa.table({"id": [1, 2], "s": pa.array([{"a": 7}, {"a": 8}], pa.struct([("a", pa.int32())]))}))
        query = "SELECT id, (struct_pack(a := CAST(? AS BIGINT))).a FROM t WHERE (s).a = ?"
        assert cur.adbc_prepare(query).types == [pa.int64(), pa.int32()]
        cur.execute(query, parameters=(5, 8))
        assert cur.fetchall() == [(2, 5)]
