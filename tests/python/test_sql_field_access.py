# SPDX-License-Identifier: MIT
"""Fields of any struct value: (value).name, list[1].name and value['name']."""

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

INNER = pa.struct([("x", pa.int32())])
PAIR = pa.struct([("a", pa.int32()), ("n", INNER)])


T = pa.table(
    {
        "id": pa.array([1, 2, 3], pa.int32()),
        "s": pa.array([{"a": 7, "n": {"x": 10}}, {"a": 8, "n": None}, None], PAIR),
        "l": pa.array([[{"a": 5, "n": {"x": 50}}, None], [], None], pa.list_(PAIR)),
        "m": pa.array([[("k", 3), ("a b", 4)], [], None], pa.map_(pa.string(), pa.int64())),
        "r": pa.array([[("k", {"a": 9, "n": None})], [], None], pa.map_(pa.string(), PAIR)),
    }
)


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


def column(session, query):
    return pa.table(session.sql(query).collect()).column(0).to_pylist()


def test_struct_pack_takes_both_forms_of_a_name(session, duck):
    query = "SELECT struct_pack(a => id, \"b c\" := id + 1) FROM t ORDER BY id"
    assert column(session, query) == [row[0] for row in duck.execute(query).fetchall()] == [{"a": n, "b c": n + 1} for n in (1, 2, 3)]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("(s).a", [7, 8, None]),
        ('(s)."a"', [7, 8, None]),
        ("(s).A", [7, 8, None]),
        ("(s) . a", [7, 8, None]),
        ("(t.s).a", [7, 8, None]),
        ("(s).n.x", [10, None, None]),
        ("((s).n).x", [10, None, None]),
        ("(s.n).x", [10, None, None]),
        ("l[1].a", [5, None, None]),
        ("l[2].a", [None, None, None]),
        ("(l[1]).n.x", [50, None, None]),
        ("(coalesce(s, l[1])).a", [7, 8, None]),
        ("(CASE WHEN id = 2 THEN s END).a", [None, 8, None]),
        ("struct_pack(b := id, c := s).c.n.x", [10, None, None]),
        ("(struct_pack(b := id)).b", [1, 2, 3]),
        ("s['a']", [7, 8, None]),
        ("s['A']", [7, 8, None]),
        ("s['n']['x']", [10, None, None]),
        ("s.n['x']", [10, None, None]),
        ("l[1]['n'].x", [50, None, None]),
        ("(m).k", [3, None, None]),
        ("(m).\"a b\"", [4, None, None]),
        ("(NULL).a", [None, None, None]),
        ("(NULL)['a']", [None, None, None]),
        # The operators around it bind as they do around a column.
        ("-(s).a", [-7, -8, None]),
        ("(s).a + 1", [8, 9, None]),
        ("(s).a::VARCHAR || '!'", ["7!", "8!", None]),
        ("NOT (s).a = 7", [False, True, None]),
        ("(s).a IS NULL", [False, False, True]),
        ("(s).a BETWEEN 1 AND 7", [True, False, None]),
        ("(s).a IN (7, 9)", [True, False, None]),
        ("(SELECT (s).a)", [7, 8, None]),
        ("(SELECT max((u.s).a) FROM t u WHERE (u.s).a = (t.s).a)", [7, 8, None]),
    ],
)
def test_a_field_of_any_value(session, duck, value, expected):
    query = f"SELECT {value} AS v FROM t ORDER BY id"
    assert column(session, query) == expected
    assert duck.sql(query).to_arrow_table().column(0).to_pylist() == expected


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("SELECT id FROM t WHERE (s).a = 8", [2]),
        ("SELECT id FROM t ORDER BY (s).a DESC", [2, 1, 3]),
        ("SELECT t.id FROM t JOIN t u ON (t.s).a = (u.s).a + 1", [2]),
        ("SELECT (first(s ORDER BY id DESC) FILTER (WHERE id < 3)).a FROM t", [8]),
        ("SELECT array_agg(s ORDER BY id)[2].a FROM t", [8]),
        ("SELECT sum((s).a) FROM t", [15]),
        ("SELECT (SELECT s FROM t WHERE id = 1).a", [7]),
        ("SELECT row_number() OVER (ORDER BY (s).a DESC) FROM t ORDER BY id", [2, 1, 3]),
        ("SELECT DISTINCT (s).a AS v FROM t ORDER BY v", [7, 8, None]),
        ("SELECT DISTINCT (s).a, id FROM t ORDER BY t.s.a, t.id", [7, 8, None]),
        ("SELECT DISTINCT ON (s.a) (s).a FROM t ORDER BY (t.s).a", [7, 8, None]),
        ("SELECT DISTINCT s.a, id FROM t ORDER BY s['a'], id", [7, 8, None]),
        # An alias of the SELECT list.
        ("SELECT s.a, s AS q FROM t ORDER BY (q).a", [7, 8, None]),
        ("SELECT id, s AS q FROM t WHERE (q).a = 8", [2]),
        # The value s comes before the table s.
        ("SELECT (s).a FROM (SELECT struct_pack(a := 1) AS s, 7 AS a) s", [1]),
        ("SELECT s.a FROM (SELECT struct_pack(a := 1) AS s, 7 AS a) s", [7]),
    ],
)
def test_where_a_field_can_stand(session, duck, query, expected):
    assert column(session, query) == expected
    assert duck.sql(query).to_arrow_table().column(0).to_pylist() == expected


SPELLINGS = ["s.a", "t.s.a", "(s).a", "(t.s).a", "struct_extract(s, 'a')", "(s).A", "s['a']", "t.s['A']"]


@pytest.mark.parametrize("key", SPELLINGS)
@pytest.mark.parametrize("item", SPELLINGS)
def test_every_spelling_is_the_same_group_key(session, key, item):
    query = f"SELECT {item} AS v, count(*) FROM t GROUP BY {key} HAVING {item} > 7 ORDER BY {item}"
    assert column(session, query) == [8]


@pytest.mark.parametrize(
    ("key", "item"),
    [
        ("s.n.x", "t.s.n.x"),
        ("(s).n.x", "s.n.x"),
        ("s['n'].x", "s.n['X']"),
        ("l[1].a", "(l[1]).a"),
        ("l[1]['a']", "l[1]['a']"),
        ("(m).k", "(t.m).k"),
        ("(m).k", "m['k']"),
    ],
)
def test_group_keys_of_deeper_fields(session, key, item):
    rows = pa.table(session.sql(f"SELECT {item} AS v FROM t GROUP BY {key} ORDER BY 1").collect())
    assert rows.column(0).to_pylist() == column(session, f"SELECT DISTINCT {item} AS v FROM t ORDER BY v")


# One field in three spellings, of a list element, a map value and the result of a function.
OF_VALUES = [
    ["l[1].a", "(l[1])['a']", "struct_extract(l[1], 'a')"],
    ["l[1].n.x", "l[1]['n'].x", "struct_extract(l[1].n, 'x')"],
    ["r['k'].a", "(r['k'])['a']", "struct_extract(r['k'], 'a')"],
    ["coalesce(s, l[1]).a", "(coalesce(s, l[1]))['a']", "struct_extract(coalesce(s, l[1]), 'a')"],
]  # fmt: skip


@pytest.mark.parametrize("spellings", OF_VALUES, ids=lambda s: s[0])
def test_a_field_of_any_value_has_one_key(session, spellings):
    for key in spellings:
        for item in spellings:
            first = column(session, f"SELECT {item} AS v FROM t GROUP BY {item} ORDER BY v")
            assert column(session, f"SELECT {item} AS v FROM t GROUP BY {key} ORDER BY {key}") == first
            assert column(session, f"SELECT DISTINCT {item} FROM t ORDER BY {key}") == first
            window = f"SELECT count(*) OVER (PARTITION BY {item}), sum(id) OVER (PARTITION BY {key}) FROM t"
            assert session.sql(window).explain().count("-> window") == 1


def test_another_field_is_not_the_group_key(session):
    others = [("(s).n.x", "(s).a"), ("(s).a", "id"), ("s.a", "s.n.x"), ("(m).k", "(m).K"), ("m['k']", "m['K']"),
              ("l[1].a", "l[2].a"), ("l[1].a", "l[1].n.x")]  # fmt: skip
    # The same field, but the comparison does not know the type of l[1], and in a map these would be two keys.
    others += [("l[1].a", "l[1].A")]
    for item, key in others:
        with pytest.raises(ValueError, match="must appear in the GROUP BY clause"):
            session.sql(f"SELECT {item} FROM t GROUP BY {key}").collect()


def test_names_of_the_columns(session):
    query = "SELECT (s).a, l[1].n.x, s['a'], (s).a AS b, (s).a c FROM t"
    assert pa.table(session.sql(query).collect()).column_names == ["(s).a", "l[1].n.x", "s['a']", "b", "c"]


def test_types_of_the_fields(session):
    result = pa.table(session.sql("SELECT (s).a, (s).n, (m).k FROM t").collect())
    assert result.schema.types == [pa.int32(), INNER, pa.int64()]


def test_a_parameter_in_a_field():
    adbc_dbapi = pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc as qadbc

    with adbc_dbapi.connect(driver=str(qadbc.driver_path()), entrypoint="AdbcDriverInit") as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", T.select(["id", "s"]))
        query = "SELECT id, (struct_pack(a := CAST(? AS BIGINT))).a FROM t WHERE (s).a = ?"
        assert [field.type for field in cur.adbc_prepare(query)] == [pa.int64(), pa.int32()]
        cur.execute(query, parameters=(5, 8))
        assert cur.fetchall() == [(2, 5)]


def test_a_field_in_a_view(session):
    session.execute("CREATE TEMP VIEW v AS SELECT (s).n.x AS x FROM t")
    assert column(session, "SELECT x FROM v WHERE x IS NOT NULL") == [10]


@pytest.mark.parametrize(
    ("expr", "message"),
    [
        ("(s).zz", "struct has no field 'zz'"),
        ("s['zz']", "struct has no field 'zz'"),
        ("(s).a.b", "has no fields: it is int32, not a struct"),
        ("(id).a", "has no fields: it is int32, not a struct"),
        ("('abc').b", "has no fields: it is (string|utf8), not a struct"),
        ("(l).a", "has no fields: it is .*, not a struct"),
        ("s[1]", "the subscript of a struct is the name of a field"),
        ("s[id]", "the subscript of a struct is the name of a field"),
        ("(t).id", "a row of a table cannot be used as a value"),
        ("(s).*", r"name the fields"),
        ("('abc').upper()", r"upper\(value\)"),
        ("(s)., id", "expected identifier"),
    ],
)
def test_errors(session, expr, message):
    with pytest.raises((ValueError, TypeError, NotImplementedError), match=message):
        session.sql(f"SELECT {expr} FROM t").collect()


def test_a_long_chain_of_fields_is_an_error_and_not_a_crash(session):
    for query in ("SELECT (s)" + ".a" * 100_000 + " FROM t", "SELECT " + "(" * 5000 + "s" + ").a" * 5000 + " FROM t"):
        with pytest.raises(ValueError, match="depth"):
            session.sql(query).collect()
