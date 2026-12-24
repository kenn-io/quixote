# SPDX-License-Identifier: MIT
"""s.* in a SELECT list, which stands for the fields of the struct column s, compared with DuckDB."""

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

INNER = pa.struct([("c", pa.int32()), ("d", pa.int32())])
S = pa.struct([("a", pa.int32()), ("b", pa.string()), ("n", INNER)])
T = pa.table(
    {
        "id": pa.array([1, 2, 3, 4], pa.int32()),
        "s": pa.array([{"a": 1, "b": "x", "n": {"c": 5, "d": 6}}, None, {"a": 2, "b": None, "n": None},
                       {"a": 1, "b": "x", "n": {"c": 5, "d": 6}}], S),  # fmt: skip
        "Mixed": pa.array([{"Key": 1, "a b": 2}] * 4, pa.struct([("Key", pa.int32()), ("a b", pa.int32())])),
        "l": pa.array([[1], [], None, [2]], pa.list_(pa.int32())),
    }
)
U = pa.table({"id": pa.array([1, 3], pa.int32()), "s": pa.array([{"z": 8}, {"z": 9}], pa.struct([("z", pa.int32())]))})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        opened.register("u", U)
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("t", T)
        con.register("u", U)
        yield con


@pytest.mark.parametrize(
    "query",
    [
        "SELECT s.* FROM t ORDER BY id",
        "SELECT id, s.*, l FROM t ORDER BY id",
        "SELECT S.* FROM t AS x ORDER BY id",
        'SELECT mixed.*, "Mixed".* EXCLUDE (key) FROM t LIMIT 1',
        "SELECT s.* EXCLUDE (a) FROM t ORDER BY id",
        "SELECT s.* EXCLUDE (A, n) FROM t ORDER BY id",
        "SELECT s.* REPLACE (id * 2 AS a, upper(s.b) AS B) FROM t ORDER BY id",
        "SELECT s.*, s.* FROM t ORDER BY id",
        "SELECT * FROM (SELECT s.* FROM t) WHERE a = 1",
        "SELECT q.n.c AS f, q.* FROM (SELECT s.* FROM t) AS q ORDER BY a, b",
        "SELECT n.* FROM (SELECT s.* FROM t) ORDER BY ALL",
        "WITH q AS (SELECT id, s.* FROM t) SELECT count(a), sum(id) FROM q",
        "SELECT s.* FROM (SELECT struct_pack(p := id, q := 'v') AS s FROM t) ORDER BY ALL",
        "SELECT s.a, s.b, count(*) AS c FROM t GROUP BY s.a, s.b ORDER BY s.a, s.b",
        "SELECT s.* EXCLUDE (n), count(*) AS c FROM t GROUP BY s.a, s.b ORDER BY s.a, s.b",
        "SELECT s.* EXCLUDE (n), count(*) AS c FROM t GROUP BY ALL ORDER BY ALL",
        "SELECT DISTINCT s.* EXCLUDE (n) FROM t ORDER BY ALL",
        "SELECT id FROM t WHERE (id, 1) IN (SELECT s.* EXCLUDE (n, b), 1 FROM t) ORDER BY id",
        "SELECT s.* EXCLUDE (n) FROM t UNION ALL SELECT id, 'u' FROM u ORDER BY a, b",
        "SELECT sum(id) OVER (ORDER BY id) AS r, s.* FROM t ORDER BY id",
        # The fields are no aliases, so they hide no name and make none ambiguous.
        "SELECT 1 AS a, s.*, a + 10 AS x FROM t ORDER BY id",
        "SELECT 1 AS a, s.* EXCLUDE (n), count(*) AS c FROM t GROUP BY s.a, s.b HAVING a = 1 ORDER BY s.a",
        "SELECT 1 AS a, s.* EXCLUDE (a), row_number() OVER (ORDER BY id) AS r FROM t QUALIFY a = r",
        "SELECT id FROM u WHERE EXISTS (SELECT s.* FROM t WHERE t.id = u.id) ORDER BY id",
        "SELECT id, z FROM t, LATERAL (SELECT s.* FROM u WHERE u.id = t.id) ORDER BY id",
        # A table goes before a column of the same name.
        "SELECT s.* FROM t, (SELECT 1 AS k) AS s",
        "SELECT t.* FROM (SELECT id, struct_pack(x := 1) AS t FROM t) AS t ORDER BY id",
        "SELECT t.s.a AS f, t.* EXCLUDE (s) FROM t ORDER BY id",
    ],
)
def test_like_duckdb(session, duck, query):
    result = pa.table(session.sql(query).collect())
    expected = duck.sql(query)
    order = "ORDER BY" in query
    rows, wanted = [tuple(r.values()) for r in map(dict, result.to_pylist())], expected.fetchall()
    # to_pylist() keeps one of two columns with the same name, which DuckDB allows and Quixote renames.
    if len(set(expected.columns)) == len(expected.columns):
        assert result.column_names == expected.columns
    assert result.num_columns == len(expected.columns)
    assert rows == wanted if order else sorted(map(repr, rows)) == sorted(map(repr, wanted))


@pytest.mark.parametrize(
    "query",
    [
        "SELECT o.id, x.* FROM (SELECT id, -id AS a FROM t) AS o,"
        " LATERAL (SELECT {two} FROM t WHERE t.id % 2 = o.id % 2 ORDER BY a DESC, id LIMIT 1) AS x ORDER BY o.id",
        "SELECT o.id, (SELECT {one} FROM t WHERE t.id % 2 = o.id % 2 ORDER BY a DESC, id LIMIT 1) AS v FROM (SELECT id, -id AS a FROM t) AS o ORDER BY o.id",
        "SELECT {two} FROM (SELECT -id AS a, s FROM t) AS t GROUP BY a, s.a, s.b ORDER BY a LIMIT 2",
        "SELECT {two}, a + 1 AS x FROM (SELECT -id AS a, s FROM t) AS t ORDER BY x",
        "SELECT {two} FROM t ORDER BY s.a DESC NULLS LAST, id",
    ],
)
def test_a_star_is_its_fields_written_out(session, duck, query):
    # The fields are no aliases. So a column with the name of a field goes first, also one of the query around.
    star = query.format(one="s.* EXCLUDE (b, n)", two="s.* EXCLUDE (n)")
    written = query.format(one="s.a", two="s.a, s.b")
    want = duck.sql(star).fetchall()
    assert want == duck.sql(written).fetchall()
    for text in (star, written):
        assert [tuple(row.values()) for row in pa.table(session.sql(text).collect()).to_pylist()] == want


def test_order_by_a_field_of_the_star(session):
    # DuckDB does not find these names.
    result = pa.table(session.sql("SELECT s.* EXCLUDE (n) FROM t ORDER BY a DESC NULLS LAST, b").collect())
    assert result.to_pylist() == [{"a": 2, "b": None}, {"a": 1, "b": "x"}, {"a": 1, "b": "x"}, {"a": None, "b": None}]
    for order in ("a", "b DESC, a"):
        for query in (f"SELECT id FROM u WHERE EXISTS (SELECT s.* FROM t WHERE t.id = u.id ORDER BY {order}) ORDER BY id",
                      f"SELECT id FROM u WHERE EXISTS (SELECT s.* FROM t ORDER BY {order}) ORDER BY id"):
            assert pa.table(session.sql(query).collect())["id"].to_pylist() == [1, 3]
    for query in ("SELECT s.* FROM t ORDER BY a + 1", "SELECT id FROM u WHERE EXISTS (SELECT s.* FROM t WHERE t.id = u.id ORDER BY a + 1)"):
        with pytest.raises(ValueError, match="unknown column: a"):
            session.sql(query)


@pytest.mark.parametrize(
    ("query", "message"),
    [
        ("SELECT x.* FROM t", r"unknown table qualifier in x\.\*"),
        ("SELECT l.* FROM t", r"l\.\* needs a table or a struct, but the column 'l' is list"),
        ("SELECT id.* FROM t", r"id\.\* needs a table or a struct, but the column 'id' is int32"),
        ("SELECT s.* FROM t JOIN u USING (id)", "ambiguous"),
        ("SELECT s.* EXCLUDE (z) FROM t", "no column 'z' in EXCLUDE"),
        ("SELECT s.* REPLACE (1 AS z) FROM t", "no column 'z' in REPLACE"),
        ("SELECT s.* EXCLUDE (a, b, n) FROM t", "SELECT"),
        ("SELECT s.* REPLACE (a + 1 AS b) FROM t", "unknown column: a"),
        ("SELECT s.*, a + 1 AS x FROM t", "unknown column: a"),
        ("SELECT s.*, count(*) FROM t", "must appear in the GROUP BY clause"),
        ("SELECT id FROM t WHERE EXISTS (SELECT s.*, count(*) FROM u WHERE u.id = t.id)", "must appear in the GROUP BY clause"),
        ("SELECT id FROM t WHERE EXISTS (SELECT s.* FROM u WHERE u.id = t.id ORDER BY count(*))", "must appear in the GROUP BY clause"),
        ("SELECT id FROM t WHERE EXISTS (SELECT struct_field(), count(*) FROM u WHERE u.id = t.id)", "struct_field"),
        # The planner has columns of its own, here one with the value of the subquery.
        *((f"SELECT __sq{i}.* FROM t WHERE (SELECT struct_pack(a := 1)) IS NOT NULL", "unknown table qualifier") for i in range(12)),
    ],
)
def test_errors(session, query, message):
    with pytest.raises((ValueError, TypeError), match=message):
        session.sql(query).collect()


def test_fields_that_differ_only_in_case(session):
    # DuckDB gives the first of them twice.
    kind = pa.struct([("a", pa.int32()), ("A", pa.string())])
    session.register("both", pa.table({"s": pa.array([{"a": 1, "A": "x"}], kind)}))
    with pytest.raises(NotImplementedError, match=r"s\.\* is not supported for a struct with the fields 'a' and 'A', which differ only in case"):
        session.sql("SELECT s.* FROM both")
