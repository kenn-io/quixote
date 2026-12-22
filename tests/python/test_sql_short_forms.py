"""Star modifiers, FROM-first queries, TABLE statements and UNION BY NAME."""
from decimal import Decimal
import datetime

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({"k": pa.array([1, 2, 3], pa.int64()), "v": pa.array([10, 20, None], pa.int64())})
U = pa.table({
    "k": pa.array([1, 2, 5], pa.int64()),
    "w": pa.array([100, 200, 500], pa.int64()),
    "n": pa.array(["x", "y", None], pa.string()),
})


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        opened.register("u", U)
        opened.register("one", pa.table({"k": pa.array([1], pa.int64())}))
        yield opened


@pytest.fixture(scope="module")
def duck():
    import duckdb

    with duckdb.connect() as con:
        con.register("t_arrow", T)
        con.register("u_arrow", U)
        con.execute("CREATE TABLE t AS FROM t_arrow; CREATE TABLE u AS FROM u_arrow; CREATE TABLE one AS SELECT 1 AS k")
        yield con


def rows(table):
    return list(zip(*(column.to_pylist() for column in table.columns), strict=True))


def check(session, duck, sql, names, want):
    """Both engines return these columns and these rows, in this order."""
    cursor = duck.execute(sql)
    assert ([d[0] for d in cursor.description], cursor.fetchall()) == (names, want), f"DuckDB: {sql}"
    got = pa.table(session.sql(sql).collect())
    assert (got.column_names, rows(got)) == (names, want), sql


@pytest.mark.parametrize("sql, names, want", [
    ("SELECT * EXCLUDE (k) FROM u ORDER BY w", ["w", "n"], [(100, "x"), (200, "y"), (500, None)]),
    ("SELECT * EXCLUDE k FROM t ORDER BY v", ["v"], [(10,), (20,), (None,)]),
    ('SELECT * EXCLUDE (K, "W") FROM u ORDER BY n', ["n"], [("x",), ("y",), (None,)]),
    ("SELECT * EXCLUDE k, w AS k FROM u WHERE k = 1", ["w", "n", "k"], [(100, "x", 100)]),
    ("SELECT u.* EXCLUDE (k), t.v FROM t JOIN u ON t.k = u.k ORDER BY w", ["w", "n", "v"],
     [(100, "x", 10), (200, "y", 20)]),
    # A qualifier removes one table's column; a bare name removes it from every table.
    ("SELECT * EXCLUDE (u.k) FROM t JOIN u ON t.k = u.k WHERE w = 100", ["k", "v", "w", "n"], [(1, 10, 100, "x")]),
    ("SELECT * EXCLUDE (k) FROM t JOIN u ON t.k = u.k WHERE w = 100", ["v", "w", "n"], [(10, 100, "x")]),
    ("SELECT * EXCLUDE (k) FROM t JOIN u USING (k) WHERE w = 100", ["v", "w", "n"], [(10, 100, "x")]),
    ("SELECT * EXCLUDE (u.k) FROM t JOIN u USING (k) WHERE w = 100", ["k", "v", "w", "n"], [(1, 10, 100, "x")]),
    ("SELECT DISTINCT * EXCLUDE (w, n) FROM u ORDER BY k", ["k"], [(1,), (2,), (5,)]),
    ("SELECT * EXCLUDE (n), count(*) AS c FROM u GROUP BY ALL ORDER BY k", ["k", "w", "c"],
     [(1, 100, 1), (2, 200, 1), (5, 500, 1)]),
    # REPLACE keeps the column's place, and its expression reads the input columns.
    ("SELECT * REPLACE (w + 1 AS w) FROM u WHERE k = 1", ["k", "w", "n"], [(1, 101, "x")]),
    ("SELECT * REPLACE w + 1 AS w FROM u WHERE k = 1", ["k", "w", "n"], [(1, 101, "x")]),
    ("SELECT * REPLACE (k + 1 AS k, k * 10 AS W) FROM u WHERE k = 2", ["k", "W", "n"], [(3, 20, "y")]),
    ("SELECT * EXCLUDE (n) REPLACE (coalesce(v, 0) AS v) FROM (SELECT t.*, n FROM t LEFT JOIN u USING (k)) z ORDER BY k",
     ["k", "v"], [(1, 10), (2, 20), (3, 0)]),
    ("SELECT u.* REPLACE (upper(n) AS n) FROM u WHERE n = 'x'", ["k", "w", "n"], [(1, 100, "X")]),
    ("SELECT * REPLACE (max(w) OVER () AS w) FROM u ORDER BY k", ["k", "w", "n"],
     [(1, 500, "x"), (2, 500, "y"), (5, 500, None)]),
    ("SELECT * REPLACE ((SELECT max(v) FROM t) AS w) FROM u WHERE k = 5", ["k", "w", "n"], [(5, 20, None)]),
    ("SELECT * REPLACE (n LIKE 'x!%' ESCAPE '!' AS n) FROM u WHERE k = 1", ["k", "w", "n"], [(1, 100, False)]),
    ("SELECT k FROM t WHERE k IN (SELECT * EXCLUDE (w, n) FROM u) ORDER BY k", ["k"], [(1,), (2,)]),
])
def test_sql_star_modifiers(session, duck, sql, names, want):
    check(session, duck, sql, names, want)


@pytest.mark.parametrize("sql, message", [
    ("SELECT * EXCLUDE (nope) FROM u", "'nope' in EXCLUDE"),
    ("SELECT t.* EXCLUDE (w) FROM t JOIN u USING (k)", "'w' in EXCLUDE"),
    ("SELECT * REPLACE (1 AS nope) FROM u", "'nope' in REPLACE"),
    ("SELECT * EXCLUDE (k, K) FROM u", "(?i)'k' is listed twice"),
    ("SELECT * REPLACE (1 AS k, 2 AS k) FROM u", "'k' is listed twice"),
    ("SELECT * EXCLUDE (k) REPLACE (1 AS k) FROM u", "'k' is listed twice"),
    ("SELECT * EXCLUDE (k, v) FROM t", "no visible columns"),
    ("SELECT * EXCLUDE () FROM t", "expected identifier"),
    ("SELECT * REPLACE (k + 1) FROM t", "expected keyword as"),
    # DuckDB replaces the first k and drops the other one without a word.
    ("SELECT * REPLACE (9 AS k) FROM t JOIN u ON t.k = u.k", "'k' in REPLACE .* more than one"),
])
def test_sql_star_modifier_errors(session, sql, message):
    with pytest.raises(ValueError, match=message):
        session.sql(sql)


@pytest.mark.parametrize("star, message", [
    ("* EXCLUDE (nope)", "'nope' in EXCLUDE"),
    ("* REPLACE (1 AS nope)", "'nope' in REPLACE"),
    ("* REPLACE (nope + 1 AS w)", "unknown column: nope"),
    ("z.*", "unknown table qualifier"),
])
def test_sql_star_in_a_correlated_exists_is_checked(session, star, message):
    # EXISTS never evaluates its SELECT list, but a mistake in it must not go unnoticed.
    subquery = f"EXISTS (SELECT {star} FROM u WHERE u.k = t.k)"
    for sql in (f"SELECT k FROM t WHERE {subquery}", f"SELECT k, {subquery} FROM t"):
        with pytest.raises(ValueError, match=message):
            session.sql(sql)


@pytest.mark.parametrize("sql, names, want", [
    ("SELECT k FROM t WHERE EXISTS (SELECT * EXCLUDE (n) REPLACE (w + t.v AS w) FROM u WHERE u.k = t.k) ORDER BY k",
     ["k"], [(1,), (2,)]),
    ("SELECT k FROM t WHERE EXISTS (SELECT u.* FROM u WHERE u.k = t.k) ORDER BY k", ["k"], [(1,), (2,)]),
    ("FROM t ORDER BY k", ["k", "v"], [(1, 10), (2, 20), (3, None)]),
    ("FROM t WHERE k > 1 ORDER BY k DESC LIMIT 1", ["k", "v"], [(3, None)]),
    ("FROM t SELECT v WHERE k = 1", ["v"], [(10,)]),
    ("FROM t SELECT DISTINCT k % 2 AS odd ORDER BY odd", ["odd"], [(0,), (1,)]),
    ("FROM t SELECT k % 2 AS odd, count(*) AS c GROUP BY 1 HAVING count(*) > 1", ["odd", "c"], [(1, 2)]),
    ("FROM t a JOIN u b ON a.k = b.k SELECT a.v, b.w ORDER BY 1", ["v", "w"], [(10, 100), (20, 200)]),
    ("FROM t AS a, u SELECT count(*) AS c", ["c"], [(9,)]),
    ("FROM (FROM u) z SELECT z.w WHERE z.k = 5", ["w"], [(500,)]),
    ("FROM (VALUES (1, 'a')) z(p, q)", ["p", "q"], [(1, "a")]),
    ("WITH c AS (FROM t WHERE k = 2) FROM c", ["k", "v"], [(2, 20)]),
    ("FROM t SELECT k UNION ALL FROM u SELECT k ORDER BY k LIMIT 2", ["k"], [(1,), (1,)]),
    ("SELECT (FROM u SELECT max(w)) AS m, 1 IN (FROM u SELECT k) AS i, EXISTS (FROM u WHERE k = 9) AS e",
     ["m", "i", "e"], [(500, True, False)]),
    ("SELECT k FROM t WHERE EXISTS (FROM u WHERE u.k = t.k) ORDER BY k", ["k"], [(1,), (2,)]),
    ("SELECT k FROM t WHERE k > ANY (FROM u SELECT k) ORDER BY k", ["k"], [(2,), (3,)]),
    ("TABLE t ORDER BY k LIMIT 1", ["k", "v"], [(1, 10)]),
    ("TABLE t UNION ALL TABLE t ORDER BY k LIMIT 2", ["k", "v"], [(1, 10), (1, 10)]),
    ("WITH c AS (TABLE t) SELECT count(*) AS n FROM (TABLE c) z", ["n"], [(3,)]),
    ("SELECT k FROM u WHERE k IN (TABLE one) ORDER BY k", ["k"], [(1,)]),
])
def test_sql_from_first_and_table(session, duck, sql, names, want):
    check(session, duck, sql, names, want)


def test_sql_from_first_in_other_statements(session):
    session.execute("""
        CREATE VIEW big AS FROM u WHERE w > 100;
        CREATE TABLE copy AS TABLE t;
        INSERT INTO copy FROM t WHERE k = 1;
    """)
    assert rows(pa.table(session.sql("FROM big SELECT k ORDER BY k").collect())) == [(2,), (5,)]
    assert rows(pa.table(session.sql("FROM copy ORDER BY k, v").collect())) == [(1, 10), (1, 10), (2, 20), (3, None)]
    described = pa.table(session.sql("DESCRIBE FROM t SELECT v").collect()).to_pydict()
    assert described["column_name"] == ["v"]
    assert session.sql("EXPLAIN FROM t WHERE k > 1").collect().num_rows == 1


@pytest.mark.parametrize("sql, message", [
    ("FROM t SELECT k FROM u", "unexpected trailing token: 'FROM'"),
    ("TABLE t WHERE k = 1", "unexpected trailing token: 'WHERE'"),
    ("FROM t SELECT", "unexpected token"),
    ("FROM", "expected identifier"),
])
def test_sql_from_first_errors(session, sql, message):
    with pytest.raises(ValueError, match=message):
        session.sql(sql)


@pytest.mark.parametrize("sql, names, want", [
    ("SELECT k, v FROM t UNION ALL BY NAME SELECT w, k FROM u ORDER BY k, v, w", ["k", "v", "w"],
     [(1, 10, None), (1, None, 100), (2, 20, None), (2, None, 200), (3, None, None), (5, None, 500)]),
    ("SELECT 1 AS a, 'x' AS b UNION BY NAME SELECT 'x' AS b, 1 AS a", ["a", "b"], [(1, "x")]),
    ("SELECT 1 AS a, 'x' AS b UNION DISTINCT BY NAME SELECT 'y' AS B, 1 AS A ORDER BY b", ["a", "b"],
     [(1, "x"), (1, "y")]),
    ("SELECT 1 AS a UNION ALL BY NAME SELECT 2.5 AS a ORDER BY a", ["a"], [(Decimal("1.0"),), (Decimal("2.5"),)]),
    # A missing column is NULL of the other side's type.
    ("SELECT 1 AS a UNION ALL BY NAME SELECT DATE '2024-01-02' AS d ORDER BY a", ["a", "d"],
     [(1, None), (None, datetime.date(2024, 1, 2))]),
    ("SELECT 1 AS a UNION ALL BY NAME SELECT 2 AS b UNION ALL SELECT 3, 4 ORDER BY 1, 2", ["a", "b"],
     [(1, None), (3, 4), (None, 2)]),
    ("SELECT 1 AS a UNION ALL BY NAME SELECT 2 AS b UNION ALL BY NAME SELECT 3 AS c ORDER BY a, b, c",
     ["a", "b", "c"], [(1, None, None), (None, 2, None), (None, None, 3)]),
    ("SELECT NULL AS a UNION ALL BY NAME SELECT 'x' AS a, 1 AS b ORDER BY b", ["a", "b"], [("x", 1), (None, None)]),
])
def test_sql_union_by_name(session, duck, sql, names, want):
    check(session, duck, sql, names, want)


def test_sql_union_by_name_types_a_missing_column(session):
    got = pa.table(session.sql("SELECT 1 AS a UNION ALL BY NAME SELECT DATE '2024-01-02' AS d").collect())
    assert got.schema.types == [pa.int64(), pa.date32()]


@pytest.mark.parametrize("sql, error, message", [
    ("SELECT 1 AS a, 2 AS a UNION ALL BY NAME SELECT 3 AS a", ValueError, "'a' .* more than once"),
    ("SELECT 1 AS a UNION BY NAME SELECT 3 AS a, 4 AS A", ValueError, "(?i)'a' .* more than once"),
    ("SELECT 1 AS a EXCEPT BY NAME SELECT 1 AS a", ValueError, "BY NAME"),
    ("SELECT 1 AS a INTERSECT BY NAME SELECT 1 AS a", ValueError, "BY NAME"),
    ("SELECT 1 AS a UNION ALL SELECT 1 AS a, 2 AS b", ValueError, "same number of columns"),
])
def test_sql_union_by_name_errors(session, sql, error, message):
    with pytest.raises(error, match=message):
        session.sql(sql)


@pytest.mark.parametrize("word", ["exclude", "replace", "table", "by", "name"])
def test_sql_short_form_words_remain_names(session, word):
    session.register("words", pa.table({word: pa.array([1, 2], pa.int64()), "b": pa.array([True, False])}))
    for sql in (
        f"SELECT {word} FROM words WHERE {word} > 1",
        f"SELECT words.{word} FROM words WHERE ({word} IS NOT NULL) AND ({word} + 1 = 3)",
        f"SELECT 2 AS {word}",
        f"SELECT {word} FROM words WHERE NOT b AND ({word} IN (2))",
        f"SELECT max({word}) AS {word} FROM words",
        f"SELECT ({word}) FROM words ORDER BY {word} DESC LIMIT 1",
        f"SELECT {word}.{word} FROM words AS {word} WHERE ({word} BETWEEN 2 AND 3)",
    ):
        assert pa.table(session.sql(sql).collect()).to_pydict() == {word: [2]}, sql
    assert rows(pa.table(session.sql("SELECT replace('abc', 'b', 'x')").collect())) == [("axc",)]


def test_sql_star_modifier_takes_a_parameter():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", T, mode="create")
        cur.execute("SELECT * REPLACE (v + ? AS v) FROM t WHERE k = ?", (5, 2))
        assert cur.fetchall() == [(2, 25)]
        cur.execute("FROM t SELECT k + ? AS n WHERE k = ?", (5, 2))
        assert cur.fetchall() == [(7,)]
