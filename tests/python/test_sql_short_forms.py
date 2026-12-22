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
    # USING shows one merged k. It goes only when both of the columns behind it do.
    ("SELECT * EXCLUDE (u.k) FROM t LEFT JOIN u USING (k) WHERE t.k = 3", ["k", "v", "w", "n"], [(3, None, None, None)]),
    ("SELECT * EXCLUDE (t.k, u.k) FROM t JOIN u USING (k) WHERE w = 100", ["v", "w", "n"], [(10, 100, "x")]),
    ("SELECT * EXCLUDE (u.k) FROM (SELECT k, v FROM t) JOIN u USING (k) WHERE w = 100", ["k", "v", "w", "n"],
     [(1, 10, 100, "x")]),
    ("SELECT * EXCLUDE (t.k, u.k) FROM (SELECT 99 AS k), (t JOIN u USING (k)) WHERE w = 100", ["k", "v", "w", "n"],
     [(99, 10, 100, "x")]),
    ("SELECT * EXCLUDE (t.k, u.k, one.k) FROM t JOIN u USING (k) JOIN one USING (k)", ["v", "w", "n"], [(10, 100, "x")]),
    # A star may select nothing when something else is selected.
    ("SELECT * EXCLUDE (k), 7 AS x FROM one", ["x"], [(7,)]),
    ("SELECT one.* EXCLUDE (k), 7 AS x FROM one", ["x"], [(7,)]),
    ('SELECT * EXCLUDE ("a.b".c, a."b.c") FROM (SELECT 1 AS c, 2 AS d) "a.b", (SELECT 3 AS "b.c", 4 AS e) a',
     ["d", "e"], [(2, 4)]),
    ("SELECT * REPLACE (sum(w) AS w) FROM (SELECT w FROM u) z", ["w"], [(800,)]),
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


def test_sql_exclude_keeps_a_merged_column_with_a_source_left(session):
    # DuckDB returns the same values but moves k to the place of the column that is left.
    for sql in ("SELECT * EXCLUDE (t.k) FROM t JOIN u USING (k) WHERE w = 100",
                "SELECT * EXCLUDE (t.k, u.k) FROM t JOIN u USING (k) JOIN one USING (k)"):
        got = pa.table(session.sql(sql).collect())
        assert (got.column_names, rows(got)) == (["k", "v", "w", "n"], [(1, 10, 100, "x")]), sql


@pytest.mark.parametrize("sql, message", [
    ("SELECT * EXCLUDE (nope) FROM u", "'nope' in EXCLUDE"),
    ("SELECT t.* EXCLUDE (w) FROM t JOIN u USING (k)", "'w' in EXCLUDE"),
    ("SELECT * REPLACE (1 AS nope) FROM u", "'nope' in REPLACE"),
    ("SELECT * EXCLUDE (k, K) FROM u", "(?i)'k' is listed twice"),
    ("SELECT * REPLACE (1 AS k, 2 AS k) FROM u", "'k' is listed twice"),
    ("SELECT * EXCLUDE (k) REPLACE (1 AS k) FROM u", "'k' is listed twice"),
    ("SELECT * EXCLUDE (k, v) FROM t", "SELECT list cannot be empty"),
    ("SELECT t.* EXCLUDE (k, v) FROM t", "SELECT list cannot be empty"),
    ("SELECT z.* EXCLUDE (k) FROM t", "unknown table qualifier in z"),
    # A column the planner added is not one the user can name.
    ("SELECT * EXCLUDE (__one)", "'__one' in EXCLUDE|no visible columns"),
    ("SELECT * REPLACE (sum(v) AS v) FROM t", "'t.k' must appear in the GROUP BY"),
    ("SELECT *, count(*) FROM t", "'t.k' must appear in the GROUP BY"),
    ("FROM t GROUP BY k", "'t.v' must appear in the GROUP BY"),
    ("SELECT * EXCLUDE () FROM t", "expected identifier"),
    ("SELECT * REPLACE (k + 1) FROM t", "expected keyword as"),
    # DuckDB replaces the first k and drops the other one without a word.
    ("SELECT * REPLACE (9 AS k) FROM t JOIN u ON t.k = u.k", "'k' in REPLACE .* more than one"),
])
def test_sql_star_modifier_errors(session, sql, message):
    with pytest.raises(ValueError, match=message):
        session.sql(sql)


@pytest.mark.parametrize("order", ["nope", "w + nope", "w + no_such_function(1)"])
def test_sql_order_by_in_a_correlated_exists_is_checked(session, order):
    with pytest.raises((ValueError, NotImplementedError), match="unknown column: nope|unknown SQL function"):
        session.sql(f"SELECT k FROM t WHERE EXISTS (SELECT * FROM u WHERE u.k = t.k ORDER BY {order})")


@pytest.mark.parametrize("star, error, message", [
    ("z.*", ValueError, "unknown table qualifier"),
    # One group for each outer row makes EXISTS true for all of them, matched or not.
    ("*, count(*)", ValueError, "'u.k' must appear in the GROUP BY"),
    ("* EXCLUDE (n)", NotImplementedError, "EXCLUDE and REPLACE are not supported in a correlated EXISTS"),
    ("u.* REPLACE (1 AS w)", NotImplementedError, "EXCLUDE and REPLACE are not supported in a correlated EXISTS"),
])
def test_sql_star_in_a_correlated_exists_is_checked(session, star, error, message):
    # EXISTS never evaluates its SELECT list, but a mistake in it must not go unnoticed.
    subquery = f"EXISTS (SELECT {star} FROM u WHERE u.k = t.k)"
    for sql in (f"SELECT k FROM t WHERE {subquery}", f"SELECT k, {subquery} FROM t"):
        with pytest.raises(error, match=message):
            session.sql(sql)


@pytest.mark.parametrize("sql, names, want", [
    ("SELECT k FROM t WHERE EXISTS (SELECT u.* FROM u WHERE u.k = t.k) ORDER BY k", ["k"], [(1,), (2,)]),
    ("SELECT k FROM t WHERE EXISTS (SELECT * EXCLUDE (n) FROM u WHERE w > 200) ORDER BY k", ["k"], [(1,), (2,), (3,)]),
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
    explained = [pa.table(session.sql(f"EXPLAIN {q}").collect()).to_pydict()
                 for q in ("FROM t WHERE k > 1", "SELECT * FROM t WHERE k > 1")]
    assert explained[0] == explained[1]


@pytest.mark.parametrize("columns, query, want", [
    # An empty star shifts what is written after it, so the third item is not the third column.
    ("a BIGINT, b BIGINT, c VARCHAR", "SELECT t.*, 'x', t.* EXCLUDE (k, v) FROM t", [(1, 10, "x")]),
    ("a VARCHAR, b BIGINT, c BIGINT", "SELECT t.* EXCLUDE (k, v), 'x', t.* FROM t", [("x", 1, 10)]),
    ("a BIGINT, b BIGINT", "SELECT t.* EXCLUDE (k, v), k, NULL, t.* EXCLUDE (k, v) FROM t", [(1, None)]),
    # A constant takes its column's type before the first star and after the last one.
    ("a DATE, b BIGINT, c BIGINT", "SELECT NULL, t.* FROM t", [(None, 1, 10)]),
    ("a BIGINT, b BIGINT, c DATE", "SELECT t.*, NULL FROM t", [(1, 10, None)]),
    ("a DATE, b BIGINT, c BIGINT, d DATE", "SELECT '2024-01-02', t.*, '2024-01-03' FROM t",
     [(datetime.date(2024, 1, 2), 1, 10, datetime.date(2024, 1, 3))]),
    ("a DATE, b DATE", "SELECT NULL, t.* EXCLUDE (k, v), '2024-01-03' FROM t", [(None, datetime.date(2024, 1, 3))]),
    ("a BIGINT, b DATE", "SELECT one.*, NULL FROM one", [(1, None)]),
])
def test_sql_insert_puts_a_constant_beside_a_star_in_its_column(session, duck, columns, query, want):
    if "one" not in query:
        query += " WHERE k = 1"
    try:
        for engine in (duck, session):
            engine.execute(f"CREATE TABLE dst ({columns})")
            engine.execute(f"INSERT INTO dst {query}")
        assert duck.execute("SELECT * FROM dst").fetchall() == want
        assert rows(pa.table(session.sql("SELECT * FROM dst").collect())) == want
    finally:
        duck.execute("DROP TABLE dst")


def test_sql_insert_types_a_parameter_beside_a_star():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", T.slice(0, 1), mode="create")
        cur.execute("CREATE TABLE dst (a BIGINT, b BIGINT, c DATE)")
        day = datetime.date(2024, 1, 2)
        after = "INSERT INTO dst SELECT t.*, ? FROM t"
        assert cur.adbc_prepare(after).field(0).type == pa.date32()
        cur.execute(after, (day,))
        # Between two stars the place is not known, and an integer does not become a DATE.
        cur.execute("INSERT INTO dst (a, c, b) SELECT t.* EXCLUDE (k, v), k, CAST(? AS DATE), t.* EXCLUDE (k) FROM t", (day,))
        cur.execute("SELECT * FROM dst")
        assert cur.fetchall() == [(1, 10, day), (1, 10, day)]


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
    ("(SELECT 1 AS a, 2 AS a LIMIT 1) UNION ALL BY NAME SELECT 3 AS a", ValueError, "'a' .* more than once"),
    ("(SELECT 1 AS a, 1 AS a LIMIT 1) UNION ALL BY NAME SELECT 3 AS a", ValueError, "'a' .* more than once"),
    ("SELECT 1 AS a UNION BY NAME (WITH x AS (SELECT 1) SELECT 2 AS b, 3 AS b)", ValueError, "'b' .* more than once"),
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
    session.register(word, pa.table({"c": pa.array([5], pa.int64())}))
    for sql in (f"SELECT {word}.c FROM {word}", f"SELECT x.c FROM {word} x", f"FROM {word}"):
        assert pa.table(session.sql(sql).collect()).to_pydict() == {"c": [5]}, sql
    assert rows(pa.table(session.sql("SELECT replace('abc', 'b', 'x')").collect())) == [("axc",)]


@pytest.mark.parametrize("word", ["from", "table"])
def test_sql_from_and_table_stay_column_names_in_parentheses(session, word):
    # Other engines reserve both. Mail and graph tables have a "from" column, and 0.5.1 took it.
    session.register("edges", pa.table({word: pa.array([1, 2], pa.int64()), "b": pa.array([True, False])}))
    for expr, want in {
        f"({word})": [1, 2], f"({word} + 1)": [2, 3], f"({word}::VARCHAR)": ["1", "2"],
        f"({word} IS NOT NULL)": [True, True], f"({word} ISNULL)": [False, False],
        f"({word} IN (1, 5))": [True, False], f"({word} NOT IN (1, 5))": [False, True],
        f"({word} = 1 AND b)": [True, False], f"({word}, b) = (1, TRUE)": [True, False],
        f"2 IN ({word}, 7)": [False, True], f"(edges.{word} BETWEEN 1 AND 1)": [True, False],
    }.items():
        got = pa.table(session.sql(f"SELECT {expr} AS x FROM edges ORDER BY edges.{word}").collect())
        assert got.to_pydict() == {"x": want}, expr
    session.execute(f"CREATE TABLE sink ({word} BIGINT, b BOOLEAN); INSERT INTO sink ({word}, b) VALUES (4, TRUE)")
    assert rows(pa.table(session.sql("FROM sink").collect())) == [(4, True)]


@pytest.mark.parametrize("name", ["filter", "format", "set", "over", "nulls"])
def test_sql_from_first_in_parentheses_takes_any_table_name(session, name):
    session.register(name, pa.table({"c": pa.array([5], pa.int64())}))
    for sql in (f"SELECT * FROM (FROM {name}) x", f"SELECT * FROM (TABLE {name}) x", f"SELECT (FROM {name}) AS c"):
        assert pa.table(session.sql(sql).collect()).to_pydict() == {"c": [5]}, sql


def test_sql_copy_takes_a_from_first_query(session, tmp_path):
    path = tmp_path / "out.parquet"
    try:
        session.execute(f"COPY (FROM t SELECT k WHERE v = 20) TO '{path.as_posix()}'")
    except NotImplementedError:
        pytest.skip("requires Parquet")
    assert rows(pa.table(session.sql(f"FROM '{path.as_posix()}'").collect())) == [(2,)]


def test_sql_star_modifier_takes_a_parameter():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", T, mode="create")
        cur.execute("SELECT * REPLACE (v + ? AS v) FROM t WHERE k = ?", (5, 2))
        assert cur.fetchall() == [(2, 25)]
        cur.execute("FROM t SELECT k + ? AS n WHERE k = ?", (5, 2))
        assert cur.fetchall() == [(7,)]
        cur.execute("SELECT 1 AS a UNION ALL BY NAME SELECT ? AS b ORDER BY a", (9,))
        assert cur.fetchall() == [(1, None), (None, 9)]
