"""SELECT aliases in later items, WHERE, HAVING and ORDER BY expressions, and ORDER BY ALL."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

T = pa.table({
    "k": pa.array([1, 1, 2, 2, 3, None], pa.int64()),
    "v": pa.array([10, 20, 30, None, 50, 60], pa.int64()),
})
U = pa.table({"k": pa.array([1, 2, 2, 5], pa.int64()), "w": pa.array([100, 200, 201, 500], pa.int64())})


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T)
        opened.register("u", U)
        yield opened


@pytest.fixture(scope="module")
def duck():
    import duckdb

    with duckdb.connect() as con:
        con.register("t_arrow", T)
        con.register("u_arrow", U)
        con.execute("CREATE TABLE t AS FROM t_arrow; CREATE TABLE u AS FROM u_arrow")
        yield con


def rows(session, sql):
    table = pa.table(session.sql(sql).collect())
    return list(zip(*(column.to_pylist() for column in table.columns), strict=True))


def check(session, duck, sql, want):
    assert duck.execute(sql).fetchall() == want, f"DuckDB: {sql}"
    assert rows(session, sql) == want, sql


@pytest.mark.parametrize("sql, want", [
    ("SELECT k AS a, a + 1 AS b, b * 2 FROM t WHERE v = 30", [(2, 3, 6)]),
    # An input column wins over an alias of the same name.
    ("SELECT v + 1 AS k, k + 1 FROM t WHERE v = 30", [(31, 3)]),
    ("SELECT k + 1 AS k, k AS z FROM t WHERE v = 30", [(3, 2)]),
    ('SELECT k AS "Mixed Name", "mixed name" + 1 FROM t WHERE v = 30', [(2, 3)]),
    ("SELECT 1 AS a, a + 1 AS b, b + 1", [(1, 2, 3)]),
    ("SELECT k AS a, sum(a) FROM t GROUP BY k ORDER BY 1", [(1, 2), (2, 4), (3, 3), (None, None)]),
    ("SELECT k AS a, count(*) FILTER (WHERE a > 1) FROM t GROUP BY ALL ORDER BY 1",
     [(1, 0), (2, 2), (3, 1), (None, 0)]),
    ("SELECT sum(v) AS total, total / 2 FROM t", [(170, 85.0)]),
    ("SELECT k AS a, sum(v) AS total, total + a FROM t GROUP BY a ORDER BY 1",
     [(1, 30, 31), (2, 30, 32), (3, 50, 53), (None, 60, None)]),
    ("SELECT v AS a, row_number() OVER (ORDER BY a DESC) AS rn, rn + 1 FROM t WHERE k = 1 ORDER BY 1",
     [(10, 2, 3), (20, 1, 2)]),
    ("SELECT k AS a, sum(v) OVER w FROM t WHERE k < 3 WINDOW w AS (PARTITION BY a) ORDER BY v",
     [(1, 30), (1, 30), (2, 30), (2, 30)]),
    ("SELECT k AS a, a IN (SELECT k FROM u) FROM t WHERE v > 20 ORDER BY v", [(2, True), (3, False), (None, None)]),
    ("SELECT k AS a, CASE WHEN a > 1 THEN 'x' ELSE 'y' END FROM t WHERE v < 40 ORDER BY v",
     [(1, "y"), (1, "y"), (2, "x")]),
    ("SELECT k AS current_date, current_date + 1 FROM t WHERE v = 30", [(2, 3)]),
])
def test_sql_select_item_uses_an_earlier_alias(session, duck, sql, want):
    check(session, duck, sql, want)


def test_sql_select_item_keeps_its_own_label(session, duck):
    sql = "SELECT k AS a, a + 1, a FROM u"
    assert pa.table(session.sql(sql).collect()).column_names == ["a", "a + 1", "a_1"]


@pytest.mark.parametrize("sql, want", [
    ("SELECT k, count(*) AS c FROM t GROUP BY k HAVING c > 1 ORDER BY k", [(1, 2), (2, 2)]),
    ("SELECT k, count(*) AS c FROM t GROUP BY k HAVING c > 1 AND k > 1", [(2, 2)]),
    ("SELECT count(*) AS c FROM t HAVING c > 1", [(6,)]),
    # A grouped input column wins over an alias of the same name; an ungrouped one does not.
    ("SELECT k + 1 AS k, count(*) FROM t GROUP BY t.k HAVING k > 2", [(4, 1)]),
    ("SELECT k + 1 AS k, count(*) FROM t GROUP BY 1 HAVING k > 2 ORDER BY 1", [(3, 2), (4, 1)]),
    ("SELECT k AS v, count(*) FROM t GROUP BY k HAVING v > 1 ORDER BY 1", [(2, 2), (3, 1)]),
    # Inside an aggregate the name is the input column.
    ("SELECT k, sum(v) AS v FROM t GROUP BY k HAVING sum(v) > 30 ORDER BY 1", [(3, 50), (None, 60)]),
    ("SELECT k, max(v) AS v FROM t GROUP BY k HAVING max(v) > 20 AND v < 60 ORDER BY 1", [(2, 30), (3, 50)]),
    ("SELECT k % 2 AS a, max(v) AS mx FROM t GROUP BY a HAVING mx > 20 AND a = 1", [(1, 50)]),
    ("SELECT *, count(*) AS c FROM u GROUP BY ALL HAVING k = 1 AND c = 1", [(1, 100, 1)]),
    ("SELECT k AS a, count(*) FROM t GROUP BY ROLLUP (a) HAVING a > 1 ORDER BY 1", [(2, 2), (3, 1)]),
    ("SELECT k AS a, grouping(a) AS g FROM t GROUP BY ROLLUP (a) HAVING g = 1", [(None, 1)]),
    ("SELECT k, count(*) AS c FROM t GROUP BY k HAVING c = (SELECT max(w) - 499 FROM u) ORDER BY 1",
     [(3, 1), (None, 1)]),
    ("SELECT k AS a, count(*) FROM t GROUP BY k HAVING a IN (SELECT k FROM u) ORDER BY 1", [(1, 2), (2, 2)]),
])
def test_sql_having_uses_an_alias(session, duck, sql, want):
    check(session, duck, sql, want)


@pytest.mark.parametrize("sql, want", [
    ("SELECT k + 1 AS a FROM t WHERE a > 2 ORDER BY a", [(3,), (3,), (4,)]),
    ("SELECT k + 1 AS k FROM t WHERE k > 2", [(4,)]),
    ("SELECT k AS a, a + 1 AS b FROM t WHERE b = 4", [(3, 4)]),
    ("SELECT k > 1 AND v > 20 AS ok FROM t WHERE ok", [(True,), (True,)]),
    ("SELECT t.k AS a, w FROM t JOIN u ON t.k = u.k WHERE a > 1 AND w < 201 AND v = 30", [(2, 200)]),
    ("SELECT t.k AS a, w FROM t LEFT JOIN u ON t.k = u.k WHERE a = 3", [(3, None)]),
    ("SELECT k AS a FROM t WHERE a IN (SELECT k FROM u) AND v > 10 ORDER BY 1", [(1,), (2,)]),
    ("SELECT 1 AS a WHERE a = 1", [(1,)]),
])
def test_sql_where_uses_an_alias(session, duck, sql, want):
    check(session, duck, sql, want)


@pytest.mark.parametrize("sql, want", [
    ("SELECT k AS a FROM t WHERE v < 60 ORDER BY a * -1, v LIMIT 2", [(3,), (2,)]),
    ("SELECT k AS a, count(*) FROM t GROUP BY a ORDER BY -a", [(3, 1), (2, 2), (1, 2), (None, 1)]),
    ("SELECT k AS a, count(*) FROM t GROUP BY k ORDER BY max(v) + a", [(1, 2), (2, 2), (3, 1), (None, 1)]),
    # A bare name is the output column; inside an expression the input column wins.
    ("SELECT -k AS k FROM t WHERE v < 40 ORDER BY k", [(-2,), (-1,), (-1,)]),
    ("SELECT -k AS k FROM t WHERE v < 40 ORDER BY k + 0", [(-1,), (-1,), (-2,)]),
    ("SELECT DISTINCT ON (a % 2) k AS a, v FROM t WHERE v < 60 ORDER BY v", [(1, 10), (2, 30)]),
])
def test_sql_order_by_expression_uses_an_alias(session, duck, sql, want):
    check(session, duck, sql, want)


@pytest.mark.parametrize("sql, want", [
    # A subquery's own alias wins over a column of the outer query.
    ("SELECT v FROM t WHERE EXISTS (SELECT u.k AS v FROM u WHERE v = 9)", []),
    ("SELECT v FROM t WHERE k IN (SELECT u.k AS v FROM u WHERE v = 1) ORDER BY v", [(10,), (20,)]),
    ("SELECT v FROM t WHERE EXISTS (SELECT u.k AS a FROM u WHERE a = t.k) ORDER BY v",
     [(10,), (20,), (30,), (None,)]),
    ("SELECT v FROM t WHERE (SELECT count(*) AS v FROM u WHERE u.k = t.k HAVING v > 1) = 2 ORDER BY v",
     [(30,), (None,)]),
    ("SELECT max(b) FROM (SELECT k AS a, a + 1 AS b FROM u) z", [(6,)]),
    ("SELECT v FROM t WHERE k IN (SELECT u.k AS v FROM u GROUP BY v) ORDER BY v", [(10,), (20,), (30,), (None,)]),
    ("SELECT v FROM t WHERE k IN (SELECT DISTINCT ON (v + 0) u.k AS v FROM u) ORDER BY v",
     [(10,), (20,), (30,), (None,)]),
    ("SELECT v FROM t WHERE EXISTS (SELECT DISTINCT ON (v % 2) u.k AS v FROM u) AND k = 3", [(50,)]),
])
def test_sql_alias_in_a_subquery(session, duck, sql, want):
    check(session, duck, sql, want)


@pytest.mark.parametrize("sql, want", [
    ("SELECT k AS a, struct_pack(x := a, y := a + 1) FROM t WHERE k = 3", [(3, {"x": 3, "y": 4})]),
    # The same names through a group key, an aggregate, a subquery and a pattern with ESCAPE.
    ("SELECT struct_pack(x := k, y := sum(v)) FROM t WHERE k = 1 GROUP BY k", [({"x": 1, "y": 30},)]),
    ("SELECT struct_pack(x := (SELECT max(w) FROM u)) FROM t WHERE k = 3", [({"x": 500},)]),
    ("SELECT 'a%' LIKE 'a!%' ESCAPE '!' AS a, struct_pack(x := a)", [(True, {"x": True})]),
    ("SELECT struct_extract(struct_pack(x := k), 'x') FROM t WHERE k = 1 GROUP BY k", [(1,)]),
])
def test_sql_struct_pack_keeps_its_field_names(session, duck, sql, want):
    check(session, duck, sql, want)


@pytest.mark.parametrize("sql, want", [
    ("SELECT k, v FROM t ORDER BY ALL", [(1, 10), (1, 20), (2, 30), (2, None), (3, 50), (None, 60)]),
    ("SELECT k, v FROM t ORDER BY ALL DESC", [(3, 50), (2, 30), (2, None), (1, 20), (1, 10), (None, 60)]),
    ("SELECT k, v FROM t ORDER BY ALL DESC NULLS FIRST LIMIT 3", [(None, 60), (3, 50), (2, None)]),
    ("SELECT * FROM u ORDER BY ALL DESC LIMIT 1 OFFSET 1", [(2, 201)]),
    ("SELECT k, count(*) FROM t GROUP BY ALL ORDER BY ALL", [(1, 2), (2, 2), (3, 1), (None, 1)]),
    ("SELECT DISTINCT k FROM u ORDER BY ALL", [(1,), (2,), (5,)]),
    ("SELECT 'x', 2, k FROM u ORDER BY ALL LIMIT 1", [("x", 2, 1)]),
    ("SELECT k FROM t WHERE v > 40 UNION ALL SELECT k FROM u ORDER BY ALL", [(1,), (2,), (2,), (3,), (5,), (None,)]),
    ("VALUES (2, 'a'), (1, 'b'), (1, 'a') ORDER BY ALL", [(1, "a"), (1, "b"), (2, "a")]),
    ("SELECT k FROM t WHERE EXISTS (SELECT w FROM u WHERE u.k = t.k ORDER BY ALL) AND v > 10 ORDER BY ALL",
     [(1,), (2,)]),
])
def test_sql_order_by_all(session, duck, sql, want):
    check(session, duck, sql, want)


def test_sql_all_stays_a_column_name_when_quoted(session, duck):
    check(session, duck, 'SELECT "all" FROM (VALUES (1, 9), (2, 8)) z(a, "all") ORDER BY "all"', [(8,), (9,)])


@pytest.mark.parametrize("sql, message", [
    ("SELECT a + 1, k AS a FROM t", "unknown column: a"),
    ("SELECT k AS a, v AS a, a + 1 FROM t", "ambiguous alias: a"),
    ("SELECT k AS a, v AS a FROM t WHERE a > 1", "ambiguous alias: a"),
    ("SELECT k, count(*) AS c, sum(v) AS c FROM t GROUP BY k HAVING c > 1", "ambiguous alias: c"),
    ("SELECT t.k AS k, k + 1 FROM t JOIN u ON t.k = u.k", "ambiguous column reference: k"),
    ("SELECT t.k AS k FROM t JOIN u ON t.k = u.k WHERE k > 1", "ambiguous column reference: k"),
    ("SELECT count(*) AS c FROM t WHERE c > 1", "(?i)aggregate"),
    ("SELECT row_number() OVER () AS r FROM t WHERE r = 1", "(?i)window"),
    ("SELECT k, row_number() OVER (ORDER BY k) AS r FROM t GROUP BY k HAVING r = 1", "(?i)window"),
    ("SELECT sum(v) AS s, sum(s) FROM t", "(?i)aggregate"),
    ("SELECT row_number() OVER () AS r, sum(r) OVER () FROM t", "(?i)window"),
    ("SELECT k AS a FROM t JOIN u ON a = u.k", "unknown column: a"),
    ("SELECT k, v FROM t ORDER BY ALL, k", "ORDER BY ALL cannot be combined"),
    ("SELECT k, v FROM t ORDER BY k, ALL", "ORDER BY ALL cannot be combined"),
])
def test_sql_alias_errors(session, sql, message):
    with pytest.raises(ValueError, match=message):
        session.sql(sql)


def test_sql_aliases_cannot_expand_without_bound(session):
    # Each item doubles the one before it: 2^40 additions if it were written out.
    items = ", ".join(f"a{i} + a{i} AS a{i + 1}" for i in range(40))
    with pytest.raises(ValueError, match="too large"):
        session.sql(f"SELECT 1 AS a0, {items}")
    chain = ", ".join(f"a{i} + 1 AS a{i + 1}" for i in range(50))
    assert rows(session, f"SELECT a50 FROM (SELECT 0 AS a0, {chain}) z") == [(50,)]
    # Each half is within the limit on nesting; the expression they make together is not.
    half = " + 1" * 600
    assert rows(session, f"SELECT 1{half}") == [(601,)]
    with pytest.raises(ValueError, match="depth limit"):
        session.sql(f"SELECT 1{half} AS a, a{half}")
