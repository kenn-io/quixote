"""SELECT aliases in later items, WHERE, HAVING and ORDER BY, names that outputs share, and ORDER BY ALL."""
import threading
from concurrent.futures import ThreadPoolExecutor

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


def test_sql_select_item_keeps_its_own_label(session):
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


@pytest.mark.parametrize("sql", [
    "SELECT k AS x, v AS X FROM t ORDER BY x",
    "SELECT *, v AS k FROM t ORDER BY k",
    "SELECT * FROM t JOIN u ON t.k = u.k ORDER BY k",
    "SELECT t.k, u.k FROM t LEFT JOIN u ON t.k = u.k ORDER BY k DESC",
    "SELECT sum(v) AS x, sum(k) AS x FROM t GROUP BY k ORDER BY x",
    "SELECT row_number() OVER (ORDER BY k) AS x, row_number() OVER (ORDER BY v) AS x FROM t ORDER BY x",
    "SELECT DISTINCT k AS x, v AS x FROM t ORDER BY x",
    "SELECT DISTINCT ON (x) k AS x, v AS x FROM t",
    "SELECT 1 AS x, 1.0 AS x ORDER BY x",
    # A set operation takes its names from the first query.
    "SELECT k AS x, v AS x FROM t UNION ALL SELECT 9, 8 ORDER BY x",
    "SELECT k AS x, v AS x FROM t UNION SELECT 9, 8 EXCEPT SELECT 3, 50 ORDER BY x",
    "(SELECT k AS x, v AS x FROM t ORDER BY 2 LIMIT 3) ORDER BY x",
    "(SELECT k AS x, v AS x FROM t UNION ALL SELECT 9, 8 LIMIT 3) ORDER BY x",
    "SELECT k AS x, k AS x FROM t UNION ALL SELECT 9, 8 ORDER BY x",
    "(SELECT k AS x, k AS x, v AS x FROM t LIMIT 3) ORDER BY x",
    # So do the clauses after a query in parentheses, even when the outputs are equal.
    "(SELECT k AS x, k AS x FROM t LIMIT 3) ORDER BY x",
    "(SELECT k AS x, k AS x FROM t LIMIT 3) UNION ALL SELECT 9, 8 ORDER BY x",
    "SELECT rank() OVER (ORDER BY k) AS x, rank() OVER (ORDER BY t.v) AS x FROM t ORDER BY x",
])
def test_sql_ordering_refuses_a_name_two_outputs_share(session, sql):
    with pytest.raises(ValueError, match="ambiguous alias: (x|k)"):
        session.sql(sql)


def test_sql_ambiguous_output_error_names_the_positions(session):
    with pytest.raises(ValueError, match="outputs 2 and 3.*ORDER BY 2.*different aliases"):
        session.sql("SELECT k, v AS x, k AS x FROM t ORDER BY x")
    with pytest.raises(ValueError, match=r"outputs 1 and 2.*DISTINCT ON \(1\).*different aliases"):
        session.sql("SELECT DISTINCT ON (x) k AS x, v AS x FROM t")


# Outputs that repeat one expression share its values, so the name is not ambiguous.
@pytest.mark.parametrize("sql, want", [
    ("SELECT k AS x, k AS x FROM u ORDER BY x DESC LIMIT 2", [(5, 5), (2, 2)]),
    ("SELECT k, u.k FROM u ORDER BY k DESC LIMIT 1", [(5, 5)]),
    ("SELECT *, k FROM u ORDER BY k DESC LIMIT 1", [(5, 500, 5)]),
    ("SELECT k + 1 AS x, u.K + 1 AS x FROM u ORDER BY x DESC LIMIT 1", [(6, 6)]),
    ("SELECT sum(v) AS x, sum(t.v) AS x FROM t GROUP BY k ORDER BY x LIMIT 1", [(30, 30)]),
    ("SELECT * FROM t JOIN u USING (k) ORDER BY k, v, w LIMIT 1", [(1, 10, 100)]),
    ("SELECT DISTINCT ON (x) k AS x, k AS x FROM u ORDER BY x", [(1, 1), (2, 2), (5, 5)]),
    ("SELECT k AS x, k AS x FROM u ORDER BY -x LIMIT 1", [(5, 5)]),
    ("SELECT k AS x, k AS x, x + 1 FROM u WHERE x > 2", [(5, 5, 6)]),
    ("SELECT k AS x, k AS x, count(*) FROM u GROUP BY x HAVING x > 1 ORDER BY x", [(2, 2, 2), (5, 5, 1)]),
    ("SELECT k + 1 AS x, u.k + 1 AS x, count(*) FROM u GROUP BY x ORDER BY x", [(2, 2, 1), (3, 3, 2), (6, 6, 1)]),
    ("SELECT u.k + 1, count(*) FROM u GROUP BY k + 1 ORDER BY 1 LIMIT 1", [(2, 1)]),
    ("SELECT count(*) FILTER (WHERE k > 1) AS x, count(*) FILTER (WHERE u.k > 1) AS x FROM u ORDER BY x", [(3, 3)]),
    ("SELECT rank() OVER (PARTITION BY k ORDER BY w) AS x, rank() OVER (PARTITION BY u.k ORDER BY u.w) AS x "
     "FROM u ORDER BY x DESC LIMIT 1", [(2, 2)]),
])
def test_sql_repeats_of_one_expression_share_a_name(session, duck, sql, want):
    check(session, duck, sql, want)


@pytest.mark.parametrize("sql, want", [
    ("SELECT k AS x, w AS x FROM u ORDER BY u.k DESC, 2 LIMIT 1", [(5, 500)]),
    ("SELECT k AS x, w AS x, -w AS y FROM u ORDER BY y LIMIT 1", [(5, 500, -500)]),
    ("SELECT 9 AS x, 8 AS y UNION ALL SELECT k AS x, w AS x FROM u ORDER BY x LIMIT 1", [(1, 100)]),
    ("SELECT k AS x, w AS x, w AS z FROM u UNION ALL SELECT 9, 8, 7 ORDER BY z LIMIT 1", [(9, 8, 7)]),
    ("(SELECT k AS x, w AS x FROM u ORDER BY 2 DESC LIMIT 2) ORDER BY 2", [(2, 201), (5, 500)]),
    ("(SELECT k AS x, k AS x FROM u ORDER BY w LIMIT 2) ORDER BY 1 DESC", [(2, 2), (1, 1)]),
    # A derived table gives its columns different names before the outer query reads them.
    ("SELECT * FROM (SELECT k AS x, -w AS x FROM u) z ORDER BY x LIMIT 1", [(1, -100)]),
])
def test_sql_ordering_beside_a_shared_name(session, duck, sql, want):
    check(session, duck, sql, want)


@pytest.mark.parametrize("sql, want", [
    # A subquery's own alias wins over a column of the outer query. The outer v is never 1 or 2.
    ("SELECT v FROM t WHERE EXISTS (SELECT u.k AS v FROM u WHERE u.k = t.k AND v = 2) ORDER BY v", [(30,), (None,)]),
    ("SELECT v FROM t WHERE NOT EXISTS (SELECT u.k AS v FROM u WHERE u.k = t.k AND v = 2) ORDER BY v",
     [(10,), (20,), (50,), (60,)]),
    ("SELECT v FROM t WHERE k IN (SELECT u.k AS v FROM u WHERE u.k = t.k AND v = 1) ORDER BY v", [(10,), (20,)]),
    ("SELECT v, (SELECT max(w) AS v FROM u WHERE u.k = t.k HAVING v > 150) FROM t WHERE v < 40 ORDER BY v",
     [(10, None), (20, None), (30, 201)]),
    ("SELECT v FROM t WHERE EXISTS (SELECT u.k AS v, sum(w) OVER p FROM u WINDOW p AS (PARTITION BY v)) AND k = 3",
     [(50,)]),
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


def test_sql_a_path_to_a_field_is_named_after_its_last_part(session, duck):
    r = pa.table({"g": [1, 1, 2], "v": [5, 6, 1], "s": [{"v": 3, "Big": 4, "n": {"w": 7}}] * 3})
    session.register("r", r)
    duck.register("r", r)
    for item in ("r.s.v", "R.S.V", "r . s . v", "(r.s.v)", 'r.s."Big"', "s.n.w", "r.s.n.w", "(r.s).v", "(s.n).w", "r.s['v']"):
        assert pa.table(session.sql(f"SELECT {item} FROM r").collect()).column_names == [column[0] for column in duck.execute(f"SELECT {item} FROM r").description]
    for sql in (
        "SELECT q.v FROM (SELECT r.s.v FROM r) q",
        # Without the name in the derived table, the outer v would be meant, and no maximum is larger than itself.
        "SELECT g FROM r GROUP BY g HAVING max(r.v) > (SELECT max(v) + 1 FROM (SELECT r.s.v FROM r LIMIT 1) q)",
    ):
        assert rows(session, sql) == duck.execute(sql).fetchall()


@pytest.mark.parametrize("sql, want", [
    ("SELECT k, v FROM t ORDER BY ALL", [(1, 10), (1, 20), (2, 30), (2, None), (3, 50), (None, 60)]),
    ("SELECT k, v FROM t ORDER BY ALL DESC", [(3, 50), (2, 30), (2, None), (1, 20), (1, 10), (None, 60)]),
    ("SELECT k, v FROM t ORDER BY ALL DESC NULLS FIRST LIMIT 3", [(None, 60), (3, 50), (2, None)]),
    ("SELECT * FROM u ORDER BY ALL DESC LIMIT 1 OFFSET 1", [(2, 201)]),
    ("SELECT k, count(*) FROM t GROUP BY ALL ORDER BY ALL", [(1, 2), (2, 2), (3, 1), (None, 1)]),
    ("SELECT DISTINCT k FROM u ORDER BY ALL", [(1,), (2,), (5,)]),
    ("SELECT 'x', 2, k FROM u ORDER BY ALL DESC LIMIT 1", [("x", 2, 5)]),
    ("SELECT k, v FROM t WHERE k = 2 UNION ALL SELECT k, w FROM u WHERE k = 2 ORDER BY ALL DESC",
     [(2, 201), (2, 200), (2, 30), (2, None)]),
    ("VALUES (2, 'a'), (1, 'b'), (1, 'a') ORDER BY ALL", [(1, "a"), (1, "b"), (2, "a")]),
    ("SELECT k FROM t WHERE EXISTS (SELECT w FROM u WHERE u.k = t.k ORDER BY ALL) AND v > 10 ORDER BY ALL",
     [(1,), (2,)]),
])
def test_sql_order_by_all(session, duck, sql, want):
    check(session, duck, sql, want)


def test_sql_a_view_read_twice_names_its_outputs(session):
    # The name of an expression without an alias is its text, which belongs to the view.
    session.execute("CREATE TEMP VIEW unnamed AS SELECT k, abs(v) + 1234567 FROM t")
    session.execute("CREATE TEMP VIEW nested AS SELECT a.k, a.k * 1000000 + 7 FROM unnamed a JOIN unnamed b ON a.k = b.k")
    for view, name in (("unnamed", "abs(v) + 1234567"), ("nested", "a.k * 1000000 + 7")):
        query = f"SELECT * FROM {view} a JOIN {view} b ON a.k = b.k"
        assert pa.table(session.sql(query).collect()).column_names == ["k", name, "k_1", f"{name}_1"]
        assert pa.table(session.execute(query).table).column_names == ["k", name, "k_1", f"{name}_1"]


def test_sql_all_stays_a_column_name_when_quoted(session, duck):
    check(session, duck, 'SELECT * FROM (VALUES (1, 9), (2, 8)) z(a, "all") ORDER BY "all"', [(2, 8), (1, 9)])


def test_sql_all_stays_a_table_name_in_order_by(session):
    # DuckDB reserves the word. Quixote has always accepted it as a name.
    assert rows(session, "SELECT 1, all.k FROM u AS all ORDER BY all.k DESC LIMIT 1") == [(1, 5)]
    assert rows(session, "SELECT 1, all.w FROM u AS all ORDER BY 1, all.w DESC LIMIT 1") == [(1, 500)]
    assert rows(session, 'SELECT * FROM (VALUES (1, 9), (2, 8)) z(a, "all") ORDER BY all * -1') == [(1, 9), (2, 8)]


@pytest.mark.parametrize("sql, want", [
    ("SELECT k AS a, row_number() OVER (ORDER BY v) AS rn FROM t QUALIFY rn + a = 5", [(2, 3)]),
    ("SELECT k AS a, v FROM t QUALIFY row_number() OVER (PARTITION BY a ORDER BY v DESC) = 1 AND a < 3 ORDER BY v",
     [(1, 20), (2, 30)]),
    ("SELECT k AS a, struct_pack(x := a) AS s, row_number() OVER () AS rn FROM t "
     "QUALIFY struct_extract(struct_pack(x := a), 'x') = 3 AND rn > 0", [(3, {"x": 3}, 5)]),
])
def test_sql_qualify_uses_an_alias(session, duck, sql, want):
    check(session, duck, sql, want)


def test_sql_qualify_grouping_takes_the_name_group_by_used(session, duck):
    sql = ("SELECT k AS a, rank() OVER (ORDER BY k) AS r FROM t WHERE k < 3 GROUP BY a "
           "QUALIFY grouping(a) = 0 AND r = 2")
    check(session, duck, sql, [(2, 2)])


def test_sql_alias_wins_over_a_name_the_planner_made_up(session, duck):
    check(session, duck, "SELECT 42 AS __one, __one + 1 WHERE __one = 42", [(42, 43)])
    # The query around this subquery has no FROM.
    check(session, duck, "SELECT (SELECT count(*) FROM (SELECT count(*) OVER () AS __one FROM t QUALIFY __one > 1) s) > 1",
          [(True,)])
    # DuckDB does not take an alias in this place at all.
    assert rows(session, "SELECT EXISTS (SELECT 42 AS __one FROM t HAVING sum(__one) > 1)") == [(True,)]
    with pytest.raises(ValueError, match="unknown column: __one"):
        session.sql("SELECT EXISTS (SELECT 1 FROM t WHERE __one = 0)")


def test_sql_alias_takes_a_parameter():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        cur.adbc_ingest("t", T, mode="create")
        cur.execute("SELECT k + ? AS a, a * 2 FROM t WHERE a = ? ORDER BY a", (10, 13))
        assert cur.fetchall() == [(13, 26)]


def test_sql_where_on_an_alias_is_pushed_down(session):
    aliased = session.sql("SELECT t.k AS a, w FROM t JOIN u ON t.k = u.k WHERE a > 1 AND w > 100").explain()
    assert aliased == session.sql("SELECT t.k AS a, w FROM t JOIN u ON t.k = u.k WHERE t.k > 1 AND w > 100").explain()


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
    ("SELECT k AS a, (SELECT max(w) FROM u WHERE u.k = a) FROM t", "unknown column: a"),
    ("SELECT k AS a, v AS a, row_number() OVER () AS r FROM t QUALIFY a = r", "ambiguous alias: a"),
    ("SELECT k, v FROM t ORDER BY ALL, k", "ORDER BY ALL cannot be combined"),
    ("SELECT k, v FROM t ORDER BY k, ALL", "ORDER BY ALL cannot be combined"),
])
def test_sql_alias_errors(session, sql, message):
    with pytest.raises(ValueError, match=message):
        session.sql(sql)


def on_a_large_stack(work):
    # The limit on nesting is lower on a thread with a small stack, such as the main thread
    # of Windows (1 MiB).
    previous = threading.stack_size(64 << 20)
    try:
        with ThreadPoolExecutor(1) as pool:
            return pool.submit(work).result()
    finally:
        threading.stack_size(previous)


def test_sql_aliases_cannot_expand_without_bound(session):
    # Each item doubles the one before it: 2^40 additions if it were written out.
    items = ", ".join(f"a{i} + a{i} AS a{i + 1}" for i in range(40))
    with pytest.raises(ValueError, match="too large"):
        session.sql(f"SELECT 1 AS a0, {items}")
    chain = ", ".join(f"a{i} + 1 AS a{i + 1}" for i in range(50))
    assert rows(session, f"SELECT a50 FROM (SELECT 0 AS a0, {chain}) z") == [(50,)]
    # Each half is within the limit on nesting; the expression they make together is not.
    half = " + 1" * 600
    assert on_a_large_stack(lambda: rows(session, f"SELECT 1{half}")) == [(601,)]
    for sql in (
        f"SELECT 1{half} AS a, a{half}",
        f"SELECT k{half} AS a, row_number() OVER () AS r FROM t QUALIFY r = a{half}",
        f"SELECT k AS a, (sum(a) OVER w){half} FROM t WINDOW w AS (PARTITION BY 1{half})",
    ):
        with pytest.raises(ValueError, match="depth limit"):
            on_a_large_stack(lambda sql=sql: session.sql(sql))


def test_sql_an_aliased_subquery_is_not_copied_without_bound(session, duck):
    check(session, duck, "SELECT * FROM (SELECT (SELECT max(w) FROM u) AS m) z", [(500,)])
    assert rows(session, "SELECT (SELECT max(w) FROM u) AS m, m + 1, m * 2") == [(500, 501, 1000)]
    items = ", ".join(f"m{i} + m{i} AS m{i + 1}" for i in range(8))
    with pytest.raises(ValueError, match="too large"):
        session.sql(f"SELECT (SELECT max(w) FROM u) AS m0, {items}")
