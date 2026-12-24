"""Subqueries nested through FROM: each level is planned a fixed number of times, whatever is around it."""
import threading
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

X = pa.table({"k": pa.array([1, 2, 3, None], pa.int64()), "w": pa.array([3, 1, 2, 2], pa.int64())})


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        s.register("x", X)
        yield s


# The innermost subquery, the one around it at each level, and the statement. x{o} is a table of the
# next query out.
EXISTS = "SELECT k FROM x x0 WHERE EXISTS ({sql})"
FORMS = {
    "EXISTS": ("SELECT k FROM x", "SELECT k FROM (SELECT k FROM x WHERE EXISTS ({sql})) q", EXISTS),
    "EXISTS in OR": ("SELECT k FROM x", "SELECT k FROM (SELECT k FROM x WHERE k > 2 OR EXISTS ({sql})) q", EXISTS),
    "EXISTS in ON": ("SELECT k FROM x",
                     "SELECT k FROM (SELECT x.k FROM x JOIN x b ON x.k = b.k AND EXISTS ({sql})) q", EXISTS),
    "EXISTS in LATERAL": ("SELECT k FROM x",
                          "SELECT l.k FROM x x{i}, LATERAL (SELECT k FROM x y WHERE y.k = x{i}.k AND EXISTS ({sql})) l", EXISTS),
    "correlated by equality": (
        "SELECT y.k FROM x y WHERE y.k = x{o}.k",
        "SELECT q.k FROM (SELECT x{i}.k FROM x x{i} WHERE EXISTS ({sql})) q WHERE q.k = x{o}.k AND q.k > 1", EXISTS),
    "correlated by another comparison": (
        "SELECT y.k FROM x y WHERE y.k < x{o}.k",
        "SELECT q.k FROM (SELECT x{i}.k FROM x x{i} WHERE EXISTS ({sql})) q WHERE q.k <= x{o}.k", EXISTS),
    "NOT EXISTS": ("SELECT y.k FROM x y WHERE y.k > x{o}.k",
                   "SELECT q.k FROM (SELECT x{i}.k FROM x x{i} WHERE NOT EXISTS ({sql})) q WHERE q.k = x{o}.k", EXISTS),
    "IN": ("SELECT k FROM x WHERE k > 1", "SELECT k FROM (SELECT k FROM x WHERE k IN ({sql})) q",
           "SELECT k FROM x WHERE k IN ({sql})"),
    "correlated IN": ("SELECT y.k FROM x y WHERE y.w = x{o}.w",
                      "SELECT q.k FROM (SELECT * FROM x x{i} WHERE x{i}.k IN ({sql})) q WHERE q.w = x{o}.w AND q.k > 1",
                      "SELECT k FROM x x0 WHERE k IN ({sql})"),
    "ALL": ("SELECT k FROM x WHERE k < 3", "SELECT k FROM (SELECT k FROM x WHERE k >= ALL ({sql})) q",
            "SELECT k FROM x WHERE k >= ALL ({sql})"),
    "ANY": ("SELECT k FROM x WHERE k > 1", "SELECT k FROM (SELECT k FROM x WHERE k < ANY ({sql}) OR k = 3) q",
            "SELECT k FROM x WHERE k = ANY ({sql})"),
    "one value": ("SELECT max(k) FROM x", "SELECT max(q.k) FROM (SELECT k FROM x WHERE k <= ({sql})) q",
                  "SELECT k FROM x WHERE k = ({sql})"),
    "one value in SELECT": ("SELECT min(w) FROM x", "SELECT max(q.z) FROM (SELECT ({sql}) + 0 * k AS z FROM x) q",
                            "SELECT k, ({sql}) AS z FROM x"),
}


def nest(form, levels):
    sql, level, statement = form
    sql = sql.format(o=levels)
    for i in range(levels, 0, -1):
        sql = level.format(sql=sql, i=i, o=i - 1)
    return statement.format(sql=sql)


@pytest.mark.parametrize("form", FORMS.values(), ids=FORMS)
def test_nested_subqueries_match_duckdb(session, form):
    import duckdb

    sql = nest(form, 3)
    with duckdb.connect(config={"threads": 1}) as con:
        con.register("x", X)
        expected = con.sql(sql).fetchall()
    rows = [tuple(r.values()) for r in pa.table(session.sql(sql).collect()).to_pylist()]
    assert sorted(rows, key=str) == sorted(expected, key=str)


def with_large_stack(work, kib=32 << 10):
    """The statements below need up to 1 MiB of stack, which is all that some threads have."""
    before = threading.stack_size(kib << 10)
    try:
        with ThreadPoolExecutor(1) as pool:
            return pool.submit(work).result()
    finally:
        threading.stack_size(before)


# Planning a level twice for each one around it would take 2^24 steps here.
@pytest.mark.parametrize("form", FORMS.values(), ids=FORMS)
def test_deeply_nested_subqueries_are_planned(session, form):
    with_large_stack(lambda: session.sql(nest(form, 24)))


# Each level uses the subquery inside it twice, so 15 levels ask for more than 2^15 of them.
@pytest.mark.parametrize("level", [
    "SELECT EXISTS ({sql}) AS a FROM x WHERE a",
    "SELECT row_number() OVER w + rank() OVER w FROM x WINDOW w AS (PARTITION BY EXISTS ({sql}))",
    "SELECT EXISTS ({sql}) AS a FROM x x{i} WHERE x{i}.k = x{o}.k AND a AND a",
    "SELECT EXISTS ({sql}) AS a FROM x x{i} WHERE x{i}.k = x{o}.k AND (a OR a)",
    "SELECT x{i}.k FROM x x{i} WHERE x{i}.k = x{o}.k AND x{i}.k IN ({sql}) AND x{i}.k IN ({sql})",
], ids=["alias", "window", "exists", "exists or", "in"])
def test_repeated_subqueries_have_a_limit(session, level):
    def nested(levels):
        sql = f"SELECT x{levels}.k FROM x x{levels}"
        for i in range(levels - 1, 0, -1):
            sql = level.format(sql=sql, i=i, o=i - 1)
        return f"SELECT k FROM x x0 WHERE k > 0 AND EXISTS ({sql})"

    assert with_large_stack(lambda: session.sql(nested(6)).collect()).num_rows == 3
    with pytest.raises(ValueError, match="more than 20000 SELECTs to plan.*temporary table"):
        with_large_stack(lambda: session.sql(nested(16)))


@pytest.mark.parametrize("statement, level", [
    ("{sql}", "SELECT EXISTS ({sql}) AS a FROM x WHERE a"),
    ("SELECT k FROM x x0 WHERE EXISTS ({sql})", "SELECT EXISTS ({sql}) AS a FROM x x{i} WHERE x{i}.k = x{o}.k AND a AND a"),
], ids=["alias", "correlated"])
def test_a_statement_with_two_faults_has_one_error(session, statement, level):
    """It repeats its subqueries too often. For a small stack it can also nest too deeply, which depends on the compiler."""
    sql = "SELECT 1 FROM x"
    for i in range(40, 0, -1):
        sql = level.format(sql=sql, i=i, o=i - 1)
    too_many = "more than 20000 SELECTs to plan"
    for kib, error in ((512, f"SQL nesting depth exceeds limit|{too_many}"), (65536, too_many)):
        with pytest.raises(ValueError, match=error):
            with_large_stack(lambda: session.sql(statement.format(sql=sql)), kib)


@pytest.mark.parametrize("view", [
    "SELECT k FROM x WHERE EXISTS (SELECT 1 FROM v{next} WHERE v{next}.k = x.k)",
    "SELECT x.k FROM x, LATERAL (SELECT k FROM v{next} WHERE v{next}.k = x.k) l",
    "SELECT k FROM x WHERE k IN (SELECT k FROM v{next})",
], ids=["EXISTS", "LATERAL", "IN"])
def test_views_over_views_are_planned(view):
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
        s.execute("CREATE TABLE x (k BIGINT)")
        s.execute("INSERT INTO x VALUES (1), (2), (3), (NULL)")
        s.execute("CREATE VIEW v24 AS SELECT k FROM x WHERE k > 1")
        for i in range(23, 0, -1):
            create = f"CREATE VIEW v{i} AS {view.format(next=i + 1)}"
            with_large_stack(lambda: s.execute(create))
        rows = with_large_stack(lambda: s.sql("SELECT * FROM v1").collect())
        assert sorted(pa.table(rows)["k"].to_pylist()) == [2, 3]


# The two views have the same text. In the first, a is a column of the stored table s. The temporary s has
# no such column, so in the second a is t.a.
def test_two_views_with_one_text_settle_their_own_names():
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
        text = "SELECT t.a FROM t, LATERAL (SELECT count(*) AS n FROM s WHERE a = 1) l WHERE n > 0"
        s.execute("CREATE TABLE t AS SELECT 1 AS a UNION ALL SELECT 5")
        s.execute("CREATE TABLE s AS SELECT 1 AS a")
        s.execute(f"CREATE VIEW stored AS {text}")
        s.execute("CREATE TEMP TABLE s AS SELECT 7 AS c")
        s.execute(f"CREATE TEMP VIEW temporary AS {text}")
        rows = s.sql("SELECT 'stored' AS v, a FROM stored UNION ALL SELECT 'temporary', a FROM temporary ORDER BY ALL")
        assert [tuple(r.values()) for r in pa.table(rows.collect()).to_pylist()] == [
            ("stored", 1), ("stored", 5), ("temporary", 1)]
