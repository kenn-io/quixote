"""A parenthesis in FROM can begin a join or a query, also when the join begins with a subquery."""
import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

TABLES = {name: pa.table({"k": keys, f"{name}v": [10 * k for k in keys]})
          for name, keys in (("a", [1, 2, 3, 4]), ("b", [2, 3, 5]), ("c", [3, 2, 7]))}


@pytest.fixture(scope="module")
def engines():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        for name, table in TABLES.items():
            session.register(name, table)
            db.register(name, table)
        yield session, db


@pytest.mark.parametrize("source", [
    # Joins.
    "a LEFT JOIN ((SELECT * FROM b) t JOIN c ON t.k = c.k) ON a.k = t.k", "((SELECT * FROM b) t JOIN c ON t.k = c.k)",
    "(((SELECT * FROM b) t JOIN c ON t.k = c.k) JOIN a ON a.k = t.k)", "(((SELECT * FROM b) t JOIN c ON t.k = c.k))",
    "((SELECT * FROM b) CROSS JOIN c)", "((SELECT k FROM b) AS t JOIN (SELECT k FROM c) AS u USING (k))",
    "(((SELECT k FROM b)) t JOIN c USING (k))", '((SELECT k FROM b) "t 1" JOIN c ON "t 1".k = c.k)',
    "((VALUES (1), (2)) v(k) JOIN a ON v.k = a.k)", "((FROM b) t JOIN c USING (k))",
    "((WITH w AS (SELECT k FROM b) SELECT * FROM w) t NATURAL JOIN c)", "a, ((SELECT k FROM b) t JOIN c USING (k))",
    "((SELECT k, ')' AS p FROM b) t JOIN c USING (k))", "((SELECT k FROM b UNION SELECT k FROM a) t JOIN c USING (k))",
    "(((SELECT k FROM b) UNION (SELECT k FROM a)) t JOIN c USING (k))",
    # Queries.
    "((SELECT k FROM b)) t", "(((SELECT k FROM b))) t", "((SELECT k FROM b) UNION (SELECT k FROM c)) t",
    "((SELECT k FROM b) ORDER BY k LIMIT 1) t", "(((SELECT k FROM b) EXCEPT (SELECT k FROM c)) LIMIT 1) t",
])
def test_what_a_parenthesis_begins(engines, source):
    session, db = engines
    sql = f"SELECT * FROM {source} ORDER BY ALL"
    rows = pa.table(session.sql(sql).collect())
    assert list(zip(*(column.to_pylist() for column in rows.columns))) == db.execute(sql).fetchall()


@pytest.mark.parametrize("source", ["((SELECT 1)", "((SELECT 1) t JOIN)", "((SELECT 1) t JOIN a)", "((SELECT 1) t, )"])
def test_an_unfinished_one_is_an_error(engines, source):
    with pytest.raises(ValueError, match="SQL error at line 1"):
        engines[0].sql(f"SELECT * FROM {source}")
