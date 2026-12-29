"""Aliases with parameters, in plans, and at the limit on nesting, and columns without a name. The answers are in
tests/sql_templates/names.py and tests/sql/names/aliases.test."""
import threading
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pytest
import quixote as qe

T = pa.table({"k": pa.array([1, 1, 2, 2, 3, None], pa.int64()), "v": pa.array([10, 20, 30, None, 50, 60], pa.int64())})


@pytest.fixture
def session():
    with qe.Session() as opened:
        opened.register("t", T)
        opened.register("u", pa.table({"k": [1, 2], "w": [100, 200]}))
        yield opened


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


def test_the_first_row_of_a_subquery_can_have_a_column_without_a_name(session):
    session.register("days", pa.table({"day": range(400), "": range(1000, 1400), "x": range(400)}))
    first = "SELECT k, d.* FROM u, LATERAL (SELECT * FROM days WHERE day > u.w ORDER BY day LIMIT 1) d ORDER BY k"
    assert pa.table(session.sql(first).collect()).to_pydict() == {"k": [1, 2], "day": [101, 201], "": [1101, 1201], "x": [101, 201]}


def on_a_large_stack(work):
    # The limit on nesting is lower on a thread with a small stack, such as the main thread
    # of Windows (1 MiB).
    previous = threading.stack_size(64 << 20)
    try:
        with ThreadPoolExecutor(1) as pool:
            return pool.submit(work).result()
    finally:
        threading.stack_size(previous)


def test_two_halves_within_the_limit_on_nesting_are_too_deep_together(session):
    half = " + 1" * 600
    assert on_a_large_stack(lambda: pa.table(session.sql(f"SELECT 1{half} AS x").collect())["x"].to_pylist()) == [601]
    for sql in (
        f"SELECT 1{half} AS a, a{half}",
        f"SELECT k{half} AS a, row_number() OVER () AS r FROM t QUALIFY r = a{half}",
        f"SELECT k AS a, (sum(a) OVER w){half} FROM t WINDOW w AS (PARTITION BY 1{half})",
    ):
        with pytest.raises(ValueError, match="depth limit"):
            on_a_large_stack(lambda sql=sql: session.sql(sql))
