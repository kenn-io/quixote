"""Scalar subqueries used as one value inside OR, NOT, CASE and other expressions."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

SALES = pa.table({
    "id": pa.array([1, 2, 3, 4, 5, 6], pa.int64()),
    "k": pa.array([1, 1, 2, 2, 3, None], pa.int64()),
    "v": pa.array([10, 20, 30, None, 50, 60], pa.int64()),
})
RATES = pa.table({
    "k": pa.array([1, 2, 2, 5], pa.int64()),
    "w": pa.array([15, 200, 40, 500], pa.int64()),
})
TABLES = {"t": SALES, "u": RATES, "e": RATES.slice(0, 0), "t0": SALES.slice(0, 0)}


def rows(result):
    return pa.table(result).to_pylist()


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt) as s:
        for name, table in TABLES.items():
            s.register(name, table)
        yield s


@pytest.fixture(scope="module")
def db():
    import duckdb

    with duckdb.connect(config={"threads": 1}) as con:
        for name, table in TABLES.items():
            con.register(name, table)
        yield con


@pytest.mark.parametrize("sql", [
    # One value under OR, NOT and CASE, with nulls in the outer column.
    "SELECT id FROM t WHERE v > (SELECT avg(w) FROM u) OR k = 1 ORDER BY id",
    "SELECT id FROM t WHERE k = 1 OR (k = 2 AND v < (SELECT min(w) FROM u WHERE w > 20)) ORDER BY id",
    "SELECT id FROM t WHERE NOT (v > (SELECT min(w) FROM u)) ORDER BY id",
    "SELECT id, CASE WHEN v > (SELECT min(w) FROM u) THEN 1 ELSE 0 END AS c FROM t ORDER BY id",
    "SELECT id, CASE k WHEN (SELECT min(k) FROM u) THEN 'first' ELSE 'other' END AS c FROM t ORDER BY id",
    "SELECT id, CASE WHEN k = 1 THEN (SELECT max(w) FROM u) ELSE v END AS c FROM t ORDER BY id",
    "SELECT id, (v > (SELECT avg(w) FROM u) OR k = 1) AS c FROM t ORDER BY id",
    "SELECT id, if(v > (SELECT min(w) FROM u), 'hi', 'lo') AS c FROM t ORDER BY id",
    "SELECT id FROM t WHERE v BETWEEN (SELECT min(w) FROM u) AND (SELECT max(w) FROM u) OR k IS NULL ORDER BY id",
    "SELECT id FROM t WHERE k IN (1, (SELECT max(k) FROM t)) OR v IS NULL ORDER BY id",
    "SELECT id FROM t WHERE (SELECT max(w) FROM u) > 100 OR (SELECT max(w) FROM u) < 0 ORDER BY id",
    # Two values, one of them itself computed with OR.
    "SELECT id FROM t WHERE v > (SELECT avg(w) FROM u WHERE k = 1 OR w > (SELECT avg(w) FROM u)) OR id = 1 ORDER BY id",
    # No rows give NULL, which OR, NOT and CASE treat as unknown. A count gives 0.
    "SELECT id FROM t WHERE v > (SELECT w FROM e) OR k = 1 ORDER BY id",
    "SELECT id FROM t WHERE NOT (v > (SELECT w FROM e)) ORDER BY id",
    "SELECT id, (v > (SELECT max(w) FROM e) OR k = 1) AS c FROM t ORDER BY id",
    "SELECT id FROM t WHERE (SELECT count(*) FROM e) = 0 AND k = 1 OR (SELECT count(w) FROM e) > 0 ORDER BY id",
    "SELECT id, CASE WHEN (SELECT w FROM e) IS NULL THEN 'none' ELSE 'some' END AS c FROM t ORDER BY id",
    # Empty outer input.
    "SELECT id FROM t0 WHERE v > (SELECT avg(w) FROM u) OR k = 1",
    "SELECT count(*) AS n FROM t0 WHERE v > (SELECT avg(w) FROM u) OR k = 1",
    # One row that is not an aggregate.
    "SELECT id FROM t WHERE v < (SELECT w FROM u ORDER BY w LIMIT 1) OR k = 3 ORDER BY id",
    "SELECT id, CASE WHEN k = 1 THEN (SELECT w FROM u WHERE k = 5) ELSE 0 END AS c FROM t ORDER BY id",
    "SELECT id, CASE WHEN k = 1 THEN (SELECT NULL) ELSE v END AS c FROM t ORDER BY id",
    # Correlated: each outer row, duplicates included, reads its own group. A missing
    # group counts 0 and sums to NULL.
    "SELECT id FROM t WHERE (SELECT count(*) FROM u WHERE u.k = t.k) = 0 OR v = 10 ORDER BY id",
    "SELECT id FROM t WHERE NOT ((SELECT count(*) FROM u WHERE u.k = t.k) > 0) ORDER BY id",
    "SELECT id FROM t WHERE v < (SELECT sum(w) FROM u WHERE u.k = t.k) OR v = 50 ORDER BY id",
    "SELECT id, CASE WHEN v > 10 THEN (SELECT sum(w) FROM u WHERE u.k = t.k) ELSE -1 END AS c FROM t ORDER BY id",
    "SELECT id, CASE WHEN k <> 2 THEN (SELECT count(w) FROM u WHERE u.k = t.k) END AS c FROM t ORDER BY id",
    # HAVING, ORDER BY, aggregate arguments, FILTER and join conditions.
    "SELECT k, sum(v) AS s FROM t GROUP BY k HAVING sum(v) > (SELECT avg(v) FROM t) OR k = 1 ORDER BY k",
    "SELECT id FROM t ORDER BY CASE WHEN v > (SELECT avg(v) FROM t) THEN 0 ELSE 1 END, id",
    "SELECT sum(CASE WHEN v > (SELECT avg(v) FROM t) THEN v ELSE 0 END) AS s FROM t",
    "SELECT sum(v) FILTER (WHERE v > (SELECT avg(v) FROM t) OR k = 1) AS s FROM t",
    "SELECT bool_or(v > (SELECT avg(v) FROM t) OR k = 9) AS s FROM t",
    "SELECT t.id, u.w FROM t JOIN u ON t.k = u.k AND (t.v > (SELECT avg(v) FROM t) OR u.w = 15) ORDER BY t.id",
    "SELECT DISTINCT ON (sum(CASE WHEN v > (SELECT avg(w) FROM u) THEN 1 ELSE 0 END)) k FROM t GROUP BY k ORDER BY 1, k",
    "SELECT k, sum(sum(v)) OVER (ORDER BY sum(CASE WHEN v > (SELECT avg(w) FROM u) THEN 1 ELSE 0 END), k) AS s "
    "FROM t GROUP BY k ORDER BY k",
    # An earlier conjunct drops the rows for which the subquery has two.
    "SELECT id FROM t WHERE k <> 2 AND v < (SELECT w FROM u WHERE u.k = t.k) ORDER BY id",
    "SELECT k, sum(v) AS s FROM t GROUP BY k HAVING k <> 2 AND sum(v) > (SELECT w FROM u WHERE u.k = t.k) ORDER BY k",
    "SELECT id FROM t QUALIFY k <> 2 AND row_number() OVER (ORDER BY id) < (SELECT w FROM u WHERE u.k = t.k) ORDER BY id",
])
def test_scalar_subquery_in_expression_matches_duckdb(session, db, sql):
    assert rows(session.sql(sql).collect()) == db.sql(sql).to_arrow_table().to_pylist()


@pytest.mark.parametrize("sql", [
    "SELECT id FROM t WHERE v > 1000 OR k = (SELECT k FROM u)",
    "SELECT CASE WHEN id = 1 THEN (SELECT k FROM u) ELSE 0 END FROM t",
    "SELECT CASE WHEN k = 2 THEN (SELECT w FROM u WHERE u.k = t.k) ELSE 0 END FROM t",
    "SELECT id FROM t WHERE v = 0 OR v > (SELECT w FROM u WHERE u.k = t.k)",
    # Row 4 has a NULL in v, which makes the result NULL whatever the subquery gives.
    "SELECT CASE WHEN k = 2 THEN v + (SELECT w FROM u WHERE u.k = t.k) ELSE 0 END FROM t WHERE id = 4",
    "SELECT id FROM t WHERE id = 4 AND (k = 9 OR (v > (SELECT w FROM u WHERE u.k = t.k)) IS NULL)",
    "SELECT CASE k WHEN (SELECT k FROM u) THEN 1 ELSE 0 END FROM t WHERE id = 6",
    "SELECT id FROM t WHERE id = 4 AND (k = 9 OR v BETWEEN (SELECT k FROM u) AND 100)",
    "SELECT id FROM t WHERE id = 4 AND (k = 9 OR v IN (1, (SELECT k FROM u)))",
    # A window function reads its input for every row, also for those that the CASE around it skips.
    "SELECT CASE WHEN k = 1 THEN sum((SELECT w FROM u WHERE u.k = t.k)) OVER () END FROM t",
    "SELECT CASE WHEN k = 1 THEN row_number() OVER (ORDER BY (SELECT w FROM u WHERE u.k = t.k)) END FROM t",
])
def test_second_row_is_an_error_where_the_value_is_used(session, db, sql):
    import duckdb

    with pytest.raises(duckdb.InvalidInputException, match="More than one row"):
        db.sql(sql).fetchall()
    with pytest.raises(ValueError, match="scalar subquery returned more than one row"):
        session.sql(sql).collect()


def test_second_row_is_checked_in_the_branch_that_case_takes(session):
    # A simple CASE gives all the values that it compares one type. As BOOLEAN, '1' equals 'true',
    # so the first branch is taken. DuckDB 2.0.1 compares them as text and takes none.
    with pytest.raises(ValueError, match="scalar subquery returned more than one row"):
        session.sql("SELECT CASE '1' WHEN 'true' THEN (SELECT k FROM u) WHEN false THEN 0 END FROM t").collect()


# DuckDB checks every subquery before it evaluates the expression, so it rejects these.
# PostgreSQL checks a subquery when a row first needs it, which is what SQL's CASE promises.
@pytest.mark.parametrize("sql, expected", [
    ("SELECT id, CASE WHEN v > 1000 THEN (SELECT k FROM u) ELSE 0 END AS c FROM t WHERE id < 3 ORDER BY id",
     [{"id": 1, "c": 0}, {"id": 2, "c": 0}]),
    ("SELECT id, CASE WHEN k <> 2 THEN (SELECT w FROM u WHERE u.k = t.k) ELSE 0 END AS c FROM t WHERE id < 6 ORDER BY id",
     [{"id": 1, "c": 15}, {"id": 2, "c": 15}, {"id": 3, "c": 0}, {"id": 4, "c": 0}, {"id": 5, "c": None}]),
    ("SELECT id FROM t WHERE id > 0 OR k = (SELECT k FROM u) ORDER BY id", [{"id": i} for i in range(1, 7)]),
    ("SELECT id FROM t WHERE id = 1 OR k = 2 OR v > (SELECT w FROM u WHERE u.k = t.k) ORDER BY id",
     [{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4}]),
    ("SELECT id FROM t WHERE id = 6 OR (k <> 2 AND v > (SELECT w FROM u WHERE u.k = t.k)) ORDER BY id",
     [{"id": 2}, {"id": 6}]),
    ("SELECT id, CASE k WHEN 2 THEN 0 WHEN 3 THEN 5 ELSE (SELECT w FROM u WHERE u.k = t.k) END AS c FROM t "
     "WHERE id < 6 ORDER BY id", [{"id": 1, "c": 15}, {"id": 2, "c": 15}, {"id": 3, "c": 0}, {"id": 4, "c": 0},
                                  {"id": 5, "c": 5}]),
    ("SELECT id, CASE k WHEN 1 THEN (SELECT w FROM u WHERE u.k = t.k) ELSE 0 END AS c FROM t WHERE id < 4 ORDER BY id",
     [{"id": 1, "c": 15}, {"id": 2, "c": 15}, {"id": 3, "c": 0}]),
    ("SELECT id, if(v > 1000, (SELECT k FROM u), 0) AS c FROM t WHERE id < 3 ORDER BY id",
     [{"id": 1, "c": 0}, {"id": 2, "c": 0}]),
    ("SELECT id, coalesce(v, (SELECT k FROM u)) AS c FROM t WHERE id < 3 ORDER BY id",
     [{"id": 1, "c": 10}, {"id": 2, "c": 20}]),
    ("SELECT id, CASE WHEN v > 1000 THEN (SELECT NULL FROM u) ELSE 0 END AS c FROM t WHERE id < 2", [{"id": 1, "c": 0}]),
    # Inside a window specification and the left side of IN.
    ("SELECT id, count(*) OVER (PARTITION BY (id > 0 OR k = (SELECT k FROM u))) AS n FROM t WHERE id < 3 ORDER BY id",
     [{"id": 1, "n": 2}, {"id": 2, "n": 2}]),
    ("SELECT id, CASE WHEN k = 1 THEN (SELECT w FROM u WHERE u.k = t.k) IN (SELECT w FROM u) ELSE false END AS c "
     "FROM t WHERE id < 4 ORDER BY id", [{"id": 1, "c": True}, {"id": 2, "c": True}, {"id": 3, "c": False}]),
    ("SELECT id FROM t WHERE (k = 2 OR v > (SELECT w FROM u WHERE u.k = t.k)) <> ANY (SELECT false) ORDER BY id",
     [{"id": 2}, {"id": 3}, {"id": 4}]),
])
def test_second_row_is_no_error_where_case_or_or_skips_the_value(session, sql, expected):
    assert rows(session.sql(sql).collect()) == expected


def test_deeply_nested_and_or_over_scalar_subqueries(session, db):
    condition = "id = 0"
    for level in range(40):
        condition = f"({condition} {'AND' if level % 2 else 'OR'} v > (SELECT w FROM u WHERE u.k = {1 + 4 * (level % 2)}))"
    sql = f"SELECT id FROM t WHERE {condition} OR id = 1 ORDER BY id"
    assert rows(session.sql(sql).collect()) == db.sql(sql).to_arrow_table().to_pylist()


def test_scalar_subquery_under_or_selects_rows_to_delete_and_update(session):
    session.execute("CREATE TABLE m AS SELECT * FROM t")
    session.execute("DELETE FROM m WHERE v > (SELECT avg(v) FROM t) OR k = 1")
    assert rows(session.sql("SELECT id FROM m ORDER BY id").collect()) == [{"id": 3}, {"id": 4}]
    session.execute("UPDATE m SET v = CASE WHEN v IS NULL THEN (SELECT max(w) FROM u) ELSE v END WHERE id = 3 OR "
                    "v IS NULL AND (SELECT count(*) FROM u) = 4")
    assert rows(session.sql("SELECT id, v FROM m ORDER BY id").collect()) == [{"id": 3, "v": 30}, {"id": 4, "v": 500}]
