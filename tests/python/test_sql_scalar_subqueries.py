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
    "SELECT id FROM t WHERE id = 4 AND (k = 9 OR v IN (1, (SELECT k FROM u)))",
    # No row needs a value that has two, but the subquery is read before the expression.
    "SELECT CASE WHEN v > 1000 THEN (SELECT k FROM u) ELSE 0 END FROM t",
    "SELECT CASE WHEN k <> 2 THEN (SELECT w FROM u WHERE u.k = t.k) ELSE 0 END FROM t",
    "SELECT CASE k WHEN 2 THEN 0 ELSE (SELECT w FROM u WHERE u.k = t.k) END FROM t",
    "SELECT if(v > 1000, (SELECT k FROM u), 0) FROM t",
    "SELECT coalesce(id, (SELECT k FROM u)) FROM t",
    "SELECT id FROM t WHERE id > 0 OR k = (SELECT k FROM u)",
    "SELECT id FROM t WHERE k = 2 OR v > (SELECT w FROM u WHERE u.k = t.k)",
    "SELECT k <> 2 AND v > (SELECT w FROM u WHERE u.k = t.k) FROM t",
    "SELECT CASE WHEN k = 1 THEN sum((SELECT w FROM u WHERE u.k = t.k)) OVER () END FROM t",
])
def test_second_row_is_an_error_even_where_no_row_needs_the_value(session, db, sql):
    import duckdb

    with pytest.raises(duckdb.InvalidInputException, match="More than one row"):
        db.sql(sql).fetchall()
    with pytest.raises(ValueError, match="scalar subquery returned more than one row"):
        session.sql(sql).collect()


def test_aggregates_over_an_alias_of_a_subquery_stay_apart(session):
    # Both filters read the subquery of `n` and look alike, but the names of the fields differ. DuckDB has other names.
    filters = [f"count(*) FILTER (WHERE typeof({{'a': n}}::STRUCT({name} INT)) = 'STRUCT(a INTEGER)')" for name in "aA"]
    for order, expected in ((filters, [1, 0]), (filters[::-1], [0, 1])):
        result = rows(session.execute(f"SELECT (SELECT 1) AS n, {order[0]} AS x, {order[1]} AS y").table)
        assert result == [{"n": 1, "x": expected[0], "y": expected[1]}]
    result = rows(session.execute(f"SELECT {filters[0]} AS x, {filters[1]} AS y FROM (VALUES (1)) t(n)").table)
    assert result == [{"x": 1, "y": 0}]
    # A quoted name is a column, and there is none.
    with pytest.raises(ValueError, match="current_date"):
        session.sql('SELECT (SELECT 1) AS n, max(n + year(current_date)), min(n + year("current_date"))')


def test_a_window_reads_a_group_key_that_is_a_subquery(session, db):
    t = "(VALUES (1, 10), (1, 20), (2, 30), (3, 5)) t(k, x)"
    n = "(SELECT max(v) FROM (VALUES (1, 100), (2, 100), (3, 50)) u(j, v) WHERE u.j = t.k) AS n"
    for sql in (
        f"SELECT {n}, max(x) AS s, rank() OVER (ORDER BY n) AS r FROM {t} GROUP BY n",
        f"SELECT {n}, max(n) AS s, sum(s) OVER (ORDER BY n + 1) AS r FROM {t} GROUP BY n",
        f"SELECT {n}, max(x) AS s, rank() OVER (PARTITION BY n ORDER BY max(n)) AS r FROM {t} GROUP BY n",
        f"SELECT {n}, sum(count(*)) OVER w AS r FROM {t} GROUP BY n WINDOW w AS (ORDER BY n)",
    ):
        expected = db.execute(sql + " ORDER BY 1").fetchall()
        assert [tuple(row.values()) for row in rows(session.execute(sql + " ORDER BY 1").table)] == expected, sql
    # This one only looks like the key. The name of its field differs, so it is false for both rows.
    is_a = "typeof({{'a': n}}::STRUCT({} INT)) = 'STRUCT(a INTEGER)'"
    ranks = session.execute(f"SELECT (SELECT 1) AS n, {is_a.format('a')} AS k, i, rank() OVER (ORDER BY {is_a.format('A')} AND i = 2) AS r"
                            " FROM (VALUES (1), (2)) t(i) GROUP BY k, i ORDER BY i").table
    assert [(row["k"], row["r"]) for row in rows(ranks)] == [(True, 1), (True, 1)]


def test_a_group_key_with_a_subquery_can_name_its_column_in_another_way(session):
    # The table has a column current_date, so with quotes and without, the name means that one.
    t = "(VALUES (2000, 1), (2001, 2)) t(\"current_date\", i)"
    for names, first in ((("current_date", '"current_date"', 't."current_date"'), 2001), (("i", "t.i", "T.I"), 2)):
        for key in names:
            for name in names:
                sql = f"SELECT (SELECT 1) AS n, {key} + n AS a, {name} + n AS b FROM {t} GROUP BY a, n ORDER BY a"
                assert rows(session.execute(sql).table) == [{"n": 1, "a": first + i, "b": first + i} for i in range(2)], sql
    # Without such a column, the name in quotes is unknown.
    with pytest.raises(ValueError, match="unknown column: current_date"):
        session.sql('SELECT (SELECT 1) AS n, year(current_date) + n AS a, year("current_date") + n AS b GROUP BY a, n')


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
