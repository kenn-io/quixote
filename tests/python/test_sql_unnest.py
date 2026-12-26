# SPDX-License-Identifier: MIT
"""unnest(list) in the SELECT list, in GROUP BY and in FROM, compared with DuckDB."""

import datetime

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

PAIR = pa.struct([("a", pa.int32()), ("b", pa.string())])
S = pa.table({"k": pa.array([1, 1, 2, 5], pa.int32()), "v": pa.array([7, 8, None, 3], pa.int32())})
S2 = pa.table({"id": pa.array([1, 2, 3, 5], pa.int32()), "l": pa.array([[10, 20], [], None, [10]], pa.list_(pa.int32()))})
T = pa.table(
    {
        "id": pa.array([1, 2, 3, 4, 5], pa.int32()),
        "l": pa.array([[1, 2], [], None, [None, 7], [2]], pa.list_(pa.int32())),
        "m": pa.array([["x"], ["y", "z"], None, [None], ["x", "x", "y"]], pa.list_(pa.string())),
        "p": pa.array([[{"a": 5, "b": "q"}], [], None, [None, {"a": 6, "b": None}], []], pa.list_(PAIR)),
        "n": pa.array([7, 8, 9, 1, 2], pa.int32()),
    }
)


@pytest.fixture(scope="module", params=[1, 3])
def session(request):
    with make_runtime(cpu_threads=request.param, io_threads=1) as runtime, qe.Session(runtime) as opened:
        opened.register("t", T, primary_key="id")
        opened.register("s", S)
        opened.register("s2", S2)
        yield opened


@pytest.fixture(scope="module")
def duck():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as con:
        con.register("t", T)
        con.register("s", S)
        con.register("s2", S2)
        yield con


def rows(result):
    result = pa.table(result)
    result.validate(full=True)
    return list(zip(*(column.to_pylist() for column in result.columns)))


def check(session, duck, query, ordered=False):
    ours, theirs = rows(session.sql(query).collect()), rows(duck.sql(query).to_arrow_table())
    assert ours == theirs if ordered else sorted(ours, key=repr) == sorted(theirs, key=repr)
    return ours


@pytest.mark.parametrize(
    "query",
    [
        "SELECT unnest([1, 2, 3])",
        "SELECT unnest([])",
        "SELECT unnest(NULL)",
        "SELECT unnest(NULL::INTEGER[])",
        "SELECT unnest([[1, 2], [3], NULL])",
        "SELECT unnest([DATE '2024-01-01', NULL])",
        "SELECT unlist(l) FROM t",
        "SELECT id, unnest(l) FROM t",
        "SELECT l, unnest(l), unnest(p) FROM t",
        "SELECT id, unnest(l), unnest(m), unnest(l) FROM t",
        "SELECT unnest([1, 2]), unnest([3, 4, 5]), 9",
        "SELECT unnest([id, n]) FROM t",
        # Inside an expression, and under an alias that another item uses.
        "SELECT id, unnest(l) + 1 FROM t",
        "SELECT unnest([1, 2]) + unnest([10, 20, 30])",
        "SELECT coalesce(unnest(l), 0), CASE WHEN id > 1 THEN unnest(m) END FROM t",
        "SELECT unnest(l) AS x, x + 1 AS y FROM t",
        "SELECT unnest(l) IN (1, 7), unnest(l) BETWEEN 1 AND 5 FROM t",
        # After WHERE, windows, QUALIFY and grouping.
        "SELECT unnest(l) FROM t WHERE id > 1",
        "SELECT unnest([1, 2]) WHERE false",
        "SELECT id, row_number() OVER (ORDER BY id), unnest(m) FROM t",
        "SELECT unnest(m) FROM t QUALIFY row_number() OVER (ORDER BY id DESC) = 1",
        "SELECT unnest(list(id)) FROM t",
        "SELECT g, unnest(ids) FROM (SELECT id % 2 AS g, list(id) AS ids FROM t GROUP BY g)",
        "SELECT id % 2 AS g, unnest(list(n)) FROM t GROUP BY g",
        # Before the groups when it is a key.
        "SELECT unnest(l), count(*) FROM t GROUP BY 1",
        "SELECT unnest(m) AS tag, count(*), sum(n) FROM t GROUP BY tag",
        "SELECT unnest(l) + 1 AS v, count(*) FROM t GROUP BY unnest(l) + 1 HAVING v > 2",
        "SELECT id, unnest(m), sum(n) FROM t GROUP BY id, 2",
        "SELECT unnest(m) AS tag, unnest(list(id ORDER BY id)) AS id FROM t GROUP BY tag",
        "SELECT unnest(m), id FROM t GROUP BY GROUPING SETS ((1), (2), ())",
        # Before DISTINCT and set operations.
        "SELECT DISTINCT unnest(m) FROM t",
        "SELECT DISTINCT ON (unnest(l)) unnest(l) FROM t",
        "SELECT unnest(l) FROM t UNION SELECT 5",
        "SELECT unnest(l) FROM t EXCEPT SELECT unnest([1, 7])",
        "SELECT max(v), count(*) FROM (SELECT unnest(l) AS v FROM t)",
        "SELECT a.id, b.x FROM t a JOIN (SELECT id, unnest(l) AS x FROM t) b ON a.id = b.x",
    ],
)
def test_in_the_select_list(session, duck, query):
    check(session, duck, query)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT id, unnest(m) AS v FROM t ORDER BY v, id",
        "SELECT id FROM t ORDER BY unnest(l) DESC, id",
        "SELECT unnest([id, n]) AS v, id FROM t ORDER BY v DESC, id LIMIT 3 OFFSET 1",
        "SELECT unnest(l) FROM t ORDER BY id LIMIT 2",
        "SELECT unnest(m) AS tag, count(*) AS c FROM t GROUP BY tag ORDER BY c DESC, tag",
        "SELECT x FROM t, unnest(m) AS u(x) ORDER BY id DESC, x",
    ],
)
def test_order_and_limit_come_last(session, duck, query):
    check(session, duck, query, ordered=True)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM unnest([1, 2, 3])",
        "SELECT u, unnest, u.u FROM unnest([1, 2, 3]) AS u",
        "SELECT u.x FROM unnest([1, 2, 3]) AS u(x)",
        "SELECT * FROM unnest([1, 2]) WITH ORDINALITY",
        "SELECT * FROM unnest(['a', 'b']) WITH ORDINALITY AS u(x, n)",
        "SELECT x, ordinality FROM unnest(['a', 'b']) WITH ORDINALITY AS u(x)",
        "SELECT * FROM unnest([{'a': 1, 'b': 2}, {'a': 3, 'b': 4}])",
        "SELECT x FROM unnest((SELECT list(id) FROM t)) AS u(x)",
        "SELECT x FROM unnest([3, 1, 2]) AS u(x) WHERE x IN (SELECT id FROM t WHERE id < 3)",
        "SELECT x, y FROM unnest([1, 2]) AS a(x) FULL JOIN unnest([2, 3]) AS b(y) ON x = y",
        # It reads the tables to its left, with or without LATERAL.
        "SELECT id, x FROM t, unnest(l) AS u(x)",
        "SELECT id, x FROM t CROSS JOIN unnest(t.l) AS u(x)",
        "SELECT id, x FROM t CROSS JOIN LATERAL unnest(t.l) AS u(x)",
        "SELECT id, x FROM t JOIN unnest(l) AS u(x) ON x > 1 AND id < 5",
        "SELECT id, x, n FROM t LEFT JOIN unnest(l) AS u(x) ON true",
        "SELECT id, x, o FROM t LEFT JOIN unnest(l) WITH ORDINALITY AS u(x, o) ON true WHERE x IS NULL",
        "SELECT id, count(x) FROM t LEFT JOIN unnest(l) AS u(x) ON true GROUP BY id",
        "SELECT id, x, y FROM t, unnest(l) AS u(x), unnest(m) AS v(y)",
        "SELECT id, x, y FROM t, unnest(l) AS u(x), unnest([x, 10]) AS v(y)",
        "SELECT count(*) FROM t, unnest(p)",
        "SELECT id, x FROM t, unnest([id, (SELECT max(n) FROM t)]) AS u(x)",
        # With conditions on both sides, and other tables after it.
        "SELECT id, x FROM t, unnest(l) AS u(x) WHERE id < 5 AND x > 1",
        "SELECT id, x FROM t, unnest(l) AS u(x) WHERE id = 4 OR x = 2",
        "SELECT id, x FROM t LEFT JOIN unnest(l) AS u(x) ON true WHERE id > 1",
        "SELECT t.id, x, v.id FROM t, unnest(l) AS u(x), t v WHERE v.id = x",
        "SELECT id, x, s FROM t, unnest(l) AS u(x) JOIN (VALUES (2, 'two')) AS v(k, s) ON k = x",
        "SELECT id, x, s FROM t, unnest(l) AS u(x) JOIN (VALUES (2, 'two')) AS v(n, s) ON n = x",
        "SELECT id, x, s FROM t, unnest(l) AS u(x) LEFT JOIN (VALUES (2, 'two')) AS v(n, s) ON n = x",
        "SELECT x FROM t, unnest(l) AS u(x) WHERE EXISTS (SELECT 1 FROM t v WHERE v.id = x)",
        "SELECT id, sum(x) OVER (PARTITION BY id ORDER BY o) FROM t, unnest(l) WITH ORDINALITY AS u(x, o)",
        "SELECT name, n FROM unnest(['a', 'b']) AS a(name) JOIN (VALUES ('a', 1)) AS b(name, n) USING (name)",
    ],
)
def test_in_from(session, duck, query):
    check(session, duck, query)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT id, (SELECT sum(x) FROM unnest(l) AS u(x)) FROM t",
        "SELECT id, (SELECT count(*) FROM unnest(t.l)) FROM t",
        "SELECT id, (SELECT max(x) FROM unnest(l) AS u(x) WHERE x < n) FROM t",
        "SELECT id, (SELECT sum(x) FROM unnest(l) AS u(x) WHERE x = id) FROM t",
        "SELECT id, (SELECT x FROM unnest(l) AS u(x) ORDER BY x DESC LIMIT 1) FROM t",
        "SELECT id, (SELECT list(x + n ORDER BY o) FROM unnest(l) WITH ORDINALITY AS u(x, o)) FROM t",
        "SELECT id, (SELECT sum(x) FROM unnest([id, n]) AS u(x)) FROM t",
        "SELECT id, (SELECT string_agg(upper(x), ',' ORDER BY x) FROM unnest(m) AS u(x)) FROM t",
        "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM unnest(l) AS u(x) WHERE x = 7)",
        "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM unnest(l) AS u(x) WHERE x = 7)",
        "SELECT id FROM t WHERE 7 IN (SELECT x FROM unnest(l) AS u(x))",
        "SELECT id FROM t WHERE 7 IN (SELECT unnest(l))",
        "SELECT id FROM t WHERE n NOT IN (SELECT x FROM unnest(l) AS u(x))",
        "SELECT id FROM t WHERE (SELECT count(*) FROM unnest(m)) = 2",
        # The alias of the elements can be the name of the list.
        "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM unnest(l) AS l WHERE l = 1)",
        # With other tables in the subquery, before it and after it.
        "SELECT id, (SELECT count(*) FROM t v, unnest(t.l) AS u(x) WHERE v.id = x) FROM t",
        "SELECT id, (SELECT count(*) FROM t v, unnest(v.l) AS u(x) WHERE x = t.id) FROM t",
        "SELECT id, (SELECT count(*) FROM unnest(t.l) AS u(x), t v WHERE v.id = x) FROM t",
        "SELECT id, (SELECT count(v.id) FROM unnest(t.l) AS u(x) LEFT JOIN t v ON v.id = x) FROM t",
        "SELECT id, (SELECT sum(x + y) FROM unnest(l) AS u(x), unnest([x, 10]) AS w(y)) FROM t",
        # LATERAL, and LEFT JOIN with a condition.
        "SELECT id, x FROM t, LATERAL (SELECT x + n FROM unnest(l) AS u(x)) AS v(x)",
        "SELECT id, x, c FROM t, LATERAL (SELECT x, count(*) FROM unnest(m) AS u(x) GROUP BY x) AS v(x, c)",
        "SELECT id, x FROM t LEFT JOIN unnest(l) AS u(x) ON x > 1",
        "SELECT id, x FROM t LEFT JOIN unnest(l) AS u(x) ON id < 3 AND x > 1",
        "SELECT id, x, o FROM t LEFT JOIN unnest(l) WITH ORDINALITY AS u(x, o) ON o = 1 WHERE id > 1",
        "SELECT id, x, y FROM t LEFT JOIN unnest(l) AS u(x) ON x > 1 LEFT JOIN unnest(m) AS w(y) ON y = 'x'",
        "SELECT id, unnest FROM t LEFT JOIN unnest(l) AS u ON u > 1",
        "SELECT id, x FROM t LEFT JOIN unnest(l) AS u(x) ON 1 = 1",
        "SELECT id, x FROM t LEFT JOIN unnest((SELECT t.l)) AS u(x) ON x > 1",
        "SELECT id, count(x) FROM t LEFT JOIN unnest(l) AS u(x) ON x = n GROUP BY id",
        # The name of a list can exist inside and outside of the subquery. The inner one counts.
        "SELECT t.id, (SELECT count(x) FROM s2 LEFT JOIN unnest(l) AS u(x) ON x > 15) FROM t",
        "SELECT id, (SELECT count(x) FROM t LEFT JOIN unnest(t.l) AS u(x) ON x > 1) FROM t",
        "SELECT id, (SELECT count(x) FROM t v LEFT JOIN unnest(t.l) AS u(x) ON x > 1) FROM t",
        "SELECT t.id, (SELECT count(x) FROM s, s2 JOIN unnest(l) AS u(x) ON true) FROM t",
        "SELECT t.id, (SELECT count(x) FROM s CROSS JOIN (s2 CROSS JOIN unnest(s2.l) AS u(x))) FROM t",
        # Where the outer list stands behind other tables.
        "SELECT t.id, (SELECT count(x) FROM s JOIN s2 ON k = s2.id, unnest(t.l) AS u(x)) FROM t",
        "SELECT t.id, (SELECT count(y) FROM s, unnest(t.l) AS u(x) CROSS JOIN unnest(t.m) AS w(y)) FROM t",
        "SELECT t.id, (SELECT sum(v) FROM unnest(t.l) AS u(k) JOIN s USING (k)) FROM t",
        "SELECT (SELECT count(*) FROM t a RIGHT JOIN t b ON a.id = b.id, unnest(t.l)) FROM t",
        "SELECT (SELECT count(*) FROM s, s2 JOIN unnest(t.l) ON true) FROM t",
        "SELECT (SELECT count(*) FROM s, unnest([1]) CROSS JOIN unnest(t.l)) FROM t",
        "SELECT (SELECT count(*) FROM s LEFT JOIN (s2 CROSS JOIN unnest(t.l)) ON true) FROM t",
        "SELECT id, (SELECT count(*) FROM s LEFT JOIN unnest(t.l) AS u(x) ON s.k = x) FROM t",
        # In a derived table of the subquery, and in a set operation.
        "SELECT (SELECT count(*) FROM (SELECT unnest(l))) FROM t",
        "SELECT id, (SELECT max(o) FROM (SELECT * FROM unnest(t.l) WITH ORDINALITY AS u(x, o)) q) FROM t",
        "SELECT id, (SELECT count(*) FROM (SELECT x FROM unnest(t.l) AS u(x) UNION SELECT 1) q) FROM t",
        "SELECT a.id, c FROM t a LEFT JOIN LATERAL (SELECT count(*) AS c FROM unnest(a.l) AS u(x) WHERE x > 1) q ON true",
        "SELECT k, (SELECT sum(x) FROM unnest(z.g) AS u(x)) FROM (SELECT k, list(v) AS g FROM s GROUP BY k) z",
        # A table to its left hides the list of the outer query, also behind a derived table that reads the outer query.
        "SELECT id, (SELECT sum(x) FROM s2, unnest(l) AS u(x) WHERE s2.id = t.id) FROM t",
        "SELECT id, (SELECT sum(x) FROM s2 AS t, unnest(t.l) AS u(x)) FROM t",
        "SELECT id, (SELECT sum(x) FROM (SELECT t.n AS n) q, s2, unnest(l) AS u(x)) FROM t",
        "SELECT id, (SELECT sum(x) FROM (SELECT t.n AS n) q, s2, unnest(t.l) AS u(x)) FROM t",
        # Chains, where a list in between reads a table before it.
        "SELECT (SELECT count(*) FROM s2 v, unnest(v.l) CROSS JOIN unnest(t.l)) FROM t",
        "SELECT id, (SELECT sum(x * 100 + y) FROM s2 v, unnest(v.l) AS a(x) CROSS JOIN unnest(t.l) AS b(y)) FROM t",
        "SELECT id, (SELECT count(y) FROM s2 v, unnest(v.l) AS a(x) LEFT JOIN unnest(t.l) AS b(y) ON y < x CROSS JOIN unnest(t.m) AS c(z)) FROM t",
        "SELECT id, (SELECT count(y) FROM s2 v CROSS JOIN unnest(l) AS a(x) CROSS JOIN unnest(t.l) AS b(y) CROSS JOIN unnest([x, y]) AS c(z)) FROM t",
        "SELECT id, (SELECT count(y) FROM s2 v, LATERAL (SELECT v.id + 1 AS n) q LEFT JOIN unnest(t.l) AS b(y) ON y < q.n) FROM t",
        # The names of its columns, of which one is that of a column in the plan.
        "SELECT id, (SELECT max(__list) FROM unnest(t.l) AS __list), (SELECT max(__LIST.x) FROM unnest(t.l) AS __LIST(x)) FROM t",
        "SELECT id, (SELECT max(u) FROM unnest(t.l) AS u), (SELECT max(u.unnest) FROM unnest(t.l) AS u) FROM t",
        "SELECT id, (SELECT max(unnest) FROM unnest(t.l)), (SELECT max(ordinality) FROM unnest(t.l) WITH ORDINALITY) FROM t",
        "SELECT id, (SELECT list(x) FROM unnest(t.l) AS u(x)), (SELECT first(x) FROM unnest(t.m) AS u(x)) FROM t",
    ],
)
def test_a_list_of_the_outer_query(session, duck, query):
    check(session, duck, query)


@pytest.mark.parametrize(
    "query",
    [
        # A subquery has as many rows as the elements say, and not one for each row or group.
        "SELECT id, (SELECT unnest(m)) FROM t WHERE id IN (1, 3)",
        "SELECT id, (SELECT unnest(m) LIMIT 1) IS NULL FROM t",
        "SELECT id, (SELECT unnest(list(v)) FROM s WHERE s.k = t.id) FROM t WHERE id > 2",
        "SELECT id, (SELECT unnest(list(v)) FROM s WHERE false) FROM t",
        "SELECT id, (SELECT unnest(list(v)) FROM s WHERE k = 5) FROM t",
        "SELECT id FROM t WHERE EXISTS (SELECT unnest([]))",
        "SELECT id FROM t WHERE EXISTS (SELECT unnest(s2.l) FROM s2 WHERE s2.id = t.id)",
        "SELECT id FROM t WHERE EXISTS (SELECT unnest(s2.l) + (SELECT 1) FROM s2 WHERE s2.id = t.id)",
        "SELECT id FROM t WHERE NOT EXISTS (SELECT unnest(s2.l) FROM s2 WHERE s2.id = t.id)",
        "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s2 WHERE s2.id = t.id ORDER BY unnest(s2.l))",
        "SELECT id FROM t WHERE EXISTS (SELECT unnest(list(v)) FROM s WHERE s.k = t.id)",
        "SELECT id, EXISTS (SELECT unnest(s2.l) FROM s2 WHERE s2.id = t.id) FROM t",
        "SELECT id FROM t WHERE 10 IN (SELECT unnest(s2.l) FROM s2 WHERE s2.id = t.id)",
        "SELECT id FROM t WHERE 10 NOT IN (SELECT unnest(s2.l) FROM s2 WHERE s2.id = t.id)",
        "SELECT id FROM t WHERE 7 NOT IN (SELECT unnest(list(v)) FROM s WHERE s.k = t.id)",
        "SELECT id FROM t WHERE 7 > ALL (SELECT unnest(list(v)) FROM s WHERE s.k = t.id)",
        # The key of t is not unique any more.
        "SELECT id, x, (SELECT sum(v) FROM s WHERE s.k = t.id) FROM t, unnest(m) AS u(x)",
        "SELECT v, x FROM t CROSS JOIN unnest(m) AS u(x) JOIN s ON s.k = t.id",
        "SELECT id, n, count(*) FROM t, unnest(m) GROUP BY id, n",
        "SELECT x, count(*) FROM t, unnest(l) AS u(x) WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.id AND s.v > x) GROUP BY x",
        "SELECT k, count(*) FROM (SELECT k, unnest(list(v)) FROM s GROUP BY k) GROUP BY k",
    ],
)
def test_it_changes_the_number_of_rows(session, duck, query):
    check(session, duck, query)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT (SELECT count(*) FROM t WHERE id = 5 GROUP BY unnest(l)) AS x",
        # Without a FROM of its own, such a subquery has one row, but not with these keys.
        "SELECT (SELECT t.id GROUP BY unnest([1, 2])) AS x FROM t",
        "SELECT id FROM t WHERE id = (SELECT t.id GROUP BY unnest([1, 2]))",
        "SELECT id, (SELECT t.id GROUP BY unnest([1, 1])) AS x FROM t ORDER BY id",
        "SELECT id, (SELECT t.id GROUP BY unnest([1, 2]) LIMIT 1) AS x FROM t ORDER BY id",
        "SELECT (SELECT t.id FROM unnest([1, 2])) AS x FROM t",
        "SELECT id, (SELECT count(*) FROM t u WHERE u.id = t.id AND u.id > 1 AND u.id <> 4 GROUP BY unnest(u.l)) AS x FROM t ORDER BY id",
        "SELECT id, (SELECT u.id FROM t u WHERE u.id = t.id AND u.id <> 1 AND u.id <> 4 GROUP BY u.id, unnest(u.l)) AS x FROM t ORDER BY id",
        "SELECT (SELECT count(*) FROM t GROUP BY unnest(l)) AS x",
        "SELECT id, (SELECT count(*) FROM t u WHERE u.id = t.id GROUP BY unnest(u.l)) AS x FROM t",
        "SELECT id FROM t WHERE id = (SELECT u.id FROM t u WHERE u.id = t.id GROUP BY u.id, unnest(u.l))",
    ],
)
def test_a_scalar_subquery_that_groups_by_unnest(session, duck, query):
    try:
        want = duck.execute(query).fetchall()
    except Exception as error:
        assert "More than one row" in str(error)
        with pytest.raises(ValueError, match="more than one row"):
            session.sql(query).collect()
    else:
        assert list(zip(*session.sql(query).to_arrow().to_pydict().values())) == want


@pytest.mark.parametrize("threads", [1, 8])
def test_first_and_last_go_by_the_place_of_the_element(threads):
    """Many rows have the same time. One list is long, so that the batches behind it are done before it."""
    rows = [{"g": k % 3, "t": k // 200, "l": [1000 * k + j for j in range(5000 if k == 70 else k % 4)]} for k in range(400)]
    kind = pa.schema([("g", pa.int64()), ("t", pa.int64()), ("l", pa.list_(pa.int64()))])
    table = pa.Table.from_batches(pa.Table.from_pylist(rows, kind).to_batches(max_chunksize=3))
    ends = []
    for g in range(3):
        flat = [(r["t"], x) for r in rows if r["g"] == g for x in r["l"]]
        ends.append({"g": g, "a": min(flat, key=lambda row: row[0])[1], "b": max(reversed(flat), key=lambda row: row[0])[1]})
    with make_runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
        for _ in range(20):
            session.register("s", session.from_arrow(table.to_reader()))
            query = "SELECT g, first(x ORDER BY t) AS a, last(x ORDER BY t) AS b FROM s, unnest(l) AS u(x) GROUP BY g ORDER BY g"
            assert session.sql(query).collect().to_arrow().to_pylist() == ends


def test_a_scalar_subquery_has_one_row(session):
    for query in (
        "SELECT id, (SELECT unnest(m)) FROM t",
        "SELECT id, (SELECT unnest(list(v)) FROM s WHERE s.k = t.id) FROM t",
        "SELECT id, (SELECT unnest(list(v)) FROM s) FROM t",
        "SELECT id FROM t WHERE id = (SELECT unnest([1, 2]))",
    ):
        with pytest.raises(ValueError, match="more than one row"):
            session.sql(query).collect()


def test_update_refuses_it(session):
    # One row would come twice and one not at all, with the same number of rows as before.
    session.register("rows", pa.table({"id": [1, 2], "l": pa.array([[1, 2], []], pa.list_(pa.int32()))}))
    session.execute("CREATE OR REPLACE TABLE changed AS SELECT * FROM rows")
    for query in ("UPDATE changed SET id = unnest(l)", "UPDATE changed SET id = unnest(l) + 1 WHERE id < 3"):
        with pytest.raises(ValueError, match="UPDATE values cannot use .* or unnest"):
            session.execute(query)
    for clause in ("WHEN MATCHED THEN UPDATE SET id = unnest(r.l)", "WHEN NOT MATCHED THEN INSERT VALUES (unnest(r.l), r.l)", "WHEN MATCHED AND unnest(r.l) = 1 THEN DELETE"):
        with pytest.raises(ValueError, match="MERGE cannot use .* or unnest"):
            session.execute(f"MERGE INTO changed c USING rows r ON c.id = r.id {clause}")
    assert pa.table(session.sql("SELECT id FROM changed").collect())["id"].to_pylist() == [1, 2]
    session.execute("UPDATE changed SET id = (SELECT count(*) + max(x) FROM unnest(l) AS u(x)) WHERE id = 1")
    assert pa.table(session.sql("SELECT id FROM changed").collect())["id"].to_pylist() == [4, 2]


def test_arguments_have_no_names(session):
    with pytest.raises(NotImplementedError, match="table function 'unnest' takes its arguments by position only"):
        session.sql("SELECT * FROM unnest([1, 2], recursive := true)")


def test_columns_behind_a_comma(session, duck):
    for query in (
        "SELECT * FROM t, unnest(l) AS u(k) JOIN s USING (k)",
        "SELECT * FROM t, unnest(l) AS u(k) NATURAL JOIN s",
        "SELECT u.k, id, v FROM t, unnest(l) AS u(k) JOIN s USING (k)",
    ):
        check(session, duck, query)
        ours, theirs = pa.table(session.sql(query).collect()), duck.sql(query).to_arrow_table()
        assert ours.schema.names == theirs.schema.names


def test_group_by_all_groups_by_the_elements(session):
    query = "SELECT unnest([1, 2, 1]) AS x, count(*) AS c FROM t GROUP BY ALL ORDER BY x"
    assert rows(session.sql(query).collect()) == [(1, 10), (2, 5)]


def test_names_and_types(session):
    result = pa.table(session.sql("SELECT unnest(l), unnest(m) AS x FROM t").collect())
    assert result.schema.names == ["unnest(l)", "x"]
    assert result.schema.types == [pa.int32(), pa.string()]
    for source, names in [
        ("unnest([1])", ["unnest"]),
        ("unnest([1]) AS u", ["u"]),
        ("unnest([1]) AS u(x)", ["x"]),
        ("unnest([1]) WITH ORDINALITY AS u", ["u", "ordinality"]),
    ]:
        assert pa.table(session.sql(f"SELECT * FROM {source}").collect()).schema.names == names


def test_elements_without_a_type_take_that_of_what_they_meet(session, duck):
    for query in (
        "SELECT coalesce(unnest([NULL, NULL]), DATE '2024-01-01') AS x",
        "SELECT id, coalesce(unnest([NULL]), 'none') AS x, unnest(l) AS y FROM t",
        "SELECT coalesce(unnest([]), DATE '2024-01-01') AS x",
        "SELECT CASE WHEN n > 7 THEN unnest([NULL]) ELSE 2.5 END AS x FROM t",
        "SELECT unnest([NULL]) AS x, count(*) AS c FROM t GROUP BY unnest([NULL])",
    ):
        check(session, duck, query)


def test_parameters():
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    day = datetime.date(2020, 1, 2)
    with quixote.adbc.connect() as conn, conn.cursor() as cur:
        assert cur.adbc_prepare("SELECT coalesce(unnest([?]), DATE '2024-01-01')").types == [pa.date32()]
        assert cur.adbc_prepare("SELECT unnest([?, 1::BIGINT])").types == [pa.int64()]
        assert cur.adbc_prepare("SELECT unnest([?])").types == [pa.int32()]
        for value, expected in ((day, day), (None, datetime.date(2024, 1, 1))):
            cur.execute("SELECT coalesce(unnest([?]), DATE '2024-01-01')", (value,))
            assert cur.fetchall() == [(expected,)]


INTS = pa.list_(pa.int32())


@pytest.mark.parametrize(
    ("query", "kind"),
    [
        ("SELECT id, unnest(?) FROM p", INTS),
        ("SELECT * FROM unnest(?) AS u(x)", INTS),
        ("SELECT id, x FROM p LEFT JOIN unnest(?) AS u(x) ON true", INTS),
        ("SELECT id, x FROM p LEFT JOIN unnest(?) AS u(x) ON x > 1", INTS),
        ("SELECT unnest(?) + 1", INTS),
        ("SELECT id, x FROM p LEFT JOIN unnest(l) AS u(x) ON x > ?", pa.int32()),
        ("SELECT id, x FROM p LEFT JOIN unnest([?, 1]) AS u(x) ON x = id", pa.int64()),
        ("SELECT id, (SELECT max(x) FROM unnest([l[1], ?]) AS u(x)) FROM p", pa.int32()),
        ("SELECT id, (SELECT count(*) FROM unnest(p.l) AS u(x) WHERE x > ?) FROM p", pa.int32()),
        ("SELECT id, (SELECT max(x) FROM unnest(l[?:]) AS u(x)) FROM p", pa.int64()),
        ("SELECT id FROM p WHERE ? IN (SELECT x FROM unnest(p.l) AS u(x))", pa.int32()),
        ("SELECT coalesce(unnest([?]), 5)", pa.int64()),
    ],
)
def test_a_parameter_in_every_place(query, kind):
    """It is said to have a type that fits, a NULL can be bound to it, and a wrong type fails."""
    pytest.importorskip("adbc_driver_manager.dbapi")
    import quixote.adbc

    with quixote.adbc.connect() as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE p (id INTEGER, l INTEGER[])")
        cursor.execute("INSERT INTO p VALUES (1, [1, 2]), (2, NULL), (3, [])")
        assert cursor.adbc_prepare(query).types == [kind]
        cursor.execute(query, (None,))
        cursor.fetchall()
        if kind != INTS:
            cursor.execute(query, (2,))
            cursor.fetchall()
        with pytest.raises(connection.ProgrammingError):
            cursor.execute(query, ("a",))


def test_a_condition_on_the_table_alone_runs_before_it(session):
    plan = session.sql("SELECT x FROM t, unnest(l) AS u(x) WHERE id = 1 AND x = 2").explain()
    first = plan.index("unnest")
    assert plan.count("filter") == 2 and plan.index("filter") < first < plan.rindex("filter")


@pytest.mark.parametrize(
    ("query", "message"),
    [
        ("SELECT id FROM t WHERE unnest(l) = 1", "not allowed here"),
        ("SELECT sum(unnest(l)) FROM t", "not allowed here"),
        ("SELECT sum(1) OVER (ORDER BY unnest(l)) FROM t", "not allowed here"),
        ("SELECT unnest(unnest([[1]]))", "not allowed here"),
        ("SELECT id FROM t LIMIT unnest([1])", "LIMIT|not allowed here"),
        ("SELECT unnest(1)", "requires a list, got int64"),
        ("SELECT unnest('abc')", "requires a list, got utf8"),
        ("SELECT unnest({'a': 1})", "a struct is not supported; name its fields"),
        ("SELECT unnest(l, l) FROM t", "takes one list"),
        ("SELECT unnest(DISTINCT l) FROM t", "takes one list"),
        ("SELECT unnest()", "takes one list"),
        ("SELECT * FROM unnest([1], [2])", "takes one list"),
        ("SELECT * FROM unnest([1]) AS u(x, y)", "2 names, expected 1"),
        ("SELECT * FROM range(3) WITH ORDINALITY", "only after unnest"),
        ("SELECT * FROM t RIGHT JOIN unnest(l) AS u ON true", "INNER or LEFT"),
        ("SELECT * FROM t LEFT JOIN (unnest(l) AS u(x) JOIN t v ON v.id = x) ON true", "starts with unnest"),
        ("SELECT * FROM unnest(l) AS u, t", "unknown column: l"),
        ("SELECT (SELECT count(*) FROM unnest(zz)) FROM t", "unknown column: zz"),
        ("SELECT (SELECT count(*) FROM unnest(n)) FROM t", "requires a list, got int32"),
        ("SELECT (SELECT (SELECT count(*) FROM unnest(l))) FROM t", "more than one query further out"),
        ("SELECT (SELECT sum(x) FROM s2, unnest(CASE WHEN s2.id > 1 THEN t.l END) AS u(x)) FROM t", "the outer query and a table to its left at once"),
        # A list that names a column of both, but reads the inner one, beside another mistake.
        ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s, s2 LEFT JOIN unnest(l) AS a(x) ON x = s.k)", "'s.k' from a table before the comma"),
        ("SELECT (SELECT max(v.id) FROM s2 v, s, unnest(v.l) AS a(x) CROSS JOIN unnest(l) AS b(y)) FROM t", "'l' from a table before the comma"),
        ("SELECT (SELECT count(x) FROM t v LEFT JOIN unnest(v.l) AS u(x) ON x > t.id) FROM t", "cannot read 't.id' in FROM"),
        ("SELECT (SELECT count(*) FROM s2 v, s JOIN unnest(v.l) ON true) FROM t", "from a table before the comma"),
        ("SELECT * FROM t, unnest(l) AS u(x) JOIN s ON t.id = k", "from a table before the comma; write CROSS JOIN"),
        ("SELECT * FROM t, unnest(l) AS u(x) JOIN s USING (id)", "id"),
        ("SELECT unnest(l) IN (SELECT 1) FROM t", "unnest cannot be compared with a subquery"),
        ("SELECT id FROM t ORDER BY unnest(l) = ANY (SELECT 1)", "unnest cannot be compared with a subquery"),
        ("SELECT * FROM t, other.unnest(l)", "unknown table function: other.unnest"),
    ],
)
def test_errors(session, query, message):
    with pytest.raises((ValueError, TypeError, NotImplementedError), match=message):
        session.sql(query).collect()
