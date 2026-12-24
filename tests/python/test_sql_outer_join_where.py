"""WHERE above an outer join: which conditions go below it, and which make it an inner join."""
import datetime as dt
import re

import duckdb
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

INT = pa.int64()
# Each table has nulls, a key twice, and keys that no other table has.
TABLES = {
    "a": pa.table({"k": pa.array([1, 2, 2, 3, 4, None, 7], INT), "x": pa.array([1, 0, 5, None, 3, 2, 0], INT),
                   "s": ["1", "2", "x", None, "4", "5", "6"]}),
    "b": pa.table({"k": pa.array([1, 2, 3, 3, 5, None, 8], INT), "y": pa.array([0, 1, None, 4, 2, 3, 0], INT),
                   "t": ["p", "2", "q", None, "5", "6", "z"],
                   "d": [dt.date(2024, 1, 1), None, dt.date(2024, 5, 1), dt.date(2023, 1, 1), dt.date(2024, 2, 2), None,
                         dt.date(2020, 1, 1)]}),
    "c": pa.table({"k": pa.array([1, 3, 3, 5, 9, None], INT), "z": pa.array([2, 0, 7, None, 1, 4], INT)}),
    "small": pa.table({"k": pa.array([1, 2, 3, None, -4], pa.int32()), "x": pa.array([1, 0, 5, 2, 3], INT)}),
    "p": pa.table({"id": pa.array([1, 2, 3, 4, 5], INT), "x": pa.array([5, 0, None, 2, 7], INT)}),
}


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
        for name, table in TABLES.items():
            s.register(name, table, primary_key=["id"] if name == "p" else None)
        yield s


@pytest.fixture(scope="module")
def db():
    with duckdb.connect(config={"threads": 1}) as con:
        for name, table in TABLES.items():
            con.register(name, table)
        yield con


def rows(session, sql):
    return sorted((tuple(r.values()) for r in session.sql(sql).collect().to_arrow().to_pylist()), key=repr)


def answer(run, sql):
    """The rows in a fixed order, or None if a cast or a division failed on a row. No other error is expected."""
    try:
        return sorted(run(sql), key=repr)
    except (ValueError, duckdb.ConversionException, duckdb.InvalidInputException) as error:
        if ("CAST(" in sql or "//" in sql) and re.search("invalid cast|integer division|Could not convert|Division by zero", str(error)):
            return None
        raise AssertionError(sql) from error


def check(session, db, statements):
    different = []
    for sql, reference in (s if isinstance(s, tuple) else (s, s) for s in statements):
        found = answer(lambda q: rows(session, q), sql)
        expected = answer(lambda q: db.execute(q).fetchall(), reference)
        # Either engine can leave out a row before another condition fails on it.
        if found != expected and None not in (found, expected):
            different.append((sql, found, expected))
    assert not different, f"{len(different)} differ, such as {different[0]}"


OF_A = ["a.x > 1", "a.x IS NULL", "a.k IN (1, 3, 7)", "coalesce(a.x, 9) > 4", "CAST(s AS INTEGER) > 1", "10 // a.x > 2"]
OF_B = ["b.y > 0", "b.y IS NULL", "b.k IS NULL", "b.y IS NOT NULL", "NOT (b.y IS NULL)", "b.y NOT IN (1, 2)", "coalesce(b.y, 0) = 0",
        "CASE WHEN b.y > 0 THEN false ELSE true END", "b.y IS DISTINCT FROM 1", "(b.y > 0) IS NULL", "(b.y > 0) IS NOT TRUE",
        "b.y > 0 OR b.y < 0", "b.y > 0 OR b.y IS NULL", "b.y > 0 AND t IS NULL", "b.y BETWEEN 0 AND 2", "5 BETWEEN b.y AND 9",
        "greatest(b.y, 0) = 0", "concat(t, 'x') = 'x'", "nullif(b.y, 0) > 1", "TRY_CAST(t AS INTEGER) IS NULL",
        "CAST(t AS INTEGER) > 1", "10 // b.y > 2", "lower(t) LIKE 'q%'", "year(b.d) = 2024", "b.d >= DATE '2024-01-01'",
        # The planner simplifies these until they read no column.
        "(b.y IN (NULL)) IS NULL", "NOT ((b.y NOT IN (NULL)) IS NOT NULL)"]
OF_BOTH = ["a.x > b.y", "a.x > 1 OR b.y > 1", "a.x > 1 OR b.y IS NULL", "coalesce(a.x, b.y) > 1", "a.k IS NULL AND b.k IS NULL",
           "a.x IS DISTINCT FROM b.y", "a.x IN (b.y, 1)", "a.x > 0 AND b.y IS NULL", "a.x > 0 AND b.y > 0",
           "(b.y IN (NULL)) IS NULL AND a.x > 0"]
OF_C = ["c.z > 0", "c.z IS NULL", "c.k = b.k", "c.k = a.k AND b.y IS NULL", "c.z > b.y OR a.x > 1"]
OF_KEY = ["k = 2", "k IS NULL", "coalesce(k, 0) < 3", "k = a.k", "k = b.k", "k > a.x", "k > 0 AND b.y > 0"]
SUBQUERIES = ["a.k IN (SELECT k FROM b WHERE y > 0)", "a.x > (SELECT min(y) FROM b) AND b.y > 0",
              "a.k NOT IN (SELECT k FROM b WHERE y = 1) AND b.y IS NULL"]
TWO = OF_A + OF_B + OF_BOTH + SUBQUERIES + ["false", "NULL"]


@pytest.mark.parametrize("kind", ["LEFT", "RIGHT", "FULL"])
@pytest.mark.parametrize("tables, conditions", [
    ("a {} JOIN b ON a.k = b.k", TWO),
    ("a {} JOIN b ON a.k = b.k AND a.x > 0 AND b.y < 4", TWO),
    ("a {} JOIN b ON a.k < b.k", TWO),
    ("a {} JOIN b USING (k)", TWO + OF_KEY),
    ("a NATURAL {} JOIN b", OF_KEY),
    ("a {} JOIN b ON a.k = b.k, c", TWO + OF_C),
    ("a {} JOIN b ON a.k = b.k JOIN c ON c.k = b.k", TWO + OF_C),
    ("a JOIN c ON a.k = c.k {} JOIN b ON a.k = b.k AND c.z > 0", TWO + OF_C),
    ("a {} JOIN (b JOIN c ON b.k = c.k) ON a.k = b.k", TWO + OF_C),
    ("a {} JOIN b ON a.k = b.k LEFT JOIN c ON c.k = b.k", TWO + OF_C),
    ("a {} JOIN b ON a.k = b.k FULL JOIN c ON c.k = b.k", TWO + OF_C),
    ("a {} JOIN (b LEFT JOIN c ON c.k = b.k) ON a.k = b.k", TWO + OF_C),
    ("a {} JOIN b USING (k) LEFT JOIN c USING (k)", OF_KEY + OF_BOTH),
    ("a {} JOIN b USING (k) RIGHT JOIN c USING (k)", OF_KEY + OF_BOTH),
])
def test_same_rows_as_duckdb(session, db, kind, tables, conditions):
    check(session, db, [f"SELECT * FROM {tables.format(kind)} WHERE {c}" for c in conditions])


@pytest.mark.parametrize("kind", ["SEMI", "ANTI"])
def test_semi_and_anti_joins(session, db, kind):
    constant = ["false", "NULL", "true"]
    check(session, db, [
        *(f"SELECT * FROM a {kind} JOIN b {on} WHERE {c}" for on in ("ON a.k = b.k AND b.y > 0", "USING (k)")
          for c in [*OF_A, *constant, "a.x > 0 AND false"]),
        # DuckDB has no RIGHT SEMI JOIN. It is a SEMI JOIN with its tables the other way round.
        *((f"SELECT * FROM a RIGHT {kind} JOIN b ON a.k = b.k AND a.x > 0 WHERE {c}",
           f"SELECT * FROM b {kind} JOIN a ON a.k = b.k AND a.x > 0 WHERE {c}") for c in [*OF_B, *constant, "b.y > 0 AND NULL"]),
        # A column that an earlier USING merged is not one of this join.
        *(f"SELECT * FROM a {outer} JOIN b USING (k) {kind} JOIN (SELECT z AS x, k AS w FROM c) q USING (x) WHERE {c}"
          for outer in ("INNER", "LEFT", "RIGHT", "FULL") for c in ["k = 1", "k = 2", "k IS NULL", "x = 1", "k > 1 AND b.y > 0", *constant]),
        *(f"SELECT * FROM a {kind} JOIN (SELECT z AS x FROM c) q USING (x) LEFT JOIN b USING (k) WHERE {c}"
          for c in ["k = 1", "k = 4 AND b.y IS NULL", "b.y > 0"]),
    ])


def test_other_places(session, db):
    check(session, db, [
        # Types that differ, so the merged column is not the one of either side.
        *(f"SELECT * FROM {tables} USING (k) WHERE {c}" for tables in ("small a LEFT JOIN b", "b RIGHT JOIN small a", "b FULL JOIN small a")
          for c in ("k = 2", "k IS NULL", "k < 2.5 AND x > 0", "k > 0 AND b.y IS NULL")),
        *(f"SELECT * FROM a {kind} JOIN b USING (k) WHERE {c}" for kind in ("SEMI", "ANTI") for c in ("a.x > 1", "10 // a.x > 2")),
        # Groups on a declared key, which can move below the join.
        *(f"SELECT p.id, count(*), count(z), max(z) FROM p LEFT JOIN (SELECT k, z FROM c UNION ALL SELECT k, y FROM b) m ON p.id = m.k "
          f"WHERE {c} GROUP BY p.id" for c in ("x > 1", "x > 1 AND z > 0", "z IS NULL", "x > z")),
        *(f"SELECT k, (SELECT count(*) FROM a LEFT JOIN b ON a.k = b.k WHERE {c}) FROM c"
          for c in ("b.k = c.k", "a.x > c.z", "a.k = c.k AND b.y IS NULL", "b.k = c.k AND a.x > 0")),
        *(f"SELECT a.k, b.y, l.v FROM a LEFT JOIN b ON a.k = b.k, LATERAL (SELECT max(z) AS v FROM c WHERE c.k = a.k) l WHERE {c}"
          for c in ("a.x > 1", "b.y > 0", "l.v > 1 AND b.y IS NULL")),
    ])


def plan(session, sql):
    names = {}
    return re.sub(r"__[a-z]+\d+", lambda m: names.setdefault(m[0], f"#{len(names)}"), session.sql(sql).explain())


@pytest.mark.parametrize("condition", ["b.y > 1", "b.y > a.x", "b.y IN (1, 2)", "NOT (b.y > 1)", "a.x > 1 AND b.t LIKE 'p%'",
                                       "b.y IS NOT NULL", "b.y > 1 OR b.k = 2", "b.y BETWEEN 1 AND a.x"])
def test_a_condition_that_no_null_passes_makes_an_inner_join(session, condition):
    for tables in ("a {} JOIN b ON a.k = b.k", "a {} JOIN b ON a.k = b.k AND b.y < 4 JOIN c ON c.k = a.k"):
        sql = f"SELECT a.k, b.y FROM {tables} WHERE {condition}"
        assert plan(session, sql.format("LEFT")) == plan(session, sql.format("INNER"))
    assert "inner join" in plan(session, f"SELECT * FROM a LEFT JOIN b USING (k) WHERE {condition}")


def test_the_join_condition_of_another_table_makes_an_inner_join(session):
    sql = "SELECT a.k, z FROM a {0} JOIN b ON a.k = b.k {0} JOIN c ON b.y = c.z JOIN p ON p.id = c.k"
    assert plan(session, sql.format("LEFT")) == plan(session, sql.format("INNER"))


@pytest.mark.parametrize("tables, condition, below", [
    ("a LEFT JOIN b ON a.k = b.k", "a.x > 1", True),
    ("a LEFT JOIN b ON a.k = b.k", "10 // a.x > 1", True),  # every row of a would be tested above the join as well
    ("a RIGHT JOIN b ON a.k = b.k", "b.y > 1", True),
    ("a LEFT JOIN b USING (k)", "k > 1", True),
    ("a RIGHT JOIN b USING (k)", "k > 1", True),
    ("small LEFT JOIN b USING (k)", "k > 1", False),
    ("a FULL JOIN b USING (k)", "k > 1", False),
    ("a FULL JOIN b ON a.k = b.k", "a.x IS NULL", False),
    ("a LEFT JOIN b ON a.k = b.k", "b.y IS NULL", False),
    ("a LEFT JOIN b ON a.k = b.k", "coalesce(b.y, 1) = 1", False),
    ("a LEFT JOIN b ON a.k = b.k", "a.x > 1 OR b.y IS NULL", False),
])
def test_place_of_a_condition(session, tables, condition, below):
    text = plan(session, f"SELECT count(*) FROM {tables} WHERE {condition}")
    assert re.search(r"(left|right|full) join \(", text)
    # The text gives the inputs of a join in parentheses, and what follows it after them.
    assert ("filter" in text[text.rindex(")", 0, text.index("reduce")):]) != below and "filter" in text


def test_a_condition_that_can_fail_sees_no_other_rows(session):
    def found(sql):
        return rows(session, sql)

    # The first condition leaves no row of a where x is 0.
    assert found("SELECT a.k FROM a LEFT JOIN b ON a.k = b.k WHERE coalesce(b.y, a.x) > 1 AND 10 // a.x > 2") == [(4,), (None,)]
    # Neither does this join, or the one that LEFT JOIN becomes.
    assert found("SELECT k FROM a JOIN (SELECT * FROM b WHERE k = 1) b USING (k) WHERE 10 // a.x > 2") == [(1,)]
    assert found("SELECT a.k FROM a LEFT JOIN b ON a.k = b.k AND b.k = 1 WHERE b.y = 0 AND 10 // a.x > 2") == [(1,)]
    assert found("SELECT a.k FROM a LEFT JOIN b ON a.k = b.k, p WHERE b.k = 1 AND b.t = 'p' AND 10 // a.x > 2 AND p.id = 1") == [(1,)]
    # The same holds for a condition in ON. The row of a where x is 0 meets no row of b here.
    keep = "(SELECT * FROM a WHERE k <> 2 OR x > 0) a"
    assert found(f"SELECT a.k FROM {keep} LEFT JOIN b ON a.k = b.k AND 10 // a.x > 1 WHERE b.y >= 0") == [(1,), (2,)]
    assert found(f"SELECT b.k, a.k FROM b FULL JOIN {keep} ON a.k = b.k AND 10 // a.x > 1 WHERE b.y >= 0") == [
        (1, 1), (2, 2), (3, None), (5, None), (8, None), (None, None)]
    with pytest.raises(ValueError, match="division by zero"):
        found("SELECT a.k FROM a LEFT JOIN b ON a.k = b.k WHERE 10 // a.x > 2")


# Each arm of these reads one table besides c, so OR gives a condition on that table alone.
A_IN_OR, B_IN_OR = "((a.x = 1 AND c.k = 1) OR (a.x = 3 AND c.k = 3))", "((b.y = 0 AND c.k = 1) OR (b.y = 1 AND c.k = 3))"


@pytest.mark.parametrize("kind", ["LEFT", "FULL"])
def test_conditions_out_of_or_beside_a_condition_that_stays_above(session, kind):
    sql = f"SELECT a.k FROM a {kind} JOIN b ON a.k = b.k{{}} JOIN c ON {{}} WHERE b.k IS NULL"
    fails = " AND 10 // a.x > 1"
    # The one on a goes below the join. That drops the row where x is 0, so it does not if the join tests a.x.
    assert rows(session, sql.format("", A_IN_OR)) == [(4,), (4,)]
    assert plan(session, sql.format("", A_IN_OR)).count("table -> filter") == 2
    with pytest.raises(ValueError, match="division by zero"):
        rows(session, sql.format(fails, A_IN_OR))
    # The one on b makes an inner join, which leaves nothing for IS NULL.
    for on in ("", fails):
        for condition in (B_IN_OR, f"{A_IN_OR} AND {B_IN_OR}", f"{B_IN_OR} AND {A_IN_OR}"):
            assert rows(session, sql.format(on, condition)) == []


def test_conditions_out_of_or_hide_no_error(session):
    # An error of WHERE, and one in an arm of OR.
    sql = f"SELECT a.k FROM a JOIN p ON p.id = a.k LEFT JOIN b ON a.k = b.k JOIN c ON {A_IN_OR} WHERE {{}} > 1"
    assert rows(session, sql.format("a.k + a.k")) == [(1,), (4,), (4,)]
    with pytest.raises(ValueError, match="division by zero"):
        rows(session, sql.format("10 // a.x"))
    with pytest.raises(ValueError, match="division by zero"):
        rows(session, "SELECT a.k FROM a LEFT JOIN b ON a.k = b.k JOIN c ON (10 // a.x > 2 AND b.y = 0 AND c.k = 1) OR (a.x = 3 AND b.y = 1 AND c.k = 3)")


def test_long_chains_are_planned_in_reasonable_time(session):
    # Planning the inputs of each join more than once would double the work with each of them.
    left = "p t0" + "".join(f" LEFT JOIN p t{i} ON t{i}.id = t{i - 1}.id" for i in range(1, 40))
    right = "p t39"
    for i in reversed(range(39)):
        right = f"p t{i} LEFT JOIN ({right}) ON t{i}.id = t{i + 1}.id AND t{i + 1}.x > 1"
    for tables in (left, right):
        for condition, expected in (("t0.x > 1", 3), ("t39.x > 1", 3), ("t20.x > 1 AND t39.x IS NULL", 0)):
            assert session.sql(f"SELECT t0.id FROM {tables} WHERE {condition}").collect().num_rows == expected
    # So would planning a join again for the conditions of WHERE and once more for the one that OR gives.
    pairs = "p t0" + "".join(f" JOIN c c{i} ON (t0.id = 1 AND c{i}.k = 1) OR (t0.id = 5 AND c{i}.k = 9)"
                             f" LEFT JOIN b b{i} ON b{i}.k = t0.id" for i in range(24))
    assert rows(session, f"SELECT t0.id, b23.y FROM {pairs} WHERE t0.x > 1") == [(1, 0), (5, 2)]
