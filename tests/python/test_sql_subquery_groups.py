# SPDX-License-Identifier: MIT
"""A correlated subquery is computed only for the keys that the rows around it have. A row with another key cannot fail it."""
import pytest
import quixote as qe
from runtime_factory import make_runtime

# The rows of key 2 fail each of the statements below. Nobody asks for them.
ROWS = "CREATE TABLE b AS SELECT * FROM (VALUES (1::BIGINT, 4::BIGINT, '4'), (2, 200, 'no'), (1, 5, '5'), (3, 7, '7')) v(k, x, s)"


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as s:
        s.execute(ROWS)
        # With one row, the estimates alone decide to compute only its key. With many, they decide against it.
        for name, n in (("one", 1), ("many", 500)):
            s.execute(f"CREATE TABLE {name} AS SELECT i::BIGINT AS id, (1 + 2 * (i % 2))::BIGINT AS k FROM range({n}) t(i)")
        yield s


@pytest.mark.parametrize("outer", ["one", "many"])
@pytest.mark.parametrize("value, first, second", [
    ("sum(CAST(x AS TINYINT))", 9, 7), ("min(CAST(s AS INTEGER))", 4, 7), ("sum(x) + max(CAST(x AS TINYINT))", 14, 14),
    ("max(1000 // (x - 200))", -5, -5), ("max(abs(1000 % (x - 200)))", 25, 35),
    ("count(*) FILTER (WHERE CAST(x AS TINYINT) > 4)", 1, 1), ("sum(CASE WHEN x > 4 THEN CAST(x AS TINYINT) END)", 5, 7),
    ("string_agg(s, ',' ORDER BY CAST(x AS TINYINT) DESC)", "5,4", "7"), ("count(DISTINCT CAST(x AS TINYINT))", 2, 1),
    ("sum(DISTINCT CAST(s AS INTEGER))", 9, 7), ("median(CAST(x AS TINYINT))", 4.5, 7.0),
    ("len(list(CAST(x AS TINYINT)))", 2, 1), ("arg_max(s, CAST(x AS TINYINT))", "5", "7"), ("arg_max(CAST(s AS INTEGER), x)", 5, 7),
])
def test_rows_that_nobody_asks_for_do_not_fail_a_query(session, outer, value, first, second):
    expected = [first, second][:2 if outer == "many" else 1]
    found = session.sql(f"SELECT DISTINCT k, (SELECT {value} FROM b WHERE b.k = o.k) AS v FROM {outer} o ORDER BY k").collect().to_arrow()
    assert found["v"].to_pylist() == expected
    # Where a row without a match has no value, the engine joins in another way.
    count = session.sql(f"SELECT count(*) AS n FROM {outer} o WHERE (SELECT {value} FROM b WHERE b.k = o.k) = {first!r}").collect().to_arrow()
    assert count["n"].to_pylist() == [sum(expected[i % 2] == first for i in range(500 if outer == "many" else 1))]


@pytest.mark.parametrize("outer", ["one", "many"])
def test_having_and_rows_without_a_match(session, outer):
    sql = f"""SELECT DISTINCT k, (SELECT count(*) FROM b WHERE b.k = o.k + 2 HAVING sum(CAST(x AS TINYINT)) > 1) AS v,
                     (SELECT count(CAST(s AS INTEGER)) FROM b WHERE b.k = o.k + 2) AS n FROM {outer} o ORDER BY k"""
    assert session.sql(sql).collect().to_arrow().to_pylist() == [{"k": 1, "v": 1, "n": 1}, {"k": 3, "v": None, "n": 0}][:2 if outer == "many" else 1]


def test_a_row_that_somebody_asks_for_still_fails(session):
    with pytest.raises(ValueError, match="cast overflow"):
        session.sql("SELECT (SELECT sum(CAST(x AS TINYINT)) FROM b WHERE b.k = o.k + 1) FROM many o").collect()


@pytest.mark.parametrize("value", ["sum(x)", "sum(x * 2 + 1)", "max(abs(x % 7))", "avg(x // 10)", "count(*) FILTER (WHERE x > 4)", "CAST(sum(x) AS TINYINT)",
                                   # These have a step after the grouping, which cannot fail for a single row either.
                                   "median(x)", "quantile_cont(x, 0.9)", "stddev(x)", "corr(x, k)", "arg_max(s, x)", "list(x)", "string_agg(s, ',')",
                                   "count(DISTINCT x)", "sum(DISTINCT x)", "count(DISTINCT x) + median(x)", "min(s)", "any_value(s)"])
def test_values_that_cannot_fail_are_computed_for_all_keys(session, value):
    # That is cheaper here than to look for the keys first.
    assert "semi join" not in session.sql(f"SELECT (SELECT {value} FROM b WHERE b.k = o.k) FROM many o").explain()
