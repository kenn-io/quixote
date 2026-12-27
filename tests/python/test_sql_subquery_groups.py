# SPDX-License-Identifier: MIT
"""When a correlated subquery is computed for all keys, and not only for those that the rows around it have. The answers are in
tests/sql_templates/correlated.py."""
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = "CREATE TABLE b AS SELECT * FROM (VALUES (1::BIGINT, 4::BIGINT, '4'), (2, 200, 'no'), (1, 5, '5'), (3, 7, '7')) v(k, x, s)"


@pytest.fixture(scope="module")
def session():
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as s:
        s.execute(ROWS)
        s.execute("CREATE TABLE many AS SELECT (1 + 2 * (i % 2))::BIGINT AS k FROM range(500) t(i)")
        yield s


@pytest.mark.parametrize("value", ["sum(x)", "sum(x * 2 + 1)", "max(abs(x % 7))", "avg(x // 10)", "count(*) FILTER (WHERE x > 4)", "CAST(sum(x) AS TINYINT)",
                                   # These have a step after the grouping, which cannot fail for a single row either.
                                   "median(x)", "quantile_cont(x, 0.9)", "stddev(x)", "corr(x, k)", "arg_max(s, x)", "list(x)", "string_agg(s, ',')",
                                   "count(DISTINCT x)", "sum(DISTINCT x)", "count(DISTINCT x) + median(x)", "min(s)", "any_value(s)"])
def test_values_that_cannot_fail_are_computed_for_all_keys(session, value):
    # That is cheaper here than to look for the keys first.
    assert "semi join" not in session.sql(f"SELECT (SELECT {value} FROM b WHERE b.k = o.k) FROM many o").explain()
