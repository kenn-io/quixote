"""The size of the plan of IN, EXISTS and ALL in expressions: each adds one join, or two without a correlation, and no copy of the rows around it. The
answers are in tests/sql_templates/subquery_marks.py."""
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("mark", [
    "s.rep IN (SELECT r.rep FROM r WHERE r.team = s.team AND r.quota > s.qty + {})",
    "EXISTS (SELECT 1 FROM r WHERE r.team = s.team AND r.quota > s.qty + {})",
    "s.qty > ALL (SELECT r.quota FROM r WHERE r.team = s.team AND r.quota > s.qty + {})",
    "(s.region, s.rep) IN (SELECT r.region, r.rep FROM r WHERE r.team = s.team AND r.quota > s.qty + {})"])
def test_each_mark_adds_one_join(mark):
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        for name, number in (("s", "qty"), ("r", "quota")):
            session.execute(f"CREATE TABLE {name} (rep VARCHAR, region VARCHAR, team VARCHAR, {number} BIGINT)")
        plan = session.sql("SELECT count(*) FROM s WHERE qty > 100 OR " + " OR ".join(map(mark.format, range(3)))).explain()
        assert plan.count("join (") == 3 and plan.count("table") == 4
        plan = session.sql("SELECT (region, rep) IN (SELECT region, rep FROM r) AS a, (region, rep) NOT IN (SELECT team, rep FROM r) AS b FROM s").explain()
        assert plan.count("join (") == 4


@pytest.mark.parametrize("source", ["s, r WHERE {}", "s JOIN r ON {}", "s LEFT JOIN r ON {}", "s WHERE EXISTS (SELECT 1 FROM r WHERE {})"])
def test_equal_rows_of_values_are_join_keys(source):
    with qe.Session() as session:
        for name in "sr":
            session.execute(f"CREATE TABLE {name} (rep VARCHAR, region VARCHAR)")
        plan = session.sql("SELECT s.rep FROM " + source.format("(s.region, s.rep) = (r.region, r.rep)")).explain()
        assert "join (" in plan and "cross join" not in plan
