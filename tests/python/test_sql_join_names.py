"""Conditions that have to give the same plan. Which tables the names in ON belong to is in tests/sql_templates/join_names.py."""
import quixote as qe


def test_the_same_plan():
    session = qe.Session()
    session.execute("CREATE TABLE a (k BIGINT, x BIGINT)")
    session.execute("CREATE TABLE b (k BIGINT)")
    session.execute("CREATE TABLE u (k BIGINT)")
    plan = lambda sql: session.sql(sql).explain()  # noqa: E731
    # A filter on one table reaches it beside a column of its name.
    sql = "SELECT s.k FROM (SELECT k, x AS f FROM a) s CROSS JOIN (SELECT k AS {} FROM u) o WHERE s.k + s.f > 1"
    assert plan(sql.format("s")) == plan(sql.format("t"))
    # The types differ, so this equality is an expression and not a plain key. In ON and WHERE it is still one key.
    one = "SELECT n.k FROM (SELECT CAST(k AS INTEGER) AS k FROM a) n JOIN b ON n.k = b.k"
    assert plan(f"{one} WHERE n.k = b.k") == plan(one)
