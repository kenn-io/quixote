"""A condition that a semi join has settled leaves no filter behind the join, which would copy every row that stays."""
import pyarrow as pa
import pytest

import quixote as qe

T = pa.table({"k": ["a", "b", None, "c"], "n": [1, 2, 3, None], "text": [f"{c * 40}" for c in "wxyz"]})


@pytest.fixture
def session():
    with qe.Session() as session:
        session.register("t", T)
        session.register("same", pa.table({"k": ["a", "b", "c"], "n": [1, 2, 3]}))
        session.register("some", pa.table({"k": ["a", None], "n": [2, None]}))
        yield session


def run(session, query):
    planned = session.sql(query)
    return planned.explain(), pa.table(planned.collect())


@pytest.mark.parametrize("where, kept", [
    ("k IN (SELECT k FROM same)", "wxz"),
    ("k = ANY (SELECT k FROM same)", "wxz"),
    ("(k, n) IN (SELECT k, n FROM same)", "wx"),
    ("EXISTS (SELECT 1 FROM same WHERE same.k = t.k)", "wxz"),
    ("EXISTS (SELECT 1 FROM same WHERE same.k = t.k AND same.n <= t.n)", "wx"),
    ("NOT EXISTS (SELECT 1 FROM some WHERE some.k = t.k)", "xyz"),
    ("NOT (NOT EXISTS (SELECT 1 FROM same WHERE same.k = t.k))", "wxz"),
    ("k IN (SELECT k FROM same) AND EXISTS (SELECT 1 FROM some WHERE some.n = t.n)", "x"),
])
def test_no_filter_is_left(session, where, kept):
    plan, rows = run(session, f"SELECT * FROM t WHERE {where}")
    assert "filter" not in plan
    assert rows.sort_by("text").equals(T.filter(pa.array([text[0] in kept for text in T["text"].to_pylist()])))


@pytest.mark.parametrize("where, kept", [
    # The value of the subquery that is NULL could be any, so nothing is known to be missing in it.
    ("k NOT IN (SELECT k FROM some)", ""),
    ("NOT (k IN (SELECT k FROM some))", ""),
    ("k NOT IN (SELECT k FROM same)", ""),
    ("n NOT IN (SELECT n FROM same WHERE n < 2)", "xy"),
    ("n NOT IN (SELECT n FROM same WHERE n > 5)", "wxyz"),
    # A condition beside the subquery stays.
    ("k IN (SELECT k FROM same) AND length(text) + n > 41", "x"),
])
def test_a_filter_that_does_something_stays(session, where, kept):
    plan, rows = run(session, f"SELECT * FROM t WHERE {where}")
    assert "filter" in plan
    assert sorted(text[0] for text in rows["text"].to_pylist()) == list(kept)


def test_a_condition_of_a_join(session):
    plan, rows = run(session, "SELECT t.text FROM t JOIN same s ON t.k = s.k AND t.k IN (SELECT k FROM same) ORDER BY 1")
    assert "filter" not in plan and [text[0] for text in rows["text"].to_pylist()] == ["w", "x", "z"]


def test_after_a_grouping(session):
    plan, rows = run(session, "SELECT k, count(*) AS c FROM t GROUP BY k HAVING k IN (SELECT k FROM same) ORDER BY k")
    assert "filter" not in plan and rows.to_pydict() == {"k": ["a", "b", "c"], "c": [1, 1, 1]}


def test_rows_that_all_stay_are_not_copied(session):
    rows = pa.table({"k": ["a", "b", "c"], "text": ["x" * 1000, "y" * 1000, "z" * 1000]})
    session.register("wide", rows)
    batch, = pa.RecordBatchReader.from_stream(session.sql("SELECT * FROM wide WHERE k IN (SELECT k FROM same)").stream())
    assert batch["text"].buffers()[2].address == rows["text"].chunk(0).buffers()[2].address
