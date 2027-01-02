"""What scripts/release/daily_queries.py says about the runs and the answers of two releases."""
import importlib.util
from pathlib import Path

import pyarrow as pa
import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/release/daily_queries.py"
spec = importlib.util.spec_from_file_location("daily_queries", SCRIPT)
daily_queries = importlib.util.module_from_spec(spec)
spec.loader.exec_module(daily_queries)

FAILED = "ValueError: no such function"
INFINITE, NO_NUMBER = float("inf"), float("nan")
ROWS = {"k": [1, 2, 3, 3], "t": ["a", "b", "c", "c"], "x": [0.1, 0.2, None, 0.3]}


@pytest.mark.parametrize(("change", "same"), [
    ({}, True),
    ({"k": [1, 2, 2, 3], "t": ["a", "b", "b", "c"], "x": [0.1, 0.2, 0.2, 0.3]}, False),
    ({"t": ["b", "a", "c", "c"]}, False),
    ({"t": ["a", "b", "c", "d"]}, False),
    ({"x": [0.2, 0.1, None, 0.3]}, False),
    ({"x": [0.1, 0.2, 0.3, 0.3]}, False),
    # The order of the additions decides the last digits of a sum.
    ({"x": [0.1, 0.2, None, 0.3 * (1 + 1e-13)]}, True),
    ({"x": [0.1, 0.2, None, 0.3 * (1 + 1e-7)]}, False),
])
def test_rows_are_compared_as_a_whole(change, same):
    assert daily_queries.same_rows(pa.table(ROWS), pa.table(ROWS | change), ordered=False) == same


def test_rows_count_as_often_as_they_come():
    assert not daily_queries.same_rows(pa.table({"k": [1, 1, 2]}), pa.table({"k": [1, 2, 2]}), ordered=False)


@pytest.mark.parametrize(("old", "new", "same"), [
    (INFINITE, INFINITE, True),
    (INFINITE, -INFINITE, False),
    (INFINITE, 1.5, False),
    (1.5, INFINITE, False),
    (NO_NUMBER, NO_NUMBER, True),
    (NO_NUMBER, 1.5, False),
    (INFINITE, NO_NUMBER, False),
    (NO_NUMBER, None, False),
])
def test_what_is_no_finite_number_is_exact(old, new, same):
    assert daily_queries.same_rows(pa.table({"x": [0.5, old]}), pa.table({"x": pa.array([0.5, new], pa.float64())}), ordered=True) == same


def test_the_order_counts_only_if_the_query_has_one():
    old, new = pa.table(ROWS), pa.table(ROWS).take([3, 1, 0, 2])
    assert daily_queries.same_rows(old, new, ordered=False) and not daily_queries.same_rows(old, new, ordered=True)


def test_whole_numbers_and_types_are_exact():
    old = pa.table({"k": [9007199254740993]})
    assert not daily_queries.same_rows(old, pa.table({"k": [9007199254740992]}), ordered=True)
    assert not daily_queries.same_rows(old, pa.table({"k": pa.array([9007199254740993], pa.decimal128(38, 0))}), ordered=True)
    # A text is the same however it comes.
    texts = pa.table({"t": ["a", "b"]})
    assert daily_queries.same_rows(texts, pa.table({"t": texts["t"].dictionary_encode()}), ordered=True)


class Made(daily_queries.Releases):
    """Releases with made-up runs. Each is the time by the clock, the processor time, and the number of rows or an error, of both. `same` says
    for each pair of answers whether they are, or has the two tables."""

    def __init__(self, runs, same=()):
        self.runs, self.answers = iter(runs), iter(same)

    def ask(self, sql, source, threads, times):
        return next(self.runs)

    def same(self, ordered):
        answer = next(self.answers, True)
        return answer if isinstance(answer, bool) else daily_queries.same_rows(*answer, ordered)

    def close(self):
        pass


def measure(runs, same=(), sql="SELECT k FROM t"):
    return Made(runs, same).measure(sql, "arrow", 1)


def tries(*new, old=(20, 20, 7)):
    return [(old, (*times, 7)) for times in ((20, 20), *new)]


@pytest.mark.parametrize(("new", "both", "clock"), [
    ([(30, 30)] * 3, True, True),
    ([(21, 30)], False, False),
    # One good try is enough, and then it stops.
    ([(30, 30), (20, 20)], False, False),
    # A query that waits takes no more processor time.
    ([(60, 20)] * 3, False, True),
    ([(60, 60), (60, 20), (60, 60)], False, True),
])
def test_a_case_is_slower_only_in_each_try(new, both, clock):
    times, *found = measure(tries(*new))
    assert found == [both, clock, ""]
    assert times == [[20, 20], [min(wall for wall, _ in new), min(cpu for _, cpu in new)]]


@pytest.mark.parametrize(("runs", "same", "wrong"), [
    ([((20, 20, 7), (20, 20, 8))], [], "7 and 8 rows"),
    ([((20, 20, 7), (20, 20, 7))], [False], "other rows"),
    ([((20, 20, 7), (0, 0, FAILED))], [], f"the new release fails with {FAILED}"),
    # An old release does not know all of SQL.
    ([((0, 0, FAILED), (20, 20, 7))], [], ""),
    # Later runs count as well, and then a release may not fail that could do it at first.
    ([((20, 20, 7), (20, 20, 7))] * 2, [True, False], "other rows"),
    ([((20, 20, 7), (20, 20, 7)), ((20, 20, 7), (0, 0, FAILED))], [], f"the new release fails with {FAILED}"),
    ([((20, 20, 7), (20, 20, 7)), ((0, 0, FAILED), (20, 20, 7))], [], f"the old release fails with {FAILED}, and did not before"),
])
def test_what_is_wrong_with_an_answer(runs, same, wrong):
    assert measure(runs, same)[1:] == (False, False, wrong)


def test_a_limit_without_an_order_can_give_any_rows():
    run = [((20, 20, 7), (20, 20, 7))] * 2
    assert measure(run, [False], "SELECT k FROM t LIMIT 7")[3] == ""
    assert measure(run, [False], "SELECT k FROM t ORDER BY k LIMIT 7")[3] == "other rows"


@pytest.mark.parametrize(("sql", "wrong"), [
    ("SELECT k FROM t ORDER BY k LIMIT 7", "other rows"),
    ("SELECT k FROM t", ""),
    ("SELECT k, sum(k) OVER (ORDER BY k) AS s FROM t", ""),
])
def test_the_order_of_a_query_is_that_at_its_end(sql, wrong):
    swapped = (pa.table({"k": [1, 2]}), pa.table({"k": [2, 1]}))
    assert measure([((20, 20, 2), (20, 20, 2))] * 2, [swapped] * 2, sql)[3] == wrong


@pytest.mark.parametrize(("runs", "says", "status"), [
    (tries((30, 30), (30, 30)), "1 of 1 cases are slower, and 0 wrong. 0 others", 1),
    (tries((20, 20)), "0 of 1 cases are slower, and 0 wrong. 1 others", 0),
    # What is left of it is a longer time by the clock alone.
    (tries((60, 20), (60, 20)), "By the clock alone, the worst is\nx3.00", 0),
    ([((20, 20, 7), (20, 20, 8))], "WRONG  a case: 7 and 8 rows", 1),
    # The old release could do it before, or the case would not be here.
    ([((0, 0, FAILED), (20, 20, 7))], f"WRONG  a case: the old release fails with {FAILED}", 1),
])
def test_new_processes_confirm_what_was_slower(runs, says, status, capsys):
    case = {"name": "a case", "run": ("SELECT k FROM t", "arrow", 1), "times": [[20, 20], [60, 60]], "slower": True, "clock": True, "wrong": "", "again": True}
    daily_queries.confirm(lambda: Made(runs), [case])
    assert daily_queries.report([case], 1) == status
    assert says in capsys.readouterr().out


@pytest.mark.parametrize(("compared", "says", "status"), [
    (1, "0 of 1 cases are slower, and 0 wrong. 0 others were slower only in one process. The old release cannot run 1 more.", 0),
    (0, "0 of 0 cases are slower, and 0 wrong. 0 others were slower only in one process. The old release cannot run 1 more.", 1),
])
def test_cases_that_the_old_release_cannot_run_are_not_compared(compared, says, status, capsys):
    times, both, clock, wrong = measure([((0, 0, FAILED), (20, 20, 7))])
    new = {"name": "a new case", "run": ("SELECT k FROM t", "arrow", 1), "times": times, "slower": both, "clock": clock, "wrong": wrong}
    assert daily_queries.report([new, *[new | {"name": "a case", "times": [[20, 20], [20, 20]]}] * compared], 0) == status
    assert says in capsys.readouterr().out


def test_each_case_has_a_name_of_its_own():
    queries = daily_queries.queries()
    assert len({name for name, _, _ in queries}) == len(queries)
    assert {size for _, sizes, _ in queries for size in sizes.split()} == set(daily_queries.SIZES)
