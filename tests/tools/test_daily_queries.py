"""What scripts/release/daily_queries.py says about the runs of two releases."""
import importlib.util
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/release/daily_queries.py"
spec = importlib.util.spec_from_file_location("daily_queries", SCRIPT)
daily_queries = importlib.util.module_from_spec(spec)
spec.loader.exec_module(daily_queries)

FAILED = "ValueError: no such function"


def measure(old, new, answers=(7, 7)):
    """With releases that take these times by the clock and the processor, one pair for each try."""
    releases = object.__new__(daily_queries.Releases)
    runs = iter([[(20, 20, answers[0]), (20, 20, answers[1])], *([(*a, None), (*b, None)] for a, b in zip(old, new, strict=True))])
    releases.ask = lambda *case: next(runs)
    return releases.measure("SELECT 1", "arrow", 1)


@pytest.mark.parametrize(("old", "new", "both", "clock"), [
    ([(20, 20)] * 3, [(30, 30)] * 3, True, True),
    ([(20, 20)], [(21, 30)], False, False),
    # One good try is enough, and then it stops.
    ([(20, 20)] * 2, [(30, 30), (20, 20)], False, False),
    # A query that waits takes no more processor time.
    ([(20, 20)] * 3, [(60, 20)] * 3, False, True),
    ([(20, 20)] * 3, [(60, 60), (60, 20), (60, 60)], False, True),
])
def test_a_case_is_slower_only_in_each_try(old, new, both, clock):
    times, *found, answers = measure(old, new)
    assert found == [both, clock] and answers == [7, 7]
    assert times == [[min(run[k] for run in runs) for k in (0, 1)] for runs in (old, new)]


@pytest.mark.parametrize(("old", "new", "wrong"), [(7, 7, False), (7, 8, True), (FAILED, 7, False), (7, FAILED, True), (FAILED, FAILED, True)])
def test_another_answer_or_an_error_of_the_new_release_is_wrong(old, new, wrong):
    assert daily_queries.wrong(old, new) == wrong


def test_each_case_has_a_name_of_its_own():
    queries = daily_queries.queries()
    assert len({name for name, _, _ in queries}) == len(queries)
    assert {size for _, sizes, _ in queries for size in sizes.split()} == set(daily_queries.SIZES)
