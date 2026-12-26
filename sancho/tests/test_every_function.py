"""A sample of every function, operator and aggregate on both backends. `python -m sancho.tests.every_function` runs all."""
import pytest

from sancho.functions import AGGREGATES

from .every_function import (EVERY, LIMITS, accepted, accepts, aggregate_differs, aggregates, candidates, differs, error_programs, errors_differ, key_programs,
                             keys_differ, lookup_programs, lookups_differ, some, window_programs, windows_differ)


@pytest.mark.parametrize("name", EVERY)
def test_a_function(name):
    chosen = some(candidates(name), 8, name, accepted)
    assert chosen
    assert {expression: found for expression in chosen if expression not in LIMITS and (found := differs(expression))} == {}


@pytest.mark.parametrize("name", sorted(set(AGGREGATES) - {"single", "exists"}))
def test_an_aggregate(name):
    chosen = some(aggregates(name), 25, name, accepts)
    assert len(chosen) == 25
    assert {text: found for number, (text, columns) in enumerate(chosen) if (found := aggregate_differs(name, text, columns, number))} == {}


@pytest.mark.parametrize("programs, compare", [(window_programs, windows_differ), (lookup_programs, lookups_differ), (error_programs, errors_differ), (key_programs, keys_differ)],
                         ids=["windows", "lookups", "errors", "keys"])
def test_what_is_combined(programs, compare):
    chosen = some(programs(), 400, compare.__name__, lambda text: accepts((text, ())))
    assert len(chosen) == 400
    assert {text: found for seed, text in enumerate(chosen) if (found := compare(text, seed))} == {}
