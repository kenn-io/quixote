"""A sample of every function, operator and aggregate on both backends. `python -m sancho.tests.every_function` runs all."""
import pytest

from sancho.functions import AGGREGATES

from .every_function import EVERY, LIMITS, accepted, accepts, aggregate_differs, aggregates, candidates, differs, some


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
