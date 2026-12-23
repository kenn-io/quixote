"""The two conditions that we measure. docs/benchmarking.md defines them.

Every report names its condition, and no table or chart mixes them.
"""
from __future__ import annotations

from collections.abc import Iterable

FIRST_RUN = "first-run"  # A new process for every query. The clock starts before the tables are registered.
WARM_SESSION = "warm-session"  # One process and connection for the suite, each query once untimed before it counts.
TITLES = {FIRST_RUN: "First run", WARM_SESSION: "Warm session"}


def result_name(engine: str, threads: int, condition: str) -> str:
    return f"{engine}-{threads}t-{condition}.json"


def condition_of(report: dict, source: object) -> str:
    """The condition that `report` names. A report without one cannot be compared with any other."""
    condition = report.get("condition")
    if condition not in TITLES:
        raise ValueError(f"{source} does not say whether it is a first run or a warm session "
                         f"(condition: {condition!r}); docs/benchmarking.md explains the two")
    return condition


def shared_condition(reports: Iterable[tuple[object, dict]]) -> str:
    """The condition of all these reports, for one table or chart."""
    found = {source: condition_of(report, source) for source, report in reports}
    if len(set(found.values())) != 1:
        raise ValueError("one table cannot show both conditions: "
                         + ", ".join(f"{source} is a {TITLES[c].lower()}" for source, c in found.items()))
    return next(iter(found.values()))
