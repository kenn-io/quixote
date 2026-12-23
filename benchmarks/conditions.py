"""The two conditions that we measure. docs/benchmarking.md defines them.

Every report names its condition, and no table or chart mixes them.
"""
from __future__ import annotations

from collections.abc import Iterable
import hashlib
import json
from pathlib import Path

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


def older_results(path: Path) -> dict[str, dict]:
    """Results from before reports named their condition, by SHA-256: a person looked up what each of them is.

    An entry has the `file`, its `sha256` and `condition`, and `load`, which says what we know about other
    programs during the run. `set_aside` is the reason why a result does not count.
    """
    found: dict[str, dict] = {}
    for entry in json.loads(path.read_text())["results"]:
        if entry.get("condition") not in TITLES or not entry.get("load"):
            raise ValueError(f"{path}: {entry.get('file')} needs a condition, and what is known about other programs")
        if found.setdefault(entry["sha256"], entry) is not entry:
            raise ValueError(f"{path}: {entry['file']} is there twice")
    return found


def read_report(path: Path, older: dict[str, dict]) -> dict:
    """A report of a suite. Its condition comes from the list of older results only if it names none itself."""
    raw = path.read_bytes()
    report, known = json.loads(raw), older.get(hashlib.sha256(raw).hexdigest(), {})
    return {"condition": known.get("condition"), "set_aside": known.get("set_aside"), **report, "older": bool(known)}
