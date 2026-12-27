"""A query that fails costs an engine the total, and not the times of its other queries.

A runner records the failure and goes on. At the end it writes its report and names what failed.
"""
from __future__ import annotations

import sys


def failure(query: str, exc: Exception) -> dict:
    """The record of a query that failed. The other queries still run, and keep their times."""
    print(f"{query}: FAIL ({type(exc).__name__}: {exc})", flush=True)
    return {"query": query, "status": "fail", "error": f"{type(exc).__name__}: {exc}"}


def total_ms(queries: list[dict]) -> float | None:
    """The sum of the medians. There is none if a query failed, because it would look like that of a faster engine."""
    return round(sum(q["median_ms"] for q in queries), 3) if all(q["status"] == "pass" for q in queries) else None


def in_seconds(total: float | None) -> str:
    return "none, because a query failed" if total is None else f"{total / 1000:.2f} s"


def say_failures(queries: list[dict]) -> bool:
    """Whether a query failed. If so, name it: the suites record the end of what a failed runner says, so all names are in the last line."""
    failed = [q for q in queries if q["status"] != "pass"]
    if failed:
        print(*(q["error"] for q in failed), " ".join(f"Query {q['query']} failed." for q in failed), sep="\n", file=sys.stderr)
    return bool(failed)
