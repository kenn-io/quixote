"""Changes all data that become known after a moment. No row that was known by then may notice, if the checker accepts the program.

Random programs try that, with the answers of the interpreter in this folder, which does not know why a program is accepted.
`random_programs.py` writes the answers for both sets of data into its files, so the engine has to give the same ones, also with many
threads and from disk.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone

import pyarrow as pa

SECOND = 10**9
START = datetime(2026, 1, 5, 14, 30, tzinfo=timezone.utc)  # Before all times of random_programs.py, which lie within 12 seconds.
# How long after the moment a new row becomes known: directly after it, among the others, and much later. The tables have microseconds.
LATER = [1000, SECOND // 2, SECOND, 3 * SECOND, 10 * SECOND, 3600 * SECOND]


def ticks(text: str) -> int:
    """The nanoseconds since 1970 of a time as a statement has it."""
    since = datetime.fromisoformat(text) - datetime.fromtimestamp(0, timezone.utc)
    return ((since.days * 86400 + since.seconds) * 10**6 + since.microseconds) * 1000


def written(moment: int) -> str:
    return f"{datetime.fromtimestamp(moment // SECOND, timezone.utc):%Y-%m-%d %H:%M:%S}.{moment % SECOND // 1000:06d}+00"


def a_moment(random) -> int:
    return ticks(START.isoformat()) + random.randrange(1, 32) * SECOND // 2 + random.choice([0, 0, 1000, 700 * 10**6])


def changed(random, columns: dict[str, list], new_value, time: str, delay: int, moment: int) -> list[tuple]:
    """The rows of a table in which only those are the same, and in the same order, that are known by `moment`. Some of the others are gone, some
    have other values, and there are new ones. They stand anywhere between the first. `new_value` draws one for a column."""
    names = list(columns)
    rows = list(zip(*columns.values(), strict=True))
    early = [ticks(row[names.index(time)]) + delay <= moment for row in rows]
    late = [row for row, stays in zip(rows, early, strict=True) if not stays]
    out = [row for row, stays in zip(rows, early, strict=True) if stays]
    for old in [*(row for row in late if random.random() < 0.7), *([None] * random.choice([0, 1, 3, 8]))]:
        row = {name: old[i] if old and random.random() < 0.5 else new_value(name) for i, name in enumerate(names)}
        row[time] = written(moment - delay + random.choice(LATER))
        out.insert(random.randrange(len(out) + 1), tuple(row.values()))
    return out


def seen_by(core: dict, rows: pa.Table, moment: int) -> list[tuple]:
    """The rows of a table that are known by `moment`, as texts, because NaN is not equal to itself."""
    times = rows.column(core["time"]).cast(pa.int64()).to_pylist()
    return [row for time, *row in zip(times, *(map(repr, column.to_pylist()) for column in rows.columns), strict=True) if time <= moment]


def timed(core: list[dict] | None) -> bool:
    """Whether the rows of the result are known at their time, so that this can be tried."""
    return bool(core) and core[-1]["clock"]


def compare(core: list[dict], before: pa.Table, after: pa.Table, moment: int, counts: Counter) -> str:
    """What is wrong, or nothing."""
    a, b = seen_by(core[-1], before, moment), seen_by(core[-1], after, moment)
    counts["compared"] += 1
    counts["with rows that were known"] += bool(a)
    counts["where the later rows differ"] += str(before) != str(after)
    return "" if a == b else f"the rows that are known by {written(moment)} differ if later data change:\n  {a}\n  {b}"
