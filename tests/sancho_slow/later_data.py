"""Changes all data that become known after a moment. No row that was known by then may notice, if the checker accepts the program.

That is what docs/design/sancho.md proves of the rule in `src/sancho/known.cc`. Here random programs try it, with the answers of the
interpreter in this folder, which does not know the rule. `random_programs.py` writes the answers for both sets of data into its files,
so the engine has to give the same ones, also with many threads and from disk.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone

import pyarrow as pa

from .answers import period_of, type_of
from .lines import known_at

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
    # Seldom so late that bars of a minute or an hour are known, too.
    after = random.choice([0, 0, 0, 0, 0, 60, 3600]) * SECOND
    return ticks(START.isoformat()) + after + random.randrange(1, 32) * SECOND // 2 + random.choice([0, 0, 1000, 700 * 10**6])


def later_time(random, moment: int) -> str:
    return written(moment + random.choice(LATER))


def changed(random, table, delay: int, moment: int) -> list[tuple]:
    """The rows of a table in which only those are the same, and in the same order, that are known by `moment`. Some of the others are gone, some
    have other values, and there are new ones. They stand anywhere between the first."""
    names = list(table.values)
    rows = list(zip(*table.values.values(), strict=True))
    early = [table.known_at(row[names.index(table.time)]) + delay <= moment for row in rows]
    late = [row for row, stays in zip(rows, early, strict=True) if not stays]
    out = [row for row, stays in zip(rows, early, strict=True) if stays]
    for old in [*(row for row in late if random.random() < 0.7), *([None] * random.choice([0, 1, 3, 8]))]:
        # With a delay of centuries that would be centuries ago, where a moment minus the delay does not fit into 64 bits.
        time = table.later_time(max(moment - delay, table.since))
        if time is None:
            continue
        row = {name: old[i] if old and random.random() < 0.5 else table.new_value(name) for i, name in enumerate(names)}
        row[table.time] = time
        out.insert(random.randrange(len(out) + 1), tuple(row.values()))
    return out


def listed(values: pa.ChunkedArray) -> list:
    """The values. Those that are times stand as nanoseconds, because Python has no smaller part of a time than a microsecond."""
    return (values.cast(pa.int64()) if pa.types.is_timestamp(values.type) or pa.types.is_duration(values.type) else values).to_pylist()


def seen_by(core: dict, rows: pa.Table, moment: int, marked: bool = False, at_once: bool = False) -> list[tuple]:
    """The rows of a timed table that are known by `moment`, as texts, because NaN is not equal to itself. Without the columns that have the mark
    `hindsight`, unless they are asked for. Or those whose time has ended by then, if all rows were known `at_once`."""
    delay, period = (0, None) if at_once else (core.get("delay", 0), period_of(core))
    times, clock = rows.column(core["time"]), type_of(core["columns"][core["time"]])
    times = [known_at(time, clock, period) for time in times.cast(pa.int32() if clock.name == "date" else pa.int64()).to_pylist()]
    columns = [map(repr, listed(rows.column(i))) for i, column in enumerate(core["columns"]) if marked or not column.get("hindsight")]
    return [row for time, *row in zip(times, *columns, strict=True) if time + delay <= moment]


def timed(core: list[dict] | None) -> bool:
    """Whether the result of a program promises something."""
    return bool(core) and core[-1]["status"] == "timed"


def compare(core: list[dict], before: pa.Table, after: pa.Table, moment: int, counts: Counter) -> str:
    """What is wrong, or nothing. `counts` also learns how often there would be a difference without the mark, and without the delay and the period: if
    that is never, this test sees nothing."""
    last = core[-1]
    a, b = seen_by(last, before, moment), seen_by(last, after, moment)
    counts["compared"] += 1
    counts["with rows that were known"] += bool(a)
    counts["where the later rows differ"] += str(before) != str(after)
    counts["where a mark hides a difference"] += seen_by(last, before, moment, marked=True) != seen_by(last, after, moment, marked=True)
    counts["where the delay does"] += seen_by(last, before, moment, at_once=True) != seen_by(last, after, moment, at_once=True)
    return "" if a == b else f"the rows that are known by {written(moment)} differ if later data change:\n  {a}\n  {b}"
