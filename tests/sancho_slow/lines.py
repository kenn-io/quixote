"""Which rows an aggregate or a pick looks at: the lines of appendix A, for a finished table and for the table that is being made.

A row is any object; the functions get what they need of it as functions or lists. So nothing here knows of names or types."""
from __future__ import annotations

from .values import Type, add_months, all_same, compare, stably_sorted
from . import zones


def end_of_time(time, clock: Type) -> int:
    """The end of an instant is the instant itself, that of a date is the end of its day (7.1)."""
    return time if clock.name == "instant" else zones.end(clock.zone, zones.checked(time))


def known_at(time, clock: Type, period: tuple[int, int, str] | None) -> int:
    """When a row is known, apart from the delay of its table: at the end of its time, or if that begins a period, at the end of the last day of this."""
    if period is None:
        return end_of_time(time, clock)
    months, days, zone = period
    first = time if clock.name == "date" else zones.local(zone, time)[0]
    return zones.end(zone, zones.checked(add_months(first, months) + days - 1))


# Rows of another table (6.1)

CUTS = {
    "from": lambda c: c >= 0, "after": lambda c: c > 0, "before": lambda c: c < 0, "through": lambda c: c <= 0, "at": lambda c: c == 0,
}


def cut_rows(rows: list, bounds: list[tuple], time, known_at) -> list:
    """The rows that every bound `(word, value)` keeps. A bound that is missing keeps none, and a row whose order column is missing is in no
    cut. `known` compares when a row is known."""
    if any(value is None for _, value in bounds):
        return []
    kept = []
    for row in rows:
        for word, value in bounds:
            if word == "known":
                if known_at(row) > value:
                    break
            elif time(row) is None or not CUTS[word](compare(time(row), value)):
                break
        else:
            kept.append(row)
    return kept


def has_no_range(bounds: list[tuple]) -> bool:
    """Whether a cut has a bound that is missing, or ends before it starts. Then it keeps no row, also none that was valid before."""
    given = dict(bounds)
    begins, ends = given.get("from", given.get("after")), given.get("through", given.get("before"))
    return None in given.values() or begins is not None and ends is not None and compare(ends, begins) < 0


def valid_row(rows: list, bounds: list[tuple], time, known_at, most: int | None):
    """The last row up to the beginning of a cut, of those that all its other bounds keep, or None. `rows` are in their order, and at most `most` nanoseconds old then."""
    if has_no_range(bounds):
        return None
    given = dict(bounds)
    begins = given.get("from", given.get("after"))
    others = [(word, value) for word, value in bounds if word not in ("from", "after")]
    there = [row for row in cut_rows(rows, others, time, known_at) if time(row) is not None and compare(time(row), begins) <= 0]
    return there[-1] if there and (most is None or begins - time(there[-1]) <= most) else None


def with_keys(rows: list, wanted: list, keys) -> list:
    """The rows whose series or key are the same as these values, so missing finds missing."""
    return [row for row in rows if all_same(keys(row), wanted)]


# Rows of the table that is being made (6.3, 6.4). `line` are the rows of one series in their order, and `at` is the place of the current one.

def shifted(line: list, at: int, count: int):
    """The row `count` places before (or after, if it is negative), or None."""
    place = at - count
    return line[place] if 0 <= place < len(line) else None


def last_rows(line: list, at: int, count: int) -> list:
    return line[max(0, at - count + 1):at + 1]


def next_rows(line: list, at: int, count: int) -> list:
    return line[at + 1:at + 1 + count]


def moved(time: int, span, sign: int) -> int | None:
    """A time that is a duration or a period earlier or later, or None if it lies beyond all times."""
    if isinstance(span, int):
        return time + sign * span
    months, days = span
    try:
        return (add_months(time, sign * months) if months else time) + sign * days
    except Exception:  # Before the year 1 or after 9999.
        return None


def last_span(line: list, at: int, span, time) -> list:
    """The current row and those before it with a time after t - D; all of them if t - D lies before every time."""
    start = moved(time(line[at]), span, -1)
    return [row for row in line[:at + 1] if start is None or time(row) > start]


def next_span(line: list, at: int, span, time) -> list:
    """The rows after the current one with a time up to t + D."""
    stop = moved(time(line[at]), span, 1)
    return [row for row in line[at + 1:] if stop is None or time(row) <= stop]


def peers(rows: list, current, keys) -> list:
    """`within`: all rows with the same values, wherever they stand."""
    mine = keys(current)
    return [row for row in rows if all_same(keys(row), mine)]


def series_of(rows: list, keys) -> list[list]:
    """The rows of each series, in the order in which the series come first. Within each the rows keep their order."""
    found: list[tuple[list, list]] = []
    index: dict = {}
    for row in rows:
        values = keys(row)
        mark = repr([None if v is None else type(v).__name__ if isinstance(v, str) else "n" for v in values])  # Only to look at fewer of them.
        for own, line in index.setdefault(mark, []):
            if all_same(own, values):
                line.append(row)
                break
        else:
            index[mark].append((values, line := [row]))
            found.append((values, line))
    return [line for _, line in found]


def groups(rows: list, keys) -> list[tuple[list, list]]:
    """The groups of rows with the same keys, as `(keys, members)`, in the order of their first members."""
    lines = series_of(rows, keys)
    return [(keys(line[0]), line) for line in lines]


def stretches(line: list, begins) -> list[list]:
    """`split when`: a new group begins at the first row, and at each one for which `begins(row)` is true. It is computed for every row, so an
    error in the first one counts."""
    made: list[list] = []
    for row in line:
        if begins(row) is True or not made:
            made.append([])
        made[-1].append(row)
    return made


def first_for_each(rows: list, count: int, keys) -> list:
    """`first n rows for each …`: the first n of each group, in the order of the rows."""
    taken: list[list] = []
    kept = []
    for row in rows:
        values = keys(row)
        for entry in taken:
            if all_same(entry[0], values):
                break
        else:
            taken.append(entry := [values, 0])
        if entry[1] < count:
            entry[1] += 1
            kept.append(row)
    return kept


__all__ = [name for name in dir() if not name.startswith("_")]
