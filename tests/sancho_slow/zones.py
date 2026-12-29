"""Days and local times in a time zone: section 2.5 and the functions of appendix B that take a zone."""
from __future__ import annotations

import datetime
import functools
import zoneinfo

from .values import DAY, EPOCH, ProgramFails

SECOND = 10**9
DAY_SECONDS = 86_400
FIRST, LAST = (datetime.date(year, 1, 1).toordinal() - EPOCH for year in (1970, 2200))  # A zone function is an error outside of these days.


def offset(name: str, second: int) -> int:
    """How many seconds the clocks of a zone are ahead of UTC at a moment."""
    moment = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc) + datetime.timedelta(seconds=second)
    return int(moment.astimezone(zoneinfo.ZoneInfo(name)).utcoffset().total_seconds())


@functools.lru_cache(maxsize=None)
def stretches(name: str, day: int) -> tuple[tuple[int, int, int], ...]:
    """The time around a day as (from, to, offset), in seconds: within each of them the clocks run on without a jump."""
    begin, stop = (day - 3) * DAY_SECONDS, (day + 4) * DAY_SECONDS
    found, start, now = [], begin, offset(name, begin)
    for second in range(begin + 900, stop + 1, 900):
        if (then := offset(name, second)) == now:
            continue
        low, high = second - 900, second  # The jump lies between these two.
        while high - low > 1:
            middle = (low + high) // 2
            low, high = (middle, high) if offset(name, middle) == now else (low, middle)
        found.append((start, high, now))
        start, now = high, then
    return (*found, (start, stop, now))


def parts(name: str, day: int) -> list[tuple[int, int, int]]:
    """The times at which the local date is this day, as (from, to, offset)."""
    made = []
    for start, stop, ahead in stretches(name, day):
        low, high = max(start, day * DAY_SECONDS - ahead), min(stop, (day + 1) * DAY_SECONDS - ahead)
        if low < high:
            made.append((low, high, ahead))
    return made


def checked(day: int) -> int:
    if not FIRST <= day < LAST:
        raise ProgramFails("a time zone is known for the years 1970 to 2199")
    return day


def end(name: str, day: int) -> int:
    """The first instant from which on every local date is later than this day."""
    # A day that did not exist ends with the one before. An earlier day can come back after this one, if the clocks go back far enough.
    return max(high for d in range(day - 2, day + 1) for _, high, _ in parts(name, d)) * SECOND


def beginning(name: str, day: int) -> int:
    """The first instant with this local date, or the end of the day before if there is none."""
    mine = parts(name, checked(day))
    return min(low for low, _, _ in mine) * SECOND if mine else end(name, day - 1)


def local(name: str, at: int) -> tuple[int, int]:
    """The local date and time of day of an instant."""
    checked(at // DAY)  # The years of an instant are those of UTC. Its local date can lie one day outside.
    return divmod(at + offset(name, at // SECOND) * SECOND, DAY)


def instant_at(name: str, day: int, time: int) -> int:
    """The first instant with this local date and this local time or a later one. If there is none, the end of the day."""
    found = []
    for low, high, ahead in parts(name, checked(day)):
        first = max(low * SECOND, day * DAY + time - ahead * SECOND)
        if first < high * SECOND:
            found.append(first)
    return min(found) if found else end(name, day)
