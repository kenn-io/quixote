"""Days and time zones (section 2.5 of the specification).

A date is a day in some time zone, and its beginning and end are instants. Everything here
is computed from the time zone data of the system for the years 1970 to 2199. Instants are
nanoseconds and dates are days, both since 1970-01-01.
"""
from __future__ import annotations

import bisect
import calendar
import datetime
import functools
import zoneinfo

SECOND = 10**9
UNITS = [("h", 3600 * SECOND), ("min", 60 * SECOND), ("s", SECOND), ("ms", 10**6), ("us", 10**3), ("ns", 1)]
DAY = 86_400 * SECOND
EPOCH = datetime.date(1970, 1, 1).toordinal()
LAST_DATE = datetime.date.max.toordinal()
FIRST_DAY, LAST_DAY = datetime.date.min.toordinal() - EPOCH, LAST_DATE - EPOCH
FIRST = (datetime.date(1970, 1, 1).toordinal() - EPOCH) * 86_400
LAST = (datetime.date(2200, 1, 1).toordinal() - EPOCH) * 86_400
STEP = 6 * 3600  # No zone changes its offset twice within six hours.


class Zone:
    def __init__(self, name: str):
        self.name = name
        info = zoneinfo.ZoneInfo(name)

        def offset(second: int) -> int:
            return int(datetime.datetime.fromtimestamp(second, info).utcoffset().total_seconds())

        # The seconds from which an offset holds, beginning some days early so that the first dates are whole.
        start, stop = FIRST - 5 * 86_400, LAST + 5 * 86_400
        self.starts, self.offsets = [start], [offset(start)]
        for second in range(start + STEP, stop, STEP):
            if offset(second) == self.offsets[-1]:
                continue
            low, high = second - STEP, second
            while high - low > 1:
                middle = (low + high) // 2
                low, high = (middle, high) if offset(middle) == self.offsets[-1] else (low, middle)
            self.starts.append(high)
            self.offsets.append(offset(high))
        begins, ends = {}, {}
        for i, (begin, shift) in enumerate(zip(self.starts, self.offsets)):
            end = self.starts[i + 1] if i + 1 < len(self.starts) else stop
            for day in range((begin + shift) // 86_400, (end - 1 + shift) // 86_400 + 1):
                begins.setdefault(day, max(begin, day * 86_400 - shift))
                ends[day] = min(end, (day + 1) * 86_400 - shift)
        # A date is over once every later instant has a later date.
        self.ends, over = {}, None
        for day in range(min(ends), max(ends) + 1):
            over = max(over, ends[day]) if over is not None and day in ends else ends.get(day, over)
            self.ends[day] = over
        self.begins = begins
        days = [day for day in range(FIRST // 86_400, LAST // 86_400) if day in begins]
        self.longest_day = max(self.ends[day] - begins[day] for day in days) * SECOND  # L
        self.day_step = max(self.ends[day + 1] - self.ends[day] for day in days) * SECOND  # D
        self.comes_back = max(0, *(self.ends[day - 1] - begins[day] for day in days)) * SECOND  # X

    def offset(self, instant: int) -> int:
        """The difference between local time and UTC, in nanoseconds."""
        second = instant // SECOND
        if not FIRST <= second < LAST:
            raise ValueError("time zones are defined for the years 1970 to 2199")
        return self.offsets[bisect.bisect_right(self.starts, second) - 1] * SECOND

    def changes(self, first: int, last: int) -> list[tuple[int, int]]:
        """The offsets for instants from `first` to `last`: from when, and how much, in nanoseconds."""
        low = max(0, bisect.bisect_right(self.starts, first // SECOND) - 1)
        high = max(low + 1, bisect.bisect_right(self.starts, last // SECOND))
        return [(self.starts[i] * SECOND, self.offsets[i] * SECOND) for i in range(low, high)]

    def date(self, instant: int) -> int:
        return (instant + self.offset(instant)) // DAY

    def time_of_day(self, instant: int) -> int:
        return (instant + self.offset(instant)) % DAY

    def end(self, day: int) -> int:
        self._check(day)
        return self.ends[day] * SECOND

    def begin(self, day: int) -> int:
        self._check(day)
        return self.begins[day] * SECOND if day in self.begins else self.ends[day - 1] * SECOND

    def instant(self, day: int, time: int) -> int:
        """The first instant with this local date and at least this local time, or else the end of the date."""
        self._check(day)
        if day in self.begins:
            begin, end = self.begins[day] * SECOND, self.ends[day] * SECOND
            for start, shift in self.changes(begin, end - 1):
                stop = next((s for s, _ in self.changes(begin, end - 1) if s > start), end)
                candidate = max(begin, start, day * DAY + time - shift)
                if candidate < min(stop, end) and (candidate + shift) // DAY == day:
                    return candidate
        return self.end(day)

    def _check(self, day: int) -> None:
        if not FIRST <= day * 86_400 < LAST:
            raise ValueError("time zones are defined for the years 1970 to 2199")


@functools.cache
def zone(name: str) -> Zone:
    return Zone(name)


def exists(name: str) -> bool:
    try:
        zoneinfo.ZoneInfo(name)
    except (zoneinfo.ZoneInfoNotFoundError, ValueError, OSError):
        return False
    return True


def version() -> str:
    """The version of the time zone data, as far as the system tells."""
    try:
        import tzdata
        return tzdata.IANA_VERSION
    except ImportError:
        pass
    for path in zoneinfo.TZPATH:
        try:
            with open(f"{path}/tzdata.zi") as file:
                return file.readline().removeprefix("# version").strip()
        except OSError:
            continue
    return "of this system"


def date_of(day: int) -> datetime.date:
    return datetime.date.fromordinal(day + EPOCH)


def day_of(date: datetime.date) -> int:
    return date.toordinal() - EPOCH


def add_period(day: int, months: int, days: int) -> int:
    """A date some months and days later. The day of the month stays, or is the last one of a shorter month."""
    date = date_of(day)
    if months:
        year, month = divmod(date.year * 12 + date.month - 1 + months, 12)
        if not 1 <= year <= 9999:
            raise ValueError(f"the year {year} is not between 1 and 9999")
        date = datetime.date(year, month + 1, min(date.day, calendar.monthrange(year, month + 1)[1]))
    if not 1 <= date.toordinal() + days <= LAST_DATE:
        raise ValueError("a date is not between the years 1 and 9999")
    return day_of(date) + days


def floor_date(day: int, months: int, days: int) -> int:
    """The first date of the day, week, month, quarter or year."""
    if days == 7:
        return day - (day + 3) % 7  # 1970-01-01 was a Thursday.
    if days == 1:
        return day
    date = date_of(day)
    return day_of(datetime.date(date.year, (date.month - 1) // months * months + 1, 1))
