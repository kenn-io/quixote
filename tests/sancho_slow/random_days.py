"""Random programs whose tables have a day in some place as their time, on data around the nights in which the clocks change.

`random_programs.py` writes them into its files `days_*.test`. A day counts from its end, which is what docs/design/sancho.md proves most lines about.
Mostly a day is over at midnight. Here are the places and nights in which a date came back after midnight, never came, or had 23, 25 or 27 hours."""
from __future__ import annotations

import datetime
import random as random_module

from . import zones
from .later_data import SECOND, ticks, written

NIGHTS = {
    "America/New_York": ["2024-11-03", "2024-03-10"], "Asia/Tokyo": ["2024-06-05"], "Europe/Paris": ["2025-10-26"], "Australia/Lord_Howe": ["2024-04-07"],
    # Midnight comes twice, or not at all.
    "America/Havana": ["2024-11-03"], "America/Sao_Paulo": ["2018-11-04"],
    # A date comes back after the next one has begun.
    "America/St_Johns": ["2006-10-29", "1988-10-30"], "America/Goose_Bay": ["2005-10-30"], "America/Moncton": ["2004-10-31"], "Antarctica/Casey": ["2010-03-05"],
    # A date is missing.
    "Pacific/Apia": ["2011-12-30"],
}
HOUR = 3600 * SECOND
LENGTHS = {"30 s": 30 * SECOND, "1 min": 60 * SECOND, "1 h": HOUR, "2 h": 2 * HOUR, "3 h": 3 * HOUR, "24 h": 24 * HOUR, "25 h": 25 * HOUR}
DAY = datetime.timedelta(1)


def number(day: datetime.date) -> int:
    return (day - datetime.date(1970, 1, 1)).days


class Place:
    """A time zone and some days around a night."""
    def __init__(self, random: random_module.Random):
        self.random = random
        self.zone = random.choice(sorted(NIGHTS))
        self.night = datetime.date.fromisoformat(random.choice(NIGHTS[self.zone]))
        self.days = [self.night + DAY * away for away in range(-4, 4)]
        self.ends = {day: zones.end(self.zone, number(day)) for day in self.days}

    def moment(self) -> int:
        """Just before, at or after the end of a day, or hours away from it. Often that of the night, or an hour before, when midnight can have come already."""
        pick = self.random.choice
        away = pick([0, 0, -1000, 1000, 30 * SECOND, -30 * SECOND, -1800 * SECOND, HOUR, -HOUR, -HOUR + 30 * SECOND, 2 * HOUR, 12 * HOUR, 16 * HOUR])
        return self.ends[pick([self.night - DAY, self.night - DAY, self.night, *self.days[1:]])] + away


class Input:
    """What random_programs.py needs of a table to change its later rows."""
    def __init__(self, place: Place, name: str, days: bool):
        pick = place.random.choice
        self.place, self.name, self.days, self.time = place, name, days, "day" if days else "ts"
        self.since = min(place.ends.values())
        self.series, self.create = ["sym"], f"TABLE {name} (sym VARCHAR, {self.time} {'DATE' if days else 'TIMESTAMPTZ'}, price DOUBLE, flag BOOLEAN)"
        count = pick([8, 16, 30])
        self.values = {name: [self.new_value(name) for _ in range(count)] for name in ("sym", self.time, "price", "flag")}
        # The longest does not fit into 64 bits together with a year.
        known = f"  known {self.time} + {pick(['30 s', '1 h', '2 h', '24 h', '25 h'] * 3 + ['2500000 h', '2560000 h'])}" if place.random.random() < 0.3 else ""
        self.lines = [f"input {name}", "  series sym : text", f"  time {self.time} : " + (f'date in "{place.zone}"' if days else "instant"), "  price : float", "  flag : bool?", *([known] if known else []), ""]

    def new_value(self, column: str):
        pick = self.place.random.choice
        if column == "flag":
            return pick([True, False, None])
        return pick(["A", "B"]) if column == "sym" else pick([1.5, 2.5, 7.0, 9.25, -3.0]) if column == "price" else pick(self.place.days).isoformat() if self.days else written(self.place.moment())

    def known_at(self, value: str) -> int:
        """When a row with this time is known, apart from the delay of the table."""
        return self.place.ends[datetime.date.fromisoformat(value)] if self.days else ticks(value)

    def later_time(self, moment: int):
        """A time that is known after a moment, or nothing."""
        pick = self.place.random.choice
        if not self.days:
            return written(moment + pick([1000, 30 * SECOND, 1800 * SECOND, HOUR, 5 * HOUR, 24 * HOUR]))
        later = [day for day, end in self.place.ends.items() if end > moment]
        return pick(later).isoformat() if later else None


class Program:
    """The lines of one program. A value is a text that can stand as an argument, and in brackets beside an operator."""
    def __init__(self, place: Place, inputs: list[Input]):
        self.random, self.zone = place.random, f'"{place.zone}"'
        self.elsewhere = [f'"{zone}"' for zone in ("Asia/Tokyo", "America/New_York", "Pacific/Apia") if zone != place.zone]
        self.tables = [(table.name, table.time, table.days, ["price", table.time]) for table in inputs]  # The name, the time, whether that is a day, and columns.
        self.text = [line for table in inputs for line in table.lines]
        self.found = {True: [], False: []}  # Times of rows that the table has found: days, and moments.
        self.flag = False  # Whether the source has a column that can be missing.

    def day(self, depth=0) -> str:
        pick, form = self.random.choice, self.random.randrange(9 if depth < 2 else 2)
        here = [self.time if self.of_days else f"date({self.time}, {self.zone})"]
        if form < 2:
            return pick(here + self.found[True] * 2)
        if form == 2:
            return f"date({self.moment(depth + 1)}, {self.zone})"
        if form == 8:
            # A day elsewhere, or one without a place. Both have another end or none, so nothing is known by them.
            return f"date({pick(here)})" if self.of_days or self.random.random() < 0.5 else f"date({self.time}, {pick(self.elsewhere)})"
        a = self.day(depth + 1)
        if self.flag and self.random.random() < 0.15:
            return f"({a} if flag else {a} - 1 day)"  # Refused unless somebody has asked for `flag`.
        if form < 6:
            return f"({a}) {pick(['- 1 day', '- 1 day', '- 2 days', '- 1 month', '+ 1 day'])}"
        return f"floor({a}, {pick(['1 week', '1 month', '1 day'])})" if form == 6 else f"{pick(['least', 'greatest'])}({a}, {self.day(depth + 1)})"

    def moment(self, depth=0) -> str:
        pick, form = self.random.choice, self.random.randrange(8 if depth < 2 else 2)
        if form < 2:
            here = [f"midnight({self.time}, {self.zone})", f"instant({self.time}, 16:00, {self.zone})"] if self.of_days else [self.time]
            return pick(here + self.found[False] * 2)
        if form < 5:
            return f"({self.moment(depth + 1)}) {pick('+--')} {pick(sorted(LENGTHS))}"
        if form == 5:
            return f"floor({self.moment(depth + 1)}, {pick(['1 day', '1 week', '1 month'])}, {self.zone})"
        return f"midnight({self.day(depth + 1)}, {self.zone})" if form == 6 else f"instant({self.day(depth + 1)}, {pick(['00:00', '00:30', '09:30', '23:59'])}, {self.zone})"

    def edge(self, days: bool) -> str:
        """A cut that is just in time, or just too late. In the places where a date comes back or a day is longer, others are."""
        pick, here, zone = self.random.choice, self.time, self.zone
        day = here if self.of_days else f"date({here}, {zone})"
        if days:
            if self.random.random() < 0.15:
                return f"{pick(['before', 'before', 'through'])} {f'date({day})' if self.of_days or self.random.random() < 0.3 else f'date({here}, {pick(self.elsewhere)})'}"
            forms = [f"before {day}", f"before {day} + 1 day", f"through {day} - 1 day", f"before floor({day}, {pick(['1 week', '1 month'])})", f"before floor({day}, 1 week) + 1 day"]
            forms += [f"through {day} - 2 days"] + [f"through {found} + 1 day" for found in self.found[True]] * 2
            if not self.of_days:
                forms += [f"through date({here} - {pick(['24 h', '25 h'])}, {zone})", f"before date({here} - {pick(['1 h', '2 h', '3 h'])}, {zone})", f"known by {here}", f"known by {here} - 1 h"]
            return pick(forms)
        more = pick(["", " + 1 h", " - 1 h", " + 30 s"])
        forms = [f"through midnight({day}, {zone}){more}", f"through midnight({day} - 1 day, {zone}) + {pick(['24 h', '25 h'])}", f"through instant({day} - 1 day, 23:59, {zone}) + 1 min", f"through instant({day}, 23:59, {zone})"]
        forms += [f"through midnight({day}, {zone}) + {pick(['24 h', '25 h'])}"] if self.of_days else [f"through floor({here}, {pick(['1 day', '1 week'])}, {zone}){more}", f"known by {here}"]
        return pick(forms)

    def lookup(self, number_: int) -> list[str]:
        pick = self.random.choice
        name, time, days, columns = pick(self.tables)
        word = pick(["through", "before", "before", "at", "known by"])
        cut = self.edge(days) if self.random.random() < 0.4 else f"{word} {self.moment() if not days or word == 'known by' else self.day()}"
        if cut.startswith(("through ", "before ")) and self.random.random() < 0.3:  # Many rows, with the one that is valid at the beginning.
            if days and not self.of_days and self.random.random() < 0.4:  # The own day of a moment is not known yet, so nothing may let it in.
                cut = f"before date({self.time}, {self.zone})"
            begins = cut.split(" ", 1)[1] if self.random.random() < 0.4 else self.day() if days else self.moment()
            return [f"  let many_{number_} = {name} of sym {pick(['', 'valid ', 'valid '])}{pick(['from', 'after'])} {begins} {cut}", f"  v{number_} = {pick(['count', 'first', 'last', 'max'])}(many_{number_}.{pick(columns)})"]
        self.found[days].append(f"found_{number_}.{time}")
        return [f"  let found_{number_} = last({name} of sym {cut})", f"  v{number_} = found_{number_}.{pick(columns)}"]

    def write(self) -> str:
        pick, chance = self.random.choice, self.random.random
        for number_ in range(pick([0, 1, 1, 2])):
            name, time, days, _ = pick(self.tables[:2])
            here = time if days else f"date({time}, {self.zone})"
            if chance() < 0.15:
                here = f"date({here})"  # This one is no time. The table has none then.
            key, of_days = pick([(here, True)] * 3 + [(f"floor({here}, 1 {unit})", True) for unit in ("week", "month", "quarter", "year")] +
                                [(f"floor({time}, 1 {unit}, {self.zone})", False) for unit in ("day", "week", "month", "quarter", "year") if not days])
            self.text += [f"table t{number_}: each group of {name} by sym, start = {key}", "  rows = count()", "  price = last(" + name + ".price)", ""]
            self.tables.append((f"t{number_}", "start", of_days, ["rows", "price", "start"]))
        name, self.time, self.of_days, _ = pick(self.tables)
        self.flag = name in ("trades", "daily")
        lines = [line for number_ in range(pick([1, 1, 2, 3])) for line in self.lookup(number_)]
        asked = ["  where flag is present"] if any("if flag" in line for line in lines) and chance() < 0.7 else []
        self.text += [f"table result: each row of {name}", *asked, *lines]
        if chance() < 0.25:
            other, time, days, columns = pick(self.tables)
            here = self.time if days == self.of_days else f"date({self.time}, {self.zone})" if days else f"midnight({self.time}, {self.zone})"
            self.text.append(f"  hindsight later_on = last({other} of sym from {here}).{pick(columns)}")
        if chance() < 0.1:
            self.text.append(f"  same = count(this within ({pick(['sym, ', ''])}{self.time}))")
        return "\n".join(self.text)


def day_programs(random: random_module.Random, count: int) -> tuple[Place, list[Input], list[str]]:
    place = Place(random)
    inputs = [Input(place, "trades", False), Input(place, "daily", True)]
    return place, inputs, [Program(place, inputs).write() for _ in range(count)]
