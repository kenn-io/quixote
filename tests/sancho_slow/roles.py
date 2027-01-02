"""The key, the series, the time and the order of each table, from the text of the program alone, as docs/design/sancho.md says.

The interpreter takes the expressions of a program from the core that the checker prints. If it took the roles from there, too, a mistake of the checker in
them would be on both sides, and no comparison could show it. So `compare` works them out a second time and says where the core has something else. It reads
only as much of a program as it needs: whole lines, the lists of names in them, and the few forms of a group key that are made from a time."""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from fractions import Fraction
import functools
import math
import re
import zoneinfo

from . import zones
from .values import DAY

TOKEN = re.compile(r'"(?:[^"\\]|\\.)*"|\d[\d_]*(?:\.[\d_]+)?(?:[eE][-+]?\d+)?|\w+|[=!<>]=|\S')
# The words that cannot be names and have a value behind them. There `down` is a name.
WORDS = {"and", "or", "not", "if", "else", "otherwise", "is", "in", "like", "from", "after", "before", "through", "where", "within", "of", "as"}
UNITS = {"ns": 1, "us": 10**3, "ms": 10**6, "s": 10**9, "min": 60 * 10**9, "h": 3600 * 10**9}
MOST_DAYS = {"day": 1, "week": 7, "month": 31, "quarter": 92, "year": 366}  # Of a period.
PERIODS = {"day": "0 1", "week": "0 7", "month": "1 0", "quarter": "3 0", "year": "12 0"}  # As the core writes them.
WITHIN = {"day": PERIODS, "week": {"week"}, "month": {"month", "quarter", "year"}, "quarter": {"quarter", "year"}, "year": {"year"}}  # Those that have whole ones of it.


class Differs(AssertionError):
    """The core has something else than the program says."""


@dataclass
class Shape:
    """What is known of a table without a look at its values. `order` are the columns that put rows of one series and one time in order."""
    name: str
    kind: str
    source: str | None = None
    single: bool = False  # Whether it can have only one row, so that a lookup needs no key.
    columns: list[str] = field(default_factory=list)
    keys: list[str] = field(default_factory=list)
    series: list[str] = field(default_factory=list)
    time: str | None = None
    zone: str | None = None  # Of a time that is a date.
    clock: bool = False
    delay: int | None = 0  # Nothing if it is written in a way that is not read here.
    period: tuple[str, str] | None = None  # What each time begins, such as a month, and its time zone. Then the delay counts from the end of that.
    ties: list[str] = field(default_factory=list)
    sorted: bool = False  # Whether a `sort by` here or above says in which order the rows are given out.
    sort: list[bool] = field(default_factory=list)  # For each value of `sort by` whether it goes down.
    first: int | None = None
    counted: bool = True  # Whether `first` could be read.
    for_each: list[str] = field(default_factory=list)
    definitions: dict[str, list[str]] = field(default_factory=dict)  # The bodies, in which nothing else that has a name is left but columns.


def split(tokens: list[str], sign: str = ",") -> list[list[str]]:
    """The parts between the signs that stand in no bracket."""
    parts, depth = [[]], 0
    for token in tokens:
        depth += (token in "([") - (token in ")]")
        if token == sign and not depth:
            parts.append([])
        else:
            parts[-1].append(token)
    return parts


def without_brackets(tokens: list[str]) -> list[str]:
    while tokens[:1] == ["("] and tokens[-1] == ")" and all(sum((t == "(") - (t == ")") for t in tokens[:n]) > 0 for n in range(1, len(tokens))):
        tokens = tokens[1:-1]
    return tokens


def is_definition(line: list[str]) -> bool:
    """Whether this is `define a = b` or `measure a = b`, and not a column with such a name."""
    return line[0] in ("define", "measure") and line[1] not in ("=", ":")


def in_lines(program: str) -> list[tuple[bool, list[str]]]:
    """The lines as words and signs, and whether each belongs to the declaration above it."""
    lines: list[tuple[bool, list[str]]] = []
    for text in program.split("\n"):
        tokens = TOKEN.findall(re.sub(r'("(?:[^"\\]|\\.)*")|--.*', lambda found: found[1] or "", text))
        indent = len(text) - len(text.lstrip(" "))
        if tokens and indent >= 4:
            lines[-1][1].extend(tokens)
        elif tokens:
            lines.append((indent > 0, tokens))
    return lines


@functools.lru_cache(maxsize=None)
def zones_by_letters() -> dict[str, str]:
    return {name.lower(): name for name in zoneinfo.available_timezones()}


def zone_of(text: str) -> str:
    """The zone that a text names. The case of its letters does not matter."""
    return zones_by_letters()[text[1:-1].lower()]


@functools.lru_cache(maxsize=None)
def lengths(zone: str) -> tuple[int, int]:
    """The longest day of a zone, and the most that lies between the ends of two days that follow each other. Only a day near a jump of the clocks is no
    ordinary one. From 2038 on the rules stay the same."""
    before = zones.offset(zone, 0)
    near = {0}
    for day in range(1, 27_000):
        if (now := zones.offset(zone, day * zones.DAY_SECONDS)) != before:
            near.update(range(max(day - 3, 1), day + 4))
        before = now
    ends = {day: zones.end(zone, day) for day in {*near, *(day - 1 for day in near if day)}}
    return max(ends[day] - zones.beginning(zone, day) for day in near), max([DAY, *(ends[day] - ends[day - 1] for day in near if day)])


class Reader:
    """Reads a program from the top. `moments` are for each table the columns that are an instant in every row."""
    def __init__(self, program: str, moments: dict[str, list[str]]):
        self.moments = moments
        self.values: dict[str, list[str]] = {}  # Of the whole program.
        self.functions: dict[str, tuple[list[str], list[str]]] = {}  # The parameters and the body, in which no other function and no value of the program is left.
        self.patterns: dict[str, tuple[dict[str, list[str] | None], list[str], list[list[str]]]] = {}  # The parameters of a table with their defaults, its header and its lines.
        self.shapes: dict[str, list[Shape]] = {}  # For each name the table, and one more behind it if `keep only` picks from it.
        declared: list[list[list[str]]] = []
        for belongs, tokens in in_lines(program):
            if belongs:
                declared[-1].append(tokens)
            else:
                declared.append([tokens])
        for (head, *lines) in declared:
            if head[0] in ("let", "parameter"):
                self.values[head[1]] = head[head.index("=") + 1:] if "=" in head else []
            elif head[0] == "function":
                end = head.index(")")
                parameters = [names[0] for names in split(head[3:end])]
                self.functions[head[1]] = parameters, self.plain(head[end + 2:], Shape("", "", columns=parameters))
            elif head[0] == "input":
                self.shapes[head[1]] = [self.input(head[1], [line for line in lines if not is_definition(line)])]
                self.define(self.shapes[head[1]][-1], lines)
            else:
                self.table_or_pattern(head[2:] if head[0] == "hindsight" else head[1:], lines)

    def table_or_pattern(self, head: list[str], lines: list[list[str]]) -> None:
        """`table bars(T, width): …` is kept, and `table minutes = bars(trades, 1 min)` is the same with what is given in the places of the parameters."""
        name, sign, *rest = head
        if sign == ":":
            self.table(head, lines)
        elif sign == "(":
            end = next(n for n in range(2, len(head) + 1) if head[1:n].count("(") == head[1:n].count(")"))
            parameters = {part[0]: part[2:] or None for part in split(head[2:end - 1])}
            self.patterns[name] = parameters, head[end:], lines
        else:
            parameters, header, lines = self.patterns[rest[0]]
            given, parts = dict(parameters), split(rest[2:-1])
            for parameter, part in zip(parameters, parts):
                if part[1:2] != [":"]:
                    given[parameter] = part
            given |= {part[0]: part[2:] for part in parts if part[1:2] == [":"]}
            # In its definitions the table can look into itself, by the name that it has there. All else that has this name is something of its own.
            itself = {rest[0]: [name]}
            written = [[word for at, token in enumerate(line) for word in self.argument(itself if is_definition(line) and token == rest[0] and line[at + 1:at + 2] in (["."], ["of"], ["as"], ["["]) else given, line, at, token)]
                       for line in (header, *lines)]
            self.table([name, *written[0]], written[1:])

    def define(self, made: Shape, lines: list[list[str]]) -> None:
        for line in filter(is_definition, lines):
            made.definitions[line[1]] = self.plain(line[3:], made)

    def plain(self, tokens: list[str], source: Shape | None) -> list[str]:
        """An expression with the values and the functions of the program and the definitions of the source put in for their names. A column of the
        source hides a value."""
        out, at = [], 0
        while at < len(tokens):
            token, called = tokens[at], tokens[at + 1:at + 2] == ["("]
            if called and token in self.functions:
                end = next(n for n in range(at + 2, len(tokens) + 1) if tokens[at + 1:n].count("(") == tokens[at + 1:n].count(")"))
                parameters, body = self.functions[token]
                given = dict(zip(parameters, (self.plain(part, source) for part in split(tokens[at + 2:end - 1])), strict=True))
                out += ["(", *(word for n, part in enumerate(body) for word in self.argument(given, body, n, part)), ")"]
                at = end
                continue
            if source and token in source.definitions and self.names(tokens, at) and tokens[at + 1:at + 2] != ["."]:
                out += ["(", *source.definitions[token], ")"]
                at += 1
                continue
            named = token in self.values and self.names(tokens, at) and not (source and token in source.columns) and tokens[at + 1:at + 2] != ["."]
            out += ["(", *self.plain(self.values[token], None), ")"] if named else [token]
            at += 1
        return without_brackets(out)

    @staticmethod
    def names(tokens: list[str], at: int) -> bool:
        """Whether a word stands for a value, and is no unit, no column behind a point and no function."""
        unit = at > 0 and tokens[at - 1][0].isdigit() and (tokens[at] in UNITS or tokens[at].rstrip("s") in MOST_DAYS)
        return not unit and tokens[at - 1:at] != ["."] and tokens[at + 1:at + 2] != ["("]

    def argument(self, given: dict[str, list[str]], body: list[str], at: int, word: str) -> list[str]:
        """What stands for one word of a body where the function is used."""
        if word not in given or not self.names(body, at):
            return [word]
        return given[word] if len(given[word]) == 1 else ["(", *given[word], ")"]

    def number(self, tokens: list[str], source: Shape) -> int | None:
        """A whole number, which can have a name or be calculated from others. Nothing if it is written in another way."""
        tokens = self.plain(tokens, source)
        for sign, join in (("+", sum), ("-", lambda values: values[0] - sum(values[1:])), ("*", math.prod)):
            if len(parts := split(tokens, sign)) > 1:
                values = [self.number(part, source) for part in parts]
                return None if None in values else join(values)
        return int(tokens[0].replace("_", "")) if len(tokens) == 1 and tokens[0][0].isdigit() else None

    def duration(self, tokens: list[str], source: Shape) -> int | None:
        tokens = self.plain(tokens, source)
        if len(tokens) == 2 and tokens[1] in UNITS:
            length = Fraction(tokens[0].replace("_", "")) * UNITS[tokens[1]]
            return int(length) if length.denominator == 1 else None
        return None

    def input(self, name: str, lines: list[list[str]]) -> Shape:
        made, types = Shape(name, "input"), {}
        roles = {"key": made.keys, "series": made.series, "time": []}
        for tokens in lines:
            role = tokens[0] if tokens[0] in roles and tokens[1] != ":" else None
            tokens = tokens[1:] if role else tokens
            if tokens[0] == "known" and tokens[1] != ":":
                made.delay = self.delay(tokens[1:])
            elif tokens[1:2] == [":"]:
                made.columns.append(tokens[0])
                types[tokens[0]] = tokens[2:]
            if role:
                roles[role] += [names[0] for names in split(tokens)]
        if roles["time"]:
            made.time, made.clock = roles["time"][0], True
            of = types[made.time]
            made.zone = zone_of(of[2]) if of[:2] == ["date", "in"] else None
        return made

    def delay(self, tokens: list[str]) -> int | None:
        """Of `known ts + 2 h`."""
        first, *more = split(self.plain(tokens, None), "+")
        return 0 if not more else self.duration(more[0], Shape("", "")) if len(more) == 1 else None

    def table(self, head: list[str], lines: list[list[str]]) -> None:
        name, _, *head = head  # The colon.
        kind = "one" if head[0] == "one" else "groups" if head[1] == "group" else "rows"
        source = self.shapes[head[3]][-1]
        made = Shape(name, kind, source.name, kind == "one" or kind == "rows" and source.single)
        if kind == "rows":
            for column in (*source.keys, *source.series, *([source.time] if source.time else []), *source.ties):
                self.add(made, column)
            made = replace(made, keys=source.keys, series=source.series, time=source.time, zone=source.zone, clock=source.clock, delay=source.delay, period=source.period, ties=source.ties, sorted=source.sorted)
        elif kind == "groups":
            by = head[5:]
            depths = [sum((t in "([") - (t in ")]") for t in by[:at]) for at in range(len(by))]
            end = next((at for at, token in enumerate(by) if token == "where" and not depths[at]), len(by))
            self.group_keys(made, source, split(by[:end]))
        calculated = [line for line in lines if not is_definition(line)]
        only = self.lines(made, source, calculated)
        if kind == "rows" and any(line[:2] == ["keep", "all"] and line[2:3] != ["="] for line in calculated):  # Those of the source whose columns are all still there, with the same values.
            new = {line[line[0] == "hindsight"] for line in calculated if line[1 + (line[0] == "hindsight")] == "="}
            made.definitions = {word: body for word, body in source.definitions.items() if all(token in made.columns and token not in new for token in body if token in source.columns)}
        if not only:
            self.define(made, lines)
        self.shapes[name] = [made]
        if only:
            stays = {column for column in made.columns if column in only}
            picked = replace(made, kind="rows", source=name, columns=only, sort=[], first=None, counted=True, for_each=[])
            if not stays.issuperset(made.keys):
                picked.keys = []
            if not stays.issuperset([*made.series, *([made.time] if made.time else []), *made.ties]):
                picked = replace(picked, series=[], time=None, zone=None, clock=False, delay=0, period=None, ties=[])
            picked.definitions = {word: body for word, body in made.definitions.items() if all(token in only for token in body if token in made.columns)}
            self.define(picked, lines)
            self.shapes[name].append(picked)

    @staticmethod
    def add(made: Shape, column: str) -> None:
        if column not in made.columns:
            made.columns.append(column)

    def group_keys(self, made: Shape, source: Shape, keys: list[list[str]]) -> None:
        """One of the keys is the time if it is made from that of the source. If the source has no clock, the one that is a moment
        puts the groups in order, and a day does if the program says so."""
        moments = []
        for tokens in keys:
            said = tokens[0] == "time" and len(tokens) > 1 and tokens[1] != "="
            name, *rest = tokens[1:] if said else tokens
            self.add(made, name)
            found = self.moment(rest[1:] or [name], source) if source.clock else None
            if found or said:
                moments.append((said, name, *(found or (None, 0, None))))
        made.keys, made.ties = list(made.columns), list(made.columns)
        if not source.clock:
            made.time = next((name for said, name, *_ in moments if said), None) or next((name for name in made.keys if name in self.moments[made.name]), None)
        elif moments:
            _, made.time, made.zone, later, made.period = max(moments, key=lambda moment: moment[0])
            made.clock = True
            made.delay = None if source.delay is None or later is None else source.delay + later
        if made.time:
            made.series = [name for name in made.keys if name != made.time]

    @staticmethod
    def rest(source: Shape) -> int:
        """How much later than its time the period of a row of the source ends at most."""
        if not source.period:
            return 0
        (unit, zone), (longest, step) = source.period, lengths(source.period[1])
        return (0 if source.zone else longest) + (MOST_DAYS[unit] - 1) * step

    def moment(self, tokens: list[str], source: Shape) -> tuple[str | None, int | None, tuple[str, str] | None] | None:
        """Whether a key is made from the time of the source: the zone if it is a day, how long after it the last row can come, and the period that it begins. Then
        the last row can come so long after the end of that."""
        tokens = self.plain(tokens, source)
        if tokens in ([source.time], [source.name, ".", source.time]):
            return source.zone, 0, source.period
        # One call and nothing behind it. A value that was put in for its name has brackets, too, as in `floor(ts, 2 s) + (1 s)`.
        if len(tokens) < 4 or tokens[1] != "(" or without_brackets(tokens[1:]) == tokens[1:]:
            return None
        function, arguments = tokens[0], [self.plain(part, source) for part in split(tokens[2:-1])]
        of_time = arguments[0] in ([source.time], [source.name, ".", source.time])
        if function == "date" and len(arguments) == 2 and of_time and not source.zone:
            return zone_of(arguments[1][0]), self.rest(source), None  # A day counts from its end, so all of it is there.
        if function != "floor" or len(arguments) < 2:
            return None
        if len(arguments[1]) == 2 and arguments[1][1].rstrip("s") in MOST_DAYS and arguments[1][1] != "s":
            unit = arguments[1][1].rstrip("s")
            if arguments[1][0] != "1":
                return None
            if len(arguments) == 3:
                zone, of_zone = (zone_of(arguments[2][0]), None) if of_time and not source.zone else (None, None)
            else:
                day = self.moment(arguments[0], source)
                zone = of_zone = day[0] if day and arguments[0][0] != "floor" else None
            if not zone:
                return None
            fits = not source.period or source.period[1] == zone and unit in WITHIN[source.period[0]]
            return of_zone, 0 if fits else self.rest(source), (unit, zone)
        width = self.duration(arguments[1], source) if of_time and not source.zone else None
        return (None, None if width is None else width + self.rest(source), None) if of_time and not source.zone else None

    @staticmethod
    def picks(line: list[str]) -> bool:
        """Whether this is `keep only a, b`. In `keep only` and `keep only, a` it is a column."""
        return line[:2] == ["keep", "only"] and line[2:3] not in ([], [","])

    def lines(self, made: Shape, source: Shape, lines: list[list[str]]) -> list[str] | None:
        """The columns and the end of a table. What `keep only` leaves is given back."""
        lines = [line[1:] if line[0] == "hindsight" and line[1] != "=" else line for line in lines]
        inherited, own = list(made.columns), {line[0] for line in lines if line[1] == "="}
        own |= {names[0] for line in lines if line[0] == "keep" and line[1] not in ("=", "all") and not self.picks(line) for names in split(line[1:])}
        for line in lines:
            word, *rest = line
            if rest[0] == "=":
                self.add(made, word)
            elif self.picks(line):
                return [names[0] for names in split(rest[1:])]
            elif word == "keep" and rest[0] == "all":
                left_out = {names[0] for names in split(rest[2:])} if rest[1:2] == ["except"] else set()
                for column in source.columns:
                    if column in inherited or column not in own and column not in left_out:
                        self.add(made, column)
            elif word == "keep":
                for names in split(rest):
                    self.add(made, names[0])
            elif word == "sort":
                made.sort, made.sorted = [part[-1] == "down" and len(part) > 1 and re.match(r'[\w")\]]', part[-2]) is not None and part[-2] not in WORDS for part in split(rest[1:])], True
            elif word == "first":
                rows = next(at for at, token in enumerate(rest) if at and token in ("row", "rows"))
                made.first = self.number(rest[:rows], source)
                made.counted = made.first is not None
                made.for_each = [names[0] for names in split(rest[rows + 3:])] if rest[rows + 1:rows + 3] == ["for", "each"] else []
        return None


def compare(program: str, core: list[dict]) -> None:
    """Whether the core has the same tables with the same roles in the same order, or `Differs`. It is asked only for the types of group keys."""
    # A key is what the header says. A `where` in a line below can still find that it is there, and then only the type of the column has no `?`.
    moments = {table["name"]: [column["name"] for column in table["columns"] if column["type"] == "instant" and not column.get("value", column)["optional"]] for table in reversed(core)}
    shapes = Reader(program, moments).shapes
    places: dict[str, list[int]] = {}
    single: list[bool] = []
    for at, printed in enumerate(core):
        name, columns = printed["name"], [column["name"] for column in printed["columns"]]
        above = places.setdefault(name, [])
        if len(above) >= len(shapes.get(name, [])):
            raise Differs(f"the core has the table {name} once more than the program")
        shape = shapes[name][len(above)]

        def named(those):
            return [columns[one] for one in those]
        have = {"kind": printed["kind"], "columns": columns, "keys": named(printed["keys"]), "series": named(printed["series"]), "time": named([printed["time"]] if "time" in printed else []),
                "clock": printed["clock"], "delay": printed.get("delay", 0), "period": printed.get("period"), "ties": named(printed["ties"]), "sorted": "sorted" in printed or "sort" in printed,
                "sort": [down for _, down in printed.get("sort", [])], "first": printed.get("first"), "for each": named(printed.get("for_each", [])), "source": printed.get("source")}
        want = {"kind": shape.kind, "columns": shape.columns, "keys": shape.keys, "series": shape.series, "time": [shape.time] if shape.time else [], "clock": shape.clock,
                "delay": have["delay"] if shape.delay is None else shape.delay, "period": [PERIODS[shape.period[0]], shape.period[1]] if shape.period else None, "ties": shape.ties, "sorted": shape.sorted, "sort": shape.sort, "first": shape.first if shape.counted else have["first"], "for each": shape.for_each,
                "source": places[shape.source][-1] if shape.source else None}
        for what, should in want.items():
            if have[what] != should:
                raise Differs(f"{what} of the table {name}: the core has {have[what]}, and by the program it is {should}")
        for step in printed.get("steps", []):
            if "lookup" in step and step["lookup"]["by"] == "key" and not step["lookup"]["keys"] and not single[step["lookup"]["table"]]:
                raise Differs(f"the table {name} takes the only row of {core[step['lookup']['table']]['name']}, which can have several")
        above.append(at)
        single.append(shape.single)
    if any(len(places.get(name, [])) != len(made) for name, made in shapes.items()):
        raise Differs("the program has more tables than the core")
