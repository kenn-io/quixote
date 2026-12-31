"""Cuts a program into files that use each other, and says what has to come out: exactly the program that all of them are together.

Each declaration goes into a file that stands behind all files whose names it reads, so the files are one program in another order. The second text has the
declarations in this order without any file, and the checker has to make the same of both, down to the line that a message names. The files also get names that
stand somewhere else already. If one of them were seen where nobody has taken it, the first text would mean something else, or be refused. And what a file keeps
to itself often gets the name of something in another file there, such as that of the table which is made with it. The second text has the names as they were.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import re

DECLARATION = re.compile(r"(?:hindsight )?(?P<what>input|table|let|parameter|function) (?P<name>\w+)")
# What has a name beside the declarations: columns, definitions, values and rows of a table, parameters. A name behind a dot is one of these.
OTHER_NAME = re.compile(r"^ +(?:(?:hindsight|let|define|measure|key|series|time|known|order) )*(\w+)(?= *[:=])|\bas (\w+)|\.(\w+)|(?:\bby |, )(?:time )?(\w+)(?= = )|(\w+)(?=:)", re.MULTILINE)
PARAMETERS = re.compile(r"^(?:hindsight )?(?:table|function) \w+\((.*?)\)(?=:| =)")
WORDS = {"last", "first", "count", "key"}  # Names here that are also words of the language, so some things cannot have them.
LISTED = re.compile(r"^ +(?:keep|sort by|key|series|time|order)\b(.*)", re.MULTILINE)
WORD = re.compile(r'"(?:[^"\\]|\\.)*"|--.*|(?<![\w.])[A-Za-z_]\w*')


@dataclass
class Part:
    text: str
    name: str
    what: str
    reads: set[str]
    file: int = 0
    words: set[str] = field(default_factory=set)
    renamed: str = ""  # The text with the names that it has in its file.


@dataclass
class Cut:
    files: dict[str, str] = field(default_factory=dict)
    program: str = ""
    whole: str = ""  # The same as one text.
    lines: dict[tuple[str | None, int], int] = field(default_factory=dict)  # From a file and a line in it to the line of the whole text.
    renamed: dict[str, str] = field(default_factory=dict)  # From names in the whole text to those that they have in their file.


def parts_of(program: str) -> list[Part]:
    """Its declarations with the lines that belong to them. Empty lines and comments stay with the one above."""
    parts: list[Part] = []
    for line in program.strip("\n").split("\n"):
        found = DECLARATION.match(line)
        if found:
            parts.append(Part(line, found["name"], found["what"], set()))
        elif parts:
            parts[-1].text += "\n" + line
        else:
            return []
    for part in parts:
        part.text = part.renamed = part.text.rstrip("\n")
        # More than it reads, because a column can have the name of a value. Then the file sees both, as the whole program does.
        part.words = {word for word in WORD.findall(part.text) if word[0] not in '"-'}
        part.reads = part.words - {part.name}
    return parts


def other_names(program: str) -> set[str]:
    """All names in it that something beside a declaration has."""
    out = {name for found in OTHER_NAME.findall(program) for name in found if name}
    for line in program.split("\n"):
        if found := PARAMETERS.match(line):
            out.update(WORD.findall(found[1]))
    return out.union(*(WORD.findall(names) for names in LISTED.findall(program)))


def rename(random, program: str, parts: list[Part], where: dict[str, int], many: int) -> dict[str, str]:
    """Gives some of what a file keeps to itself the name of something in another file that this one does not know."""
    others = other_names(program) | WORDS
    out: dict[str, str] = {}
    for part in random.sample(parts, len(parts)):
        own = [one for one in parts if one.file == part.file]
        if part.file == many or part.name in others or any(part.name in one.reads for one in parts if one.file != part.file) or random.random() < 0.3:
            continue
        known = set().union(*(one.words for one in own), {out.get(one.name, one.name) for one in own})
        # A column or a row with the name could mean something in this file, because its tables can come from there.
        free = [one.name for one in parts if one.file != part.file and one.name not in known | others and one.name not in out.values()]
        if free:
            out[part.name] = random.choice(free)
    for old, new in out.items():
        part = next(one for one in parts if one.name == old)
        for one in parts:
            if one.file == part.file:
                one.renamed = WORD.sub(lambda found, old=old, new=new: new if found[0] == old else found[0], one.renamed)
    return out


def cut(random, program: str) -> Cut | None:
    """The program in files, or nothing if it has no part that can stand in another one."""
    parts = parts_of(program)
    if len(parts) < 2 or len({part.name for part in parts}) < len(parts):
        return None
    many = random.choice([1, 1, 2, 3])  # Files beside the program itself, which has the number `many`.
    where: dict[str, int] = {}
    for at, part in enumerate(parts):
        part.reads &= where.keys()
        # A part above this one can have its name for something else, such as a column or a parameter. In one text that is right only as long as it stands above.
        least = max([where[name] for name in part.reads] + [other.file for other in parts[:at] if part.name in other.words], default=0)
        # The last table is the result, and only the program has parameters.
        part.file = many if part.what == "parameter" or at == len(parts) - 1 else random.randint(least, many)
        where[part.name] = part.file
    if all(part.file == many for part in parts):
        return None
    out, names = Cut(), [random.choice(["library/{}.sancho", "{}", "a-b/{}.sancho", "../{}"]).format(f"part_{number}") for number in range(many)]
    whole: list[str] = []
    out.renamed = rename(random, program, parts, where, many)
    for number in range(many + 1):
        own = [part for part in parts if part.file == number]
        if not own:
            continue
        taken: dict[int, list[str]] = {}
        for name in sorted(set().union(*(part.reads for part in own))):
            if where[name] != number:
                taken.setdefault(where[name], []).append(name)
        used = set().union(*(part.words for part in own))
        if number == many:
            # A file is a part of the program if something uses it, and they stand in the order in which they are used. So this one takes from each.
            for other in {part.file for part in parts} - {many, *taken}:
                if not (others := [part.name for part in parts if part.file == other and part.name not in used and part.name not in out.renamed]):
                    return None
                taken[other] = [random.choice(others)]
        lines = []
        for other, reads in sorted(taken.items(), key=lambda one: one[0] if number == many else random.random()):
            for names_there in ([reads] if random.random() < 0.7 else [[name] for name in reads]):
                lines.append(f'use {", ".join(names_there)} from "{names[other]}"')
        # Names of other files that this one has not taken. Whoever reads it sees only these.
        free = [part for part in parts if part.file != number and part.name not in set().union(*taken.values(), {out.renamed.get(part.name, part.name) for part in own})]
        for part in random.sample(free, min(len(free), random.choice([0, 1, 2]))):
            if part.name not in used:
                lines.append(random.choice([f"let {part.name} = -77", f"let {part.name} = true"]))
        file = None if number == many else names[number]
        for part in own:
            if random.random() < 0.5:
                lines.append("")
            for line, before in zip(part.renamed.split("\n"), part.text.split("\n"), strict=True):
                lines.append(line)
                whole.append(before)
                out.lines[file, len(lines)] = len(whole)
        text = "\n".join(lines)
        if file is None:
            out.program = text
        else:
            out.files[file] = text
    out.whole = "\n".join(whole)
    return out


PLACE = re.compile(r"(?P<begin>Sancho error)(?: in (?P<file>.+?))? at line (?P<line>\d+)|(?P<used>used in )line (?P<line_2>\d+)(?P<column>, column \d+)(?: of (?P<file_2>.+?))?(?=, in |\n|$)|\bline (?P<line_3>\d+)(?: of (?P<file_3>\S+))?(?= defines|\"|$)")


def in_the_whole(made: Cut, message: str) -> str:
    """The same message for the whole text: with its lines, and without files."""
    at = [None]

    def moved(found):
        if found["begin"]:
            at[0] = found["file"]
            return f"Sancho error at line {made.lines.get((found['file'], int(found['line'])), '?')}"
        if found["used"]:
            file = None if found["file_2"] == "the program" else found["file_2"]
            return f"used in line {made.lines.get((file, int(found['line_2'])), '?')}{found['column']}"
        return f"line {made.lines.get((found['file_3'] or at[0], int(found['line_3'])), '?')}"
    return PLACE.sub(moved, message)


def of_both(made: Cut, first: dict, second: dict) -> tuple:
    """What the checker says of the files and of the whole text, which has to be the same. A longer name moves what stands behind it in the line."""
    if "core" in first and "core" in second:
        return first["core"], [{**table, "name": made.renamed.get(table["name"], table["name"])} for table in second["core"]]
    a = first.get("core") or in_the_whole(made, first["refused"])
    b = second.get("core") or second["refused"]
    if made.renamed and isinstance(a, str) and isinstance(b, str):
        b = WORD.sub(lambda found: made.renamed.get(found[0], found[0]), b)
        a, b = (re.sub(r", column \d+", "", one) for one in (a, b))
        if "both sides are the same value" in b:  # Behind that stands an example, with names that are not from the program.
            a, b = (one.split("\n")[0] for one in (a, b))
    return a, b
