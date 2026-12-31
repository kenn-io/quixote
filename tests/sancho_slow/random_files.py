"""Cuts a program into files that use each other, and says what has to come out: exactly the program that all of them are together.

Each declaration goes into a file that stands behind all files whose names it reads, so the files are one program in another order. The second text has the
declarations in this order without any file, and the checker has to make the same of both, down to the line that a message names. The files also get names that
stand somewhere else already. If one of them were seen where nobody has taken it, the first text would mean something else, or be refused.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import re

DECLARATION = re.compile(r"(?:hindsight )?(?P<what>input|table|let|parameter|function) (?P<name>\w+)")
WORD = re.compile(r'"(?:[^"\\]|\\.)*"|--.*|(?<![\w.])[A-Za-z_]\w*')


@dataclass
class Part:
    text: str
    name: str
    what: str
    reads: set[str]
    file: int = 0
    words: set[str] = field(default_factory=set)


@dataclass
class Cut:
    files: dict[str, str] = field(default_factory=dict)
    program: str = ""
    whole: str = ""  # The same as one text.
    lines: dict[tuple[str | None, int], int] = field(default_factory=dict)  # From a file and a line in it to the line of the whole text.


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
        part.text = part.text.rstrip("\n")
        # More than it reads, because a column can have the name of a value. Then the file sees both, as the whole program does.
        part.words = {word for word in WORD.findall(part.text) if word[0] not in '"-'}
        part.reads = part.words - {part.name}
    return parts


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
                if not (others := [part.name for part in parts if part.file == other and part.name not in used]):
                    return None
                taken[other] = [random.choice(others)]
        lines = []
        for other, reads in sorted(taken.items(), key=lambda one: one[0] if number == many else random.random()):
            for names_there in ([reads] if random.random() < 0.7 else [[name] for name in reads]):
                lines.append(f'use {", ".join(names_there)} from "{names[other]}"')
        # Names of other files that this one has not taken. Whoever reads it sees only these.
        free = [part for part in parts if part.file != number and part.name not in set().union(*taken.values(), {part.name for part in own})]
        for part in random.sample(free, min(len(free), random.choice([0, 1, 2]))):
            if part.name not in used:
                lines.append(random.choice([f"let {part.name} = -77", f"let {part.name} = true"]))
        file = None if number == many else names[number]
        for part in own:
            if random.random() < 0.5:
                lines.append("")
            for line in part.text.split("\n"):
                lines.append(line)
                whole.append(line)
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
