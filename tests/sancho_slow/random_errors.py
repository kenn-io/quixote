"""Random programs about numbers that do not fit, in rows of another table.

One or two rows of 20 have a size that is too large to be squared. Such a program has to end with an error if, and only if, a row of this table asks for one of them. The
interpreter computes only what somebody asks for, so it says which of the two is right. `tests/sancho/errors_of_rows_that_nobody_asks_for.test` has the same by hand."""
from __future__ import annotations

from .every_place import Input

SPANS = ["1 s", "2 s", "4 s"]
TOO_LARGE = [4_000_000_000, -(2**63)]


class Sizes(Input):
    """A table whose rows mostly have small sizes."""
    def __init__(self, random, name: str, count: int, large: int):
        super().__init__(random, name, count)
        for row in random.sample(range(count), large):
            self.values["size"][row] = random.choice(TOO_LARGE)
        self.values["size"][random.randrange(count)] = None


def error_programs(random, count: int) -> tuple[list[Input], list[tuple[str, bool]]]:
    """The tables, and each program with whether it is settled that it ends if the interpreter does. It is open where a condition behind the one that fails drops the row."""
    pick, chance = random.choice, random.random
    inputs = [Sizes(random, "trades", 12, 0), Sizes(random, "quotes", 20, pick([1, 1, 2]))]
    head = "\n\n".join(f"input {table.name}\n  key id : int\n  series sym : text\n  time ts : instant\n  size : int?\n  flag : bool" for table in inputs)
    fails = ["{r}size * {r}size > 5", "{r}size * {r}size != 4", "abs({r}size) < 3", "not ({r}size * 3_000_000_000 > {r}id)", "{r}flag or {r}size * {r}size * 2 < 10"]
    values = ["{r}size * {r}size", "abs({r}size)", "{r}size * 3_000_000_000", "-{r}size", "({r}size * {r}size if {r}flag else {r}size)", "({r}size * {r}size if {r}size < 1_000_000_000 else 0)"]

    def a_program() -> tuple[str, bool]:
        groups = chance() < 0.2
        now = "start" if groups else "ts"
        lines, settled, later = [], True, False
        for number in range(pick([1, 1, 2])):
            many = f"many_{number}"
            cut = pick([f" from {now} - {pick(SPANS)} through {now}", f" before {now}", f" through {now} - 1 s", f" known by {now}", f" after {now} - {pick(SPANS)} before {now} + 1 s", f" from {now}", ""])
            valid = " from " in cut and " through " in cut and chance() < 0.3
            later = later or not any(word in cut for word in (" before ", " through ", " known by ")) or "+ 1 s" in cut
            before = random.sample(["q.flag", "q.id > 7", "q.size is present", f"q.size < {pick(['3', '5_000_000_000'])}", *([] if groups else ["q.flag == flag", "q.size != size", "q.id > id"])], pick([0, 0, 1, 2]))
            by_series = chance() < 0.7
            conditions = [*([] if by_series else ["q.sym == sym"] if chance() < 0.7 else []), *before]
            if chance() < 0.5:
                conditions.append(f"({pick(fails).format(r='q.')})")
                settled = settled and not valid
                if chance() < 0.2:
                    random.shuffle(conditions)
                    settled = settled and conditions[-1].startswith("(")
            if not by_series and not conditions:
                conditions = ["q.id > 0"]
            alias = " as q" * bool(conditions)
            lines.append(f"  let {many} = quotes{' of sym' * by_series}{alias}{cut.replace(' from ', ' valid from ') if valid else cut}{' where ' * bool(conditions)}{' and '.join(conditions)}")
            r = f"{many}."
            for place in range(pick([1, 2])):
                value = pick(values).format(r=r)
                where = f" where {pick([f'{r}flag', f'{r}id > 4', pick(fails).format(r=r), *([] if groups else [f'{r}flag == flag'])])}" if chance() < 0.3 else ""
                forms = [f"sum({value}{where})", f"max({value}{where})", f"first({value}{where})", f"last({value}{where})", f"median({value}{where})", f"count({value}{where})", f"arg_max({r}id, {value}{where})",
                         f"arg_min({value}, {r}id{where})", f"count({many}{where})", f"count({many})", f"exists({many})", f"sum({r}id{where})"]
                if any(word in cut for word in (" through ", " before ")) and by_series:
                    forms += [f"time_mean({value}{where})"] * 2
                lines.append(f"  c{number}{place} = {pick(forms)}")
                # It looks for the row that is valid at the start. The interpreter asks the condition of more rows for that than it needs.
                settled = settled and not ("time_mean" in lines[-1] and conditions[-1:] and conditions[-1].startswith("("))
        header = "each group of trades by sym, start = floor(ts, 2 s)" if groups else f"each row of trades{pick(['', '', ' where size != 2'])}"
        mark = "hindsight " if later or groups or chance() < 0.3 else ""
        return "\n".join([head, "", f"{mark}table result: {header}", *lines]), settled

    return inputs, [a_program() for _ in range(count)]
