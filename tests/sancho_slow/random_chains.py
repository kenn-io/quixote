"""Random programs in which one table is made of another, with a `sort by` somewhere above, and in which the order of the rows can be seen.

A `sort by` counts in every table below it that has the same rows: for what is given out, for `first n rows`, and for rows that are the same in a new `sort by`.
For `first` and `last` it counts only among rows of one time, and for windows only among those of one series and one time. `random_programs.py` writes these
programs into its files `chains_*.test`."""
from __future__ import annotations

LITERALS = {"int": ["1", "-2"], "float": ["1.5e0", "7"], "decimal": ["0.1", "3"], "text": ['"A"', '""'], "bool": ["true", "false"], "instant": ['instant "2026-01-05T14:30:04Z"']}


def bare(kind: str) -> str:
    kind = kind.removesuffix("?")
    return "decimal" if kind.startswith("decimal") else kind


class Chain:
    def __init__(self, random, source):
        self.random = random
        self.tables = {source.name: source.columns}  # All above, with their columns.
        self.name, self.columns, self.fixed, self.time = source.name, dict(source.columns), list(source.fixed()), source.time
        self.sorted = False
        self.fresh = 0

    def one_in(self, n: int) -> bool:
        return self.random.randrange(n) == 0

    def some(self, among, most: int) -> list[str]:
        among = list(among)
        return self.random.sample(among, min(len(among), self.random.randrange(1, most + 1)))

    def new(self, start: str = "v") -> str:
        self.fresh += 1
        return f"{start}{self.fresh}"

    def condition(self, columns: dict[str, str]) -> str:
        column = self.random.choice(list(columns))
        return f"{column} {self.random.choice(['!=', '!=', '<', '=='])} {self.random.choice(LITERALS[bare(columns[column])])}" if not self.one_in(4) else f"{column} is present"

    def by_order(self, columns: dict[str, str], row: str = "", window: str = "") -> tuple[str, str]:
        """An aggregate that depends on the order of the rows, and its type."""
        column, other = (self.random.choice(list(columns)) for _ in range(2))
        if self.one_in(3):
            return f"{self.random.choice(['arg_min', 'arg_max'])}({window}{row}{column}, {row}{other})", bare(columns[column]) + "?"
        return f"{self.random.choice(['first', 'last'])}({window}{row}{column})", bare(columns[column]) + "?"

    def look(self) -> tuple[list[str], tuple[str, str]]:
        """Into a whole table above, which can be a sorted one."""
        name = self.random.choice([*self.tables, self.name, self.name])
        columns, many = self.tables[name], self.new("many_")
        same = [column for column in columns if column in self.columns and bare(self.columns[column]) == bare(columns[column])]
        about = f"o.{column} == {column}" if same and (column := self.random.choice(same)) and not self.one_in(3) else "true"
        return [f"  let {many} = {name} as o where {about}"], self.by_order(columns, f"{many}.")

    def table(self, name: str, last: bool) -> list[str]:
        source, before = self.name, self.columns
        chance = self.random.random()
        lines: list[str] = []
        where = f" where {self.condition(before)}" if self.one_in(4) else ""
        if last and chance < 0.35:
            header, self.columns, self.fixed, self.time = f"one group of {source}", {}, [], None
        elif chance < (0.5 if source not in self.tables or not self.sorted else 0.65) and len(before) > 1:
            keys = self.some(before, 2)
            if self.time and self.time not in keys and self.one_in(3):
                keys.append(self.time)
            header, self.columns, self.fixed, self.time = f"each group of {source} by {', '.join(keys)}", {key: before[key] for key in keys}, keys, next((key for key in keys if key == self.time), None)
        else:
            header = f"each row of {source}"
            lines.append("  keep all")
        grouped = not header.startswith("each row")
        self.sorted = self.sorted and not grouped
        for _ in range(self.random.choice([1, 2] if grouped else [0, 1, 1, 2])):
            own = self.new()
            if grouped and not self.one_in(4):
                value, kind = self.by_order(before) if not self.one_in(4) else ("count()", "int")
            elif not grouped and self.time and not self.one_in(3):
                column = self.random.choice(list(before))
                value, kind = self.random.choice([(f"prior({column})", bare(before[column]) + "?"), self.by_order(before, window="last up to 3 rows of "), self.by_order(before, window="history of ")])
            else:
                if grouped:  # `==` needs a name that is one value for the group.
                    here, self.columns = self.columns, {key: kind for key, kind in self.columns.items() if key in self.fixed}
                    more, (value, kind) = self.look()
                    self.columns = here
                else:
                    more, (value, kind) = self.look()
                lines += more
            lines.append(f"  {own} = {value}")
            self.columns = {**self.columns, own: kind}
        if self.one_in(4) and self.columns:
            lines.append(f"  having {self.condition(self.columns)}")
        if self.columns and header != f"one group of {source}":
            if self.one_in(2) or not self.sorted:
                lines.append(f"  sort by {', '.join(column + self.random.choice(['', ' down']) for column in self.some(self.columns, 2))}")
                self.sorted = True
            if self.one_in(3):
                lines.append(f"  first {self.random.choice([1, 2, 5])} rows" + (f" for each {', '.join(self.some(self.columns, 2))}" if self.one_in(2) else ""))
            if self.one_in(4):
                left = self.some(self.columns, 4)
                if self.one_in(2):
                    left = list(dict.fromkeys([*self.fixed, *left]))
                lines.append(f"  keep only {', '.join(left)}")
                self.columns = {column: self.columns[column] for column in left}
                if not set(self.fixed) <= set(left):
                    self.time, self.fixed = None, []
        # Which rows are the first is settled at the end of the data, so a table with a time has the mark.
        mark = "hindsight " if self.time or "  keep all" in lines and any(line.startswith("  keep only") for line in lines) and self.clocked else ""
        self.tables[name], self.name = self.columns, name
        return [f"{mark}table {name}: {header}{where}", *lines, ""]


def a_program(random, inputs, input_lines) -> str:
    chain = Chain(random, random.choice(inputs))
    many = random.choice([2, 3, 3, 4])
    text = []
    for number in range(many):
        chain.clocked = bool(chain.time)
        text += chain.table(f"r{number}", number == many - 1)
    return "\n".join([*input_lines, *text]).rstrip()
