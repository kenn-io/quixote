"""Random programs about the row that was valid when a cut begins: `quotes of sym valid from ts - 2 s through ts`.

The tables have 20 rows of three symbols within twelve seconds, so many have the same time, and many stand exactly at the beginning of a cut. What a program asks shows
each row that is there and each that is not: how many there are, the first and the last one, and the sum of numbers that are never the same."""
from __future__ import annotations

from .every_place import Input

SPANS = ["1 s", "2 s", "3 s", "5 s", "500 ms"]


def valid_programs(random, count: int) -> tuple[list[Input], list[str]]:
    pick, chance = random.choice, random.random
    inputs = [Input(random, "trades", 20), Input(random, "quotes", 20)]
    known = [f"\n  known ts + {pick(SPANS)}" * (chance() < 0.4) for _ in inputs]
    head = "\n\n".join(f"input {table.name}\n  key id : int\n  series sym : text\n  time ts : instant\n  size : int\n  flag : bool{late}" for table, late in zip(inputs, known, strict=True))

    # Which of several rows with one time is valid says the order of the table. An input has that of its data, and these make one of their own.
    others = {
        "quotes": "",
        "sorted_": f"table sorted_: each row of quotes\n  keep all\n  sort by {pick(['size', 'id', 'flag'])}{pick(['', ' down'])}, id{pick(['', ' down'])}\n\n",
        "grouped": "table grouped: each group of quotes by sym, ts, flag\n  size = max(size)\n  id = max(id)\n\n",
        "again": "table again: each row of grouped\n  keep all\n\n",
        "noted": "table noted: each row of quotes\n  keep all\n  note = size if flag else missing\n\n",
    }

    def cut(now: str) -> str:
        # One time with a fixed distance on both sides goes the fast way. The others are compared for each pair of rows.
        begins = pick([f"{now} - {pick(SPANS)}"] * 4 + [now, f"floor({now}, {pick(SPANS)})", f"{now} + 1 s", f"floor({now}, 5 s) - 1 s"])
        ends = pick([f" {pick(['through', 'before'])} {now}{pick(['', '', f' - {pick(SPANS)}', f' + {pick(SPANS)}'])}"] * 4 + [f" through floor({now}, 2 s)", ""])
        by = f" known by {now}{pick(['', '', f' - {pick(SPANS)}', f' + {pick(SPANS)}'])}" if chance() < 0.3 or not ends else ""
        limit = f" for up to {pick(SPANS)}" if chance() < 0.4 else ""
        return f"{pick(['from', 'from', 'after'])} {begins}{pick([ends + limit + by, ends + by + limit])}"

    def a_program() -> str:
        groups = chance() < 0.2
        now = "start" if groups else "ts"
        header = "each group of trades by sym, start = floor(ts, 2 s)" if groups else f"each row of trades{pick(['', ' where size > 0'])}"
        other = pick([*others, "quotes", "quotes"])
        above = others[other] if other != "again" else others["grouped"] + others["again"]
        lines, columns = [], []
        for number in range(pick([1, 1, 2])):
            many = f"many_{number}"
            theirs = [" where q.flag", " where q.size == 1", " where q.id > 5 and q.size > 1", " where not q.flag or q.size == 2", f" where q.id != {pick([1, 2, 3])}"]
            same = [] if groups else [" where q.flag == flag", " where q.size == size and q.id > 3", " where trades.flag"]
            where = pick([*theirs, *same]) if chance() < 0.5 else ""
            noted = other == "noted" and chance() < 0.7
            if noted:  # So whoever asks about it further on needs no `otherwise`.
                where = " where q.note is present" + where.replace(" where ", " and (") + ")" * bool(where)
            lines.append(f"  let {many} = quotes of sym{' as q' * bool(where)} {pick(['valid ', 'valid ', 'valid ', ''])}{cut(now)}{where}")
            if " for up to " in lines[-1] and " valid " not in lines[-1]:
                lines[-1] = lines[-1].replace("quotes of sym as q ", "quotes of sym as q valid ").replace("quotes of sym from", "quotes of sym valid from").replace("quotes of sym after", "quotes of sym valid after")
            asked = [f"count({many})", f"sum({many}.id)", f"first({many}.id)", f"last({many}.id)", f"min({many}.ts)", f"arg_max({many}.id, {many}.size)", f"exists({many})", f"sum({many}.id where {many}.flag)"]
            if not groups:
                asked += [f"count({many} where {many}.size > size)", f"sum({many}.id * size)"]
            if " through " in lines[-1] or " before " in lines[-1]:  # The last value holds until an end.
                over_time = [f"time_mean({many}.size)", f"time_mean({many}.id where {many}.flag)", f"time_mean({many}.size if {many}.flag else missing)"]
                over_time += [f"time_mean({many}.id * count({many}))", f"time_mean({many}.id - max({many}.id where {many}.flag))"]
                asked += over_time if groups else [*over_time, f"time_mean({many}.id * size)", f"time_mean({many}.size where {many}.id > size)"]
                asked += [f"time_mean({many}.id if {many}.note > 1 else 0)"] * 3 * noted
            asked += [f"sum({many}.id if {many}.note > 1 else 0)"] * noted
            columns += [f"  c{number}{place} = {one}" for place, one in enumerate(random.sample(asked, pick([2, 3])))]
        mark = "hindsight " if chance() < 0.6 else ""
        return "\n".join([head, "", f"{above}{mark}table result: {header}", *(line.replace("= quotes of", f"= {other} of") for line in lines), *columns])

    return inputs, [a_program() for _ in range(count)]
