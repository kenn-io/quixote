#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compares counts of different values, `count(DISTINCT x)`, with numpy.

    uv run --no-sync python tests/random/different_values.py --seed 7 --seconds 60 --part side_by_side

    by_keys       One or two counts, without a key and by one or two, beside other aggregates, with filters and HAVING. The values are numbers and texts of all
                  lengths, in any order, in turn, rising, or few at first and then many. By that a thread decides whether it keeps a set of its own. Pairs
                  of a key and a value come again late, and some do not fit into 64 bits together (#1878).
    side_by_side  Up to 60 counts of texts in one statement, with little memory and a directory, and texts that come late and are as long as a large part
                  of the memory. This is where a query once wrote the same to disk again and again, for ever (#1806).
"""
from __future__ import annotations

import sys

from columns import NULL, in_pieces, in_some_order, some_column, texts_from, whole_numbers
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from trial import Trial, Turn, write_parquet

def different_in_each(groups: int, group: np.ndarray, codes: np.ndarray) -> np.ndarray:
    """How many different values each group has, where `group` says for each row in which of them it is."""
    valid, width = codes != NULL, int(codes.max(initial=0)) + 1
    pairs = np.sort(group[valid] * width + codes[valid])
    return np.bincount(pairs[np.diff(pairs, prepend=-1) > 0] // width, minlength=groups)


def by_keys(trial: Trial, turn: Turn) -> None:
    pick = turn.pick
    n = min(pick([1, 900, 30_000, 300_000, 300_000, 1_000_000]), trial.arguments.most_rows)
    values = {name: some_column(turn, n, min(n, pick([1, 50, 1000, 8192, 20_000, 40_000, 300_000, n]))) for name in "xy"}
    key = some_column(turn, n, min(n, pick([1, 7, 300, 5000, 50_000, max(1, n // 5), n])))
    # A thread begins with a table for few groups and has to change, a key and its value do not fit into 64 bits together, and several threads merge.
    change = n > 100_000 and turn.chance(0.4)
    if change:
        key = whole_numbers(turn, *in_some_order(turn, n, min(n, pick([33_000, 50_000, 90_000])), "few, then many"), wide=True)
        values["x"] = whole_numbers(turn, *in_some_order(turn, n, min(n, pick([2000, 40_000, 300_000])), "random"), wide=True)
    again = ""
    if change or turn.chance(0.4):  # Rows from before come once more.
        share = pick([0.1, 0.4])
        repeated = turn.numpy.random(n) < share
        before = (turn.numpy.random(n) * np.arange(n)).astype(np.int64)
        for column in (key, *values.values()):
            column.codes[repeated] = column.codes[before[repeated]]
        again = f"{share:.0%} are rows from before; "
    other = turn.numpy.integers(0, 3, n)
    v = turn.numpy.integers(0, 100, n)
    table = pa.table({"k": key.array(), "h": other, "v": v} | {name: column.array() for name, column in values.items()})
    path = write_parquet(table, trial.folder / "values.parquet", row_group_size=pick([5000, 100_000, 1 << 20]), use_dictionary=turn.chance(0.5))
    tables = {"registered": in_pieces(turn, table), "stream": in_pieces(turn, table), "Parquet": path}
    how = f"{n} rows, {again}k: {key.how}; " + "; ".join(f"{name}: {column.how}" for name, column in values.items())
    for _ in range(4):
        keys, names = pick([[], [], ["k"], ["k"], ["h"], ["k", "h"]]), pick([["x"], ["x"], ["y"], ["x", "y"]])
        below, counted, least = pick([100, 100, 60, 3]), pick([100, 100, 50]), pick([0, 0, 1, 2]) if keys else 0
        if change and turn.chance(0.8):  # Anything else can take another way.
            keys, names, below, counted = ["k"], ["x"], 100, 100
        rows = np.flatnonzero(v < below)
        group = {"": 0 * other, "k": key.codes, "h": other, "k, h": key.codes * 3 + other}[", ".join(keys)][rows]
        groups, first, group = np.unique(group, return_index=True, return_inverse=True)
        number = len(groups) if keys else 1  # Without a key there is a row also if no row passes the filter.
        columns = {"k": key.make(key.codes[rows[first]]), "h": pa.array(other[rows[first]])} if keys else {}
        columns = {name: columns[name] for name in keys}
        aggregates, filters = [], "" if counted == 100 else f" FILTER (WHERE v < {counted})"
        for name in names:
            aggregates.append(f"count(DISTINCT {name}){filters} AS n{name}")
            columns[f"n{name}"] = pa.array(different_in_each(number, group, np.where(v[rows] < counted, values[name].codes[rows], NULL)))
        if turn.chance(0.3):
            aggregates.append("count(*) AS c")
            columns["c"] = pa.array(np.bincount(group, minlength=number))
        statement = f"SELECT {', '.join([*keys, *aggregates])} FROM t{f' WHERE v < {below}' if below < 100 else ''}"
        expected, largest = pa.table(columns), f"n{names[0]}"
        if keys:
            statement += f" GROUP BY {', '.join(keys)}"
        if least:
            statement += f" HAVING count(DISTINCT {names[0]}){filters} > {least}"
            expected = expected.filter(pc.greater(expected[largest], least))
        in_order = bool(keys) and turn.chance(0.3)
        if in_order:
            most = pick([1, 10, 3000])
            statement += f" ORDER BY {largest} DESC, {', '.join(f'{name} NULLS LAST' for name in keys)} LIMIT {most}"
            expected = expected.sort_by([(largest, "descending"), *((name, "ascending") for name in keys)]).slice(0, most)
        compare(trial, turn, statement, tables, how, expected, [] if in_order else keys, change)


def compare(trial: Trial, turn: Turn, statement: str, tables: dict[str, object], how: str, expected: pa.Table, sort_by: list[str], many: bool) -> None:
    source, threads = turn.pick(list(tables)), turn.pick([4, 8, 16] if many else [1, 2, 2, 3, 4, 8, 16])
    limit = f"{turn.pick([2, 4, 8, 16, 32, 64, 128, 256])} MiB" if turn.chance(0.2 if many else 0.5) else None
    spill = limit is not None and turn.chance(0.7)
    how = f"{how}; {source}, {threads} threads, limit {limit}, on disk {spill}"
    try:
        answer = trial.run(statement, {"t": tables[source]}, source, threads, limit, spill)
    except Exception as error:
        trial.report("FAILS", statement, how, "an answer", f"{type(error).__name__}: {error}")
        return
    if answer is None:
        return
    answer = answer.cast(expected.schema)
    order = [(name, "ascending") for name in sort_by]  # None if the statement has to give them in the order of `expected`.
    answer, expected = (table.sort_by(order) if order else table for table in (answer, expected))
    if answer.combine_chunks().equals(expected.combine_chunks()):
        trial.counts["right"] += 1
    else:
        trial.report("ANOTHER ANSWER THAN NUMPY", statement, how, (expected.num_rows, expected.slice(0, 5).to_pylist()), (answer.num_rows, answer.slice(0, 5).to_pylist()))


def side_by_side(trial: Trial, turn: Turn) -> None:
    pick = turn.pick
    n, threads = pick([50_000, 100_000, 200_000]), pick([1, 2, 2, 3, 4, 8, 16])
    counts, different = pick([1, 2, 5, 10, 20, 30, 40, 50]), pick([300, 1000, 3000, 5000, 8000])
    limit = pick([8, 16, 32, 64, 100, 128, 200])  # MiB
    width, long_columns, last = pick([0, 0, 10, 40]), pick([1, 1, 2, 5]), 0
    length = int((limit << 20) * pick([0.02, 0.03, 0.036, 0.05, 0.1, 0.2]))
    if turn.chance(0.5):  # Enough memory for the table of short texts that each thread has from the start, and long texts only in the last rows.
        threads = pick([1, 2, 2, 3, 4])
        limit = threads * pick([48, 50, 64, 100])
        counts, different, width, long_columns, last = pick([10, 15, 20, 30, 40, 60]), pick([1500, 2000, 2500, 3000]), 0, 0, pick([1, 2, 5, 9])
        length = (limit << 20) // threads // 16 + pick([1000, 500_000, 3_000_000])
    place = min(n - 1, int(n * pick([0.5, 0.9, 0.97, 1.0])))
    columns, expected = {}, {}
    for i in range(counts):
        codes = turn.numpy.integers(0, different, n)
        column = texts_from([f"{c:05d}{i:02d}" + "x" * (width if i % 3 == 0 else 0) for c in range(different)])(codes)
        if i < long_columns:
            column = pa.chunked_array([column[:place], pa.array(["L" * length]), column[place + 1:]]).combine_chunks()
            codes[place] = different
        columns[f"c{i}"] = column.dictionary_encode() if turn.chance(0.2) else column
        expected[f"n{i}"] = [len(np.unique(codes))]
    if last:
        texts = ["short"] * (n - last) + [f"{i}" + "L" * length for i in range(last)]
        columns["late"], expected[f"n{counts}"] = pa.array(texts), [last + 1]
    statement = f"SELECT {', '.join(f'count(DISTINCT {name}) AS n{i}' for i, name in enumerate(columns))} FROM t{' GROUP BY g' if turn.chance(0.2) else ''}"
    table = pa.table(columns | {"g": np.zeros(n, dtype=np.int32)})
    how = (f"{n} rows, {counts} counts of {different} texts, {long_columns or last} texts of {length} letters from row {n - last if last else place} on; "
           f"{threads} threads, limit {limit} MiB, on disk")
    try:
        answer = trial.run(statement, {"t": table}, "registered", threads, f"{limit} MiB", spill=True)
    except Exception as error:
        trial.report("FAILS", statement, how, "an answer", f"{type(error).__name__}: {error}")
        return
    if answer is None:
        return
    if answer.to_pydict() == expected:
        trial.counts["right"] += 1
    else:
        trial.report("ANOTHER ANSWER THAN NUMPY", statement, how, expected, answer.to_pydict())


def main() -> int:
    parts = {"by_keys": by_keys, "side_by_side": side_by_side}
    trial = Trial(__doc__, tuple(parts))
    for turn in trial.turns():
        parts[trial.parts[turn.number % len(trial.parts)]](trial, turn)
    return trial.finish()


if __name__ == "__main__":
    sys.exit(main())
