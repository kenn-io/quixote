#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compares groupings with numpy, in all ways that the engine has to group: arrays, hash tables, partitions, merges on one thread or on all, and on disk.

    uv run --no-sync --with numpy python tests/random/groupings.py --seed 7 --seconds 60 --part merges

    keys        Whole numbers far apart, in turn in large steps, in clusters, rising, at the ends of the type. Without a filter, or with one that passes
                many rows in one part of the table and few in another. By that the engine decides how it counts, and when it changes to partitions.
    merges      4,000 to 70,000 groups, around the numbers from which all threads merge together. Medians, texts and distinct values, which hold memory,
                one or several key columns, and keys that each thread meets in rising order.
    statistics  A filter over Parquet files whose statistics rule out most of the rows: sorted, falling and clustered columns, small and large row groups,
                one file or three, with and without statistics and a page index, written by PyArrow and by us.

Rows that a table format has marked as deleted can only be hidden from C++. tests/native/early_partition_test.cc has them.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import sys

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from trial import Trial, Turn, write_parquet

import quixote as qe

TYPES = [np.int64] * 5 + [np.int32, np.int32, np.uint64, np.uint32, np.int16]
DIFFERENT = 20_000  # Values of `v` where a text belongs to each.
TEXTS = pa.array([f"{i:05d}" + " and more text behind it" * (i % 5) for i in range(DIFFERENT)])  # In the order of the numbers.
AGGREGATES = {"n": "count(*)", "s": "sum(v)", "a": "min(v)", "b": "max(v)", "m": "median(v)", "w": "count(DISTINCT w)", "t": "max(t)", "l": "min(t)"}
SAME_AS = {"t": "b", "l": "a"}


@dataclass
class Input:
    how: str
    keys: np.ndarray
    null: np.ndarray | None
    values: np.ndarray
    others: np.ndarray
    tables: dict[str, object]  # By the way in which it comes to the engine.
    conditions: list[tuple[str, np.ndarray | None]] = field(default_factory=list)  # The text of each, and the rows for which it is true.


def far_keys(turn: Turn, n: int) -> tuple[np.ndarray, str]:
    pick, numbers, row = turn.pick, turn.numpy, np.arange(n, dtype=np.int64)
    k = pick([1, 10, 1000, 30_000, 131_072, 262_144, 10**6, max(1, n // 3), max(1, n)])
    step = pick([1, 2, 150, 512, 1024, 7919, 10**9, 2**40])
    way = pick(["in turn", "in turn", "random", "clusters", "clusters", "runs of ten", "runs of ten", "rising", "far apart", "ends", "narrow, then wide", "no gaps", "no gaps"])
    if way == "no gaps":  # Then a counter for each possible key is the quickest way, and the last one of a range is a key as well.
        k, step = pick([64, 4096, 65_536, 262_144]), 1
        keys = numbers.integers(0, k, n)
    elif way == "in turn":
        keys = row % k * step
    elif way == "random":
        keys = numbers.integers(0, k, n) * step
    elif way == "clusters":
        keys = (row // pick([5, 300, 40_000]) * 7919 % k + numbers.integers(0, pick([1, 20, 2000]), n)) * pick([1, 97, 10**6])
    elif way == "runs of ten":
        keys = row // 10 * 7919 % k * step
    elif way == "rising":
        keys = np.sort(numbers.integers(0, k, n)) * step
    elif way == "far apart":
        keys = numbers.integers(-2**62, 2**62, k)[numbers.integers(0, k, n)]
    elif way == "ends":
        ends = np.array([-2**63, -2**63 + 1, -1, 0, 1, 2**63 - 2, 2**63 - 1])[numbers.integers(0, 7, n)]
        keys = np.where(numbers.random(n) < 0.5, numbers.integers(0, k, n), ends)
    else:
        keys = np.where(row < n // pick([2, 10, 1000]), row % 50, numbers.integers(0, k, n) * step)
    kind = pick(TYPES)
    return keys.astype(kind), f"{k} keys {way}, step {step}, {kind.__name__}"


def some_keys(turn: Turn, n: int) -> tuple[np.ndarray, str]:
    pick, numbers, row = turn.pick, turn.numpy, np.arange(n, dtype=np.int64)
    k = pick([4000, 8191, 8192, 8193, 12_000, 16_384, 32_767, 32_768, 33_000, turn.random.randrange(5000, 60_000), 70_000])
    way = pick(["random", "random", "in turn", "rising", "clusters", "each thread some"])
    keys = {
        "random": lambda: numbers.integers(0, k, n),
        "in turn": lambda: row % k,
        "rising": lambda: row * k // max(n, 1),
        "clusters": lambda: (row // 50 * 7919 + numbers.integers(0, 3, n)) % k,
        "each thread some": lambda: (row // 32_768 % 7 * (k // 7) + numbers.integers(0, k // 7, n)) % k,
    }[way]()
    step = pick([1, 1, 7, 7919, 10**9])
    return keys * step, f"{k} keys {way}, step {step}"


def passing_rows(turn: Turn, n: int) -> tuple[np.ndarray | None, str]:
    pick, row = turn.pick, np.arange(n)
    few = turn.numpy.random(n) < 0.01
    ways = {
        "all": lambda: None,
        "some of all": lambda: turn.numpy.random(n) < pick([0.5, 0.1, 0.01]),
        "few, then all": lambda: few | (row > n * pick([0.3, 0.5, 0.9])),
        "all, then few": lambda: few | (row < n * pick([0.1, 0.5, 0.7])),
        "every tenth piece": lambda: row // pick([5000, 32_768, 100_000]) % 10 == 7,
        "the last tenth": lambda: row >= n - n // 10,
        "the last rows": lambda: row >= n - pick([1, 1000, 100_000]),
        "every other": lambda: row % 2 == 0,
    }
    way = pick(["all", *ways])
    return ways[way](), way


def ordered_column(turn: Turn, n: int) -> tuple[np.ndarray, str]:
    pick, numbers, row = turn.pick, turn.numpy, np.arange(n, dtype=np.int64)
    most = pick([100, 10_000, n])
    rising = row * most // max(n, 1)
    size = pick([1000, 20_000, 150_000])
    ways = {
        "rising": lambda: rising,
        "falling": lambda: rising[::-1].copy(),
        "clusters": lambda: row // size * 7919 % (n // size + 1),
        "two runs": lambda: np.where(row < n // 2, rising * 2, rising * 2 - most),
        "nearly rising": lambda: rising + numbers.integers(0, max(1, most // 50), n),
        "random": lambda: numbers.integers(0, most, n),
        "one value, then rising": lambda: np.maximum(rising - most // 2, 0),
    }
    way = pick(["rising", *ways])
    return ways[way](), way


def range_condition(turn: Turn, column: np.ndarray, values: np.ndarray) -> tuple[str, np.ndarray]:
    least, most = int(column.min()), int(column.max())
    width = most - least
    begin, other = (least + turn.random.randrange(width + 1) for _ in "ab")
    end, other_end = begin + int(width * turn.pick([0, 0.001, 0.01, 0.1, 0.5])), other + int(width * turn.pick([0, 0.01, 0.1]))
    within, within_other = (column >= begin) & (column <= end), (column >= other) & (column <= other_end)
    return turn.pick([
        (f"f BETWEEN {begin} AND {end}", within),
        (f"f BETWEEN {begin} AND {end} AND v > 0", within & (values > 0)),
        (f"(f BETWEEN {begin} AND {end} OR f BETWEEN {other} AND {other_end})", within | within_other),
        (f"f >= {begin}", column >= begin),
        (f"f < {begin}", column < begin),
        (f"f <> {begin}", column != begin),
        (f"f IN ({begin}, {other}, {most})", np.isin(column, [begin, other, most])),
        (f"f > {most}", column > most),
        (f"f >= {least}", column >= least),
    ])


def as_files(trial: Trial, turn: Turn, table: pa.Table) -> tuple[list, str]:
    count, rows, ours = turn.pick([1, 1, 1, 3]), turn.pick([5000, 32_768, 100_000, 10**6]), turn.chance(0.3)
    page_index, statistics, page_size = turn.chance(0.5), turn.chance(0.9), turn.pick([2000, 20_000, 1 << 20])
    paths = []
    for i in range(count):
        begin, end = table.num_rows * i // count, table.num_rows * (i + 1) // count
        part, path = table.slice(begin, end - begin), trial.folder / f"{i}.parquet"
        if ours:
            with qe.Session() as session:
                session.from_arrow(part).sink_parquet(path, row_group_rows=rows, page_rows=min(rows, turn.pick([500, 5000, 100_000])), overwrite=True)
        else:
            write_parquet(part, path, row_group_size=rows, data_page_size=page_size, write_page_index=page_index, write_statistics=statistics,
                          use_dictionary=turn.pick([True, False, ["f"]]))
        paths.append(path)
    by = "us" if ours else f"PyArrow with pages of {page_size} bytes, page index {page_index}, statistics {statistics}"
    return paths, f"{count} files with row groups of {rows} by {by}"


def make_input(trial: Trial, turn: Turn, part: str) -> Input:
    pick, numbers = turn.pick, turn.numpy
    n = min(trial.arguments.most_rows, pick([1000, 40_000, 200_000, 10**6, 3 * 10**6] if part == "keys" else [100_000, 262_144, 262_144, 600_000, 2 * 10**6]))
    keys, how = far_keys(turn, n) if part == "keys" or (part == "statistics" and turn.chance(0.5)) else some_keys(turn, n)
    null = numbers.random(n) < 0.05 if turn.chance(0.25) else None
    values = numbers.integers(0, DIFFERENT, n) if part == "merges" else numbers.integers(-10**6, 10**6, n)
    others = numbers.integers(0, pick([3, 50, 1000]), n)
    columns = {"k": pa.array(keys, mask=null), "v": values, "w": pa.array(others, pa.int32()), "j": pa.array(np.arange(n) % 3, pa.int32())}
    conditions: list[tuple[str, np.ndarray | None]] = [("", None)]
    if part == "merges":
        columns["t"] = TEXTS.take(pa.array(values))
    elif part == "keys":
        passing, share = passing_rows(turn, n)
        columns["f"] = np.ones(n, np.int8) if passing is None else passing.astype(np.int8)
        conditions = [("" if passing is None else pick(["f = 1", "f > 0", "f = 1 AND v > -2000000"]), passing)]
        how += f", passing: {share}"
    else:
        columns["f"], order = ordered_column(turn, n)
        conditions = [range_condition(turn, columns["f"], values) for _ in range(3)]
        how += f", f {order}"
    chunk = pick([1024, 65_536, 10**6, 10**8])
    table = pa.Table.from_batches(pa.table(columns).to_batches(max_chunksize=chunk))
    tables: dict[str, object] = {} if part == "statistics" else dict.fromkeys(["registered", "tables=", "stream"], table)
    if part == "statistics" or turn.chance(0.15):
        tables["Parquet"], files = as_files(trial, turn, table)
        how += f", {files}"
    return Input(f"{part}: {n} rows in batches of {chunk}, {how}", keys, null, values, others, tables, conditions)


def expected_groups(given: Input, passing: np.ndarray | None) -> dict[str, np.ndarray]:
    """The columns of the answer, by rising keys and the missing one last. `m` is twice the median."""
    rows = np.arange(len(given.keys)) if passing is None else np.flatnonzero(passing)
    null = np.zeros(len(rows), bool) if given.null is None else given.null[rows]
    keys, values, others = np.where(null, 0, given.keys[rows]).astype(given.keys.dtype), given.values[rows], given.others[rows]
    order = np.lexsort((values, keys, null))
    keys, values, others, null = keys[order], values[order], others[order], null[order]
    begins = np.concatenate([[True], (keys[1:] != keys[:-1]) | (null[1:] != null[:-1])]) if len(keys) else np.array([], bool)
    first = np.flatnonzero(begins)
    count = np.diff(np.append(first, len(keys)))
    group = np.cumsum(begins) - 1
    by_other = np.lexsort((others, group))
    new_value = np.concatenate([[True], (group[by_other][1:] != group[by_other][:-1]) | (others[by_other][1:] != others[by_other][:-1])]) if len(keys) else begins
    return {
        "k": keys[first], "missing": null[first], "n": count, "s": np.add.reduceat(values, first) if len(keys) else count,
        "a": values[first], "b": values[first + count - 1], "m": values[first + (count - 1) // 2] + values[first + count // 2],
        "w": np.bincount(group[by_other][new_value], minlength=len(first)),
    }


def make_statement(turn: Turn, part: str, condition: str, groups: dict[str, np.ndarray]) -> tuple[str, str, dict[str, np.ndarray]]:
    """The statement, the columns of its answer besides `k`, and the groups that it leaves."""
    where = f" WHERE {condition}" if condition else ""
    simple = ["count", "all", "distinct", "nested", "two keys", "top", "having"]
    form = turn.pick(["memory"] * 4 + ["several keys"] * 3 + simple if part == "merges" else simple)
    if form == "count":
        return f"SELECT k, count(*) AS n FROM t{where} GROUP BY k", "n", groups
    if form == "all":
        return f"SELECT k, count(*) AS n, sum(v) AS s, min(v) AS a, max(v) AS b FROM t{where} GROUP BY k", "nsab", groups
    if form == "distinct":
        return f"SELECT DISTINCT k FROM t{where}", "", groups
    if form == "nested":
        inner = f"SELECT k, j, count(*) AS m, sum(v) AS s FROM t{where} GROUP BY k, j"
        return f"SELECT k, sum(m)::BIGINT AS n, sum(s) AS s FROM ({inner}) GROUP BY k", "ns", groups
    if form == "two keys":
        return f"SELECT k, max(i) AS x, sum(n)::BIGINT AS n FROM (SELECT j AS i, k, count(*) AS n FROM t{where} GROUP BY ALL) GROUP BY k", "n", groups
    if form == "top":
        largest = np.lexsort((groups["k"], groups["missing"], -groups["n"]))[:10]
        largest = largest[np.lexsort((groups["k"][largest], groups["missing"][largest]))]
        statement = f"SELECT k, count(*) AS n FROM t{where} GROUP BY k ORDER BY n DESC, k NULLS LAST LIMIT 10"
        return statement, "n", {name: column[largest] for name, column in groups.items()}
    if form == "having":
        least = int(np.median(groups["n"])) if len(groups["n"]) else 1
        kept = groups["n"] > least
        statement = f"SELECT k, count(*) AS n, sum(v) AS s FROM t{where} GROUP BY k HAVING count(*) > {least}"
        return statement, "ns", {name: column[kept] for name, column in groups.items()}
    names = "".join(turn.random.sample(list(AGGREGATES), turn.random.randint(1, 4)))
    more = ["k + 1", "k // 3", "'x' || k", "k % 2 = 0", "(k * 3)::DOUBLE", "(k // 5)::VARCHAR || ' and a longer text'"]
    keys = ["k", *turn.random.sample(more, turn.random.randint(1, 5))] if form == "several keys" else ["k"]  # All of them follow from k.
    return f"SELECT k, {', '.join(f'{AGGREGATES[name]} AS {name}' for name in names)} FROM t{where} GROUP BY {', '.join(keys)}", names, groups


def whole_numbers(answer: pa.Table, name: str) -> np.ndarray:
    column = answer[name].combine_chunks()
    if name in SAME_AS:  # The number of a text is its beginning.
        column = pc.utf8_slice_codeunits(column.cast(pa.string()), 0, 5)
    if name == "m":
        return (column.to_numpy(zero_copy_only=False) * 2).round().astype(np.int64)
    return np.asarray(column.cast(pa.int64()))


def difference(answer: pa.Table, names: str, groups: dict[str, np.ndarray]) -> tuple[object, object] | None:
    keys = answer["k"].combine_chunks()
    missing, keys = np.asarray(keys.is_null()), np.asarray(keys.fill_null(0))
    if len(keys) != len(groups["k"]):
        return f"{len(groups['k'])} groups", f"{len(keys)} groups"
    order = np.lexsort((keys, missing))
    if not np.array_equal(missing[order], groups["missing"]) or not np.array_equal(np.where(missing, 0, keys)[order], groups["k"]):
        return "the keys of the rows", "others"
    for name in names:
        got, expected = whole_numbers(answer, name)[order], groups[SAME_AS.get(name, name)]
        if len(wrong := np.flatnonzero(got != expected)):
            return f"{name} = {expected[wrong[0]]} for the key {groups['k'][wrong[0]]}", f"{got[wrong[0]]}, and {len(wrong)} groups differ"
    return None


def main() -> int:
    trial = Trial(__doc__, ("keys", "merges", "statistics"))
    for turn in trial.turns():
        part = trial.parts[turn.number % len(trial.parts)]
        given = make_input(trial, turn, part)
        for condition, passing in given.conditions:
            groups = expected_groups(given, passing)
            for _ in range(8 if part == "merges" else 4):
                source, threads = turn.pick(list(given.tables)), turn.pick([1, 2, 3, 4, 8, 8, 16, 16, 32, 64, 96])
                limit = f"{turn.pick([4, 8, 16, 32, 64, 128, 512])} MiB" if turn.chance(0.4) else None
                spill = limit is not None and turn.chance(0.7)
                statement, names, left = make_statement(turn, part, condition, groups)
                how = f"{given.how}, {source}, {threads} threads, limit {limit}, on disk {spill}"
                try:
                    answer = trial.run(statement, {"t": given.tables[source]}, source, threads, limit, spill)
                except Exception as error:
                    trial.report("FAILS", statement, how, "an answer", f"{type(error).__name__}: {error}")
                    continue
                if answer is None:
                    continue
                if wrong := difference(answer, names, left):
                    trial.report("ANOTHER ANSWER THAN NUMPY", statement, how, *wrong)
                else:
                    trial.counts["right"] += 1
                    trial.counts["groups"] += answer.num_rows
    return trial.finish()


if __name__ == "__main__":
    sys.exit(main())
