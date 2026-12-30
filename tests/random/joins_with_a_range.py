#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compares joins with a key and a range, as in "the quotes of the same symbol in the 5 minutes before each trade", with numpy, which looks at every pair.

    uv run --no-sync --with numpy python tests/random/joins_with_a_range.py --seed 7 --seconds 60

The range is one of whole numbers, with and without a sign, timestamps, dates, DOUBLE with NaN and -0.0, or DECIMAL. Both of its bounds are columns of one table and what lies between
them is one of the other, on either side, or it is open at one end. There can be NULLs in all of them, in the key, too, and the smallest and the largest
number of the type, in single rows and in runs: an engine that lets a number stand for "no value" finds one that is a value. A further condition can stand
beside it, and one that multiplies whole numbers fails for a few pairs: it has to, if such a pair is in the range, and it may not, if the range drops it.
The tables are ordered by time, by key and time, in pieces or not at all, and one key can have half of the rows. All kinds of joins.

--long N adds joins of up to N rows with few keys and a narrow range, which numpy counts by positions in a sorted column. As long as the engine makes all
pairs of a key first (#1223), more than a few thousand rows take very long.
"""
from __future__ import annotations

from dataclasses import dataclass
import sys

import numpy as np
import pyarrow as pa
from trial import Trial, Turn, write_parquet

START = 1_767_600_000 * 10**6  # Microseconds: January 5, 2026.
MOST_PAIRS = 8_000_000
KINDS = ["whole number", "whole number", "unsigned", "timestamp", "timestamp", "date", "double", "decimal"]
# The smallest and the largest number. For DOUBLE, a NaN takes the place of the largest one in `values`. A decimal of this size needs more than 64 bits.
ENDS = {"whole number": [-2**63, 2**63 - 1], "unsigned": [0, 2**64 - 1], "date": [-2**31, 2**31 - 1], "double": [-np.inf], "decimal": [-2**63, 2**63 - 1]}
COMPARE = {"<": np.less, "<=": np.less_equal, ">": np.greater, ">=": np.greater_equal, "=": np.equal}
TURNED = {"<": ">", "<=": ">=", ">": "<", ">=": "<=", "=": "="}
Comparison = tuple[str, str, str]


@dataclass
class Side:
    table: pa.Table
    values: dict[str, np.ndarray]  # What stands for each value in a comparison: a NaN is the largest number, and equal to itself.
    there: dict[str, np.ndarray]  # Whether it is not NULL.

    @property
    def rows(self) -> int:
        return self.table.num_rows


def typed(values: np.ndarray, kind: str, null: np.ndarray | None) -> pa.Array:
    if kind == "timestamp":
        return pa.array(values + START, pa.timestamp("us"), mask=null)
    if kind == "date":
        return pa.array(values.astype(np.int32), pa.date32(), mask=null)
    if kind == "unsigned":
        return pa.array(values, pa.uint64(), mask=null)
    if kind == "double":
        return pa.array(values, pa.float64(), mask=null, from_pandas=False)
    column = pa.array(values, pa.int64(), mask=null)
    return column.cast(pa.decimal128(19, 0)).cast(pa.decimal128(21, 2)) if kind == "decimal" else column


def make_side(turn: Turn, n: int, keys: int, span: int, kind: str) -> Side:
    pick, numbers = turn.pick, turn.numpy
    key = np.where(numbers.random(n) < pick([0, 0, 0.5]), 0, numbers.integers(0, keys, n))
    at = numbers.integers(0, span, n)
    order = {
        "time": lambda: np.argsort(at, kind="stable"),
        "key and time": lambda: np.lexsort((at, key)),
        "pieces": lambda: np.argsort(np.arange(n) // max(1, n // 7) % 3 * span + at, kind="stable"),
        "none": lambda: np.arange(n),
    }[pick(["time", "key and time", "pieces", "none"])]()
    key, at = key[order], at[order]
    length = numbers.integers(0, max(1, span // pick([3, 50, 1000])), n)
    if turn.chance(0.5):  # Then the beginnings rise with `at`, as in "the last 5 minutes".
        length = np.full(n, length.max(initial=0))
    times = {"at": at, "low": at - length, "high": at + pick([0, 1]) * numbers.integers(0, max(1, span // 50), n)}
    if kind == "double":
        times = {name: values / 4 for name, values in times.items()}
        for values in times.values():
            values[numbers.random(n) < 0.02] = np.nan
            values[values == 0] = pick([0.0, -0.0])
    if kind == "unsigned":
        times = {name: np.maximum(values, 0).astype(np.uint64) for name, values in times.items()}

    def run() -> np.ndarray:
        """Some rows that stand together."""
        begin, end = np.sort(numbers.integers(0, n + 1, 2))
        return (np.arange(n) >= begin) & (np.arange(n) < end)

    without_end = None
    if kind in ENDS and turn.chance(0.3):  # Periods that begin with the smallest number and have no end, beside others whose ends rise.
        without_end = run()
        times["high"] = times["at"].copy()
        if kind != "unsigned":
            times["low"] = times["at"] - 5
        times["low"][without_end] = ENDS[kind][0]
        times["at"][numbers.random(n) < pick([0.1, 0.5])] = ENDS[kind][0]
    elif kind in ENDS and turn.chance(0.3):
        for values in times.values():
            for rows in (numbers.random(n) < pick([0, 0.02, 0.3]), run() & turn.chance(0.5)):
                values[rows] = pick(ENDS[kind])
    v = numbers.integers(-50, 50, n)
    large = np.where(numbers.random(n) < 0.01, 2**62, v) if turn.chance(0.1) else v
    columns = {"id": pa.array(np.arange(n)), "v": pa.array(v), "large": pa.array(large), "name": pa.array([f"key {k % 3}" for k in key], pa.string())}
    values, there = {"v": v, "large": large, "name": key % 3}, {}
    for name, column in {"k": key, **times}.items():
        null = None if not turn.chance(0.3) else numbers.random(n) < 0.05 if turn.chance(0.5) else run()
        if name == "high" and without_end is not None:
            null = without_end
        columns[name] = pa.array(column, mask=null) if name == "k" else typed(column, kind, null)
        there[name] = np.ones(n, bool) if null is None else ~null
        values[name] = np.where(np.isnan(column), np.inf, column) if column.dtype == np.float64 else column
    return Side(pa.table(columns), values, there)


def make_comparisons(turn: Turn) -> list[Comparison]:
    until, since = turn.pick(["<", "<="]), turn.pick([">", ">="])
    comparisons = turn.pick([
        [("u.at", since, "t.low"), ("u.at", until, "t.high")],
        [("t.at", since, "u.low"), ("t.at", until, "u.high")],
        [("u.at", until, "t.at"), ("u.at", since, "t.low")],
        [("u.at", until, "t.at")],
        [("t.at", since, "u.low")],
        [("u.at", ">=", "t.low"), ("u.at", "<=", "t.high")],
        [("u.at", ">=", "t.low"), ("u.at", "<=", "u.high")],  # Only one of the two compares the tables.
    ])
    if turn.chance(0.4):
        comparisons = [(right, TURNED[operator], left) for left, operator, right in comparisons]
    return comparisons


def as_text(turn: Turn, comparisons: list[Comparison]) -> list[str]:
    if len(comparisons) == 2 and turn.chance(0.5):
        (value, since, begin), (other, until, end) = comparisons
        if value == other and (since, until) == (">=", "<="):
            return [f"{value} BETWEEN {begin} AND {end}"]
    return [" ".join(comparison) for comparison in comparisons]


def pairs(t: Side, u: Side, on: list[str], comparisons: list[Comparison], further: Comparison | None, product: bool) -> tuple[np.ndarray, np.ndarray] | None:
    """The rows of `t` and of `u` in each pair for which all is true, or None if a product that has to be computed does not fit."""
    lefts, rights = [np.array([], np.int64)], [np.array([], np.int64)]
    step = max(1, 4_000_000 // max(1, u.rows))
    for begin in range(0, t.rows, step):
        rows = slice(begin, begin + step)

        def operand(name: str) -> tuple[np.ndarray, np.ndarray | None]:
            """The values of a column and whether they are there, as a column or a row of the matrix of all pairs."""
            column = name[2:]
            if name[0] == "t":
                return t.values[column][rows][:, None], t.there[column][rows][:, None] if column in t.there else None
            return u.values[column][None, :], u.there[column][None, :] if column in u.there else None

        fits = np.ones((len(range(*rows.indices(t.rows))), u.rows), bool)
        for left, operator, right in [*((f"t.{name}", "=", f"u.{name}") for name in on), *comparisons, *([further] if further else [])]:
            (one, one_there), (other, other_there) = operand(left), operand(right)
            fits &= COMPARE[operator](one, other)
            for there in (one_there, other_there):
                if there is not None:
                    fits &= there
        left_rows, right_rows = np.nonzero(fits)
        left_rows += begin
        if product:
            products = t.values["large"][left_rows].astype(object) * u.values["large"][right_rows].astype(object)
            if any(not -2**63 <= value < 2**63 for value in products):
                return None
            kept = np.array([value > 5 for value in products], bool)
            left_rows, right_rows = left_rows[kept], right_rows[kept]
        lefts.append(left_rows)
        rights.append(right_rows)
    return np.concatenate(lefts), np.concatenate(rights)


def expected_rows(form: str, kind: str, t: Side, u: Side, left: np.ndarray, right: np.ndarray) -> dict[str, np.ndarray]:
    """The columns of the answer. A row that is not there has the number -1."""
    if kind == "SEMI JOIN":
        return {"i": np.unique(left)}
    if kind == "ANTI JOIN":
        return {"i": np.setdiff1d(np.arange(t.rows), left)}
    if kind in ("LEFT JOIN", "FULL JOIN"):
        alone = np.setdiff1d(np.arange(t.rows), left)
        left, right = np.concatenate([left, alone]), np.concatenate([right, np.full(len(alone), -1)])
    if kind in ("RIGHT JOIN", "FULL JOIN"):
        alone = np.setdiff1d(np.arange(u.rows), right)
        left, right = np.concatenate([left, np.full(len(alone), -1)]), np.concatenate([right, alone])
    if form == "pairs":
        return {"i": left, "j": right}
    if form == "totals":
        there, other_there = left >= 0, right >= 0
        numbers = {"n": len(left), "a": there.sum(), "b": other_there.sum(), "x": left[there].sum(), "y": right[other_there].sum()}
        return {name: np.array([number]) for name, number in numbers.items()}
    rows, places = np.unique(left, return_inverse=True)
    count, total = np.zeros(len(rows), np.int64), np.zeros(len(rows), np.int64)
    np.add.at(count, places, right >= 0)
    np.add.at(total, places, np.where(right >= 0, right, 0))
    return {"i": rows, "n": count, "y": total}


SELECT = {
    "rows": "t.id AS i",
    "pairs": "t.id AS i, u.id AS j",
    "totals": "count(*) AS n, count(t.id) AS a, count(u.id) AS b, coalesce(sum(t.id), 0)::BIGINT AS x, coalesce(sum(u.id), 0)::BIGINT AS y",
    "each": "t.id AS i, count(u.id) AS n, coalesce(sum(u.id), 0)::BIGINT AS y",
}


def difference(answer: pa.Table, expected: dict[str, np.ndarray]) -> tuple[object, object] | None:
    rows = len(next(iter(expected.values())))
    if answer.num_rows != rows:
        return f"{rows} rows", f"{answer.num_rows} rows"
    got = {name: np.asarray(answer[name].combine_chunks().cast(pa.int64()).fill_null(-1)) for name in expected}
    by_rows, by_expected = (np.lexsort(list(columns.values())[::-1]) for columns in (got, expected))
    for name in expected:
        one, other = got[name][by_rows], expected[name][by_expected]
        if len(wrong := np.flatnonzero(one != other)):
            return f"{name} = {other[wrong[0]]} in the sorted row {wrong[0]}", f"{one[wrong[0]]}, and {len(wrong)} rows differ"
    return None


def try_statement(trial: Trial, turn: Turn, statement: str, tables: dict[str, pa.Table], expected: dict[str, np.ndarray] | None, how: str, little: bool = True) -> None:
    source, threads = turn.pick(["registered", "registered", "tables=", "Parquet"]), turn.pick([1, 2, 4, 4, 8, 16, 32])
    limit = f"{turn.pick([turn.random.randrange(256, 8192), 65_536])} KiB" if little and turn.chance(0.25) else None  # Around what so many rows need.
    spill = limit is not None and turn.chance(0.6)
    how += f", {source}, {threads} threads, limit {limit}, on disk {spill}"
    given = {name: write_parquet(table, trial.folder / f"{name}.parquet", row_group_size=turn.pick([1000, 100_000])) for name, table in tables.items()} if source == "Parquet" else tables
    try:
        answer = trial.run(statement, given, source, threads, limit, spill)
    except Exception as error:
        if expected is None and "integer overflow" in str(error):
            trial.counts["right, an overflow"] += 1
        else:
            trial.report("FAILS", statement, how, "an answer" if expected else "integer overflow", f"{type(error).__name__}: {error}")
        return
    if answer is None:
        return
    if expected is None:
        trial.report("NO ERROR", statement, how, "integer overflow", f"{answer.num_rows} rows")
    elif wrong := difference(answer, expected):
        trial.report("ANOTHER ANSWER THAN NUMPY", statement, how, *wrong)
    else:
        trial.counts["right"] += 1
        trial.counts["right, with rows"] += answer.num_rows > 0


def try_all_forms(trial: Trial, turn: Turn) -> None:
    m, n = (turn.pick([0, 1, 7, 60, 400, 3000]) for _ in "tu")
    m = min(m, MOST_PAIRS // max(n, 1))
    keys, span, kind = turn.pick([1, 2, 10, 300, 3000]), turn.pick([5, 200, 10_000, 10**6]), turn.pick(KINDS)
    if turn.chance(0.25):  # A small table stays in memory, and many threads ask each of its short keys again and again.
        m, n = turn.pick([3000, 16_000]), turn.pick([100, 500])
        keys = n // turn.pick([3, 10, 20])
        if turn.chance(0.3):
            m, n = n, m
    t, u = make_side(turn, m, keys, span, kind), make_side(turn, n, keys, span, kind)
    for _ in range(6):
        comparisons, on = make_comparisons(turn), turn.pick([["k"], ["k"], ["k"], ["k", "name"], []])
        further = turn.pick([None, None, ("u.v", ">", "t.v"), ("u.v", "<", "t.v"), ("u.v", "=", "t.v")])
        product = further is None and turn.chance(0.2)
        join = turn.pick(["JOIN"] * 4 + ["LEFT JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "SEMI JOIN", "ANTI JOIN"])
        form = "rows" if join in ("SEMI JOIN", "ANTI JOIN") else turn.pick(["pairs", "totals", "each"] if join in ("JOIN", "LEFT JOIN") else ["pairs", "totals"])
        found = pairs(t, u, on, comparisons, further, product)
        conditions = [f"u.{name} = t.{name}" for name in on] + as_text(turn, comparisons) + ([" ".join(further)] if further else [])
        conditions += ["u.large * t.large > 5"] if product else []
        if turn.chance(0.5):
            turn.random.shuffle(conditions)
        where = join == "JOIN" and turn.chance(0.5)
        statement = f"SELECT {SELECT[form]} FROM t {'CROSS JOIN u WHERE' if where else f'{join} u ON'} {' AND '.join(conditions)}"
        statement += " GROUP BY t.id" if form == "each" else " ORDER BY t.v, 1, 2" if form == "pairs" and turn.chance(0.5) else ""  # A sort wants memory.
        expected = None if found is None else expected_rows(form, join, t, u, *found)
        how = f"{m} x {n} rows, {keys} keys, {kind} up to {span}, {'an overflow' if found is None else f'{len(found[0])} pairs'}"
        try_statement(trial, turn, statement, {"t": t.table, "u": u.table}, expected, how)


def try_long_tables(trial: Trial, turn: Turn, most: int) -> None:
    numbers, pick = turn.numpy, turn.pick
    m, n = min(most, pick([3000, 50_000, 300_000])), min(most, pick([50_000, 300_000, 3_000_000]))
    keys, span, length = pick([1, 3, 100]), 10**7, pick([10, 500, 20_000])
    key, at, other_key, other_at = numbers.integers(0, keys, m), numbers.integers(0, span, m), numbers.integers(0, keys, n), numbers.integers(0, span, n)
    if turn.chance(0.5):
        at.sort()
        other_at.sort()
    # One sorted number for key and time, with room between the keys.
    order = np.lexsort((other_at, other_key))
    places, totals = (other_key * 2 * span + other_at)[order], np.concatenate([[0], np.cumsum(order)])
    first = np.searchsorted(places, key * 2 * span + np.maximum(at - length, -1), "right")
    end = np.searchsorted(places, key * 2 * span + at, "right")
    found = end > first
    expected = {"i": np.flatnonzero(found), "n": (end - first)[found], "y": (totals[end] - totals[first])[found]}
    bounds = pick(["u.at > t.low AND u.at <= t.at", f"u.at > t.at - {length} AND u.at <= t.at", "t.at >= u.at AND t.low < u.at"])
    tables = {"t": pa.table({"id": np.arange(m), "k": key, "at": at, "low": at - length}), "u": pa.table({"id": np.arange(n), "k": other_key, "at": other_at})}
    statement = f"SELECT t.id AS i, count(*) AS n, sum(u.id)::BIGINT AS y FROM t JOIN u ON u.k = t.k AND {bounds} GROUP BY t.id"
    try_statement(trial, turn, statement, tables, expected, f"{m} x {n} rows, {keys} keys, a range of {length} in {span}", little=False)


def main() -> int:
    trial = Trial(__doc__, more=lambda parser: parser.add_argument("--long", type=int, metavar="N", help="also joins of up to N rows with a narrow range"))
    for turn in trial.turns():
        if trial.arguments.long and turn.chance(0.3):
            try_long_tables(trial, turn, trial.arguments.long)
        else:
            try_all_forms(trial, turn)
    return trial.finish()


if __name__ == "__main__":
    sys.exit(main())
