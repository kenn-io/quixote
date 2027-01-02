# SPDX-License-Identifier: MIT
"""Columns of numbers, dates and texts that are made of whole numbers, so that numpy can group and join by these numbers whatever the type is."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

import numpy as np
import pyarrow as pa
from trial import Turn

NULL = -1  # Each column is made of whole numbers from 0 on. This one stands for a NULL.


@dataclass
class Column:
    how: str
    codes: np.ndarray
    make: Callable[[np.ndarray], pa.Array]  # Equal numbers give equal values, and others give others.

    def array(self) -> pa.Array:
        return self.make(self.codes)


def in_some_order(turn: Turn, n: int, different: int, way: str | None = None) -> tuple[np.ndarray, str]:
    pick, numbers, row = turn.pick, turn.numpy, np.arange(n, dtype=np.int64)
    few = min(different, pick([1, 4, 50, 500, 5000]))
    ways = {
        "random": lambda: numbers.integers(0, different, n),
        "in turn": lambda: row % different,
        "rising": lambda: row * different // n,
        "in runs": lambda: row // pick([3, 40, 5000]) * 7919 % different,
        "few, then many": lambda: np.where(row < n * pick([0.1, 0.1, 0.3, 0.5, 0.9]), numbers.integers(0, few, n), numbers.integers(0, different, n)),
        "mostly one": lambda: np.where(numbers.random(n) < pick([0.3, 0.95]), 0, numbers.integers(0, different, n)),
        "twice": lambda: np.resize(numbers.integers(0, different, n - n // 2), n),
    }
    way = way or pick(list(ways))
    return ways[way](), f"{different} different {way}{f', {few} at first' if way == 'few, then many' else ''}"


def whole_numbers(turn: Turn, codes: np.ndarray, how: str, wide: bool = False) -> Column:
    """`wide` ones are so far apart that two of them do not fit into 64 bits together, and some are negative."""
    kind = pa.int64() if wide else turn.pick([pa.int64(), pa.int64(), pa.int64(), pa.int32(), pa.date32()])
    step, first = 1, turn.pick([0, 0, -1000])
    if kind == pa.int64():
        far = [2**31 + 11, 10**12 + 39]
        step, first = turn.pick(far if wide else [1, 1, 8, 10**9, *far]), turn.pick([0, 0, -(2**40), -(10**17)])
    whole = pa.int64() if kind == pa.int64() else pa.int32()  # PyArrow makes dates only from these.
    return Column(f"{kind} {how}, from {first} on, step {step}", codes, lambda codes: pa.array(codes * step + first, mask=codes == NULL).cast(whole).cast(kind))


def texts_from(texts: list[str]) -> Callable[[np.ndarray], pa.Array]:
    return lambda codes: pa.array(texts).take(pa.array(codes, mask=codes == NULL))


def some_column(turn: Turn, n: int, different: int) -> Column:
    pick = turn.pick
    codes, how = in_some_order(turn, n, different)
    if turn.chance(0.3):
        codes[turn.numpy.random(n) < pick([0.001, 0.3, 0.99])] = NULL
        how += ", some NULL"
    if different > 300_000 or turn.chance(0.4):
        return whole_numbers(turn, codes, how)
    way, text = pick([
        ("short", lambda c: f"{c}"),
        ("of 7 letters", lambda c: f"{c:07d}"),
        ("of 12 letters", lambda c: f"{c:012d}"),
        ("of 16 and 17 letters", lambda c: f"{c:016d}" + "x" * (c % 2)),
        ("of 60 letters", lambda c: f"{c:07d}".ljust(60, "x")),
        ("that differ at the end", lambda c: "x" * 50 + f"{c}"),
        ("of all lengths", lambda c: f"{c}" + "y" * (c % 300)),
        ("of which one is empty", lambda c: f"{c}" if c else ""),
    ])
    return Column(f"texts {way}, {how}", codes, texts_from([text(c) for c in range(different)]))


def in_pieces(turn: Turn, table: pa.Table) -> pa.Table:
    return pa.Table.from_batches(table.to_batches(max_chunksize=turn.pick([1000, 30_000, 1 << 20])), table.schema)
