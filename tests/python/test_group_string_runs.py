# SPDX-License-Identifier: MIT
"""String keys that repeat on adjacent rows, before and after a grouping outgrows the cache."""
from collections import Counter

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        yield session


def strings():
    # Runs of one to seven rows, over 5,000 strings that all come twice. Nulls
    # and empty strings stand alone, side by side and between equal strings.
    keys = []
    for i in range(10_000):
        text = f"{'long-' * (i % 5000 % 9)}{i % 5000}"
        keys += [text] * (1 + i % 7)
        if i % 11 == 0:
            keys += [None, "", "", None, None, text]
    return keys


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string()])
@pytest.mark.parametrize("filtered", [False, True])
def test_string_key(session, dtype, filtered):
    keys = strings()
    values = [i % 5 for i in range(len(keys))]
    rows = session.from_arrow(pa.table({"k": pa.array(keys, dtype), "v": values}))
    if filtered:
        rows = rows.filter(qe.col("v") != 3)
    groups = pa.table(rows.group_by("k").agg(qe.count_rows().alias("n")).collect(max_contexts=1))
    expected = Counter(k for k, v in zip(keys, values) if not filtered or v != 3)
    assert groups.num_rows == len(expected)
    assert dict(zip(groups["k"].to_pylist(), groups["n"].to_pylist())) == expected


def test_tuples_with_a_string(session):
    keys = strings()
    # The number changes inside a run of strings, and the string inside a run of numbers.
    numbers = [None if i % 97 == 0 else i // 4 % 300 for i in range(len(keys))]
    data = pa.table({"n": pa.array(numbers, pa.int64()), "k": keys, "w": [k and k[-1:] for k in keys]})
    groups = pa.table(session.from_arrow(data).group_by("n", "k", "w").agg(qe.count_rows().alias("c")).collect(
        max_contexts=1))
    expected = Counter(zip(numbers, keys, data["w"].to_pylist()))
    assert groups.num_rows == len(expected)
    assert {tuple(row.values())[:3]: row["c"] for row in groups.to_pylist()} == expected


def test_pairs_of_integers(session):
    pairs = [(None if i % 13 == 0 else i // 5 % 40, None if i % 17 == 0 else i // 9 % 30) for i in range(4000)]
    data = pa.table({"a": pa.array([a for a, _ in pairs], pa.int64()), "b": pa.array([b for _, b in pairs], pa.int32())})
    groups = pa.table(session.from_arrow(data).group_by("a", "b").agg(qe.count_rows().alias("c")).collect(max_contexts=1))
    assert {(row["a"], row["b"]): row["c"] for row in groups.to_pylist()} == Counter(pairs)
