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
    # Rows are looked up 64 at a time, so runs of 200 fill whole steps.
    keys = [None, "", None, "", *["same"] * 200, *[None] * 200, *["same"] * 3]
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


@pytest.mark.parametrize("columns", [("n", "k"), ("k", "w"), ("b", "k", "w"), ("n", "k", "w")])
@pytest.mark.parametrize("filtered", [False, True])
def test_tuples_with_a_string(session, columns, filtered):
    keys = strings()
    # The other columns change inside a run of strings, and the string inside a
    # run of theirs. A null and a zero or empty value beside it are two keys.
    data = pa.table({
        "n": pa.array([[None, 0][i % 2] if i % 97 < 2 else i // 4 % 300 for i in range(len(keys))], pa.int64()),
        "b": [None if i % 7 == 0 else i // 3 % 2 == 0 for i in range(len(keys))],
        "k": keys, "w": [k and k[-2:] for k in keys], "v": [i % 5 for i in range(len(keys))],
    })
    rows = session.from_arrow(data)
    if filtered:
        rows = rows.filter(qe.col("v") != 3)
    groups = pa.table(rows.group_by(*columns).agg(qe.count_rows().alias("c")).collect(max_contexts=1))
    expected = Counter(tuple(row[c] for c in columns) for row in data.to_pylist() if not filtered or row["v"] != 3)
    assert groups.num_rows == len(expected)
    assert {tuple(row[c] for c in columns): row["c"] for row in groups.to_pylist()} == expected


def test_distinct_strings(session):
    keys = strings()
    groups = pa.table(session.from_arrow(pa.table({"k": keys})).distinct().collect(max_contexts=1))["k"].to_pylist()
    assert len(groups) == len(set(keys)) and set(groups) == set(keys)


def test_adjacent_values_that_are_one_key(session):
    nan = float("nan")
    floats = [0.0, -0.0, None, None, 0.0, nan, -nan, 1.5, 1.5, None]
    data = pa.table({"f": floats, "s": ["A", "a", None, "a", "A", "b", "B", "", "", None]})
    rows = pa.table(session.from_arrow(data).group_by(qe.col("f")).agg(qe.count_rows().alias("c")).collect(
        max_contexts=1)).to_pylist()
    assert sorted((repr(abs(r["f"]) if r["f"] is not None else None), r["c"]) for r in rows) == [
        ("0.0", 3), ("1.5", 2), ("None", 3), ("nan", 2)]
    rows = pa.table(session.from_arrow(data).group_by(qe.col("s").lower().alias("s")).agg(
        qe.count_rows().alias("c")).collect(max_contexts=1)).to_pylist()
    assert {r["s"]: r["c"] for r in rows} == {"a": 4, "b": 2, "": 2, None: 2}


@pytest.mark.parametrize("filtered", [False, True])
def test_pairs_of_integers(session, filtered):
    pairs = [(None if i % 13 == 0 else i // 5 % 40, None if i % 17 == 0 else i // 9 % 30) for i in range(4000)]
    data = pa.table({"a": pa.array([a for a, _ in pairs], pa.int64()), "b": pa.array([b for _, b in pairs], pa.int32())})
    rows = session.from_arrow(data)
    if filtered:
        rows = rows.filter(qe.col("a") != 3)
        pairs = [(a, b) for a, b in pairs if a is not None and a != 3]
    groups = pa.table(rows.group_by("a", "b").agg(qe.count_rows().alias("c")).collect(max_contexts=1))
    assert {(row["a"], row["b"]): row["c"] for row in groups.to_pylist()} == Counter(pairs)
