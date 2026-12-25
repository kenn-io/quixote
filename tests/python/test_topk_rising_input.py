"""ORDER BY ... LIMIT over rows that come in the order asked for, in the opposite one, or in between. The rows, and which
of several equal ones they are, must be those of a stable sort."""
import random

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = {1: 12_000, 4: 40_000}  # By the number of threads: few rows are sorted by one thread in any case.


def rising(n):
    return list(range(n))


def falling(n):
    return list(range(n, 0, -1))


def steps(n):  # Each value many times, as days in a log.
    return [i // 700 for i in range(n)]


def saw(n):  # Rises again and again.
    return [i % 5000 for i in range(n)]


def constant(n):
    return [7] * n


def last_falls(n):  # The last rows of each piece mislead whoever looks only at them.
    return [i - (5000 if i % 2048 > 2040 else 0) for i in range(n)]


def peaks(n):  # Rows that win lie on both sides of each place where one step of 2,048 rows ends and the next begins.
    return [i + (1_000_000 if i % 32 in (0, 31) else 0) for i in range(n)]


def shuffled(n):
    values = list(range(n))
    random.Random(1).shuffle(values)
    return values


SHAPES = [rising, falling, steps, saw, constant, last_falls, peaks, shuffled]
TYPES = {
    "int64": lambda v: pa.array(v, pa.int64()),
    "int16": lambda v: pa.array([None if x is None else x % 30000 - 100 for x in v], pa.int16()),
    "date": lambda v: pa.array(v, pa.date32()),
    "double": lambda v: pa.array([None if x is None else x * 0.5 for x in v], pa.float64()),
    "decimal": lambda v: pa.array(v, pa.decimal128(38, 0)),
    "text": lambda v: pa.array([None if x is None else f"key{x:08}" for x in v]),
}


def table(shape, kind, nulls, rows, chunk):
    values = shape(rows)
    if nulls:
        r = random.Random(2)
        values = [None if r.random() < 0.01 else v for v in values]
    second = [(i * 7919) % 13 for i in range(rows)]
    whole = pa.table({"k": TYPES[kind](values), "l": pa.array(second, pa.int32()), "id": pa.array(range(rows), pa.int64())})
    return pa.Table.from_batches(whole.to_batches(max_chunksize=chunk))


def in_order(rows, keys):
    """A stable sort, one key after the other from the last to the first."""
    picked = list(range(len(rows["id"])))
    for name, descending, nulls_first in reversed(keys):
        column = rows[name]
        there = sorted((i for i in picked if column[i] is not None), key=lambda i: column[i], reverse=descending)
        none = [i for i in picked if column[i] is None]
        picked = none + there if nulls_first else there + none
    return [rows["id"][i] for i in picked]


@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("kind, workers", [*((kind, 1) for kind in TYPES), ("int64", 4), ("double", 4), ("text", 4)])
def test_the_best_rows_are_those_of_a_stable_sort(kind, shape, workers):
    others = [("", []), (", l", [("l", False, False)]), (", l DESC, id DESC", [("l", True, False), ("id", True, False)])]
    for nulls, chunk in ((False, 12_000), (True, 4992)):
        data = table(shape, kind, nulls, ROWS[workers], chunk)
        rows = data.to_pydict()
        with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
            session.register("t", data)
            for direction, place in (("ASC", "LAST"), ("DESC", "FIRST"), ("DESC", "LAST")):
                first = ("k", direction == "DESC", place == "FIRST")
                for text, keys in others:
                    expected = in_order(rows, [first, *keys])
                    for limit in (1, 10, 600):
                        query = f"SELECT id FROM t ORDER BY k {direction} NULLS {place}{text} LIMIT {limit}"
                        got = pa.table(session.sql(query).collect())["id"].to_pylist()
                        assert got == expected[:limit], query


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("shape", [rising, steps, last_falls])
def test_large_limits_and_offsets(shape, workers):
    data = table(shape, "int64", False, ROWS[workers], 3000)
    expected = in_order(data.to_pydict(), [("k", True, True)])
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        session.register("t", data)
        for limit, offset in [(2048, 0), (2049, 0), (5000, 0), (10, 5), (700, 2000), (ROWS[workers] + 1, 0)]:
            query = f"SELECT id FROM t ORDER BY k DESC LIMIT {limit} OFFSET {offset}"
            got = pa.table(session.sql(query).collect())["id"].to_pylist()
            assert got == expected[offset:offset + limit], query


@pytest.mark.parametrize("limit", [600, 2000, 5000])
def test_equal_rows_keep_their_order_when_a_batch_is_spilled_in_parts(tmp_path, limit):
    """The subquery makes its own columns, which count towards the memory limit, and delivers its rows in order. So the
    memory runs short in the middle of a batch, and equal rows end up in different spill files."""
    keys = [i // 3000 for i in range(40_000)]
    data = pa.table({"k": pa.array(keys, pa.int64()), "id": pa.array(range(len(keys)), pa.int64())})
    expected = in_order({"k": keys, "id": range(len(keys))}, [("k", True, True)])[:limit]
    query = f"SELECT id FROM (SELECT k + 0 AS k, id + 0 AS id FROM t LIMIT 1000000) ORDER BY k DESC LIMIT {limit}"
    with make_runtime(cpu_threads=1, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        session.register("t", data)
        for kib in range(1024, 4096, 256):
            got = pa.table(session.sql(query).collect(memory_limit=kib * 1024))["id"].to_pylist()
            assert got == expected, f"{kib} KiB"
