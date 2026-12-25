"""Joins at limits of a few MiB, where a larger one must not make them fail."""
import functools
import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

BUILD, PROBE = 5_000, 15_000


@functools.cache
def tables():
    return {
        "b": pa.table({"id": pa.array(range(BUILD), pa.int64()),
                       "s": [f"text number {i % 999} with some more letters" for i in range(BUILD)],
                       **{f"c{j}": pa.array(range(j, BUILD + j), pa.int64()) for j in range(6)}}),
        "p": pa.table({"k": pa.array([i * 7919 % BUILD for i in range(PROBE)], pa.int64()),
                       "u": pa.array(range(PROBE), pa.int64()),
                       "t": [f"a text of the probe side {i % 777}" for i in range(PROBE)]}),
        # With these texts, 4,096 rows of the result take more memory than the index.
        "l": pa.table({"id": pa.array(range(BUILD), pa.int64()),
                       "long": [f"{i % 999} is a number in a longer text. " * 12 for i in range(BUILD)]}),
        # The usual text is short, but every tenth row of `f` finds one that is not.
        "o": pa.table({"id": pa.array(range(BUILD), pa.int64()), "s": ["x" * (8000 if i == 7 else 5) for i in range(BUILD)]}),
        "f": pa.table({"k": pa.array([7 if i % 10 == 0 else i * 7919 % BUILD for i in range(PROBE)], pa.int64())}),
        # A null of the struct takes about 500 bytes.
        "z": pa.table({"id": pa.array(range(BUILD), pa.int64()), "st": pa.StructArray.from_arrays(
            [pa.array(range(BUILD), pa.int64())] * 60, names=[f"f{i}" for i in range(60)])}),
        "none": pa.table({"id": pa.array([], pa.int64()), **{f"s{j}": pa.array([], pa.string()) for j in range(64)}}),
        "w": pa.table({"k": pa.array(range(375), pa.int64()), "wide": [f"{i}" * 4000 for i in range(375)]}),
    }


QUERIES = {
    "inner": ("SELECT * FROM p JOIN b ON p.k = b.id", PROBE),
    "two keys": ("SELECT * FROM p JOIN b ON p.k = b.id AND p.k = b.c0", PROBE),
    "text key": ("SELECT * FROM p JOIN (SELECT *, 'k' || id AS name FROM b) AS b ON 'k' || p.k = b.name", PROBE),
    "left": ("SELECT * FROM p LEFT JOIN b ON p.k = b.id AND b.c0 % 2 = 0", PROBE),
    "condition": ("SELECT * FROM p JOIN b ON p.k = b.id AND p.u + b.c1 > 12500", None),
    "full": ("SELECT * FROM p FULL JOIN b ON p.k = b.id + 2500", PROBE + BUILD // 2),
    "semi": ("SELECT * FROM p WHERE k IN (SELECT id FROM b WHERE c0 % 2 = 0)", PROBE // 2),
    "right semi": ("SELECT * FROM b WHERE EXISTS (SELECT 1 FROM p WHERE p.k = b.id)", BUILD),
    "sum": ("SELECT sum(length(s) + length(t) + c0 + c1 + c2 + c3 + c4 + c5 + u) FROM p JOIN b ON p.k = b.id", 1),
    "long texts": ("SELECT * FROM p JOIN l ON p.k = l.id", PROBE),
    "one long text": ("SELECT * FROM f JOIN o ON f.k = o.id", PROBE),
    "one long text and a condition": ("SELECT * FROM f JOIN o ON f.k = o.id AND f.k + o.id >= 0", PROBE),
    # Most rows of `w` pass the join without a candidate for the condition. Every hundredth has two matches, so
    # the join has to copy the rows and cannot hand on a part of the table.
    "wide rows without a match": (
        "SELECT * FROM w LEFT JOIN (SELECT id % 2500 * 100 AS j, c0 FROM b) AS b ON w.k = b.j AND w.k + b.c0 >= 0",
        None),
    "nulls for the build side": ("SELECT p.u, z.st FROM p LEFT JOIN z ON p.k = z.id + 25000 AND p.k < z.id", PROBE),
    "no build rows": ("SELECT * FROM p LEFT JOIN none ON p.k = none.id", PROBE),
    "nulls for the probe side": ("SELECT z.st, b.id FROM z RIGHT JOIN b ON z.id + 25000 = b.id", BUILD),
}


def rows_of(runtime, query, limit):
    """The number of rows that the query returns, or nothing if the limit is too small for it.

    What the threads hold at the same time is a matter of chance. So it takes three failures.
    """
    return next((rows for _ in range(3) if (rows := attempt(runtime, query, limit)) is not None), None)


def attempt(runtime, query, limit):
    with qe.Session(runtime, query_memory_limit=limit) as session:
        for name, table in tables().items():
            session.register(name, table)
        try:
            return sum(batch.num_rows for batch in pa.RecordBatchReader.from_stream(session.sql(query).stream()))
        except (qe.ResourceLimitError, pa.ArrowMemoryError):
            return None


def check(directory, name, limits):
    query, expected = QUERIES[name]
    with make_runtime(cpu_threads=16, spill_directory=directory.resolve()) as runtime:
        expected = expected or rows_of(runtime, query, 2**30)
        counts = {limit: rows_of(runtime, query, int(limit * 2**20)) for limit in limits}
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["spilled_bytes"] == 0
    assert counts == dict.fromkeys(limits, expected)


@pytest.mark.parametrize("name", QUERIES)
def test_more_memory_never_makes_a_join_fail(tmp_path, name):
    # The join is on disk with the smaller limits and in memory with the last one. A text key needs a larger index.
    check(tmp_path, name, [1.5, 2, 3, 5] if name == "text key" else [1, 1.5, 2, 3, 5])


if hasattr(os, "sched_setaffinity"):

    def test_with_fewer_cores_than_threads(tmp_path):
        """Many threads can hold a batch then while they wait for a core."""
        cores = os.sched_getaffinity(0)
        os.sched_setaffinity(0, sorted(cores)[:2])  # the threads of a runtime take this over from the one that makes it
        try:
            check(tmp_path, "one long text", [0.75, 1, 1.25, 1.5])
        finally:
            os.sched_setaffinity(0, cores)
