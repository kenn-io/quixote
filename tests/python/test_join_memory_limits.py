"""A join that works with a memory limit also works with every larger one."""
import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

BUILD, PROBE = 20_000, 60_000
TABLES = {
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
    "w": pa.table({"k": pa.array(range(1500), pa.int64()), "wide": [f"{i}" * 4000 for i in range(1500)]}),
}
QUERIES = {
    "inner": ("SELECT * FROM p JOIN b ON p.k = b.id", PROBE),
    "two keys": ("SELECT * FROM p JOIN b ON p.k = b.id AND p.k = b.c0", PROBE),
    "text key": ("SELECT * FROM p JOIN (SELECT *, 'k' || id AS name FROM b) AS b ON 'k' || p.k = b.name", PROBE),
    "left": ("SELECT * FROM p LEFT JOIN b ON p.k = b.id AND b.c0 % 2 = 0", PROBE),
    "condition": ("SELECT * FROM p JOIN b ON p.k = b.id AND p.u + b.c1 > 50000", None),
    "full": ("SELECT * FROM p FULL JOIN b ON p.k = b.id + 10000", PROBE + BUILD // 2),
    "semi": ("SELECT * FROM p WHERE k IN (SELECT id FROM b WHERE c0 % 2 = 0)", PROBE // 2),
    "right semi": ("SELECT * FROM b WHERE EXISTS (SELECT 1 FROM p WHERE p.k = b.id)", BUILD),
    "sum": ("SELECT sum(length(s) + length(t) + c0 + c1 + c2 + c3 + c4 + c5 + u) FROM p JOIN b ON p.k = b.id", 1),
    "long texts": ("SELECT * FROM p JOIN l ON p.k = l.id", PROBE),
    "one long text": ("SELECT * FROM f JOIN o ON f.k = o.id", PROBE),
    "one long text and a condition": ("SELECT * FROM f JOIN o ON f.k = o.id AND f.k + o.id >= 0", PROBE),
    # Most rows of `w` pass the join without a candidate for the condition. Every hundredth has two matches, so
    # the join has to copy the rows and cannot hand on a part of the table.
    "wide rows without a match": (
        "SELECT * FROM w LEFT JOIN (SELECT id % 10000 * 100 AS j, c0 FROM b) AS b ON w.k = b.j AND w.k + b.c0 >= 0",
        1515),
    "nulls for the build side": ("SELECT p.u, z.st FROM p LEFT JOIN z ON p.k = z.id + 100000 AND p.k < z.id", PROBE),
    "nulls for the probe side": ("SELECT z.st, b.id FROM z RIGHT JOIN b ON z.id + 100000 = b.id", BUILD),
}


def rows_of(runtime, query, limit):
    """The number of rows that the query returns, or nothing if the limit is too small for it.

    What the threads hold at the same time is a matter of chance. So it takes three failures.
    """
    return next((rows for _ in range(3) if (rows := attempt(runtime, query, limit)) is not None), None)


def attempt(runtime, query, limit):
    with qe.Session(runtime, query_memory_limit=limit) as session:
        for name, table in TABLES.items():
            session.register(name, table)
        try:
            return sum(batch.num_rows for batch in pa.RecordBatchReader.from_stream(session.sql(query).stream()))
        except (qe.ResourceLimitError, pa.ArrowMemoryError):
            return None


@pytest.fixture
def two_cores():
    """With fewer cores than threads, many threads can hold a batch while they wait for a core."""
    if not hasattr(os, "sched_setaffinity"):
        pytest.skip("needs a way to choose the cores of a thread")
    cores = os.sched_getaffinity(0)
    os.sched_setaffinity(0, sorted(cores)[:2])  # the threads of a runtime take this over from the one that makes it
    yield
    os.sched_setaffinity(0, cores)


@pytest.mark.parametrize("name", ["one long text", "nulls for the probe side"])
def test_with_fewer_cores_than_threads(tmp_path, two_cores, name):
    test_more_memory_never_makes_a_join_fail(tmp_path, name)


@pytest.mark.parametrize("name", QUERIES)
def test_more_memory_never_makes_a_join_fail(tmp_path, name):
    query, expected = QUERIES[name]
    # 1 to 23 MiB. Writing many fields with the smallest limits takes seconds, so leave these out there.
    limits = [int(2**20 * 1.25**step) for step in range(3 if "nulls" in name else 0, 15)]
    with make_runtime(cpu_threads=16, spill_directory=tmp_path.resolve()) as runtime:
        counts = [rows_of(runtime, query, limit) for limit in limits]
        expected = expected or rows_of(runtime, query, 2**30)
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["spilled_bytes"] == 0
    works = [f"{limit / 2**20:.1f} MiB" for limit, count in zip(limits, counts) if count == expected]
    assert set(counts) <= {None, expected}
    # Close to the smallest limit that works, even three attempts can fail.
    first = counts.index(expected)
    assert None not in counts[first + 2:], f"works only with {', '.join(works)}"
