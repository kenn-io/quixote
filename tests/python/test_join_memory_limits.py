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
        # The same in several batches and with nulls, on the other side of the join, and in rows next to each other.
        "parts": pa.concat_tables(pa.table({"id": pa.array(range(i, i + 500), pa.int64()), "s": [
            None if j % 5 == 0 else "x" * (8000 if j == 7 else 5) for j in range(i, i + 500)]}) for i in range(0, BUILD, 500)),
        "q": pa.table({"k": pa.array(range(BUILD), pa.int64()), "s": ["x" * (8000 if i == 7 else 5) for i in range(BUILD)]}),
        "many": pa.table({"id": pa.array([7 if i % 10 == 0 else i for i in range(BUILD)], pa.int64())}),
        "ids": pa.table({"id": pa.array(range(BUILD), pa.int64())}),
        "start": pa.table({"k": pa.array(range(BUILD), pa.int64()), "s": ["x" * (8000 if i < 150 else 5) for i in range(BUILD)]}),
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
    "condition": ("SELECT * FROM p JOIN b ON p.k = b.id AND p.u + b.c1 > 12500", 4_999),
    "full": ("SELECT * FROM p FULL JOIN b ON p.k = b.id + 2500", PROBE + BUILD // 2),
    "semi": ("SELECT * FROM p WHERE k IN (SELECT id FROM b WHERE c0 % 2 = 0)", PROBE // 2),
    "right semi": ("SELECT * FROM b WHERE EXISTS (SELECT 1 FROM p WHERE p.k = b.id)", BUILD),
    "sum": ("SELECT sum(length(s) + length(t) + c0 + c1 + c2 + c3 + c4 + c5 + u) FROM p JOIN b ON p.k = b.id", 1),
    "long texts": ("SELECT * FROM p JOIN l ON p.k = l.id", PROBE),
    "one long text": ("SELECT * FROM f JOIN o ON f.k = o.id", PROBE),
    "one long text in several batches": ("SELECT * FROM f JOIN parts ON f.k = parts.id", PROBE),
    "one long text with many matches": ("SELECT * FROM q JOIN many ON q.k = many.id", BUILD),
    "long texts in a row": ("SELECT * FROM start JOIN ids ON start.k = ids.id", BUILD),
    "one long text and a condition": ("SELECT * FROM f JOIN o ON f.k = o.id AND f.k + o.id >= 0", PROBE),
    # Most rows of `w` pass the join without a candidate for the condition. Every hundredth has two matches, so
    # the join has to copy the rows and cannot hand on a part of the table.
    "wide rows without a match": (
        "SELECT * FROM w LEFT JOIN (SELECT id % 2500 * 100 AS j, c0 FROM b) AS b ON w.k = b.j AND w.k + b.c0 >= 0", 379),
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
        counts = {limit: rows_of(runtime, query, int(limit * 2**20)) for limit in limits}
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["spilled_bytes"] == 0
    assert counts == dict.fromkeys(limits, expected)


@pytest.mark.parametrize("name", QUERIES)
def test_more_memory_never_makes_a_join_fail(tmp_path, name):
    # The join is on disk with the smaller limits and in memory with the last one. A text key needs a larger index.
    check(tmp_path, name, [1.5, 2, 3, 5] if name == "text key" else [1, 1.5, 2, 3, 5])


@pytest.mark.parametrize("name", [name for name in QUERIES if name.startswith(("one long text", "long texts in a row"))])
def test_a_batch_that_is_cut_keeps_its_rows(name):
    """The texts of the first rows do not fit into one batch here, so the others follow in the next ones."""
    query = QUERIES[name][0].replace("SELECT *", "SELECT k, id, s")
    names = query.split()
    left, right = (tables()[names[i]] for i in (names.index("FROM") + 1, names.index("JOIN") + 1))
    texts = {k: s for t in (left, right) if "s" in t.column_names for k, s in zip(t[0].to_pylist(), t["s"].to_pylist())}
    matches = {}
    for id in right["id"].to_pylist():
        matches[id] = matches.get(id, 0) + 1
    expected = [(k, k, texts[k]) for k in left["k"].to_pylist() for _ in range(matches.get(k, 0))]
    limit = 1.25 if "row" in name else 6
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime, query_memory_limit=int(limit * 2**20)) as session:
        for table in ("f", "o", "parts", "q", "many", "start", "ids"):
            session.register(table, tables()[table])
        batches = list(pa.RecordBatchReader.from_stream(session.sql(query).stream()))
    assert [row for batch in batches for row in zip(*(column.to_pylist() for column in batch.columns))] == expected


@pytest.mark.parametrize("is_sorted", [False, True], ids=["of the caller", "sorted"])
@pytest.mark.parametrize("how, others", [("semi", ["1", "2"]), ("anti", ["3"])], ids=["semi", "anti"])
def test_two_long_rows_that_stay(how, others, is_sorted):
    """There is little room for copies beside the batch with both. So the join has to hand on this batch as it is."""
    table = pa.table({"k": ["1", "2"], "t": ["a" * 300_000, "b" * 300_000]})
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime, query_memory_limit=(1500 if is_sorted else 1000) << 10) as session:
        rows = session.from_arrow(table)
        rows = rows.sort("k") if is_sorted else rows  # The query pays for what a sort makes.
        # With EXISTS in SQL, a filter after the join would copy the rows again.
        joined = rows.join(session.from_arrow(pa.table({"k": others})), on="k", how=how)
        batches = list(pa.RecordBatchReader.from_stream(joined.stream()))
        assert len(batches) == 1 and pa.Table.from_batches(batches).equals(table)
        if not is_sorted:
            assert batches[0]["t"].buffers()[2].address == table["t"].chunk(0).buffers()[2].address


if hasattr(os, "sched_setaffinity"):

    def test_with_fewer_cores_than_threads(tmp_path):
        """Many threads can hold a batch then while they wait for a core."""
        cores = os.sched_getaffinity(0)
        os.sched_setaffinity(0, sorted(cores)[:2])  # the threads of a runtime take this over from the one that makes it
        try:
            check(tmp_path, "one long text", [0.75, 1, 1.25, 1.5])
        finally:
            os.sched_setaffinity(0, cores)
