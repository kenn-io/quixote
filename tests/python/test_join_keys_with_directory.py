"""With a spill directory, a join whose build side stays in memory takes out its integer keys with all threads."""

from collections import defaultdict

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

# Several threads take keys from the build side only above 32,768 rows. The smaller table is the build side.
BUILD, PROBE = 70_000, 100_000


def place(i):
    """Each number below BUILD once, in no order."""
    return i * 48_271 % BUILD


# The key of build row i. The probe side has the keys 0, 3, 6 and so on.
SHAPES = {
    "scattered": lambda i: place(i) * 2,
    "repeated": lambda i: place(i) % 9_000,
    "with nulls": lambda i: None if i % 11 == 3 else place(i),
    "one after the other": lambda i: i,
    "far apart": lambda i: place(i) * 3 if place(i) < 20_000 else (place(i) << 20) + 1,
    "two keys": lambda i: (place(i) // 4 * 3, place(i) % 4),
}
JOINS = {
    "inner": "SELECT count(*), sum(p.v), sum(b.v) FROM p JOIN b ON {on}",
    "left": "SELECT count(*), sum(p.v), sum(b.v) FROM p LEFT JOIN b ON {on}",
    "right": "SELECT count(*), sum(p.v), sum(b.v) FROM p RIGHT JOIN b ON {on}",
    "full": "SELECT count(*), sum(p.v), sum(b.v) FROM p FULL JOIN b ON {on}",
    "semi": "SELECT count(*), sum(v), 0 FROM p WHERE EXISTS (SELECT 1 FROM b WHERE {on})",
    "anti": "SELECT count(*), sum(v), 0 FROM p WHERE NOT EXISTS (SELECT 1 FROM b WHERE {on})",
}


def expected(build, probe):
    """For each join, the number of rows and the sums of the row numbers of both sides."""
    partners = defaultdict(list)
    for row, key in enumerate(build):
        if key is not None:
            partners[key].append(row)
    count = left = right = matched = matched_sum = 0
    for row, key in enumerate(probe):
        if rows := partners.get(key):
            count, left, right = count + len(rows), left + row * len(rows), right + sum(rows)
            matched, matched_sum = matched + 1, matched_sum + row
    alone = len(probe) - matched
    alone_sum = sum(range(len(probe))) - matched_sum
    known = set(probe) - {None}
    build_alone = [row for row, key in enumerate(build) if key not in known]
    others, others_sum = len(build_alone), sum(build_alone)
    return {
        "inner": (count, left, right),
        "left": (count + alone, left + alone_sum, right),
        "right": (count + others, left, right + others_sum),
        "full": (count + alone + others, left + alone_sum, right + others_sum),
        "semi": (matched, matched_sum, 0),
        "anti": (alone, alone_sum, 0),
    }


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("shape", SHAPES)
def test_the_build_side_stays_in_memory(tmp_path, shape, workers):
    build = [SHAPES[shape](i) for i in range(BUILD)]
    probe = [None if i % 1_000 == 5 else i * 3 for i in range(PROBE)]
    if shape == "two keys":
        probe = [None if k is None else (k, i % 5) for i, k in enumerate(probe)]
    names = ["k", "l"] if shape == "two keys" else ["k"]

    def table(keys):
        parts = [[None if k is None else (k[c] if len(names) > 1 else k) for k in keys] for c in range(len(names))]
        return pa.table({**{n: pa.array(p, pa.int64()) for n, p in zip(names, parts, strict=True)}, "v": range(len(keys))})

    on = " AND ".join(f"p.{n} = b.{n}" for n in names)
    with make_runtime(cpu_threads=workers, spill_directory=tmp_path.resolve()) as rt, qe.Session(rt) as s:
        s.register("b", table(build))
        s.register("p", table(probe))
        for kind, numbers in expected(build, probe).items():
            result = pa.table(s.sql(JOINS[kind].format(on=on)).collect(memory_limit="64 MiB"))
            assert tuple(column[0].as_py() for column in result.columns) == numbers, kind
        stats = rt.stats()
        assert stats["total_spilled_bytes"] == stats["working_live_bytes"] == 0
