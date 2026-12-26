"""Joins and groupings over integers that differ only in their upper bits, multiples, negative numbers and those around 32 bits."""

import random
from collections import Counter, defaultdict

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = 12_000


def numbers(shape, rng):
    """A few thousand different keys."""
    if shape == "around 32 bits":
        return [sign * (1 << bits) + i for bits in (31, 32, 33) for sign in (-1, 1) for i in range(-400, 400)]
    if shape == "multiples":
        return [n * 2036 for n in range(-2000, 2000)]
    if shape == "any":
        return [rng.randrange(-(2**63), 2**63) for _ in range(4000)]
    if shape == "tenant and number":
        return [tenant << 48 | n for tenant in range(-20, 20) for n in range(100)]
    return [(n << shape) + 1 for n in range(-2000, 2000)]


def filled(session, name, keys):
    session.register(name, pa.table({"k": pa.array([k for k, _ in keys], pa.int64()),
                                     "l": pa.array([m for _, m in keys], pa.int64()), "v": range(len(keys))}))


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("shape", [0, 20, 31, 32, 33, 36, 40, 44, 48, 51, "around 32 bits", "multiples", "any",
                                   "tenant and number"])
def test_keys_find_their_partners_and_groups(shape, workers):
    rng = random.Random(f"{shape}")
    keys = numbers(shape, rng)
    known, others = keys[::2], keys[1::2]
    build = [(rng.choice([*known, None]), rng.randrange(3)) for _ in range(ROWS // 3)]
    probe = [(rng.choice(known if rng.random() < 0.6 else others), rng.randrange(3)) for _ in range(ROWS)]
    with make_runtime(cpu_threads=workers) as rt, qe.Session(rt) as s:
        filled(s, "b", build)
        filled(s, "p", probe)

        def one(sql):
            return tuple(c[0].as_py() for c in pa.table(s.sql(sql).collect()).columns)

        for on, key in (("p.k = b.k", lambda row: row[:1]), ("p.k = b.k AND p.l = b.l", lambda row: row),
                        ("p.l = b.l AND p.k = b.k", lambda row: row)):
            partners = defaultdict(list)
            for i, row in enumerate(build):
                if row[0] is not None:
                    partners[key(row)].append(i)
            pairs = [(i, j) for i, row in enumerate(probe) for j in partners.get(key(row), ())]
            found = [i for i, row in enumerate(probe) if key(row) in partners]
            assert one(f"SELECT count(*), sum(p.v), sum(b.v) FROM p JOIN b ON {on}") == (
                len(pairs), sum(i for i, _ in pairs), sum(j for _, j in pairs))
            assert one(f"SELECT count(*), sum(v) FROM p WHERE EXISTS (SELECT 1 FROM b WHERE {on})") == (len(found), sum(found))
            assert one(f"SELECT count(*) FROM p WHERE NOT EXISTS (SELECT 1 FROM b WHERE {on})") == (ROWS - len(found),)

        for columns, key in (("k", lambda row: row[:1]), ("k, l", lambda row: row), ("l, k", lambda row: row[::-1])):
            counts, sums = Counter(map(key, build)), Counter()
            for i, row in enumerate(build):
                sums[key(row)] += i
            groups = pa.table(s.sql(f"SELECT {columns}, count(*) AS c, sum(v) AS s FROM b GROUP BY {columns}").collect())
            rows = list(zip(*(c.to_pylist() for c in groups.columns), strict=True))
            assert len(rows) == len(counts) and {r[:-2]: r[-2:] for r in rows} == {k: (counts[k], sums[k]) for k in counts}
            assert one(f"SELECT count(*) FROM (SELECT DISTINCT {columns} FROM b) x") == (len(counts),)
        assert one("SELECT count(DISTINCT k) FROM b") == (len({k for k, _ in build} - {None}),)
