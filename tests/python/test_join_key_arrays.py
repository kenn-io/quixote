"""A join on one integer key looks it up in an array or in a hash table, as its keys, gaps and rows decide.

Each join is compared with the same one over the keys as text, which never has an array.
"""

import pyarrow as pa
import pytest
import quixote as qe

MIB = 1 << 20
# Keys, the range that they lie in, and probe rows. The array has four bytes for each number of the range.
SHAPES = {
    "few gaps": (3000, 6000, 5000),
    "64 bytes for a key": (3000, 48000, 5000),
    "more for a key": (3000, 48100, 5000),
    "64 bytes for a row": (3000, 48000, 3000),
    "more for a row": (3000, 48000, 2900),
    "a byte for a row": (50, 5000, 20000),
    "more than a byte for a row": (50, 5001, 20000),
    "4 MiB": (300, MIB, 4 * MIB + 10),
    "more than 4 MiB": (300, MIB + 1, 4 * MIB + 10),
    "16 MiB": (262144, 4 * MIB, 262144),
    "more than 16 MiB": (262145, 4 * MIB + 1, 262144),
    "one key": (1, 1, 1000),
}
JOINS = {
    "inner": "SELECT count(*), sum(p.v), sum(b.v) FROM p JOIN b ON {on}",
    "left": "SELECT count(*), sum(p.v), sum(b.v) FROM p LEFT JOIN b ON {on}",
    "right": "SELECT count(*), sum(p.v), sum(b.v) FROM p RIGHT JOIN b ON {on}",
    "full": "SELECT count(*), sum(p.v), sum(b.v) FROM p FULL JOIN b ON {on}",
    "semi": "SELECT count(*), sum(v) FROM p WHERE EXISTS (SELECT 1 FROM b WHERE {on})",
    "anti": "SELECT count(*), sum(v) FROM p WHERE NOT EXISTS (SELECT 1 FROM b WHERE {on})",
    "with a condition": "SELECT count(*), sum(p.v), sum(b.v) FROM p LEFT JOIN b ON {on} AND p.v % 3 <> b.v % 3",
}


def register(session, keys, span, rows, low=0, type_name="BIGINT", repeats=1, nulls=False, reach=1.25):
    """Keys from `low` on, each `repeats` times. The rows of the other side reach beyond them at both ends."""
    null = "CASE WHEN i % 7 = 3 THEN NULL ELSE {} END" if nulls else "{}"
    # The first and the last number of the range are always there.
    spread = f"CASE i // {repeats} WHEN 0 THEN 0 WHEN 1 THEN {span - 1} ELSE (i // {repeats}) * 2654435761 % {span} END"
    build = null.format(f"CAST({spread} + {low} AS {type_name})")
    wide = int(span * reach) + 2
    probe = null.format(f"CAST(i * 2654435761 % 4294967296 * {wide} // 4294967296 - {(wide - span) // 2} + {low} AS {type_name})")
    for name, value, count in (("b", build, keys), ("p", probe, rows)):
        session.register(name, pa.table(session.sql(f"SELECT {value} AS k, i AS v FROM range({count}) t(i)").collect()))


def compare(session, kinds=JOINS):
    for kind in kinds:
        by_number, by_text = (
            pa.table(session.sql(JOINS[kind].format(on=on)).collect()).to_pylist()
            for on in ("p.k = b.k", "CAST(p.k AS VARCHAR) = CAST(b.k AS VARCHAR)")
        )
        assert by_number == by_text, kind


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("shape", SHAPES)
def test_both_sides_of_each_limit(shape, threads):
    keys, span, rows = SHAPES[shape]
    with qe.Runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
        register(session, keys, span, rows)
        compare(session, JOINS if rows < 100_000 else ["inner", "anti"])


@pytest.mark.parametrize(
    "options",
    [
        {"repeats": 3},
        {"nulls": True},
        {"repeats": 2, "nulls": True, "low": -20_000},
        {"type_name": "INTEGER", "low": -(2**31) + 10_000},
        {"type_name": "INTEGER", "low": 2**31 - 60_000},
        {"low": -(2**63) + 10_000},
        {"low": 2**63 - 60_000},
        {"reach": 500},
    ],
    ids=str,
)
def test_keys_of_all_kinds(options):
    with qe.Runtime(cpu_threads=3) as runtime, qe.Session(runtime) as session:
        register(session, 3000, 40_000, 9000, **options)
        compare(session)


def test_a_small_memory_limit():
    with qe.Runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        register(session, 50_000, 800_000, 60_000)
        query = session.sql(JOINS["inner"].format(on="p.k = b.k"))
        want = pa.table(query.collect()).to_pylist()
        results = []
        for limit in (64, 32, 16, 8, 4):
            try:
                results.append(pa.table(query.collect(memory_limit=limit * MIB)).to_pylist())
            except qe.ResourceLimitError:
                break
        assert len(results) >= 3
        assert all(result == want for result in results)
