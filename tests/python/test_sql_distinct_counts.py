from collections import defaultdict

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

# A table is read by one context for each 32,768 rows. One context alone takes another path.
ROWS = 99_000


def keyed_rows(shape):
    """(key, value, other) rows. One key holds most of them, or four do, or none does."""
    for i in range(ROWS):
        key = {"one": 0 if i % 10 < 7 else i % 50, "few": i % 4 if i % 10 < 8 else i % 200, "even": i % 50,
               "many": i % (ROWS // 3)}[shape]
        yield key, None if i % 11 == 0 else i * 7919 % 90_001, i % 13


def expected(shape):
    values, others, totals = defaultdict(set), defaultdict(set), defaultdict(int)
    for key, value, other in keyed_rows(shape):
        values[f"key {key}"].add(value)
        others[f"key {key}"].add(other)
        totals[f"key {key}"] += other
    return {k: (len(values[k] - {None}), len(others[k]), totals[k], len(values[k])) for k in values}


@pytest.fixture(scope="module", params=[(shape, required) for shape in ("one", "few", "even", "many") for required in (True, False)],
                ids=lambda p: f"{p[0]}-{'required' if p[1] else 'nullable'}")
def counted(request):
    # A column without nulls may be declared either way, and the plan may depend on it.
    shape, required = request.param
    keys, values, others = zip(*keyed_rows(shape))
    schema = pa.schema([pa.field("k", pa.string(), not required), pa.field("v", pa.int64()),
                        pa.field("full", pa.int64(), not required), pa.field("other", pa.int32(), not required)])
    table = pa.table([[f"key {k}" for k in keys], values, [-1 if v is None else v for v in values], others], schema=schema)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(table.to_batches(max_chunksize=500)))
        yield session, expected(shape)
        assert runtime.stats()["working_live_bytes"] == 0


def answer(session, sql):
    rows = [tuple(row.values()) for row in pa.table(session.sql(sql).collect(max_contexts=4)).to_pylist()]
    assert len({row[0] for row in rows}) == len(rows)
    return {row[0]: row[1:] for row in rows}


def test_one_distinct_count(counted):
    session, want = counted
    assert answer(session, "SELECT k, COUNT(DISTINCT v) FROM t GROUP BY k") == {k: w[:1] for k, w in want.items()}
    # This column has -1 in place of each null, so it counts one more for the keys that have any.
    assert answer(session, "SELECT k, COUNT(DISTINCT \"full\") FROM t GROUP BY k") == {k: w[3:] for k, w in want.items()}


def test_several_distinct_counts_and_a_sum(counted):
    session, want = counted
    assert answer(session, "SELECT k, COUNT(DISTINCT v), COUNT(DISTINCT other) FROM t GROUP BY k") == {
        k: w[:2] for k, w in want.items()}
    assert answer(session, "SELECT k, COUNT(DISTINCT v), SUM(other) FROM t GROUP BY k") == {
        k: (w[0], w[2]) for k, w in want.items()}


def test_distinct_count_with_having_order_and_limit(counted):
    session, want = counted
    assert answer(session, "SELECT k, COUNT(DISTINCT v) FROM t GROUP BY k HAVING COUNT(DISTINCT v) > 400") == {
        k: w[:1] for k, w in want.items() if w[0] > 400}
    some = answer(session, "SELECT k, COUNT(DISTINCT v) FROM t GROUP BY k LIMIT 7")
    assert len(some) == 7 and all(want[k][:1] == n for k, n in some.items())
    ordered = pa.table(session.sql("SELECT k, COUNT(DISTINCT v) AS n FROM t GROUP BY k ORDER BY n DESC, k LIMIT 9")
                       .collect(max_contexts=4))
    first = sorted((-w[0], k) for k, w in want.items())[:9]
    assert ordered.to_pydict() == {"k": [k for _, k in first], "n": [-n for n, _ in first]}


def test_distinct_rows_counted_in_an_outer_query(counted):
    session, want = counted
    assert answer(session, "SELECT k, COUNT(other) FROM (SELECT DISTINCT k, other FROM t) q GROUP BY k") == {
        k: w[1:2] for k, w in want.items()}


@pytest.mark.parametrize("required", [True, False])
def test_distinct_texts_of_one_key_are_held_once(required):
    # The merge at the end of input kept every text twice and needed 40 MiB.
    rows = 150_000
    schema = pa.schema([pa.field("k", pa.string(), not required), pa.field("v", pa.string(), not required)])
    table = pa.table([["most" if i % 10 < 7 else f"key {i % 50}" for i in range(rows)],
                      [f"value {i}" for i in range(rows)]], schema=schema)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime, query_memory_limit="24 MiB") as session:
        session.register("t", pa.Table.from_batches(table.to_batches(max_chunksize=5000)))
        got = answer(session, "SELECT k, COUNT(DISTINCT v) FROM t GROUP BY k")
    assert got == {"most": (105_000,)} | {f"key {i}": (3000,) for i in range(50) if i % 10 >= 7}
