"""Filters, computed columns and plain aggregates at limits of a few MiB, with many threads."""
import functools

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = 200_000


@functools.cache
def table():
    return pa.table({"k": pa.array([i * 7919 % 1_000_003 for i in range(ROWS)], pa.int64()),
                     "u": pa.array(range(ROWS), pa.int64()),
                     "m": pa.array([i % 1000 for i in range(ROWS)], pa.int64()).cast(pa.decimal128(38, 2)),
                     "t": [f"a text of a usual length {i * 31 % 100003}" for i in range(ROWS)],
                     "l": pa.array([[i, i + 1, None] for i in range(ROWS)], pa.list_(pa.int64())),
                     "s": pa.StructArray.from_arrays([pa.array(range(ROWS), pa.int64())] * 4, names=list("abcd")),
                     # In the middle of the table the texts get longer.
                     "v": [("long " * 8 if 80_000 <= i < 90_000 else "s") + str(i % 100) for i in range(ROWS)]})


@pytest.mark.parametrize("query, limit", [
    ("SELECT k + 1 AS a, upper(t) AS b FROM p", 3),
    ("SELECT k, u, t FROM p WHERE k % 7 > 0", 2),
    ("SELECT u FROM p WHERE t LIKE '%99%'", 1),
    ("SELECT upper(v) AS a, u FROM p WHERE u % 3 > 0", 3),
    ("SELECT m * 2 AS a, m + u AS b FROM p", 3),
    ("SELECT sum(u), sum(k * 2), sum(m * 3), sum(length(upper(t))) FROM p", 1),
    ("SELECT count(*) FROM p WHERE k % 7 > 0 AND t > 'a text of a usual length 5'", 1),
    # Lists and structs have no values of their own, only in their children.
    ("SELECT l, s FROM p WHERE u % 3 > 0", 3),
    ("SELECT sum(length(l)), max(s.c) FROM p WHERE u % 3 > 0", 1),
    # The rows of `c` are there before the first reader starts, in batches of 32,768 rows.
    ("WITH c AS (SELECT u FROM p LIMIT 150000) SELECT u + 1 AS a, u * 2 AS b, u - 1 AS c, -u AS d FROM c "
     "UNION ALL SELECT u + 2, u * 3, u - 2, u FROM c WHERE u % 4 > 0", 6),
    ("WITH c AS (SELECT u FROM p LIMIT 150000) "
     "SELECT (SELECT sum((u % 3) * (u % 5) + (u * 2) % 7) FROM c) AS a, (SELECT count(*) FROM c) AS b", 4),
    # Texts from numbers, and several results on the way to one value. The few rows that pass are far apart.
    ("SELECT x, upper(x::varchar) || lower(x::varchar) AS a FROM generate_series(0, 199999) AS g(x) WHERE x % 100 = 7", 2),
    # The filter drops all of the first rows, so these say nothing about the memory for the others.
    ("SELECT u, upper(t) AS t FROM p WHERE u >= 80000", 3),
    ("SELECT u, t, v FROM p WHERE u >= 80000", 3),
    ("SELECT sum(length(upper(t))), max(k + u) FROM p WHERE u >= 80000", 1),
    # Each step has its own places. With one in each, none may wait for another one.
    ("SELECT a.u, upper(a.t) AS t, b.v FROM p AS a JOIN (SELECT u, upper(v) AS v FROM p WHERE u % 50 = 0) AS b "
     "ON a.u = b.u WHERE a.k % 3 > 0", 3),
    ("WITH c AS (SELECT u, upper(t) AS t FROM p WHERE k % 9 = 0 LIMIT 15000) "
     "SELECT x.u, y.t FROM c AS x JOIN c AS y ON x.u = y.u WHERE length(x.t) > 5", 8),
    ("SELECT u, upper(t) AS t FROM p WHERE k % 5 > 0 ORDER BY k LIMIT 20", 2),
    ("SELECT u, upper(t) AS t FROM p WHERE k % 5 > 0 LIMIT 90000", 2),
    ("SELECT upper(t) AS t FROM p WHERE k % 5 > 0 UNION ALL SELECT upper(v) FROM p WHERE u % 3 = 0", 3),
])
def test_many_threads_fit(query, limit):
    with make_runtime(cpu_threads=16) as runtime:
        def run(mebibytes):
            with qe.Session(runtime, query_memory_limit=mebibytes << 20) as session:
                session.register("p", table())
                return pa.Table.from_batches(list(pa.RecordBatchReader.from_stream(session.sql(query).stream())))
        assert run(limit).combine_chunks().equals(run(1024).combine_chunks())
        assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("query", [
    "SELECT u, upper(v) AS a FROM p",
    "SELECT u, t, v FROM p WHERE u % 3 > 0",
    "SELECT upper(v) AS a FROM p WHERE u % 7 = 0 LIMIT 20000",
])
def test_the_batches_do_not_depend_on_the_threads(query):
    """The order of the rows after a join on disk depends on the batches before it."""
    sizes = set()
    for threads in (1, 3, 16):
        with make_runtime(cpu_threads=threads) as runtime, qe.Session(runtime, query_memory_limit=2 << 20) as session:
            session.register("p", table())
            for _ in range(3):
                stream = pa.RecordBatchReader.from_stream(session.sql(query).stream())
                sizes.add(tuple(batch.num_rows for batch in stream))
    assert len(sizes) == 1 and len(sizes.pop()) > 6


@pytest.mark.parametrize("how", ["JOIN", "LEFT JOIN"])
def test_the_order_after_a_join_on_disk(tmp_path, how):
    """Each row finds two others, and the texts of both sides get longer in the middle."""
    orders = set()
    for threads in (1, 4, 16):
        with make_runtime(cpu_threads=threads, spill_directory=tmp_path.resolve()) as runtime:
            with qe.Session(runtime, query_memory_limit=6 << 20) as session:
                session.register("p", table())
                rows = pa.table(session.sql(
                    f"SELECT x.u AS a, y.u AS b, length(x.v) + length(y.v) AS n FROM (SELECT u, k % 50000 AS j, upper(v) AS v FROM p) AS x "
                    f"{how} (SELECT u, u % 50000 AS j, upper(v) AS v FROM p WHERE u >= 60000 AND u < 160000) AS y ON x.j = y.j").stream())
                assert rows.num_rows == 2 * ROWS
                orders.add((tuple(rows["a"].to_pylist()), tuple(rows["b"].to_pylist())))
            assert runtime.stats()["total_spilled_bytes"] > 0
    assert len(orders) == 1


def test_collecting_a_few_rows_of_a_filtered_table():
    """The result is small, and so must be what the threads need for it."""
    with make_runtime(cpu_threads=16) as runtime, qe.Session(runtime, query_memory_limit=1 << 20) as session:
        session.register("p", table())
        rows = session.sql("SELECT u, upper(t) AS t FROM p WHERE u % 20000 = 7").collect()
        assert pa.table(rows)["u"].to_pylist() == list(range(7, ROWS, 20_000))


def test_empty_batches_between_others():
    schema = pa.schema([("u", pa.int64()), ("t", pa.string())])
    none, some = pa.record_batch({"u": [], "t": []}, schema), pa.record_batch({"u": range(3), "t": ["a", None, "c"]}, schema)
    query = [(qe.col("u") + 1).alias("u"), qe.col("t").upper().alias("t")]
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime, query_memory_limit=1 << 20) as session:
        for batches in ([none], [none, some, none, none, some], [some, none]):
            expected = pa.Table.from_batches(batches, schema)
            for source in (expected, pa.RecordBatchReader.from_batches(schema, batches)):
                rows = pa.table(session.from_arrow(source).select(*query).stream())
                assert rows["u"].to_pylist() == [u + 1 for u in expected["u"].to_pylist()]
                assert rows["t"].to_pylist() == [t and t.upper() for t in expected["t"].to_pylist()]
