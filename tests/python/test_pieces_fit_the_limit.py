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
