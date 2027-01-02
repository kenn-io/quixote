"""Joins with many threads and a memory limit that is enough for only a few of them."""
import pyarrow as pa

import quixote as qe
from runtime_factory import make_runtime

ROWS = 1_500


def test_many_threads_need_no_more_than_one(tmp_path):
    """Each thread that matched rows wanted room for them. With 16 threads there was none for the last, and the query failed at once."""
    numbers = pa.array(range(ROWS), pa.int64())
    a, b = (pa.table({"i": numbers, "v": pa.array([i * step % 1_000_000 for i in range(ROWS)], pa.int64())}) for step in (7919, 104729))
    with make_runtime(cpu_threads=16, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        session.register("a", a)
        session.register("b", b)
        query = session.sql("SELECT count(*) AS n FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v >= a.v)")
        want = pa.table(query.collect())
        for kib in (420, 420, 420, 512, 1024, 4096):
            assert pa.table(query.collect(memory_limit=kib << 10)).equals(want), kib
