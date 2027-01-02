# SPDX-License-Identifier: MIT
"""A dictionary of the application can have far more texts than the rows that a filter leaves. To count these must not take memory for
each entry in each thread."""
import pyarrow as pa

import quixote as qe

ENTRIES = 1_000_000
ROWS = 400_000


def test_few_rows_of_a_large_dictionary():
    words = pa.array([f"word {i}" for i in range(ENTRIES)])
    entries = pa.array([(i * 7919) % 1000 * 1000 for i in range(ROWS)], pa.int32())
    table = pa.table({"i": pa.array(range(ROWS)), "d": pa.DictionaryArray.from_arrays(entries, words)})
    with qe.Runtime(cpu_threads=8) as runtime, qe.Session(runtime, query_memory_limit=4 << 20) as session:
        session.register("t", session.from_arrow(table))
        got = session.sql("SELECT count(DISTINCT d) AS n FROM t WHERE i % 100 < 2").collect()
    assert pa.table(got)["n"].to_pylist() == [len({(i * 7919) % 1000 for i in range(ROWS) if i % 100 < 2})]
