# SPDX-License-Identifier: MIT
"""A registered Arrow table is checked as a whole, also where threads share the rows of one batch."""
import struct

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

ROWS = 100_000  # Threads take 32,768 rows of a batch at a time.


def _texts(kind, damage=None):
    ends = list(range(ROWS + 1))
    if damage:
        ends[damage[0]] = damage[1]
    ends, values = pa.py_buffer(struct.pack(f"={ROWS + 1}i", *ends)), pa.py_buffer(b"x" * ROWS)
    if kind == "list":
        return pa.Array.from_buffers(pa.list_(pa.uint8()), ROWS, [None, ends],
                                     children=[pa.Array.from_buffers(pa.uint8(), ROWS, [None, values])])
    text = pa.Array.from_buffers(pa.string(), ROWS, [None, ends, values])
    return pa.StructArray.from_arrays([text], ["s"]) if kind == "struct" else text


@pytest.mark.parametrize("kind", ["text", "list", "struct"])
@pytest.mark.parametrize("damage, message", [
    ((1, 9), "descending"), ((32_767, 40_000), "descending"), ((32_768, 32_766), "descending"), ((32_768, ROWS), "descending"),
    ((32_769, 0), "descending"), ((ROWS - 1, ROWS + 5), "descending"), ((70_000, -1), "descending|negative")])
@pytest.mark.parametrize("source", ["table", "reader"])
def test_damage_anywhere_in_a_batch_is_found(kind, damage, message, source):
    good, bad = (pa.record_batch({"k": range(ROWS), "t": _texts(kind, d)}) for d in (None, damage))
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        for batches in ([good], [good, good.slice(5, 40_000)]):
            session.register("t", pa.Table.from_batches(batches))
            assert pa.table(session.sql("SELECT count(t) AS n FROM t").collect()).to_pylist() == [{"n": sum(map(len, batches))}]
        table = pa.Table.from_batches([good, bad])
        with pytest.raises(ValueError, match=message):
            session.register("t", table if source == "table" else table.to_reader())
        # The name still has the table from before.
        assert pa.table(session.sql("SELECT count(*) AS n FROM t").collect()).to_pylist() == [{"n": ROWS + 40_000}]
    assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("row", [0, 32_768, ROWS - 1])
def test_a_null_where_there_must_be_none_is_found(row):
    values = pa.array([None if i == row else i for i in range(ROWS)], pa.int64())
    schema = pa.schema([pa.field("k", pa.int64(), nullable=False)])
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match="null"):
            session.register("t", pa.Table.from_arrays([values], schema=schema))


def test_a_query_that_changes_the_rows_checks_what_it_reads():
    # Only a query that hands all columns on may leave the check to its output.
    good, bad = _texts("text"), _texts("text", (50_000, 7))
    table = pa.Table.from_batches([pa.record_batch({"k": range(ROWS), "t": t}) for t in (good, bad)])
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        for query in ("SELECT * FROM t", "SELECT t, k FROM t", "SELECT t, t AS u, k FROM t", "SELECT upper(t) AS u FROM t", "SELECT k FROM t WHERE t = 'x'",
                      "SELECT t, count(*) FROM t GROUP BY t", "SELECT * FROM t ORDER BY t DESC", "SELECT DISTINCT t FROM t",
                      "SELECT count(*) FROM t a JOIN t b USING (t) WHERE a.k < 2 AND b.k < 2", "SELECT * FROM t UNION ALL SELECT * FROM t"):
            with pytest.raises(ValueError, match="descending"):
                session.sql(query, tables={"t": table}).collect()
            with pytest.raises(ValueError, match="descending"):
                pa.table(session.sql(query, tables={"t": table}).stream())
