# SPDX-License-Identifier: MIT
"""What a query over an Arrow table may leave unchecked. ThreadsCheckTheRowsThatTheyHandOn in interchange_test.cc covers
every place in a batch, and test_arrow_needed_columns.py the kinds of columns."""
import struct

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

GOOD = pa.record_batch({"k": [1, 2, 3], "t": ["a", "b", "c"]})
FALLING = pa.py_buffer(struct.pack("=4i", 0, 3, 2, 4))
BAD = pa.record_batch({"k": [4, 5, 6], "t": pa.Array.from_buffers(pa.string(), 3, [None, FALLING, pa.py_buffer(b"abcd")])})


@pytest.mark.parametrize("source", ["table", "reader"])
def test_a_name_keeps_its_table_if_the_next_one_is_damaged(source):
    table = pa.Table.from_batches([GOOD, BAD])
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", GOOD)
        with pytest.raises(ValueError, match="descending"):
            session.register("t", table if source == "table" else table.to_reader())
        assert pa.table(session.sql("SELECT * FROM t").collect()).to_pylist() == GOOD.to_pylist()
    assert runtime.stats()["working_live_bytes"] == 0


def test_a_registered_table_has_no_null_where_there_must_be_none():
    table = pa.Table.from_arrays([pa.array([1, None, 3])], schema=pa.schema([pa.field("k", pa.int64(), nullable=False)]))
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match="null"):
            session.register("t", table)


@pytest.mark.parametrize("query", [
    "SELECT * FROM t", "SELECT t, k FROM t", "SELECT t, t AS u, k FROM t", "SELECT upper(t) AS u FROM t", "SELECT k FROM t WHERE t = 'x'",
    "SELECT t, count(*) FROM t GROUP BY t", "SELECT * FROM t ORDER BY t DESC", "SELECT DISTINCT t FROM t",
    "SELECT count(*) FROM t a JOIN t b USING (t) WHERE a.k < 9 AND b.k < 9", "SELECT * FROM t UNION ALL SELECT * FROM t"])
def test_only_a_query_that_hands_all_columns_on_leaves_the_check_to_its_output(query):
    table = pa.Table.from_batches([GOOD, BAD])
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        with pytest.raises(ValueError, match="descending"):
            session.sql(query, tables={"t": table}).collect()
        with pytest.raises(ValueError, match="descending"):
            pa.table(session.sql(query, tables={"t": table}).stream())
