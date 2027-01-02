"""Joins that keep whole rows hand on the memory of the application, without a copy."""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("is_sorted", [False, True], ids=["of the caller", "sorted"])
@pytest.mark.parametrize("how, others", [("semi", ["1", "2"]), ("anti", ["3"])], ids=["semi", "anti"])
def test_two_long_rows_that_stay(how, others, is_sorted):
    """There is little room for copies beside the batch with both. So the join has to hand on this batch as it is."""
    table = pa.table({"k": ["1", "2"], "t": ["a" * 300_000, "b" * 300_000]})
    with make_runtime(cpu_threads=8) as runtime, qe.Session(runtime, query_memory_limit=(1500 if is_sorted else 1000) << 10) as session:
        rows = session.from_arrow(table)
        # The query pays for what a sort makes. Without a LIMIT, or with one thread, the sort would hand on these long rows one by one.
        rows = rows.sort("k").limit(2) if is_sorted else rows
        # With EXISTS in SQL, a filter after the join would copy the rows again.
        joined = rows.join(session.from_arrow(pa.table({"k": others})), on="k", how=how)
        batches = list(pa.RecordBatchReader.from_stream(joined.stream(max_contexts=8)))
        assert len(batches) == 1 and pa.Table.from_batches(batches).equals(table)
        if not is_sorted:
            assert batches[0]["t"].buffers()[2].address == table["t"].chunk(0).buffers()[2].address


def test_rows_that_all_stay_are_not_copied():
    session = qe.Session()
    session.register("same", pa.table({"k": ["a", "b", "c"]}))
    rows = pa.table({"k": ["a", "b", "c"], "text": ["x" * 1000, "y" * 1000, "z" * 1000]})
    session.register("wide", rows)
    batch, = pa.RecordBatchReader.from_stream(session.sql("SELECT * FROM wide WHERE k IN (SELECT k FROM same)").stream())
    assert batch["text"].buffers()[2].address == rows["text"].chunk(0).buffers()[2].address
