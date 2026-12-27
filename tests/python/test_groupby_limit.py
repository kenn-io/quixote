# SPDX-License-Identifier: MIT
"""What a LIMIT over groups means for a reader in Python. tests/native/group_page_test.cc checks the groups."""
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        yield session
        stats = runtime.stats()
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == 0


@pytest.mark.parametrize("form", ["distinct", "group_by"])
def test_distinct_stops_its_input(session, form):
    pulled = []

    def batches():
        for i in range(100):
            pulled.append(i)
            yield pa.record_batch({"k": [2 * i, 2 * i + 1]})

    query = session.from_arrow(pa.RecordBatchReader.from_batches(pa.schema([("k", pa.int64())]), batches()))
    groups = query.distinct() if form == "distinct" else query.group_by("k").agg()
    keys = pa.table(groups.limit(2, offset=1).collect())["k"].to_pylist()
    assert len(set(keys)) == len(keys) == 2
    assert len(pulled) < 10


def test_cancel_grouped_topk_at_source_eof(session):
    batch = pa.record_batch({"k": [2, 3, 1, 2]})

    def batches():
        yield batch
        session.cancel()

    reader = pa.RecordBatchReader.from_batches(batch.schema, batches())
    query = session.from_arrow(reader).group_by("k").agg(qe.count_rows().alias("n"))
    with pytest.raises(qe.CancelledError):
        query.sort(qe.SortKey("n", descending=True)).limit(1).collect()
    assert pa.table(session.sql("SELECT 24 AS n").collect())["n"].to_pylist() == [24]
