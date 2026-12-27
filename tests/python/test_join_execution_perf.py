"""A join that fails or is cancelled, and the filter that it gives to a scan."""

import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


def test_string_build_budget_failure_releases_buffers():
    build = pa.record_batch({"k": ["skip", "a" * (1 << 19), "ok"]}).slice(1)
    probe = pa.record_batch({"k": ["ok", "skip"]})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        join = session.from_arrow(probe).join(session.from_arrow(build), "k", how="semi")
        with pytest.raises(qe.ResourceLimitError):
            join.collect(memory_limit="256 KiB")
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert pa.table(join.collect())["k"].to_pylist() == ["ok"]


def test_cancel_duplicate_probe_keeps_delivered_batch():
    # One tiny input batch per probe row keeps the producer behind the stream.
    probe = pa.table({"k": ["a"] * 12, "id": range(12)})
    build = pa.record_batch({"k": ["a"] * 5, "v": range(5)})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.Table.from_batches(probe.to_batches(max_chunksize=1)))
        with left.join(session.from_arrow(build), "k").stream(memory_limit="2 MiB") as stream:
            first = next(stream)
            session.cancel()
            with pytest.raises(qe.CancelledError):
                next(stream)
        assert pa.record_batch(first)["v"].to_pylist() == [0, 1, 2, 3, 4]
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("how", ["inner", "semi"])
def test_scan_filter_with_gaps_nulls_and_duplicate_keys(tmp_path, how):
    import pyarrow.parquet as pq

    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": [None, 5, 0, 1, -1, 4, 5, 2, 3], "p": range(9)}),
                   path, row_group_size=3, use_dictionary=False)
    build = pa.record_batch({"k": [5, None, -1, 5]})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(path).join(session.from_arrow(build), "k", how=how)
        result = pa.table(query.select("p").collect())
        assert result["p"].to_pylist() == ([1, 1, 4, 6, 6] if how == "inner" else [1, 4, 6])
