"""Integer filters that a join gives to a scan."""
import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
@pytest.mark.parametrize("dtype", [pa.int32(), pa.int64()])
@pytest.mark.parametrize(("interior", "expected"), [
    (7, [1, 2, 5]),
    (10, [1, 1, 5]),
    (-1, [1, 3, 5]),
    (2048, [1, 4, 5]),
    (None, [1, 5]),
])
def test_scan_membership_validates_interior_keys(tmp_path, dtype, interior, expected):
    import pyarrow.parquet as pq

    # The middle key can duplicate another batch's key or lie outside
    # every batch endpoint. Neither case permits dropping a probe match.
    keys = pa.array([99, *range(0, 100, 2), interior, *range(102, 200, 2)], dtype).slice(1)
    build = pa.Table.from_batches(pa.table({"k": keys}).to_batches(max_chunksize=37))
    path = tmp_path / "probe.parquet"
    probe = pa.array([None, 10, 7, -1, 2048, 198, 100], dtype)
    pq.write_table(pa.table({"k": probe, "id": range(len(probe))}), path, use_dictionary=False)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(path).join(session.from_arrow(build), "k").select("id")
        assert pa.table(query.collect())["id"].to_pylist() == expected


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
def test_wider_scan_membership_within_budget(tmp_path):
    import pyarrow.parquet as pq

    # A bitmap covering the interior minimum still fits. A hash index does not.
    keys = list(range(0, 16384, 2))
    keys[211] = -2
    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": [-2, 6, 7, 422], "x": [1, 2, 3, 4]}), path, use_dictionary=False)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        build = session.from_arrow(pa.table({"k": keys}))
        query = session.scan_parquet(path).join(build, "k").select("x")
        assert pa.table(query.collect(memory_limit="384 KiB"))["x"].to_pylist() == [1, 2]
