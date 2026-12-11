# SPDX-License-Identifier: MIT
"""Behavioral tests for ordered parallel selective Parquet scans."""

import os
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")


@pytest.mark.parametrize("mode", ["collect", "stream"])
def test_selective_parquet_filter_preserves_exact_row_order_across_many_row_groups(tmp_path, mode):
    # Create many row groups where most groups match zero rows and a handful of
    # sparse matches appear in non-adjacent row groups (the Q19 point-lookup shape).
    path = tmp_path / "sparse.parquet"
    target = 435090932899640449
    expected_ids = []
    expected_seq = []
    batches = []
    seq = 0
    for rg in range(48):
        rows = 512
        uids = [rg * 1000 + i for i in range(rows)]
        seqs = list(range(seq, seq + rows))
        # Place matches only in a few row groups, including the very first and last.
        if rg in (0, 7, 19, 31, 47):
            for pos in (3, 250, 509):
                uids[pos] = target
                expected_ids.append(target)
                expected_seq.append(seq + pos)
        seq += rows
        batches.append(pa.record_batch({
            "UserID": pa.array(uids, pa.int64()),
            "seq": pa.array(seqs, pa.int64()),
        }))
    pq.write_table(pa.Table.from_batches(batches), path, row_group_size=512)

    with qe.Runtime(cpu_threads=8, io_threads=2) as rt, qe.Session(rt) as s:
        q = s.scan_parquet(str(path)).filter(qe.col("UserID") == target).select("UserID", "seq")
        if mode == "collect":
            out = pa.table(q.collect(max_contexts=8))
        else:
            out = pa.table(q.stream(max_contexts=8))
        assert out["UserID"].to_pylist() == expected_ids
        assert out["seq"].to_pylist() == expected_seq
        del out
        stats = rt.stats()
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0


def test_selective_parquet_filter_zero_matches_and_all_skipped_row_groups(tmp_path):
    # Every row group is skipped or filtered empty; must return an empty table
    # cleanly without hanging or leaking memory.
    path = tmp_path / "empty_match.parquet"
    batches = [
        pa.record_batch({"UserID": pa.array([rg * 1000 + i for i in range(256)], pa.int64())})
        for rg in range(32)
    ]
    pq.write_table(pa.Table.from_batches(batches), path, row_group_size=256)

    with qe.Runtime(cpu_threads=8, io_threads=2) as rt, qe.Session(rt) as s:
        q = s.scan_parquet(str(path)).filter(qe.col("UserID") == -999999).select("UserID")
        out = pa.table(q.collect(max_contexts=8))
        assert out.num_rows == 0
        assert out.column_names == ["UserID"]
        del out
        stats = rt.stats()
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
