# SPDX-License-Identifier: MIT
"""Many sums of one column of a file, which need one sum and one count. The template aggregates.py has those over tables."""

import os
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component")
def test_q29_shape_90_sums_on_parquet(tmp_path):
    path = tmp_path / "hits.parquet"
    vals = [(i * 37) % 1920 for i in range(20_000)]
    pq.write_table(pa.table({"ResolutionWidth": pa.array(vals, pa.int16())}), path, row_group_size=5000)

    exprs = ", ".join(['SUM("ResolutionWidth")'] + [f'SUM("ResolutionWidth" + {k})' for k in range(1, 90)])
    with qe.Runtime(cpu_threads=4, io_threads=2) as rt, qe.Session(rt) as s:
        s.register("hits", s.scan_parquet(str(path)))
        res = pa.table(s.sql(f"SELECT {exprs} FROM hits").collect())
        base = sum(vals)
        n = len(vals)
        expected = [base] + [base + k * n for k in range(1, 90)]
        assert [res.column(i)[0].as_py() for i in range(90)] == expected
        del res
        stats = rt.stats()
        assert stats["working_live_bytes"] == 0
        assert stats["active_reserved_bytes"] == 0
